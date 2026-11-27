"""arXiv discovery source adapter."""

from __future__ import annotations

import logging
import xml.etree.ElementTree as ET
from datetime import datetime

from alma.core.fetch_outcome import TRANSPORT_FAILURES, SourceRequestError
from alma.core.http_sources import get_source_http_client
from alma.core.network_policy import ExternalAccessError
from alma.core.scoring_math import rank_score
from alma.core.utils import normalize_doi, normalize_title_key

logger = logging.getLogger(__name__)

_NS = {
    "atom": "http://www.w3.org/2005/Atom",
    "arxiv": "http://arxiv.org/schemas/atom",
}


def _extract_year(published: str) -> int | None:
    if not published:
        return None
    try:
        return datetime.fromisoformat(published.replace("Z", "+00:00")).year
    except Exception:
        try:
            return int((published or "")[:4])
        except Exception:
            return None


def _entry_to_candidate(entry: ET.Element, score: float) -> dict | None:
    title = (entry.findtext("atom:title", default="", namespaces=_NS) or "").strip()
    title = " ".join(title.split())
    if not title:
        return None

    summary = (entry.findtext("atom:summary", default="", namespaces=_NS) or "").strip()
    summary = " ".join(summary.split())
    url = (entry.findtext("atom:id", default="", namespaces=_NS) or "").strip()
    published = (entry.findtext("atom:published", default="", namespaces=_NS) or "").strip()

    names = []
    for author in entry.findall("atom:author", namespaces=_NS):
        name = (author.findtext("atom:name", default="", namespaces=_NS) or "").strip()
        if name:
            names.append(name)

    doi_raw = (entry.findtext("arxiv:doi", default="", namespaces=_NS) or "").strip()
    doi = normalize_doi(doi_raw) or doi_raw
    if not url and doi:
        url = f"https://doi.org/{doi}"

    return {
        "title": title,
        "authors": ", ".join(names),
        "year": _extract_year(published),
        "publication_date": published[:10] if published else None,
        "journal": "arXiv",
        "doi": doi,
        "url": url,
        "cited_by_count": 0,
        "abstract": summary,
        "score": round(float(score), 4),
        "source_api": "arxiv",
    }


def _fetch_entries(params: dict) -> list[ET.Element]:
    """Issue one arXiv `/api/query` request and return its Atom entries.

    Shared by `search_works` (free-text) and the lookups
    (`fetch_work_by_id`, `find_abstract_for_title`) so all reuse the same
    HTTP + XML-parse path. ``[]`` means arXiv answered with no entry. A failed
    request (transport error, timeout, non-200 status, a body that is not an
    Atom feed) raises `SourceRequestError`, never an empty answer (ledger 106
    item 3c). Network-off and quota refusals (`ExternalAccessError`) propagate
    unchanged.
    """
    try:
        resp = get_source_http_client("arxiv").get("/api/query", params=params, timeout=20)
    except ExternalAccessError:
        raise
    except TRANSPORT_FAILURES as exc:
        status = getattr(getattr(exc, "response", None), "status_code", None)
        raise SourceRequestError(f"arXiv query failed: {exc}", source="arxiv", status_code=status) from exc
    if resp.status_code != 200:
        raise SourceRequestError(
            f"arXiv query HTTP {resp.status_code}", source="arxiv", status_code=resp.status_code
        )
    try:
        root = ET.fromstring(resp.text)
    except ET.ParseError as exc:
        raise SourceRequestError(f"arXiv query sent malformed XML: {exc}", source="arxiv") from exc
    if root.tag != f"{{{_NS['atom']}}}feed":
        raise SourceRequestError("arXiv query answer is not an Atom feed", source="arxiv")
    return root.findall("atom:entry", namespaces=_NS)


def _lookup_entries(params: dict) -> list[ET.Element]:
    """`_fetch_entries` for the best-effort lookups (abstract recovery, PDF import).

    Their callers read "nothing found" and try their next route, so a failed
    request is logged as a FAILURE here (never as a miss) and reads as no
    entry. They cannot yet record "not now" separately; that is their owners'
    change (services/preprint_abstract.py, application/pdfs/service.py).
    Network-off propagates unchanged.
    """
    try:
        return _fetch_entries(params)
    except SourceRequestError as exc:
        logger.warning("arXiv lookup failed (not a miss): %s", exc)
        return []


def search_works(
    query: str,
    *,
    limit: int = 20,
    from_year: int | None = None,
) -> list[dict]:
    """Search arXiv by free-text query.

    ``[]`` only when arXiv answered with no match (or the query was empty); a
    failed request raises `SourceRequestError` (see `_fetch_entries`).
    """
    query = (query or "").strip()
    if not query:
        return []

    params = {
        "search_query": f"all:{query}",
        "start": 0,
        "max_results": min(max(limit, 1), 50),
        "sortBy": "relevance",
        "sortOrder": "descending",
    }
    entries = _fetch_entries(params)
    total = max(len(entries), 1)
    out: list[dict] = []
    for idx, entry in enumerate(entries):
        candidate = _entry_to_candidate(entry, rank_score(idx, total))
        if not candidate:
            continue
        year = candidate.get("year")
        if from_year and isinstance(year, int) and year < from_year:
            continue
        out.append(candidate)
    return out


def fetch_work_by_id(arxiv_id: str) -> dict | None:
    """The arXiv record for a known id, as an ALMa candidate — or None.

    Bare or version-suffixed ids (`1706.03762`, `1706.03762v5`) both
    resolve. The candidate always carries the paper's registered arXiv DOI
    (``10.48550/arXiv.<id>``) unless arXiv lists a journal DOI, so a paper
    landed from it dedups like every other row. Used where OpenAlex has no
    record under the arXiv DOI (it often folds a preprint into its venue
    version) — e.g. PDF-first import hands it to the online-save path as the
    multi-source fallback.
    """
    from alma.core.resolution import arxiv_doi

    arxiv_id = (arxiv_id or "").strip()
    if not arxiv_id:
        return None
    for entry in _lookup_entries({"id_list": arxiv_id, "max_results": 1}):
        candidate = _entry_to_candidate(entry, 1.0)
        if candidate:
            candidate["doi"] = candidate.get("doi") or arxiv_doi(arxiv_id)
            return candidate
    return None


def fetch_abstract_by_id(arxiv_id: str) -> str:
    """Return the abstract for a known arXiv id via the `id_list` endpoint.

    Used by abstract recovery (task 05) when a paywalled paper's OA mirror
    points at an arXiv preprint twin: arXiv serves the abstract (Atom
    `summary`) unconditionally, with no paywall and no HTML scraping.
    Returns "" when the id is unknown or the response carries no summary.
    """
    candidate = fetch_work_by_id(arxiv_id)
    return str((candidate or {}).get("abstract") or "").strip()


def find_abstract_for_title(
    title: str,
    *,
    year: int | None = None,
    year_tolerance: int = 2,
) -> str:
    """Return the abstract of the arXiv preprint whose title matches *title*.

    The "find a twin we have no link to" path for abstract recovery: search
    arXiv by the published paper's title, then accept a hit ONLY when its
    normalized title key matches exactly (the high-precision signal
    `preprint_dedup` trusts) AND its year is within ±`year_tolerance`. This
    strictness is what keeps arXiv's huge corpus from returning a confident
    wrong match. Returns "" when nothing matches.

    Uses the **title field** (`ti:"…"`) rather than the `all:` field that
    `search_works` uses for discovery — arXiv's `all:` relevance ranking
    routinely buries the exact-title paper below loosely-related hits, so a
    title-field phrase query is required for this exact-match intent.
    """
    title = (title or "").strip()
    target_key = normalize_title_key(title)
    if not target_key:
        return ""
    # Drop embedded double-quotes so they can't break the quoted phrase query.
    phrase = title.replace('"', " ").strip()
    params = {
        "search_query": f'ti:"{phrase}"',
        "start": 0,
        "max_results": 5,
        "sortBy": "relevance",
        "sortOrder": "descending",
    }
    for entry in _lookup_entries(params):
        candidate = _entry_to_candidate(entry, 0.0)
        if not candidate or normalize_title_key(candidate.get("title")) != target_key:
            continue
        cand_year = candidate.get("year")
        if (
            year is not None
            and isinstance(cand_year, int)
            and abs(cand_year - year) > year_tolerance
        ):
            continue
        abstract = str(candidate.get("abstract") or "").strip()
        if abstract:
            return abstract
    return ""
