"""Crossref discovery source adapter."""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field

from alma.core.fetch_outcome import SourceRequestError, request_json
from alma.core.http_sources import get_source_http_client
from alma.core.scoring_math import rank_score
from alma.core.time import PartialDate, partial_date_from_parts
from alma.core.utils import canonical_lookup_doi, normalize_doi

logger = logging.getLogger(__name__)

_JATS_TAG_RE = re.compile(r"<[^>]+>")
#: Crossref refused the request itself, so the same DOIs would be refused again.
#: 401/403/429 are left out on purpose: they say nothing about the DOIs.
_REJECTED_STATUSES = frozenset({400, 414, 422})


def _strip_jats(text: str) -> str:
    cleaned = _JATS_TAG_RE.sub(" ", text or "")
    return " ".join(cleaned.split()).strip()


#: Crossref relations that say two DOIs are one work at different stages.
SAME_WORK_RELATIONS = ("is-preprint-of", "has-preprint", "is-version-of", "has-version")


def same_work_dois(relation: object) -> list[tuple[str, str]]:
    """``(relation, doi)`` for each same-work link in a Crossref ``relation`` block."""
    if not isinstance(relation, dict):
        return []
    found: list[tuple[str, str]] = []
    for name in SAME_WORK_RELATIONS:
        for entry in relation.get(name) or []:
            if isinstance(entry, dict) and str(entry.get("id-type") or "").lower() == "doi":
                doi = canonical_lookup_doi(str(entry.get("id") or ""))
                if doi:
                    found.append((name, doi))
    return found


def parent_doi_from_relation(relation: object) -> str | None:
    """Parent DOI from a Crossref ``relation`` block, or ``None``.

    Only ``is-supplement-to`` is trusted: it explicitly means "this work is
    supplementary material to <DOI>", which is exactly the part-of signal we
    want for datasets / supplements (alma.core.components). ``is-part-of`` is
    deliberately NOT used — it often points at the journal / proceedings, which
    would wrongly classify a real article as a component.
    """
    if not isinstance(relation, dict):
        return None
    entries = relation.get("is-supplement-to")
    if not isinstance(entries, list):
        return None
    for entry in entries:
        if isinstance(entry, dict) and str(entry.get("id-type") or "").lower() == "doi":
            parent = normalize_doi(str(entry.get("id") or ""))
            if parent:
                return parent
    return None


#: Crossref blocks that date the PUBLICATION, in preference order. `issued` is
#: the earliest of print/online. `created` is left out on purpose: it is when
#: the DOI record was registered, an observation, not a publication date.
_PUBLICATION_DATE_BLOCKS = ("issued", "published-print", "published-online")


def _publication_partial_date(item: dict) -> PartialDate | None:
    """The work's publication date at the precision Crossref stated, or ``None``."""
    for key in _PUBLICATION_DATE_BLOCKS:
        block = item.get(key)
        if isinstance(block, dict):
            found = partial_date_from_parts(block.get("date-parts"))
            if found is not None:
                return found
    return None


def _extract_year(item: dict) -> int | None:
    found = _publication_partial_date(item)
    return found.year if found else None


def _extract_publication_date(item: dict) -> str | None:
    """A full ``YYYY-MM-DD`` day, or ``None``: never a fabricated ``-01-01``.

    A year- or month-only date keeps its year in ``year``; chronology falls
    back to the fetch time, as the Feed contract says.
    """
    found = _publication_partial_date(item)
    return found.iso_day() if found else None


def _crossref_to_candidate(item: dict, score: float) -> dict | None:
    titles = item.get("title") or []
    title = ""
    if isinstance(titles, list) and titles:
        title = (titles[0] or "").strip()
    elif isinstance(titles, str):
        title = titles.strip()
    if not title:
        return None

    authors_raw = item.get("author") or []
    author_names: list[str] = []
    if isinstance(authors_raw, list):
        for author in authors_raw:
            if not isinstance(author, dict):
                continue
            given = (author.get("given") or "").strip()
            family = (author.get("family") or "").strip()
            full = " ".join(part for part in (given, family) if part).strip()
            if full:
                author_names.append(full)

    doi_raw = (item.get("DOI") or "").strip()
    doi = normalize_doi(doi_raw) or doi_raw
    url = (item.get("URL") or "").strip()
    if not url and doi:
        url = f"https://doi.org/{doi}"

    journals = item.get("container-title") or []
    journal = ""
    if isinstance(journals, list) and journals:
        journal = (journals[0] or "").strip()

    abstract_raw = item.get("abstract") or ""
    abstract = _strip_jats(abstract_raw) if isinstance(abstract_raw, str) else ""

    return {
        "title": title,
        "authors": ", ".join(author_names),
        "year": _extract_year(item),
        "publication_date": _extract_publication_date(item),
        "journal": journal,
        "doi": doi,
        "url": url,
        "cited_by_count": int(item.get("is-referenced-by-count") or 0),
        "abstract": abstract,
        # Part-of signal: the parent paper this work supplements, if Crossref
        # declares it (alma.core.components links datasets / supplements here).
        "parent_doi": parent_doi_from_relation(item.get("relation")),
        "same_work_dois": same_work_dois(item.get("relation")),
        "score": round(float(score), 4),
        "source_api": "crossref",
    }


def fetch_work_message(doi: str) -> dict | None:
    """The raw Crossref ``message`` for one DOI — every field, unnormalized.

    `fetch_work_by_doi` projects this onto the candidate shape, which drops
    fields a caller may need (e.g. ``link[]``, the publisher's full-text links
    with their content types). Returns ``None`` for a blank DOI, a 404 or an
    empty message; raises ``requests.RequestException`` (``HTTPError`` for a
    429/5xx that survived the client's retries) or ``ValueError`` (a non-JSON
    body) so a caller can tell an outage from "Crossref has no such work".
    """
    normalized = normalize_doi(doi or "")
    if not normalized:
        return None
    resp = get_source_http_client("crossref").get(f"/works/{normalized}", timeout=20)
    if resp.status_code == 404:
        return None
    resp.raise_for_status()
    message = (resp.json() or {}).get("message") or {}
    return message if isinstance(message, dict) and message else None


def fetch_work_by_doi(doi: str) -> dict | None:
    """Fetch a single Crossref work by DOI.

    Returns a normalized candidate dict (same shape as `_crossref_to_candidate`)
    or `None` on miss / network error / non-200. Crossref's
    `/works/{doi}` endpoint is the authoritative source for abstracts on
    DOI-bearing works that OpenAlex hasn't indexed an
    `abstract_inverted_index` for — typically ARVO / Journal of Vision
    proceedings and other late-binding venues. A bare-bones single-DOI
    fetcher because the existing `search_works` is a free-text search,
    not an identifier lookup.
    """
    try:
        message = fetch_work_message(doi)
    except Exception as exc:
        logger.warning("Crossref by-DOI fetch failed for %s: %s", doi, exc)
        return None
    if not message:
        return None
    return _crossref_to_candidate(message, score=1.0)


@dataclass
class CrossrefBatch:
    """What one by-DOI lookup settled, keyed by lowercased normalized DOI.

    ``works`` holds the candidates found and ``failed`` the cause for each DOI
    Crossref could not answer about, so a caller can defer exactly those. A DOI
    in neither is one Crossref does not have.
    """

    works: dict[str, dict] = field(default_factory=dict)
    failed: dict[str, str] = field(default_factory=dict)

    def merge(self, other: CrossrefBatch) -> None:
        self.works.update(other.works)
        self.failed.update(other.failed)


def _fetch_works_chunk(chunk: list[str]) -> CrossrefBatch:
    """Single-chunk worker for `fetch_works_by_dois`; never raises for a chunk.

    One malformed DOI gets the whole filter refused, which says nothing about
    the other DOIs in it. So a rejected chunk is halved until the rejected DOI
    stands alone, and that DOI counts as absent: it can never resolve.
    """
    batch = CrossrefBatch()
    if not chunk:
        return batch

    def failed(cause: str) -> CrossrefBatch:
        batch.failed.update({doi.lower(): cause for doi in chunk})
        return batch

    filter_value = ",".join(f"doi:{doi}" for doi in chunk)
    params = {
        "filter": filter_value,
        "rows": len(chunk),
        "select": (
            "DOI,title,author,abstract,container-title,issued,"
            "published-print,published-online,is-referenced-by-count,URL,relation"
        ),
    }
    try:
        resp = get_source_http_client("crossref").get("/works", params=params, timeout=30)
    except Exception as exc:
        logger.warning(
            "Crossref batch DOI lookup failed for %d DOIs: %s", len(chunk), exc
        )
        return failed(f"{type(exc).__name__}: {exc}")
    if resp.status_code in _REJECTED_STATUSES:
        if len(chunk) == 1:
            logger.warning("Crossref rejected DOI %s: HTTP %d", chunk[0], resp.status_code)
            return batch
        middle = len(chunk) // 2
        batch.merge(_fetch_works_chunk(chunk[:middle]))
        batch.merge(_fetch_works_chunk(chunk[middle:]))
        return batch
    if resp.status_code != 200:
        logger.warning(
            "Crossref batch DOI lookup returned HTTP %d for %d DOIs",
            resp.status_code,
            len(chunk),
        )
        return failed(f"HTTP {resp.status_code}")
    try:
        items = (((resp.json() or {}).get("message") or {}).get("items")) or []
        for item in items:
            if not isinstance(item, dict):
                continue
            doi_raw = str(item.get("DOI") or "").strip()
            if not doi_raw:
                continue
            normalized = normalize_doi(doi_raw) or doi_raw
            candidate = _crossref_to_candidate(item, score=1.0)
            if candidate:
                batch.works[normalized.lower()] = candidate
    except Exception as exc:
        logger.warning("Crossref batch response unreadable: %s", exc)
        batch.works.clear()
        return failed(f"{type(exc).__name__}: {exc}")
    return batch


def fetch_works_by_dois(
    dois: list[str], *, batch_size: int = 50, max_workers: int = 3
) -> CrossrefBatch:
    """Fetch multiple Crossref works in one HTTP call per chunk.

    Uses ``GET /works?filter=doi:DOI1,doi:DOI2,...&rows=N`` (Crossref
    accepts repeated `doi:` filter clauses comma-joined). Polite pool
    gives 3 RPS for list queries vs 10 RPS for singletons, but each
    list call resolves up to `batch_size` DOIs at once — a 17×
    reduction in HTTP round-trips at the documented limits, larger in
    practice once `min_interval_seconds` is factored in.

    Chunks run concurrently up to `max_workers` (default 3, matching
    Crossref's polite-pool list-query concurrency cap). The shared
    HTTP client (`SourceHttpClient` for source `crossref`) still
    enforces the per-source min interval, so concurrency above the
    cap silently serialises rather than triggering 429s.

    Phase 8b/8d of `tasks/13_END_TO_END_HYDRATION_VECTOR_CHAIN.md`.

    Args:
        dois: list of DOI strings; each is normalized via
            ``normalize_doi`` (strips URL prefixes / `DOI:`). Missing
            or malformed DOIs are silently skipped.
        batch_size: max DOIs per HTTP call. Capped at 50 to stay well
            under Crossref's 4 KB URL length cap.
        max_workers: concurrent chunk requests. Capped at 3
            (polite-pool list-query concurrency limit).

    Returns:
        A `CrossrefBatch`: candidates (same shape as ``fetch_work_by_doi``)
        for the DOIs found, and the cause for every DOI whose chunk failed.
        A failed chunk costs only its own DOIs.
    """
    normalized_dois: list[str] = []
    seen: set[str] = set()
    for raw in dois or []:
        norm = normalize_doi(str(raw or ""))
        if not norm:
            continue
        key = norm.lower()
        if key in seen:
            continue
        seen.add(key)
        normalized_dois.append(norm)
    if not normalized_dois:
        return CrossrefBatch()

    chunk_size = max(1, min(int(batch_size or 50), 50))
    chunks = [
        normalized_dois[i : i + chunk_size]
        for i in range(0, len(normalized_dois), chunk_size)
    ]
    workers = max(1, min(int(max_workers or 1), 3))

    batch = CrossrefBatch()
    if workers == 1 or len(chunks) == 1:
        for chunk in chunks:
            batch.merge(_fetch_works_chunk(chunk))
        return batch

    from alma.core.concurrency import bounded_thread_pool

    with bounded_thread_pool(workers) as ex:
        for result in ex.map(_fetch_works_chunk, chunks):
            batch.merge(result)
    return batch


def search_works(
    query: str,
    *,
    limit: int = 20,
    from_year: int | None = None,
) -> list[dict]:
    """Search Crossref works by free-text bibliographic query.

    ``[]`` only when Crossref answered with no match (or the query was empty).
    A failed request (transport error, timeout, non-200, a body without a
    ``message.items`` list) raises `SourceRequestError`: an outage is never
    "no results" (ledger 106 item 3c). Network-off and quota refusals
    (`ExternalAccessError`) propagate unchanged.
    """
    query = (query or "").strip()
    if not query:
        return []

    params: dict[str, object] = {
        "query.bibliographic": query,
        "rows": min(max(limit, 1), 100),
        "sort": "score",
        "order": "desc",
    }
    filters: list[str] = []
    if from_year:
        filters.append(f"from-pub-date:{int(from_year)}-01-01")
    if filters:
        params["filter"] = ",".join(filters)

    body = request_json(
        get_source_http_client("crossref"),
        "/works",
        source="crossref",
        what="Crossref work search",
        params=params,
        timeout=20,
        miss_statuses=(),
    )
    message = body.get("message") if isinstance(body, dict) else None
    items = message.get("items") if isinstance(message, dict) else None
    if not isinstance(items, list):
        raise SourceRequestError("Crossref work search answer has no items list", source="crossref")
    total = max(len(items), 1)
    out: list[dict] = []
    for idx, item in enumerate(items):
        if not isinstance(item, dict):
            continue
        candidate = _crossref_to_candidate(item, rank_score(idx, total))
        if candidate:
            out.append(candidate)
    return out
