"""Fetch candidate papers from the Europe PMC REST API.

Europe PMC indexes PubMed/MEDLINE, PMC, preprint servers and Agricola, which
makes it the life-sciences counterpart to the CS-leaning Semantic Scholar
corpus. It is free, needs no key, and returns abstracts inline — so it is a
cheap breadth source for the frontier builder (task 62 §8).

Deliberately NOT a metadata authority: OpenAlex and Crossref stay the
identifier/metadata sources of truth. This adapter contributes *discovery*
candidates and the identifiers (DOI / PMID / PMCID) needed to reconcile them.

API reference: https://europepmc.org/RestfulWebService
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

from alma.core.fetch_outcome import SourceRequestError, request_json
from alma.core.http_sources import get_source_http_client
from alma.core.scoring_math import rank_score
from alma.core.utils import canonical_lookup_doi, normalize_doi

logger = logging.getLogger(__name__)

SOURCE_API = "europe_pmc"

#: `resultType=core` is the only tier that includes `abstractText`, which is
#: what makes these rows useful for semantic scoring at all. `lite` would be
#: cheaper but returns no abstract, so every candidate would arrive
#: unscoreable — the same defect class as an unhydrated S2 bulk row.
_RESULT_TYPE = "core"
#: Europe PMC caps `pageSize` at 1000; we never need that many per query.
_MAX_PAGE_SIZE = 100


def _europe_pmc_to_candidate(item: dict, score: float) -> dict | None:
    """Convert one Europe PMC result to the ALMa candidate shape.

    Returns ``None`` when the row has no title (nothing downstream can use it).
    """
    title = str(item.get("title") or "").strip().rstrip(".")
    if not title:
        return None

    doi_raw = str(item.get("doi") or "").strip()
    doi = normalize_doi(doi_raw) or doi_raw

    # `journalTitle` is NOT a top-level field despite appearing in some docs —
    # verified live 2026-07-27, it is nested under `journalInfo.journal.title`.
    journal = ""
    journal_info = item.get("journalInfo")
    if isinstance(journal_info, dict):
        journal_obj = journal_info.get("journal")
        if isinstance(journal_obj, dict):
            journal = str(journal_obj.get("title") or "").strip()

    pmid = str(item.get("pmid") or "").strip()
    pmcid = str(item.get("pmcid") or "").strip()
    if doi:
        url = f"https://doi.org/{doi}"
    elif pmcid:
        url = f"https://europepmc.org/article/PMC/{pmcid}"
    elif pmid:
        url = f"https://europepmc.org/article/MED/{pmid}"
    else:
        url = ""

    try:
        year = int(item.get("pubYear")) if item.get("pubYear") else None
    except (TypeError, ValueError):
        year = None

    try:
        cited_by = int(item.get("citedByCount") or 0)
    except (TypeError, ValueError):
        cited_by = 0

    return {
        "title": title,
        # `authorString` is already a display-ready comma-joined list.
        "authors": str(item.get("authorString") or "").strip().rstrip("."),
        "year": year,
        # Never fabricate a date: Europe PMC gives a real one or nothing.
        "publication_date": str(item.get("firstPublicationDate") or "").strip() or None,
        "journal": journal,
        "doi": doi,
        "pmid": pmid,
        "pmcid": pmcid,
        "url": url,
        "cited_by_count": cited_by,
        "abstract": str(item.get("abstractText") or "").strip(),
        "is_open_access": str(item.get("isOpenAccess") or "").strip().upper() == "Y",
        "score": round(float(score), 4),
        "source_api": SOURCE_API,
    }


def search_works(
    query: str,
    *,
    limit: int = 20,
    from_year: int | None = None,
    open_access_only: bool = False,
    publisher: str | None = None,
) -> list[dict]:
    """Search Europe PMC by free-text query, newest-relevant first.

    ``from_year``, ``open_access_only`` and ``publisher`` are pushed into the query string
    server-side rather than filtered locally, so the page we pay for is already
    the page we want.

    ``[]`` only when Europe PMC answered with no match (or the query was
    empty). A failed request (transport error, timeout, non-200, a body
    without a ``resultList``) raises `SourceRequestError`, never "no results"
    (ledger 106 item 3c); network-off and quota refusals propagate unchanged.
    """
    query = (query or "").strip()
    if not query:
        return []

    terms = [query]
    if from_year:
        try:
            terms.append(f"(FIRST_PDATE:[{int(from_year)}-01-01 TO 3000-12-31])")
        except (TypeError, ValueError):
            pass
    if open_access_only:
        terms.append("(OPEN_ACCESS:y)")
    if publisher:
        terms.append(f'(PUBLISHER:"{publisher}")')

    rows = _search_rows(" AND ".join(terms), page_size=min(max(int(limit), 1), _MAX_PAGE_SIZE))
    return _candidates(rows)[: max(1, int(limit))]


def search_new_works(
    query: str,
    *,
    published_since: str,
    limit: int = 1000,
    on_cap: Callable[[], None] | None = None,
    publisher: str | None = None,
) -> list[dict]:
    """Every record first published since a date whose title or abstract matches ``query``.

    ``query`` takes AND, OR, parentheses and "phrases". Without ``TITLE_ABS``
    Europe PMC searches the full text too. ``publisher`` keeps the records of
    one, such as a preprint server. One request answers with up to 1,000
    records. Raises as `search_works` does.
    """
    from_publisher = f' AND (PUBLISHER:"{publisher}")' if publisher else ""
    rows = _search_rows(
        f"TITLE_ABS:({query}) AND (FIRST_PDATE:[{published_since} TO 3000-12-31]){from_publisher}",
        page_size=min(limit, 1000),
    )
    if len(rows) >= min(limit, 1000):
        logger.warning("Europe PMC new works for %r: safety cap reached, %d read", query, len(rows))
        if on_cap is not None:
            on_cap()
    return _candidates(rows)


def _search_rows(query: str, *, page_size: int) -> list[dict]:
    """The records one Europe PMC search answers with; raises `SourceRequestError` on a failure."""
    params: dict[str, Any] = {
        "query": query,
        "format": "json",
        "resultType": _RESULT_TYPE,
        "pageSize": page_size,
    }

    payload = request_json(
        get_source_http_client("europe_pmc"),
        "/search",
        source="europe_pmc",
        what="Europe PMC search",
        params=params,
        timeout=20,
        miss_statuses=(),
    )
    result_list = payload.get("resultList") if isinstance(payload, dict) else None
    rows = result_list.get("result") if isinstance(result_list, dict) else None
    if rows is None and isinstance(result_list, dict):
        rows = []  # a `resultList` is an answer; no `result` inside it is no rows
    if not isinstance(rows, list):
        raise SourceRequestError("Europe PMC search answer has no resultList", source="europe_pmc")
    return [row for row in rows if isinstance(row, dict)]


def _candidates(rows: list[dict]) -> list[dict]:
    """Search records as candidates, scored by their place in the answer."""
    mapped = (_europe_pmc_to_candidate(row, rank_score(i, len(rows))) for i, row in enumerate(rows))
    return [candidate for candidate in mapped if candidate]


def lookup_by_doi(doi: str) -> dict | None:
    """The Europe PMC record for one DOI, or ``None`` when it has none.

    An identifier lookup, not a search: the result must carry the same DOI.
    Its value is the identifiers ALMa does not store — PMID and, above all,
    PMCID (the key to the PMC open-access PDF bucket). Uses the ``lite``
    result tier: identifiers and OA flags are all a lookup needs, and the
    abstract-bearing ``core`` tier is heavier.

    Raises ``requests.RequestException`` (``HTTPError`` for a 429/5xx that
    survived the client's retries) or ``ValueError`` (non-JSON body) so a
    caller can tell an outage from "not indexed".
    """
    wanted = canonical_lookup_doi(doi or "")
    if not wanted:
        return None
    params: dict[str, Any] = {
        "query": f'DOI:"{wanted}"',
        "format": "json",
        "resultType": "lite",
        "pageSize": 5,
    }
    resp = get_source_http_client("europe_pmc").get("/search", params=params)
    resp.raise_for_status()
    rows = (((resp.json() or {}).get("resultList") or {}).get("result")) or []
    for item in rows if isinstance(rows, list) else []:
        if isinstance(item, dict) and canonical_lookup_doi(str(item.get("doi") or "")) == wanted:
            return _europe_pmc_to_candidate(item, 1.0)
    return None
