"""Fetch related works from OpenAlex for discovery recommendations.

Uses the OpenAlex Works endpoint to find papers related to a given work,
identified by DOI or OpenAlex ID. This provides an external signal for
recommendations beyond local TF-IDF similarity.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Collection

from alma.core.fetch_outcome import SourceRequestError, request_json
from alma.core.scoring_math import rank_score
from alma.core.utils import bare_openalex_work_id, normalize_doi
from alma.openalex.client import (
    _WORKS_SELECT_FIELDS,
    _decode_abstract,
    _normalize_work,
    batch_fetch_works_by_openalex_ids,
    complete_capped_authorships,
    fetch_citing_works_for_openalex_id,
    list_works,
)
from alma.openalex.http import get_client
from alma.openalex.work_types import is_ingested_work, keep_ingested_works, with_ingested_work_types

logger = logging.getLogger(__name__)


def _normalize_id(doi_or_openalex_id: str) -> str:
    """Normalize a DOI or OpenAlex ID into a form suitable for the Works endpoint.

    Accepts:
    - Bare DOI: "10.1234/example"
    - DOI URL: "https://doi.org/10.1234/example"
    - OpenAlex URL: "https://openalex.org/W1234567890"
    - Bare OpenAlex ID: "W1234567890"

    Returns a string usable with GET /works/{id}.
    """
    val = doi_or_openalex_id.strip()

    # Already a full DOI URL -- use as-is (OpenAlex accepts doi URLs as IDs)
    if val.lower().startswith("https://doi.org/") or val.lower().startswith("http://doi.org/"):
        return val

    # Full OpenAlex URL -- extract the ID
    if "openalex.org/" in val.lower():
        return val.rstrip("/").split("/")[-1]

    # Bare DOI (starts with 10.)
    if val.startswith("10."):
        return f"https://doi.org/{val}"

    # Bare OpenAlex ID (starts with W)
    return val


def _extract_journal(work: dict) -> str:
    """Best-effort extraction of journal/source display name from OpenAlex work."""
    primary_loc = work.get("primary_location") or {}
    source = primary_loc.get("source") or {}
    if isinstance(source, dict):
        name = (source.get("display_name") or "").strip()
        if name:
            return name
    return ""


def _normalize_doi_url(doi_raw: str) -> str:
    doi = normalize_doi(doi_raw or "")
    return doi or (doi_raw or "")


def _work_to_result(work: dict, score: float) -> dict | None:
    normalized = _normalize_work(work)
    title = str(normalized.get("title") or "").strip()
    if not title:
        return None

    result = {
        "openalex_id": (str(normalized.get("openalex_id") or "").rstrip("/").split("/")[-1] if normalized.get("openalex_id") else ""),
        "title": title,
        "authors": str(normalized.get("authors") or "").strip(),
        "authorships": normalized.get("authorships") or [],
        "abstract": str(normalized.get("abstract") or "").strip(),
        "url": str(normalized.get("pub_url") or "").strip(),
        "doi": _normalize_doi_url(normalized.get("doi") or ""),
        "score": round(float(score), 4),
        "year": normalized.get("year"),
        "publication_date": normalized.get("publication_date"),
        "journal": str(normalized.get("journal") or "").strip() or _extract_journal(work),
        "cited_by_count": normalized.get("num_citations") or 0,
        "topics": normalized.get("topics") or [],
        "keywords": normalized.get("keywords") or [],
        "institutions": normalized.get("institutions") or [],
        "referenced_works": normalized.get("referenced_works"),
        "referenced_works_count": normalized.get("referenced_works_count"),
        "fwci": normalized.get("fwci"),
        "cited_by_percentile": normalized.get("cited_by_percentile") or {},
        "open_access": normalized.get("open_access") or {},
        "language": normalized.get("language"),
        "type": normalized.get("type"),
        "counts_by_year": normalized.get("counts_by_year") or [],
    }
    # Only a stated retraction flag is a feature: the ranker's `available`
    # test is key presence (`features.py`), so "unknown" leaves the key out.
    if normalized.get("is_retracted") is not None:
        result["is_retracted"] = bool(normalized["is_retracted"])
    return result


def fetch_related_works(
    doi_or_openalex_id: str,
    limit: int = 10,
    *,
    resolved_id: str | None = None,
) -> list[dict]:
    """Fetch related works for a given publication from OpenAlex.

    Calls GET /works/{id} to obtain the ``related_works`` field, then
    fetches basic metadata for each related work.

    Args:
        doi_or_openalex_id: DOI (bare or URL) or OpenAlex Work ID.
        limit: Maximum number of related works to return.
        resolved_id: Pre-resolved OpenAlex work ID (W...) for this DOI, when the
            caller has already batch-resolved it (S-5). Skips the per-DOI
            ``GET /works/{doi}`` resolution round-trip.

    Returns:
        List of dicts with keys: title, authors, url, doi, score.
        Score is computed from position in the related works list (1.0 for
        the first, linearly decreasing). Returns an empty list on failure.
    """
    if not doi_or_openalex_id or not doi_or_openalex_id.strip():
        return []

    work_id = _normalize_id(doi_or_openalex_id)
    client = get_client()

    resolved_work_id = (resolved_id or "").strip() or work_id
    # Resolve to a canonical OpenAlex work ID (W...) only when needed.
    if not resolved_work_id.upper().startswith("W"):
        try:
            resolve_resp = client.get(
                f"/works/{work_id}",
                params={"select": "id"},
                timeout=20,
            )
            if resolve_resp.status_code != 200:
                logger.debug(
                    "OpenAlex work lookup failed for '%s': HTTP %d",
                    doi_or_openalex_id,
                    resolve_resp.status_code,
                )
                return []
            resolved_work_id = ((resolve_resp.json() or {}).get("id") or "").rstrip("/").split("/")[-1]
            if not resolved_work_id:
                return []
        except Exception as exc:
            logger.warning("OpenAlex work fetch failed for '%s': %s", doi_or_openalex_id, exc)
            return []

    # Fast path: use related_to filter directly (single list request).
    try:
        related_resp = client.get(
            "/works",
            params={
                "filter": with_ingested_work_types(f"related_to:{resolved_work_id}"),
                "per-page": min(limit, 100),
                # Every field `_work_to_result` reads, as on the fallback path below.
                "select": _WORKS_SELECT_FIELDS,
            },
            timeout=20,
        )
        if related_resp.status_code == 200:
            works = keep_ingested_works((related_resp.json() or {}).get("results"))
            results: list[dict] = []
            for i, w in enumerate(works[:limit]):
                mapped = _work_to_result(w, rank_score(i, len(works)))
                if mapped:
                    results.append(mapped)
            if results:
                return results
        else:
            logger.debug(
                "OpenAlex related_to fetch failed for '%s': HTTP %d",
                doi_or_openalex_id,
                related_resp.status_code,
            )
    except Exception as exc:
        logger.debug("OpenAlex related_to fetch failed for '%s': %s", doi_or_openalex_id, exc)

    # Fallback path: fetch source work's related_works and batch-fetch IDs.
    try:
        resp = client.get(
            f"/works/{resolved_work_id}",
            params={"select": "id,related_works"},
            timeout=20,
        )
        if resp.status_code != 200:
            logger.debug(
                "OpenAlex work lookup failed for '%s': HTTP %d",
                doi_or_openalex_id,
                resp.status_code,
            )
            return []
        data = resp.json() or {}
    except Exception as exc:
        logger.warning("OpenAlex work fetch failed for '%s': %s", doi_or_openalex_id, exc)
        return []

    related_ids = data.get("related_works") or []
    if not related_ids:
        logger.debug("No related works found for '%s'", doi_or_openalex_id)
        return []

    # Trim to limit
    related_ids = related_ids[:limit]

    # Step 2: Fetch metadata for the related works using batched piped IDs.
    bare_ids = []
    for rid in related_ids:
        if isinstance(rid, str):
            bare = rid.rstrip("/").split("/")[-1] if "openalex.org/" in rid else rid
            bare_ids.append(bare)

    if not bare_ids:
        return []

    try:
        work_map = batch_fetch_works_by_openalex_ids(
            bare_ids,
            batch_size=100,
            max_workers=4,
        )
        if not work_map:
            return []

        # Build an ordering map so we can assign position-based scores
        id_order = {bid: idx for idx, bid in enumerate(bare_ids)}
        results: list[dict] = []

        for w_id in bare_ids:
            w = work_map.get(w_id)
            # Fetched by id, so not type-filtered on the server: the same owner
            # keeps this fallback to the types the fast path asks for.
            if not w or not is_ingested_work(w):
                continue
            position = id_order.get(w_id, len(bare_ids))
            mapped = _work_to_result(w, rank_score(position, len(bare_ids)))
            if mapped:
                results.append(mapped)

        # Sort by score descending
        results.sort(key=lambda x: x["score"], reverse=True)

    except Exception as exc:
        logger.warning("OpenAlex related works batch fetch failed: %s", exc)
        return []

    return results


def search_works(
    query: str,
    limit: int = 20,
    from_year: int | None = None,
    published_since: str | None = None,
) -> list[dict]:
    """Search OpenAlex works by free-text query.

    Args:
        query: Free-text query string.
        limit: Maximum number of works to return.
        from_year: Optional lower publication-year bound (inclusive).
        published_since: Optional lower publication date; used instead of the year.

    Returns:
        List of normalized candidate dicts. ``[]`` only when OpenAlex answered
        and matched nothing (or the query was empty).

    Raises:
        SourceRequestError: the request failed (transport error, timeout, a
            non-200 status, a malformed body). An outage is "not now", never
            "no results" (ledger 106 item 3c).
        ExternalAccessError: network switched off or quota spent; propagates
            unchanged and stops the caller.
    """
    query = (query or "").strip()
    if not query:
        return []

    params: dict[str, object] = {
        "search": query,
        "per-page": min(limit, 100),
        "sort": "relevance_score:desc",
        "select": _WORKS_SELECT_FIELDS,
    }
    # Only the work types ALMa ingests, with the year bound when there is one.
    since = published_since or (f"{from_year}-01-01" if from_year else None)
    params["filter"] = with_ingested_work_types(f"from_publication_date:{since}" if since else None)

    body = request_json(
        get_client(),
        "/works",
        source="openalex",
        what="OpenAlex work search",
        params=params,
        timeout=30,
        miss_statuses=(),
    )
    works = _results_list(body, what="OpenAlex work search")
    return _candidates(works)


def search_new_works(
    query: str,
    *,
    published_since: str,
    limit: int = 1000,
    on_cap: Callable[[], None] | None = None,
) -> list[dict]:
    """Every work since a date whose title or abstract matches ``query`` word for word.

    ``query`` takes AND, OR, parentheses and "phrases". Words are not stemmed
    ("universality" does not find "universal"), as the Feed's own filter reads
    them, so nearly every work returned passes it. Raises as `list_works` does.
    """
    works = list_works(
        f"title_and_abstract.search.exact:{query},from_publication_date:{published_since}",
        what=f"OpenAlex new works for {query!r}",
        limit=limit,
        on_cap=on_cap,
    )
    return _candidates(works)


def _candidates(works: list[dict]) -> list[dict]:
    """Full OpenAlex works as candidates: ingested types only, author lists complete."""
    works = complete_capped_authorships(keep_ingested_works(works))
    mapped = (_work_to_result(work, rank_score(i, len(works))) for i, work in enumerate(works))
    return [candidate for candidate in mapped if candidate]


def _results_list(body: object, *, what: str) -> list[dict]:
    """The ``results`` list of an OpenAlex list answer, or a raise.

    A body that is not an object, or whose ``results`` is not a list, is a
    malformed answer: `SourceRequestError`, never an empty result.
    """
    rows = body.get("results") if isinstance(body, dict) else None
    if not isinstance(rows, list):
        raise SourceRequestError(f"{what} answer has no results list", source="openalex")
    return [row for row in rows if isinstance(row, dict)]


def search_works_hybrid(
    query: str,
    limit: int = 20,
    from_year: int | None = None,
) -> list[dict]:
    """Lexical OpenAlex work search for new-paper retrieval.

    Note (2026-06-01, verified live): the former "semantic" blend called
    OpenAlex ``/find/works``, which **404s** — OpenAlex's natural-language
    semantic search is a separate, paid product (~1000 credits/call vs 10 for a
    lexical list query) that is NOT exposed at that path. The dead call returned
    nothing on every invocation while costing an extra round-trip per lane/
    monitor (~30 lanes × every refresh). It is removed; this function now is the
    lexical ``/works?search=`` path it effectively already was. Wiring real
    OpenAlex semantic search is a deliberate, cost-gated product decision —
    tracked as an open question in ``tasks/27_DISCOVERY_FEED_OPTIMIZATION.md``.
    """
    return search_works(query=query, limit=limit, from_year=from_year)


def fetch_citing_works(
    doi_or_openalex_id: str,
    limit: int = 10,
    *,
    resolved_id: str | None = None,
) -> list[dict]:
    """Fetch works that cite a given publication from OpenAlex, as Discovery candidates.

    The reverse of ``related_works``: it finds papers that build on the user's
    favourites. The listing itself is ``fetch_citing_works_for_openalex_id``
    (the one ``cites:`` request, with the shared works projection); this
    function only resolves a DOI to its OpenAlex work id and ranks the answer.

    Args:
        doi_or_openalex_id: DOI (bare or URL) or OpenAlex Work ID.
        limit: Maximum number of citing works to return.
        resolved_id: Pre-resolved OpenAlex work ID (W...) for this DOI, when the
            caller has already batch-resolved it (S-5). Skips the per-DOI
            ``GET /works/{doi}`` resolution round-trip.

    Returns:
        List of dicts with keys: title, authors, url, doi, score, year.
        Score is position-based (1st = 1.0, decays). Empty when OpenAlex does
        not know the work or nothing cites it. A failed request raises
        `SourceRequestError`, so the caller reads it as "no answer", never as
        "no citing works".
    """
    if not doi_or_openalex_id or not doi_or_openalex_id.strip():
        return []

    # Step 1: resolve to an OpenAlex work id (W...) only when the caller has none.
    work_id = _normalize_id(doi_or_openalex_id)
    openalex_id = (resolved_id or "").strip() or work_id
    if not openalex_id.upper().startswith("W"):
        payload = request_json(
            get_client(),
            f"/works/{work_id}",
            source="openalex",
            what=f"OpenAlex work lookup {work_id}",
            params={"select": "id"},
            timeout=20,
        )
        # A 404 (None) is OpenAlex's answer that it has no such work.
        openalex_id = bare_openalex_work_id((payload or {}).get("id"))
        if not openalex_id:
            return []

    # Step 2: the citing works, most cited first, ranked by position.
    works = fetch_citing_works_for_openalex_id(openalex_id, limit=limit)
    results: list[dict] = []
    for i, w in enumerate(works):
        mapped = _work_to_result(w, rank_score(i, len(works)))
        if mapped:
            results.append(mapped)
    return results


def new_works_of_source(
    source_id: str,
    *,
    published_since: str,
    skip: Collection[str] = frozenset(),
    matches: Callable[[str, str], bool] | None = None,
    limit: int = 5000,
    on_cap: Callable[[], None] | None = None,
) -> list[dict]:
    """The works a journal (OpenAlex source) published since a date, as candidates.

    Backs journal feed monitors: an exact, rename-proof membership match on
    ``primary_location.source.id``, never a text search for the journal's name.

    A busy journal publishes hundreds of works in the window, and a check reads
    the whole window again. So the listing holds little more than the ids, and
    the full metadata is fetched for the works that are left.

    Args:
        source_id: OpenAlex source id (bare ``S...`` or URL form).
        published_since: Lower publication date (ISO).
        skip: OpenAlex work ids the caller already has.
        matches: Optional test on ``(title, abstract)``; the others are left out.
        limit: Safety cap on the listing; ``on_cap`` hears when it is reached.

    Raises:
        SourceRequestError: the listing or every metadata request failed. An
            outage is never "nothing new". Works a partial failure left out are
            listed again at the next check.
        ExternalAccessError: network switched off or quota spent.
    """
    sid = (source_id or "").strip().rstrip("/").split("/")[-1]
    if not sid:
        return []
    listed = list_works(
        f"primary_location.source.id:{sid},from_publication_date:{published_since}",
        what=f"OpenAlex new works of journal {sid}",
        limit=limit,
        select="id,display_name,abstract_inverted_index" if matches else "id",
        on_cap=on_cap,
    )
    wanted: list[str] = []
    for work in listed:
        work_id = bare_openalex_work_id(work.get("id") or "")
        abstract = _decode_abstract(work.get("abstract_inverted_index")) or ""
        if (
            work_id
            and work_id not in skip
            and (matches is None or matches(work.get("display_name") or "", abstract))
        ):
            wanted.append(work_id)
    found = batch_fetch_works_by_openalex_ids(wanted)
    if wanted and not found:
        raise SourceRequestError(
            f"OpenAlex listed {len(wanted)} new works of journal {sid} but returned none of them",
            source="openalex",
        )
    return _candidates([found[work_id] for work_id in wanted if work_id in found])


def search_sources(query: str, limit: int = 10) -> list[dict]:
    """Autocomplete OpenAlex sources (journals/venues) by name.

    Backs the journal-follow autocomplete (``GET /feed/monitors/venue-search``).
    ``?search=`` is the paid OpenAlex cost class, so this is a user-interactive
    call only — never invoked by a background job.

    Args:
        query: Partial journal name to search for.
        limit: Maximum number of sources to return.

    Returns:
        List of ``{source_id, display_name, works_count, issn_l, type,
        summary_stats}`` dicts, best matches first. ``[]`` only when OpenAlex
        answered with no match.

    Raises:
        SourceRequestError: the request failed (transport, timeout, non-200,
            malformed body); the route turns it into a 502 naming OpenAlex.
        ExternalAccessError: network off / quota spent, unchanged.
    """
    query = (query or "").strip()
    if not query:
        return []

    body = request_json(
        get_client(),
        "/sources",
        source="openalex",
        what="OpenAlex sources search",
        params={
            "search": query,
            "per-page": min(max(1, limit), 25),
            # Every field the follow UI reads must be projected (rule §4.5):
            # display + works_count/summary_stats drive the big-venue nudge.
            "select": "id,display_name,works_count,issn_l,type,summary_stats",
        },
        timeout=20,
        miss_statuses=(),
    )
    rows = _results_list(body, what="OpenAlex sources search")

    out: list[dict] = []
    for row in rows[:limit]:
        raw_id = str((row or {}).get("id") or "").strip()
        source_id = raw_id.rstrip("/").split("/")[-1] if raw_id else ""
        if not source_id:
            continue
        out.append(
            {
                "source_id": source_id,
                "display_name": str((row or {}).get("display_name") or "").strip(),
                "works_count": int((row or {}).get("works_count") or 0),
                "issn_l": (row or {}).get("issn_l") or None,
                "type": str((row or {}).get("type") or "").strip() or None,
                "summary_stats": (row or {}).get("summary_stats") or {},
            }
        )
    return out
