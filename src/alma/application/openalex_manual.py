"""Manual OpenAlex search and ingest helpers for discovery/import UX."""

from __future__ import annotations

import logging
import re
import sqlite3
from urllib.parse import parse_qs, urlparse

import requests

from alma.application import library as library_app
from alma.application import paper_actions
from alma.application.ingest import IngestItem, persist
from alma.core.concurrency import bounded_thread_pool
from alma.core.db_write import run_write_unit
from alma.core.fetch_outcome import SourceRequestError
from alma.core.network_policy import ExternalAccessError
from alma.core.resolution import arxiv_doi
from alma.core.time import utcnow
from alma.core.utils import (
    is_doi_shaped,
    normalize_doi,
)
from alma.discovery import similarity as sim_module
from alma.discovery.defaults import read_discovery_settings
from alma.discovery.engine import (
    build_preference_profile,
    get_library_papers,
    get_rated_publications,
    publication_text,
)
from alma.discovery.source_search import (
    FINDADD_LANE_DEADLINE_S,
    merge_streamed_results,
    stream_across_sources,
)
from alma.openalex.client import (
    _WORKS_SELECT_FIELDS,
    _ensure_schema,
    _normalize_work,
    author_works_filter,
    normalize_openalex_work_id,
    search_authors,
)
from alma.openalex.http import get_client
from alma.openalex.work_types import keep_ingested_works

logger = logging.getLogger(__name__)

_OA_WORK_RE = re.compile(r"(?:https?://)?(?:www\.)?openalex\.org/(W\d+)", re.IGNORECASE)
_DOI_RE = re.compile(r"(10\.\d{4,9}/[-._;()/:A-Z0-9]+)", re.IGNORECASE)
_ARXIV_RE = re.compile(r"(?:arxiv(?:\.org)?(?:/abs|/pdf)?/?)?(\d{4}\.\d{4,5})(?:v\d+)?", re.IGNORECASE)


def _extract_openalex_work_id(text: str) -> str | None:
    raw = (text or "").strip()
    if not raw:
        return None
    m = _OA_WORK_RE.search(raw)
    if m:
        return m.group(1).upper()
    if raw.upper().startswith("W") and raw[1:].isdigit():
        return raw.upper()
    return None


def _extract_doi(text: str) -> str | None:
    raw = (text or "").strip()
    if not raw:
        return None

    parsed = None
    try:
        parsed = urlparse(raw)
    except ValueError:
        # Text that is not a URL (urlparse refuses e.g. a bad IPv6 host) is
        # searched for a bare DOI below instead.
        parsed = None

    # Every branch gates on `is_doi_shaped`: `normalize_doi` is a cleaner,
    # not a validator, so without the shape check any non-empty string
    # ("title:…", "?id=42") would be returned as a "DOI" and cost a
    # guaranteed-404 `/works/doi:` round-trip downstream.
    if parsed and parsed.scheme and parsed.netloc:
        host = parsed.netloc.lower()
        path = parsed.path or ""
        if host.endswith("doi.org") and path and is_doi_shaped(path.lstrip("/")):
            return normalize_doi(path.lstrip("/"))
        qs = parse_qs(parsed.query or "")
        for key in ("doi", "article_doi", "id"):
            vals = qs.get(key) or []
            for v in vals:
                if is_doi_shaped(v):
                    return normalize_doi(v)

    if is_doi_shaped(raw):
        return normalize_doi(raw)
    m = _DOI_RE.search(raw)
    if m:
        return normalize_doi(m.group(1))
    return None


def _extract_arxiv_doi(text: str) -> str | None:
    raw = (text or "").strip()
    if not raw:
        return None
    m = _ARXIV_RE.search(raw)
    if not m:
        return None
    arxiv_id = m.group(1)
    if not arxiv_id:
        return None
    return arxiv_doi(arxiv_id)


def _seed_sibling_resolve_cache(work: dict, resp) -> None:
    """Make a resolved work's response servable by BOTH its identifiers.

    The connector popup's ``/lookup`` preview resolves a PDF by DOI, learns
    the openalex id from the result, and the follow-up ``/save`` then
    resolves by THAT id — a different URL, so a guaranteed http-cache miss
    for a work fetched seconds earlier. Seeding the same response under the
    sibling identifier's URL turns the save's resolve into a cache hit (no
    second upstream round-trip). Honors the client cache's normal TTL and
    eviction; best-effort, never blocks the resolve itself.
    """
    try:
        client = get_client()
        params = {"select": _WORKS_SELECT_FIELDS}
        wid = str(work.get("id") or "").strip().rstrip("/").split("/")[-1].upper()
        if wid.startswith("W") and wid[1:].isdigit():
            client.seed_cache(f"/works/{wid}", params, resp)
        doi = normalize_doi(str(work.get("doi") or ""))
        if doi:
            client.seed_cache(f"/works/doi:{doi}", params, resp)
    except Exception as exc:  # pragma: no cover - cache seeding is best-effort
        logger.debug("Sibling resolve-cache seed failed: %s", exc)


def _fetch_work(path_id: str) -> dict | None:
    """One work for the manual resolve, by ``W…`` or ``doi:…``: the work, None, or a raised provider error.

    The policy of this path per `WorkLookup` outcome: OpenAlex answering that
    it has no such work (404) or rejecting the id (400/414) gives None, and the
    caller goes on to its next input; an untitled work is rejected the same
    way. A refused (401/403: the key), throttled, failed or malformed answer
    raises `SourceRequestError` naming OpenAlex (with its retry time), so the
    user is told OpenAlex failed, a bad key never reads as "no such work", and
    no title search runs in its place; a request ALMa did not send raises its
    `ExternalAccessError`.
    """
    lookup = get_client().lookup_work(path_id, select=_WORKS_SELECT_FIELDS, timeout=20)
    if lookup.outcome in ("not_found", "invalid_id"):
        # Loud-on-error: the status is information the user may want.
        logger.warning("OpenAlex /works/%s returned HTTP %s", path_id, lookup.status_code)
        return None
    if lookup.outcome == "not_sent":
        raise lookup.error
    if lookup.outcome != "found":
        raise SourceRequestError(
            f"OpenAlex /works/{path_id}: {lookup.outcome} ({lookup.error})",
            source="openalex",
            # A malformed 200 carries no failing status: its cause names it.
            status_code=None if lookup.outcome == "malformed" else lookup.status_code,
            retry_after_seconds=lookup.retry_after_seconds,
        ) from lookup.error
    data = lookup.work
    if not data.get("display_name"):
        return None
    _seed_sibling_resolve_cache(data, lookup.response)
    return data


def _fetch_work_by_openalex_id(openalex_work_id: str) -> dict | None:
    # Canonicalize to the bare `W…` form: callers hold the id in whatever
    # shape they learned it (the /lookup preview returns the full
    # `https://openalex.org/W…` URL), and the canonical path is also what
    # `_seed_sibling_resolve_cache` keys, so a preview-resolved work is a
    # guaranteed cache hit here.
    wid = normalize_openalex_work_id((openalex_work_id or "").strip()).upper()
    if not wid:
        return None
    return _fetch_work(wid)


def _fetch_work_by_doi(doi: str) -> dict | None:
    clean = normalize_doi(doi or "")
    if not clean:
        return None
    return _fetch_work(f"doi:{clean}")


def search_authors_online(
    db: sqlite3.Connection,
    query: str,
    *,
    limit: int = 10,
) -> list[dict]:
    """Search OpenAlex /authors and shape rows for the Find & Add author rail.

    Used when the user prefixes the query with ``author:`` (or otherwise
    asks for author scope). Returns lightweight cards — we resolve the
    full author dossier only on follow. Each row carries
    ``already_followed`` so the UI can render Following/Follow without a
    second round-trip.
    """
    raw = (query or "").strip()
    if raw.lower().startswith("author:"):
        raw = raw.split(":", 1)[1].strip()
    if not raw:
        return []

    # Author search has no identity-compatible remote fallback yet (the Follow
    # contract needs OpenAlex ids). Keep the focused workflow useful under a
    # drained pool or network kill switch by returning matching local identities
    # instead of throwing a transport/quota error.
    from alma.core.provider_quota import provider_can_start
    from alma.openalex.http import SEARCH_COST_CREDITS

    if not provider_can_start("openalex", required=SEARCH_COST_CREDITS):
        rows = db.execute(
            """
            SELECT id, name, openalex_id, orcid, affiliation, citedby, h_index,
                   works_count, author_type
            FROM authors
            WHERE status = 'active'
              AND NULLIF(TRIM(openalex_id), '') IS NOT NULL
              AND LOWER(name) LIKE LOWER(?)
            ORDER BY COALESCE(citedby, 0) DESC, COALESCE(works_count, 0) DESC
            LIMIT ?
            """,
            (f"%{raw}%", max(1, min(int(limit or 10), 25))),
        ).fetchall()
        return [
            {
                "openalex_id": str(row["openalex_id"]).strip(),
                "name": str(row["name"] or "").strip(),
                "orcid": str(row["orcid"] or "").strip() or None,
                "institution": str(row["affiliation"] or "").strip() or None,
                "works_count": int(row["works_count"] or 0),
                "cited_by_count": int(row["citedby"] or 0),
                "h_index": int(row["h_index"] or 0),
                "i10_index": 0,
                "top_topics": [],
                "already_followed": str(row["author_type"] or "") == "followed",
                "existing_author_id": str(row["id"] or ""),
                "existing_author_type": str(row["author_type"] or "") or None,
                "top_cited_titles": [],
            }
            for row in rows
        ]

    # THE OpenAlex author search (ledger 106 step 6b): one projection, one
    # reader. A failed search raises and the route answers 502 naming OpenAlex;
    # it used to return [] so an outage read as "nobody by that name".
    out: list[dict] = []
    for rec in search_authors(raw, per_page=max(1, min(int(limit or 10), 25))):
        oid = rec.ids.get("openalex")
        if not oid:
            continue
        out.append({
            "openalex_id": oid,
            "name": rec.value("name") or oid,
            "orcid": rec.ids.get("orcid"),
            "institution": rec.affiliation or None,
            "works_count": int(rec.value("works_count") or 0),
            "cited_by_count": int(rec.value("cited_by") or 0),
            "h_index": int(rec.value("h_index") or 0),
            "i10_index": int(rec.value("i10_index") or 0),
            "top_topics": list(rec.value("topics") or ())[:4],
            "already_followed": False,
            "existing_author_id": None,
            "existing_author_type": None,
            "top_cited_titles": [],
        })

    # Integrate the search with the authors library: resolve each candidate
    # against local rows + the followed-identity union (direct id / merged
    # alt / ORCID) — the SAME dedup the suggestion rail applies. This makes
    # `already_followed` honest even across split/merged profiles and exposes
    # `existing_author_id` so a clicked card can open the full local detail.
    try:
        from alma.application.authors import (
            annotate_external_authors_with_local_identity,
        )

        annotations = annotate_external_authors_with_local_identity(db, out)
        for row in out:
            ann = annotations.get(str(row["openalex_id"]).strip().lower())
            if ann:
                row["already_followed"] = ann["already_followed"]
                row["existing_author_id"] = ann["existing_author_id"]
                row["existing_author_type"] = ann["existing_author_type"]
    except Exception as exc:  # pragma: no cover - annotation is best-effort
        logger.warning("Author search local-identity annotation failed: %s", exc)

    # NB: the two most-cited papers per author are fetched SEPARATELY (one
    # extra OpenAlex /works call per author) by `fetch_top_cited_titles` /
    # the `/import/search/authors/top-works` endpoint, so they never gate the
    # author list's time-to-display. OpenAlex's /authors search is already
    # 1–6 s; folding the per-author work calls in here would roughly double
    # that. The frontend renders cards immediately, then fills titles in.
    return out


def fetch_top_cited_titles_by_author(
    openalex_ids: list[str],
    *,
    per_author: int = 2,
) -> dict[str, list[str]]:
    """Titles of each author's top-N most-cited works, keyed by lower openalex id.

    One small citation-sorted ``/works`` list request per author, run
    concurrently (the shared OpenAlex client is safe for concurrent GETs —
    same pattern as the discovery lens lanes). Best-effort: any author whose
    call fails or times out simply gets an empty list.

    Called from its own endpoint (not from `search_authors_online`) so the
    per-author work calls never gate the author list's time-to-display.
    """
    ids = [i for i in dict.fromkeys(openalex_ids or []) if i]
    if not ids:
        return {}
    from alma.core.provider_quota import provider_can_start

    if not provider_can_start("openalex", required=len(ids)):
        return {}
    client = get_client()
    n = max(1, per_author)

    def _one(author_oid: str) -> tuple[str, list[str]]:
        try:
            resp = client.get(
                "/works",
                params={
                    # Titles of papers, not of the author's datasets or reviews of others.
                    "filter": author_works_filter(author_oid, key="authorships.author.id"),
                    "sort": "cited_by_count:desc",
                    "per-page": n,
                    "select": "title,cited_by_count",
                },
                timeout=10,
            )
            if resp.status_code != 200:
                return author_oid.lower(), []
            works = (resp.json() or {}).get("results") or []
            titles: list[str] = []
            for work in works:
                title = str(work.get("title") or "").strip()
                if title:
                    titles.append(title)
                if len(titles) >= n:
                    break
            return author_oid.lower(), titles
        except (requests.RequestException, ExternalAccessError, ValueError) as exc:
            # Best-effort (see the docstring): this author shows no titles.
            logger.warning("OpenAlex top titles for %s failed: %s", author_oid, exc)
            return author_oid.lower(), []

    out: dict[str, list[str]] = {}
    with bounded_thread_pool(min(6, len(ids)), thread_name_prefix="author-works") as pool:
        for oid, titles in pool.map(_one, ids):
            out[oid] = titles
    return out


def _search_works_raw(query: str, *, limit: int = 20) -> list[dict]:
    q = (query or "").strip()
    if not q:
        return []

    client = get_client()
    per_page = max(1, min(int(limit or 20), 100))

    if q.lower().startswith("author:"):
        author_name = q.split(":", 1)[1].strip()
        if not author_name:
            return []
        # The author half goes through THE author search (ledger 106 step 6b).
        author_ids = [
            rec.ids["openalex"] for rec in search_authors(author_name, per_page=5) if rec.ids.get("openalex")
        ][:3]
        if not author_ids:
            return []
        items: list[dict] = []
        seen: set[str] = set()
        each_limit = max(3, per_page // max(1, len(author_ids)))
        for aid in author_ids:
            resp = client.get(
                "/works",
                params={
                    "filter": author_works_filter(aid),
                    "per-page": each_limit,
                    "sort": "cited_by_count:desc",
                    "select": _WORKS_SELECT_FIELDS,
                },
                timeout=30,
            )
            if resp.status_code != 200:
                logger.warning(
                    "OpenAlex /works filter author.id:%s returned HTTP %s — skipping this author",
                    aid,
                    resp.status_code,
                )
                continue
            for work in keep_ingested_works((resp.json() or {}).get("results")):
                wid = str(work.get("id") or "").strip()
                if not wid or wid in seen:
                    continue
                seen.add(wid)
                items.append(work)
                if len(items) >= per_page:
                    return items
        return items

    search_q = q.split(":", 1)[1].strip() if q.lower().startswith("title:") else q
    if not search_q:
        return []
    # A lookup of the work the user named, so no type filter
    # (`alma.openalex.work_types`): an editorial asked for is still found.
    resp = client.get(
        "/works",
        params={
            "search": search_q,
            "per-page": per_page,
            "select": _WORKS_SELECT_FIELDS,
        },
        timeout=30,
    )
    if resp.status_code != 200:
        logger.warning(
            "OpenAlex /works search %r returned HTTP %s — UI will show empty results",
            search_q,
            resp.status_code,
        )
        return []
    return (resp.json() or {}).get("results") or []


def _resolve_raw_work_for_query(query: str) -> tuple[dict | None, str]:
    q = (query or "").strip()
    if not q:
        return None, "empty"

    oaid = _extract_openalex_work_id(q)
    if oaid:
        work = _fetch_work_by_openalex_id(oaid)
        if work:
            return work, "openalex_id"

    doi = _extract_doi(q)
    if doi:
        work = _fetch_work_by_doi(doi)
        if work:
            return work, "doi"

    arxiv_doi = _extract_arxiv_doi(q)
    if arxiv_doi:
        work = _fetch_work_by_doi(arxiv_doi)
        if work:
            return work, "arxiv"

    # URL-shaped input that yielded no identifier above (OpenAlex id / DOI /
    # arXiv id) stops here: full-text-searching a raw URL string is the
    # slowest call on this path (a /works search with a 30s budget) and
    # `results[0]` of a URL query is more likely to be a WRONG paper than
    # the right one. Callers fall back to candidate metadata (connector
    # saves) or report not-found honestly.
    try:
        parsed = urlparse(q)
    except ValueError:
        # Not a URL (urlparse refuses e.g. a bad IPv6 host): searched as text below.
        parsed = None
    if parsed is not None and parsed.scheme in ("http", "https") and parsed.netloc:
        return None, "not_found"

    results = _search_works_raw(q, limit=1)
    if results:
        return results[0], "search"
    return None, "not_found"


def _build_personal_scorer(db: sqlite3.Connection):
    settings = read_discovery_settings(db)
    positive, negative = get_rated_publications(db)
    if not positive:
        positive = get_library_papers(db)
        negative = []

    preference_profile = build_preference_profile(
        db,
        positive,
        negative,
        settings,
    )
    positive_texts = [txt for txt in (publication_text(pub) for pub in positive) if txt]
    negative_texts = [txt for txt in (publication_text(pub) for pub in negative) if txt]

    positive_centroid = None
    negative_centroid = None
    if sim_module.has_active_embeddings(db):
        # None when no paper has a vector; a store that cannot answer raises.
        if positive:
            positive_centroid = sim_module.compute_embedding_centroid(positive, db)
        if negative:
            negative_centroid = sim_module.compute_embedding_centroid(negative, db)

    # Build the TF-IDF lexical profile ONCE per request — building it
    # per-candidate runs two `fit_transform` over the entire library on
    # every score call, which dominates request latency for users with
    # large libraries.
    # build_lexical_profile logs and skips a vectorizer that cannot fit itself.
    lexical_profile = sim_module.build_lexical_profile(positive_texts, negative_texts)

    return (
        settings,
        preference_profile,
        positive_centroid,
        negative_centroid,
        positive_texts,
        negative_texts,
        lexical_profile,
    )


def _score_search_result(
    *,
    db: sqlite3.Connection,
    settings: dict[str, str],
    preference_profile: dict,
    positive_centroid,
    negative_centroid,
    positive_texts: list[str],
    negative_texts: list[str],
    item: dict,
    source_relevance: float,
    source_key: str,
    lexical_profile=None,
    precomputed_lexical_details: dict | None = None,
    calibration=None,
) -> tuple[float, dict]:
    """Measure then rank one search hit, through the app's single ranker.

    Online Search ranks against the same library taste as Discovery, so it must
    produce the same number for the same paper — hence the same two steps
    (``measure_candidate`` → ``rank_candidate``) rather than a local formula.
    """

    candidate = {
        "title": item.get("title") or "",
        "authors": item.get("authors") or "",
        "abstract": item.get("abstract") or "",
        "year": item.get("year"),
        "publication_date": item.get("publication_date"),
        "journal": item.get("journal") or "",
        "cited_by_count": item.get("cited_by_count"),
        "influential_citation_count": item.get("influential_citation_count"),
        "topics": item.get("topics") or [],
        "score": source_relevance,
        "source_type": "manual_search",
        "source_key": source_key,
    }
    # How many distinct source APIs returned this hit — the multi-source
    # agreement the merge layer already computed, handed to the ranker's
    # retrieval family instead of being kept for display only.
    sources = item.get("sources") or item.get("source_apis") or []
    if sources:
        candidate["cross_family_evidence_count"] = len(sources)
        candidate["retrieval_hit_count"] = len(sources)
    try:
        from alma.application.discovery.calibration import load_calibration
        from alma.application.discovery.ranker import rank_candidate
        from alma.discovery.scoring import measure_candidate

        # A list scorer loads the calibration once and passes it in; reading
        # it per result opened a connection per result (task 100).
        if calibration is None:
            calibration = load_calibration(db)
        candidate["score_breakdown"] = measure_candidate(
            candidate,
            preference_profile,
            positive_centroid,
            negative_centroid,
            positive_texts,
            negative_texts,
            db,
            settings,
            lexical_profile=lexical_profile,
            precomputed_lexical_details=precomputed_lexical_details,
            calibration=calibration,
        )
        return rank_candidate(
            candidate,
            timestamp=utcnow().isoformat(),
            scoring_settings=settings,
            calibration=calibration,
        )
    except Exception as exc:
        # Best-effort per result: one result the scorer cannot read is listed
        # unscored instead of failing the whole search.
        logger.warning(
            "Manual search: scoring %s failed, listed unscored: %s",
            candidate.get("id") or candidate.get("title"), exc, exc_info=True,
        )
        return 0.0, {}


def _candidate_year(candidate: dict) -> int | None:
    year_raw = candidate.get("year")
    try:
        return int(year_raw) if year_raw not in (None, "") else None
    except (TypeError, ValueError):
        return None


def _decorate_candidates(db: sqlite3.Connection, candidates: list[dict]) -> list[dict]:
    """Attach library-state fields to multi-source search candidates, in one batch.

    Accepts the candidate shape emitted by the multi-source merge
    (``rank_by_query_relevance`` / ``search_across_sources``), which carries
    ``pub_url``/``url``, ``num_citations``/``cited_by_count``, and an
    already-merged ``source_apis`` list from all sources that returned the
    paper.

    The Library lookup is the save path's own answer
    (`library.find_existing_paper_ids`: the canonical triple, the Semantic
    Scholar id, then the exact title when the year is missing), for the whole
    batch at once: a constant number of queries, never one per candidate. Per
    candidate it cost ~1.5 s on a Pi and stalled the stream (task 100).
    """
    probes = []
    for candidate in candidates:
        probes.append(
            {
                "openalex_id": str(candidate.get("openalex_id") or "").strip(),
                "doi": normalize_doi(str(candidate.get("doi") or "").strip()) or "",
                "title": str(candidate.get("title") or "").strip(),
                "year": _candidate_year(candidate),
            }
        )
    paper_ids = library_app.find_existing_paper_ids(
        db,
        [
            {**probe, "semantic_scholar_id": str(candidate.get("semantic_scholar_id") or "").strip()}
            for probe, candidate in zip(probes, candidates)
        ],
    )

    found = sorted({paper_id for paper_id in paper_ids if paper_id})
    status_by_id: dict[str, str] = {}
    if found:
        rows = db.execute(
            f"SELECT id, status FROM papers WHERE id IN ({','.join('?' * len(found))})",
            found,
        ).fetchall()
        status_by_id = {str(row[0]): str(row[1] or "") for row in rows}

    decorated: list[dict] = []
    for candidate, probe, paper_id in zip(candidates, probes, paper_ids):
        url = str(candidate.get("url") or candidate.get("pub_url") or "").strip()
        cited = candidate.get("cited_by_count")
        if cited in (None, ""):
            cited = candidate.get("num_citations") or 0
        sources = candidate.get("source_apis")
        if not isinstance(sources, list) or not sources:
            primary = str(candidate.get("source_api") or "").strip()
            sources = [primary] if primary else []
        paper_status = status_by_id.get(paper_id or "") or None
        decorated.append(
            {
                "openalex_id": probe["openalex_id"],
                "title": probe["title"],
                "authors": str(candidate.get("authors") or "").strip(),
                "abstract": str(candidate.get("abstract") or "").strip(),
                "year": probe["year"],
                "publication_date": candidate.get("publication_date"),
                "journal": str(candidate.get("journal") or "").strip(),
                "doi": probe["doi"],
                "url": url,
                "cited_by_count": int(cited or 0),
                "topics": candidate.get("topics") or [],
                "sources": sources,
                "paper_id": paper_id if paper_id in status_by_id else None,
                "paper_status": paper_status,
                "in_library": paper_status == "library",
            }
        )
    return decorated


#: `failure_kind` words as a reader sees them in the "no source answered" line.
_FAILURE_KIND_WORDS = {
    "unreachable": "unreachable",
    "timeout": "no answer in time",
    "rate_limited": "rate-limited",
    "http_error": "server error",
    "malformed": "unreadable answer",
    "refused": "not asked",
    "skipped": "not asked",
    "internal": "ALMa error",
}


def _no_source_answered_message(unanswered: list[tuple[str, str]]) -> str:
    """The one line Find & add shows when every source failed.

    Sources are grouped by failure kind; the per-source detail is already on
    each ``source_error`` event and in the log. When nothing could even be
    reached, the line says where to look.
    """
    by_kind: dict[str, list[str]] = {}
    for source, kind in unanswered:
        by_kind.setdefault(_FAILURE_KIND_WORDS.get(kind, "error"), []).append(source)
    groups = "; ".join(f"{words}: {', '.join(sources)}" for words, sources in by_kind.items())
    message = f"Search failed, no source answered ({groups})."
    if {kind for _, kind in unanswered} <= {"unreachable", "timeout"}:
        message += " Check the internet connection."
    return message


def stream_online_sources(
    db: sqlite3.Connection,
    query: str,
    *,
    limit: int = 20,
    from_year: int | None = None,
):
    """Streaming multi-source search for the Find & Add surface.

    Yields NDJSON-friendly events:

        {"type": "source_pending", "source": <name>}                # at lane start
        {"type": "source_partial", "source": <name>, "items": [...], "ms": <int>}
            — raw items decorated with cheap library-state fields
            (`in_library`, `paper_id`, `sources`) so the UI can render
            cards immediately. No personal-fit `like_score` yet.
        {"type": "source_timeout", "source": <name>, "ms": <int>}
        {"type": "source_error",   "source": <name>, "error": <str>, "ms": <int>}
        {"type": "final", "items": [...ranked, dedup'd, Library state...], "total": <int>}
        {"type": "personal_fit", "items": [...the same items + like_score, score_breakdown...]}
        {"type": "personal_fit_error", "error": <str>}   # instead, when scoring failed
        {"type": "error", "error": <str>}   # INSTEAD of `final`, when no source answered

    Failure contract (ledger 106 item 3c): a source whose request failed ends
    with ``source_error`` (or ``source_timeout``) and its reason. When every
    attempted source failed, the stream ends with one ``error`` event naming
    each source under its failure kind, and sends no ``final``: an outage must read
    "search failed", never "no results". The Find & add tab already shows an
    ``error`` event as its error state.

    Ranking contract (2026-06-04): `final` items are ordered by **query
    relevance** (`rank_by_query_relevance`: cross-source RRF + query-text
    match) — search-engine semantics, what you typed decides the order.
    Personal fit (`like_score` + `score_breakdown`) is computed on the
    ranked union AFTER `final` is sent (task 100, 2026-11-06), and only
    feeds the per-result "why" chips and the optional client-side
    "Personal fit" sort; it does not reorder the list. Per-source events
    stay cheap (no scoring, one decoration batch per source) so the user
    sees results within a few hundred milliseconds.
    """
    raw_query = (query or "").strip()
    if not raw_query:
        yield {"type": "final", "items": [], "total": 0}
        return

    max_items = max(1, min(int(limit or 20), 100))

    source_settings = read_discovery_settings(db)

    raw_by_source: dict[str, list[dict]] = {}
    # Sources that ended without an answer, each with its failure kind.
    unanswered: list[tuple[str, str]] = []

    for event in stream_across_sources(
        raw_query,
        limit=max_items,
        from_year=from_year,
        settings=source_settings,
        # Find & Add is a streaming surface: a slow lane only delays its
        # own chip, so it gets a longer deadline than the blocking lens
        # fan-out, plus fail-fast S2 (1 retry, raise on 429) so shared-
        # pool congestion reads "rate-limited", not "timeout".
        lane_deadline_s=FINDADD_LANE_DEADLINE_S,
        s2_fail_fast=True,
    ):
        ev_type = event.get("type")
        if ev_type == "source_pending":
            yield event
        elif ev_type == "source_complete":
            source_name = event["source"]
            items = event.get("items") or []
            raw_by_source[source_name] = items
            # Cheap decoration only (no personal-fit scoring), one batch per
            # source, so the UI can render cards within ms of the source
            # returning.
            decorated = _decorate_candidates(db, items)
            yield {
                "type": "source_partial",
                "source": source_name,
                "items": decorated,
                "ms": event.get("ms"),
            }
        elif ev_type == "source_error":
            unanswered.append((str(event.get("source")), str(event.get("kind") or "error")))
            yield event
        elif ev_type == "source_timeout":
            unanswered.append((str(event.get("source")), "timeout"))
            yield event

    if unanswered and not raw_by_source:
        # No source answered: an outage, not an empty result.
        yield {"type": "error", "error": _no_source_answered_message(unanswered)}
        return

    # Final pass: dedup across sources and rank by query relevance
    # (RRF + query-text match). The ranked list goes out as `final` at once:
    # it never waits for the personal scorer, whose profile build is the
    # slowest step of a search (task 100). The frontend replaces its preview
    # rows with it.
    ranked_raw = merge_streamed_results(
        raw_by_source, raw_query, limit=max_items, settings=source_settings
    )
    if not ranked_raw:
        yield {"type": "final", "items": [], "total": 0}
        return

    ranked = [
        {
            **decorated,
            # Query-relevance score (0–1) from `rank_by_query_relevance`
            # — the rank driver, surfaced so the client can restore
            # "Best match" order after sorting by another key.
            "relevance": round(float(candidate.get("score") or 0.0), 4),
        }
        for candidate, decorated in zip(ranked_raw, _decorate_candidates(db, ranked_raw))
    ]
    yield {"type": "final", "items": ranked, "total": len(ranked)}

    # Personal fit: chip data on the same items, in the same order. It does
    # NOT reorder the list. A failure here costs the chips, never the list.
    try:
        scored = _personal_fit(db, raw_query, ranked_raw, ranked)
    except Exception as exc:  # the ranked list is already out
        logger.warning("Find & Add personal fit failed: %s", exc, exc_info=True)
        yield {"type": "personal_fit_error", "error": str(exc)}
        return
    yield {"type": "personal_fit", "items": scored}


def _personal_fit(
    db: sqlite3.Connection,
    raw_query: str,
    ranked_raw: list[dict],
    ranked: list[dict],
) -> list[dict]:
    """Score the ranked search results against the user's taste.

    Returns ``ranked`` with ``like_score`` and ``score_breakdown`` added, in the
    same order. The scorer inputs and the calibration are loaded once for the
    whole list, not once per result.
    """
    from alma.application.discovery.calibration import load_calibration

    (
        scorer_settings,
        preference_profile,
        positive_centroid,
        negative_centroid,
        positive_texts,
        negative_texts,
        lexical_profile,
    ) = _build_personal_scorer(db)
    calibration = load_calibration(db)

    candidate_texts: dict[str, str] = {}
    for idx, (candidate, decorated) in enumerate(zip(ranked_raw, ranked)):
        candidate_texts[str(idx)] = sim_module.build_similarity_text(
            {**decorated, "topics": candidate.get("topics") or []},
            conn=db,
            paper_topics=candidate.get("topics") or [],
        ) or ""

    lexical_details_by_idx: dict[str, dict] = {}
    if lexical_profile is not None and candidate_texts:
        # batch_compute_lexical_similarity logs and skips a channel it cannot compute.
        lexical_details_by_idx = sim_module.batch_compute_lexical_similarity(
            candidate_texts, lexical_profile
        )

    scored: list[dict] = []
    total = max(1, len(ranked))
    for idx, (candidate, decorated) in enumerate(zip(ranked_raw, ranked)):
        source_relevance = float(candidate.get("score") or 0.0) or max(
            0.0, 1.0 - (idx / total)
        )
        like_score, score_breakdown = _score_search_result(
            db=db,
            settings=scorer_settings,
            preference_profile=preference_profile,
            positive_centroid=positive_centroid,
            negative_centroid=negative_centroid,
            positive_texts=positive_texts,
            negative_texts=negative_texts,
            item={**decorated, "topics": candidate.get("topics") or []},
            source_relevance=source_relevance,
            source_key=raw_query,
            lexical_profile=lexical_profile,
            precomputed_lexical_details=lexical_details_by_idx.get(str(idx)),
            calibration=calibration,
        )
        scored.append(
            {
                **decorated,
                "like_score": round(float(like_score), 2),
                "score_breakdown": score_breakdown,
            }
        )
    # `scored` keeps rank_by_query_relevance order — do NOT re-sort by
    # like_score; personal fit is chip data, not the ranking.
    return scored


# Shared action -> rating contract. Matches ``alma.application.feed``.
# (See CLAUDE.md D6: imports / online-search save must use the same
# add/like/love/dislike -> 3/4/5/1 mapping Feed and Discovery do.)
# The rating contract has ONE owner. This module keeps its own bespoke
# `add_to_library` call (it forwards `default_reading_status` /
# `override_added_from`, which the connector needs), but the action→stars map
# itself must not be a fourth copy: a Find-and-add "Like" and a Feed "Like"
# have to mean the same thing forever.
_ONLINE_SEARCH_ACTION_RATINGS = paper_actions.ACTION_RATINGS

#: Bring a paper in without a verdict or a membership change (see `save_online_search_result`).
TRACK_ACTION = "track"


def _resolve_work_from_inputs(
    *,
    openalex_id: str | None,
    doi: str | None,
    link: str | None,
    title: str | None,
    query: str | None,
) -> tuple[dict | None, str]:
    """Return the best OpenAlex work for the given input fields (or None).

    The source is ``"doi"`` (`ASKED_DOI_SOURCE`) ONLY when OpenAlex answered the
    ``doi`` argument itself (``/works/doi:<doi>``). A DOI found inside a link or a
    query is tagged ``link:doi`` / ``query:doi``, so an asked-DOI alias can never
    come from a work some other input chose (`asked_doi_aliases`).
    """
    if openalex_id and str(openalex_id).strip():
        work = _fetch_work_by_openalex_id(str(openalex_id).strip())
        if work:
            return work, "openalex_id"
    if doi and str(doi).strip():
        work = _fetch_work_by_doi(str(doi).strip())
        if work:
            return work, ASKED_DOI_SOURCE
    if link and str(link).strip():
        work, source = _resolve_raw_work_for_query(str(link).strip())
        if work:
            return work, _not_asked(source, "link")
    if title and str(title).strip():
        work, source = _resolve_raw_work_for_query(f"title:{str(title).strip()}")
        if work:
            return work, _not_asked(source, "title")
    if query and str(query).strip():
        work, source = _resolve_raw_work_for_query(str(query).strip())
        return work, _not_asked(source, "query")
    return None, "not_found"


class WorkNotResolvedError(ValueError):
    """No provider knows the work asked for, and no candidate was given to fall back on.

    A ``ValueError`` like every other refusal of the save owner, so its callers
    keep working; a batch tells it apart to report the identifier as not resolved.
    """


#: The match source of a work OpenAlex returned for the asked ``doi`` argument, and only that.
ASKED_DOI_SOURCE = "doi"


def _not_asked(source: str, branch: str) -> str:
    """Tag an identifier found inside a link / title / query so it never reads as the asked DOI."""
    return f"{branch}:{source}" if source in (ASKED_DOI_SOURCE, "openalex_id") else source


def asked_doi_aliases(doi: str | None, match_source: str, *, source: str = "openalex") -> tuple[str, ...]:
    """The asked DOI to keep as an alias, or nothing. THE rule.

    Only a DOI OpenAlex itself answered (``/works/doi:<doi>`` -> match source
    `ASKED_DOI_SOURCE`) with an OpenAlex record (not a candidate fallback). The
    writer (`ingest._record_alias_dois`) then keeps it only when the stored work
    carries another DOI: that is the confirmed redirect to a merged work. A DOI
    sent next to an OpenAlex id, a link, a title or a query never becomes an
    alias of the work those chose (untrusted input, e.g. an Inbox message).
    """
    clean = normalize_doi(doi or "")
    if clean and match_source == ASKED_DOI_SOURCE and source == "openalex":
        return (clean,)
    return ()


def resolve_work_metadata(
    *,
    openalex_id: str | None = None,
    doi: str | None = None,
    title: str | None = None,
) -> dict | None:
    """Resolve display metadata for a work — READ ONLY (no DB, no writes).

    Used by the browser connector's ``/lookup`` to show a paper's real
    title in the popup *before* the user saves (e.g. on a PDF, where the
    page has no metadata but the URL carries a DOI). Returns a compact
    ``{title, authors, year, journal, doi, openalex_id}`` dict, or ``None``
    when the work can't be resolved upstream.
    """
    raw_work, _src = _resolve_work_from_inputs(
        openalex_id=openalex_id, doi=doi, link=None, title=title, query=None
    )
    if not raw_work:
        return None
    n = _normalize_work(raw_work)
    return {
        "title": n.get("title") or "",
        "authors": n.get("authors") or "",
        "year": n.get("year"),
        "journal": n.get("journal") or "",
        "doi": n.get("doi") or "",
        "openalex_id": n.get("openalex_id") or "",
    }


def resolve_work_for_ingest(
    *,
    openalex_id: str | None = None,
    doi: str | None = None,
    link: str | None = None,
    title: str | None = None,
) -> tuple[dict | None, str]:
    """Resolve a work to its FULL normalized form — READ ONLY (no DB, no writes).

    The ingest-shaped sibling of :func:`resolve_work_metadata`, which returns a
    deliberately compact display dict. Callers that intend to *land* the paper
    need everything `_normalize_work` produces (abstract, url, topics,
    publication_date, cited_by_count …) so they can hand it straight to
    THE paper writer (`application.ingest.persist`).

    Exists so the Inbox capture pipeline
    (:mod:`alma.application.inbound_capture`) can resolve a paper WITHOUT
    reaching for the private ``_resolve_work_from_inputs`` and without going
    through :func:`save_online_search_result` — the latter applies the
    add/like/love RATING contract and lands the paper in the Library, which is
    the wrong destination for a capture that has not been triaged yet.

    Returns ``(normalized_work | None, match_source)``. ``match_source`` names
    which input resolved it (``openalex_id`` / ``doi`` / a search source /
    ``not_found``) so the caller can record how confident the match is.
    """
    raw_work, source = _resolve_work_from_inputs(
        openalex_id=openalex_id, doi=doi, link=link, title=title, query=None
    )
    if not raw_work:
        return None, source
    return _normalize_work(raw_work), source


def save_online_search_result(
    db: sqlite3.Connection,
    *,
    openalex_id: str | None = None,
    doi: str | None = None,
    link: str | None = None,
    title: str | None = None,
    query: str | None = None,
    candidate: dict | None = None,
    action: str = "add",
    added_from: str = "online_search",
    default_reading_status: str | None = None,
    override_added_from: bool = False,
    collection_name: str | None = None,
    collection_ids: list[str] | None = None,
    parent_job_id: str | None = None,
    added_at: str | None = None,
) -> dict:
    """Resolve a work + apply the shared add/like/love/dislike contract.

    Like, Love and Dislike rate only, through the one verdict owner
    (``paper_actions.apply_valence``): the paper lands as a rated, tracked
    row and a dislike never dismisses (D3/D6).

    Canonical ingest path for the unified Find-and-add surface (Discovery
    + Import Online tab). Maps ``action`` to the ``3/4/5/1`` rating used
    everywhere else; only ``add`` lands the paper in Library. Already-saved
    papers get a **monotonic rating upgrade** on add — add-after-love never
    downgrades a loved paper to ``3``.

    Resolution order:
      1. OpenAlex via ``openalex_id`` / ``doi`` / ``link`` / ``title`` /
         ``query`` — preferred because OpenAlex is the enrichment source.
      2. When OpenAlex misses and a ``candidate`` dict is supplied (the
         multi-source search result from Semantic Scholar / Crossref /
         arXiv / bioRxiv), the paper is upserted directly from the
         candidate metadata via the shared feed upsert helper. The
         background enrichment job will top up OpenAlex-specific fields
         when available.

    ``default_reading_status`` is forwarded to ``add_to_library`` for the
    add/like/love path so a caller can land the paper directly on the
    reading list (``'reading'``) instead of the untriaged library
    (``None``). It is only applied when the paper has no reading status
    yet (``add_to_library`` never overwrites an existing one).

    ``override_added_from`` is forwarded to ``add_to_library``: when True
    the supplied ``added_from`` wins even over an existing non-empty
    provenance. Used by deliberate, explicit save surfaces (e.g. the
    browser connector) so their provenance isn't masked by the ``'feed'``
    stamp the candidate-fallback upsert applies to brand-new rows.

    ``collection_name`` — when set and the paper lands in Library (the
    add/like/love path), the named local collection is created/found and
    the paper is added to it. Reuses the importer's collection helpers and
    runs INSIDE the same write unit, so the collection row + membership
    commit atomically with the library save. Ignored for dislike (nothing
    is saved to group).

    ``parent_job_id`` — the background job running this save, forwarded to
    ``add_to_library`` so the enrichment it schedules nests under that job
    in Activity.

    ``action='track'`` brings the paper in with NO verdict and NO membership
    change: a tracked row (or the row it already is), no rating, no feedback
    event; ``default_reading_status`` still puts it on the reading list. It is
    how a paper the user kept outside the Library (reading list, dismissed)
    comes back on a rebuild (ledger 118 decisions 0c/0d).

    ``added_at`` restores the date of an earlier save (a rebuild from an older
    database); forwarded to ``add_to_library``, which uses it only for the
    transition into the Library. ``None`` = now.

    The DOI asked for is kept as an alias of the stored paper when OpenAlex
    answered it with another work (``IngestItem.alias_dois``).

    Returns the saved paper row with ``match_source``, ``action``, ``rating``,
    ``was_in_library`` (the paper was in the Library before this save) and
    ``openalex_error`` (the OpenAlex failure the candidate fallback covered, or
    None). Raises `WorkNotResolvedError` when nothing resolved the work, and
    `SourceRequestError` when OpenAlex failed and there is no candidate.
    """
    action = (action or "add").strip().lower()
    if action not in _ONLINE_SEARCH_ACTION_RATINGS and action != TRACK_ACTION:
        raise ValueError(f"Invalid action: {action!r}")

    # An OpenAlex failure (a refused key, a rate limit, a 5xx, a malformed
    # answer) is not "no such work", so without a candidate it still raises.
    # A save that carries its own metadata (``candidate``) does not need
    # OpenAlex: it falls back on the candidate, the failure is logged, and the
    # outcome names it (``openalex_error``).
    openalex_error: str | None = None
    try:
        raw_work, match_source = _resolve_work_from_inputs(
            openalex_id=openalex_id,
            doi=doi,
            link=link,
            title=title,
            query=query,
        )
    except SourceRequestError as exc:
        if not candidate:
            raise
        logger.warning("OpenAlex failed on a save; saving the candidate's own metadata: %s", exc)
        raw_work, match_source, openalex_error = None, "not_found", str(exc)
    # Normalization is pure CPU (no network) — fine to do before the unit.
    normalized: dict = _normalize_work(raw_work) if raw_work is not None else {}

    def _persist() -> tuple[str, str, int]:
        # One atomic write unit (writer gate + BEGIN IMMEDIATE + retry).
        # All network I/O already happened in `_resolve_work_from_inputs`
        # above; the unit only touches the DB. add_to_library defers its
        # enrichment scheduling past the gate.
        selected_collection_ids: list[str] = []
        if collection_ids:
            # Validate before candidate upsert or Library mutation.
            selected_collection_ids = list(
                dict.fromkeys(str(value or "").strip() for value in collection_ids)
            )
            selected_collection_ids = [value for value in selected_collection_ids if value]
            placeholders = ",".join("?" for _ in selected_collection_ids)
            found = {
                str(row["id"])
                for row in db.execute(
                    f"SELECT id FROM collections WHERE id IN ({placeholders})",
                    selected_collection_ids,
                ).fetchall()
            }
            missing = [value for value in selected_collection_ids if value not in found]
            if missing:
                raise ValueError(f"Collection not found: {', '.join(missing)}")

        ms = match_source
        pid: str | None = None

        def _store(work: dict, source: str) -> str | None:
            # THE paper writer; the save targets the group root it settled on.
            [result] = persist(
                db,
                [IngestItem(work=work, source=source, alias_dois=asked_doi_aliases(doi, match_source, source=source))],
                tier="full",
                origin=added_from or "online_search",
                path="online_save",
                parent_job_id=parent_job_id,
            ).results
            return result.root_id

        if raw_work is not None:
            _ensure_schema(db)
            pid = _store(normalized, "openalex")

        if not pid:
            # Fall back to the multi-source candidate when OpenAlex can't
            # resolve the paper: the writer dedups it and fills whatever
            # metadata the source provided; enrichment fills the rest later.
            if candidate:
                pid = _store(dict(candidate), str(candidate.get("source_api") or "").strip())
                ms = (
                    str(candidate.get("source_api") or "").strip()
                    or (
                        candidate.get("source_apis")[0]
                        if isinstance(candidate.get("source_apis"), list)
                        and candidate.get("source_apis")
                        else ""
                    )
                    or "multi_source"
                )
            if not pid:
                raise WorkNotResolvedError(
                    "Could not resolve the paper — missing OpenAlex match and "
                    "no candidate metadata to fall back on."
                )

        # A work no action may land on (an orphan component: a correction whose
        # article, or a figure whose paper, is not in the corpus) is stored, but
        # the save says so instead of reporting a save that did nothing (ledger 119).
        from alma.core.paper_groups import resolve_action_paper_id

        if resolve_action_paper_id(db, pid) is None:
            kind = db.execute("SELECT component_type FROM papers WHERE id = ?", (pid,)).fetchone()
            kind_name = str((kind["component_type"] if kind else "") or "part of another paper")
            raise ValueError(
                f"This work is a {kind_name}, not a paper of its own, and the paper it belongs to "
                "is not in ALMa: nothing was saved. Save the paper itself (its own DOI or title)."
            )

        # Read before any verdict: was this paper in the Library before this save?
        was_in_library = paper_actions.state_before_action(db, pid)["status"] == "library"
        now = utcnow().isoformat()

        def _stamp_resolved() -> None:
            db.execute(
                """
                UPDATE papers
                SET openalex_resolution_status = 'openalex_resolved',
                    openalex_resolution_reason = ?,
                    openalex_resolution_updated_at = ?,
                    updated_at = ?
                WHERE id = ?
                """,
                (f"{added_from}:{ms}", now, now, pid),
            )

        if action == TRACK_ACTION:
            # No verdict, no membership change: only the provenance a deliberate
            # caller names and the reading list (its own axis, D2).
            if override_added_from:
                db.execute("UPDATE papers SET added_from = ? WHERE id = ? AND status <> 'library'", (added_from, pid))
            if default_reading_status:
                current = db.execute("SELECT reading_status FROM papers WHERE id = ?", (pid,)).fetchone()
                if not str((current["reading_status"] if current else "") or "").strip():
                    paper_actions.set_reading_status(db, pid, default_reading_status)
            _stamp_resolved()
            row = db.execute("SELECT rating FROM papers WHERE id = ?", (pid,)).fetchone()
            return pid, ms, int((row["rating"] if row else 0) or 0), was_in_library

        target_rating = _ONLINE_SEARCH_ACTION_RATINGS[action]
        previous = paper_actions.state_before_action(db, pid)
        current_rating = previous["rating"]
        eff = target_rating

        coll = (collection_name or "").strip()
        if action == "add":
            # Monotonic rating upgrade — never downgrade a saved paper.
            eff = max(current_rating, target_rating)
            library_app.add_to_library(
                db,
                pid,
                rating=eff,
                added_from=added_from,
                default_reading_status=default_reading_status,
                override_added_from=override_added_from,
                parent_job_id=parent_job_id,
                added_at=added_at,
            )
            for collection_id in selected_collection_ids:
                library_app.insert_collection_item(db, collection_id, pid)
            # Optionally group the newly-saved paper into a local collection.
            # Runs inside this write unit (writer gate held) so the collection
            # row + membership commit atomically with the library save. Uses the
            # application-layer collection helpers (plain INSERTs, no commit) so
            # this path doesn't reach across into importer internals.
            if coll:
                collection_id = library_app.find_or_create_collection(db, coll)
                library_app.insert_collection_item(db, collection_id, pid)
        else:  # like, love, dislike
            # Rate only (D6): a verdict from search is not a save, and a
            # dislike neither dismisses nor demotes (D3). The ONE verdict owner
            # writes the rating, so dislike is 1 star here as everywhere else.
            eff = paper_actions.apply_valence(db, pid, action, added_from=added_from)["rating"]
            if override_added_from:
                # Nothing saved it to stamp this, and an upsert may have said `feed`.
                db.execute("UPDATE papers SET added_from = ? WHERE id = ?", (added_from, pid))
            if action != "dislike" and default_reading_status and not db.execute(
                "SELECT reading_status FROM papers WHERE id = ?", (pid,)
            ).fetchone()["reading_status"]:
                # A request for the reading list is still honoured: reading is its own axis.
                paper_actions.set_reading_status(db, pid, default_reading_status)

        library_app.record_paper_feedback(
            db,
            pid,
            action=action,
            rating=eff,
            source_surface=added_from,
            previous=previous,
        )

        # NB: `publication_references` rows were already written by
        # `ingest.persist` → `upsert_work_sidecars`: every resolve path
        # selects `referenced_works` (`_WORKS_SELECT_FIELDS`), so a separate
        # referenced-works fetch here would be a redundant upstream round-trip
        # on the user-facing save path.

        _stamp_resolved()
        library_app.sync_surface_resolution(
            db,
            pid,
            action=action,
            source_surface=added_from,
        )
        return pid, ms, eff, was_in_library

    paper_id, match_source, effective_rating, was_in_library = run_write_unit(
        db, _persist, label="online_search_save"
    )

    row = db.execute("SELECT * FROM papers WHERE id = ?", (paper_id,)).fetchone()
    if not row:
        raise RuntimeError("Paper was upserted but could not be loaded")
    out = dict(row)
    out["match_source"] = match_source
    out["action"] = action
    out["rating"] = effective_rating
    out["was_in_library"] = was_in_library
    out["openalex_error"] = openalex_error
    return out
