"""Offline candidate-frontier construction and local reads.

Frontier rows are leads, not corpus papers. Network collection happens only in
the background builder; Discovery refreshes read these tables locally.
"""

from __future__ import annotations

import heapq
import json
import logging
import sqlite3
from collections import Counter
from collections.abc import Iterable, Iterator
from concurrent.futures import as_completed
from dataclasses import dataclass, field
from datetime import timedelta
from itertools import chain
from typing import Any

from alma.ai.embedding_sources import EMBEDDING_SOURCE_LOCAL, EMBEDDING_SOURCE_SEMANTIC_SCHOLAR
from alma.core.concurrency import bounded_thread_pool
from alma.core.db_write import write_in_timed_sections, write_section
from alma.core.fetch_outcome import SourceRequestError
from alma.core.http_sources import provider_lookup
from alma.core.rotation import RotationWindow, load_cursor, save_cursors, take_window
from alma.core.scoring_math import (
    MatchText,
    prepare_query_match_candidate,
    query_match_score_prepared,
    query_tokens,
)
from alma.core.sql_helpers import standalone_paper_sql, taste_paper_sql, taste_papers_cte
from alma.core.time import utcnow
from alma.core.utils import bare_openalex_work_id, candidate_dedup_key, chunked
from alma.core.vector_blob import VectorRefusedError, decode_vector, encode_vector
from alma.discovery import semantic_scholar
from alma.discovery.defaults import read_discovery_settings
from alma.openalex.client import (
    _normalize_work,
    batch_fetch_works_by_openalex_ids,
    list_works,
)
from alma.openalex.work_types import keep_ingested_works

DEFAULT_BUILD_LIMIT = 1500
DEFAULT_EXPIRY_DAYS = 30
#: Leads whose vector one build asks S2 for. About 1,300 new leads a day arrived
#: on a library of 730 papers, so half of this keeps up and the rest clears a backlog.
_VECTOR_LEADS_PER_BUILD = 3000
#: Leads per S2 request, and all the vector step needs of an answer: about 16 KB
#: a lead instead of 19, so 450 stay under S2's 10 MB per response.
_VECTOR_FETCH_BATCH = 450
_VECTOR_FIELDS = "paperId,embedding.specter_v2"
_DISCOVERY_QUERY_LIMIT = 6
_DISCOVERY_RESULTS_PER_QUERY = 40
# Network budgets per maintenance pass. Each is a rotating window over the whole
# pool, never a fixed top-N (`alma.core.rotation`).
_S2_RELATED_SEEDS = 6
#: Papers asked of S2's recommendations for the seeds: all that one call can give.
#: Asking 500 instead of 50 gave 373 papers a real library did not know, not 9.
_S2_RECOMMENDED_PAPERS = 500
#: How far back a build looks for works that cite a saved paper. Of 400 new works
#: 17% reached OpenAlex more than 30 days after their publication, 13% more than 60.
_CITING_WINDOW_DAYS = 60
#: Works listed at most per 100 saved papers; a real library of 730 papers had
#: about 2,000 in 60 days.
_CITING_LIST_CAP = 10_000

logger = logging.getLogger(__name__)

#: A lead's publication date as text, newest sorting highest; its year when that is all there is.
_PUBLISHED_SQL = (
    "COALESCE(NULLIF(json_extract(metadata, '$.publication_date'), ''), CAST(year AS TEXT), '')"
)
#: The lead has an id S2 can be asked with, the ids `s2_vectors.lookup_ids_for_row` reads.
_HAS_S2_ID_SQL = (
    "TRIM(COALESCE(doi, '') || COALESCE(s2_id, '') || COALESCE(json_extract(metadata, '$.pmid'), '') "
    "|| COALESCE(json_extract(metadata, '$.pmcid'), '') || COALESCE(json_extract(metadata, '$.mag_id'), '')) != ''"
)


@dataclass(frozen=True)
class FrontierBuildResult:
    candidates_considered: int
    rows_written: int
    vectors_written: int
    terminal_ids: int
    retryable_ids: int
    rotation: dict[str, dict[str, Any]] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "candidates_considered": self.candidates_considered,
            "rows_written": self.rows_written,
            "vectors_written": self.vectors_written,
            "terminal_ids": self.terminal_ids,
            "retryable_ids": self.retryable_ids,
            **({"rotation": self.rotation} if self.rotation else {}),
        }


@dataclass(frozen=True)
class FrontierSearchRow:
    """One frontier candidate with query-invariant text prepared once."""

    candidate: dict[str, Any]
    text: MatchText


def build_frontier_search_index(
    candidates: Iterable[dict[str, Any]],
    *,
    keep: tuple[str, ...] | None = None,
    vocabulary: frozenset[str] | None = None,
) -> list[FrontierSearchRow]:
    """Prepare frontier text once before a refresh's many branch queries.

    A Library refresh runs roughly 20–30 taste queries over the same frontier.
    Normalising title/authors/abstract inside every query made this O(queries ×
    frontier text); the index keeps comparisons identical while making text
    normalisation O(frontier text).

    ``keep`` names the only fields a row keeps of its candidate (a lean index,
    see `build_lean_frontier_index`); ``None`` keeps the candidate itself.
    ``vocabulary`` keeps only those words of its text
    (`prepare_query_match_candidate`).
    """
    return [
        FrontierSearchRow(
            candidate=(
                candidate
                if keep is None
                else {name: candidate[name] for name in keep if name in candidate}
            ),
            text=prepare_query_match_candidate(candidate, vocabulary=vocabulary),
        )
        for candidate in candidates
    ]


def run_frontier_maintenance(
    db: sqlite3.Connection,
    *,
    job_id: str | None = None,
) -> dict[str, dict[str, int]]:
    """THE frontier build sequence: coupling → discovery queries → vectors → clean-up.

    One owner, two triggers. The periodic citation-graph job and the Health
    task ``discovery_frontier`` (run on demand through
    ``POST /health/operations/discovery_frontier/run``) both call this, so the
    order of the phases and the commit discipline between them are
    stated once.

    Each phase gathers over HTTP with no transaction open, then writes its rows
    through the central writer in short sections (``write_in_timed_sections``),
    so no write transaction is ever open across network I/O or between phases,
    and no section holds the gate for long.

    Args:
        db: Open connection owned by the caller (a background runner's own
            connection, never a request's).
        job_id: Activity job to narrate into, when there is one.

    Returns:
        ``{phase_name: FrontierBuildResult.as_dict()}`` for the three gathering
        phases, and ``expired`` with the number of old leads deleted.
        ``discovery_frontier`` also carries its ``rotation`` record, the pool and
        cursors that reproduce which Library papers and topics this run used.
    """
    def _log(message: str, step: str, data: dict[str, Any] | None = None) -> None:
        if not job_id:
            return
        from alma.api.scheduler import add_job_log

        add_job_log(job_id, message, step=step, data=data)

    phases: dict[str, dict[str, int]] = {}

    coupling = build_frontier(db)
    phases["frontier"] = coupling.as_dict()
    _log(
        f"Bibliographic coupling: {coupling.rows_written} leads",
        "frontier",
        phases["frontier"],
    )

    discovery = build_discovery_frontier(db)
    phases["discovery_frontier"] = discovery.as_dict()
    _log(
        f"Query + taste frontier: {discovery.rows_written} leads",
        "discovery_frontier",
        phases["discovery_frontier"],
    )

    vectors = fill_frontier_vectors(db)
    phases["vectors"] = vectors.as_dict()
    _log(
        f"Vectors: {vectors.vectors_written} filled, "
        f"{vectors.terminal_ids} terminal, {vectors.retryable_ids} retryable",
        "vectors",
        phases["vectors"],
    )

    # Last, so that a lead this run found again has its new expiry first.
    deleted = delete_expired_leads(db)
    phases["expired"] = {"rows_deleted": deleted}
    _log(f"Expired leads: {deleted} deleted", "expired", phases["expired"])

    return phases


def coupling_candidates(
    db: sqlite3.Connection,
    *,
    min_overlap: int = 1,
) -> list[tuple[str, int]]:
    """Return every uncached work cited by Library papers, ordered by overlap."""

    rows = db.execute(
        f"""
        WITH {taste_papers_cte()}
        SELECT CAST(pr.referenced_work_id AS TEXT) AS rid,
               COUNT(DISTINCT pr.paper_id) AS overlap
        FROM taste_papers tp
        CROSS JOIN publication_references pr ON pr.paper_id = tp.id
        WHERE NOT EXISTS (
              SELECT 1 FROM papers q
              WHERE q.openalex_id = 'W' || pr.referenced_work_id
          )
          AND NOT EXISTS (
              SELECT 1 FROM discovery_frontier f
              WHERE f.openalex_id = 'W' || pr.referenced_work_id
                AND (f.expires_at IS NULL OR f.expires_at > ?)
          )
        GROUP BY pr.referenced_work_id
        HAVING overlap >= ?
        ORDER BY overlap DESC, pr.referenced_work_id ASC
        """,
        (utcnow().isoformat(), max(1, int(min_overlap))),
    ).fetchall()
    return [(str(row["rid"]), int(row["overlap"] or 0)) for row in rows]


def _coupling_window(
    db: sqlite3.Connection,
    *,
    limit: int,
    min_overlap: int = 1,
) -> RotationWindow:
    """One slice of the works to resolve.

    A work OpenAlex cannot resolve stays pending at its rank, so a fixed top-N
    would spend the whole budget on those works, run after run, and starve the
    references of low-overlap Library papers.
    """
    return take_window(
        coupling_candidates(db, min_overlap=min_overlap),
        name="frontier_coupling",
        budget=limit,
        cursor=load_cursor(db, "frontier_coupling"),
        key=lambda item: item[0],
    )


def build_frontier(
    db: sqlite3.Connection,
    *,
    limit: int = DEFAULT_BUILD_LIMIT,
    min_overlap: int = 1,
) -> FrontierBuildResult:
    """Resolve one resumable bibliographic-coupling slice into the frontier.

    Phase 1 gathers over OpenAlex with no transaction. Phase 2 performs one
    bounded DB write. Vector fill is a separate network/write phase so neither
    HTTP provider is called while SQLite owns a write lock.
    """

    window = _coupling_window(db, limit=limit, min_overlap=min_overlap)
    if not window.picked:
        return FrontierBuildResult(0, 0, 0, 0, 0, 0)

    overlap_by_work = {f"W{work_id}": overlap for work_id, overlap in window.picked}
    work_ids = list(overlap_by_work)

    # Network phase.
    raw_by_id = batch_fetch_works_by_openalex_ids(
        work_ids,
        batch_size=50,
        max_workers=4,
    )

    candidates_by_work: dict[str, dict[str, Any]] = {}
    for work_id in work_ids:
        raw = raw_by_id.get(work_id)
        if not raw:
            continue
        metadata = _frontier_metadata(_normalize_work(raw))
        if not metadata["title"]:
            continue
        metadata["coupling_count"] = int(overlap_by_work[work_id])
        metadata["source_api"] = "openalex"
        metadata["_field_provenance"] = {
            "coupling_count": ["local"],
        }
        candidates_by_work[work_id] = metadata

    # Resolve every local source edge before starting the canonical write.
    gathered: list[dict[str, Any]] = []
    if candidates_by_work:
        bare_ids = [work_id.removeprefix("W") for work_id in candidates_by_work]
        placeholders = ",".join("?" for _ in bare_ids)
        edge_rows = db.execute(
            f"""
            WITH {taste_papers_cte()}
            SELECT pr.paper_id, CAST(pr.referenced_work_id AS TEXT) AS rid
            FROM taste_papers tp
            CROSS JOIN publication_references pr ON pr.paper_id = tp.id
            WHERE CAST(pr.referenced_work_id AS TEXT) IN ({placeholders})
            """,
            bare_ids,
        ).fetchall()
        for row in edge_rows:
            candidate = candidates_by_work.get(f"W{row['rid']}")
            if not candidate:
                continue
            gathered.append(
                {
                    **candidate,
                }
            )

    # The cursor advances even when nothing resolved: that is the case rotation exists for.
    rows_written = persist_frontier_leads(db, gathered, [window])

    return FrontierBuildResult(
        candidates_considered=len(window.picked),
        rows_written=rows_written,
        vectors_written=0,
        terminal_ids=0,
        retryable_ids=0,
        rotation={window.name: window.record()},
    )


def build_discovery_frontier(
    db: sqlite3.Connection,
    *,
    query_limit: int = _DISCOVERY_QUERY_LIMIT,
    per_query_limit: int = _DISCOVERY_RESULTS_PER_QUERY,
) -> FrontierBuildResult:
    """Gather taste/query/S2 candidates offline and persist one bounded slice."""

    from alma.discovery import source_search

    settings = read_discovery_settings(db)
    query_rows = db.execute(
        f"""
        SELECT pt.term, SUM(COALESCE(pt.score, 0.0)) AS strength
        FROM publication_topics pt
        JOIN papers p ON p.id = pt.paper_id
        WHERE {taste_paper_sql('p')}
          AND COALESCE(TRIM(pt.term), '') != ''
          AND {standalone_paper_sql('p')}
        GROUP BY LOWER(TRIM(pt.term))
        ORDER BY strength DESC, pt.term
        """
    ).fetchall()
    topics = take_window(
        [str(row["term"]).strip() for row in query_rows if row["term"]],
        name="frontier_topics",
        budget=max(1, int(query_limit)),
        cursor=load_cursor(db, "frontier_topics"),
    )
    queries = list(topics.picked)
    windows: list[RotationWindow] = [topics]
    served: list[RotationWindow] = []

    def _search(query: str) -> tuple[list[dict], bool]:
        # A query counts as answered when any source answered it: an empty list
        # from one is still a real result while another sits out a rate limit.
        return provider_lookup(
            lambda: source_search.search_across_sources(
                query,
                limit=max(1, int(per_query_limit)),
                from_year=utcnow().year - 6,
                settings=settings,
                mode="core",
                temperature=0.28,
                lane_deadline_s=20.0,
            )
        )

    gathered: list[dict] = []
    if queries:
        answered_queries: set[str] = set()
        pool = bounded_thread_pool(
            min(3, len(queries)),
            thread_name_prefix="frontier-query",
        )
        try:
            future_map = {pool.submit(_search, query): query for query in queries}
            for future in as_completed(future_map):
                query = future_map[future]
                try:
                    candidates, answered = future.result()
                except Exception as exc:
                    logger.warning(
                        "Frontier query failed for %r: %s",
                        query,
                        exc,
                    )
                    candidates, answered = [], False
                if answered:
                    answered_queries.add(query)
                for candidate in candidates:
                    gathered.append(
                        {
                            **candidate,
                        }
                    )
        finally:
            pool.shutdown(wait=False)
        if topics.served_by(answered_queries):
            served.append(topics)

    seed_pools = _s2_seed_pools(db)
    positive, negative = _s2_seed_windows(db, seed_pools)
    windows += [positive, negative]
    if positive.picked:
        recommended, answered = provider_lookup(
            lambda: semantic_scholar.recommend_from_seeds(
                list(positive.picked),
                list(negative.picked),
                limit=_S2_RECOMMENDED_PAPERS,
            )
        )
        if answered:
            served += [positive, negative]
        for candidate in recommended:
            gathered.append(
                {
                    **candidate,
                }
            )

        related = take_window(
            seed_pools[0],
            name="s2_paper_neighbours",
            budget=_S2_RELATED_SEEDS,
            cursor=load_cursor(db, "s2_paper_neighbours"),
        )
        windows.append(related)
        answered_seeds: set[str] = set()
        for seed_id in related.picked:
            candidates, answered = provider_lookup(
                lambda: semantic_scholar.recommend_for_paper(
                    seed_id,
                    limit=max(20, int(per_query_limit)),
                    pool=semantic_scholar.RECOMMENDATION_POOL_CS_ALL_YEARS,
                )
            )
            if answered:
                answered_seeds.add(seed_id)
            for candidate in candidates:
                gathered.append(
                    {
                        **candidate,
                    }
                )
        if related.served_by(answered_seeds):
            served.append(related)

    # Reverse citation neighbourhood: foundational/reference candidates alone
    # miss newer work that builds on the user's papers.
    gathered += new_citing_works(db)

    # Only a source that answered moves on: a failed call keeps its window, in
    # the same transaction as the leads it produced.
    rows_written = persist_frontier_leads(db, gathered, served)
    return FrontierBuildResult(
        candidates_considered=len(gathered),
        rows_written=rows_written,
        vectors_written=0,
        terminal_ids=0,
        retryable_ids=0,
        rotation={
            window.name: {**window.record(), "served": window in served}
            for window in windows
        },
    )


#: One frontier row in, merged with the stored one: counts keep their maximum,
#: a stored vector and S2 id survive a lead that has none. S2's last answer
#: (`last_error`, `terminal_at`) is not touched: a lead found again every day
#: would otherwise be asked again every day.
_FRONTIER_UPSERT_SQL = """
INSERT INTO discovery_frontier (
    frontier_key, title, authors, doi, openalex_id, s2_id, year,
    venue, cited_by_count, coupling_count, metadata, vector,
    vector_model, field_provenance, first_seen_at, last_seen_at,
    expires_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(frontier_key) DO UPDATE SET
    title = excluded.title,
    authors = excluded.authors,
    doi = excluded.doi,
    openalex_id = excluded.openalex_id,
    s2_id = COALESCE(NULLIF(excluded.s2_id, ''), discovery_frontier.s2_id),
    year = excluded.year,
    venue = excluded.venue,
    cited_by_count = MAX(
        discovery_frontier.cited_by_count,
        excluded.cited_by_count
    ),
    coupling_count = MAX(
        discovery_frontier.coupling_count,
        excluded.coupling_count
    ),
    metadata = excluded.metadata,
    vector = COALESCE(excluded.vector, discovery_frontier.vector),
    vector_model = COALESCE(
        excluded.vector_model,
        discovery_frontier.vector_model
    ),
    field_provenance = excluded.field_provenance,
    last_seen_at = excluded.last_seen_at,
    expires_at = excluded.expires_at
"""


def persist_frontier_leads(
    db: sqlite3.Connection,
    candidates: Iterable[dict],
    windows: Iterable[RotationWindow],
) -> int:
    """Write gathered leads, then advance their rotation cursors.

    The one write path of the two lead-building phases, called after every
    network call of the phase has returned. The leads are written first, in
    short gated sections (:func:`upsert_frontier_candidates`); the cursors move
    only after all of them are stored, so a run cut short leaves its window to
    be asked again (the upsert is idempotent).

    Returns:
        The number of frontier rows written.
    """
    written = upsert_frontier_candidates(db, candidates)
    with write_section(db, label="discovery frontier cursors"):
        save_cursors(db, windows)
    return written


def upsert_frontier_candidates(
    db: sqlite3.Connection,
    candidates: Iterable[dict],
) -> int:
    """Canonical persistence route for heterogeneous frontier candidates.

    Reads the stored rows and merges each candidate into its row WITHOUT the
    writer gate (WAL reads take no lock), then writes the merged rows through
    ``write_in_timed_sections``: each section holds the gate for about
    ``WRITE_SECTION_BUDGET_S`` and commits. Only the frontier build writes
    ``discovery_frontier`` rows, so nothing else changes a row between its read
    and its write.
    """

    prepared: dict[str, dict] = {}
    for raw in candidates:
        if not isinstance(raw, dict):
            continue
        candidate = {
            key: value
            for key, value in raw.items()
            if key
            not in {
                "retrieval_hits",
            }
        }
        title = str(candidate.get("title") or "").strip()
        if not title:
            continue
        candidate["openalex_id"] = bare_openalex_work_id(
            candidate.get("openalex_id"), keep_other_ids=True
        )
        frontier_key = candidate_dedup_key(candidate)
        if frontier_key in {"url:", "title:"}:
            continue
        source_api = str(candidate.get("source_api") or "unknown").strip()
        raw_source_apis = candidate.get("source_apis")
        source_apis = [
            str(value).strip()
            for value in (
                raw_source_apis if isinstance(raw_source_apis, list) else []
            )
            if str(value).strip()
        ]
        if source_api not in source_apis:
            source_apis.append(source_api)
        candidate["source_apis"] = source_apis
        declared_provenance = raw.get("_field_provenance")
        provenance = {
            field: list(source_apis)
            for field, value in candidate.items()
            if not field.startswith("_")
            and value not in (None, "", [], {})
        }
        if isinstance(declared_provenance, dict):
            for field, values in declared_provenance.items():
                normalized = [
                    str(value).strip()
                    for value in (
                        values if isinstance(values, list) else [values]
                    )
                    if str(value).strip()
                ]
                if normalized:
                    provenance[str(field)] = normalized
        candidate["_field_provenance"] = provenance
        existing = prepared.get(frontier_key)
        prepared[frontier_key] = (
            _merge_frontier_metadata(existing, candidate)
            if existing is not None
            else candidate
        )
    if not prepared:
        return 0

    keys = list(prepared)
    for offset in range(0, len(keys), 400):
        chunk = keys[offset : offset + 400]
        placeholders = ",".join("?" for _ in chunk)
        rows = db.execute(
            f"""
            SELECT frontier_key, metadata, field_provenance
            FROM discovery_frontier
            WHERE frontier_key IN ({placeholders})
            """,
            chunk,
        ).fetchall()
        for row in rows:
            try:
                existing = json.loads(row["metadata"] or "{}")
            except (TypeError, ValueError):
                existing = {}
            if isinstance(existing, dict):
                key = str(row["frontier_key"])
                try:
                    existing_provenance = json.loads(
                        row["field_provenance"] or "{}"
                    )
                except (TypeError, ValueError):
                    existing_provenance = {}
                if isinstance(existing_provenance, dict):
                    existing["_field_provenance"] = existing_provenance
                prepared[key] = _merge_frontier_metadata(
                    existing,
                    prepared[key],
                )

    now = utcnow()
    observed_at = now.isoformat()
    expires_at = (now + timedelta(days=DEFAULT_EXPIRY_DAYS)).isoformat()
    frontier_rows: list[tuple[Any, ...]] = []
    for frontier_key, candidate in prepared.items():
        vector = candidate.get("specter2_embedding")
        model = str(candidate.get("specter2_model") or "").strip()
        # Only an S2 SPECTER2 vector is stored; a refused one leaves the lead
        # without its vector (logged with the reason).
        vector_blob = (
            _frontier_vector_blob(frontier_key, vector, model)
            if isinstance(vector, list) and vector and model == semantic_scholar.S2_SPECTER2_MODEL
            else None
        )
        provenance = candidate.get("_field_provenance") or {}
        stored_candidate = dict(candidate)
        stored_candidate.pop("specter2_embedding", None)
        stored_candidate.pop("_field_provenance", None)
        frontier_rows.append(
            (
                frontier_key,
                str(candidate.get("title") or "").strip(),
                str(candidate.get("authors") or "").strip(),
                str(candidate.get("doi") or "").strip(),
                str(candidate.get("openalex_id") or "").strip(),
                str(candidate.get("semantic_scholar_id") or "").strip(),
                candidate.get("year"),
                str(candidate.get("journal") or "").strip(),
                int(candidate.get("cited_by_count") or 0),
                int(candidate.get("coupling_count") or 0),
                json.dumps(
                    stored_candidate,
                    ensure_ascii=False,
                    separators=(",", ":"),
                ),
                vector_blob,
                model or None,
                json.dumps(provenance, ensure_ascii=False, separators=(",", ":")),
                observed_at,
                observed_at,
                expires_at,
            )
        )
    return write_in_timed_sections(
        db,
        frontier_rows,
        lambda row: db.execute(_FRONTIER_UPSERT_SQL, row),
        label="discovery frontier leads",
    )


def pending_vector_leads(
    db: sqlite3.Connection,
    *,
    limit: int = _VECTOR_LEADS_PER_BUILD,
) -> list[tuple[str, list[str]]]:
    """The live leads S2 is asked about now, each with its lookup ids, best first.

    The ids follow the rule of stored papers (`s2_vectors.lookup_ids_for_row`):
    the S2 id and the DOI, and in a place either leaves free the PubMed, PMC or
    MAG id. A lead with none of them is left out in SQL: it would hold its place
    for good. One whose only id is malformed comes with an empty list.

    A lead S2 has answered without a vector is asked again by the rule of stored
    papers (`s2_dispatch.s2_answer_recheck_sql`); a lead with no answer yet, or
    an answer this version does not know, is asked now.

    Two orders take turns, so each is sure of half the places and none stays
    empty: the works most cited by the Library, and the newest papers, which
    usually have a coupling count of 0 and would wait behind all the others.
    Among the cited works a lead asked again comes after every lead never asked:
    the answers of one run fall due together and would fill a later run.
    """
    # Lazy: s2_dispatch reaches this module through the corpus services.
    from alma.services.s2_dispatch import s2_answer_open_sql
    from alma.services.s2_vectors import lookup_ids_for_row

    open_sql = s2_answer_open_sql(
        status="last_error",
        answered_at="terminal_at",
        published="json_extract(metadata, '$.publication_date')",
    )
    rows = db.execute(
        f"""
        WITH due AS (
            SELECT frontier_key, s2_id AS semantic_scholar_id, doi,
                   json_extract(metadata, '$.pmid') AS pmid,
                   json_extract(metadata, '$.pmcid') AS pmcid,
                   json_extract(metadata, '$.mag_id') AS mag_id,
                   ROW_NUMBER() OVER (
                       ORDER BY terminal_at IS NOT NULL, coupling_count DESC,
                                first_seen_at ASC, frontier_key
                   ) AS strongest,
                   ROW_NUMBER() OVER (
                       ORDER BY {_PUBLISHED_SQL} DESC, first_seen_at DESC, frontier_key
                   ) AS newest
            FROM discovery_frontier
            WHERE vector IS NULL
              AND (expires_at IS NULL OR expires_at > ?)
              AND {_HAS_S2_ID_SQL}
              AND {open_sql}
        )
        SELECT frontier_key, semantic_scholar_id, doi, pmid, pmcid, mag_id
        FROM due
        ORDER BY MIN(strongest, newest), newest
        LIMIT ?
        """,
        (utcnow().isoformat(), max(1, int(limit))),
    ).fetchall()
    return [(str(row["frontier_key"]), lookup_ids_for_row(row)) for row in rows]


def fill_frontier_vectors(
    db: sqlite3.Connection,
    *,
    limit: int = _VECTOR_LEADS_PER_BUILD,
) -> FrontierBuildResult:
    """Ask S2 for the vectors of the leads that are due, one request at a time.

    Every request's answers are written, in short gated sections, before the next
    request is sent, so memory holds one request's vectors whatever the limit. No
    section is open during a request. The first id of every lead goes first;
    a lead S2 does not find by it is asked by its second id afterwards, and only
    then counts as not found.
    """
    leads = pending_vector_leads(db, limit=limit)
    # A malformed DOI would only cost a sure 400: final until the row leaves.
    malformed = [key for key, ids in leads if not ids]
    writes = _vector_answer_writes(malformed, status="bad_local_doi", answered_at=utcnow().isoformat())
    write_in_timed_sections(db, writes, lambda write: db.execute(*write), label="discovery frontier vectors")

    counts: Counter[str] = Counter()
    not_found: set[str] = set()  # leads S2 did not find by an earlier id
    waiting = [(key, ids) for key, ids in leads if ids]
    while waiting:
        next_id: list[tuple[str, list[str]]] = []
        for chunk in chunked(waiting, _VECTOR_FETCH_BATCH):
            outcome = semantic_scholar.fetch_vectors_for_identifiers(
                [ids[0] for _, ids in chunk],
                batch_size=_VECTOR_FETCH_BATCH,
                fields=_VECTOR_FIELDS,
            )
            now = utcnow().isoformat()
            writes = []
            for key, ids in chunk:
                paper = outcome.rows_by_requested_id.get(ids[0])
                if paper is not None:
                    write = _vector_write(key, paper, observed_at=now)
                    counts["vector"] += write is not None
                    writes += [write] if write else _vector_answer_writes([key], status="missing_vector", answered_at=now)
                elif ids[0] not in outcome.terminal_ids:
                    counts["retryable"] += 1
                    writes += _vector_answer_writes([key], status="retryable_vector_fetch", answered_at=None)
                else:
                    if ids[0] in outcome.not_found_ids:
                        not_found.add(key)
                    if len(ids) > 1:
                        next_id.append((key, ids[1:]))
                        continue
                    counts["terminal"] += 1
                    status = "unmatched" if key in not_found else "lookup_error"
                    writes += _vector_answer_writes([key], status=status, answered_at=now)
            write_in_timed_sections(db, writes, lambda write: db.execute(*write), label="discovery frontier vectors")
            if outcome.stopped:  # the key or the request itself is refused: nothing more can succeed
                next_id = []
                break
        waiting = next_id
    return FrontierBuildResult(
        candidates_considered=len(leads),
        rows_written=0,
        vectors_written=counts["vector"],
        terminal_ids=counts["terminal"],
        retryable_ids=counts["retryable"],
    )


def _vector_write(
    frontier_key: str, paper: dict[str, Any], *, observed_at: str
) -> tuple[str, tuple] | None:
    """The write that stores S2's vector of one lead, or None when S2 has none we can use."""
    vector = semantic_scholar.extract_specter2_vector(paper)
    if not vector:
        return None
    model = str(
        paper.get("specter2_model")
        or ((paper.get("embedding") or {}).get("model"))
        or semantic_scholar.S2_SPECTER2_MODEL
    ).strip()
    # A refused vector is not written: the lead stays without it (logged).
    blob = _frontier_vector_blob(frontier_key, vector, model)
    if blob is None:
        return None
    s2_id = str(paper.get("paperId") or "").strip()
    return _FRONTIER_VECTOR_SQL, (blob, model, s2_id, observed_at, frontier_key)


def leads_without_s2_vector(db: sqlite3.Connection, *, limit: int) -> list[sqlite3.Row]:
    """Live leads S2 has nothing for, with a title and an abstract to embed, newest papers first.

    S2 has nothing when it answered without a vector, or when the lead has no id
    it can be asked with. A lead that still waits to be asked is not returned.
    """
    from alma.services.s2_vectors import TERMINAL_FETCH_STATUSES

    answers = sorted(TERMINAL_FETCH_STATUSES)
    return db.execute(
        f"""
        SELECT frontier_key, title, json_extract(metadata, '$.abstract') AS abstract
        FROM discovery_frontier
        WHERE vector IS NULL
          AND (expires_at IS NULL OR expires_at > ?)
          AND TRIM(COALESCE(json_extract(metadata, '$.abstract'), '')) != ''
          AND (last_error IN ({",".join("?" for _ in answers)}) OR NOT ({_HAS_S2_ID_SQL}))
        ORDER BY {_PUBLISHED_SQL} DESC, first_seen_at DESC, frontier_key
        LIMIT ?
        """,
        (utcnow().isoformat(), *answers, max(1, int(limit))),
    ).fetchall()


def store_local_lead_vector(
    db: sqlite3.Connection, frontier_key: str, vector: list[float], *, model: str
) -> bool:
    """Store a locally computed vector of one lead; the caller holds the write section.

    A vector that arrived from S2 meanwhile stays. Returns whether it was stored.
    """
    blob = _frontier_vector_blob(frontier_key, vector, model)
    if blob is None:
        return False
    cursor = db.execute(
        """
        UPDATE discovery_frontier
           SET vector = ?, vector_model = ?,
               field_provenance = json_set(field_provenance, '$.vector', json_array(?))
         WHERE frontier_key = ? AND vector IS NULL
        """,
        (blob, model, EMBEDDING_SOURCE_LOCAL, frontier_key),
    )
    return cursor.rowcount > 0


def delete_expired_leads(db: sqlite3.Connection) -> int:
    """Delete the leads that expired one more lead life ago; return how many.

    Every reader skips an expired lead, so this only frees space. The wait keeps
    what a lead found again would reuse: an expired work the Library cites goes
    back to the coupling step, which names it again within days, and the upsert
    then keeps its stored vector and S2's last answer. The keys are read without
    the writer gate; each delete repeats the condition, so a lead renewed in
    between stays. A lead without an expiry is never deleted.
    """
    cutoff = (utcnow() - timedelta(days=DEFAULT_EXPIRY_DAYS)).isoformat()
    keys = [
        str(row["frontier_key"])
        for row in db.execute(
            "SELECT frontier_key FROM discovery_frontier WHERE expires_at <= ?", (cutoff,)
        ).fetchall()
    ]
    return write_in_timed_sections(
        db,
        keys,
        lambda key: db.execute(
            "DELETE FROM discovery_frontier WHERE frontier_key = ? AND expires_at <= ?", (key, cutoff)
        ),
        label="discovery frontier expired leads",
    )


def _frontier_vector_blob(lead: str, vector: list[float], model: str) -> bytes | None:
    """Encode a lead's vector for storage, or None with a warning when it is refused.

    The one writer-side check of frontier vectors, shared by the candidate
    upsert and the vector fill: the vector must pass
    `vector_blob.validate_vector` for its model. A refused vector leaves the
    lead without its vector, and the log names the lead and the reason.

    Parameters
    ----------
    lead : str
        The frontier key or lookup identifier, for the log.
    vector : list of float
        The vector to store.
    model : str
        The model key the vector is stored under.

    Returns
    -------
    bytes or None
        The storage bytes, or None when the vector is refused.
    """
    try:
        return encode_vector(vector, model=model)
    except VectorRefusedError as exc:
        logger.warning("frontier lead %s: vector not stored (%s)", lead, exc.reason)
        return None


def _stored_frontier_vector(row: sqlite3.Row) -> Any | None:
    """Decode a lead's stored vector, or None with a warning when the blob is unreadable.

    The one reader of ``discovery_frontier.vector`` for both routes (the vector
    lane and the lexical/external read-back), so a bad row is handled the same
    way everywhere: the lead stays a candidate without its vector, and the log
    names it, instead of one row stopping a lane or vanishing silently.

    Parameters
    ----------
    row : sqlite3.Row
        A ``discovery_frontier`` row with ``frontier_key`` and ``vector``.

    Returns
    -------
    numpy.ndarray or None
        The decoded vector, or None when the blob cannot be decoded.
    """
    try:
        return decode_vector(row["vector"])
    except (TypeError, ValueError) as exc:
        logger.warning("frontier lead %s: stored vector unreadable (%s)", row["frontier_key"], exc)
        return None


def load_frontier_vectors(db: sqlite3.Connection, *, model: str) -> list[tuple[str, Any, str]]:
    """Key, vector and publication date of every live lead in exactly one embedding space.

    Only the vectors: a search compares them all and shows a few, whose full
    leads `load_frontier_candidates` reads back. Decoding every lead with its
    vector as a Python list took ~500 MB for 11,000 leads.
    """

    rows = db.execute(
        """
        SELECT frontier_key, vector,
               CASE WHEN json_valid(metadata) THEN json_extract(metadata, '$.publication_date') END AS published
        FROM discovery_frontier
        WHERE vector IS NOT NULL
          AND vector_model = ?
          AND (expires_at IS NULL OR expires_at > ?)
        """,
        (model, utcnow().isoformat()),
    )
    leads = (
        (str(row["frontier_key"]), _stored_frontier_vector(row), str(row["published"] or ""))
        for row in rows
    )
    return [lead for lead in leads if lead[1] is not None]


def new_lead_references(db: sqlite3.Connection, *, published_since: str) -> dict[str, list[str]]:
    """Key and reference list (OpenAlex work ids) of the live leads published since a date.

    A lead without a stored list has an empty one. A lead without a publication
    date is not known to be new and is left out.
    """
    rows = db.execute(
        """
        SELECT frontier_key, json_extract(metadata, '$.referenced_works') AS works
        FROM discovery_frontier
        WHERE (expires_at IS NULL OR expires_at > ?)
          AND json_valid(metadata)
          AND json_extract(metadata, '$.publication_date') >= ?
        """,
        (utcnow().isoformat(), published_since),
    )
    return {
        str(row["frontier_key"]): [
            bare_openalex_work_id(work) for work in json.loads(row["works"] or "[]")
        ]
        for row in rows
    }


def _live_lead_rows(
    db: sqlite3.Connection, frontier_keys: Iterable[str], *, columns: str
) -> Iterator[sqlite3.Row]:
    """``columns`` of the live leads among ``frontier_keys``, in bounded SQL chunks."""
    keys = list(dict.fromkeys(str(key) for key in frontier_keys if str(key)))
    for chunk in chunked(keys, 400):
        marks = ",".join("?" for _ in chunk)
        yield from db.execute(
            f"""
            SELECT {columns}
            FROM discovery_frontier
            WHERE frontier_key IN ({marks})
              AND (expires_at IS NULL OR expires_at > ?)
            """,
            [*chunk, utcnow().isoformat()],
        ).fetchall()


def iter_frontier_candidates(
    db: sqlite3.Connection,
    frontier_keys: Iterable[str],
) -> Iterator[dict[str, Any]]:
    """Rich live candidate rows by canonical key, one at a time, in bounded SQL chunks.

    A generator so a reader that only scores leads (the lexical lane) never
    holds the decoded frontier: one lead's metadata is ~6 KB of JSON and
    ~30 KB once decoded, ~280 MB for 9k live leads (task 111).

    A lead with a stored vector carries it as ``specter2_embedding`` and
    ``specter2_model``, as the vector lane's pool does, so a lead found by the
    lexical or external route is scored with its vector too (task 127
    finding 7b).
    """

    rows = _live_lead_rows(
        db,
        frontier_keys,
        columns="""frontier_key, title, authors, doi, openalex_id, s2_id, year,
                   venue, cited_by_count, metadata,
                   field_provenance, vector, vector_model""",
    )
    for row in rows:
        try:
            candidate = json.loads(row["metadata"] or "{}")
        except (TypeError, ValueError):
            candidate = {}
        if not isinstance(candidate, dict):
            candidate = {}
        try:
            field_provenance = json.loads(row["field_provenance"] or "{}")
        except (TypeError, ValueError):
            field_provenance = {}
        candidate.update(
            {
                "title": row["title"] or "",
                "authors": row["authors"] or "",
                "doi": row["doi"] or "",
                "openalex_id": row["openalex_id"] or "",
                "semantic_scholar_id": row["s2_id"] or "",
                "year": row["year"],
                "journal": row["venue"] or "",
                "cited_by_count": row["cited_by_count"] or 0,
                "frontier_key": row["frontier_key"],
                "field_provenance": (
                    field_provenance if isinstance(field_provenance, dict) else {}
                ),
            }
        )
        # The vector lives in its own column, not in the metadata JSON.
        vector = (
            _stored_frontier_vector(row)
            if row["vector"] is not None and row["vector_model"]
            else None
        )
        if vector is not None:
            candidate["specter2_embedding"] = vector.tolist()
            candidate["specter2_model"] = row["vector_model"]
            source = candidate["field_provenance"].get("vector") or [
                EMBEDDING_SOURCE_SEMANTIC_SCHOLAR
            ]
            candidate["specter2_source"] = source[0]
        yield candidate


def load_frontier_candidates(
    db: sqlite3.Connection,
    frontier_keys: Iterable[str],
) -> dict[str, dict[str, Any]]:
    """Load rich candidate rows by canonical key in bounded SQL chunks."""

    return {
        str(candidate["frontier_key"]): candidate
        for candidate in iter_frontier_candidates(db, frontier_keys)
    }


def live_frontier_keys(db: sqlite3.Connection) -> list[str]:
    """Every non-expired lead's key, in the frontier's own order."""

    return [
        str(row["frontier_key"])
        for row in db.execute(
            """
            SELECT frontier_key
            FROM discovery_frontier
            WHERE expires_at IS NULL OR expires_at > ?
            ORDER BY coupling_count DESC, last_seen_at DESC
            """,
            (utcnow().isoformat(),),
        ).fetchall()
    ]


# What a lean index row keeps of its lead: the key to read it back, and what
# the external lane reads before that (rank-key year, author and venue match).
LEAN_LEAD_FIELDS = ("frontier_key", "authors", "journal", "year")


def build_lean_frontier_index(
    db: sqlite3.Connection, queries: Iterable[str] | None = None
) -> list[FrontierSearchRow]:
    """Every live lead's prepared text and `LEAN_LEAD_FIELDS`, never the decoded lead.

    With ``queries``, a lead keeps only the words those queries ask for, so the
    index answers these queries and no others.

    Only the text and those fields are read, one lead at a time: SQLite takes
    the abstract out of the metadata, so neither the rest of it nor the vector
    is decoded. `read_back_frontier_hits` turns the few leads a search returns
    into full leads again. Holding every decoded lead plus its index cost the
    external lane +366 MB on a 9k-lead frontier (task 111).
    """

    rows = _live_lead_rows(
        db,
        live_frontier_keys(db),
        columns="""frontier_key, title, authors, venue AS journal, year,
                   CASE WHEN json_valid(metadata) THEN json_extract(metadata, '$.abstract') END AS abstract""",
    )
    leads = (
        {**dict(row), "authors": row["authors"] or "", "journal": row["journal"] or ""}
        for row in rows
    )
    vocabulary = (
        None
        if queries is None
        else frozenset(chain.from_iterable(query_tokens(q)[1] for q in queries))
    )
    return build_frontier_search_index(leads, keep=LEAN_LEAD_FIELDS, vocabulary=vocabulary)


def read_back_frontier_hits(
    db: sqlite3.Connection, hit_lists: list[list[dict[str, Any]]]
) -> list[list[dict[str, Any]]]:
    """Each lean hit as its full lead, with what the search set on top of it.

    One read for every hit in every list. A lead that left the frontier since
    the index was built (it expired) drops out of its list.
    """

    keys = sorted({str(hit["frontier_key"]) for hits in hit_lists for hit in hits})
    full = load_frontier_candidates(db, keys)
    return [
        [
            {**full[key], **hit}
            for hit in hits
            if (key := str(hit["frontier_key"])) in full
        ]
        for hits in hit_lists
    ]


def frontier_rank_key(score: float, candidate: dict[str, Any]) -> tuple[float, int]:
    """Sort key: best match first, then newest year, unknown years last.

    A literal title phrase scores exactly 1.0, so hundreds of leads tie and the
    frontier's own order (coupling count, which favours old papers) used to pick
    the winners. The 0 ranks a missing year last; it is never shown or stored.
    """
    return (-float(score), -int(candidate.get("year") or 0))


def search_frontier(
    candidates: Iterable[dict[str, Any]] | Iterable[FrontierSearchRow],
    query: str,
    *,
    limit: int,
) -> list[dict[str, Any]]:
    """Pure local query over a preloaded frontier candidate list."""

    normalized, tokens = query_tokens(query)
    matches: list[tuple[float, FrontierSearchRow]] = []
    for item in candidates:
        row = (
            item
            if isinstance(item, FrontierSearchRow)
            else FrontierSearchRow(item, prepare_query_match_candidate(item))
        )
        score = query_match_score_prepared(normalized, tokens, row.text)
        if score <= 0.0:
            continue
        matches.append((score, row))
    # `heapq.nsmallest` equals `sorted(...)[:limit]` (ties keep frontier order).
    # Only the winners are copied: a copy of every match, for each of a
    # refresh's 20-30 queries, was most of this lane's memory (task 111).
    top = heapq.nsmallest(
        max(1, int(limit)),
        matches,
        key=lambda match: frontier_rank_key(match[0], match[1].candidate),
    )
    return [
        {
            **row.candidate,
            "score": score,
            "source_type": "frontier_search",
            "source_api": "local",
            "source_key": query,
        }
        for score, row in top
    ]


def _s2_seed_pools(db: sqlite3.Connection) -> tuple[list[str], list[str]]:
    """Every Semantic Scholar identifier we hold, strongest first, split by verdict.

    ONE rule with Library taste (`split_preference_pubs`): a paper in the Library
    is a positive unless it was rated down. A negative is a rated-down paper or a
    removed one, never a Dismiss (D6).
    """
    rows = db.execute(
        f"""
        SELECT semantic_scholar_id, semantic_scholar_corpus_id, doi,
               status, rating
        FROM papers
        WHERE (
            {taste_paper_sql('papers')}
            OR status = 'removed'
            OR COALESCE(rating, 0) BETWEEN 1 AND 2
        )
          AND (
              COALESCE(TRIM(semantic_scholar_id), '') != ''
              OR COALESCE(TRIM(semantic_scholar_corpus_id), '') != ''
              OR COALESCE(TRIM(doi), '') != ''
          )
          AND {standalone_paper_sql('papers')}
        ORDER BY COALESCE(rating, 0) DESC, added_at DESC, id
        """
    ).fetchall()

    def identifier(row: sqlite3.Row) -> str:
        # THE owner of a paper's S2 lookup id (S2 id > DOI > ... > corpus id).
        return semantic_scholar.best_s2_lookup_id(semantic_scholar.s2_lookup_namespaces(row)) or ""

    positive: list[str] = []
    negative: list[str] = []
    for row in rows:
        value = identifier(row)
        if not value:
            continue
        rated_down = 1 <= int(row["rating"] or 0) <= 2
        if row["status"] != "removed" and not rated_down:
            positive.append(value)
        else:
            negative.append(value)
    return positive, negative


def _s2_seed_windows(
    db: sqlite3.Connection,
    pools: tuple[list[str], list[str]],
) -> tuple[RotationWindow, RotationWindow]:
    """This pass's seeds, within Semantic Scholar's limit on each list."""
    positive, negative = pools
    return (
        take_window(
            positive,
            name="s2_positive",
            budget=semantic_scholar.RECOMMEND_MAX_SEEDS,
            cursor=load_cursor(db, "s2_positive"),
        ),
        take_window(
            negative,
            name="s2_negative",
            budget=semantic_scholar.RECOMMEND_MAX_SEEDS,
            cursor=load_cursor(db, "s2_negative"),
        ),
    )


def new_citing_works(db: sqlite3.Connection) -> list[dict[str, Any]]:
    """The recent works that cite any saved paper and are not known yet, newest first.

    Every saved paper is checked in every build. OpenAlex takes 100 ids in one
    ``cites:`` filter, and each listing is read to its end, so a highly cited
    paper crowds out no other. Only ids and dates are listed; the metadata is
    fetched for the works that are neither in the corpus nor live leads.

    The window is `_CITING_WINDOW_DAYS` of publication dates: a work can reach
    OpenAlex weeks after its publication, and a free key cannot ask for the date
    it was added. A listing that fails is logged and left for the next build.
    """
    saved = [
        str(row["openalex_id"])
        for row in db.execute(
            f"""
            SELECT openalex_id
            FROM papers
            WHERE {taste_paper_sql('papers')}
              AND NOT COALESCE(rating, 0) BETWEEN 1 AND 2
              AND openalex_id GLOB 'W[0-9]*'
              AND {standalone_paper_sql('papers')}
            ORDER BY id
            """
        ).fetchall()
    ]
    since = (utcnow() - timedelta(days=_CITING_WINDOW_DAYS)).date().isoformat()

    def _list(chunk: list[str]) -> list[dict]:
        return list_works(
            f"cites:{'|'.join(chunk)},from_publication_date:{since}",
            what=f"OpenAlex works citing {len(chunk)} saved papers",
            limit=_CITING_LIST_CAP,
            select="id,publication_date",
        )

    published: dict[str, str] = {}
    pool = bounded_thread_pool(4, thread_name_prefix="frontier-citing")
    try:
        for future in as_completed([pool.submit(_list, list(chunk)) for chunk in chunked(saved, 100)]):
            try:
                rows = future.result()
            except SourceRequestError as exc:
                logger.warning("Frontier: one listing of citing works failed: %s", exc)
                continue
            published |= {bare_openalex_work_id(row["id"]): str(row.get("publication_date") or "") for row in rows}
    finally:
        pool.shutdown(wait=True)

    # What the corpus or a live lead already holds costs no metadata request.
    now = utcnow().isoformat()
    for chunk in chunked(list(published), 400):
        marks = ",".join("?" for _ in chunk)
        known = db.execute(
            f"""
            SELECT openalex_id FROM papers WHERE openalex_id IN ({marks})
            UNION
            SELECT openalex_id FROM discovery_frontier
            WHERE openalex_id IN ({marks}) AND (expires_at IS NULL OR expires_at > ?)
            """,
            [*chunk, *chunk, now],
        ).fetchall()
        for row in known:
            published.pop(str(row["openalex_id"]), None)

    newest = sorted(published, key=lambda work_id: published[work_id], reverse=True)[:DEFAULT_BUILD_LIMIT]
    logger.info(
        "Frontier: %d new works cite %d saved papers; %d fetched now", len(published), len(saved), len(newest)
    )
    raw_by_id = batch_fetch_works_by_openalex_ids(newest, batch_size=50, max_workers=4)
    # The check of every listing: OSF project folders and uploaded files are no papers.
    works = keep_ingested_works(raw_by_id[work_id] for work_id in newest if work_id in raw_by_id)
    return [{**_frontier_metadata(_normalize_work(work)), "source_api": "openalex"} for work in works]


def _merge_frontier_metadata(
    existing: dict[str, Any],
    incoming: dict[str, Any],
) -> dict[str, Any]:
    """Merge fields from independent providers without winner-only loss."""

    merged = dict(existing)
    union_fields = {
        "authorships",
        "institutions",
        "topics",
        "keywords",
        "referenced_works",
        "related_works",
        "counts_by_year",
        "source_apis",
    }
    max_fields = {
        "cited_by_count",
        "influential_citation_count",
        "coupling_count",
    }
    for key, value in incoming.items():
        current = merged.get(key)
        if key == "_field_provenance":
            left = current if isinstance(current, dict) else {}
            right = value if isinstance(value, dict) else {}
            combined: dict[str, list[str]] = {}
            for name in set(left) | set(right):
                left_sources = left.get(name) or []
                right_sources = right.get(name) or []
                combined[name] = list(
                    dict.fromkeys(
                        [
                            str(source)
                            for source in [
                                *(
                                    left_sources
                                    if isinstance(left_sources, list)
                                    else [left_sources]
                                ),
                                *(
                                    right_sources
                                    if isinstance(right_sources, list)
                                    else [right_sources]
                                ),
                            ]
                            if str(source).strip()
                        ]
                    )
                )
            merged[key] = combined
        elif key in union_fields:
            left = current if isinstance(current, list) else []
            right = value if isinstance(value, list) else []
            seen = {json.dumps(item, sort_keys=True, default=str) for item in left}
            merged[key] = list(left)
            for item in right:
                item_key = json.dumps(item, sort_keys=True, default=str)
                if item_key not in seen:
                    seen.add(item_key)
                    merged[key].append(item)
        elif key in max_fields:
            merged[key] = max(
                float(current or 0.0),
                float(value or 0.0),
            )
        elif key == "specter2_embedding":
            if value:
                merged[key] = value
        elif isinstance(current, dict) and isinstance(value, dict):
            merged[key] = {**current, **value}
        elif current in (None, "", [], {}) and value not in (None, "", [], {}):
            merged[key] = value
    return merged


def _frontier_metadata(normalized: dict[str, Any]) -> dict[str, Any]:
    metadata = dict(normalized)
    metadata["url"] = metadata.pop("pub_url", metadata.get("url") or "")
    metadata["cited_by_count"] = int(
        metadata.pop("num_citations", metadata.get("cited_by_count") or 0) or 0
    )
    metadata["semantic_scholar_id"] = str(
        metadata.get("semantic_scholar_id") or ""
    )
    metadata["openalex_id"] = bare_openalex_work_id(
        metadata.get("openalex_id"), keep_other_ids=True
    )
    return metadata


#: One frontier lead gets its S2 vector (by primary key).
_FRONTIER_VECTOR_SQL = """
UPDATE discovery_frontier
   SET vector = ?,
       vector_model = ?,
       s2_id = COALESCE(NULLIF(?, ''), s2_id),
       last_seen_at = ?,
       field_provenance = json_set(
           field_provenance,
           '$.vector', json_array('semantic_scholar'),
           '$.vector_model', json_array('semantic_scholar')
       ),
       terminal_at = NULL,
       last_error = NULL
 WHERE frontier_key = ?
"""

#: S2's last answer about one lead that got no vector (by primary key).
_FRONTIER_VECTOR_ANSWER_SQL = """
UPDATE discovery_frontier
   SET last_error = ?, terminal_at = ?
 WHERE frontier_key = ?
"""


def _vector_answer_writes(
    frontier_keys: Iterable[str],
    *,
    status: str,
    answered_at: str | None,
) -> list[tuple[str, tuple]]:
    """The writes that record why these leads got no vector, and when S2 said so.

    ``last_error`` holds the answer in the words of the stored papers' ledger
    (`s2_vectors.TERMINAL_FETCH_STATUSES`) and ``terminal_at`` its time. They
    only decide when S2 is asked again: no reader of the frontier looks at them,
    so a lead stays readable without a vector (a new paper can reach S2 weeks
    after OpenAlex). A failed request (rate limit, outage) is no answer: its
    time stays empty and the next run asks again.
    """
    return [(_FRONTIER_VECTOR_ANSWER_SQL, (status, answered_at, key)) for key in frontier_keys]
