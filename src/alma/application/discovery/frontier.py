"""Offline candidate-frontier construction and local reads.

Frontier rows are leads, not corpus papers. Network collection happens only in
the background builder; Discovery refreshes read these tables locally.
"""

from __future__ import annotations

import heapq
import json
import logging
import sqlite3
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import as_completed
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

from alma.core.concurrency import bounded_thread_pool
from alma.core.db_write import write_in_timed_sections, write_section
from alma.core.fetch_outcome import SourceRequestError
from alma.core.http_sources import source_diagnostics_scope
from alma.core.rotation import RotationWindow, load_cursor, save_cursors, take_window
from alma.core.sql_helpers import standalone_paper_sql, taste_paper_sql, taste_papers_cte
from alma.core.time import utcnow
from alma.core.utils import candidate_dedup_key
from alma.core.vector_blob import VectorRefusedError, decode_vector, encode_vector
from alma.discovery import semantic_scholar
from alma.openalex.client import (
    _normalize_work,
    batch_fetch_works_by_openalex_ids,
    fetch_citing_works_for_openalex_id,
)

DEFAULT_BUILD_LIMIT = 1500
DEFAULT_EXPIRY_DAYS = 30
_VECTOR_FETCH_BATCH = 400
_DISCOVERY_QUERY_LIMIT = 6
_DISCOVERY_RESULTS_PER_QUERY = 40
# Network budgets per maintenance pass. Each is a rotating window over the whole
# pool, never a fixed top-N (`alma.core.rotation`).
_S2_RELATED_SEEDS = 6
_OPENALEX_CITING_SEEDS = 4

logger = logging.getLogger(__name__)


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
    title_norm: str
    strong_tokens: frozenset[str]
    abstract_norm: str
    abstract_tokens: frozenset[str]


def build_frontier_search_index(
    candidates: Iterable[dict[str, Any]],
    *,
    keep: tuple[str, ...] | None = None,
) -> list[FrontierSearchRow]:
    """Prepare frontier text once before a refresh's many branch queries.

    A Library refresh runs roughly 20–30 taste queries over the same frontier.
    Normalising title/authors/abstract inside every query made this O(queries ×
    frontier text); the index keeps comparisons identical while making text
    normalisation O(frontier text).

    ``keep`` names the only fields a row keeps of its candidate (a lean index,
    see `build_lean_frontier_index`); ``None`` keeps the candidate itself.
    """
    from alma.core.scoring_math import prepare_query_match_candidate

    indexed: list[FrontierSearchRow] = []
    for candidate in candidates:
        title, strong, abstract, abstract_tokens = prepare_query_match_candidate(
            candidate
        )
        indexed.append(
            FrontierSearchRow(
                candidate=(
                    candidate
                    if keep is None
                    else {name: candidate[name] for name in keep if name in candidate}
                ),
                title_norm=title,
                strong_tokens=strong,
                abstract_norm=abstract,
                abstract_tokens=abstract_tokens,
            )
        )
    return indexed


def run_frontier_maintenance(
    db: sqlite3.Connection,
    *,
    job_id: str | None = None,
) -> dict[str, dict[str, int]]:
    """THE frontier build sequence: coupling → discovery queries → vectors.

    One owner, two triggers. The periodic citation-graph job and the Health
    task ``discovery_frontier`` (run on demand through
    ``POST /health/operations/discovery_frontier/run``) both call this, so the
    order of the three phases and the commit discipline between them are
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
        ``{phase_name: FrontierBuildResult.as_dict()}`` for the three phases.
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
                AND f.terminal_at IS NULL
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


def _provider_lookup(fetch: Callable[[], list[dict] | None]) -> tuple[list[dict], bool]:
    """Run one provider lookup; return its rows and whether a provider answered.

    A lookup that failed is "not answered", so its rotation window stays and
    the next build asks again. Some wrappers still return ``[]`` for an outage
    (the transport diagnostics tell which it was); the ones on the failure
    contract raise `SourceRequestError`, and that is read here as the same
    outcome, with the reason logged. Network-off and quota refusals
    (`ExternalAccessError`) propagate: the build stops with that reason.
    """
    with source_diagnostics_scope() as lookup:
        try:
            rows = fetch() or []
        except SourceRequestError as exc:
            logger.info("Frontier lookup got no answer, window kept: %s", exc)
            return [], False
    return rows, bool(rows) or lookup.answered


def build_discovery_frontier(
    db: sqlite3.Connection,
    *,
    query_limit: int = _DISCOVERY_QUERY_LIMIT,
    per_query_limit: int = _DISCOVERY_RESULTS_PER_QUERY,
) -> FrontierBuildResult:
    """Gather taste/query/S2 candidates offline and persist one bounded slice."""

    from alma.discovery import source_search

    settings = {
        str(row["key"]): str(row["value"])
        for row in db.execute("SELECT key, value FROM discovery_settings").fetchall()
    }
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
        return _provider_lookup(
            lambda: source_search.search_across_sources(
                query,
                limit=max(1, int(per_query_limit)),
                from_year=utcnow().year - 6,
                settings=settings,
                mode="core",
                temperature=0.28,
                semantic_scholar_mode="interactive",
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
        recommended, answered = _provider_lookup(
            lambda: semantic_scholar.recommend_from_seeds(
                list(positive.picked),
                list(negative.picked),
                limit=max(50, int(per_query_limit)),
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
            candidates, answered = _provider_lookup(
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
    citing = _openalex_seed_window(db, limit=_OPENALEX_CITING_SEEDS)
    windows.append(citing)
    answered_works: set[str] = set()
    for seed_id in citing.picked:
        citing_works, answered = _provider_lookup(
            lambda: fetch_citing_works_for_openalex_id(
                seed_id,
                limit=max(20, int(per_query_limit)),
            )
        )
        if answered:
            answered_works.add(seed_id)
        for raw in citing_works:
            candidate = _frontier_metadata(_normalize_work(raw))
            candidate["source_api"] = "openalex"
            gathered.append(
                {
                    **candidate,
                }
            )
    if citing.served_by(answered_works):
        served.append(citing)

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
#: a stored vector and S2 id survive a lead that has none.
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
    expires_at = excluded.expires_at,
    terminal_at = NULL,
    last_error = NULL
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
        candidate["openalex_id"] = _canonical_openalex_work_id(
            candidate.get("openalex_id")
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


def pending_vector_identifiers(
    db: sqlite3.Connection,
    *,
    limit: int = DEFAULT_BUILD_LIMIT,
) -> dict[str, list[str]]:
    """Map each S2 lookup identifier of vector-less frontier rows to their keys.

    The identifier is the row's DOI (``DOI:<doi>``) or else its S2 id, in
    priority order; the keys let the vector write address rows by their primary
    key instead of matching DOIs, which no index serves.
    """

    rows = db.execute(
        """
        SELECT frontier_key, doi, s2_id
        FROM discovery_frontier
        WHERE vector IS NULL
          AND terminal_at IS NULL
        ORDER BY coupling_count DESC, first_seen_at ASC
        LIMIT ?
        """,
        (max(1, int(limit)),),
    ).fetchall()
    keys_by_identifier: dict[str, list[str]] = {}
    for row in rows:
        doi = str(row["doi"] or "").strip()
        identifier = f"DOI:{doi}" if doi else str(row["s2_id"] or "").strip()
        if identifier:
            keys_by_identifier.setdefault(identifier, []).append(str(row["frontier_key"]))
    return keys_by_identifier


def fill_frontier_vectors(
    db: sqlite3.Connection,
    *,
    limit: int = DEFAULT_BUILD_LIMIT,
) -> FrontierBuildResult:
    """Fetch one bounded S2 vector slice, then write it in one gated unit by row key."""

    keys_by_identifier = pending_vector_identifiers(db, limit=limit)
    if not keys_by_identifier:
        return FrontierBuildResult(0, 0, 0, 0, 0, 0)

    # Network phase: no transaction open.
    outcome = semantic_scholar.fetch_vectors_for_identifiers(
        list(keys_by_identifier),
        batch_size=_VECTOR_FETCH_BATCH,
    )
    now = utcnow().isoformat()
    vector_updates: list[tuple[bytes, str, str, str, str]] = []
    for requested_id, paper in outcome.rows_by_requested_id.items():
        vector = semantic_scholar.extract_specter2_vector(paper)
        if not vector:
            continue
        model = str(
            paper.get("specter2_model")
            or ((paper.get("embedding") or {}).get("model"))
            or semantic_scholar.S2_SPECTER2_MODEL
        ).strip()
        bare = _strip_lookup_prefix(requested_id)
        s2_id = str(paper.get("paperId") or "").strip()
        # A refused vector is not written: the lead stays without it (logged).
        blob = _frontier_vector_blob(bare, vector, model)
        if blob is None:
            continue
        for frontier_key in keys_by_identifier.get(requested_id, []):
            vector_updates.append((blob, model, s2_id, now, frontier_key))

    def _keys(identifiers: Iterable[str]) -> list[str]:
        return [key for identifier in identifiers for key in keys_by_identifier.get(identifier, [])]

    # Write phase: the central writer, rows addressed by their primary key, in
    # short sections (one section for 1,051 rows held the gate 3.4 s on the Pi
    # under load, 117 item 5e run 7).
    writes = [(_FRONTIER_VECTOR_SQL, row) for row in vector_updates]
    writes += _vector_failure_writes(_keys(outcome.terminal_ids), terminal=True, observed_at=now)
    writes += _vector_failure_writes(_keys(outcome.retryable_ids), terminal=False, observed_at=now)
    write_in_timed_sections(db, writes, lambda write: db.execute(*write), label="discovery frontier vectors")
    return FrontierBuildResult(
        candidates_considered=len(keys_by_identifier),
        rows_written=0,
        vectors_written=len(vector_updates),
        terminal_ids=len(outcome.terminal_ids),
        retryable_ids=len(outcome.retryable_ids),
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


def load_frontier_vectors(
    db: sqlite3.Connection,
    *,
    model: str,
) -> list[tuple[str, Any, dict[str, Any]]]:
    """Load non-expired frontier vectors in exactly one embedding space."""

    rows = db.execute(
        """
        SELECT frontier_key, title, authors, doi, openalex_id, s2_id, year,
               venue, cited_by_count, coupling_count, metadata, vector
        FROM discovery_frontier
        WHERE vector IS NOT NULL
          AND vector_model = ?
          AND terminal_at IS NULL
          AND (expires_at IS NULL OR expires_at > ?)
        """,
        (model, utcnow().isoformat()),
    ).fetchall()
    out: list[tuple[str, Any, dict[str, Any]]] = []
    for row in rows:
        vector = _stored_frontier_vector(row)
        if vector is None:
            continue
        try:
            metadata = json.loads(row["metadata"] or "{}")
        except (TypeError, ValueError):
            metadata = {}
        if not isinstance(metadata, dict):
            metadata = {}
        metadata.update(
            {
                "title": row["title"] or "",
                "authors": row["authors"] or "",
                "doi": row["doi"] or "",
                "openalex_id": row["openalex_id"] or "",
                "semantic_scholar_id": row["s2_id"] or "",
                "year": row["year"],
                "journal": row["venue"] or "",
                "cited_by_count": row["cited_by_count"] or 0,
                "coupling_count": row["coupling_count"] or 0,
            }
        )
        out.append((str(row["frontier_key"]), vector, metadata))
    return out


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

    keys = list(dict.fromkeys(str(key) for key in frontier_keys if str(key)))
    for offset in range(0, len(keys), 400):
        chunk = keys[offset : offset + 400]
        placeholders = ",".join("?" for _ in chunk)
        rows = db.execute(
            f"""
            SELECT frontier_key, title, authors, doi, openalex_id, s2_id, year,
                   venue, cited_by_count, coupling_count, metadata,
                   field_provenance, vector, vector_model
            FROM discovery_frontier
            WHERE frontier_key IN ({placeholders})
              AND terminal_at IS NULL
              AND (expires_at IS NULL OR expires_at > ?)
            """,
            [*chunk, utcnow().isoformat()],
        ).fetchall()
        for row in rows:
            try:
                candidate = json.loads(row["metadata"] or "{}")
            except (TypeError, ValueError):
                candidate = {}
            if not isinstance(candidate, dict):
                candidate = {}
            try:
                field_provenance = json.loads(
                    row["field_provenance"] or "{}"
                )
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
                    "coupling_count": row["coupling_count"] or 0,
                    "frontier_key": row["frontier_key"],
                    "field_provenance": (
                        field_provenance
                        if isinstance(field_provenance, dict)
                        else {}
                    ),
                }
            )
            # The vector lives in its own column, not in the metadata JSON.
            vector = (
                _stored_frontier_vector(row) if row["vector"] is not None and row["vector_model"] else None
            )
            if vector is not None:
                candidate["specter2_embedding"] = vector.tolist()
                candidate["specter2_model"] = row["vector_model"]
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
            WHERE terminal_at IS NULL
              AND (expires_at IS NULL OR expires_at > ?)
            ORDER BY coupling_count DESC, last_seen_at DESC
            """,
            (utcnow().isoformat(),),
        ).fetchall()
    ]


# What a lean index row keeps of its lead: the key to read it back, and what
# the external lane reads before that (rank-key year, author and venue match).
LEAN_LEAD_FIELDS = ("frontier_key", "authors", "journal", "year")


def build_lean_frontier_index(db: sqlite3.Connection) -> list[FrontierSearchRow]:
    """Every live lead's prepared text and `LEAN_LEAD_FIELDS`, never the decoded lead.

    Leads are decoded one at a time; `read_back_frontier_hits` turns the few
    that a search returns into full leads again. Holding every decoded lead
    plus its index cost the external lane +366 MB on a 9k-lead frontier
    (task 111).
    """

    return build_frontier_search_index(
        iter_frontier_candidates(db, live_frontier_keys(db)),
        keep=LEAN_LEAD_FIELDS,
    )


def read_back_frontier_hits(
    db: sqlite3.Connection, hit_lists: list[list[dict[str, Any]]]
) -> list[list[dict[str, Any]]]:
    """Each lean hit as its full lead, with what the search set on top of it.

    One read for every hit in every list. A lead that left the frontier since
    the index was built (expired, made terminal) drops out of its list.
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

    from alma.core.scoring_math import (
        prepare_query_match_candidate,
        query_match_score_prepared,
        query_tokens,
    )

    normalized, tokens = query_tokens(query)
    matches: list[tuple[float, FrontierSearchRow]] = []
    for item in candidates:
        if isinstance(item, FrontierSearchRow):
            row = item
        else:
            title, strong, abstract, abstract_tokens = prepare_query_match_candidate(item)
            row = FrontierSearchRow(item, title, strong, abstract, abstract_tokens)
        score = query_match_score_prepared(
            normalized,
            tokens,
            title_norm=row.title_norm,
            strong_tokens=row.strong_tokens,
            abstract_norm=row.abstract_norm,
            abstract_tokens=row.abstract_tokens,
        )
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


def _openalex_seed_window(db: sqlite3.Connection, *, limit: int) -> RotationWindow:
    """OpenAlex works whose citers this pass fetches."""
    rows = db.execute(
        f"""
        SELECT openalex_id
        FROM papers
        WHERE {taste_paper_sql('papers')}
          AND NOT COALESCE(rating, 0) BETWEEN 1 AND 2
          AND openalex_id GLOB 'W[0-9]*'
          AND {standalone_paper_sql('papers')}
        ORDER BY COALESCE(rating, 0) DESC, added_at DESC, id
        """
    ).fetchall()
    return take_window(
        [str(row["openalex_id"]) for row in rows],
        name="openalex_citing",
        budget=limit,
        cursor=load_cursor(db, "openalex_citing"),
    )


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
    metadata["openalex_id"] = _canonical_openalex_work_id(
        metadata.get("openalex_id")
    )
    return metadata


def _canonical_openalex_work_id(value: object) -> str:
    text = str(value or "").strip().rstrip("/")
    if not text:
        return ""
    bare = text.rsplit("/", 1)[-1]
    return bare if bare.upper().startswith("W") else text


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

#: One frontier lead whose vector lookup failed is stamped (by primary key).
_FRONTIER_VECTOR_FAILURE_SQL = """
UPDATE discovery_frontier
   SET terminal_at = ?, last_error = ?, last_seen_at = ?
 WHERE frontier_key = ?
"""


def _vector_failure_writes(
    frontier_keys: Iterable[str],
    *,
    terminal: bool,
    observed_at: str,
) -> list[tuple[str, tuple]]:
    """The writes that stamp frontier rows whose vector lookup failed.

    A terminal failure (S2 does not know the paper) stops the row being asked
    again; a retryable one (rate limit, outage) only records the reason.
    """
    reason = "terminal_no_vector" if terminal else "retryable_vector_fetch"
    return [
        (_FRONTIER_VECTOR_FAILURE_SQL, (observed_at if terminal else None, reason, observed_at, key))
        for key in frontier_keys
    ]


def _strip_lookup_prefix(identifier: str) -> str:
    return semantic_scholar.strip_s2_lookup_prefix(identifier)
