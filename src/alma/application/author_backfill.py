"""Corpus author backfill — fetch all works + SPECTER2 vectors for a resolved author.

Why this exists: author centroids (the mean SPECTER2 vector of an
author's works, used by `paper_signal.author_alignment` and by the
D12 network bucket candidate scoring) are only as good as the paper
coverage we have for that author. Before this job existed, an author
might have 50 works in OpenAlex but only 3 in our corpus — their
centroid was basically random.

What it does per author:
  1. Fetch the profile → get declared `works_count`. Skip the author
     entirely if `local_paper_count >= works_count` (trust parity).
  2. Page through every OpenAlex work
     (`fetch_works_page_for_author` with cursor pagination).
  3. Upsert each work into `papers` + `publication_authors` using
     the canonical dedup triple (openalex_id → doi →
     (year, normalized_title)).
  4. For any newly-landed (or previously vector-less) paper with a
     DOI or Semantic Scholar ID, batch-fetch the SPECTER2 vector
     via `fetch_papers_batch(fields='embedding.specter_v2')` and
     insert into `publication_embeddings`.
  5. Recompute this author's centroid over ALL their
     `publication_embeddings` (corpus-wide, per lesson "feature
     vectors should be built from the widest available ground truth
     for that entity") and UPSERT into `author_centroids`.

The batch variant walks every author with a resolved OpenAlex ID and no settled
works-fetch outcome in `author_enrichment_status` (source `openalex`, purpose
`works`) — see `author_hydrate.authors_needing_works_sql`, the ONE selector
shared with the Health card's pending count. It deliberately does NOT key on
the author's centroid: a centroid is a derived artifact that cannot testify
that OpenAlex was read, and because it is deleted for an author with no usable
vectors, keying on it made those authors permanently pending and re-fetched on
every run. It commits between authors so concurrent reads don't freeze (per the
"bulk background jobs must commit per unit of work" lesson).
"""

from __future__ import annotations

import logging
import sqlite3
import threading
from collections import Counter
from collections.abc import Callable, Collection, Mapping
from datetime import datetime, timezone
from typing import Any

from alma.ai.embedding_sources import EMBEDDING_SOURCE_SEMANTIC_SCHOLAR
from alma.core.author_identity import canonical_author_oid
from alma.core.author_record import AuthorRecord
from alma.core.db_write import (
    NestedWriteUnitError,
    commit_unless_gated,
    gate_held_by_current_thread,
    write_in_timed_sections,
    write_section,
)
from alma.core.fetch_outcome import SourceRequestError
from alma.core.operations.batch_outcome import batch_outcome
from alma.core.paper_groups import is_standalone_paper
from alma.core.sql_helpers import standalone_paper_sql
from alma.core.utils import (
    canonical_lookup_doi,
    normalize_openalex_id,
)
from alma.discovery import semantic_scholar
from alma.openalex import client as openalex_client

logger = logging.getLogger(__name__)


_S2_BATCH_SIZE = 100
_VECTOR_FIELDS = "paperId,externalIds,embedding.specter_v2"


def _settle_works_outcome(
    conn: sqlite3.Connection,
    openalex_id: str,
    *,
    status: str,
    reason: str,
    summary: dict,
    log: Callable[..., None],
) -> None:
    """Stamp a successful works outcome, THEN refresh the centroid — two units.

    The outcome is the fact that OpenAlex was read; the centroid is a derived
    artifact built from it. They used to share ONE write section, so a centroid
    error rolled back the `fetched` stamp and the runner's failure handler then
    recorded a perfectly good fetch as a retryable failure.

    Failure policy, deliberately asymmetric:
      * the OUTCOME write raises — an unrecorded outcome leaves the author
        pending, so every later run would re-fetch it without anyone knowing;
      * a CENTROID failure is logged and reported in ``summary`` but does not
        fail the author: the fetch already landed, and the centroid selector
        (`_authors_needing_centroid_sql`) still lists the author as needing a
        recompute.
    """
    from alma.services import author_hydrate

    with write_section(conn, label="author works outcome"):
        author_hydrate.record_author_works_outcome(
            conn, openalex_id=openalex_id, status=status, reason=reason
        )
    try:
        summary["centroid_updated"] = refresh_author_centroid(
            conn,
            openalex_id,
            model=semantic_scholar.S2_SPECTER2_MODEL,
        )
        # Read by `centroid_settled_with_works`: the caller must not compute it again.
        summary["centroid_settled"] = True
    except Exception as exc:
        logger.error(
            "author centroid refresh failed for %s: %s", openalex_id, exc, exc_info=True
        )
        summary["centroid_updated"] = False
        summary["centroid_error"] = f"{type(exc).__name__}: {exc}"
        log("centroid_failed", f"Centroid refresh failed: {exc}")


def centroid_settled_with_works(summary: Any) -> bool:
    """True when the backfill that returned ``summary`` already recomputed the centroid.

    The one rule for callers that refresh an author and then want a current
    centroid (ledger 122 step 1): `_settle_works_outcome` computed it from the
    vectors this refresh left, so a second compute reads the same rows. False
    when the settle-time compute failed or the summary comes from another path;
    the caller then computes it itself, so the author never ends without one.
    """
    return isinstance(summary, Mapping) and summary.get("centroid_settled") is True


# -- centroid maintenance --------------------------------------------

def compute_author_centroid(
    conn: sqlite3.Connection,
    openalex_id: str,
    *,
    model: str | None = None,
) -> tuple[str, str, bytes | None, int, str] | None:
    """Read and average one author's embeddings. Reads only, no write.

    Returns ``(oid, model, centroid_blob, paper_count, read_at)``: ``read_at`` is
    taken BEFORE the read and becomes the row's ``updated_at``, so a vector that
    lands after the read still marks the centroid stale, and a newer centroid
    is never overwritten by this one (release audit 2026-11-28). The blob is ``None``
    when the author has no usable embedding, or the mean of their embeddings is
    refused by `vector_blob.validate_vector` (zero norm; logged with the reason):
    the cached row must then go.
    Returns ``None`` when there is nothing to decide (no id, no numpy, no
    model, tables missing). Runs with the writer gate FREE: the read and the
    mean are the slow part (117 item 5e: 7.6 s under the gate).
    """

    oid = str(openalex_id or "").strip().lower()
    if not oid:
        return None
    try:
        import numpy as np
    except ImportError:
        return None
    if model is None:
        try:
            from alma.discovery.similarity import get_active_embedding_model

            model = get_active_embedding_model(conn)
        except Exception:
            return None
    if not model:
        return None
    read_at = datetime.now(timezone.utc).isoformat()
    try:
        rows = conn.execute(
            f"""
            SELECT pe.embedding AS embedding
            FROM publication_authors pa
            JOIN publication_embeddings pe
              ON pe.paper_id = pa.paper_id AND pe.model = ?
            JOIN papers p ON p.id = pa.paper_id
            WHERE lower(pa.openalex_id) = ?
              AND {standalone_paper_sql('p')}
            """,
            (model, oid),
        ).fetchall()
    except sqlite3.OperationalError:
        return None
    from alma.core.vector_blob import VectorRefusedError, decode_vectors_uniform, encode_vector

    # Uniform decoder so a single rogue legacy-fp32 paper row can't
    # blow up the centroid build with "all input arrays must have the
    # same shape" — see lessons.md "Vector blob storage dtype".
    matrix, _ = decode_vectors_uniform(row["embedding"] for row in rows)
    if matrix.size == 0:
        return (oid, model, None, 0, read_at)
    # The mean can be unusable (opposite vectors give the zero vector): then the
    # author has no usable centroid, the cached row goes, and the log says why.
    try:
        blob = encode_vector(np.mean(matrix, axis=0))
    except VectorRefusedError as exc:
        logger.warning("author %s: centroid not stored (%s)", oid, exc.reason)
        return (oid, model, None, 0, read_at)
    return (oid, model, blob, int(matrix.shape[0]), read_at)


def drop_author_centroid(conn: sqlite3.Connection, openalex_id: str) -> None:
    """Drop every stored centroid of one author, whatever the model.

    Used when the author's set of papers changes (a merge or its undo): the
    next centroid recompute builds it again from the papers the author has now.
    Runs inside the caller's write unit.
    """
    conn.execute(
        "DELETE FROM author_centroids WHERE lower(author_openalex_id) = lower(?)",
        (openalex_id,),
    )


def _write_author_centroid(
    conn: sqlite3.Connection, computed: tuple[str, str, bytes | None, int, str]
) -> bool:
    """Store one computed centroid (or drop it when the author has none).

    Stamped with the time its vectors were read, and never over a centroid read
    later: a slow compute that finishes after a newer one loses.
    """
    oid, model, blob, count, read_at = computed
    if blob is None:
        conn.execute(
            "DELETE FROM author_centroids WHERE author_openalex_id = ? AND model = ? AND updated_at <= ?",
            (oid, model, read_at),
        )
        return False
    cur = conn.execute(
        """
        INSERT INTO author_centroids
            (author_openalex_id, model, centroid_blob, paper_count, updated_at)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(author_openalex_id, model) DO UPDATE SET
            centroid_blob = excluded.centroid_blob,
            paper_count = excluded.paper_count,
            updated_at = excluded.updated_at
        WHERE author_centroids.updated_at <= excluded.updated_at
        """,
        (oid, model, blob, count, read_at),
    )
    return cur.rowcount > 0


def refresh_author_centroid(
    conn: sqlite3.Connection,
    openalex_id: str,
    *,
    model: str | None = None,
) -> bool:
    """Recompute and UPSERT one author's centroid from their embeddings.

    Returns True when a row was written (author had ≥1 embedded paper),
    False otherwise. Safe to call during hot paths — fails silently if
    numpy is unavailable or the tables are missing. One author only: a batch
    goes through :func:`refresh_centroids_for_papers`, which computes first
    and writes in one short section.

    Owns its write window: called with the writer gate free, it reads and
    averages with the gate free and writes in one short section (release audit
    2026-11-28: maintenance callers held the gate across the mean). Called inside
    a caller's unit, it writes in that unit.
    """
    computed = compute_author_centroid(conn, openalex_id, model=model)
    if computed is None:
        return False
    if gate_held_by_current_thread():
        return _write_author_centroid(conn, computed)
    if conn.in_transaction:
        commit_unless_gated(conn, label="author centroid pre-write")
    with write_section(conn, label="author centroid write"):
        return _write_author_centroid(conn, computed)


CENTROID_WRITE_CHUNK_AUTHORS = 100
"""Most author centroids one write section stores, and the batch size above
which :func:`refresh_centroids_for_papers` writes in chunks.

Every co-author of an embedded paper keeps a centroid (owner, 2026-11-28, after
the offline Discovery eval of ledger 118: "keep all, cap big papers"). A consortium paper
lists thousands of authors (2,932 on one), so its centroids are computed and
written a chunk at a time: the gate is held for one chunk's upserts, never for
the whole author list.
"""


def refresh_centroids_for_papers(
    conn: sqlite3.Connection,
    paper_ids: list[str],
    *,
    model: str | None = None,
) -> int:
    """Recompute the centroid of every author of these papers.

    Call this after a batch `publication_embeddings` insert, after the vector
    write section, so the cached centroids stay in lock-step with the embedding
    corpus. Returns the count of centroids updated. The authors are coalesced
    over the batch: one compute per author, however many of the papers list them.

    Owns its write window (golden rule 1): every centroid is read and averaged
    with the writer gate free, then stored in a short section. Up to
    :data:`CENTROID_WRITE_CHUNK_AUTHORS` authors that is one section; a larger
    batch (a consortium paper) computes and writes one chunk at a time, each
    chunk its own section. Do not wrap it in a section: that would hold the gate
    across the whole batch again (7.6 s in 117 item 5e) and raises
    ``NestedWriteUnitError``.
    """

    if not paper_ids:
        return 0
    if gate_held_by_current_thread():
        raise NestedWriteUnitError(
            "refresh_centroids_for_papers opens its own short write section; "
            "call it after your unit, not inside it"
        )
    placeholders = ",".join("?" * len(paper_ids))
    try:
        rows = conn.execute(
            f"""
            SELECT DISTINCT lower(trim(openalex_id)) AS oid
            FROM publication_authors
            WHERE paper_id IN ({placeholders})
              AND COALESCE(TRIM(openalex_id), '') <> ''
            """,
            paper_ids,
        ).fetchall()
    except sqlite3.OperationalError:
        return 0
    resolved = _centroid_model(conn, model)
    return _refresh_centroids_for_oids(conn, {str(row["oid"]) for row in rows if row["oid"]}, model=resolved)


def _refresh_centroids_for_oids(conn: sqlite3.Connection, author_oids: set[str], *, model: str) -> int:
    """Compute and store these authors' centroids: gate-free compute, then one
    short section per :data:`CENTROID_WRITE_CHUNK_AUTHORS` chunk (one section
    for a small set). The gate must be free (the callers check)."""
    resolved = model
    oids = sorted(author_oids)
    if conn.in_transaction:
        # Writes the caller left open would block the section; settle them.
        commit_unless_gated(conn, label="author centroids pre-write")
    updated = 0
    chunk = len(oids) if len(oids) <= CENTROID_WRITE_CHUNK_AUTHORS else CENTROID_WRITE_CHUNK_AUTHORS
    for start in range(0, len(oids), max(1, chunk)):
        # Compute with the gate free, then one short section for this chunk.
        computed = [
            c
            for oid in oids[start:start + chunk]
            if (c := compute_author_centroid(conn, oid, model=resolved)) is not None
        ]
        if not computed:
            continue
        with write_section(conn, label="author centroids write"):
            for item in computed:
                if _write_author_centroid(conn, item):
                    updated += 1
    return updated


_CENTROID_PENDING = threading.local()


def _embedded_author_oids(
    conn: sqlite3.Connection, paper_ids: set[str], *, model: str, missing_only: bool
) -> set[str]:
    """Authors of these papers, for the papers holding a ``model`` vector;
    with ``missing_only``, only those with no centroid of ``model`` yet."""
    ids = sorted(paper_ids)
    out: set[str] = set()
    missing_clause = (
        "AND NOT EXISTS (SELECT 1 FROM author_centroids ac "
        "WHERE ac.author_openalex_id = lower(trim(pa.openalex_id)) AND ac.model = ?)"
        if missing_only
        else ""
    )
    for start in range(0, len(ids), 500):
        chunk = ids[start:start + 500]
        marks = ",".join("?" * len(chunk))
        params: list[Any] = [model, *chunk]
        if missing_only:
            params.append(model)
        out.update(
            str(row[0])
            for row in conn.execute(
                f"""
                SELECT DISTINCT lower(trim(pa.openalex_id))
                FROM publication_authors pa
                JOIN publication_embeddings pe ON pe.paper_id = pa.paper_id AND pe.model = ?
                WHERE pa.paper_id IN ({marks})
                  AND COALESCE(TRIM(pa.openalex_id), '') <> ''
                  {missing_clause}
                """,
                params,
            )
        )
    return out


def refresh_centroids_after_write(
    conn: sqlite3.Connection,
    paper_ids: list[str] | tuple[str, ...] | set[str],
    *,
    model: str | None = None,
    missing_only: bool = False,
) -> None:
    """THE hook for "a paper's vector or authorships changed": its co-authors'
    centroids follow, whatever route made the change (118 row 21).

    Called by the writers that make a co-author's centroid stale: the vector
    owner (`s2_vectors.store_s2_vector_answer`, the local embedding job) and the
    authorship writers (`openalex.client._upsert_authorships`, used by every
    `ingest.persist` / `merge_into_paper` sidecar write, and
    :func:`_ensure_authorship_row`, the author backfill's link). Inside a write
    unit the ids accumulate per thread and ONE refresh runs after the unit
    commits (`db_write.run_after_gate_release`, coalesced per model), so a
    batch computes each author once. Only papers that hold a vector of the
    model are refreshed: an authorship on an unembedded paper moves no centroid.

    ``missing_only`` is for a write that changed neither the vector nor the
    author list (`ingest.persist` matching an existing row, e.g. a save of a
    paper the author backfill already stored): only its co-authors that have no
    centroid yet are computed, so a re-delivery heals a gap without rewriting
    current centroids. One pass per author per unit over both kinds; the
    compute and the chunked short sections are
    :func:`_refresh_centroids_for_oids` (never over a newer centroid).
    """
    from alma.core.db_write import run_after_gate_release

    ids = {str(pid).strip() for pid in paper_ids or () if str(pid or "").strip()}
    if not ids:
        return
    from alma.core.call_log import current_job_id

    pending: dict[str, dict[str, Any]] = getattr(_CENTROID_PENDING, "by_model", None) or {}
    _CENTROID_PENDING.by_model = pending
    # Keyed by the RESOLVED model: a writer naming the model and one leaving it
    # to the active model must share one pass, never compute an author twice.
    key = _centroid_model(conn, model)
    slot = pending.setdefault(key, {"all": set(), "missing": set(), "job_id": None})
    slot["missing" if missing_only else "all"].update(ids)
    slot["job_id"] = slot["job_id"] or current_job_id()

    def fire() -> None:
        batch = pending.pop(key, None)
        if not batch or not (batch["all"] or batch["missing"]):
            return
        outcome = {"authors": 0, "updated": 0, "failed": 0, "reason": ""}
        try:
            resolved = key
            oids = _embedded_author_oids(conn, batch["all"], model=resolved, missing_only=False)
            oids |= _embedded_author_oids(conn, batch["missing"] - batch["all"], model=resolved, missing_only=True)
            outcome["authors"] = len(oids)
            if oids:
                outcome["updated"] = _refresh_centroids_for_oids(conn, oids, model=resolved)
        except Exception as exc:  # the writes are committed; the maintenance op still lists the authors
            logger.error("author centroid refresh after a write failed", exc_info=True)
            outcome["failed"] = max(1, outcome["authors"] - outcome["updated"])
            outcome["reason"] = f"{type(exc).__name__}: {exc}"
        _report_centroid_refresh(conn, outcome, job_id=batch["job_id"])

    run_after_gate_release(fire, conn=conn, label="author centroids", coalesce_key=f"author_centroids:{key}")


def _report_centroid_refresh(conn: sqlite3.Connection, outcome: dict[str, Any], *, job_id: str | None) -> None:
    """Golden rule 3 for the post-write refresh: counts and the failure reason.

    Inside a job (`call_log.current_job_id` where the writer called the hook)
    one step line goes on that job's log. With no job (a request's own write)
    only a failure is recorded, as its own Activity row through the foreground
    writer (`operations.activity.record_foreground_action`). The counts also
    add up on this thread for the caller's summary
    (:func:`take_centroid_refresh_counts`).
    """
    totals = getattr(_CENTROID_PENDING, "totals", None) or Counter()
    _CENTROID_PENDING.totals = totals
    totals["centroids_updated"] += int(outcome["updated"])
    totals["centroid_refresh_failed"] += int(outcome["failed"])
    failed = bool(outcome["failed"])
    message = (
        f"Author centroid refresh failed for {outcome['failed']} author(s): {outcome['reason']}"
        if failed
        else f"Author centroids refreshed: {outcome['updated']} of {outcome['authors']} co-author(s)"
    )
    try:
        if job_id:
            from alma.api.scheduler import add_job_log

            add_job_log(
                job_id,
                message,
                level="WARNING" if failed else "INFO",
                step="centroid_refresh_failed" if failed else "centroid_refresh",
                data=dict(outcome),
            )
        elif failed:
            from alma.core.operations.activity import record_foreground_action

            record_foreground_action(
                conn,
                operation_key="authors.centroid_refresh",
                message=message,
                result=dict(outcome),
                status="failed",
            )
    except Exception:
        logger.warning("author centroid refresh not reported in Activity: %s", message, exc_info=True)


def take_centroid_refresh_counts() -> Counter[str]:
    """The post-write centroid refreshes that ran on this thread since the last
    call (``centroids_updated``, ``centroid_refresh_failed``), then reset.

    A writer reads it right after its write section, whose commit ran the
    refresh, to put the counts in its own summary.
    """
    totals = getattr(_CENTROID_PENDING, "totals", None) or Counter()
    _CENTROID_PENDING.totals = Counter()
    return totals


# -- centroid-only recompute (task-29 Checkpoint C: split from deep refresh) ---
#
# The monolithic `refresh_author_works_and_vectors` paginated works, fetched S2
# vectors, AND recomputed the centroid in one call. Step 9 of the canonical
# maintenance order ("recompute touched author centroids") is a *separate*
# operation: vectors change (S2 fetch / local embed) → only the centroid needs
# refreshing, with no network and no works re-pagination. These two functions
# back the standalone `author_centroids` maintenance task so a centroid refresh
# is bounded, cheap, and local-only.


def _authors_needing_centroid_sql() -> str:
    """Shared SELECT body for the count + the recompute selection so the Health
    card's pending number is exactly what a run would touch. A centroid 'needs
    recompute' when it is missing, when its stored `paper_count` no longer
    matches the author's current embedded-paper count (vectors added/removed),
    or when it predates the newest embedding for that author (a vector was
    refreshed in place). Both callers bind the embedding model twice (the
    `pe.model` filter and the `author_centroids` join)."""
    # NB: the alias is `author_oid`, never `oid`. In SQLite `oid` is a built-in
    # alias for `rowid`, so `GROUP BY oid` groups by the `authors` row id — two
    # author rows sharing one OpenAlex identity then produce two identical
    # groups and the pending count double-counts them.
    # The DISTINCT subquery gives the join an automatic index: no index covers
    # `lower(trim(authors.openalex_id))`, so joining the table scanned it per row.
    return f"""
        SELECT a.author_oid                AS author_oid,
               COUNT(DISTINCT pe.paper_id) AS emb_count,
               ac.paper_count             AS centroid_count,
               MAX(pe.created_at)         AS newest_emb,
               ac.updated_at              AS centroid_at,
               ac.author_openalex_id      AS centroid_oid
        FROM (
            SELECT DISTINCT lower(trim(openalex_id)) AS author_oid
            FROM authors
            WHERE COALESCE(TRIM(openalex_id), '') <> ''
        ) a
        JOIN publication_authors pa
          ON lower(trim(pa.openalex_id)) = a.author_oid
        JOIN publication_embeddings pe
          ON pe.paper_id = pa.paper_id AND pe.model = ?
        JOIN papers p
          ON p.id = pa.paper_id
        LEFT JOIN author_centroids ac
          ON ac.author_openalex_id = a.author_oid AND ac.model = ?
        WHERE {standalone_paper_sql('p')}
        GROUP BY author_oid
        HAVING ac.author_openalex_id IS NULL
            OR ac.paper_count <> emb_count
            OR ac.updated_at < MAX(pe.created_at)
        ORDER BY author_oid
    """


def _centroid_model(conn: sqlite3.Connection, model: str | None) -> str:
    if model:
        return model
    from alma.discovery.similarity import get_active_embedding_model

    return get_active_embedding_model(conn) or semantic_scholar.S2_SPECTER2_MODEL


def count_authors_needing_centroid(
    conn: sqlite3.Connection, *, model: str | None = None
) -> int:
    """How many authors have an out-of-date centroid (the `author_centroids`
    maintenance task's pending count). Measurement failures propagate to the caller."""
    resolved = _centroid_model(conn, model)
    rows = conn.execute(
        f"SELECT COUNT(*) AS n FROM ({_authors_needing_centroid_sql()})",
        (resolved, resolved),
    ).fetchone()
    return int((rows["n"] if rows else 0) or 0)


def recompute_author_centroids(
    conn: sqlite3.Connection,
    *,
    limit: int,
    model: str | None = None,
    job_id: str | None = None,
    set_job_status: Callable[..., Any] | None = None,
    add_job_log: Callable[..., Any] | None = None,
    is_cancellation_requested: Callable[[str], bool] | None = None,
) -> dict:
    """Recompute stale/missing author centroids from EXISTING local embeddings.

    Bounded by `limit` (unit = one author). Pure-local: no network, no works
    pagination — just `refresh_author_centroid` over the authors whose centroid
    drifted from their embedding set. Each author's recompute is its own short
    writer-gated section (no I/O inside), so a long run never holds the write
    lock across the loop and cancellation lands cleanly on an author boundary.
    """
    cap = max(1, int(limit))
    resolved = _centroid_model(conn, model)
    # Gather the work list first (read-only), then write per author.
    rows = conn.execute(
        _authors_needing_centroid_sql() + " LIMIT ?",
        (resolved, resolved, cap),
    ).fetchall()
    oids = [str(r["author_oid"]) for r in rows if r["author_oid"]]
    total = len(oids)
    summary = {"selected": total, "processed": 0, "updated": 0, "cancelled": False}
    if set_job_status and job_id:
        set_job_status(job_id, status="running", total=total, processed=0)
    for idx, oid in enumerate(oids, start=1):
        if is_cancellation_requested and job_id and is_cancellation_requested(job_id):
            summary["cancelled"] = True
            break
        try:
            if refresh_author_centroid(conn, oid, model=resolved):
                summary["updated"] += 1
        except Exception as exc:  # one bad author never aborts the sweep
            logger.warning("centroid recompute failed for %s: %s", oid, exc)
        summary["processed"] = idx
        if set_job_status and job_id and (idx % 25 == 0 or idx == total):
            set_job_status(job_id, processed=idx, total=total)
    if add_job_log and job_id:
        add_job_log(
            job_id,
            f"Recomputed {summary['updated']} author centroid(s) of {total} stale "
            f"({'cancelled' if summary['cancelled'] else 'complete'})",
            step="centroids_done",
        )
    return summary


def _fetch_missing_s2_vectors_for_author(
    conn: sqlite3.Connection,
    openalex_id: str,
    *,
    log: Callable[..., None] | None = None,
    parent_job_id: str | None = None,
    skip_paper_ids: Collection[str] = (),
) -> Counter[str]:
    """Fetch missing S2/SPECTER2 vectors for one author's local papers.

    ``skip_paper_ids`` are papers another S2 request of the same run already
    covers: the hydration sweep the backfill schedules asks S2 once for their
    metadata AND vector (`corpus_rehydrate.papers_the_s2_sweep_will_ask`).
    They are left out here and counted as ``vectors_in_sweep``, so a new paper
    is sent to S2 once, not twice (118 defect 39).

    A failed S2 request (a 429 from the shared pool, a timeout) defers its
    papers through the vector owner (`s2_vectors.defer_s2_vector`: retryable,
    with the provider's retry clock) and books ONE retry sweep for them under
    ``parent_job_id`` (`s2_vectors.schedule_vector_retry`). The summary counts
    them as ``vectors_deferred`` (``vectors_rate_limited`` of those after a
    429), so the caller's outcome says so instead of "0 vectors" (118 ingest
    defect #12).
    """

    oid = str(openalex_id or "").strip().lower()
    summary: Counter[str] = Counter()
    if not oid:
        return summary
    model = semantic_scholar.S2_SPECTER2_MODEL
    from alma.services.s2_vectors import (
        TERMINAL_FETCH_STATUSES,
        _doi_from_s2,
        _ensure_fetch_status_table,
        _lookup_ids_for_row,
        _lookup_key_for_row,
        _upsert_fetch_status,
        defer_s2_vector,
        schedule_vector_retry,
        store_s2_vector_answer,
    )

    _ensure_fetch_status_table(conn)
    terminal_statuses = tuple(sorted(TERMINAL_FETCH_STATUSES))
    terminal_clause = ",".join("?" for _ in terminal_statuses)
    pending = conn.execute(
        f"""
        SELECT p.id, p.doi, p.semantic_scholar_id
        FROM publication_authors pa
        JOIN papers p ON p.id = pa.paper_id
        LEFT JOIN publication_embedding_fetch_status fs
         ON fs.paper_id = p.id
         AND fs.model = ?
         AND fs.source = ?
         AND fs.lookup_key = (
             lower(trim(COALESCE(p.semantic_scholar_id, '')))
             || '|'
             || lower(trim(COALESCE(p.doi, '')))
         )
        WHERE lower(pa.openalex_id) = ?
          AND {standalone_paper_sql('p')}
          AND (
               COALESCE(NULLIF(TRIM(p.doi), ''), '') <> ''
            OR COALESCE(NULLIF(TRIM(p.semantic_scholar_id), ''), '') <> ''
          )
          AND NOT EXISTS (
              SELECT 1
              FROM publication_embeddings pe
              WHERE pe.paper_id = p.id
                AND pe.model = ?
                AND pe.source = ?
          )
          AND COALESCE(fs.status, '') NOT IN ({terminal_clause})
        """,
        (
            model,
            EMBEDDING_SOURCE_SEMANTIC_SCHOLAR,
            oid,
            model,
            EMBEDDING_SOURCE_SEMANTIC_SCHOLAR,
            *terminal_statuses,
        ),
    ).fetchall()

    lookups: list[tuple[str, str]] = []
    pending_by_id: dict[str, sqlite3.Row] = {}
    bad_doi_rows: list[sqlite3.Row] = []
    skip = {str(pid) for pid in skip_paper_ids}
    for row in pending:
        paper_id = str(row["id"])
        if paper_id in skip:
            summary["vectors_in_sweep"] += 1
            continue
        pending_by_id[paper_id] = row
        lookup_ids = _lookup_ids_for_row(row)
        if lookup_ids:
            # Preserve the previous one-request-per-paper author budget:
            # prefer S2 id, fall back to a validated DOI.
            lookups.append((paper_id, lookup_ids[0]))
            continue
        if str(row["doi"] or "").strip():
            bad_doi_rows.append(row)

    # Write the bad_local_doi statuses through the writer GATE before the first
    # S2 call. Gating matters twice over: BEGIN IMMEDIATE (not a raw DEFERRED
    # commit that loses the lock-upgrade race under concurrency → "database is
    # locked"), and the section closes before any network, so the writer lock is
    # never held across the chunk loop's minutes-long S2 rate-limit / 429 backoff
    # (the original "database is locked" root cause, verified live 2026-06-05).
    if bad_doi_rows:
        with write_section(conn, label="author vectors: bad_local_doi"):
            for row in bad_doi_rows:
                _upsert_fetch_status(
                    conn,
                    row=row,
                    model=model,
                    status="bad_local_doi",
                    reason=(
                        "Local DOI fails registry-shape regex; fix the import "
                        "or rerun hydration to rewrite the DOI before retrying."
                    ),
                    lookup_ids=[],
                    lookup_key=_lookup_key_for_row(row),
                )
                summary["bad_local_doi"] += 1
    if not lookups:
        return summary

    if log is not None:
        log(
            "fetch_vectors",
            f"Fetching SPECTER2 vectors for {len(lookups)} author paper(s)",
            processed=0,
            total=len(lookups),
        )
    vectors_found = 0
    deferred_ids: list[str] = []
    retry_after = None
    for chunk_start in range(0, len(lookups), _S2_BATCH_SIZE):
        chunk = lookups[chunk_start:chunk_start + _S2_BATCH_SIZE]
        lookup_ids = [lid for _, lid in chunk]
        try:
            batch = semantic_scholar.fetch_papers_batch(
                lookup_ids,
                fields=_VECTOR_FIELDS,
                batch_size=_S2_BATCH_SIZE,
                raise_on_error=True,
            )
        except semantic_scholar.SemanticScholarBatchError as exc:
            logger.warning(
                "author S2 vector fetch deferred for %s (%d ids): %s",
                oid,
                len(lookup_ids),
                exc,
            )
            summary["vector_fetch_errors"] += len(chunk)
            # Gated write of the deferrals (BEGIN IMMEDIATE, committed on exit).
            # The section opens AFTER the failed fetch and closes before the
            # next chunk's S2 call, so the writer lock is never held across a
            # 429 backoff sleep — the repeat-error path used to keep a raw txn
            # open across every retry.
            with write_section(conn, label="author vectors: s2_error"):
                for paper_id, lookup_id in chunk:
                    row = pending_by_id.get(paper_id)
                    if row is None:
                        continue
                    clock = defer_s2_vector(conn, row=row, lookup_ids=[lookup_id], exc=exc)
                    retry_after = clock if retry_after is None else max(retry_after, clock)
                    deferred_ids.append(paper_id)
                    summary["vectors_deferred"] += 1
                    if exc.rate_limited:
                        summary["vectors_rate_limited"] += 1
            continue
        by_lookup = {
            str(v.get("_requested_id") or "").strip(): v
            for v in batch.values()
            if v.get("_requested_id")
        }
        by_s2 = {
            str(v.get("paperId") or "").strip(): v
            for v in batch.values()
            if str(v.get("paperId") or "").strip()
        }
        by_doi = {
            doi: v
            for v in batch.values()
            if (doi := _doi_from_s2(v))
        }
        # Gated write of this chunk's vectors/statuses — opened AFTER the S2
        # batch fetch above, so the writer lock (BEGIN IMMEDIATE) is held only
        # for the local writes, never across the network call. The by_* dicts
        # are in-memory projections of the already-fetched batch.
        with write_section(conn, label="author vectors: upsert"):
            for paper_id, lookup_id in chunk:
                local_row = pending_by_id.get(paper_id)
                if local_row is None:
                    continue
                s2_id = str(local_row["semantic_scholar_id"] or "").strip()
                doi = canonical_lookup_doi(str(local_row["doi"] or "")) or ""
                paper = (
                    by_lookup.get(lookup_id)
                    or (by_s2.get(s2_id) if s2_id else None)
                    or (by_doi.get(doi) if doi else None)
                )
                if not paper:
                    summary["vectors_missing"] += 1
                    _upsert_fetch_status(
                        conn,
                        row=local_row,
                        model=model,
                        status="unmatched",
                        reason=(
                            "Semantic Scholar returned no paper for current "
                            "DOI/S2 lookup id"
                        ),
                        lookup_ids=[lookup_id],
                        lookup_key=_lookup_key_for_row(local_row),
                    )
                    continue
                # The vector, or S2's "no vector", through the vector owner.
                outcome = store_s2_vector_answer(conn, row=local_row, paper=paper, lookup_ids=[lookup_id])
                if outcome == "stored":
                    vectors_found += 1
                elif outcome == "missing_vector":
                    summary["vectors_missing"] += 1
                elif outcome == "refused_vector":
                    summary["vectors_refused"] += 1
        if log is not None:
            log(
                "fetch_vectors",
                f"Vectors: {vectors_found}/{len(lookups)}",
                processed=min(chunk_start + _S2_BATCH_SIZE, len(lookups)),
                total=len(lookups),
            )
    summary["vectors_fetched"] = vectors_found
    if deferred_ids and retry_after is not None:
        try:
            retry_job = schedule_vector_retry(
                deferred_ids, retry_after=retry_after, parent_job_id=parent_job_id
            )
        except Exception as exc:  # the deferrals are durable; the drain still finds them
            logger.warning("author S2 vector retry not booked for %s: %s", oid, exc)
            retry_job = None
        if log is not None:
            log(
                "vectors_deferred",
                f"{deferred_vectors_text(summary)}; retry sweep "
                + (f"{retry_job} booked" if retry_job else "not booked (the hydration drain retries them)"),
            )
    return summary


def _take_vector_summary(summary: dict[str, Any], vector_summary: Mapping[str, Any]) -> None:
    """Copy a vector pass's counts into the backfill summary."""
    for key in (
        "vectors_fetched",
        "vectors_missing",
        "vectors_refused",
        "vector_fetch_errors",
        "vectors_deferred",
        "vectors_rate_limited",
        "vectors_in_sweep",
    ):
        summary[key] = int(vector_summary.get(key) or 0)


def deferred_vectors_text(summary: Mapping[str, Any]) -> str:
    """``"N vectors deferred (rate limited)"`` for a vector summary, or ``""``.

    The one wording for an outcome line, so a job that got 429s never reads
    as "0 vectors" and done.
    """
    deferred = int(summary.get("vectors_deferred") or 0)
    if not deferred:
        return ""
    limited = int(summary.get("vectors_rate_limited") or 0)
    cause = "rate limited" if limited == deferred else (
        f"{limited} rate limited" if limited else "Semantic Scholar did not answer"
    )
    return f"{deferred} vector{'s' if deferred != 1 else ''} deferred ({cause})"


# -- backfill runner (per author) ------------------------------------

def refresh_author_works_and_vectors(
    db_path: str,
    author_openalex_id: str,
    *,
    ctx: Any | None = None,
    full_refetch: bool = False,
    profile_cache: dict[str, AuthorRecord] | None = None,
) -> dict:
    """Fetch all works + SPECTER2 vectors for one author.

    `ctx` is an optional log-step forwarder (see lesson "Activity
    progress must push to operation_status"): if present, calls
    `ctx.log_step(step, message=..., processed=..., total=...)` at
    every phase boundary so the Activity row advances live.

    `full_refetch=True` bypasses the `local >= declared` shortcut and
    always paginates — useful when OpenAlex reshuffles a prolific
    author's counts and the shortcut would cache stale coverage.

    `profile_cache` is an optional mapping from normalized OpenAlex
    author ID → `AuthorRecord`. When the lookup hits, we skip Phase 1's
    per-author profile call. Bulk callers like `backfill_all_resolved_authors`
    collapse N profile fetches into a few list calls through the one
    author lookup (`openalex_client.fetch_authors_outcome`).
    """

    from alma.api.deps import open_db_connection
    from alma.application.ingest import job_id_of
    from alma.services import author_hydrate

    summary = {
        "author_openalex_id": author_openalex_id,
        "works_fetched": 0,
        "papers_new": 0,
        "papers_updated": 0,
        "vectors_fetched": 0,
        "vectors_missing": 0,
        "vectors_refused": 0,
        "vector_fetch_errors": 0,
        "vectors_deferred": 0,
        "vectors_rate_limited": 0,
        "vectors_in_sweep": 0,
        "centroid_updated": False,
        "skipped": False,
        # Pass the OpenAlex profile we already fetched in Phase 1 back to
        # the caller. Lets `_refresh_author_cache_impl` skip a second
        # profile round-trip per author on bulk deep refresh.
        "profile": None,
    }

    def _log(step: str, message: str, **progress: Any) -> None:
        if ctx is not None:
            try:
                ctx.log_step(step, message=message, **progress)
            except Exception:
                logger.debug("ctx.log_step failed on %s", step, exc_info=True)

    conn = open_db_connection()
    # Bound before the try so the failure path below can always name the
    # identity it is recording an outcome for.
    oid_norm = normalize_openalex_id(author_openalex_id)
    try:

        # Phase 1: fetch declared works_count and compare. Pre-batched
        # caches (e.g. `backfill_all_resolved_authors`'s pipe-filter
        # pre-flight) win first — saves one OpenAlex roundtrip per author. Falls
        # back to a per-author fetch on cache miss / cache absent.
        cached_profile = None
        if isinstance(profile_cache, dict) and profile_cache:
            cached_profile = profile_cache.get(oid_norm)
        if cached_profile is not None:
            _log("profile", "Author profile served from pre-fetched cache")
            profile = cached_profile
        else:
            _log("profile", "Fetching author profile")
            try:
                profile = openalex_client.fetch_author_record(oid_norm)
            except SourceRequestError as exc:
                # No declared count: the works are paginated in full below.
                logger.warning("author profile fetch failed for %s: %s", oid_norm, exc)
                profile = None
        # Stash before the early-return shortcut so callers always get
        # the profile we paid for, even when we skip pagination.
        summary["profile"] = profile
        declared = int((profile.value("works_count") if profile is not None else 0) or 0)

        existing_rows = conn.execute(
            """
            SELECT COUNT(DISTINCT paper_id) AS n
            FROM publication_authors
            WHERE lower(openalex_id) = ?
            """,
            (oid_norm.lower(),),
        ).fetchone()
        existing_count = int(existing_rows["n"] if existing_rows else 0)

        if (
            not full_refetch
            and declared > 0
            and existing_count >= declared
        ):
            summary["skipped"] = True
            summary["declared_works"] = declared
            summary["existing_local"] = existing_count
            _log(
                "skip",
                f"Already have {existing_count}/{declared} works; skipping",
                processed=declared,
                total=declared,
            )
            vector_summary = _fetch_missing_s2_vectors_for_author(
                conn,
                oid_norm,
                log=_log,
                parent_job_id=job_id_of(ctx),
            )
            _take_vector_summary(summary, vector_summary)
            # Still refresh the centroid — embeddings may have just arrived.
            _settle_works_outcome(
                conn,
                oid_norm,
                status=author_hydrate.WORKS_SKIPPED_STATUS,
                reason=f"already hold {existing_count}/{declared} declared works",
                summary=summary,
                log=_log,
            )
            return summary

        # Phase 2: paginate through all works. A failed page RAISES (→ the
        # retryable outcome below), so a partial walk can never be stamped
        # `fetched`. OpenAlex returns only the work types ALMa ingests
        # (`openalex.work_types`, filtered on the server). An empty page still
        # does not end the walk: the client drops file-looking titles, so a page
        # can be all-filtered while the cursor has more. Only a missing
        # `next_cursor` is the end.
        cursor: str | None = "*"
        works: list[dict] = []
        total_hint = declared or None
        while cursor:
            page = openalex_client.fetch_works_page_for_author(
                oid_norm, cursor=cursor, per_page=100
            )
            batch = page.get("results") or []
            works.extend(batch)
            summary["works_fetched"] += len(batch)
            if page.get("total") is not None and total_hint is None:
                total_hint = int(page["total"])
            _log(
                "fetch_works",
                f"Fetched {summary['works_fetched']} works",
                processed=summary["works_fetched"],
                total=total_hint or summary["works_fetched"],
            )
            # Release the writer lock (if anything is pending) before the next
            # paginated HTTP call — lesson: commit before every remote call on
            # bulk jobs. commit_unless_gated flushes when standalone, no-ops if
            # ever called from inside a gated unit.
            commit_unless_gated(conn, label="author_backfill fetch_works flush")
            cursor = page.get("next_cursor")

        # Phase 3: upsert each work + publication_authors row. All works are
        # already gathered (Phase 2), so the writes are local-only. Each writer-
        # gated IMMEDIATE section is cut by time, not by count: the same 25 works
        # take 0.1 s on a quiet machine and 11 s while a lens refresh and a Health
        # rebuild fight this thread for the GIL (measured 2026-10-31), and the
        # gate stays held for all of it. Several authors take turns on the gate,
        # so a foreground write can wait out several windows in a row.
        now_iso = datetime.now(timezone.utc).isoformat()
        new_paper_ids: list[str] = []
        author_display = str((profile.value("name") if profile is not None else "") or "").strip()

        def _write_work(work: dict) -> None:
            paper_id, is_new = _upsert_work(conn, work, now=now_iso, sweep=False)
            if paper_id is None:
                return
            summary["papers_new" if is_new else "papers_updated"] += 1
            if is_new:
                new_paper_ids.append(paper_id)
            # Ensure publication_authors row for this author exists.
            _ensure_authorship_row(
                conn,
                paper_id=paper_id,
                openalex_id=oid_norm,
                display_name=author_display,
                work=work,
            )

        write_in_timed_sections(conn, works, _write_work, label="author_backfill works upsert")

        # Phase 4: route newly-inserted works through the CENTRAL enrichment
        # ledger so they get abstract recovery → S2 metadata and vector → local
        # fill like every other entry path (task 47 Phase 9). Batched: the
        # writer enqueued them already; this is the run's ONE sweep. The sweep
        # is idempotent (fixed key) and enqueue only writes pending rows for
        # genuinely-missing fields, so fully-hydrated works cost nothing.
        #
        # Which of them the sweep's S2 call covers is read BEFORE the sweep is
        # scheduled (it may start at once and move their ledger rows).
        in_sweep: set[str] = set()
        if new_paper_ids:
            try:
                from alma.services.corpus_rehydrate import (
                    papers_the_s2_sweep_will_ask,
                    schedule_pending_hydration_sweep,
                )

                covered = papers_the_s2_sweep_will_ask(conn, new_paper_ids)
                sweep_job = schedule_pending_hydration_sweep(
                    reason="author_backfill",
                    target_paper_ids=new_paper_ids,
                    parent_job_id=job_id_of(ctx),
                )
                # No sweep, no cover: the vector pass below keeps those papers.
                in_sweep = covered if sweep_job else set()
            except Exception as exc:
                _log("enrich_enqueue_skipped", f"Author enrichment enqueue skipped: {exc}")

        # Phase 4.5: papers still missing an S2-sourced SPECTER2 vector that the
        # sweep does NOT cover (works that were already stored, light-tier
        # works) are fetched here. One S2 request per paper: what the sweep
        # asks is left to the sweep. The vector model is always Semantic
        # Scholar's SPECTER2 model, not the app's active provider model.
        vector_summary = _fetch_missing_s2_vectors_for_author(
            conn,
            oid_norm,
            log=_log,
            parent_job_id=job_id_of(ctx),
            skip_paper_ids=in_sweep,
        )
        _take_vector_summary(summary, vector_summary)

        # Phase 5: record the works outcome, then recompute the centroid — as
        # two separate gated units (see `_settle_works_outcome`).
        _log("centroid", "Recomputing author centroid")
        _settle_works_outcome(
            conn,
            oid_norm,
            status=author_hydrate.WORKS_FETCHED_STATUS,
            reason=f"fetched {summary['works_fetched']} works",
            summary=summary,
            log=_log,
        )
        return summary
    except Exception as exc:
        # A failed fetch is a RETRYABLE outcome, not silence. Without this the
        # author stays pending with no cause and no backoff, and the next run
        # hammers the same failing identity immediately.
        try:
            with write_section(conn, label="author works failure outcome"):
                author_hydrate.record_author_works_outcome(
                    conn,
                    openalex_id=oid_norm,
                    status=author_hydrate.RETRYABLE_STATUS,
                    reason=f"{type(exc).__name__}: {exc}",
                )
        except Exception:
            logger.warning("could not record works failure for %s", author_openalex_id, exc_info=True)
        raise
    finally:
        conn.close()


# -- bounded seed ----------------------------------------------------

SEED_TARGET_PAPERS = 2
"""How many of an author's own papers the corpus needs before they become a
first-class citizen of the semantic surfaces.

TWO, because that is `alma.ai.projections.MIN_AUTHOR_PUBLICATIONS` — the author map
refuses to place anyone below it (one paper is not a research position, it is a
coincidence). The same threshold also gives `_sample_titles_for_openalex_author`
something to show and gives the author field two papers to average a score over.
"""

_SEED_SCAN_PER_PAGE = 50
"""Candidates pulled per author. Deliberately >> SEED_TARGET_PAPERS: the top
hits are frequently near-duplicates of each other (OpenAlex lists
"identification-categorization" and "identification–categorization" as separate
works), and dedup collapses them on landing, so taking exactly N candidates
would reliably land fewer than N papers."""

_SEED_MAX_PAGES = 4
"""Cursor pages walked in one seed attempt (≤200 works at `_SEED_SCAN_PER_PAGE`).

Bounds the cost of a pathological author while still being deep enough that
reaching the end is the NORMAL outcome — which is what lets a genuinely
un-seedable author be marked terminal instead of retried forever."""


def _author_position_in_work(work: dict, openalex_id: str) -> str:
    """This author's `author_position` on this work ("first"/"middle"/"last")."""
    oid = str(openalex_id or "").strip().lower()
    if not oid:
        return ""
    for authorship in work.get("authorships") or []:
        if str(authorship.get("openalex_id") or "").strip().lower() == oid:
            return str(authorship.get("position") or "").strip().lower()
    return ""


SEED_STATUS_SEEDED = "seeded"
SEED_STATUS_EXHAUSTED = "exhausted"
"""Tried and TERMINAL: upstream simply does not hold `SEED_TARGET_PAPERS` works
for this author, so no repair can ever place them. Mirrors
`s2_vectors.TERMINAL_FETCH_STATUSES` — the health dimension reports these as
`exhausted` instead of counting them as outstanding work forever."""


def _record_seed_attempt(
    conn: sqlite3.Connection,
    openalex_id: str,
    *,
    status: str,
    declared_works: int | None,
    local_papers: int,
    reason: str = "",
) -> None:
    """Stamp the outcome of one seed attempt (own gated write section)."""
    try:
        with write_section(conn, label="author seed status"):
            conn.execute(
                """
                INSERT INTO author_seed_status (
                    author_openalex_id, status, declared_works, local_papers,
                    reason, attempts, updated_at
                ) VALUES (?, ?, ?, ?, ?, 1, ?)
                ON CONFLICT(author_openalex_id) DO UPDATE SET
                    status = excluded.status,
                    declared_works = excluded.declared_works,
                    local_papers = excluded.local_papers,
                    reason = excluded.reason,
                    attempts = author_seed_status.attempts + 1,
                    updated_at = excluded.updated_at
                """,
                (
                    openalex_id.lower(),
                    status,
                    declared_works,
                    local_papers,
                    reason[:500],
                    datetime.now(timezone.utc).isoformat(),
                ),
            )
    except sqlite3.OperationalError as exc:
        # Pre-migration DB: the seed itself still worked, only the bookkeeping
        # is unavailable. Never let a status stamp lose landed papers.
        logger.debug("author_seed_status unavailable for %s: %s", openalex_id, exc)


def _existing_paper_ids_for_author(conn: sqlite3.Connection, openalex_id: str) -> set[str]:
    """The corpus paper ids already linked to this author (any status).

    Read failures propagate: an unknown existing set cannot deduplicate a seed.
    """
    oid = str(openalex_id or "").strip().lower()
    if not oid:
        return set()
    rows = conn.execute(
        "SELECT DISTINCT paper_id FROM publication_authors WHERE lower(openalex_id) = ?",
        (oid,),
    ).fetchall()
    return {str(r["paper_id"] if isinstance(r, sqlite3.Row) else r[0]) for r in rows}


def count_local_papers_for_author(conn: sqlite3.Connection, openalex_id: str) -> int:
    """Count first-class corpus papers; unreadable coverage is not zero."""
    oid = str(openalex_id or "").strip().lower()
    if not oid:
        return 0
    row = conn.execute(
        f"""
        SELECT COUNT(DISTINCT pa.paper_id) AS n
        FROM publication_authors pa
        JOIN papers p ON p.id = pa.paper_id
        WHERE lower(pa.openalex_id) = ?
          AND {standalone_paper_sql('p')}
        """,
        (oid,),
    ).fetchone()
    return int(row["n"] if isinstance(row, sqlite3.Row) else (row[0] if row else 0))


def seed_papers_for_author(
    conn: sqlite3.Connection,
    author_openalex_id: str,
    *,
    target_papers: int = SEED_TARGET_PAPERS,
    log: Callable[..., None] | None = None,
) -> dict:
    """Land an author's most-cited OWN papers so they gain a semantic position.

    The bounded sibling of `refresh_author_works_and_vectors`: that one paginates
    an author's entire output to make their centroid honest; this one fetches the
    few papers needed to make them EXIST on the semantic surfaces at all.

    Why it is needed (measured 2026-07-26): an author suggested from citation or
    co-author expansion typically has 0–1 papers in the corpus — they are
    suggested precisely because you don't have them yet. Below two papers they
    have no map dot (`MIN_AUTHOR_PUBLICATIONS`), no sample titles (those are read from
    the local corpus), and no score (nothing to average). The suggestion card was
    therefore thinnest exactly where the user most needed evidence.

    Selection: their most-cited FIRST-AUTHOR works, topped up with their
    most-cited works in any position if they don't have enough. The top-up is not
    a nicety — a senior PI who publishes last-author would otherwise land nothing
    and stay invisible, which is the failure this function exists to remove.

    Papers land as `status='tracked'` (corpus context, never Library — D2/D4).

    Returns a summary dict; never raises on upstream failure.
    """

    def _log(step: str, message: str, **progress: Any) -> None:
        if log is not None:
            try:
                log(step, message, **progress)
            except Exception:
                logger.debug("seed log failed on %s", step, exc_info=True)

    oid_norm = normalize_openalex_id(author_openalex_id)
    summary: dict[str, Any] = {
        "author_openalex_id": oid_norm,
        "existing_local": 0,
        "papers_landed": 0,
        "first_author_used": 0,
        "topped_up": 0,
        "vectors_fetched": 0,
        "skipped": False,
        "reason": "",
    }
    if not oid_norm:
        summary["skipped"] = True
        summary["reason"] = "no_openalex_id"
        return summary

    existing = count_local_papers_for_author(conn, oid_norm)
    summary["existing_local"] = existing
    if existing >= target_papers:
        summary["skipped"] = True
        summary["reason"] = "already_covered"
        return summary

    # Finish local eligibility/dedup reads before spending upstream requests.
    # A failed read must not become a successful empty-catalogue outcome.
    seen_paper_ids = _existing_paper_ids_for_author(conn, oid_norm)

    # Gather over the network FIRST — never hold a write txn across HTTP.
    try:
        page = openalex_client.fetch_works_page_for_author(
            oid_norm, per_page=_SEED_SCAN_PER_PAGE, sort="cited_by_count:desc"
        )
    except Exception as exc:  # noqa: BLE001 — seeding never raises on upstream failure
        # RETRYABLE: no seed attempt is recorded, so the author stays pending
        # with the cause in the summary.
        logger.warning("seed: OpenAlex works fetch failed for %s: %s", oid_norm, exc)
        summary["skipped"] = True
        summary["reason"] = f"{type(exc).__name__}: {exc}"
        _log("seed_fetch", f"OpenAlex works fetch failed for {oid_norm}")
        return summary
    candidates = page.get("results") or []
    next_cursor = page.get("next_cursor")
    # What upstream actually HOLDS for this author, counted over the work types
    # ALMa ingests (the request filters them on the server). `total` is the
    # OpenAlex result count; the page length is the floor when it is absent.
    declared = page.get("total")
    declared_works = int(declared) if isinstance(declared, int) else len(candidates)
    summary["declared_works"] = declared_works

    if not candidates:
        summary["skipped"] = True
        summary["reason"] = "no_works"
        # Terminality is decided by what OpenAlex HOLDS (`meta.count`), never by
        # the length of this list. The request asks only for the work types
        # ALMa ingests (`openalex.work_types`), so `meta.count` counts those:
        # an author whose catalogue is all datasets or editorials declares 0
        # and is exhausted, as they should be. File-looking titles are still
        # dropped client side, so an author with ingestible works can arrive
        # here with an empty list and no error; stamping that terminal retired
        # seedable authors permanently (finding B-3, 2026-07-26).
        #
        # An upstream ERROR never reaches here (it raised above and is
        # retryable); only a genuinely empty catalogue is terminal.
        if declared_works < target_papers:
            _record_seed_attempt(
                conn, oid_norm, status=SEED_STATUS_EXHAUSTED,
                declared_works=declared_works, local_papers=existing,
                reason=f"OpenAlex holds only {declared_works} ingestible work(s) for this author",
            )
        _log("seed_fetch", f"No usable works on page 1 for {oid_norm}")
        return summary

    # Land papers until the author CLEARS the threshold, counting what actually
    # landed rather than what we tried. Two distinct ways a candidate yields
    # nothing, both observed on the first live run (2026-07-26):
    #   * near-duplicate top hits collapse onto one row via the dedup triple
    #     (OpenAlex lists "identification-categorization" and the en-dash
    #     variant as separate works);
    #   * the top-cited candidate is very often the ONE paper we already hold
    #     for them — `_upsert_work` returns that existing id and the authorship
    #     INSERT OR IGNORE is a no-op, so it is not new coverage.
    # Pre-seeding `seen_paper_ids` with what they already own makes both cases
    # fall out of the same guard. Without it, Shannon and Hoyer each reported
    # "1 paper landed" and stayed stuck at one paper.
    #
    # PAGINATED, because both of those failures consume candidates without
    # producing coverage. A single page meant an author whose top 50 works all
    # collapsed stayed short forever: the retryable status invited another run,
    # and every run re-fetched the identical page-1 and landed nothing again
    # (finding C-5, 2026-07-26). Walking the cursor also makes exhaustion
    # PROVABLE — see `catalogue_walked` below.
    needed = target_papers - existing
    now_iso = datetime.now(timezone.utc).isoformat()
    landed: list[str] = []
    pages_read = 0
    catalogue_walked = False

    while True:
        pages_read += 1
        # Already citation-desc from the API, so preserving order preserves rank.
        first_author = [
            w for w in candidates if _author_position_in_work(w, oid_norm) == "first"
        ]
        others = [w for w in candidates if _author_position_in_work(w, oid_norm) != "first"]
        ordered = first_author + others
        first_author_ids = {id(w) for w in first_author}

        with write_section(conn, label="seed suggestion author papers"):
            for work in ordered:
                if len(landed) >= needed:
                    break
                paper_id, _is_new = _upsert_work(conn, work, now=now_iso, path="seed")
                if paper_id is None or paper_id in seen_paper_ids:
                    continue
                seen_paper_ids.add(paper_id)
                _ensure_authorship_row(
                    conn,
                    paper_id=paper_id,
                    openalex_id=oid_norm,
                    # No fallback name. `_ensure_authorship_row` reads the
                    # correct display name for THIS author on THIS work out of
                    # the structured authorships. The old fallback took the
                    # comma-joined list's FIRST name, which is this author only
                    # when they are first — precisely not the top-up case this
                    # branch exists to serve (finding N-1, 2026-07-26).
                    display_name="",
                    work=work,
                )
                landed.append(paper_id)
                if id(work) in first_author_ids:
                    summary["first_author_used"] += 1
                else:
                    summary["topped_up"] += 1

        if len(landed) >= needed:
            break
        if not next_cursor:
            # Cursor ran out: we have now SEEN this author's whole catalogue.
            catalogue_walked = True
            break
        if pages_read >= _SEED_MAX_PAGES:
            break
        try:
            page = openalex_client.fetch_works_page_for_author(
                oid_norm,
                per_page=_SEED_SCAN_PER_PAGE,
                sort="cited_by_count:desc",
                cursor=next_cursor,
            )
        except Exception as exc:  # noqa: BLE001 — keep what landed; not terminal
            # `catalogue_walked` stays False, so the outcome below is retryable.
            logger.warning(
                "seed: OpenAlex page %d failed for %s: %s", pages_read + 1, oid_norm, exc
            )
            break
        candidates = page.get("results") or []
        next_cursor = page.get("next_cursor")
        if not candidates and not next_cursor:
            catalogue_walked = True
            break

    summary["papers_landed"] = len(landed)
    summary["pages_read"] = pages_read
    final_local = existing + len(landed)
    _log(
        "seed_papers",
        f"Landed {len(landed)} paper(s) for {oid_norm} over {pages_read} page(s) "
        f"({summary['first_author_used']} first-author, {summary['topped_up']} topped up)",
    )

    # Record the outcome so the health gap can CONVERGE. An author still short of
    # the threshold after we have seen their whole upstream catalogue can never
    # clear it — OpenAlex simply has fewer than `target_papers` works of an
    # ingested type for them (observed live: two suggested authors with exactly
    # one work in the entire index). Marking that terminal is what stops `authors.unplaceable` counting
    # them forever and every repair reporting "Seeded 0 of N".
    if final_local >= target_papers:
        status = SEED_STATUS_SEEDED
        reason = ""
    elif declared_works < target_papers:
        status = SEED_STATUS_EXHAUSTED
        reason = f"OpenAlex holds only {declared_works} ingestible work(s) for this author"
    elif catalogue_walked:
        # We walked the cursor to its end and STILL could not reach the target.
        # Upstream's count says it has enough works; every one of them either
        # dedups onto a paper we already hold or is unusable. Nothing a later
        # run can do differently, so this is terminal — the honest verdict a
        # single-page fetch could never reach (C-5).
        status = SEED_STATUS_EXHAUSTED
        reason = (
            f"walked all {declared_works} upstream work(s); none add new coverage"
        )
    else:
        # Page budget stopped us short of the end of the catalogue. Genuinely
        # retryable: there are unseen works left.
        status = SEED_STATUS_SEEDED
        reason = "target not reached; upstream has more works to try"
    summary["seed_status"] = status
    _record_seed_attempt(
        conn, oid_norm, status=status, declared_works=declared_works,
        local_papers=final_local, reason=reason,
    )

    if not landed:
        summary["reason"] = summary["reason"] or "nothing_landed"
        return summary

    # Vectors are what actually buy the map position — a paper with no embedding
    # leaves the author exactly as unplaceable as before.
    try:
        vectors = _fetch_missing_s2_vectors_for_author(conn, oid_norm, log=None)
        summary["vectors_fetched"] = int(vectors.get("vectors_fetched") or 0)
    except Exception as exc:  # noqa: BLE001 — a vector miss must not lose the papers
        logger.warning("seed: vector fetch failed for %s: %s", oid_norm, exc)

    try:
        summary["centroid_updated"] = refresh_author_centroid(
            conn, oid_norm, model=semantic_scholar.S2_SPECTER2_MODEL
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("seed: centroid refresh failed for %s: %s", oid_norm, exc)

    return summary


# -- batch variant ---------------------------------------------------

def backfill_all_resolved_authors(
    db_path: str,
    *,
    ctx: Any | None = None,
    limit: int | None = None,
    is_cancellation_requested: Callable[[], bool] | None = None,
) -> dict:
    """Run `refresh_author_works_and_vectors` over every resolved author with no
    settled OpenAlex works-fetch outcome.

    Selection goes through `authors_needing_works_sql` — the SAME selector the
    Health card's pending count uses — so the number shown and the set walked
    cannot drift. Commits between authors so concurrent reads stay responsive.
    """

    from alma.api.deps import open_db_connection
    from alma.services.author_hydrate import (
        authors_needing_works_params,
        authors_needing_works_sql,
    )

    conn = open_db_connection()
    try:
        sql = authors_needing_works_sql()
        params = authors_needing_works_params()
        if limit:
            sql += " LIMIT ?"
            params = (*params, limit)
        rows = conn.execute(sql, params).fetchall()
    finally:
        conn.close()

    candidates = [str(r["author_oid"]) for r in rows if r["author_oid"]]
    total = len(candidates)

    # Pre-flight: pipe-filter every candidate's profile into ONE cache so each
    # per-author run below skips its own profile roundtrip
    # (ceil(N/50) batched calls instead of N per-author calls). Failure is non-fatal: on a cache miss
    # `refresh_author_works_and_vectors` falls back to the per-author fetch.
    profile_cache: dict[str, AuthorRecord] = {}
    if candidates:
        try:
            prefetched = openalex_client.fetch_authors_outcome(candidates, batch_size=50, max_workers=4)
            profile_cache = {
                normalize_openalex_id(k): rec for k, rec in prefetched.rows_by_requested_id.items()
            }
        except Exception as exc:
            logger.warning(
                "author-works profile pre-fetch failed (falling back per-author): %s",
                exc,
            )
            profile_cache = {}
    summary = {
        "total": total,
        "processed": 0,
        "skipped": 0,
        "papers_new": 0,
        "vectors_fetched": 0,
        "centroids_updated": 0,
        "centroid_failures": 0,
        "failures": 0,
        "cancelled": False,
    }
    if ctx is not None:
        try:
            ctx.log_step(
                "start", message=f"Backfilling {total} authors", processed=0, total=total
            )
        except Exception:
            pass

    for idx, oid in enumerate(candidates, start=1):
        if is_cancellation_requested and is_cancellation_requested():
            summary["cancelled"] = True
            break
        try:
            per = refresh_author_works_and_vectors(
                db_path, oid, ctx=None, profile_cache=profile_cache
            )
        except Exception as exc:
            # Recorded retryable by the runner; named in Activity so a failed
            # author is visible in the job log, not only as a count.
            logger.warning("author backfill failed for %s: %s", oid, exc)
            summary["failures"] += 1
            _log_batch_step(ctx, "author_failed", f"{oid}: {type(exc).__name__}: {exc}")
            continue
        summary["processed"] += 1
        if per.get("skipped"):
            summary["skipped"] += 1
        summary["papers_new"] += int(per.get("papers_new") or 0)
        summary["vectors_fetched"] += int(per.get("vectors_fetched") or 0)
        if per.get("centroid_updated"):
            summary["centroids_updated"] += 1
        if per.get("centroid_error"):
            summary["centroid_failures"] += 1
            _log_batch_step(
                ctx, "centroid_failed", f"{oid}: works fetched, centroid not refreshed — {per['centroid_error']}"
            )
        if ctx is not None:
            try:
                ctx.log_step(
                    "progress",
                    message=f"Processed {idx}/{total}",
                    processed=idx,
                    total=total,
                )
            except Exception:
                pass
    # `processed` counts the authors that ran through, so the failures are added
    # back to get what was tried; a cancelled run stops short of `total`.
    summary["batch"] = batch_outcome(
        attempted=summary["processed"] + summary["failures"],
        failed=summary["failures"],
        incomplete=summary["centroid_failures"],
        noun="authors",
    )
    return summary


# -- helpers ---------------------------------------------------------

def _log_batch_step(ctx: Any | None, step: str, message: str) -> None:
    """Forward one batch event to the job's Activity log (no-op without a ctx)."""
    if ctx is None:
        return
    try:
        ctx.log_step(step, message=message)
    except Exception:
        logger.debug("ctx.log_step failed on %s", step, exc_info=True)


def _upsert_work(
    conn: sqlite3.Connection,
    work: dict,
    *,
    now: str,
    tier: str = "full",
    path: str = "author_works",
    sweep: bool = True,
) -> tuple[str | None, bool]:
    """Store one OpenAlex work through THE paper writer. Returns (root paper_id, is_new).

    ``tier`` is the ingest tier of a NEW row (``core.paper_tiers``). ``sweep``:
    see `application.ingest.persist` (False when the caller schedules its own
    single sweep for the whole run). ``now`` is unused (the writer stamps its
    own time) and kept for the callers' signature.
    """
    from alma.application.ingest import IngestItem, persist

    [result] = persist(
        conn,
        [IngestItem(work=work, key=str(work.get("openalex_id") or ""), source="openalex")],
        tier=tier,
        origin="author_works",
        path=path,
        sweep=sweep,
    ).results
    if result.root_id is None:
        return None, False
    return str(result.root_id), result.is_new


def _ensure_authorship_row(
    conn: sqlite3.Connection,
    *,
    paper_id: str,
    openalex_id: str,
    display_name: str,
    work: dict,
) -> None:
    """Insert a `publication_authors` row linking this paper to the author."""

    oid = canonical_author_oid(conn, openalex_id)
    if not oid or not is_standalone_paper(conn, paper_id):
        return
    # Prefer the structured authorships entry (it carries the correct
    # display_name for THIS author as listed on THIS paper, which may
    # differ from the profile's canonical name for past-name authors).
    display = display_name
    for ap in work.get("authorships") or []:
        if str(ap.get("openalex_id") or "").strip().lower() == oid.lower():
            candidate = str(ap.get("display_name") or "").strip()
            if candidate:
                display = candidate
            break
    conn.execute(
        """
        INSERT OR IGNORE INTO publication_authors
            (paper_id, openalex_id, display_name)
        VALUES (?, ?, ?)
        """,
        (paper_id, oid, display or ""),
    )
    refresh_centroids_after_write(conn, [paper_id])


__all__ = [
    "refresh_author_works_and_vectors",
    "backfill_all_resolved_authors",
    "refresh_author_centroid",
    "refresh_centroids_after_write",
    "take_centroid_refresh_counts",
    "refresh_centroids_for_papers",
    "seed_papers_for_author",
    "count_local_papers_for_author",
    "SEED_TARGET_PAPERS",
]
