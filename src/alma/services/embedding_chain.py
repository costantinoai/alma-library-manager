"""End-to-end coordinator for the hydration → vector chain.

On the unattended path (per-paper insert hooks, periodic scheduler sweeps)
three stages follow each other:

1. `run_corpus_metadata_rehydration` — multi-source metadata fanout
   (OpenAlex + Crossref + title-resolution).
2. The Semantic Scholar dispatcher (`s2_dispatch`) — S2 metadata and
   SPECTER2 vectors for every stored paper, in batches, on its own clocks.
3. `run_embedding_computation(scope="missing")` — local SPECTER2 fill
   for residual papers with title + abstract.

This module exposes the two tail-hooks:

- `schedule_post_hydration_chain` — after metadata hydration: wakes the S2
  dispatcher, or goes straight to the local fill when S2 has nothing due.
- `schedule_post_s2_chain` — after the S2 dispatcher: the local fill.

**The chain only fires on unattended runs.** Each parent runner
checks its own ``trigger_source`` via
``alma.api.scheduler.get_job_trigger_source`` before calling its
chain hook. A value of ``"user"`` means the parent run was kicked
off by a manual Settings button; the per-button contract there is
"do exactly what the label says," so chaining is suppressed and a
``chain_*_skipped`` log line is emitted instead. Any other source
(``"auto:..."`` from a prior chain step, ``"scheduler"`` from
periodic sweeps, ``None`` from internal callers) chains normally.
The user has separate Settings buttons for every step (Resolve
Missing Identity / Fetch Missing S2 Vectors / AI Compute Missing) so
manual control is always available without surprise side-effects.

Each local schedule call:

- Imports the scheduler lazily so this module remains importable from
  CLI / test contexts where `alma.api.scheduler` isn't wired.
- Skips when zero candidates remain (the next stage has nothing to do).
- Uses `find_active_job` for idempotency — a sweep that already has
  the same operation_key in flight is reused, not duplicated.
- Stamps `chain_id` (a uuid hex shared across the child jobs)
  into the Activity metadata so the UI can render the sequence as one
  block.
"""
from __future__ import annotations

import logging
import sqlite3
import uuid
from collections.abc import Callable
from datetime import timedelta
from typing import Any

from alma.core.job_envelope import target_scoped_operation_key
from alma.core.paper_tiers import maintained_paper_sql
from alma.core.utils import normalize_id_list

logger = logging.getLogger(__name__)

# Operation key used for `find_active_job` deduplication. It must match
# nothing else in the codebase that targets the same Activity slot.
_LOCAL_FILL_OPERATION_KEY = "embeddings.local_specter2_fill"


def _queued_clause(queued_only: bool, alias: str = "p") -> str:
    """`AND <queued predicate>` when restricting a candidate count to the
    enqueued-but-never-attempted subset (41.3), else empty. Reuses the ONE shared
    predicate so S2 / local / identity / metadata all agree on "queued"."""
    if not queued_only:
        return ""
    from alma.services.corpus_rehydrate import queued_metadata_exists_sql

    return f"AND {queued_metadata_exists_sql(alias)}"


def _new_chain_id() -> str:
    return uuid.uuid4().hex[:10]


def _hop_trigger(reason: str, parent_trigger_source: str | None) -> str:
    """A chain hop's trigger, from the one owner (`scheduler.follow_on_trigger`)."""
    from alma.api.scheduler import follow_on_trigger

    return follow_on_trigger(reason, parent_trigger_source=parent_trigger_source)


def _has_local_specter2_provider(conn: sqlite3.Connection) -> bool:
    """True iff the active provider can compute SPECTER2 locally."""
    try:
        from alma.ai.providers import get_active_provider

        provider = get_active_provider(conn)
        if provider is None:
            return False
        return (
            getattr(provider, "name", "") == "local"
            and getattr(provider, "model_name", "") == "allenai/specter2_base"
        )
    except Exception:
        return False


def _count_s2_fetch_terminal(conn: sqlite3.Connection) -> int:
    """Papers with a DOI/s2_id and no S2 vector that are FINAL in the S2 fetch
    ledger: Semantic Scholar was asked and has no vector for their current ids
    (`s2_dispatch.S2_VECTOR_FINAL_STATUSES`). The complement of
    ``_count_s2_fetch_candidates``: these will NOT be re-fetched, so the Health
    page surfaces them as 'no fix via S2 — only local fill helps'."""
    from alma.services.s2_dispatch import s2_vector_final_sql, s2_vector_stored_sql

    try:
        row = conn.execute(
            f"""
            SELECT COUNT(*) AS c
            FROM papers p
            WHERE {s2_vector_final_sql("p")}
            AND NOT {s2_vector_stored_sql("p")}
            AND {maintained_paper_sql("p")}
            """
        ).fetchone()
        return int((row["c"] if row else 0) or 0)
    except sqlite3.OperationalError:
        return 0


def _count_s2_recheck_waiting(conn: sqlite3.Connection) -> int:
    """Recent papers S2 had no vector for, waiting for their next scheduled ask
    (`s2_dispatch`): neither an open gap nor final. Health names them in a note."""
    from alma.services.s2_dispatch import s2_vector_asked_again_later_sql

    try:
        row = conn.execute(
            f"""
            SELECT COUNT(*) AS c
            FROM papers p
            WHERE {s2_vector_asked_again_later_sql("p")}
            AND {maintained_paper_sql("p")}
            """
        ).fetchone()
        return int((row["c"] if row else 0) or 0)
    except sqlite3.OperationalError:
        return 0


def _count_s2_fetch_candidates(
    conn: sqlite3.Connection,
    *,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
    queued_only: bool = False,
    due_only: bool = False,
) -> int:
    """Papers Semantic Scholar may still give a vector for (`s2_dispatch`).

    The default counts the open gap, papers waiting on a retry clock included:
    what Health shows as fetchable. ``queued_only`` (41.3) keeps the part that
    is waiting: enqueued and never attempted, or deferred with a retry clock
    running (a 429). A recent paper that is only asked again later is not in
    the gap (`_count_s2_recheck_waiting`).
    ``due_only`` keeps what a fetch run asks now; the callers that decide
    whether to start or continue a run use it, so no run starts for papers that
    all wait on a clock.
    """
    from alma.services.s2_dispatch import (
        s2_vector_due_sql,
        s2_vector_gap_sql,
        s2_vector_waiting_sql,
    )

    try:
        target_ids = normalize_id_list(target_paper_ids)
        target_clause = ""
        params: list[Any] = []
        if target_ids:
            target_clause = f"AND p.id IN ({','.join('?' for _ in target_ids)})"
            params.extend(target_ids)
        queued_clause = ""
        if queued_only:
            from alma.services.corpus_rehydrate import queued_metadata_exists_sql

            queued_clause = f"AND ({queued_metadata_exists_sql('p')} OR {s2_vector_waiting_sql('p')})"
        rule = s2_vector_due_sql("p") if due_only else s2_vector_gap_sql("p")
        row = conn.execute(
            f"""
            SELECT COUNT(*) AS c
            FROM papers p
            WHERE {rule}
            AND {maintained_paper_sql("p")}
            {target_clause}
            {queued_clause}
            """,
            params,
        ).fetchone()
        return int((row["c"] if row else 0) or 0)
    except sqlite3.OperationalError:
        return 0


def _count_local_specter2_candidates(
    conn: sqlite3.Connection,
    *,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
    queued_only: bool = False,
) -> int:
    """Papers that local SPECTER2 *can* compute right now.

    ``queued_only`` (41.3) restricts to the enqueued-never-attempted subset for
    the Health "queued" split.
    """
    try:
        from alma.discovery.semantic_scholar import S2_SPECTER2_MODEL

        model = S2_SPECTER2_MODEL
        target_ids = normalize_id_list(target_paper_ids)
        target_clause = ""
        params: list[Any] = [model]
        if target_ids:
            target_clause = f"AND p.id IN ({','.join('?' for _ in target_ids)})"
            params.extend(target_ids)
        queued_clause = _queued_clause(queued_only)
        row = conn.execute(
            f"""
            SELECT COUNT(*) AS c
            FROM papers p
            WHERE NOT EXISTS (
                SELECT 1 FROM publication_embeddings pe
                WHERE pe.paper_id = p.id AND pe.model = ?
            )
            AND {maintained_paper_sql("p")}
            {target_clause}
            {queued_clause}
            AND COALESCE(NULLIF(TRIM(p.title), ''), '') != ''
            AND COALESCE(NULLIF(TRIM(p.abstract), ''), '') != ''
            """,
            params,
        ).fetchone()
        return int((row["c"] if row else 0) or 0)
    except sqlite3.OperationalError:
        return 0


def _schedule_with_envelope(
    *,
    operation_key: str,
    job_id_prefix: str,
    chain_id: str,
    chain_step: str,
    trigger_source: str,
    queued_message: str,
    runner_factory: Callable[[str], Callable[..., Any]],
    log_data: dict[str, Any] | None = None,
    parent_job_id: str | None = None,
    start_after: timedelta | None = None,
) -> str | None:
    """Chain-coordinator wrapper around :func:`core.job_envelope.schedule_with_envelope`.

    Always stamps ``chain_id`` / ``chain_step`` on the Activity row and
    logs ``"Auto-queued by chain coordinator"``; the underlying envelope
    is the same one paper / author hydration sweeps use.
    """
    from alma.core.job_envelope import schedule_with_envelope

    return schedule_with_envelope(
        start_after=start_after,
        operation_key=operation_key,
        job_id_prefix=job_id_prefix,
        trigger_source=trigger_source,
        queued_message=queued_message,
        runner_factory=runner_factory,
        chain_id=chain_id,
        chain_step=chain_step,
        parent_job_id=parent_job_id,
        log_message="Auto-queued by chain coordinator",
        log_data=log_data,
    )


def schedule_post_hydration_chain(
    conn: sqlite3.Connection,
    *,
    chain_id: str | None = None,
    trigger_reason: str = "post_hydration",
    parent_trigger_source: str | None = None,
    parent_job_id: str | None = None,
    limit: int | None = None,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
) -> dict[str, Any]:
    """After metadata hydration: wake the S2 dispatcher, or start the local fill.

    S2 has work due for the run's papers (``target_paper_ids``, else any paper;
    `s2_dispatch.has_due_papers`): the dispatcher is woken
    (`s2_dispatch.request_s2_dispatch`) and starts the local fill when it ends.
    Nothing due at S2: the local fill is queued now (`schedule_post_s2_chain`),
    which runs only where the profile allows it. ``parent_trigger_source`` is
    the finishing run's trigger, ``parent_job_id`` its job id: the local fill
    names it as its parent in Activity.

    Returns ``{"chain_id": str, "scheduled_jobs": list[str], ...}``.
    """
    from alma.services.s2_dispatch import has_due_papers, request_s2_dispatch

    chain_id = chain_id or _new_chain_id()
    target_ids = normalize_id_list(target_paper_ids)
    if has_due_papers(conn, target_paper_ids=target_ids or None):
        # The run's own papers are attributed to it: Activity shows a child row
        # under it for each S2 request that carries them (ledger 120 step 5).
        job_id = request_s2_dispatch(
            reason=trigger_reason, parent_job_id=parent_job_id, paper_ids=target_ids or None
        )
        return {
            "chain_id": chain_id,
            "scheduled_jobs": [],
            "s2_dispatch": job_id,
            "target_paper_ids": target_ids,
        }
    # Nothing due at S2: the papers S2 has no vector for go straight to the
    # local fill, which runs only where the profile allows it (local SPECTER2
    # provider, not light, FULL papers).
    local = schedule_post_s2_chain(
        conn,
        chain_id=chain_id,
        trigger_reason=trigger_reason,
        parent_trigger_source=parent_trigger_source,
        parent_job_id=parent_job_id,
        limit=limit,
        target_paper_ids=target_ids,
    )
    return {
        "chain_id": chain_id,
        "scheduled_jobs": list(local.get("scheduled_jobs") or []),
        "skipped": "no_candidates",
        "local_fill": local,
        "target_paper_ids": target_ids,
    }


def schedule_post_s2_chain(
    conn: sqlite3.Connection,
    *,
    chain_id: str | None = None,
    trigger_reason: str = "post_s2_fetch",
    parent_trigger_source: str | None = None,
    parent_job_id: str | None = None,
    limit: int | None = None,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
    start_after: timedelta | None = None,
) -> dict[str, Any]:
    """After the S2 dispatcher: queue local SPECTER2 fill if useful.

    Skips unless the active provider IS local SPECTER2. The previous
    decision (`CONTRACTS.md` Phase 3) explicitly forbids
    auto-fanout on a model switch — this hook only fires because the
    user already opted in by configuring the local provider AND a paper
    was inserted, so there's clear intent.
    """
    target_ids = normalize_id_list(target_paper_ids)
    return _schedule_local_run(
        conn,
        scope="missing",
        operation_key=_LOCAL_FILL_OPERATION_KEY,
        job_id_prefix="auto_local_specter2",
        chain_step="local_specter2_fill",
        what="Local SPECTER2 fill",
        count=lambda: _count_local_specter2_candidates(conn, target_paper_ids=target_ids or None),
        chain_id=chain_id,
        trigger_reason=trigger_reason,
        parent_trigger_source=parent_trigger_source,
        parent_job_id=parent_job_id,
        limit=limit,
        target_ids=target_ids,
        start_after=start_after,
    )


def count_local_reencode_candidates(
    conn: sqlite3.Connection,
    *,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
) -> int:
    """Papers whose local vector an older encoder made (`embeddings.local_reencode_due_sql`)."""
    from alma.services.embeddings import local_reencode_due_sql

    due_sql, params = local_reencode_due_sql("p")
    target_ids = normalize_id_list(target_paper_ids)
    target_clause = ""
    if target_ids:
        target_clause = f"AND p.id IN ({','.join('?' for _ in target_ids)})"
        params = [*params, *target_ids]
    row = conn.execute(
        f"""
        SELECT COUNT(*)
        FROM papers p
        WHERE {due_sql}
        AND {maintained_paper_sql("p")}
        {target_clause}
        AND COALESCE(NULLIF(TRIM(p.title), ''), '') != ''
        AND COALESCE(NULLIF(TRIM(p.abstract), ''), '') != ''
        """,
        params,
    ).fetchone()
    return int(row[0] or 0)


def schedule_local_reencode(
    conn: sqlite3.Connection,
    *,
    chain_id: str | None = None,
    trigger_reason: str = "coverage_sweep",
    parent_trigger_source: str | None = None,
    parent_job_id: str | None = None,
    limit: int | None = None,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
    start_after: timedelta | None = None,
) -> dict[str, Any]:
    """Queue the operation that computes again every local vector an older encoder made.

    Every install runs it once, with no guess about which machine wrote what:
    a local vector stored before the encoder was recorded (torch, or the 8-bit
    ONNX model of the retired lite image) is replaced through
    `embeddings.store_local_vectors`, which marks it. Same rules as the fill:
    only with local SPECTER2 active, in slices that each name the one before as
    parent, giving way to the owner. The local fill check starts it when the
    fill has nothing left (`scheduler.local_fill_check_periodic`).
    """
    from alma.services.embeddings import REENCODE_OPERATION_KEY

    target_ids = normalize_id_list(target_paper_ids)
    return _schedule_local_run(
        conn,
        scope="reencode",
        operation_key=REENCODE_OPERATION_KEY,
        job_id_prefix="auto_local_reencode",
        chain_step="local_specter2_reencode",
        what="Re-embedding of vectors from an older encoder",
        count=lambda: count_local_reencode_candidates(conn, target_paper_ids=target_ids or None),
        chain_id=chain_id,
        trigger_reason=trigger_reason,
        parent_trigger_source=parent_trigger_source,
        parent_job_id=parent_job_id,
        limit=limit,
        target_ids=target_ids,
        start_after=start_after,
    )


def _schedule_local_run(
    conn: sqlite3.Connection,
    *,
    scope: str,
    operation_key: str,
    job_id_prefix: str,
    chain_step: str,
    what: str,
    count: Callable[[], int],
    chain_id: str | None,
    trigger_reason: str,
    parent_trigger_source: str | None,
    parent_job_id: str | None,
    limit: int | None,
    target_ids: list[str],
    start_after: timedelta | None,
) -> dict[str, Any]:
    """Queue one local SPECTER2 run (`embeddings.run_embedding_computation` with ``scope``).

    Skips without local SPECTER2 or without candidates; joins a run already in
    flight under the same operation key.
    """
    chain_id = chain_id or _new_chain_id()
    scheduled: list[str] = []
    local_limit = None if limit is None else max(1, int(limit))

    if not _has_local_specter2_provider(conn):
        return {
            "chain_id": chain_id,
            "scheduled_jobs": scheduled,
            "skipped": "no_local_specter2",
            "target_paper_ids": target_ids,
        }

    candidates = count()
    if candidates == 0:
        return {
            "chain_id": chain_id,
            "scheduled_jobs": scheduled,
            "skipped": "no_candidates",
            "target_paper_ids": target_ids,
        }

    def _runner_factory(job_id: str) -> Callable[[], Any]:
        from alma.api.scheduler import (
            add_job_log,
            is_cancellation_requested,
            set_job_status,
        )
        from alma.services.embeddings import run_embedding_computation

        def _run() -> Any:
            return run_embedding_computation(
                job_id,
                scope=scope,
                limit=local_limit,
                target_paper_ids=target_ids,
                set_job_status=set_job_status,
                add_job_log=add_job_log,
                is_cancellation_requested=is_cancellation_requested,
            )

        return _run

    job_id = _schedule_with_envelope(
        operation_key=target_scoped_operation_key(operation_key, target_ids),
        job_id_prefix=job_id_prefix,
        chain_id=chain_id,
        chain_step=chain_step,
        trigger_source=_hop_trigger(trigger_reason, parent_trigger_source),
        parent_job_id=parent_job_id,
        queued_message=f"{what} auto-queued for {min(candidates, local_limit or candidates)} candidate(s)",
        # The work goes in slices: the next one starts after a short breath,
        # so a waiting job gets its turn (`embeddings.FILL_SLICE_PAUSE_S`).
        start_after=start_after,
        runner_factory=_runner_factory,
        log_data={
            "limit": local_limit,
            "target_paper_ids": target_ids,
            "target_count": len(target_ids),
            "candidate_count": candidates,
        },
    )
    if job_id:
        scheduled.append(job_id)
    return {
        "chain_id": chain_id,
        "scheduled_jobs": scheduled,
        "limit": local_limit,
        "target_paper_ids": target_ids,
    }
