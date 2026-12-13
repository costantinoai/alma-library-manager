"""Maintenance-task registry (task 24, Pillar 2) — the bridge between the
canonical health dimensions (``alma.services.health``) and the bounded repair
runners.

Each :class:`MaintenanceTask` declares a stable ``key`` (equal to the health
dimension's ``repair_task``), a human label, which health dimensions it
repairs, the canonical "pending work" count to read, the bounded runner to
invoke, a cost class, a default daily cap, and whether the idle healer may run
it unattended (**default OFF** — opt-in only).

The SAME runner backs three callers — the manual Settings buttons, the
Health-page *Run now* action, and the periodic healer (Phase 4) — differing
only in ``trigger_source``. We reuse each runner's existing ``operation_key``
(rather than minting a ``maintenance.*`` key) so operation history stays
unified: "last run" on the Health page reflects every execution, however it
was triggered. ``find_active_job`` (inside ``schedule_with_envelope``) keys off
that same ``operation_key``, so a Run-now can never double-fire alongside a
manual job already in flight.

Pure orchestration + reads — no new tables. Per-task config lives in
``discovery_settings`` under three separated, validated keys:
``maintenance.<key>.auto_enabled`` (the task's override of the "Keep my data
repaired" switch ``maintenance.auto_repair_enabled``; absent while the task
follows it; never true for a destructive task), ``maintenance.<key>.auto_daily_cap`` (unattended units per
UTC day) and ``maintenance.<key>.remembered_manual_limit`` (the visible Run-now
default). The size of an upstream request is the task's own, not a setting.
The ambiguous legacy ``enabled`` / ``daily_cap`` / ``batch_size`` keys are
migrated once at startup by ``migrate_maintenance_config`` and then deleted;
forward code reads only the three current keys.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import sqlite3
import time
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass, fields
from datetime import datetime, timedelta
from typing import Any

from alma.application import materialized_views as mv
from alma.application.discovery.frontier import DEFAULT_BUILD_LIMIT as FRONTIER_WINDOW
from alma.application.followed_authors import LIBRARY_UPKEEP_MIN_SAVED_PAPERS
from alma.core.author_identity import author_operation_key
from alma.core.operations.batch_outcome import batch_outcome
from alma.core.sql_helpers import is_missing_table
from alma.core.time import utcnow, utcnow_aware
from alma.discovery.defaults import read_discovery_setting
from alma.services import health as health_service
from alma.services.maintenance_contracts import (
    MaintenanceAssessmentError,
    MaintenanceRunPlan,
    MaintenanceRunSpec,
    MaintenanceStage,
    MaintenanceTask,
    MaintenanceTrigger,
    MaintenanceUnit,
    MaintenanceValidationError,
    PlanDependency,
    ScopeSpec,
    StageBudget,
    TargetKind,
    fingerprint_plan,
)

logger = logging.getLogger(__name__)

# The idle healer processes at most this many items per task per tick. Small +
# frequent keeps each run gentle on the upstream APIs and the writer lock; the
# per-task daily_cap bounds the total across a UTC day.
HEALER_PER_TICK_LIMIT = 50

# Cost classes — surfaced so the UI / healer can reason about how heavy a task
# is before running it unattended.
COST_CHEAP = "cheap"  # local DB work only
COST_NETWORK = "network"  # remote API calls (OpenAlex / Crossref / S2)
COST_COMPUTE = "compute"  # local CPU/GPU (SPECTER2)

SOURCE_OPENALEX = "openalex"
SOURCE_SEMANTIC_SCHOLAR = "semantic_scholar"
SOURCE_CROSSREF = "crossref"
SOURCE_ORCID = "orcid"
SOURCE_LANDING_PAGE = "landing_page"

# Human labels for the ordered stage groups the Health UI renders (Checkpoint G).
# The backend owns grouping + order + labels; the frontend renders these stages
# verbatim with no hard-coded task-key arrays.
STAGE_LABELS: dict[MaintenanceStage, str] = {
    MaintenanceStage.AUTHOR_IDENTITY: "Author identity & profile",
    MaintenanceStage.AUTHOR_CANONICALIZATION: "Author canonicalization",
    MaintenanceStage.AUTHOR_WORKS: "Author works",
    MaintenanceStage.PAPER_IDENTITY: "Paper identity",
    MaintenanceStage.PAPER_METADATA: "Paper metadata",
    MaintenanceStage.PAPER_CANONICALIZATION: "Canonicalize papers",
    MaintenanceStage.REMOTE_VECTORS: "Vectors — Semantic Scholar",
    MaintenanceStage.LOCAL_EMBEDDINGS: "Vectors — local embeddings",
    MaintenanceStage.DERIVED: "Derived data",
    MaintenanceStage.CLEANUP: "Cleanup",
    MaintenanceStage.HOUSEKEEPING: "Database housekeeping",
}


# --------------------------------------------------------------------------
# Runner bindings — bind the scheduler callbacks to each bounded runner at the
# service layer (mirroring the route wrappers in ai.py) so this module never
# imports the route layer. Each takes (job_id, cap) and returns None; ``cap``
# bounds the work so daily caps + run-now stay predictable.
# --------------------------------------------------------------------------


Targets = "list[str] | tuple[str, ...] | None"


@contextmanager
def _maintenance_conn():
    """One open → run → close pattern for the runners whose application function
    takes a DB connection (the deep-refresh / GC / ORCID-dedup sweeps). The other
    runners hand the connection to the service via callback or a db path; this
    converges the connection-taking ones onto a single, obvious lifecycle so a
    reader never has to reverse-engineer who closes what. Lazy import keeps this
    module importable without the FastAPI app loaded."""
    from alma.api.deps import open_db_connection

    conn = open_db_connection()
    try:
        yield conn
    finally:
        conn.close()


def _run_corpus_metadata(job_id: str, cap: int, target_paper_ids=None, params=None) -> None:
    from alma.api.scheduler import add_job_log, is_cancellation_requested, set_job_status
    from alma.services.corpus_rehydrate import run_corpus_metadata_rehydration

    run_corpus_metadata_rehydration(
        job_id,
        limit=cap,
        target_paper_ids=target_paper_ids,
        set_job_status=set_job_status,
        add_job_log=add_job_log,
        is_cancellation_requested=is_cancellation_requested,
    )


def _run_s2_vector(job_id: str, cap: int, target_paper_ids=None, params=None) -> dict:
    """The repair button: a scoped run of the S2 dispatcher (ledger 120 step 4).

    Only ``target_paper_ids`` (else any due paper), at most ``cap`` of them, under
    this job: the dispatcher's slices and lock, so it never asks S2 beside the
    automatic run. Stop ends it after the request under way; nothing follows it.
    The request size is the transport's (`s2_vectors.max_vector_chunk_papers`).
    """
    from alma.api.scheduler import add_job_log, is_cancellation_requested, set_job_status
    from alma.services.s2_dispatch import run_dispatch

    return run_dispatch(
        job_id,
        target_paper_ids=target_paper_ids,
        cap=cap,
        set_job_status=set_job_status,
        add_job_log=add_job_log,
        is_cancellation_requested=is_cancellation_requested,
    )


def _run_embedding(job_id: str, cap: int, target_paper_ids=None, params=None) -> None:
    from alma.api.scheduler import add_job_log, is_cancellation_requested, set_job_status
    from alma.services.embeddings import run_embedding_computation

    # scope="missing_stale" keeps history under the same operation_key as the
    # manual Compute-Embeddings button (ai.compute_embeddings).
    run_embedding_computation(
        job_id,
        scope="missing_stale",
        limit=cap,
        target_paper_ids=target_paper_ids,
        set_job_status=set_job_status,
        add_job_log=add_job_log,
        is_cancellation_requested=is_cancellation_requested,
    )


def _run_title_resolution(job_id: str, cap: int, target_paper_ids=None, params=None) -> None:
    # The title-resolution sweep scans title-only papers globally; it has no
    # target_paper_ids parameter, so per-paper targeting is a no-op (bulk run).
    from alma.api.scheduler import add_job_log, is_cancellation_requested, set_job_status
    from alma.services.title_resolution import run_title_resolution_sweep

    run_title_resolution_sweep(
        job_id,
        limit=cap,
        set_job_status=set_job_status,
        add_job_log=add_job_log,
        is_cancellation_requested=is_cancellation_requested,
    )


# --- Author / dedup jobs folded in from the old Corpus-maintenance card ------
# These reuse the exact service functions the legacy routes called.
# ``schedule_with_envelope`` already opened the queued operation_status row under
# the task's *base* operation_key; the underlying fn (or schedule_immediate's
# auto-finalize) then updates it by job_id WITHOUT re-stamping operation_key
# (COALESCE preserves it), so "last run" + idempotency stay keyed to the base.


def _run_author_metadata(job_id: str, cap: int, target_paper_ids=None, params=None) -> None:
    from alma.api.scheduler import add_job_log, is_cancellation_requested, set_job_status
    from alma.services.author_hydrate import run_author_metadata_rehydration

    run_author_metadata_rehydration(
        job_id,
        limit=cap,
        force=bool((params or {}).get("force", False)),
        set_job_status=set_job_status,
        add_job_log=add_job_log,
        is_cancellation_requested=is_cancellation_requested,
    )


def _run_gc_orphan_authors(job_id: str, cap: int, target_paper_ids=None, params=None):
    from alma.application.author_lifecycle import garbage_collect_orphan_authors
    from alma.application.followed_authors import ensure_followed_author_contract
    from alma.core.db_write import write_section

    dry_run = bool((params or {}).get("dry_run", False))
    # cap = the run's total budget (was previously ignored — the sweep collected
    # every orphan regardless of the cap).
    with _maintenance_conn() as conn:
        # Maintenance home for followed_authors canonicalization (43.1). The
        # per-request read paths no longer heal legacy raw-id rows, so a
        # background sweep keeps them converging on the canonical authors.id
        # contract. Gated background write — never on a GET.
        if not dry_run:
            try:
                with write_section(conn, label="followed_authors contract heal"):
                    ensure_followed_author_contract(conn)
            except Exception:
                logger.debug("followed_authors contract heal skipped", exc_info=True)
        return garbage_collect_orphan_authors(conn, dry_run=dry_run, limit=cap, job_id=job_id)


def _run_dedup_orcid(job_id: str, cap: int, target_paper_ids=None, params=None):
    from alma.application.author_merge import scan_duplicate_candidates

    # SCAN (non-destructive): discover ORCID split-profiles and RECORD mergeable
    # pairs for review — never merges. cap = the run's total budget (one ORCID
    # network call per pending followed author).
    with _maintenance_conn() as conn:
        return scan_duplicate_candidates(conn, limit=cap, job_id=job_id)


def _run_apply_orcid_merges(job_id: str, cap: int, target_paper_ids=None, params=None):
    from alma.application.author_merge import apply_merge_candidates

    # APPLY (destructive): merge the pending candidates the scan recorded, up to
    # the run budget. Gated behind the Health review dialog's confirmation token.
    with _maintenance_conn() as conn:
        return apply_merge_candidates(conn, limit=cap, job_id=job_id)


def _run_dedup_preprint_twins(job_id: str, cap: int, target_paper_ids=None, params=None):
    from alma.api.deps import _db_path
    from alma.application.preprint_dedup import run_preprint_dedup

    scope = str((params or {}).get("scope") or "library")
    return run_preprint_dedup(_db_path(), limit=cap, scope=scope)


def _run_paper_group_reconcile(job_id: str, cap: int, target_paper_ids=None, params=None):
    """Use the shared reconciler with short atomic group writes and Activity logs.

    ``params['dry_run']`` previews instead: the same selectors, no writes, so the
    manual button can show what a pass would repair before you start one.
    """
    from alma.api.scheduler import add_job_log, set_job_status
    from alma.core.db_write import write_section
    from alma.core.time import utcnow
    from alma.services.paper_group_reconcile import reconcile_paper_groups

    def report(phase, counts):
        message = counts.get("message") or (
            f"Paper groups — {phase}: " + "; ".join(f"{key}={value}" for key, value in counts.items())
        )
        add_job_log(job_id, message, step=f"reconcile_{phase}", data=dict(counts))
        set_job_status(job_id, message=message)

    dry_run = bool((params or {}).get("dry_run", False))
    with _maintenance_conn() as conn:
        result = reconcile_paper_groups(
            conn, limit=cap,
            section=None if dry_run else (
                lambda unit: write_section(conn, label=f"papers.reconcile_groups:{unit}")
            ),
            on_phase=report,
            dry_run=dry_run,
        )
    if result["errors"]:
        set_job_status(job_id, status="failed", finished_at=utcnow().isoformat(),
                       message=result["message"], result=result)
    return result


def _run_paper_relation_sweep(job_id: str, cap: int, target_paper_ids=None, params=None):
    """Ask bioRxiv and Crossref which published work each preprint became."""
    from alma.services.paper_relations import run_relation_sweep

    with _maintenance_conn() as conn:
        return run_relation_sweep(conn, limit=cap)


def _run_authorship_check(job_id: str, cap: int, target_paper_ids=None, params=None):
    """Verify papers with stacked author rows against OpenAlex (non-destructive).

    Records one verdict per paper; never deletes or rewrites author rows. Every
    batch logs its counts to Activity; a fetch that failed writes no verdict and
    fails the run loudly, so an outage can never read as "all clean".
    """
    from alma.api.scheduler import add_job_log, set_job_status
    from alma.core.time import utcnow
    from alma.services.health_authorship_check import run_authorship_check

    def report(summary):
        message = (
            f"Stacked author rows — checked {summary['checked']} of {summary['candidates']}, "
            f"{summary['errors']} failed"
        )
        add_job_log(
            job_id, message, step="authorship_check_batch",
            data={"verdicts": dict(summary["verdicts"]), "errors": summary["errors"]},
        )
        set_job_status(job_id, message=message, processed=summary["checked"] + summary["errors"],
                       total=summary["candidates"])

    with _maintenance_conn() as conn:
        result = run_authorship_check(conn, limit=cap, on_batch=report)
    for failure in result["failures"]:
        add_job_log(job_id, f"No verdict for {failure['paper_id']}: {failure['error']}",
                    level="WARNING", step="authorship_check_skip", data=failure)
    add_job_log(job_id, result["message"], step="authorship_check_done",
                data={"verdicts": result["verdicts"], "errors": result["errors"],
                      "polluted": result["polluted"]})
    if result["errors"]:
        set_job_status(job_id, status="failed", finished_at=utcnow().isoformat(),
                       message=result["message"], result=result)
    return result


def _run_collapse_duplicate_identity(job_id: str, cap: int, target_paper_ids=None, params=None):
    """Collapse the LEGACY same-openalex_id duplicate backlog (non-destructive)."""
    from alma.api.deps import _db_path
    from alma.application.preprint_dedup import run_duplicate_identity_collapse

    return run_duplicate_identity_collapse(_db_path(), limit=cap)


# --- Checkpoint C: discrete author / derived / cleanup / housekeeping runners --
# These split the old monolithic "deep refresh" (which hid identity + works +
# vectors + centroid in one call) and register the derived-data rebuilds that
# previously lived only as scattered routes, so the Health page shows the FULL
# ordered maintenance DAG instead of nine cards. Each binds to the canonical
# existing service function — no logic is duplicated here.


class _ProgressCtx:
    """Minimal ``ctx`` adapter forwarding a service's ``log_step`` progress to
    the Activity row, so batch runners written for the route layer report
    processed/total under the maintenance envelope without bespoke wiring.
    ``job_id`` is public: work the service hands on names this job as its
    parent (`ingest.job_id_of`)."""

    def __init__(self, job_id: str, set_job_status: Callable[..., Any], add_job_log: Callable[..., Any]):
        self.job_id = job_id
        self._set = set_job_status
        self._log = add_job_log

    def log_step(self, step: str, *, message: str | None = None, processed=None, total=None, **_: Any) -> None:
        fields = {k: v for k, v in {"processed": processed, "total": total}.items() if v is not None}
        if fields:
            self._set(self.job_id, **fields)
        if message:
            self._log(self.job_id, message, step=step)


def _run_author_works(job_id: str, cap: int, target_paper_ids=None, params=None):
    """Author works expansion (step 3): paginate + upsert each resolved author's
    OpenAlex works (and the centroid they imply; their S2 vectors go to the S2
    dispatcher). Bounded by `cap` authors. Distinct from `author_metadata` (identity/profile fill) and
    `author_centroids` (centroid-only recompute)."""
    from alma.api.deps import _db_path
    from alma.api.scheduler import add_job_log, is_cancellation_requested, set_job_status
    from alma.application.author_backfill import backfill_all_resolved_authors

    ctx = _ProgressCtx(job_id, set_job_status, add_job_log)
    return backfill_all_resolved_authors(
        _db_path(),
        ctx=ctx,
        limit=cap,
        is_cancellation_requested=lambda: is_cancellation_requested(job_id),
    )


def _run_author_seed_thin(job_id: str, cap: int, target_paper_ids=None, params=None):
    """Seed the few most-cited own papers for authors the corpus barely holds.

    The repair for `authors.unplaceable`. Cheap and bounded (a page of works per
    author), unlike `author_works`, which paginates an author's whole output —
    this only needs enough papers to clear `MIN_AUTHOR_PUBLICATIONS` so the author gains
    a map position, sample titles, and a score.
    """
    from alma.api.deps import _db_path
    from alma.api.scheduler import add_job_log, is_cancellation_requested, set_job_status
    from alma.application.authors import seed_thin_suggestion_authors

    ctx = _ProgressCtx(job_id, set_job_status, add_job_log)
    # `cap` bounds the number of authors SEEDED, never the window inspected —
    # the window is always the same one `count_thin_suggested_authors` counts,
    # so a small auto chunk drains it across runs instead of re-reading the same
    # top slice forever. See `SUGGESTION_REVIEW_WINDOW`.
    return seed_thin_suggestion_authors(
        _db_path(),
        max_seeds=max(1, cap),
        ctx=ctx,
        is_cancellation_requested=lambda: is_cancellation_requested(job_id),
    )


def count_thin_suggested_authors(conn: sqlite3.Connection) -> tuple[int, int]:
    """Return seedable and exhausted suggestions from source-paper coverage.

    Vector and semantic-group readiness cannot block fetching missing papers.
    Errors propagate to Health's unknown-state owner.
    """
    from alma.application.author_backfill import (
        SEED_STATUS_EXHAUSTED,
        SEED_TARGET_PAPERS,
        count_local_papers_for_author,
    )
    from alma.application.authors import (
        SUGGESTION_REVIEW_WINDOW,
        list_author_suggestions,
    )

    suggestions = list_author_suggestions(conn, limit=SUGGESTION_REVIEW_WINDOW)
    exhausted_ids = {
        str(r[0]).lower()
        for r in conn.execute(
            "SELECT author_openalex_id FROM author_seed_status WHERE status = ?",
            (SEED_STATUS_EXHAUSTED,),
        )
    }

    fixable = exhausted = 0
    for suggestion in suggestions:
        openalex_id = str(suggestion.get("openalex_id") or "").strip()
        if not openalex_id:
            continue
        if count_local_papers_for_author(conn, openalex_id) >= SEED_TARGET_PAPERS:
            continue
        if openalex_id.lower() in exhausted_ids:
            exhausted += 1
        else:
            fixable += 1
    return fixable, exhausted


def _count_thin_suggested_authors(conn: sqlite3.Connection, params=None) -> int:
    """The task's candidate pool — FIXABLE only, so a run never claims work it
    structurally cannot do."""
    return count_thin_suggested_authors(conn)[0]


def _run_corpus_backfill_stale(job_id: str, cap: int, target_paper_ids=None, params=None):
    """Bulk historical-corpus backfill for followed authors and kept-current
    Library authors whose corpus needs maintenance (stale-first, then failed /
    unverified / thin) — the canonical ``author_attention`` pool, capped at
    ``cap`` authors per run.

    A kept-current Library author is named on at least
    ``LIBRARY_UPKEEP_MIN_SAVED_PAPERS`` saved papers and not followed. The run
    first gives each such author with no ``authors`` row a background row
    (gathered with a read, then written in one write section), and logs how
    many Library authors the upkeep leaves out.

    The two kinds share the one cap: followed authors are taken first, and
    Library authors fill what the cap leaves. Activity reports each kind's
    candidates and outcomes apart.

    Each author's deep refresh runs INLINE and sequentially, stamped as a
    child operation row under the canonical ``authors.deep_refresh:{id}`` key —
    the SAME key the per-author action path uses — so
    ``get_followed_author_backfill_status_map`` recognizes the success and the
    author actually leaves the stale pool. One opaque parent-only job would
    leave every author permanently stale.
    """
    from alma.api.deps import open_db_connection
    from alma.api.scheduler import (
        add_job_log,
        is_cancellation_requested,
        set_job_status,
    )
    from alma.application import followed_authors
    from alma.application.followed_authors import UPKEEP_FOLLOWED, UPKEEP_LIBRARY
    from alma.core.db_write import write_section
    from alma.core.job_envelope import claim_inline
    from alma.services import author_attention

    state_priority = {"stale": 0, "failed": 1, "unverified": 2, "thin": 3}
    scope_priority = {UPKEEP_FOLLOWED: 0, UPKEEP_LIBRARY: 1}
    with _maintenance_conn() as conn:
        # Kept-current Library authors need an authors row before the pool can
        # hold them: read which ones lack it, then write those rows.
        missing = followed_authors.library_authors_missing_rows(conn)
        rows_created = 0
        if missing:
            with write_section(conn, label="corpus_backfill_stale: Library author rows"):
                rows_created = followed_authors.create_library_author_rows(conn, missing)
        not_kept_current = followed_authors.count_library_authors_not_kept_current(conn)
        _counts, rows = author_attention.corpus_backfill_rows(conn, include_library=True)
    add_job_log(
        job_id,
        f"Created {rows_created} background author rows for Library authors with "
        f"{followed_authors.LIBRARY_UPKEEP_MIN_SAVED_PAPERS}+ saved papers",
        step="library_author_rows",
        data={"created": rows_created},
    )
    add_job_log(
        job_id,
        followed_authors.library_not_kept_current_text(not_kept_current),
        step="library_not_kept_current",
        data={"count": not_kept_current},
    )
    # Followed authors first, then Library authors; within each, the state order.
    candidates = sorted(
        (r for r in rows if str(r.get("state") or "") in author_attention.CORPUS_ACTIONABLE_STATES),
        key=lambda r: (scope_priority[str(r["scope"])], state_priority.get(str(r.get("state") or ""), 9)),
    )[: max(0, int(cap or 0))]

    # One tally per scope, so Activity shows Library authors apart from followed ones.
    tally = {
        scope: {"total": sum(1 for c in candidates if c["scope"] == scope), "processed": 0, "failed": 0, "skipped": 0}
        for scope in (UPKEEP_FOLLOWED, UPKEEP_LIBRARY)
    }
    total = len(candidates)
    set_job_status(
        job_id,
        total=total,
        processed=0,
        message=(
            f"Backfilling {total} author corpora ({tally[UPKEEP_FOLLOWED]['total']} followed, "
            f"{tally[UPKEEP_LIBRARY]['total']} Library)"
        ),
    )
    add_job_log(
        job_id,
        f"Candidates: {tally[UPKEEP_FOLLOWED]['total']} followed, {tally[UPKEEP_LIBRARY]['total']} Library authors",
        step="candidates",
        data={scope: counts["total"] for scope, counts in tally.items()},
    )
    done = failed = skipped = 0
    for idx, cand in enumerate(candidates):
        scope_tally = tally[cand["scope"]]
        if is_cancellation_requested(job_id):
            add_job_log(job_id, "Cancellation requested — stopping between authors", step="cancelled")
            break
        author_id = str(cand.get("author_id") or "")
        name = str(cand.get("author_name") or author_id)
        started = utcnow().isoformat()
        # The lookup and the child row are one step under the envelope's lock,
        # so a deep refresh started from Authors at the same moment cannot
        # run beside this one.
        child_id, joined = claim_inline(
            operation_key=author_operation_key("deep_refresh", author_id),
            job_id_prefix="author_deep_refresh",
            status_fields={
                "started_at": started,
                "updated_at": started,
                "trigger_source": "auto:maintenance",
                # Golden rule 3: Activity nests this author's refresh under the run.
                "parent_job_id": job_id,
                "current_author": author_id,
                "message": f"Historical backfill for {name} ({cand['scope']} author, {cand.get('state')})",
            },
        )
        if joined:
            skipped += 1
            scope_tally["skipped"] += 1
            add_job_log(job_id, f"{name}: refresh already in flight — skipped", step="author_skipped")
            set_job_status(job_id, processed=idx + 1)
            continue
        conn2 = open_db_connection()
        try:
            from alma.api.routes.authors import _refresh_author_cache_impl
            from alma.api.scheduler import settle_stray_write

            # The refresh commits its own write sections; nothing is pending
            # when it returns (traced, ledger 122 step 2). If that ever stops
            # holding, the write is saved and reported.
            _refresh_author_cache_impl(conn2, author_id, mode="deep", job_id=child_id)
            settle_stray_write(conn2, child_id, after="the author refresh")
            set_job_status(child_id, status="completed", finished_at=utcnow().isoformat())
            done += 1
            scope_tally["processed"] += 1
            add_job_log(job_id, f"{name}: backfill completed", step="author_done")
        except Exception as exc:  # keep going — one flaky author must not sink the batch
            set_job_status(child_id, status="failed", error=str(exc), finished_at=utcnow().isoformat())
            failed += 1
            scope_tally["failed"] += 1
            add_job_log(job_id, f"{name}: backfill failed — {exc}", step="author_failed")
        finally:
            conn2.close()
        set_job_status(job_id, processed=idx + 1)

    summary = (
        f"Backfilled {done}/{total} corpora "
        f"({tally[UPKEEP_FOLLOWED]['processed']}/{tally[UPKEEP_FOLLOWED]['total']} followed, "
        f"{tally[UPKEEP_LIBRARY]['processed']}/{tally[UPKEEP_LIBRARY]['total']} Library)"
        + (f", {failed} failed" if failed else "")
        + (f", {skipped} skipped (already running)" if skipped else "")
    )
    set_job_status(job_id, message=summary)
    return {
        "processed": done,
        "failed": failed,
        "skipped": skipped,
        "total": total,
        UPKEEP_FOLLOWED: tally[UPKEEP_FOLLOWED],
        UPKEEP_LIBRARY: tally[UPKEEP_LIBRARY],
        "library_rows_created": rows_created,
        "library_not_kept_current": not_kept_current,
        "message": summary,
        # Skipped authors were never tried: another job holds them.
        "batch": batch_outcome(attempted=done + failed, failed=failed, noun="corpora"),
    }


def _run_author_centroids(job_id: str, cap: int, target_paper_ids=None, params=None):
    """Centroid recompute (step 9): refresh stale/missing author centroids from
    EXISTING local embeddings only — no network, no works re-pagination."""
    from alma.api.scheduler import add_job_log, is_cancellation_requested, set_job_status
    from alma.application.author_backfill import recompute_author_centroids

    with _maintenance_conn() as conn:
        return recompute_author_centroids(
            conn,
            limit=cap,
            job_id=job_id,
            set_job_status=set_job_status,
            add_job_log=add_job_log,
            is_cancellation_requested=is_cancellation_requested,
        )


def _run_reference_graph(job_id: str, cap: int, target_paper_ids=None, params=None):
    """Reference backfill (step 10, derived): fetch missing OpenAlex reference
    edges for up to `cap` papers. Graph/projection caches rebuild themselves
    (fingerprint-driven MV layer) once references land."""
    from alma.api.scheduler import set_job_status
    from alma.openalex.client import backfill_missing_publication_references

    with _maintenance_conn() as conn:
        result = backfill_missing_publication_references(conn, limit=cap)
    set_job_status(job_id, processed=int(result.get("papers_updated") or 0), total=int(result.get("candidates") or 0))
    return result


def _run_discovery_frontier(job_id: str, cap: int, target_paper_ids=None, params=None):
    """Discovery frontier rebuild (derived): the three-phase build
    (bibliographic coupling → query/taste leads → S2 vectors) on demand, so a
    fresh install does not wait for the periodic citation-graph job before the
    dense lane can reach papers the corpus has never held. One pass; the phases
    own their bounds, so ``cap`` is the operation unit's single run."""
    from alma.application.discovery.frontier import run_frontier_maintenance

    with _maintenance_conn() as conn:
        return run_frontier_maintenance(conn, job_id=job_id)








def _run_topic_normalize(job_id: str, cap: int, target_paper_ids=None, params=None):
    """Topic normalization (step 10, derived): the deterministic canonical-topic
    pass (NFKD + acronym folding → canonical term + aliases). Safe + idempotent;
    fuzzy/AI merges stay manual."""
    from alma.library.topic_deduplication import apply_canonical_topics, plan_canonical_topics

    with _maintenance_conn() as conn:
        # Gather first, outside the writer; then write only the rows the plan
        # names, in short timed sections (none on a run with nothing to do).
        plan = plan_canonical_topics(conn)
        return apply_canonical_topics(conn, plan)


def _run_library_dedup(job_id: str, cap: int, target_paper_ids=None, params=None):
    """Generic library dedup + stable-ID pass (paper canonicalization).
    Merges duplicate author rows and soft-merges paper rows — manual gate only,
    never auto."""
    from alma.library.deduplication import run_deduplication

    with _maintenance_conn() as conn:
        return run_deduplication(conn, job_id=job_id)


def _run_housekeeping(job_id: str, cap: int, target_paper_ids=None, params=None):
    """DB housekeeping (independent): prune stale Activity logs + incremental
    vacuum. Shares one implementation with the daily scheduler job."""
    from alma.api.scheduler import run_db_housekeeping

    with _maintenance_conn() as conn:
        return run_db_housekeeping(conn, job_id=job_id)


# --- count_fn wrappers (cheap reads; signature (conn, params=None) -> int) ----


def _count_corpus_backfill_stale(conn: sqlite3.Connection, params=None) -> int:
    """Followed authors and kept-current Library authors whose historical
    corpus needs maintenance (stale / thin / failed / unverified) — the
    canonical ``author_attention`` pool the runner walks, so the card's count
    is the set a run works through. A kept-current Library author with no
    ``authors`` row yet counts too: the run creates the row, and the author's
    history has never been pulled. Walks each member's operation history."""
    from alma.application.followed_authors import library_authors_missing_rows
    from alma.services import author_attention

    _counts, rows = author_attention.corpus_backfill_rows(conn, include_library=True)
    return len(library_authors_missing_rows(conn)) + sum(
        1
        for r in rows
        if str(r.get("state") or "") in author_attention.CORPUS_ACTIONABLE_STATES
    )


def _count_author_works(conn: sqlite3.Connection, params=None) -> int:
    """Resolved authors with no settled OpenAlex works-fetch outcome — the exact
    pool `backfill_all_resolved_authors` would walk (ONE shared selector).

    This used to key on `author_centroids.updated_at`, which made a *derived*
    artifact the freshness clock for a *network* fetch. Because
    `refresh_author_centroid` deletes the centroid of an author with no usable
    vectors, such authors never left the pool and were re-fetched from OpenAlex
    on every run. The op now reads its own fetch ledger."""
    from alma.services.author_hydrate import count_authors_needing_works

    return count_authors_needing_works(conn)


def _count_author_centroids(conn: sqlite3.Connection, params=None) -> int:
    from alma.application.author_backfill import count_authors_needing_centroid

    return count_authors_needing_centroid(conn)


def _count_corpus_metadata(conn: sqlite3.Connection, params=None) -> int:
    """Pending for "Rehydrate corpus metadata" = DISTINCT papers eligible in ANY
    of its four phases (42.3): OpenAlex, S2-metadata, Crossref, abstract-recovery.

    The old ``candidate_path="totals.eligible_now"`` counted the OpenAlex phase
    ONLY, so the op noop-gated (eligible_now=0) while S2/Crossref/recovery had
    thousands of candidates. Routing pending through the runner's own union count
    keeps the op's noop gate honest and its plan complete.
    """
    from alma.services.corpus_rehydrate import count_corpus_metadata_candidates

    return int(count_corpus_metadata_candidates(conn) or 0)


def _count_reference_graph(conn: sqlite3.Connection, params=None) -> int:
    """Identified papers with no local reference edges yet (the backfill pool).

    Shares the backfill op's exact selector so this "pending" count == the op's
    target (42.1): the standalone universe (matching the health/enrichment
    counts) and excluding papers OpenAlex reports zero references for (terminal
    references-ledger stamp), so the count converges to the no-fix floor instead
    of freezing above it forever.
    """
    from alma.core.paper_tiers import maintained_paper_sql

    row = conn.execute(
        f"""
        SELECT COUNT(*) AS n
        FROM papers p
        WHERE COALESCE(TRIM(p.openalex_id), '') <> ''
          AND {maintained_paper_sql("p")}
          AND NOT EXISTS (SELECT 1 FROM publication_references r WHERE r.paper_id = p.id)
          AND NOT EXISTS (
              SELECT 1 FROM paper_enrichment_status es
              WHERE es.paper_id = p.id
                AND es.source = 'references' AND es.purpose = 'metadata'
                AND es.status IN ('enriched', 'terminal_no_match')
          )
        """
    ).fetchone()
    return int((row["n"] if row else 0) or 0)


def _count_discovery_frontier(conn: sqlite3.Connection, params=None) -> int:
    """Works the Library cites that are neither in the corpus nor live frontier
    leads: the whole backlog not yet cached. One run looks up one rotating
    window of ``FRONTIER_WINDOW`` of them, so this count can need several runs;
    the task's description says so on the Health card."""
    from alma.application.discovery.frontier import coupling_candidates

    return len(coupling_candidates(conn))


def _count_topic_normalize(conn: sqlite3.Connection, params=None) -> int:
    """Topic terms not yet linked to a canonical `topics` row."""
    row = conn.execute(
        "SELECT COUNT(*) AS n FROM publication_topics WHERE topic_id IS NULL"
    ).fetchone()
    return int((row["n"] if row else 0) or 0)


def _count_library_dedup(conn: sqlite3.Connection, params=None) -> int:
    """Cheap duplicate proxy: papers sharing a normalized DOI beyond the first.
    A non-zero value means the destructive full dedup pass has real work.

    Scope (ingest row 6): a DOI group counts when it holds a maintained paper
    (``maintained_paper_sql``, Health's universe). A FULL row with a LIGHT twin
    is still a defect of the maintained paper; a group of LIGHT rows only is
    outside every Health number, like the rest of the LIGHT tier."""
    from alma.core.paper_tiers import maintained_paper_sql
    from alma.core.sql_helpers import standalone_paper_sql

    row = conn.execute(
        f"""
        SELECT COALESCE(SUM(c - 1), 0) AS n FROM (
            SELECT COUNT(*) AS c FROM papers p
            WHERE COALESCE(TRIM(doi), '') <> ''
              AND {standalone_paper_sql("p")}
            GROUP BY lower(trim(doi))
            HAVING COUNT(*) > 1
               AND SUM(CASE WHEN {maintained_paper_sql("p")} THEN 1 ELSE 0 END) > 0
        )
        """
    ).fetchone()
    return int((row["n"] if row else 0) or 0)


def _count_housekeeping(conn: sqlite3.Connection, params=None) -> int:
    """Prunable Activity-log rows past the 30-day retention window — the actionable
    'items to clean up' count.

    Free DB pages (``PRAGMA freelist_count``) are deliberately NOT added: they are
    reclaimable empty SPACE, compacted by a single VACUUM, not discrete items to
    fix. Summing them in inflated the card's pending wildly (e.g. 3.3k prunable
    rows + 53k free pages = "56,906 pending"), which read as 56k defects rather
    than the handful of rows actually queued for pruning. The VACUUM still runs as
    part of the housekeeping job; it just doesn't masquerade as 53k pending items.
    """
    from datetime import timedelta

    cutoff = (utcnow() - timedelta(days=30)).isoformat()
    return int(
        (conn.execute(
            "SELECT COUNT(*) AS n FROM operation_logs WHERE timestamp < ?", (cutoff,)
        ).fetchone() or {"n": 0})["n"] or 0
    )


def _count_author_metadata(conn: sqlite3.Connection, params=None) -> int:
    from alma.services.author_hydrate import count_metadata_candidates

    return count_metadata_candidates(conn)


def _count_gc_orphans(conn: sqlite3.Connection, params=None) -> int:
    from alma.application.author_lifecycle import count_orphan_authors

    return count_orphan_authors(conn)


def _count_dedup_orcid(conn: sqlite3.Connection, params=None) -> int:
    """Scan coverage: followed authors not yet checked for ORCID duplicates."""
    from alma.application.author_merge import count_dedup_orcid_candidates

    return count_dedup_orcid_candidates(conn)


def _count_merge_candidates(conn: sqlite3.Connection, params=None) -> int:
    """The truthful "N duplicate profiles to merge" — pending recorded pairs."""
    from alma.application.author_merge import count_merge_candidates

    return count_merge_candidates(conn)


def _count_s2_vector_due(conn: sqlite3.Connection, params=None) -> int:
    """Papers Semantic Scholar is asked for a vector now: the dispatcher's due set.

    Not the Health dimension: its count leaves out final answers and lists them
    separately as ``exhausted``, so the dimension route subtracted them twice
    and showed no pending work while papers were due (task 117 item 4, bug 2).
    """
    from alma.services.embedding_chain import count_s2_fetch_candidates

    return count_s2_fetch_candidates(conn, due_only=True)


def _count_preprint_twins(conn: sqlite3.Connection, params=None) -> int:
    from alma.application.preprint_dedup import count_preprint_twins

    scope = str((params or {}).get("scope") or "library")
    return count_preprint_twins(conn, scope)


def _count_paper_relation_lookups(conn: sqlite3.Connection, params=None) -> int:
    from alma.services.paper_relations import count_pending_relation_lookups

    return count_pending_relation_lookups(conn)


def _count_authorship_check(conn: sqlite3.Connection, params=None) -> int:
    """Papers with stacked author rows and no verdict for their current rows."""
    from alma.services.health_authorship_check import count_unverified

    return count_unverified(conn)


def _count_duplicate_identity(conn: sqlite3.Connection, params=None) -> int:
    """Legacy duplicate-identity pairs awaiting collapse (local scan)."""
    from alma.application.preprint_dedup import count_duplicate_identity_pairs

    return int(count_duplicate_identity_pairs(conn) or 0)


def _count_title_resolution_eligible(conn: sqlite3.Connection, params=None) -> int:
    """Papers the title-resolution sweep would ACTUALLY process now — its shared
    eligibility predicate. The Health `identity.unresolved` dimension now counts
    this SAME population (via `count_remaining_eligible`), so the op's pending and
    its dimension agree by construction."""
    from alma.services.title_resolution import count_remaining_eligible

    return int(count_remaining_eligible(conn) or 0)


# --------------------------------------------------------------------------
# Task registry
# --------------------------------------------------------------------------


REGISTRY: dict[str, MaintenanceTask] = {
    task.key: task
    for task in (
        MaintenanceTask(
            key="corpus_metadata",
            label="Rehydrate corpus metadata",
            description=(
                "Fetch missing abstracts, references, topics, authors, DOIs, and "
                "dates from OpenAlex / Crossref for papers eligible for enrichment."
            ),
            # NOTE: `papers.missing_references` is deliberately NOT claimed here.
            # corpus_metadata's pending is `totals.eligible_now` (the OpenAlex
            # metadata backlog), which doesn't track references; the dedicated
            # reference_graph op's pending DOES (≈ the missing-references gap), so
            # that dimension belongs to it alone. Listing it here too made
            # missing_references render as a warning under this card while its
            # pending sat at 0 (nothing this op could run to clear it) — the same
            # pending-disagrees-with-gap confusion. corpus_metadata still fetches
            # referenced_works incidentally; it just doesn't OWN the gap.
            health_dimensions=(
                "papers.missing_abstract",
                "papers.missing_topics",
                "papers.missing_authorships",
                "papers.missing_doi",
                "papers.missing_publication_date",
                "papers.missing_url",
            ),
            candidate_path="totals.eligible_now",
            # 42.3: pending = distinct papers eligible in ANY of the four metadata
            # phases (not just OpenAlex `eligible_now`), so the op stops noop-ing
            # while S2/Crossref/recovery phases still have work.
            count_fn=_count_corpus_metadata,
            operation_key="papers.rehydrate_metadata:openalex:metadata",
            job_id_prefix="maint_corpus_metadata",
            cost=COST_NETWORK,
            runner=_run_corpus_metadata,
            stage=MaintenanceStage.PAPER_METADATA,
            order=50,
            unit=MaintenanceUnit.PAPER,
            target_kind=TargetKind.PAPER,
            supports_targets=True,
            prerequisites=("title_resolution",),
            unlocks=("dedup_preprint_twins", "s2_vector"),
            default_manual_limit=500,
            max_manual_limit=5_000,
            default_auto_daily_cap=500,
            auto_chunk_size=100,
            sources=(
                SOURCE_OPENALEX,
                SOURCE_SEMANTIC_SCHOLAR,
                SOURCE_CROSSREF,
                SOURCE_LANDING_PAGE,
            ),
        ),
        MaintenanceTask(
            key="s2_vector",
            label="Fetch missing S2 vectors",
            description=(
                "Fetch precomputed SPECTER2 vectors from Semantic Scholar for "
                "papers that have a DOI / S2 id but no embedding."
            ),
            health_dimensions=("embeddings.s2_vector_missing",),
            candidate_path="",
            count_fn=_count_s2_vector_due,
            operation_key="ai.backfill_s2_vectors",
            job_id_prefix="maint_s2_vector",
            cost=COST_NETWORK,
            runner=_run_s2_vector,
            stage=MaintenanceStage.REMOTE_VECTORS,
            order=70,
            unit=MaintenanceUnit.PAPER,
            target_kind=TargetKind.PAPER,
            supports_targets=True,
            prerequisites=("dedup_preprint_twins",),
            unlocks=("embedding",),
            default_manual_limit=500,
            max_manual_limit=5_000,
            default_auto_daily_cap=500,
            auto_chunk_size=200,
            sources=(SOURCE_SEMANTIC_SCHOLAR,),
        ),
        MaintenanceTask(
            key="embedding",
            label="Compute embeddings locally",
            description=(
                "Compute SPECTER2 embeddings on the local provider for papers that "
                "have a title + abstract but no vector (and refresh stale ones)."
            ),
            health_dimensions=("embeddings.local_computable", "embeddings.coverage"),
            candidate_path="dim:embeddings.local_computable",
            operation_key="ai.compute_embeddings",
            job_id_prefix="maint_embedding",
            cost=COST_COMPUTE,
            runner=_run_embedding,
            stage=MaintenanceStage.LOCAL_EMBEDDINGS,
            order=80,
            unit=MaintenanceUnit.PAPER,
            target_kind=TargetKind.PAPER,
            supports_targets=True,
            prerequisites=("s2_vector",),
            unlocks=("author_centroids",),
            default_manual_limit=500,
            max_manual_limit=5_000,
            default_auto_daily_cap=500,
            auto_chunk_size=100,
            local_compute=True,
            requirements=("embedding_provider",),
        ),
        MaintenanceTask(
            key="title_resolution",
            label="Resolve missing identity",
            description=(
                "Resolve paper identity via Semantic Scholar title search (free), "
                "with a budget-capped OpenAlex search fallback, for papers with no "
                "usable DOI / S2 id, so they can later be enriched + embedded."
            ),
            health_dimensions=("identity.unresolved",),
            candidate_path="dim:identity.unresolved",
            operation_key="ai.title_resolution_sweep",
            job_id_prefix="maint_title_resolution",
            cost=COST_NETWORK,
            runner=_run_title_resolution,
            stage=MaintenanceStage.PAPER_IDENTITY,
            order=40,
            unit=MaintenanceUnit.PAPER,
            target_kind=TargetKind.PAPER,
            supports_targets=False,
            unlocks=("corpus_metadata",),
            default_manual_limit=200,
            max_manual_limit=5_000,
            default_auto_daily_cap=200,
            auto_chunk_size=100,
            # OpenAlex listed because the PAID `?search` fallback stage spends
            # credits — the daily-cap gate must see this task (2026-07-04
            # S2-first inversion).
            sources=(SOURCE_SEMANTIC_SCHOLAR, SOURCE_OPENALEX),
            # Honest pending: the op's own eligibility (excludes terminal_no_match /
            # unmatched), not the raw identity.unresolved gap it would skip past.
            count_fn=_count_title_resolution_eligible,
        ),
        # --- Folded in from the old Settings "Corpus maintenance" card --------
        MaintenanceTask(
            key="author_metadata",
            label="Rehydrate author metadata",
            description=(
                "Fill author profile fields + affiliation evidence from OpenAlex, "
                "ORCID, Semantic Scholar, and Crossref for authors that need it."
            ),
            # No health dimension. Re-hydration is a PRODUCER of affiliation
            # evidence, not a RESOLVER of conflicts: an `affiliation_conflicts`
            # flag means current sources genuinely disagree, which a re-fetch only
            # re-confirms — it's cleared by a human PICK on the Authors page
            # (pick_affiliation), not by this op. Mapping the op to that dimension
            # made the card advertise a fix it can't perform AND mismatched its
            # pending count (0 to rehydrate) against the conflict count (≥1). The
            # conflict is surfaced instead as an Observed/needs-review dimension.
            health_dimensions=(),
            candidate_path="",
            operation_key="authors.rehydrate_metadata",
            job_id_prefix="maint_author_metadata",
            cost=COST_NETWORK,
            runner=_run_author_metadata,
            stage=MaintenanceStage.AUTHOR_IDENTITY,
            order=10,
            unit=MaintenanceUnit.AUTHOR_SOURCE_ATTEMPT,
            target_kind=TargetKind.AUTHOR,
            supports_targets=False,
            unlocks=("dedup_orcid",),
            routine=True,
            count_fn=_count_author_metadata,
            default_manual_limit=200,
            max_manual_limit=2_000,
            default_auto_daily_cap=200,
            auto_chunk_size=50,
            sources=(
                SOURCE_OPENALEX,
                SOURCE_ORCID,
                SOURCE_SEMANTIC_SCHOLAR,
                SOURCE_CROSSREF,
            ),
        ),
        MaintenanceTask(
            key="author_works",
            label="Expand author works",
            description=(
                "Producer: paginate each resolved author's OpenAlex works and "
                "upsert the papers (plus the S2 vectors + centroid they imply) for "
                "authors whose coverage is missing or >14 days stale. Heavy and "
                "optional — bulk expansion is opt-in; a single Follow expands that "
                "one author on the action path."
            ),
            # No health-dimension claim — on purpose. This op only acts on already
            # RESOLVED authors (non-empty openalex_id) whose centroid is missing or
            # >14 days stale (see _count_author_works). It structurally cannot touch
            # `followed_unresolved` (no openalex_id by definition), `no_match`, or
            # `resolution_error` (identity states healed per-author on the Authors
            # page). Claiming those three was the root of the reported "maintenance
            # due asks to backfill some authors but does not resolve" bug: the Health
            # repair count never dropped because the run worked a disjoint population.
            # It stays visible via its own count_fn as an honest freshness op that
            # repairs no health gap; the orphaned identity dims fall to Diagnostics.
            health_dimensions=(),
            candidate_path="",
            operation_key="authors.backfill_works",
            job_id_prefix="maint_author_works",
            cost=COST_NETWORK,
            runner=_run_author_works,
            stage=MaintenanceStage.AUTHOR_WORKS,
            order=30,
            unit=MaintenanceUnit.AUTHOR,
            target_kind=TargetKind.AUTHOR,
            supports_targets=False,
            prerequisites=("dedup_orcid",),
            unlocks=("title_resolution", "corpus_metadata"),
            optional=True,
            routine=True,
            count_fn=_count_author_works,
            default_manual_limit=25,
            max_manual_limit=500,
            default_auto_daily_cap=25,
            auto_chunk_size=10,
            sources=(SOURCE_OPENALEX, SOURCE_SEMANTIC_SCHOLAR),
            local_compute=True,
            # Reuse the per-author multi-source rate profile for a truthful ETA.
            eta_key="refresh_authors",
        ),
        MaintenanceTask(
            key="author_seed_thin",
            label="Seed under-covered suggested authors",
            description=(
                "Fetch up to two source papers for suggested authors with fewer than "
                "two papers in the corpus, preferring first-author works. Authors already "
                "holding enough papers need no seeding. Semantic placement also requires "
                "vectors; this step does not guarantee them."
            ),
            # Counter, dimension and runner all claim the seedable population.
            # Semantic-placement gaps have a separate observed dimension.
            # `auto_chunk_size` caps AUTHORS SEEDED per chunk, not the window
            # inspected, so chunks drain the window instead of re-reading its head.
            health_dimensions=("authors.needing_papers",),
            candidate_path="",
            operation_key="authors.seed_thin_suggestions",
            job_id_prefix="maint_author_seed",
            cost=COST_NETWORK,
            runner=_run_author_seed_thin,
            stage=MaintenanceStage.AUTHOR_WORKS,
            order=29,
            unit=MaintenanceUnit.AUTHOR,
            target_kind=TargetKind.AUTHOR,
            supports_targets=False,
            optional=True,
            count_fn=_count_thin_suggested_authors,
            default_manual_limit=30,
            max_manual_limit=30,
            default_auto_daily_cap=30,
            auto_chunk_size=10,
            sources=(SOURCE_OPENALEX, SOURCE_SEMANTIC_SCHOLAR),
            local_compute=True,
            eta_key="refresh_authors",
        ),
        MaintenanceTask(
            key="corpus_backfill_stale",
            label="Backfill stale author corpora",
            description=(
                "Re-pull the historical corpus of followed authors and of "
                f"Library authors with {LIBRARY_UPKEEP_MIN_SAVED_PAPERS}+ saved "
                "papers that nothing has pulled "
                "in over 4 months (no monitor refresh, no backfill) — plus "
                "corpora whose last backfill failed, was never verified, or "
                "looks thin. Followed authors first, then Library authors, "
                "under one cap; "
                "stale-first, one author at a time, via the same deep refresh "
                "the per-author Backfill button runs. Opt in to "
                "auto-repair to let the idle healer keep the library's corpora "
                "current in the background."
            ),
            health_dimensions=(),
            candidate_path="",
            operation_key="authors.corpus_backfill_stale",
            job_id_prefix="maint_corpus_backfill",
            cost=COST_NETWORK,
            runner=_run_corpus_backfill_stale,
            stage=MaintenanceStage.AUTHOR_WORKS,
            order=31,
            unit=MaintenanceUnit.AUTHOR,
            target_kind=TargetKind.AUTHOR,
            supports_targets=False,
            prerequisites=("dedup_orcid",),
            optional=True,
            routine=True,
            count_fn=_count_corpus_backfill_stale,
            # A deep refresh paginates an author's full works — heavy. Small
            # defaults; the daily cap bounds the unattended background spend.
            default_manual_limit=10,
            max_manual_limit=200,
            default_auto_daily_cap=5,
            auto_chunk_size=2,
            sources=(SOURCE_OPENALEX, SOURCE_SEMANTIC_SCHOLAR),
            # Same per-author multi-source rate profile as author_works.
            eta_key="refresh_authors",
        ),
        MaintenanceTask(
            key="gc_orphan_authors",
            label="Garbage-collect orphan authors",
            description=(
                "Soft-remove authors who aren't followed and have no live paper "
                "attachment. Preview first, then sweep."
            ),
            health_dimensions=(),
            candidate_path="",
            operation_key="authors.garbage_collect_orphans",
            job_id_prefix="maint_gc_orphans",
            cost=COST_CHEAP,
            runner=_run_gc_orphan_authors,
            stage=MaintenanceStage.CLEANUP,
            order=100,
            unit=MaintenanceUnit.AUTHOR,
            target_kind=TargetKind.AUTHOR,
            supports_targets=False,
            prerequisites=("embedding",),
            manual_gate=True,
            routine=True,
            count_fn=_count_gc_orphans,
            default_manual_limit=500,
            max_manual_limit=5_000,
            default_auto_daily_cap=500,
            auto_chunk_size=100,
            destructive=True,
            supports_dry_run=True,
        ),
        MaintenanceTask(
            key="dedup_orcid",
            label="Scan authors for duplicates",
            description=(
                "Find duplicate author profiles two ways: by shared ORCID "
                "(authoritative, via OpenAlex) and by a name/initials match "
                "(“J. Doe” ≈ “Jane Doe”). High-confidence pairs "
                "(ORCID, or same full name + shared affiliation) are AUTO-MERGED; "
                "less certain pairs are recorded for review on the Merge card. The "
                "count is ORCID-scan coverage (authors not yet checked)."
            ),
            # Non-destructive DISCOVERY half. Its count is scan coverage (followed
            # authors not yet checked); the merges it finds are counted + applied
            # by the separate `dedup_orcid_merge` op below. No health dimension.
            health_dimensions=(),
            candidate_path="",
            operation_key="authors.dedup_by_orcid",
            job_id_prefix="maint_dedup_orcid",
            cost=COST_NETWORK,
            runner=_run_dedup_orcid,
            stage=MaintenanceStage.AUTHOR_CANONICALIZATION,
            order=20,
            unit=MaintenanceUnit.AUTHOR,
            target_kind=TargetKind.AUTHOR,
            supports_targets=False,
            prerequisites=("author_metadata",),
            unlocks=("author_works",),
            routine=True,
            count_fn=_count_dedup_orcid,
            default_manual_limit=100,
            max_manual_limit=500,
            default_auto_daily_cap=100,
            auto_chunk_size=25,
            sources=(SOURCE_OPENALEX,),
        ),
        MaintenanceTask(
            key="dedup_orcid_merge",
            label="Merge duplicate authors",
            description=(
                "Merge the duplicate author profiles the scan found — by ORCID or by "
                "name (richer/followed profile wins, the other's papers are reassigned). "
                "Review the exact list (each tagged ORCID or name·confidence) and reject "
                "any wrong ones before confirming — this is destructive and is never "
                "reversed automatically."
            ),
            health_dimensions=(),
            candidate_path="",
            operation_key="authors.merge_orcid_duplicates",
            job_id_prefix="maint_merge_orcid",
            cost=COST_CHEAP,
            runner=_run_apply_orcid_merges,
            stage=MaintenanceStage.AUTHOR_CANONICALIZATION,
            order=21,
            unit=MaintenanceUnit.AUTHOR,
            target_kind=TargetKind.AUTHOR,
            supports_targets=False,
            # No prerequisite on the scan: this op's count IS the recorded
            # candidates, so it must stay runnable whenever any exist — even if
            # other authors are still unscanned (which would otherwise block it).
            manual_gate=True,
            count_fn=_count_merge_candidates,
            default_manual_limit=100,
            max_manual_limit=500,
            default_auto_daily_cap=100,
            auto_chunk_size=25,
            destructive=True,
        ),
        MaintenanceTask(
            key="paper_group_reconcile",
            label="Reconcile paper groups",
            description=(
                "Run the corpus-wide paper group pass: published journal rows win over "
                "preprints, components/datasets attach to their parent paper, existing "
                "chains are flattened, and child rows lose vectors, graph state, health "
                "state, and preference sidecars so only the parent paper remains active."
            ),
            # This op IS the repair for the group-integrity gap. Claiming it moves the
            # dimension out of Health's "Observed — no automatic repair" section (where
            # it read as unfixable) onto this card, next to the button that fixes it.
            health_dimensions=("identity.paper_group_integrity",),
            # The dimension's fixable part is the repair preview's count.
            candidate_path="dim:identity.paper_group_integrity",
            operation_key="papers.reconcile_groups",
            job_id_prefix="maint_paper_groups",
            cost=COST_CHEAP,
            runner=_run_paper_group_reconcile,
            # Preview before you commit to a pass (task 45.8): the run stays
            # non-destructive and auto-repair keeps working, but a person
            # pressing the button first sees what it would change.
            supports_dry_run=True,
            stage=MaintenanceStage.PAPER_CANONICALIZATION,
            order=56,
            unit=MaintenanceUnit.PAPER,
            target_kind=TargetKind.NONE,
            supports_targets=False,
            default_manual_limit=1_000,
            max_manual_limit=20_000,
            default_auto_daily_cap=1_000,
            auto_chunk_size=500,
            destructive=False,
            # Merges paper rows: unattended only with its own override.
            follows_auto_repair=False,
        ),
        MaintenanceTask(
            key="authorship_check",
            label="Verify stacked author rows",
            description=(
                "Papers with more than one first or last author row are checked against "
                "OpenAlex's own author list for the work, by author id and by name. Each "
                "gets a verdict: polluted (people OpenAlex does not list), id drift (same "
                "people, other profile ids), preprint merge (authors of a merged version), "
                "no OpenAlex authors, or clean. Records verdicts only; it never removes rows."
            ),
            # The verdicts decide what the dimension counts: verified false
            # positives drop out of it, polluted papers stay until a repair.
            health_dimensions=("papers.stacked_authorships",),
            candidate_path="",
            operation_key="papers.authorship_check",
            job_id_prefix="maint_authorship_check",
            cost=COST_NETWORK,
            runner=_run_authorship_check,
            stage=MaintenanceStage.PAPER_METADATA,
            order=52,
            unit=MaintenanceUnit.PAPER,
            target_kind=TargetKind.NONE,
            supports_targets=False,
            count_fn=_count_authorship_check,
            sources=(SOURCE_OPENALEX,),
            default_manual_limit=100,
            max_manual_limit=2_000,
            default_auto_daily_cap=100,
            auto_chunk_size=25,
            destructive=False,
        ),
        MaintenanceTask(
            key="paper_relation_sweep",
            label="Look up published versions",
            description=(
                "Ask bioRxiv and Crossref which published paper each preprint became, "
                "so a title changed in review still merges. Each preprint is asked once "
                "a quarter."
            ),
            health_dimensions=(),
            candidate_path="",
            operation_key="papers.relation_sweep",
            job_id_prefix="maint_paper_relations",
            cost=COST_NETWORK,
            runner=_run_paper_relation_sweep,
            stage=MaintenanceStage.PAPER_CANONICALIZATION,
            order=57,
            unit=MaintenanceUnit.PAPER,
            target_kind=TargetKind.NONE,
            supports_targets=False,
            count_fn=_count_paper_relation_lookups,
            sources=("crossref", "biorxiv"),
            default_manual_limit=100,
            max_manual_limit=2_000,
            default_auto_daily_cap=100,
            auto_chunk_size=25,
            destructive=False,
            # An enrichment lookup, not a defect: its backlog is pipeline work.
            # Without this it read "2,550 structural issue(s)" (prod, 2026-11-01).
            routine=True,
            # Its answers merge paper rows: unattended only with its own override.
            follows_auto_repair=False,
        ),
        MaintenanceTask(
            key="collapse_duplicate_identity",
            label="Collapse duplicate-identity papers",
            description=(
                "Fold same-openalex_id duplicate paper rows (stamped "
                "duplicate_identity by title resolution before the at-source "
                "merge landed) into their keeper so Feed / Discovery show ONE "
                "card. Non-destructive: the loser is stamped canonical_paper_id "
                "(hidden, provenance kept in the Corpus explorer), never deleted. "
                "The pool only shrinks — new duplicates now merge at the source."
            ),
            health_dimensions=(),
            candidate_path="",
            operation_key="papers.collapse_duplicate_identity",
            job_id_prefix="maint_collapse_dupe_identity",
            cost=COST_CHEAP,
            runner=_run_collapse_duplicate_identity,
            stage=MaintenanceStage.PAPER_CANONICALIZATION,
            order=58,
            unit=MaintenanceUnit.PAIR,
            target_kind=TargetKind.PAIR,
            supports_targets=False,
            prerequisites=("corpus_metadata",),
            count_fn=_count_duplicate_identity,
            default_manual_limit=500,
            max_manual_limit=5_000,
            default_auto_daily_cap=500,
            auto_chunk_size=100,
            destructive=False,
        ),
        MaintenanceTask(
            key="dedup_preprint_twins",
            label="Dedup preprint↔journal twins",
            description=(
                "Detect papers that exist as both a preprint (arXiv / bioRxiv / OSF…) "
                "and a published journal version and collapse each pair into the journal "
                "row; FK rows migrate to the canonical paper."
            ),
            health_dimensions=(),
            candidate_path="",
            operation_key="papers.dedup_preprints",
            job_id_prefix="maint_dedup_twins",
            cost=COST_CHEAP,
            runner=_run_dedup_preprint_twins,
            stage=MaintenanceStage.PAPER_CANONICALIZATION,
            order=60,
            unit=MaintenanceUnit.PAIR,
            target_kind=TargetKind.PAIR,
            supports_targets=False,
            prerequisites=("corpus_metadata",),
            unlocks=("s2_vector",),
            manual_gate=True,
            count_fn=_count_preprint_twins,
            default_manual_limit=500,
            max_manual_limit=5_000,
            default_auto_daily_cap=500,
            auto_chunk_size=100,
            destructive=True,
            scope=ScopeSpec(options=("library", "corpus"), default="library"),
        ),
        # --- Checkpoint C: generic library dedup (paper canonicalization) ------
        MaintenanceTask(
            key="library_dedup",
            label="Dedup library (papers + authors)",
            description=(
                "Generic stable-ID + duplicate collapse: papers sharing a DOI or (title, "
                "year) become one, keeping every rating, save and Feed state on the "
                "survivor; authors sharing an OpenAlex id or ORCID merge. Manual gate, "
                "never auto."
            ),
            health_dimensions=(),
            candidate_path="",
            operation_key="library.deduplicate",
            job_id_prefix="maint_library_dedup",
            cost=COST_CHEAP,
            runner=_run_library_dedup,
            stage=MaintenanceStage.PAPER_CANONICALIZATION,
            order=62,
            unit=MaintenanceUnit.OPERATION,
            target_kind=TargetKind.NONE,
            supports_targets=False,
            prerequisites=("corpus_metadata",),
            unlocks=("s2_vector",),
            manual_gate=True,
            count_fn=_count_library_dedup,
            default_manual_limit=1,
            max_manual_limit=1,
            default_auto_daily_cap=1,
            max_auto_daily_cap=1,
            destructive=True,
        ),
        # --- Checkpoint C: derived-data rebuilds (centroids → refs → clusters → topics)
        MaintenanceTask(
            key="author_centroids",
            label="Recompute author centroids",
            description=(
                "Refresh the mean-SPECTER2 centroid for authors whose vector set "
                "changed (added/removed embeddings). Local-only, no network — keeps "
                "Discovery author-alignment in sync after vectors land."
            ),
            health_dimensions=(),
            candidate_path="",
            operation_key="authors.recompute_centroids",
            job_id_prefix="maint_author_centroids",
            cost=COST_CHEAP,
            runner=_run_author_centroids,
            stage=MaintenanceStage.DERIVED,
            order=85,
            unit=MaintenanceUnit.AUTHOR,
            target_kind=TargetKind.NONE,
            supports_targets=False,
            prerequisites=("embedding",),
            routine=True,
            count_fn=_count_author_centroids,
            default_manual_limit=500,
            max_manual_limit=5_000,
            default_auto_daily_cap=1_000,
            auto_chunk_size=200,
            local_compute=True,
        ),
        MaintenanceTask(
            key="reference_graph",
            label="Backfill references & graph",
            description=(
                "Fetch missing OpenAlex citation/reference edges for identified "
                "papers so the citation graph, projections, and clusters render on "
                "real edges. Graph / MV caches rebuild themselves once edges land."
            ),
            health_dimensions=("papers.missing_references",),
            candidate_path="",
            operation_key="graphs.reference_backfill",
            job_id_prefix="maint_reference_graph",
            cost=COST_NETWORK,
            runner=_run_reference_graph,
            stage=MaintenanceStage.DERIVED,
            order=90,
            unit=MaintenanceUnit.PAPER,
            target_kind=TargetKind.NONE,
            supports_targets=False,
            prerequisites=("corpus_metadata",),
            count_fn=_count_reference_graph,
            default_manual_limit=250,
            max_manual_limit=5_000,
            default_auto_daily_cap=250,
            auto_chunk_size=100,
            sources=(SOURCE_OPENALEX,),
        ),
        MaintenanceTask(
            key="discovery_frontier",
            label="Rebuild the Discovery frontier",
            description=(
                "Build the leads Discovery can reach beyond the corpus: works your "
                "Library cites that ALMa holds no row for, query and taste leads, and "
                "their Semantic Scholar vectors. Pending counts the cited works not "
                f"yet cached; one run looks up one window of up to {FRONTIER_WINDOW:,} "
                "of them, so a large count takes several runs. The periodic "
                "citation-graph job runs the same build; run it here on a fresh "
                "install or after a large import instead of waiting for the schedule."
            ),
            health_dimensions=(),
            candidate_path="",
            # The maintenance lane (`graphs`, serialized, like the periodic
            # citation-graph job that runs the same build), never the
            # user-product `discovery` namespace the old route used.
            operation_key="graphs.frontier_rebuild",
            job_id_prefix="maint_discovery_frontier",
            cost=COST_NETWORK,
            runner=_run_discovery_frontier,
            stage=MaintenanceStage.DERIVED,
            order=92,
            unit=MaintenanceUnit.OPERATION,
            target_kind=TargetKind.NONE,
            supports_targets=False,
            optional=True,
            routine=True,
            count_fn=_count_discovery_frontier,
            default_manual_limit=1,
            max_manual_limit=1,
            default_auto_daily_cap=1,
            max_auto_daily_cap=1,
            sources=(SOURCE_OPENALEX, SOURCE_SEMANTIC_SCHOLAR),
        ),
        MaintenanceTask(
            key="topic_normalize",
            label="Normalize topics",
            description=(
                "Deterministic canonical-topic pass: fold NFKD / acronym variants of "
                "each topic term into one canonical `topics` row + aliases and link "
                "publications. Safe + idempotent; fuzzy/AI merges stay manual."
            ),
            health_dimensions=(),
            candidate_path="",
            operation_key="topics.normalize_canonical",
            job_id_prefix="maint_topic_normalize",
            cost=COST_CHEAP,
            runner=_run_topic_normalize,
            stage=MaintenanceStage.DERIVED,
            order=94,
            unit=MaintenanceUnit.OPERATION,
            target_kind=TargetKind.NONE,
            supports_targets=False,
            prerequisites=("corpus_metadata",),
            routine=True,
            count_fn=_count_topic_normalize,
            default_manual_limit=1,
            max_manual_limit=1,
            default_auto_daily_cap=1,
            max_auto_daily_cap=1,
        ),
        # --- Checkpoint C: independent DB housekeeping --------------------------
        MaintenanceTask(
            key="housekeeping",
            label="Database housekeeping",
            description=(
                "Prune stale Activity logs past the retention window and "
                "incremental-vacuum freed pages. Independent of the repair DAG; also "
                "runs nightly on a schedule."
            ),
            health_dimensions=(),
            candidate_path="",
            operation_key="db.maintenance",
            job_id_prefix="maint_housekeeping",
            cost=COST_CHEAP,
            runner=_run_housekeeping,
            stage=MaintenanceStage.HOUSEKEEPING,
            order=110,
            unit=MaintenanceUnit.OPERATION,
            target_kind=TargetKind.NONE,
            supports_targets=False,
            routine=True,
            count_fn=_count_housekeeping,
            default_manual_limit=1,
            max_manual_limit=1,
            default_auto_daily_cap=1,
            max_auto_daily_cap=1,
        ),
    )
}
REGISTRY = dict(sorted(REGISTRY.items(), key=lambda item: item[1].order))


def registry_contract_digest() -> str:
    """Digest of every task's declared contract: all fields except the callables.

    The stored Health operations plan includes this in its fingerprint, so a
    reclassified, relabelled or re-ordered task reaches the page on the next read.
    Before, the plan was keyed on a hand-bumped version literal: reclassifying
    the relation lookup as routine left "2,550 structural issue(s)" on screen
    until unrelated data moved (ledger 104, 2026-11-07).
    """
    contract = [
        tuple(
            (f.name, repr(getattr(task, f.name)))
            for f in fields(task)
            if not callable(getattr(task, f.name))
        )
        for task in REGISTRY.values()
    ]
    return hashlib.sha1(repr(contract).encode("utf-8")).hexdigest()[:16]


# --------------------------------------------------------------------------
# Config (discovery_settings) — four distinct, validated concepts per task.
# --------------------------------------------------------------------------


def _setting_key(task_key: str, suffix: str) -> str:
    return f"maintenance.{task_key}.{suffix}"


# How long a manual stop keeps the automation off that operation. A cooldown
# rather than a permanent opt-out: "stop" means "not now", and the app should
# never silently give up on a health task forever. Cleared early by a manual
# Run now or the explicit Resume control.
USER_PAUSE_HOURS = 24


def get_task_user_pause(conn: sqlite3.Connection, task: MaintenanceTask) -> datetime | None:
    """When this task's automation is paused until, or None if it may run.

    Set when the user manually stops a BACKGROUND run of the task (see
    `pause_task_by_operation_key`). An expired stamp reads as None — the
    cooldown lapses on its own, no sweeper needed.
    """
    raw = (read_discovery_setting(conn, _setting_key(task.key, "paused_by_user_until")) or "").strip()
    if not raw:
        return None
    try:
        until = datetime.fromisoformat(raw)
    except ValueError:
        logger.warning("maintenance: unparseable user pause for %s: %r", task.key, raw)
        return None
    return until if until > utcnow() else None


def set_task_user_pause(
    conn: sqlite3.Connection, task: MaintenanceTask, *, hours: int = USER_PAUSE_HOURS
) -> datetime:
    """Hold the automation off ``task`` for ``hours``; returns the expiry."""
    from alma.core.db_write import run_write_unit
    from alma.core.settings_helpers import upsert_discovery_setting

    until = utcnow() + timedelta(hours=max(1, int(hours)))
    run_write_unit(
        conn,
        lambda: upsert_discovery_setting(
            conn, _setting_key(task.key, "paused_by_user_until"), until.isoformat()
        ),
        label=f"maintenance user pause {task.key}",
    )
    return until


def clear_task_user_pause(conn: sqlite3.Connection, task: MaintenanceTask) -> None:
    """Re-arm the automation for ``task`` (explicit Resume, or a manual run)."""
    from alma.core.db_write import run_write_unit
    from alma.core.settings_helpers import upsert_discovery_setting

    if read_discovery_setting(conn, _setting_key(task.key, "paused_by_user_until")) is None:
        return  # never paused — don't write a row just to say "not paused"
    run_write_unit(
        conn,
        lambda: upsert_discovery_setting(conn, _setting_key(task.key, "paused_by_user_until"), ""),
        label=f"maintenance user resume {task.key}",
    )


def task_for_operation_key(operation_key: str) -> MaintenanceTask | None:
    """The registry task owning ``operation_key``, if any."""
    if not operation_key:
        return None
    return next((t for t in REGISTRY.values() if t.operation_key == operation_key), None)


def pause_task_by_operation_key(
    conn: sqlite3.Connection, operation_key: str, *, hours: int = USER_PAUSE_HOURS
) -> tuple[MaintenanceTask, datetime] | None:
    """Apply the manual-stop cooldown to whichever task owns ``operation_key``.

    Returns ``(task, until)``, or None when the key is not a maintenance task
    (nothing schedules those automatically, so there is nothing to suppress).
    """
    task = task_for_operation_key(operation_key)
    if task is None:
        return None
    return (task, set_task_user_pause(conn, task, hours=hours))


#: The "Keep my data repaired" switch: every safe repair may run while the app
#: is idle. Off until the user (or onboarding) turns it on.
AUTO_REPAIR_KEY = "maintenance.auto_repair_enabled"

_TRUTHY = {"1", "true", "yes", "on"}


def get_auto_repair_enabled(conn: sqlite3.Connection) -> bool:
    """The master switch, ``False`` while unset."""
    return str(read_discovery_setting(conn, AUTO_REPAIR_KEY) or "").strip().lower() in _TRUTHY


def set_auto_repair_enabled(conn: sqlite3.Connection, enabled: bool) -> None:
    """Turn "Keep my data repaired" on or off; per-task overrides stay."""
    from alma.core.db_write import run_write_unit
    from alma.core.settings_helpers import upsert_discovery_setting

    run_write_unit(
        conn,
        lambda: upsert_discovery_setting(conn, AUTO_REPAIR_KEY, "true" if enabled else "false"),
        label="maintenance auto-repair switch",
    )


def get_task_auto_override(conn: sqlite3.Connection, task: MaintenanceTask) -> bool | None:
    """The task's own on/off, or ``None`` when it follows the master switch."""
    raw = read_discovery_setting(conn, _setting_key(task.key, "auto_enabled"))
    if raw is None:
        return None
    return str(raw).strip().lower() in _TRUTHY


def get_task_auto_enabled(conn: sqlite3.Connection, task: MaintenanceTask) -> bool:
    """Whether the idle healer may run ``task`` on its own.

    Precedence: a destructive task never runs on its own; else the task's
    override decides when it has one; else a task that follows the master
    switch does what the master says; a task that merges papers stays off.
    """
    if task.destructive:
        return False
    override = get_task_auto_override(conn, task)
    if override is not None:
        return override
    return task.follows_auto_repair and get_auto_repair_enabled(conn)


def _read_validated_int(
    conn: sqlite3.Connection,
    key: str,
    *,
    default: int,
    minimum: int,
    maximum: int,
) -> int:
    raw = read_discovery_setting(conn, key)
    if raw is None:
        return default
    try:
        value = int(str(raw).strip())
    except (TypeError, ValueError):
        return default
    # Config migration guarantees current rows are valid. A corrupt/manual edit
    # falls back visibly to the declared default; it is never silently changed.
    return value if minimum <= value <= maximum else default


def get_task_auto_daily_cap(conn: sqlite3.Connection, task: MaintenanceTask) -> int:
    return _read_validated_int(
        conn,
        _setting_key(task.key, "auto_daily_cap"),
        default=task.default_auto_daily_cap,
        minimum=1,
        maximum=task.max_auto_daily_cap,
    )


def get_task_manual_limit(conn: sqlite3.Connection, task: MaintenanceTask) -> int:
    return _read_validated_int(
        conn,
        _setting_key(task.key, "remembered_manual_limit"),
        default=task.default_manual_limit,
        minimum=1,
        maximum=task.max_manual_limit,
    )


def set_task_config(
    conn: sqlite3.Connection,
    task: MaintenanceTask,
    *,
    auto_override: bool | None = None,
    clear_auto_override: bool = False,
    auto_daily_cap: int | None = None,
    remembered_manual_limit: int | None = None,
) -> None:
    """Persist only validated values; impossible intent is rejected, never clamped.

    ``auto_override`` sets the task's own on/off over the master switch;
    ``clear_auto_override`` removes it, so the task follows the master again.
    """
    from alma.core.db_write import run_write_unit
    from alma.core.settings_helpers import delete_discovery_settings, upsert_discovery_setting

    if clear_auto_override and auto_override is not None:
        raise MaintenanceValidationError("Set an override or clear it, not both")
    if auto_override and task.destructive:
        raise MaintenanceValidationError(f"{task.key} is destructive and cannot be auto-enabled")
    if auto_daily_cap is not None:
        task.validate_auto_daily_cap(auto_daily_cap)
    if remembered_manual_limit is not None:
        try:
            task.validate_max_items(remembered_manual_limit)
        except MaintenanceValidationError as exc:
            raise MaintenanceValidationError(str(exc).replace("max_items", "manual_limit")) from exc

    def _persist() -> None:
        if auto_override is not None:
            upsert_discovery_setting(
                conn,
                _setting_key(task.key, "auto_enabled"),
                "true" if auto_override else "false",
            )
        if clear_auto_override:
            delete_discovery_settings(conn, _setting_key(task.key, "auto_enabled"))
        if auto_daily_cap is not None:
            upsert_discovery_setting(conn, _setting_key(task.key, "auto_daily_cap"), str(auto_daily_cap))
        if remembered_manual_limit is not None:
            upsert_discovery_setting(
                conn,
                _setting_key(task.key, "remembered_manual_limit"),
                str(remembered_manual_limit),
            )

    run_write_unit(conn, _persist, label=f"maintenance config {task.key}")


def migrate_maintenance_config(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    """Forward-only migration from the ambiguous legacy maintenance keys.

    Called at startup, never from GET. Corrections are returned for startup logs
    and old keys are deleted so forward code has exactly one interpretation.

    It stays here rather than in ``core.migrations``: besides moving the legacy
    keys it seeds the current keys of every task in the live ``REGISTRY``, and
    a frozen, versioned migration would stop seeding a task added later. Its
    writes go through the one ``discovery_settings`` writer.
    """
    from alma.core.settings_helpers import delete_discovery_settings, upsert_discovery_setting

    corrections: list[dict[str, Any]] = []
    for task in REGISTRY.values():
        legacy = {
            "enabled": read_discovery_setting(conn, _setting_key(task.key, "enabled")),
            "daily_cap": read_discovery_setting(conn, _setting_key(task.key, "daily_cap")),
        }

        # A legacy opt-in becomes the task's override. Nothing is seeded
        # otherwise: a task without an override follows the master switch.
        if (
            legacy["enabled"] is not None
            and read_discovery_setting(conn, _setting_key(task.key, "auto_enabled")) is None
        ):
            requested = str(legacy["enabled"]).strip().lower() in _TRUTHY
            effective = requested and not task.destructive
            upsert_discovery_setting(conn, _setting_key(task.key, "auto_enabled"), "true" if effective else "false")
            if requested != effective:
                corrections.append({"task": task.key, "field": "auto_enabled", "from": requested, "to": effective})

        def _legacy_int(raw: Any, default: int, maximum: int) -> int:
            try:
                value = int(str(raw).strip())
            except (TypeError, ValueError):
                value = default
            return value if 1 <= value <= maximum else default

        if read_discovery_setting(conn, _setting_key(task.key, "auto_daily_cap")) is None:
            value = _legacy_int(legacy["daily_cap"], task.default_auto_daily_cap, task.max_auto_daily_cap)
            upsert_discovery_setting(conn, _setting_key(task.key, "auto_daily_cap"), str(value))
        if read_discovery_setting(conn, _setting_key(task.key, "remembered_manual_limit")) is None:
            value = _legacy_int(legacy["daily_cap"], task.default_manual_limit, task.max_manual_limit)
            upsert_discovery_setting(conn, _setting_key(task.key, "remembered_manual_limit"), str(value))

        delete_discovery_settings(
            conn,
            _setting_key(task.key, "enabled"),
            _setting_key(task.key, "daily_cap"),
            _setting_key(task.key, "batch_size"),
        )
    return corrections


# --------------------------------------------------------------------------
# Candidate counts + last-run status (reads only)
# --------------------------------------------------------------------------


def _candidate_count(health_payload: dict[str, Any], candidate_path: str) -> int:
    """Pending-work count for a task, read from the canonical health snapshot."""
    if not candidate_path:
        # Deliberate on-demand operation without a backlog counter.
        return 0
    if candidate_path.startswith("totals."):
        totals = health_payload.get("totals") or {}
        value = totals.get(candidate_path.split(".", 1)[1])
        if value is None:
            raise ValueError(f"Health snapshot has no measurement for {candidate_path}")
        return int(value)
    if candidate_path.startswith("dim:"):
        wanted = candidate_path.split(":", 1)[1]
        for dim in health_payload.get("dimensions") or []:
            if dim.get("key") == wanted:
                if dim.get("state") == "error" or dim.get("count") is None:
                    raise ValueError(
                        f"Health measurement {wanted} unavailable: "
                        f"{dim.get('reason') or 'count is unknown'}"
                    )
                count = int(dim["count"])
                # ACTIONABLE work only: the exhausted floor (every remaining
                # row already tried; upstream can't supply) is not pending
                # work. ``exhausted`` is a subset of ``count`` here (the
                # `_dimension` contract); a dimension that lists it apart from
                # its count gives its task a ``count_fn`` instead.
                exhausted = int(dim.get("exhausted") or 0)
                return max(0, count - exhausted)
    raise ValueError(f"Health snapshot has no measurement for {candidate_path}")


def default_params(task: MaintenanceTask) -> dict[str, Any]:
    """Compatibility projection for existing runners during typed migration."""
    out: dict[str, Any] = {}
    if task.scope is not None:
        out["scope"] = task.scope.default
    if task.supports_dry_run:
        out["dry_run"] = True
    return out


#: One plan build's measured counts: ``(task key, params) -> count`` or the
#: assessment failure, so each task is counted once however many cards read it.
PendingCounts = dict[tuple[str, str], int | MaintenanceAssessmentError]


def task_pending_count(
    conn: sqlite3.Connection,
    task: MaintenanceTask,
    health_payload: dict[str, Any],
    *,
    params: dict[str, Any] | None = None,
    counts: PendingCounts | None = None,
) -> int:
    """Return measured pending work, or raise a typed assessment failure.

    Execution callers require a known count. Presentation callers may catch the
    typed failure to display an unknown count without hiding healthy siblings.
    ``counts`` (one plan build's memo) returns a task already counted with the
    same params, or re-raises its failure, instead of counting it again: a
    task is read by its own card and by every card it is a prerequisite of.
    """
    effective = params if params is not None else default_params(task)
    if counts is None:
        return _measure_pending_count(conn, task, health_payload, effective)
    key = (task.key, repr(sorted(effective.items())))
    if key not in counts:
        try:
            counts[key] = _measure_pending_count(conn, task, health_payload, effective)
        except MaintenanceAssessmentError as exc:
            counts[key] = exc
    measured = counts[key]
    if isinstance(measured, MaintenanceAssessmentError):
        raise measured
    return measured


def _measure_pending_count(
    conn: sqlite3.Connection,
    task: MaintenanceTask,
    health_payload: dict[str, Any],
    params: dict[str, Any],
) -> int:
    """Count ``task``'s pending work once; a failure is a typed assessment error."""
    try:
        value = (
            task.count_fn(conn, params)
            if task.count_fn is not None
            else _candidate_count(health_payload, task.candidate_path)
        )
        if value is None or int(value) < 0:
            raise ValueError("Pending count must be a non-negative measured integer")
        return int(value)
    except MaintenanceAssessmentError:
        raise
    except Exception as exc:
        logger.exception("Pending assessment failed for maintenance task %s", task.key)
        raise MaintenanceAssessmentError(
            task.key, task.label, f"{type(exc).__name__}: {exc}"
        ) from exc


def merge_health_payloads(corpus: dict[str, Any], authors: dict[str, Any]) -> dict[str, Any]:
    """The corpus health payload with the author dimensions added."""

    dimensions: dict[str, dict[str, Any]] = {}
    for row in [*(corpus.get("dimensions") or []), *(authors.get("dimensions") or [])]:
        key = str(row.get("key") or "")
        if key:
            dimensions[key] = row
    return {**corpus, "dimensions": list(dimensions.values())}


def planning_health_payload(conn: sqlite3.Connection) -> dict[str, Any]:
    """One health input for planning, ordering, recommendation, and resume."""

    return merge_health_payloads(
        mv.get(conn, health_service.HEALTH_CORPUS_VIEW_KEY).get("payload") or {},
        mv.get(conn, health_service.HEALTH_AUTHORS_VIEW_KEY).get("payload") or {},
    )


def _validated_spec(task: MaintenanceTask, spec: MaintenanceRunSpec) -> MaintenanceRunSpec:
    if spec.trigger == MaintenanceTrigger.USER:
        task.validate_max_items(spec.max_items)
    else:
        task.validate_auto_daily_cap(spec.max_items)
    if spec.target_ids and not task.supports_targets:
        raise MaintenanceValidationError(f"{task.key} does not support targets")
    if task.target_kind == TargetKind.NONE and spec.target_ids:
        raise MaintenanceValidationError(f"{task.key} does not accept target ids")
    scope = task.scope.validate(spec.scope) if task.scope is not None else None
    if task.scope is None and spec.scope is not None:
        raise MaintenanceValidationError(f"{task.key} has no scope control")
    if spec.dry_run and not task.supports_dry_run:
        raise MaintenanceValidationError(f"{task.key} does not support dry-run")
    if spec.force and not task.supports_force:
        raise MaintenanceValidationError(f"{task.key} does not support force")
    return spec.model_copy(update={"scope": scope})


def plan_task(
    conn: sqlite3.Connection,
    task: MaintenanceTask,
    spec: MaintenanceRunSpec,
    *,
    health_payload: dict[str, Any] | None = None,
) -> MaintenanceRunPlan:
    """Build the one plan consumed by estimate, launch, Activity, and UI."""
    validated = _validated_spec(task, spec)
    payload = health_payload
    if payload is None:
        payload = planning_health_payload(conn)
    params = {
        key: value
        for key, value in {
            "scope": validated.scope,
            "dry_run": validated.dry_run if task.supports_dry_run else None,
            "force": validated.force if task.supports_force else None,
        }.items()
        if value is not None
    }
    pending = (
        len(validated.target_ids)
        if validated.target_ids
        else task_pending_count(conn, task, payload, params=params)
    )
    selected = min(max(0, int(pending)), validated.max_items)
    if task.unit == MaintenanceUnit.OPERATION:
        # An operation-unit task (rebuild / housekeeping / dedup pass) is ONE
        # pass, runnable whenever invoked regardless of the informational pending
        # count — so it never falls through to the selected==0 noop gate. The
        # pending count stays as the "is there dirty work" signal on the card.
        selected = 1
    dependencies: list[PlanDependency] = []
    for dependency in prerequisite_tasks(task):
        required = not (dependency.optional or dependency.manual_gate)
        dep_error = None
        try:
            dep_pending = task_pending_count(conn, dependency, payload)
        except MaintenanceAssessmentError as exc:
            if required:
                raise
            dep_pending = None
            dep_error = exc.to_wire()
        dependencies.append(
            PlanDependency(
                key=dependency.key,
                label=dependency.label,
                pending=dep_pending,
                # Manual-gate deps are ADVISORY: they can only be resolved by a
                # human, so treating them as hard blockers deadlocks the auto
                # chain (2 preprint-twin candidates froze the whole vector lane,
                # 2026-07-04 e2e). The banner still warns; automation proceeds.
                required=required,
                assessment_error=dep_error,
            )
        )

    from alma.services.eta import detect_auth, estimate_eta

    openalex_authed, s2_authed = detect_auth()
    eta = estimate_eta(
        task.eta_key or task.key,
        selected,
        openalex_authed=openalex_authed,
        s2_authed=s2_authed,
    )
    expected_requests = {str(eta["source"]): int(eta["requests"])} if eta else {}
    from alma.core.provider_quota import forecast_operation_quota
    from alma.services.background_settings import get_reserved_api_calls

    reserve = (
        0
        if validated.trigger == MaintenanceTrigger.USER
        else get_reserved_api_calls(conn)
    )
    quota_forecast = forecast_operation_quota(
        task_key=task.key,
        sources=task.sources,
        selected=selected,
        expected_requests=expected_requests,
        reserve=reserve,
    )
    fingerprint_payload = {
        "task_key": task.key,
        "spec": validated.model_dump(mode="json", exclude={"confirmation_token", "plan_fingerprint"}),
        "pending": pending,
        "selected": selected,
        "dependencies": [(row.key, row.pending, row.required) for row in dependencies],
    }
    fingerprint = fingerprint_plan(fingerprint_payload)
    confirmation = f"confirm:{task.key}:{fingerprint}" if task.destructive and not validated.dry_run else None
    return MaintenanceRunPlan(
        task_key=task.key,
        spec=validated,
        pending=int(pending),
        selected=int(selected),
        unit=task.unit,
        dependencies=tuple(dependencies),
        expected_requests=expected_requests,
        stage_allocations=(StageBudget(task.stage.value, int(selected), task.unit),),
        fingerprint=fingerprint,
        confirmation_token=confirmation,
        # ETA already reflects the bounded ``selected`` count, so the /estimate
        # endpoint can return it directly instead of recomputing a whole-backlog
        # ETA that ignores max_items.
        eta=eta,
        quota=quota_forecast.to_wire() if quota_forecast else None,
    )


def _task_budget(
    conn: sqlite3.Connection,
    task: MaintenanceTask,
    *,
    health_payload: dict[str, Any] | None = None,
    params: dict[str, Any] | None = None,
    target_paper_ids: list[str] | None = None,
    limit: int | None = None,
    allow_unknown: bool = False,
    counts: PendingCounts | None = None,
) -> dict[str, Any]:
    """Canonical pending/ETA budget for maintenance UI and launches.

    ``counts``: the plan build's memo (`task_pending_count`).
    """
    from alma.services.eta import detect_auth, estimate_eta

    effective = {**default_params(task), **(params or {})}
    assessment_error = None
    target_ids = [str(pid) for pid in (target_paper_ids or []) if str(pid).strip()]
    if target_ids:
        pending = len(target_ids)
    else:
        payload = health_payload
        if payload is None:
            payload = planning_health_payload(conn)
        try:
            pending = task_pending_count(conn, task, payload, params=effective, counts=counts)
        except MaintenanceAssessmentError as exc:
            if not allow_unknown:
                raise
            pending = None
            assessment_error = exc.to_wire()

    if pending is None:
        return {
            "params": effective,
            "target_paper_ids": target_ids,
            "target_count": len(target_ids),
            "candidates_pending": None,
            "assessment_error": assessment_error,
            "run_limit": limit,
            "selected_items": None,
            "eta": None,
            "quota": None,
        }
    pending = max(0, int(pending))
    selected = pending if limit is None else min(pending, max(0, int(limit)))
    openalex_authed, s2_authed = detect_auth()
    eta = estimate_eta(
        task.eta_key or task.key,
        selected,
        openalex_authed=openalex_authed,
        s2_authed=s2_authed,
    )
    expected_requests = {str(eta["source"]): int(eta["requests"])} if eta else {}
    from alma.core.provider_quota import forecast_operation_quota

    quota_forecast = forecast_operation_quota(
        task_key=task.key,
        sources=task.sources,
        selected=selected,
        expected_requests=expected_requests,
        reserve=0,
    )
    return {
        "params": effective,
        "target_paper_ids": target_ids,
        "target_count": len(target_ids),
        "candidates_pending": pending,
        "assessment_error": None,
        "run_limit": int(limit) if limit is not None else None,
        "selected_items": int(selected),
        "eta": eta,
        "quota": quota_forecast.to_wire() if quota_forecast else None,
    }


def _result_batch(result_json: str | None) -> dict[str, Any] | None:
    """The batch outcome stored in a job's result, when the job reported one."""
    try:
        result = json.loads(result_json or "null")
    except ValueError:
        return None
    return result.get("batch") if isinstance(result, dict) else None


def _last_run(conn: sqlite3.Connection, operation_key: str) -> dict[str, Any] | None:
    """Most-recent operation_status row for ``operation_key`` (any trigger)."""
    try:
        row = conn.execute(
            """
            SELECT job_id, status, message, error, started_at, finished_at,
                   updated_at, trigger_source, processed, total, result_json
            FROM operation_status
            WHERE operation_key = ?
            ORDER BY COALESCE(finished_at, updated_at, started_at) DESC
            LIMIT 1
            """,
            (operation_key,),
        ).fetchone()
    except sqlite3.OperationalError as exc:
        # No operation_status table yet means "never ran"; any other store
        # error raises rather than reading as "never ran".
        if is_missing_table(exc):
            return None
        raise
    if row is None:
        return None
    started = str(row["started_at"] or "")
    finished = str(row["finished_at"] or "")
    duration_seconds: float | None = None
    if started and finished:
        try:
            d = datetime.fromisoformat(finished) - datetime.fromisoformat(started)
            duration_seconds = round(d.total_seconds(), 1)
        except ValueError:
            duration_seconds = None
    return {
        "job_id": row["job_id"],
        "status": row["status"],
        "message": row["message"],
        "error": row["error"],
        "started_at": started or None,
        "finished_at": finished or None,
        "updated_at": str(row["updated_at"] or "") or None,
        "trigger_source": row["trigger_source"],
        "processed": int(row["processed"] or 0) if row["processed"] is not None else None,
        "total": int(row["total"] or 0) if row["total"] is not None else None,
        "duration_seconds": duration_seconds,
        # Lets the Last run badge say Partial: the status is `completed` by design.
        "batch": _result_batch(row["result_json"]),
    }


def _last_success_at(conn: sqlite3.Connection, operation_key: str) -> str | None:
    """Finished-at of the most recent *successful* run for ``operation_key``.

    Distinct from ``last_run`` (any status): this is "when did this function
    last complete successfully", so the UI can show staleness even when the
    latest attempt failed or is still running.
    """
    try:
        row = conn.execute(
            """
            SELECT COALESCE(finished_at, updated_at) AS at
            FROM operation_status
            WHERE operation_key = ? AND status = 'completed'
            ORDER BY COALESCE(finished_at, updated_at) DESC
            LIMIT 1
            """,
            (operation_key,),
        ).fetchone()
    except sqlite3.OperationalError as exc:
        # No operation_status table yet means "never ran"; any other store
        # error raises rather than reading as "never ran".
        if is_missing_table(exc):
            return None
        raise
    if row is None:
        return None
    return str(row["at"] or "") or None


def prerequisite_tasks(task: MaintenanceTask) -> list[MaintenanceTask]:
    """``task``'s prerequisites, as registry entries."""
    return [REGISTRY[key] for key in task.prerequisites]


def _task_availability_blocker(
    conn: sqlite3.Connection, task: MaintenanceTask
) -> dict[str, str] | None:
    """Return a truthful, actionable blocker for an unavailable dependency."""

    if "embedding_provider" in task.requirements:
        from alma.ai.providers import get_active_provider

        if get_active_provider(conn) is None:
            return {
                "code": "embedding_provider_unavailable",
                "message": (
                    "No active embedding provider is available. Configure one or "
                    "repair its dependency environment before running this task."
                ),
                "owner": "AI settings",
                "href": "#/settings?anchor=ai-config",
                "action": "Open AI settings",
            }
    return None


def describe_task(
    conn: sqlite3.Connection,
    task: MaintenanceTask,
    health_payload: dict[str, Any],
    *,
    counts: PendingCounts | None = None,
) -> dict[str, Any]:
    """Full operations-status record for one task (the GET payload shape).

    ``counts``: the plan build's memo, shared by every card of one build so a
    task is counted once (`task_pending_count`).
    """
    budget = _task_budget(
        conn,
        task,
        health_payload=health_payload,
        limit=get_task_manual_limit(conn, task),
        allow_unknown=True,
        counts=counts,
    )
    dependencies = []
    for dependency in prerequisite_tasks(task):
        try:
            dep_pending = task_pending_count(conn, dependency, health_payload, counts=counts)
            dep_error = None
        except MaintenanceAssessmentError as exc:
            dep_pending = None
            dep_error = exc.to_wire()
        dependencies.append(
            {
                "key": dependency.key,
                "label": dependency.label,
                "pending": dep_pending,
                "assessment_error": dep_error,
                # Manual-gate deps are advisory (see PlanDependency note).
                "required": not (dependency.optional or dependency.manual_gate),
            }
        )
    params_spec: dict[str, Any] = {}
    if task.scope is not None:
        params_spec["scope"] = {
            "options": list(task.scope.options),
            "default": task.scope.default,
        }
    if task.supports_dry_run:
        params_spec["dry_run"] = {"default": True}
    pending = budget["candidates_pending"]
    assessment_error = budget["assessment_error"]
    dimensions = {
        str(row.get("key")): row
        for row in (health_payload.get("dimensions") or [])
        if row.get("key")
    }
    unhealthy_dimensions = [
        dimensions[key]
        for key in task.health_dimensions
        if (
            dimensions.get(key, {}).get("state") == "error"
            or dimensions.get(key, {}).get("severity") in {"warning", "critical"}
        )
    ]
    unmeasured_prerequisites = [
        row["label"] for row in dependencies if row["required"] and row["pending"] is None
    ]
    if assessment_error:
        attention_required = True
        attention_reason = "Pending work could not be measured"
    elif unmeasured_prerequisites:
        attention_required = True
        attention_reason = "Prerequisite could not be measured: " + ", ".join(unmeasured_prerequisites)
    elif unhealthy_dimensions:
        attention_required = True
        attention_reason = "Health warning: " + ", ".join(
            str(row.get("label") or row.get("key")) for row in unhealthy_dimensions
        )
    elif pending is not None and pending > 0 and not task.routine and not task.health_dimensions:
        # Structural/manual operations have no percentage-style dimension. Their
        # measured candidate pool is itself the health defect.
        attention_required = True
        attention_reason = f"{pending} structural issue(s) detected"
    else:
        attention_required = False
        if pending and task.routine:
            attention_reason = "Routine pipeline work"
        elif pending and task.health_dimensions:
            attention_reason = "Informational health gap"
        else:
            attention_reason = "No work pending"

    availability_blocker = _task_availability_blocker(conn, task)
    return {
        "key": task.key,
        "label": task.label,
        "description": task.description,
        "cost": task.cost,
        "sources": list(task.sources),
        "local_compute": bool(task.local_compute),
        "destructive": bool(task.destructive),
        "stage": task.stage.value,
        "order": task.order,
        "unit": task.unit.value,
        "target_kind": task.target_kind.value,
        "supports_targets": task.supports_targets,
        "prerequisites": [dep.key for dep in prerequisite_tasks(task)],
        "dependencies": dependencies,
        "unlocks": list(task.unlocks),
        "optional": task.optional,
        "manual_gate": task.manual_gate,
        "routine": task.routine,
        "attention_required": attention_required,
        "attention_reason": attention_reason,
        "availability_blocker": availability_blocker,
        "repairs": list(task.health_dimensions),
        "operation_key": task.operation_key,
        "candidates_pending": pending,
        "assessment_error": assessment_error,
        "params_spec": params_spec or None,
        # ETA to drain the whole backlog over the network for the DEFAULT params
        # (None for local / nothing-pending). Recomputed each poll (shrinks as
        # work completes); the /estimate endpoint recomputes it live when the
        # user changes scope or run limit.
        "eta": budget["eta"],
        "quota": budget["quota"],
        # What the idle healer will do, and the task's own override (None:
        # it follows "Keep my data repaired").
        "auto_enabled": get_task_auto_enabled(conn, task),
        "auto_override": get_task_auto_override(conn, task),
        "follows_auto_repair": task.follows_auto_repair and not task.destructive,
        # Set when the user manually stopped a background run: automation skips
        # this task until the stamp lapses, they press Resume, or they run it by
        # hand. `auto_enabled` stays as they configured it — the pause is a
        # cooldown, not a policy change.
        "paused_by_user_until": (
            until.isoformat() if (until := get_task_user_pause(conn, task)) else None
        ),
        "auto_daily_cap": get_task_auto_daily_cap(conn, task),
        "max_auto_daily_cap": task.max_auto_daily_cap,
        "manual_limit": get_task_manual_limit(conn, task),
        "default_manual_limit": task.default_manual_limit,
        "max_manual_limit": task.max_manual_limit,
        "last_run": _last_run(conn, task.operation_key),
        "last_success_at": _last_success_at(conn, task.operation_key),
    }


def background_api_budget(conn: sqlite3.Connection) -> dict[str, Any]:
    """Live external-API budget + last credit-limit abort, for the Health card
    (task 37 B/C).

    - ``openalex_credits_remaining`` — the live `X-RateLimit-Remaining` (None
      until the first call this process). ``reserved_user_calls`` is the floor a
      BACKGROUND op leaves for the user.
    - ``last_credit_abort`` — the most recent background op that stopped because
      the quota neared the reserve (its result carried ``abort_reason ==
      'credit_limit'``), with the remaining-credit snapshot at abort time, so the
      card can say "last operation aborted due to credit limit (N left)".
    - ``last_pause`` (42.6) — the most recent background op that yielded because
      the user became active (``abort_reason == 'paused_for_user'``), so a paused
      system reads as "paused, resumes when idle" instead of looking dead.
    """
    import json

    from alma.core.http_sources import provider_remaining_credits
    from alma.services.background_settings import get_reserved_api_calls

    last_abort: dict[str, Any] | None = None
    last_pause: dict[str, Any] | None = None
    try:
        rows = conn.execute(
            """
            SELECT job_id, operation_key, message, finished_at, updated_at, result_json
            FROM operation_status
            WHERE result_json IS NOT NULL AND result_json LIKE '%abort_reason%'
            ORDER BY COALESCE(finished_at, updated_at, '') DESC
            LIMIT 20
            """
        ).fetchall()
        for row in rows:
            try:
                result = json.loads(row["result_json"] or "{}")
            except ValueError:
                logger.warning("Activity row %s has unreadable result_json; skipped", row["job_id"])
                continue
            reason = result.get("abort_reason")
            record = {
                "job_id": row["job_id"],
                "operation_key": row["operation_key"],
                "message": row["message"],
                "finished_at": row["finished_at"] or row["updated_at"],
                "openalex_credits_remaining": result.get("openalex_credits_remaining"),
            }
            if reason == "credit_limit" and last_abort is None:
                last_abort = record
            elif reason == "paused_for_user" and last_pause is None:
                last_pause = record
            if last_abort is not None and last_pause is not None:
                break
    except sqlite3.OperationalError as exc:
        # No operation_status table yet: no op has ever paused or aborted.
        # Any other store error raises rather than reading as "none".
        if not is_missing_table(exc):
            raise
        last_abort = None
        last_pause = None

    from alma.core.network_policy import network_policy_status

    return {
        "openalex_credits_remaining": provider_remaining_credits("openalex"),
        "reserved_user_calls": get_reserved_api_calls(conn),
        "network_policy": network_policy_status().to_wire(),
        "last_credit_abort": last_abort,
        "last_pause": last_pause,
    }


def finalize_operation_plan(
    operations: list[dict[str, Any]],
) -> dict[str, Any] | None:
    """Apply current quota/readiness and select one safe recommended action."""

    from alma.core.provider_quota import refresh_quota_forecast

    recommended: dict[str, Any] | None = None
    for operation in operations:
        refreshed = refresh_quota_forecast(
            operation.get("quota"),
            network_required=bool(operation.get("sources")),
        )
        operation["quota"] = refreshed.to_wire() if refreshed else None
        blocked_by = [
            row
            for row in operation["dependencies"]
            if row["required"] and (row["pending"] is None or int(row["pending"]) > 0)
        ]
        operation["blocked_by"] = blocked_by
        pending = operation["candidates_pending"]
        if pending is None:
            operation["readiness"] = "assessment_failed"
        elif pending <= 0:
            operation["readiness"] = "healthy"
        elif blocked_by:
            operation["readiness"] = "blocked"
        elif operation["manual_gate"]:
            operation["readiness"] = "manual_review"
        elif operation["optional"]:
            operation["readiness"] = "optional"
        else:
            operation["readiness"] = "ready"
        quota = operation.get("quota") or {}
        quota_blocked = not quota.get("sufficient", True)
        availability_blocked = bool(operation.get("availability_blocker"))
        if (
            pending is not None
            and pending > 0
            and not blocked_by
            and (quota_blocked or availability_blocked)
        ):
            operation["readiness"] = "blocked_external"
        operation["recommended"] = False
        # Recommended-next must be SAFE: it drives the one-click "Run recommended
        # sequence", so destructive/manual-gate ops and optional heavy producers
        # are never auto-recommended — the user reaches those deliberately.
        if (
            recommended is None
            and operation.get("attention_required") is True
            and pending is not None
            and pending > 0
            and not blocked_by
            and not operation["optional"]
            and not operation["manual_gate"]
            and not operation["destructive"]
            and not quota_blocked
            and not availability_blocked
        ):
            operation["recommended"] = True
            recommended = {
                "key": operation["key"],
                "label": operation["label"],
                "readiness": operation["readiness"],
                "reason": operation.get("attention_reason")
                or "First health repair in dependency order",
            }
    return recommended


def list_operations(
    conn: sqlite3.Connection,
    *,
    health_payload: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Backend-owned order, stage grouping, readiness, and operation state."""
    payload = health_payload
    if payload is None:
        payload = planning_health_payload(conn)
    tasks = list(REGISTRY.values())
    # One memo for the build: each task is counted once, by its own card or
    # by the first card that lists it as a prerequisite.
    counts: PendingCounts = {}
    operations = [describe_task(conn, task, payload, counts=counts) for task in tasks]
    recommended = finalize_operation_plan(operations)

    stages: list[dict[str, Any]] = []
    for task in tasks:
        if stages and stages[-1]["key"] == task.stage.value:
            stages[-1]["operation_keys"].append(task.key)
        else:
            stages.append(
                {
                    "key": task.stage.value,
                    # Human label so the UI renders grouping/order from backend
                    # data only (Checkpoint G — no frontend task-key arrays).
                    "label": STAGE_LABELS.get(task.stage, task.stage.value.replace("_", " ").title()),
                    "order": task.order,
                    "operation_keys": [task.key],
                }
            )
    return {
        "generated_at": utcnow_aware().isoformat(),
        "recommended_next": recommended,
        "stages": stages,
        "operations": operations,
        # Task 37 B/C: live API budget + last credit-limit abort for the Health card.
        "api_budget": background_api_budget(conn),
    }


# --------------------------------------------------------------------------
# Run-now (manual trigger) — bounded by the configured daily cap.
# --------------------------------------------------------------------------


def _maintenance_preflight_payload(
    conn: sqlite3.Connection,
    task: MaintenanceTask,
    *,
    limit: int,
    trigger_source: str,
    target_paper_ids: list[str] | None = None,
    params: dict[str, Any] | None = None,
    health_payload: dict[str, Any] | None = None,
    plan_fingerprint: str | None = None,
) -> dict[str, Any]:
    """Activity payload describing the bounded work selected for this run."""
    budget = _task_budget(
        conn,
        task,
        health_payload=health_payload,
        params=params,
        target_paper_ids=target_paper_ids,
        limit=limit,
    )
    return {
        "task_key": task.key,
        "operation_key": task.operation_key,
        "label": task.label,
        "cost": task.cost,
        "sources": list(task.sources),
        "local_compute": bool(task.local_compute),
        "destructive": bool(task.destructive),
        "max_manual_limit": task.max_manual_limit,
        "trigger_source": trigger_source,
        # The plan this launch was authorized against — ties the Activity record
        # back to the exact estimate the user saw (None for healer/auto runs).
        "plan_fingerprint": plan_fingerprint,
        "params": budget["params"],
        "target_paper_ids": budget["target_paper_ids"],
        "target_count": budget["target_count"],
        "candidates_pending": budget["candidates_pending"],
        "run_limit": budget["run_limit"],
        "selected_items": budget["selected_items"],
        "eta": budget["eta"],
    }


def _schedule_task(
    conn: sqlite3.Connection,
    task: MaintenanceTask,
    *,
    limit: int,
    trigger_source: str,
    queued_message: str,
    log_message: str,
    target_paper_ids: list[str] | None = None,
    params: dict[str, Any] | None = None,
    health_payload: dict[str, Any] | None = None,
    plan_fingerprint: str | None = None,
) -> tuple[str | None, bool]:
    """Schedule one bounded run of ``task`` (shared by run-now + the healer).

    Returns ``(job_id, joined)``. Idempotent: ``start_or_join`` finds and
    publishes in one step, so a job with the same operation_key already in
    flight (manual, healer, or chain) is joined: its id and ``True``.
    ``(None, False)`` when nothing was scheduled. ``params`` carries run-time
    controls (scope / dry_run) to the runner.
    """
    from alma.core.job_envelope import start_or_join

    blocker = _task_availability_blocker(conn, task)
    if blocker:
        logger.warning("maintenance task %s not scheduled: %s", task.key, blocker["message"])
        return None, False

    runner = task.runner

    run_params = dict(params or {}) or None
    preflight = _maintenance_preflight_payload(
        conn,
        task,
        limit=limit,
        trigger_source=trigger_source,
        target_paper_ids=target_paper_ids,
        params=run_params,
        health_payload=health_payload,
        plan_fingerprint=plan_fingerprint,
    )

    def _factory(job_id: str) -> Callable[[], None]:
        return lambda: runner(job_id, limit, target_paper_ids, run_params)

    return start_or_join(
        operation_key=task.operation_key,
        job_id_prefix=task.job_id_prefix,
        trigger_source=trigger_source,
        queued_message=queued_message,
        runner_factory=_factory,
        log_message=log_message,
        log_data={"preflight": preflight},
    )


@dataclass(frozen=True, slots=True)
class MaintenanceLaunch:
    status: str
    job_id: str | None
    plan: MaintenanceRunPlan
    # Human-readable reason surfaced to the UI for non-launch outcomes (today:
    # status="skipped_daily_cap" carries the provider daily-cap explanation).
    message: str | None = None


def _provider_daily_cap_block(plan: MaintenanceRunPlan) -> str | None:
    """Return shared plan's network/quota reason when launch is unsafe."""

    quota = plan.quota or {}
    if quota.get("sufficient", True):
        return None
    return str(quota.get("reason") or "External provider quota cannot cover this run.")


def run_task_now(
    conn: sqlite3.Connection,
    task: MaintenanceTask,
    *,
    spec: MaintenanceRunSpec | None = None,
    target_paper_ids: list[str] | None = None,
    params: dict[str, Any] | None = None,
) -> MaintenanceLaunch:
    """Plan and schedule one atomic, bounded user run.

    ``target_paper_ids``/``params`` remain as a temporary internal compatibility
    bridge for old callers; the API/UI send ``MaintenanceRunSpec`` directly.
    """
    if spec is None:
        legacy = dict(params or {})
        targets = [str(p) for p in (target_paper_ids or []) if str(p).strip()]
        spec = MaintenanceRunSpec(
            trigger=MaintenanceTrigger.USER,
            target_ids=targets,
            max_items=len(targets) if targets else get_task_manual_limit(conn, task),
            scope=legacy.pop("scope", None),
            dry_run=bool(legacy.pop("dry_run", False)),
            force=bool(legacy.pop("force", False)),
        )
        if legacy:
            raise MaintenanceValidationError(
                f"unsupported run controls for {task.key}: {', '.join(sorted(legacy))}"
            )

    plan = plan_task(conn, task, spec)
    if spec.plan_fingerprint and spec.plan_fingerprint != plan.fingerprint:
        raise MaintenanceValidationError("maintenance plan changed; refresh the estimate before running")
    if task.destructive and not plan.spec.dry_run:
        if spec.confirmation_token != plan.confirmation_token:
            raise MaintenanceValidationError(
                f"{task.key} requires an explicit confirmation token from the current plan"
            )
    if plan.selected <= 0:
        return MaintenanceLaunch(status="noop", job_id=None, plan=plan)

    availability_blocker = _task_availability_blocker(conn, task)
    if availability_blocker:
        return MaintenanceLaunch(
            status="blocked_unavailable",
            job_id=None,
            plan=plan,
            message=str(availability_blocker["message"]),
        )

    # Don't schedule a network op that will only churn against an exhausted daily
    # quota — stop up front with a clear message the UI can show.
    cap_message = _provider_daily_cap_block(plan)
    if cap_message:
        logger.info("maintenance run blocked by daily cap: %s", cap_message)
        blocked_status = (
            "blocked_external"
            if plan.quota and not plan.quota.get("network_enabled", True)
            else "skipped_daily_cap"
        )
        return MaintenanceLaunch(
            status=blocked_status, job_id=None, plan=plan, message=cap_message
        )

    effective = {
        key: value
        for key, value in {
            "scope": plan.spec.scope,
            "dry_run": plan.spec.dry_run if task.supports_dry_run else None,
            "force": plan.spec.force if task.supports_force else None,
        }.items()
        if value is not None
    }
    # Running it by hand IS the re-arm gesture: whatever manual stop put this
    # task on cooldown, the user has clearly changed their mind.
    clear_task_user_pause(conn, task)

    targets = plan.spec.target_ids or None
    bits = [f"{len(targets)} selected" if targets else f"limit {plan.spec.max_items}"]
    if effective:
        bits.append(", ".join(f"{k}={v}" for k, v in effective.items()))
    scope = " · ".join(bits)
    # A run already in flight is joined, never started twice.
    job_id, joined = _schedule_task(
        conn,
        task,
        limit=plan.spec.max_items,
        trigger_source="user",
        queued_message=f"{task.label} queued from Health ({scope})",
        log_message=f"{task.label} queued from Health page ({scope})",
        target_paper_ids=targets,
        params=effective or None,
        plan_fingerprint=plan.fingerprint,
    )
    if joined:
        return MaintenanceLaunch(status="already_running", job_id=job_id, plan=plan)
    return MaintenanceLaunch(status="queued" if job_id else "noop", job_id=job_id, plan=plan)


def schedule_authorship_check_if_needed() -> str | None:
    """Queue the stacked-author check once at start when papers await a verdict.

    Owner rule 6 (2026-11-27): after an upgrade the check runs by itself, as
    one background ``authorship_check`` job in Activity (``trigger_source
    'system'``), through the same task path as a Health run, so a manual run
    and this one dedup on the task's operation key. It is self-limiting: it
    queues only while ``count_unverified`` is above zero, and every verdict
    takes a paper out of that pool, so once all are verified nothing more runs.
    A paper whose fetch failed stays unverified and is retried at the next start.

    The run covers every unverified paper, also beyond the manual limit (no
    silent subset); the runner works through them in batches of
    ``VERIFY_BATCH``. Nothing nobody asked for starts while the scheduler's
    admission gate refuses network work (network switched off, unattended
    network off on this profile, OpenAlex credits at the user's reserve): the
    reason is logged and the start is skipped.

    Returns the job id, or ``None`` when nothing was queued.
    """
    from alma.api.deps import open_db_connection
    from alma.api.scheduler import scheduled_network_refusal
    from alma.services import health_authorship_check

    task = REGISTRY["authorship_check"]
    conn = open_db_connection()
    try:
        pending = health_authorship_check.count_unverified(conn)
        if pending <= 0:
            logger.info("Authorship check at start: no paper awaits a verdict")
            return None
        refusal = scheduled_network_refusal(conn, budget_source="openalex")
        if refusal is not None:
            logger.warning(
                "Authorship check at start not started (%d papers await a verdict): %s",
                pending,
                refusal[1],
            )
            return None
        message = f"{task.label}: {pending} papers await a verdict (once after upgrade)"
        job_id, _joined = _schedule_task(
            conn,
            task,
            limit=pending,
            trigger_source="system",
            queued_message=message,
            log_message=f"{message}; queued at start",
        )
        return job_id
    finally:
        conn.close()


# --------------------------------------------------------------------------
# The idle healer (Phase 4) — periodic, default OFF, daily-capped.
# --------------------------------------------------------------------------

ENV_DISABLE = "ALMA_DISABLE_IDLE_MAINTENANCE"

_SEVERITY_RANK = {"critical": 0, "warning": 1, "info": 2, "ok": 3}


def _utc_midnight_iso() -> str:
    """Today's UTC midnight as a naive ISO string (matches stored timestamps)."""
    return utcnow().replace(hour=0, minute=0, second=0, microsecond=0).isoformat()


def _healer_used_today(conn: sqlite3.Connection, operation_key: str) -> int:
    """Items the healer has already processed for ``operation_key`` since UTC
    midnight (only scheduler-triggered runs count toward the daily cap).

    A failed read must NOT return 0. Zero means "the whole daily budget is
    still available", so an unreadable ledger used to silently DISABLE the cap
    that exists to bound unattended network spend — the one moment the cap
    matters most. Unknown usage means we cannot prove there is budget left, so
    the caller must skip this tick rather than assume there is."""
    row = conn.execute(
        """
        SELECT COALESCE(SUM(COALESCE(processed, 0)), 0) AS used
        FROM operation_status
        WHERE operation_key = ?
          AND trigger_source = 'scheduler'
          AND COALESCE(finished_at, started_at, updated_at) >= ?
        """,
        (operation_key, _utc_midnight_iso()),
    ).fetchone()
    return int((row["used"] if row else 0) or 0)


def _worst_severity_rank(payload: dict[str, Any], dim_keys: tuple[str, ...]) -> int:
    """Lowest (worst) severity rank among the task's health dimensions."""
    sev_by_key = {d.get("key"): d.get("severity") for d in (payload.get("dimensions") or [])}
    ranks = [_SEVERITY_RANK.get(sev_by_key.get(k) or "", 9) for k in dim_keys]
    return min(ranks) if ranks else 9


def _blocking_prerequisites(
    conn: sqlite3.Connection, task: MaintenanceTask, payload: dict[str, Any]
) -> list[str]:
    """Why ``task`` isn't ready to run yet: one reason per required prerequisite
    that still has pending work (``"<key> (N pending)"``) or whose pending work
    could not be measured. Empty ⇒ prerequisites satisfied.

    Same "out of order" condition the operations list applies for its ``blocked``
    readiness + warning banner (required dependency with pending > 0; there it
    reads precomputed dependency rows). Manual runs are warned by that banner but
    never blocked; the idle healer calls THIS as a hard ordering gate so auto runs
    wait for one another — both share one definition of out-of-order.

    An unmeasurable prerequisite holds THIS task only (its count boundary logged
    the cause): the healer's other, independent tasks are still considered in the
    same tick, as for a task whose own count fails (release audit 7d, n4).
    """
    blocking: list[str] = []
    for dependency in prerequisite_tasks(task):
        # Manual-gate deps can never self-resolve — advisory, not blocking
        # (they would deadlock the auto ordering gate forever).
        if dependency.optional or dependency.manual_gate:
            continue
        try:
            pending = task_pending_count(conn, dependency, payload)
        except MaintenanceAssessmentError:
            blocking.append(f"{dependency.key} (its pending work could not be measured)")
            continue
        if pending > 0:
            blocking.append(f"{dependency.key} ({pending} pending)")
    return blocking


def maintenance_repair_periodic() -> None:
    """One healer tick: repair the single highest-severity enabled task that has
    pending work, remaining daily budget, AND satisfied prerequisites, with a
    small bounded batch.

    Default OFF — a task only runs if it was opted in on the Health page. The
    ``ALMA_DISABLE_IDLE_MAINTENANCE`` env var is a global hard kill. Reads the
    canonical health snapshot (never recomputes), respects in-flight jobs via
    ``find_active_job``, and schedules under ``trigger_source='scheduler'`` so
    chain-suppression is automatic and the run shows up on the Health page.

    **Ordering (auto):** a task whose REQUIRED prerequisite still has pending work
    is deferred this tick — never run out of order. Because the healer runs one
    task per tick and re-evaluates the snapshot each time, the upstream step
    drains first and the dependent becomes eligible on a later tick. This is the
    auto-side counterpart to the manual ``blocked_by`` warning: manual runs may
    proceed out of order (warned), auto runs wait.

    **Network tasks** (any task with ``sources``) also need the scheduler's
    admission, ``scheduled_network_refusal``: on a dev or worktree profile, or
    with outbound access off, they are held and only local tasks run (task 85).
    """
    from alma.api.scheduler import (
        find_active_job,
        log_scheduled_refusal,
        note_periodic_skip,
        scheduled_network_refusal,
    )

    # Every task that has work but is held this tick says why, through
    # `note_periodic_skip`: the run's Activity row then names it instead of
    # reading "nothing to do".
    if str(os.getenv(ENV_DISABLE, "")).strip().lower() in {"1", "true", "yes", "on"}:
        note_periodic_skip(f"idle maintenance is switched off by {ENV_DISABLE}")
        return

    from alma.api.deps import open_db_connection

    conn = open_db_connection()
    try:
        payload = planning_health_payload(conn)

        # A task that calls an external source is network work the clock is
        # starting, so it needs the scheduler's admission (profile + network
        # switch). The provider budget is the plan's quota check further down.
        # Asked at most once per tick, and only for a network task that is
        # opted in: a refusal asked for is then a hold to report, never a
        # question nobody needed (the 7d n5 runtime guard relies on it).
        network_refusal: tuple[str, str] | None = None
        network_asked = False
        network_held = False

        # Build the candidate set: enabled tasks with pending work, remaining
        # daily budget, and no run already in flight.
        candidates: list[tuple[int, int, MaintenanceTask]] = []
        for task in REGISTRY.values():
            if task.destructive:
                # Structural belt: legacy/manual DB state can never make an
                # apply/merge/delete operation eligible for automation.
                continue
            if find_active_job(task.operation_key):
                continue
            if not get_task_auto_enabled(conn, task):
                continue
            blocker = _task_availability_blocker(conn, task)
            if blocker:
                note_periodic_skip(f"{task.label}: blocked: {blocker['message']}")
                continue
            if task.sources:
                if not network_asked:
                    network_refusal, network_asked = scheduled_network_refusal(conn, budget_source=None), True
                if network_refusal is not None:
                    network_held = True
                    continue
            # A manual stop means "not now" — honour the cooldown before
            # spending a tick on work the user just walked away from.
            paused_until = get_task_user_pause(conn, task)
            if paused_until is not None:
                note_periodic_skip(f"{task.label}: paused by you until {paused_until.isoformat()}")
                continue
            try:
                pending = task_pending_count(conn, task, payload)
            except MaintenanceAssessmentError:
                # The count boundary logged the cause. Other independent tasks
                # may still run, but this task has no measured repair pool.
                note_periodic_skip(f"{task.label}: held, its pending work could not be measured")
                continue
            if pending <= 0:
                continue
            try:
                used_today = _healer_used_today(conn, task.operation_key)
            except sqlite3.Error as exc:
                # Unknown spend is not zero spend. Skip rather than run an
                # unattended network task with an unenforceable daily cap.
                logger.exception("idle maintenance: %s daily cap usage unreadable", task.key)
                note_periodic_skip(f"{task.label}: held, its daily cap usage is unreadable ({exc})")
                continue
            daily_cap = get_task_auto_daily_cap(conn, task)
            remaining = daily_cap - used_today
            if remaining <= 0:
                note_periodic_skip(f"{task.label}: daily cap reached ({used_today}/{daily_cap} today)")
                continue
            # Don't queue a network op with no external-API budget left — skip it
            # this tick with a clear log (another enabled task may still qualify).
            planned_batch = min(remaining, task.auto_chunk_size, HEALER_PER_TICK_LIMIT)
            try:
                auto_plan = plan_task(
                    conn,
                    task,
                    MaintenanceRunSpec(
                        trigger=MaintenanceTrigger.SCHEDULER,
                        max_items=max(1, planned_batch),
                    ),
                    health_payload=payload,
                )
            except MaintenanceAssessmentError:
                note_periodic_skip(f"{task.label}: held, its prerequisites could not be assessed")
                continue
            cap_message = _provider_daily_cap_block(auto_plan)
            if cap_message:
                note_periodic_skip(f"{task.label}: {cap_message}")
                continue
            # Ordering gate: never auto-run a step ahead of an unfinished required
            # prerequisite. The upstream step drains on earlier ticks; this one
            # becomes eligible once it does — so auto ops wait for one another.
            blocking = _blocking_prerequisites(conn, task, payload)
            if blocking:
                note_periodic_skip(f"{task.label}: waiting on prerequisite(s) " + ", ".join(blocking))
                continue
            rank = _worst_severity_rank(payload, task.health_dimensions)
            candidates.append((rank, remaining, task))

        if network_held:
            log_scheduled_refusal("idle maintenance (network tasks)", network_refusal)
        if not candidates:
            logger.info("idle maintenance: nothing enabled with pending work")
            return

        # Global admission (task 37 A): the single live gate decides whether a
        # background health op may START now — NO other operation active AND the
        # app idle for the idle window. Background work yields to the user
        # entirely; one source of truth (`may_background_run`) shared with the
        # per-sweep continuation check so "start" and "keep going" use identical
        # rules.
        from alma.api.scheduler import may_background_run

        admitted, reason = may_background_run(conn)
        if not admitted:
            note_periodic_skip(f"idle maintenance deferred: {reason}")
            return

        # Worst severity first, then the larger remaining budget.
        candidates.sort(key=lambda c: (c[0], -c[1]))
        rank, remaining, task = candidates[0]
        batch = min(remaining, task.auto_chunk_size, HEALER_PER_TICK_LIMIT)

        job_id, _joined = _schedule_task(
            conn,
            task,
            limit=batch,
            trigger_source="scheduler",
            queued_message=f"Idle maintenance: {task.label} (limit {batch})",
            log_message=f"Idle healer queued {task.label} (batch {batch})",
            health_payload=payload,
        )
        logger.info(
            "idle maintenance: queued %s (batch=%d, remaining_cap=%d, job=%s)",
            task.key,
            batch,
            remaining,
            job_id,
        )
    # A crash propagates: the periodic run records it as `failed` with the
    # error, where a swallowed one read "nothing to do".
    finally:
        try:
            conn.close()
        except sqlite3.Error as exc:
            # The run's outcome is already recorded; a failed close is logged.
            logger.warning("maintenance: closing a run's connection failed: %s", exc)


# ---------------------------------------------------------------------------
# Onboarding convergence chain (2026-07-04): the MANDATORY full pipeline that
# runs at onboarding complete. Walks the registry's own dependency order
# (`list_operations` → `recommended_next`) until nothing actionable remains —
# identity → metadata → vectors → local embeddings → centroids → reference
# graph → cluster labels → topic normalization. Safe by construction:
# destructive / manual-gate / optional ops are never recommended.
# ---------------------------------------------------------------------------

ONBOARDING_CONVERGE_OPERATION_KEY = "onboarding.converge"

# Between steps the coordinator waits for EVERY related job to finish: the
# registry ops themselves plus the feeder jobs that create their work
# (author historical backfills, coalesced per-insert hydration sweeps, and
# the embedding-chain hops) — so a step never races work still in flight.
_CONVERGE_WAIT_PREFIXES = (
    "authors.deep_refresh:",
    "papers.rehydrate_metadata",
    "embeddings.",
)
_CONVERGE_MAX_STEPS = 30
_CONVERGE_POLL_SECONDS = 5.0


def _converge_related_active(conn: sqlite3.Connection, own_job_id: str) -> list[str]:
    """Operation keys of live jobs the convergence coordinator must wait on.

    A failed read must NOT return an empty list. Empty means "nothing else is
    running", which is exactly the answer that lets the coordinator stop
    waiting and launch work on top of a job already in flight. Unknown is not
    idle, so the read propagates and the caller decides."""
    registry_keys = {t.operation_key for t in REGISTRY.values()}
    rows = conn.execute(
        "SELECT job_id, operation_key FROM operation_status "
        "WHERE status IN ('queued', 'scheduled', 'running', 'cancelling')"
    ).fetchall()
    active: list[str] = []
    for row in rows:
        if str(row["job_id"]) == own_job_id:
            continue
        key = str(row["operation_key"] or "")
        if key in registry_keys or key.startswith(_CONVERGE_WAIT_PREFIXES):
            active.append(key)
    return active


def run_onboarding_convergence(
    job_id: str,
    *,
    set_job_status: Callable[..., None],
    add_job_log: Callable[..., None],
    is_cancellation_requested: Callable[[str], bool],
) -> None:
    """Run the full maintenance pipeline to convergence after onboarding.

    Loop: wait for all related jobs (backfills, hydration sweeps, chain hops,
    continuations) to drain → pick the FIRST ready op in the registry's
    dependency order from live counts → schedule it with the onboarding
    trigger (user-facing: never yields to the idle gate, fast adaptive
    order) → repeat. Ends when nothing actionable remains — recomputing each
    iteration also absorbs work that lands mid-chain (e.g. author backfills
    finishing late). An op whose count doesn't shrink after its run (e.g.
    provider quota floor) is marked STALLED and skipped so the rest of the
    chain still converges; the run reports the stalled set instead of
    spinning or giving up. Cooperative cancel (incl. graceful stop) honoured
    at every poll.
    """
    from alma.api.deps import open_db_connection
    from alma.api.scheduler import ONBOARDING_KICK_TRIGGER

    conn = open_db_connection()
    steps: list[dict[str, Any]] = []
    stalled: set[str] = set()
    stop_reason = "converged"

    def _pending_now(task: MaintenanceTask, payload: dict[str, Any] | None = None) -> int:
        """This task's live pending count (reads the health payload when not given)."""
        if payload is None:
            payload = planning_health_payload(conn)
        return task_pending_count(conn, task, payload)

    try:
        set_job_status(
            job_id, status="running", processed=0, total=0,
            message="Converging library: waiting for in-flight enrichment to settle",
        )
        for step in range(_CONVERGE_MAX_STEPS):
            # 1) Drain every related in-flight job (feeders + prior step +
            #    its continuations) before measuring what is still missing.
            while True:
                if is_cancellation_requested(job_id):
                    stop_reason = "cancelled"
                    break
                try:
                    active = _converge_related_active(conn, job_id)
                except sqlite3.Error:
                    # We cannot prove the field is clear, so we must not act as
                    # if it were. Stop convergence instead of launching work on
                    # top of a job that may still be running.
                    logger.exception(
                        "convergence: in-flight job set unreadable; stopping rather "
                        "than assuming nothing is running"
                    )
                    stop_reason = "assessment_failed"
                    break
                if not active:
                    break
                time.sleep(_CONVERGE_POLL_SECONDS)
            if stop_reason in {"cancelled", "assessment_failed"}:
                break

            # 1b) Did the step we just ran move its OWN counter? Measured per
            #     step (before vs after its run) rather than by comparing two
            #     iterations: another op finishing in between could nudge the
            #     count down and clear a no-progress op for a SECOND full run.
            #     That is how the 8-minute group reconcile — which repairs
            #     nothing on this corpus — ran twice in one onboarding.
            if steps:
                last = steps[-1]
                last_task = REGISTRY.get(str(last["key"]))
                if last_task is not None and "pending_after" not in last:
                    after = _pending_now(last_task)
                    last["pending_after"] = after
                    if after >= int(last["pending_before"]):
                        stalled.add(str(last["key"]))
                        add_job_log(
                            job_id,
                            f"Onboarding chain: {last_task.label} repaired nothing "
                            f"({after} still pending) — skipping",
                            step="converge_stalled",
                            data={
                                "key": last["key"],
                                "pending_before": last["pending_before"],
                                "pending_after": after,
                            },
                        )

            # 2) First READY op in dependency order that hasn't stalled.
            operations = (list_operations(conn) or {}).get("operations") or []
            nxt = next(
                (
                    o for o in operations
                    if o.get("readiness") == "ready" and str(o.get("key")) not in stalled
                ),
                None,
            )
            if nxt is None:
                failed = [
                    o for o in operations
                    if o.get("readiness") == "assessment_failed"
                ]
                if failed:
                    keys = ", ".join(str(o["key"]) for o in failed)
                    raise MaintenanceAssessmentError(
                        "onboarding.converge", "library convergence",
                        f"Repair counts remain unknown for: {keys}",
                    )
                break
            key = str(nxt["key"])
            task = REGISTRY.get(key)
            if task is None:
                stalled.add(key)
                continue
            payload = planning_health_payload(conn)
            pending = _pending_now(task, payload)
            if pending <= 0:
                continue  # count moved since the ops read — re-evaluate

            session_limit = max(1, min(pending, _RESUME_SESSION_CAP))
            step_job, _joined = _schedule_task(
                conn,
                task,
                limit=session_limit,
                trigger_source=ONBOARDING_KICK_TRIGGER,
                queued_message=f"Onboarding chain: {task.label} ({pending} pending)",
                log_message="Queued by the onboarding convergence chain",
                health_payload=payload,
            )
            steps.append({"key": key, "job_id": step_job, "pending_before": pending})
            set_job_status(
                job_id, status="running", processed=len(steps), total=0,
                message=f"Onboarding chain step {len(steps)}: {task.label} ({pending} pending)",
            )
            add_job_log(
                job_id,
                f"Onboarding chain step {len(steps)}: {task.label}",
                step="converge_step",
                data={"key": key, "job_id": step_job, "pending": pending},
            )
        else:
            stop_reason = "step_cap"

        if stop_reason == "converged" and stalled:
            stop_reason = "stalled:" + ",".join(sorted(stalled))
            # A stall is usually a provider quota floor (OpenAlex resets at
            # 00:00 UTC) — book one delayed coordinator relaunch so the
            # MANDATORY chain finishes without the default-OFF idle healer.
            # Terminates: a converged retry ends "converged" and books nothing.
            try:
                _schedule_converge_retry_after_quota_reset(add_job_log, job_id, sorted(stalled))
            except Exception:
                logger.debug("converge quota-reset retry not booked", exc_info=True)
        result = {"steps": steps, "stop_reason": stop_reason, "stalled": sorted(stalled)}
        if stop_reason == "cancelled":
            set_job_status(
                job_id, status="cancelled", processed=len(steps), total=len(steps),
                message=f"Onboarding convergence stopped after {len(steps)} step(s)",
                finished_at=utcnow().isoformat(), result=result,
            )
            return
        message = (
            f"Library converged after {len(steps)} step(s)"
            if stop_reason == "converged"
            else f"Onboarding convergence stopped ({stop_reason}) after {len(steps)} step(s)"
        )
        set_job_status(
            job_id, status="completed", processed=len(steps), total=len(steps),
            message=message, finished_at=utcnow().isoformat(), result=result,
        )
        add_job_log(job_id, message, step="converge_done", data=result)
    except Exception as exc:
        logger.exception("onboarding convergence failed")
        set_job_status(
            job_id, status="failed", message=f"Onboarding convergence failed: {exc}",
            finished_at=utcnow().isoformat(),
        )
    finally:
        try:
            conn.close()
        except sqlite3.Error as exc:
            # The run's outcome is already recorded; a failed close is logged.
            logger.warning("maintenance: closing a run's connection failed: %s", exc)


def _schedule_converge_retry_after_quota_reset(
    add_job_log: Callable[..., None], job_id: str, stalled: list[str]
) -> None:
    """Book ONE delayed coordinator relaunch just after the next 00:00 UTC
    OpenAlex quota reset. `replace_existing` keeps repeated stalls idempotent;
    the relaunch itself goes through the coordinator's operation-key envelope."""
    from datetime import timedelta

    from apscheduler.triggers.date import DateTrigger

    from alma.api.scheduler import get_scheduler

    now = utcnow_aware()
    run_at = (now + timedelta(days=1)).replace(hour=0, minute=5, second=0, microsecond=0)
    get_scheduler().add_job(
        schedule_onboarding_convergence,
        trigger=DateTrigger(run_date=run_at),
        id="onboarding_converge_quota_retry",
        replace_existing=True,
        misfire_grace_time=3600,
    )
    add_job_log(
        job_id,
        f"Stalled on {', '.join(stalled)} — convergence retry booked for "
        f"{run_at.isoformat()} (after the OpenAlex daily quota reset)",
        step="converge_retry_booked",
        data={"run_at": run_at.isoformat(), "stalled": stalled},
    )


def schedule_onboarding_convergence() -> str | None:
    """Queue the convergence coordinator (idempotent on its operation key)."""
    from alma.api.scheduler import ONBOARDING_KICK_TRIGGER
    from alma.core.job_envelope import schedule_with_envelope

    def _factory(jid: str) -> Callable[[], None]:
        from alma.api.scheduler import (
            add_job_log,
            is_cancellation_requested,
            set_job_status,
        )

        return lambda: run_onboarding_convergence(
            jid,
            set_job_status=set_job_status,
            add_job_log=add_job_log,
            is_cancellation_requested=is_cancellation_requested,
        )

    return schedule_with_envelope(
        operation_key=ONBOARDING_CONVERGE_OPERATION_KEY,
        job_id_prefix="onboarding_converge",
        trigger_source=ONBOARDING_KICK_TRIGGER,
        queued_message="Converging your new library to healthy (full enrichment chain)",
        runner_factory=_factory,
        log_message="Onboarding convergence chain queued",
    )


# Self-rescheduling sweeps whose backlog the user opted into draining by
# starting them, and whose runners are idempotent + ledger-gated — so it is
# safe to auto-resume them after an orphaned restart. NOT the destructive /
# apply ops (the `task.destructive` guard below is the structural belt).
_RESUMABLE_OPERATION_KEYS = frozenset({
    "ai.title_resolution_sweep",
    "papers.rehydrate_metadata:openalex:metadata",
    "ai.backfill_s2_vectors",
})

# The exact message `scheduler.reap_orphan_jobs` stamps. Keying resume on this
# marker means a USER cancel (which writes a different message) is never
# auto-resumed.
_ORPHAN_REAP_MESSAGE = "Orphaned across process restart; auto-cancelled"


def _mark_orphan_handed_off(conn: sqlite3.Connection, marker_ids: list[str], continuation: str) -> None:
    """Consume the old orphan marker after its replacement is scheduled.

    Keep the cancelled Activity row, but make the exact resume selector a
    one-shot token. A later restart must not relaunch the same old orphan after
    the replacement finishes while pending work remains.
    """
    from alma.core.db_write import run_write_unit
    from alma.core.time import utcnow

    placeholders = ", ".join("?" for _ in marker_ids)
    run_write_unit(
        conn,
        lambda: conn.execute(
            "UPDATE operation_status SET message = ?, updated_at = ? "
            f"WHERE job_id IN ({placeholders}) AND status = 'cancelled' AND message = ?",
            (f"{_ORPHAN_REAP_MESSAGE}; resumed as {continuation}", utcnow().isoformat(),
             *marker_ids, _ORPHAN_REAP_MESSAGE),
        ),
        label="orphan handoff",
    )

# Cap the per-restart resume session budget so a single orphaned run can't
# re-launch an unbounded drain; the runner's per-run cap + continuation-depth
# cap bound it further, and the next restart resumes any remainder.
_RESUME_SESSION_CAP = 5000


def resume_orphaned_sweeps() -> int:
    """Re-launch self-rescheduling sweeps that a restart orphaned mid-run.

    The orphan reaper (`scheduler.reap_orphan_jobs`) cancels stale `running`
    rows but cannot reschedule, and the sweeps only re-arm their continuation
    at end-of-run — so a mid-run death silently halts a user-initiated backlog
    (e.g. a 2500-cap title-resolution run that drained 394 then stopped). This
    runs ONCE at startup, AFTER reaping, and for each resumable operation_key
    that was just orphaned AND still has eligible work AND has no active job,
    schedules ONE continuation under ``trigger_source='auto:resume'``.

    Orphan-only (keyed on the reaper's marker, so a user Cancel never resumes),
    idempotent (``_schedule_task`` dedupes on operation_key via
    ``schedule_with_envelope`` + the `find_active_job` guard), and REGISTRY-
    driven (one source of truth for runner + pending count). See `tasks/11` A2.
    Returns the number of sweeps resumed.
    """
    if str(os.getenv(ENV_DISABLE, "")).strip().lower() in {"1", "true", "yes", "on"}:
        return 0

    from alma.api.deps import open_db_connection
    from alma.api.scheduler import find_active_job

    resumed = 0
    conn = open_db_connection()
    try:
        rows = conn.execute(
            """
            SELECT job_id, operation_key, trigger_source
            FROM operation_status
            WHERE status = 'cancelled'
              AND message = ?
              AND COALESCE(operation_key, '') != ''
            """,
            (_ORPHAN_REAP_MESSAGE,),
        ).fetchall()
        # Keep the orphan's trigger when it was the ONBOARDING kick: resuming
        # it as plain `auto:resume` demotes the run to background, which then
        # yields to its own chain siblings ("another operation is active") and
        # the onboarding convergence stalls (observed live 2026-07-04). A dead
        # USER click still resumes as `auto:resume` — its per-button contract
        # died with the process.
        from alma.api.scheduler import ONBOARDING_KICK_TRIGGER

        orphaned: dict[str, str] = {}
        marker_ids: dict[str, list[str]] = {}
        for r in rows:
            key = str(r["operation_key"])
            if key == ONBOARDING_CONVERGE_OPERATION_KEY:
                marker_ids.setdefault(key, []).append(str(r["job_id"]))
                continue
            if key not in _RESUMABLE_OPERATION_KEYS:
                continue
            marker_ids.setdefault(key, []).append(str(r["job_id"]))
            trig = str(r["trigger_source"] or "").strip().lower()
            if orphaned.get(key) != ONBOARDING_KICK_TRIGGER:
                orphaned[key] = trig
        # A restart mid-convergence must not silently end the MANDATORY
        # onboarding chain — relaunch the coordinator; it re-derives its next
        # step from live counts, so resuming is idempotent.
        if marker_ids.get(ONBOARDING_CONVERGE_OPERATION_KEY) and not find_active_job(ONBOARDING_CONVERGE_OPERATION_KEY):
            if schedule_onboarding_convergence():
                _mark_orphan_handed_off(conn, marker_ids[ONBOARDING_CONVERGE_OPERATION_KEY], "onboarding convergence")
                resumed += 1
                logger.warning("auto-resume: re-launched onboarding convergence chain")
        if not orphaned:
            return resumed

        payload = planning_health_payload(conn)
        by_opkey = {t.operation_key: t for t in REGISTRY.values()}
        for opkey, orphan_trigger in orphaned.items():
            task = by_opkey.get(opkey)
            if task is None or task.destructive:
                continue
            if find_active_job(opkey):
                continue  # already running (sibling worker / fresh user click)
            paused_until = get_task_user_pause(conn, task)
            if paused_until is not None:
                # The user stopped this operation by hand. A restart must not
                # smuggle it back in as an "orphan" resume.
                logger.info(
                    "auto-resume: skipping %s — paused by user until %s",
                    task.key,
                    paused_until.isoformat(),
                )
                continue
            try:
                pending = int(task_pending_count(conn, task, payload) or 0)
            except MaintenanceAssessmentError:
                logger.warning("auto-resume: deferring %s; repair count is unknown", task.key)
                continue
            if pending <= 0:
                continue  # the orphan already finished its work — nothing to drain
            # Generous session budget so the continuation chain actually drains
            # the backlog (a small per-tick limit would stop after one chunk).
            session_limit = max(1, min(pending, _RESUME_SESSION_CAP))
            resume_trigger = (
                ONBOARDING_KICK_TRIGGER
                if orphan_trigger == ONBOARDING_KICK_TRIGGER
                else "auto:resume"
            )
            job_id, _joined = _schedule_task(
                conn,
                task,
                limit=session_limit,
                trigger_source=resume_trigger,
                queued_message=f"Resuming orphaned {task.label} ({pending} pending)",
                log_message=f"Auto-resume of orphaned {task.label} after restart",
                health_payload=payload,
            )
            if job_id:
                _mark_orphan_handed_off(conn, marker_ids[opkey], str(job_id))
                resumed += 1
                logger.warning(
                    "auto-resume: re-launched orphaned %s (job=%s, pending=%d, budget=%d)",
                    task.key, job_id, pending, session_limit,
                )
        return resumed
    except Exception:
        logger.exception("resume_orphaned_sweeps failed")
        return resumed
    finally:
        try:
            conn.close()
        except sqlite3.Error as exc:
            # The run's outcome is already recorded; a failed close is logged.
            logger.warning("maintenance: closing a run's connection failed: %s", exc)
