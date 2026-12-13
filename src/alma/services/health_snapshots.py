"""Durable Health snapshots and their one refresh coordinator.

Health GET routes call only stored readers here. Corpus-wide assessors and
operation planning run in background refreshes: startup warm-up, periodic floor,
successful mutation debounce, explicit user refresh, and job-terminal debounce
all converge on the same coordinator.
"""

from __future__ import annotations

import contextlib
import logging
import sqlite3
import threading
import uuid
from datetime import datetime, timedelta
from functools import partial
from typing import Any

from alma.api.scheduler import BOOKKEEPING_OPERATION_PREFIXES, owns_job_thread
from alma.application import materialized_views as mv
from alma.core.time import machine_now, utcnow
from alma.services import health as health_service

logger = logging.getLogger(__name__)

HEALTH_OPERATIONS_VIEW_KEY = "health:operations"
#: The user's Refresh (one at a time; a second click joins the running one).
HEALTH_REFRESH_OPERATION_KEY = "materialize.health.snapshots"
#: An automatic or periodic rebuild. Its own key, so a user's Refresh asked for
#: during one is not handed that job: it rebuilds every view after it.
HEALTH_REBUILD_OPERATION_KEY = "materialize.health.rebuild"
HEALTH_REFRESH_JOB_ID = "health_snapshot_refresh"

# A refresh requested while one runs would be skipped by the scheduler with a
# "maximum instances" warning per request, and the state it wanted to see would
# wait for the periodic floor. It asks for one more run after this one instead.
# The same flag keeps the periodic floor and the debounced refresh (two job
# ids) from ever rebuilding at the same time.
_rebuild_state_lock = threading.Lock()
_rebuild_build_lock = threading.Lock()  # held for a whole rebuild
_rebuild_running = False
_rebuild_requested_again = False
_last_rebuild_finished_at: datetime | None = None

#: Smallest gap between two refreshes that a mutation or a job end asks for.
#: Every save, edit and finished job used to cost a full rebuild 2 s later
#: (task 100); now they coalesce into at most one per gap.
REFRESH_MIN_GAP_SECONDS = 60

_PURE_POST_PREFIXES = (
    "/api/v1/library/import/preflight/",
)
_PURE_POST_PATHS = frozenset(
    {
        "/api/v1/library/import/search/authors",
        "/api/v1/library/import/search/authors/top-works",
        "/api/v1/library/import/search/stream",
        "/api/v1/discovery/similar",
        "/api/v1/health/refresh",
    }
)


def mutation_may_change_health(method: str, path: str) -> bool:
    """Classify HTTP writes that can invalidate a Health snapshot.

    Several pure-read workflows use POST because their query is structured or
    multipart. Keep them out of the refresh coordinator; Activity-backed writes
    are refreshed again at their terminal status.
    """

    verb = str(method or "").upper()
    normalized = str(path or "").rstrip("/") or "/"
    if verb not in {"POST", "PUT", "PATCH", "DELETE"}:
        return False
    if verb == "POST" and (
        normalized in _PURE_POST_PATHS
        # `/seen` marks what the UI showed you (Feed visit, Discovery deck):
        # nothing Health counts.
        or normalized.endswith(("/estimate", "/preview", "/lookup", "/seen"))
        or any(normalized.startswith(prefix) for prefix in _PURE_POST_PREFIXES)
    ):
        return False
    return True


def _build_operations(conn: sqlite3.Connection) -> dict[str, Any]:
    from alma.services import maintenance

    return maintenance.list_operations(
        conn, health_payload=maintenance.planning_health_payload(conn)
    )


# Activity rows the plan's inputs exclude: a periodic run's envelope and Health's
# own refresh and views (task 113). They cannot change the plan, and counting
# them made every Health refresh leave Health stale for the next one.
_NOT_BOOKKEEPING = " AND ".join(
    f"COALESCE(operation_key, '') NOT LIKE '{prefix}%'" for prefix in BOOKKEEPING_OPERATION_PREFIXES
)


def _operations_fingerprint_extra(conn: sqlite3.Connection) -> str:
    """Inputs of the operations plan that no SQL aggregate can see.

    The maintenance registry's contract (ledger 104): a reclassified, relabelled
    or re-ordered task rebuilds the stored plan on the next read.
    """
    from alma.services import maintenance

    return maintenance.registry_contract_digest()


mv.register(
    mv.View(
        key=HEALTH_OPERATIONS_VIEW_KEY,
        fingerprint_sql=f"""
            SELECT
              'health-operations-v6',
              COALESCE((SELECT fingerprint FROM materialized_views
                        WHERE view_key = 'health:corpus'), ''),
              COALESCE((SELECT fingerprint FROM materialized_views
                        WHERE view_key = 'health:authors'), ''),
              (SELECT COUNT(*) FROM operation_status WHERE {_NOT_BOOKKEEPING}),
              (SELECT COALESCE(MAX(updated_at), '') FROM operation_status WHERE {_NOT_BOOKKEEPING}),
              COALESCE((
                SELECT GROUP_CONCAT(key || '=' || value, '|')
                FROM (
                  SELECT key, value FROM discovery_settings
                  WHERE key LIKE 'maintenance.%'
                     OR key IN ('background.idle_wait_minutes',
                                'background.reserved_api_calls',
                                'ai.provider', 'ai.local_model')
                  ORDER BY key
                )
              ), '')
        """,
        fingerprint_extra=_operations_fingerprint_extra,
        build_fn=_build_operations,
        operation_key="materialize.health.operations",
    )
)


def stored_envelope(conn: sqlite3.Connection, view_key: str) -> dict[str, Any]:
    """Read a durable view and overlay its coordinator's live refresh state.

    Health rebuilds its views through one coordinator, not their individual
    materialized-view jobs. The stored reader deliberately skips Activity scans;
    overlay the cheap coordinator signal even when an older payload exists.
    """

    stored = mv.get_stored(conn, view_key, include_rebuilding=False)
    if stored is not None:
        return {**stored, "rebuilding": refresh_in_flight()}
    return {
        "payload": {},
        "stale": True,
        "rebuilding": refresh_in_flight(),
        "computed_at": None,
        "fingerprint": "",
    }


def stored_payload(conn: sqlite3.Connection, view_key: str) -> dict[str, Any]:
    return dict(stored_envelope(conn, view_key).get("payload") or {})


def stored_planning_payload(conn: sqlite3.Connection) -> dict[str, Any]:
    """`maintenance.planning_health_payload` for a request: stored rows only."""

    from alma.services.maintenance import merge_health_payloads

    return merge_health_payloads(
        stored_payload(conn, health_service.HEALTH_CORPUS_VIEW_KEY),
        stored_payload(conn, health_service.HEALTH_AUTHORS_VIEW_KEY),
    )


def stored_operations(conn: sqlite3.Connection) -> dict[str, Any]:
    """Stored operation plan with cheap live budget/policy overlay.

    ``stale`` is true when no plan is stored or when the stored plan's
    fingerprint differs from the one today's inputs give (one fingerprint
    SELECT, no rebuild, no write): an old plan served during a rebuild says so.
    ``computed_at`` is when the stored plan was built, None without one.
    """

    from alma.core.http_sources import provider_remaining_credits
    from alma.core.network_policy import network_policy_status

    envelope = stored_envelope(conn, HEALTH_OPERATIONS_VIEW_KEY)
    payload = dict(envelope.get("payload") or {})
    from alma.services.maintenance import (
        REGISTRY,
        finalize_operation_plan,
        get_auto_repair_enabled,
        get_task_auto_enabled,
        get_task_auto_override,
    )

    operations = [dict(row) for row in (payload.get("operations") or [])]
    # The auto-repair switches change without a plan rebuild: read them live.
    for row in operations:
        task = REGISTRY.get(str(row.get("key") or ""))
        if task is not None:
            row["auto_enabled"] = get_task_auto_enabled(conn, task)
            row["auto_override"] = get_task_auto_override(conn, task)
    recommended = finalize_operation_plan(operations)
    budget = dict(payload.get("api_budget") or {})
    budget["openalex_credits_remaining"] = provider_remaining_credits("openalex")
    budget["network_policy"] = network_policy_status().to_wire()
    return {
        "generated_at": payload.get("generated_at"),
        "recommended_next": recommended,
        "stages": payload.get("stages") or [],
        "operations": operations,
        "auto_repair_enabled": get_auto_repair_enabled(conn),
        "api_budget": budget,
        "stale": not payload or not mv.is_current(conn, HEALTH_OPERATIONS_VIEW_KEY),
        "rebuilding": bool(envelope.get("rebuilding")),
        "computed_at": envelope.get("computed_at") or None,
    }


def refresh_in_flight() -> bool:
    try:
        from alma.api.scheduler import has_active_job_in_memory

        return has_active_job_in_memory(HEALTH_REFRESH_OPERATION_KEY) or has_active_job_in_memory(
            HEALTH_REBUILD_OPERATION_KEY
        )
    except Exception:
        return False


def rebuild_all(
    *, force: bool = False, trigger_source: str = "auto", record: bool = True
) -> dict[str, Any]:
    """Rebuild the snapshots, one rebuild at a time across every trigger.

    ``force`` rebuilds every view (the periodic floor, the user's Refresh);
    otherwise only views whose fingerprint moved are rebuilt (the refresh after
    a mutation or a job end). A call that arrives while another rebuild runs
    waits for it, then runs its own pass, which finds the views current and
    costs only the fingerprints. Two rebuilds never run at the same time
    (the periodic floor and the debounced refresh used to).

    Every rebuild shows in Activity while it runs: its own
    row (operation ``materialize.health.rebuild``, ``trigger_source`` auto for
    the debounced refresh, scheduler for the periodic floor), ``completed`` when
    a view was rebuilt, ``noop`` when every view was current (the newest
    ``noop`` rows are kept). ``record=False`` is for a caller that already owns
    the row (the user's Refresh).
    """
    global _rebuild_running, _rebuild_requested_again, _last_rebuild_finished_at

    with _rebuild_build_lock:
        with _rebuild_state_lock:
            _rebuild_running = True
        job_id = _start_rebuild_row(force=force, trigger_source=trigger_source) if record else None
        try:
            # The row's worker is this thread: a rebuild quiet for minutes stays
            # visibly running, never "orphaned" by the sweep.
            with owns_job_thread(job_id) if job_id else contextlib.nullcontext():
                result = _rebuild_snapshots(force=force)
        except Exception as exc:
            _finish_rebuild_row(job_id, error=exc)
            raise
        else:
            _finish_rebuild_row(job_id, result=result)
            return result
        finally:
            with _rebuild_state_lock:
                _rebuild_running = False
                _last_rebuild_finished_at = machine_now()
                run_again = _rebuild_requested_again
                _rebuild_requested_again = False
            if run_again:
                request_refresh()


def rebuild_all_forced() -> dict[str, Any]:
    """The periodic floor: rebuild every view, whatever the fingerprints say.

    A fingerprint cannot see every input of every count, so the floor bounds
    how stale Health can get (interval: ``background_cadence``)."""
    return rebuild_all(force=True, trigger_source="scheduler")


def _start_rebuild_row(*, force: bool, trigger_source: str) -> str | None:
    """Open the Activity row of one rebuild; logging never stops the rebuild."""
    try:
        from alma.api.scheduler import set_job_status

        job_id = f"health_snapshots_{uuid.uuid4().hex[:8]}"
        set_job_status(
            job_id,
            status="running",
            operation_key=HEALTH_REBUILD_OPERATION_KEY,
            trigger_source=trigger_source,
            started_at=utcnow().isoformat(),
            message="Rebuilding every Health snapshot" if force else "Rebuilding the Health snapshots whose inputs moved",
        )
        return job_id
    except Exception:
        logger.debug("Health rebuild row not written", exc_info=True)
        return None


def _finish_rebuild_row(
    job_id: str | None, *, result: dict[str, Any] | None = None, error: Exception | None = None
) -> None:
    """Close the row: completed (a view rebuilt), noop (all current), failed."""
    if job_id is None:
        return
    try:
        from alma.api.scheduler import prune_noop_rows, set_job_status

        if error is not None:
            set_job_status(
                job_id,
                status="failed",
                finished_at=utcnow().isoformat(),
                message="Health snapshot rebuild failed",
                error=f"{type(error).__name__}: {error}",
            )
            return
        rebuilt = list((result or {}).get("rebuilt") or [])
        set_job_status(
            job_id,
            status="completed" if rebuilt else "noop",
            finished_at=utcnow().isoformat(),
            message=(
                f"Health snapshots rebuilt: {', '.join(rebuilt)}"
                if rebuilt
                else "Health snapshots already current"
            ),
            result=result,
        )
        if not rebuilt:
            prune_noop_rows(HEALTH_REBUILD_OPERATION_KEY)
    except Exception:
        logger.debug("Health rebuild row not closed", exc_info=True)


def _rebuild_snapshots(*, force: bool) -> dict[str, Any]:
    """Rebuild corpus → authors → operation plan in dependency order.

    Reads only until each view's build is done; ``mv.rebuild`` writes the
    payload in its own short write unit afterwards.
    """

    from alma.api.deps import open_db_connection

    conn = open_db_connection()
    try:
        rebuilt: list[str] = []
        payloads: dict[str, dict[str, Any]] = {}
        for view_key in (
            health_service.HEALTH_CORPUS_VIEW_KEY,
            health_service.HEALTH_AUTHORS_VIEW_KEY,
            HEALTH_OPERATIONS_VIEW_KEY,
        ):
            if force or not mv.is_current(conn, view_key):
                payloads[view_key] = mv.rebuild(conn, view_key)
                rebuilt.append(view_key)
            else:
                payloads[view_key] = stored_payload(conn, view_key)
        return {
            "rebuilt": rebuilt,
            "corpus_dimensions": len(payloads[health_service.HEALTH_CORPUS_VIEW_KEY].get("dimensions") or []),
            "author_dimensions": len(payloads[health_service.HEALTH_AUTHORS_VIEW_KEY].get("dimensions") or []),
            "operations": len(payloads[HEALTH_OPERATIONS_VIEW_KEY].get("operations") or []),
        }
    finally:
        conn.close()


def request_refresh(*, delay_seconds: int = 2) -> None:
    """Coalesce a non-Activity refresh after relevant state changes.

    At most one refresh is pending at a time, and one asked for after a delay
    (a mutation, a job end) runs no sooner than ``REFRESH_MIN_GAP_SECONDS``
    after the previous one finished: a burst of saves or finished jobs costs
    one fingerprint-gated refresh, not one each. ``delay_seconds=0`` (startup)
    runs at once.
    """
    global _rebuild_requested_again

    with _rebuild_state_lock:
        if _rebuild_running:
            _rebuild_requested_again = True
            return
        last_finished = _last_rebuild_finished_at
    try:
        from apscheduler.triggers.date import DateTrigger

        from alma.api.scheduler import get_running_scheduler

        scheduler = get_running_scheduler()
        if scheduler is None:
            return
        if scheduler.get_job(HEALTH_REFRESH_JOB_ID) is not None:
            return  # one is already pending; it will see this change too
        run_at = machine_now() + timedelta(seconds=max(0, int(delay_seconds)))
        # The gap coalesces bursts of mutations and job ends (delay > 0). A
        # refresh asked for now (startup warm-up, delay 0) does not wait.
        if last_finished is not None and delay_seconds > 0:
            run_at = max(run_at, last_finished + timedelta(seconds=REFRESH_MIN_GAP_SECONDS))
        scheduler.add_job(
            rebuild_all,
            trigger=DateTrigger(run_date=run_at),
            id=HEALTH_REFRESH_JOB_ID,
            name="Refresh Health snapshots",
            replace_existing=True,
            coalesce=True,
            max_instances=1,
        )
    except Exception:
        logger.debug("Health snapshot refresh debounce unavailable", exc_info=True)


def schedule_manual_refresh() -> dict[str, Any]:
    """Queue user-visible refresh and return scheduler Activity envelope."""

    from alma.api.scheduler import activity_envelope, set_job_status
    from alma.core.job_envelope import start_or_join

    def _runner(job_id: str) -> None:
        try:
            set_job_status(
                job_id,
                status="running",
                message="Assessing corpus and maintenance plan",
            )
            # The user asked: rebuild every view, not only the moved ones.
            result = rebuild_all(force=True, trigger_source="user", record=False)
            set_job_status(
                job_id,
                status="completed",
                finished_at=utcnow().isoformat(),
                message="Health snapshots refreshed",
                result=result,
            )
        except Exception as exc:
            set_job_status(
                job_id,
                status="failed",
                finished_at=utcnow().isoformat(),
                message="Health refresh failed",
                error=f"{type(exc).__name__}: {exc}",
            )

    # Find and publish are one step: of two refreshes at once, one starts the
    # job and the other joins it.
    job_id, joined = start_or_join(
        operation_key=HEALTH_REFRESH_OPERATION_KEY,
        job_id_prefix="health_refresh",
        trigger_source="user",
        queued_message="Refreshing Health snapshots",
        runner_factory=lambda jid: partial(_runner, jid),
        extra_status_fields={"started_at": utcnow().isoformat()},
    )
    if job_id is None:
        raise RuntimeError("Scheduler unavailable; the Health refresh was not queued")
    if joined:
        return activity_envelope(
            job_id,
            status="already_running",
            operation_key=HEALTH_REFRESH_OPERATION_KEY,
            message="Health assessment already refreshing",
        )
    return activity_envelope(
        job_id,
        status="queued",
        operation_key=HEALTH_REFRESH_OPERATION_KEY,
        message="Health assessment queued",
    )
