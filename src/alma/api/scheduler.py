"""Background scheduler: the periodic jobs and the lifecycle every job reports through.

Uses APScheduler's BackgroundScheduler to run jobs in background threads. Every
periodic job is registered in :func:`setup_scheduler`.

Work the CLOCK starts and that spends an external provider's quota is admitted
by ONE gate, :func:`scheduled_network_refusal`: the profile must allow
unattended network work (``core.network_policy.unattended_network_enabled``),
outbound access must be on, and the provider must still hold the user's reserve.
Runners declare it with :func:`scheduled_network_job`; dispatcher ticks that
mix network and local work ask the gate per branch. The reserve then stays BOUND
for the length of the run (``core.provider_quota.background_reserve``), so the
run stops at it mid-flight too, not only at admission.

There is no nightly author refresh any more (task 85). It walked every author
row with one OpenAlex call each, re-searched unresolved identities every night,
and burned the shared daily quota. New works from followed authors belong to the
Feed's author monitors (``application.feed.refresh_feed_inbox``, batched).

Environment variables
---------------------
SCHEDULER_ENABLED           -- set to "false" to disable scheduler (default: true)
ALMA_UNATTENDED_NETWORK     -- may the scheduler start network work on its own
                               (default: on for the prod profile, off otherwise)
ALMA_AUTHOR_SUGGESTION_REFRESH_INTERVAL_HOURS
                            -- idle-gated suggestion-cache cadence (default: 6)
"""

import base64
import collections
import contextlib
import contextvars
import functools
import json
import logging
import os
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from weakref import WeakValueDictionary

from apscheduler.jobstores.base import JobLookupError
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.date import DateTrigger
from apscheduler.triggers.interval import IntervalTrigger

from alma.core.concurrency import enter_job_fanout
from alma.core.db_write import save_stray_write, write_section
from alma.core.operations.batch_outcome import settle_batch_fields
from alma.core.redaction import redact_sensitive_data, redact_sensitive_text
from alma.core.sql_helpers import is_missing_table
from alma.core.time import machine_now, utcnow
from alma.core.utils import json_dumps_safe

logger = logging.getLogger(__name__)

_admission_registry_lock = threading.Lock()
_admission_locks: WeakValueDictionary = WeakValueDictionary()


@contextmanager
def job_admission(operation_key: str) -> Iterator[None]:
    """Serialize active lookup plus reservation for one operation in this process.

    No build or scheduler submission belongs inside this section. Different
    keys remain independent, and unused locks disappear from the registry.
    Acquire before any writer gate to keep lock ordering consistent.
    """
    from alma.core.db_write import gate_held_by_current_thread

    if gate_held_by_current_thread():
        raise RuntimeError("Job admission must run after releasing the writer gate")
    with _admission_registry_lock:
        lock = _admission_locks.get(operation_key)
        if lock is None:
            lock = threading.Lock()
            _admission_locks[operation_key] = lock
    with lock:
        yield

# ---------------------------------------------------------------------------
# Module-level state
# ---------------------------------------------------------------------------

_scheduler: BackgroundScheduler | None = None
_scheduler_start_error: str | None = None
_job_meta: dict[str, dict] = {}
_job_status: dict[str, dict] = {}
_job_logs: dict[str, collections.deque[dict]] = {}
# Maps job_id -> threading.get_ident() of the worker currently running it.
# Populated by `_register_running_thread` at the top of `_wrapped` and cleared
# in the matching `finally`. Used by `kill_job_thread` to inject JobCancelled
# straight into the thread instead of waiting for a cooperative checkpoint.
_job_threads: dict[str, int] = {}
_job_lock = threading.RLock()
_ACTIVITY_STATUS_LIMIT = 2000
_ACTIVE_STATUSES = {"queued", "scheduled", "running", "cancelling"}
_TERMINAL_STATUSES = {"completed", "failed", "cancelled"}
_ORPHAN_REAP_MESSAGE = "Orphaned across process restart; auto-cancelled"
# How often the reap sweep re-runs after startup. Short enough that a ghost row
# clears while the user is still looking at it, long enough to stay clear of the
# 300 s staleness threshold that protects a genuinely in-flight job.
_ORPHAN_REAP_INTERVAL_MINUTES = 5
_ORPHAN_REAP_ERROR = (
    "Backend process restarted or exited while this job was running; "
    "ALMa marked the abandoned worker as cancelled on the next startup. "
    "This is not a job-level exception. Check backend process logs around "
    "the finish time for the restart, reload, crash, or container-stop cause."
)


class JobCancelledError(Exception):
    """Raised at a cooperative Activity checkpoint after user cancellation."""


# Backward-compatible public name used by existing plugins and tests.
JobCancelled = JobCancelledError


def _register_running_thread(job_id: str) -> None:
    """Record the calling thread as the executor of `job_id`."""
    if not job_id:
        return
    with _job_lock:
        _job_threads[job_id] = threading.get_ident()


def _unregister_running_thread(job_id: str) -> None:
    """Forget the executor thread for `job_id` once the run finishes."""
    if not job_id:
        return
    with _job_lock:
        _job_threads.pop(job_id, None)


@contextlib.contextmanager
def owns_job_thread(job_id: str):
    """Mark the calling thread as the worker of ``job_id`` for the duration of the block.

    `schedule_immediate` does this for the jobs it runs. Anything else that keeps
    an Activity row ``running`` on its own thread (a periodic run's envelope, a
    Health rebuild) must too: without it the orphan sweep and the in-flight
    checks see a row whose worker is quietly busy for over 300 s as ownerless,
    and close it while the work goes on (Codex review of ledger 113).

    The block is also the job's scope in the outgoing-call ledger: every
    request the thread sends meanwhile is logged under ``job_id``
    (``core.call_log.job_scope``).
    """
    from alma.core.call_log import job_scope

    _register_running_thread(job_id)
    try:
        with job_scope(job_id):
            yield
    finally:
        _unregister_running_thread(job_id)


def has_running_thread(job_id: str) -> bool:
    """True when a worker thread in THIS process is executing ``job_id``.

    `schedule_immediate` is in-process only, so a job with no entry here has
    no code advancing it: either its worker already exited without writing a
    terminal status, or the process that owned it died (uvicorn ``--reload``
    restart, crash, container stop). Cancel/stop use this to finalize such a
    row instead of parking it at ``cancelling`` forever — see
    `routes/activity.py`.
    """
    if not job_id:
        return False
    with _job_lock:
        return job_id in _job_threads


def _pid_runs_marker(pid: int, marker: str) -> bool:
    """True when OS process ``pid`` is alive AND its command line carries ``marker``.

    The command-line check is what makes this safe against PID reuse: a recycled
    pid belonging to some unrelated process must never be mistaken for a live
    ALMa worker. When ``/proc`` is unavailable we deliberately answer False —
    "cannot prove it is alive" keeps the orphan sweep's existing behaviour
    instead of leaking rows that would then be stuck forever.
    """
    if pid <= 0 or not marker:
        return False
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as fh:
            cmdline = fh.read().decode("utf-8", "replace")
    except (OSError, ValueError):
        return False
    return marker in cmdline


def worker_process_alive(status: dict) -> bool:
    """True when the status row names a child process that is still working.

    Long graph builds execute in a detached child process
    (`alma.application.graph_process`), which records ``worker_pid`` /
    ``worker_marker`` on its Activity row. The child outlives an API restart, so
    "no worker thread in this process" is NOT evidence that the job is dead.
    """
    try:
        pid = int(status.get("worker_pid"))
    except (TypeError, ValueError):
        return False
    return _pid_runs_marker(pid, str(status.get("worker_marker") or ""))


def _start_clock_id(job_id: str) -> str:
    """The scheduler id of the clock `run_job_later` books for ``job_id``."""
    return f"{job_id}__resume"


def has_pending_start_clock(job_id: str) -> bool:
    """True when THIS process's scheduler holds a start clock for ``job_id``.

    `run_job_later` books that clock for a job that must wait: a retry on a
    provider's clock, a paused run's resume. Until it fires the job has no
    thread and writes nothing, yet it will run. The clock lives in memory, so
    after a restart the answer is False and the row is a real orphan.
    """
    # Read the scheduler this process already has; never start one for a lookup.
    if not job_id or _scheduler is None:
        return False
    try:
        return _scheduler.get_job(_start_clock_id(job_id)) is not None
    except Exception as exc:
        logger.debug("Start-clock lookup failed for %s: %s", job_id, exc)
        return False


def job_worker_is_alive(status: dict) -> bool:
    """Is SOMETHING still advancing this job: a thread, a child process or a start clock?

    The single predicate for "quiet, but not dead": the orphan sweep consults it
    before closing a row and `find_active_job` before calling a row gone.
    `has_running_thread` covers ordinary in-process runners,
    `worker_process_alive` covers process-isolated graph builds (including ones
    adopted across a restart), `has_pending_start_clock` covers a job booked to
    start later (118 defect 37: the sweep cancelled every booked retry while it
    waited for its 10-minute clock).
    """
    job_id = str(status.get("job_id") or "")
    return has_running_thread(job_id) or worker_process_alive(status) or has_pending_start_clock(job_id)


def kill_job_thread(job_id: str) -> bool:
    """Inject ``JobCancelled`` into the thread running ``job_id``.

    This is the hard-kill backstop for the cooperative cancellation path.
    APScheduler runs jobs in Python threads, so we cannot ``SIGKILL`` them;
    the closest equivalent is ``PyThreadState_SetAsyncExc``, which raises
    the given exception in the target thread at the next Python bytecode
    boundary. Threads stuck in C-level blocking I/O (sockets without a
    timeout, blocking C extensions) will still only react when control
    returns to Python — but for any pure-Python loop or checkpoint-aware
    runner, this turns "cancelling" into an effectively immediate kill.

    Returns True if the exception was scheduled successfully.
    """
    import ctypes

    with _job_lock:
        thread_ident = _job_threads.get(job_id)
    if thread_ident is None:
        return False
    try:
        res = ctypes.pythonapi.PyThreadState_SetAsyncExc(
            ctypes.c_ulong(thread_ident),
            ctypes.py_object(JobCancelled),
        )
    except Exception as exc:
        logger.warning("kill_job_thread: ctypes call failed for %s: %s", job_id, exc)
        return False
    if res == 0:
        # The thread has already exited; nothing to do.
        with _job_lock:
            _job_threads.pop(job_id, None)
        return False
    if res > 1:
        # If more than one thread was hit, the docs say to immediately
        # clear the async exc to avoid leaving threads in an
        # inconsistent state. We treat this as a failure.
        ctypes.pythonapi.PyThreadState_SetAsyncExc(
            ctypes.c_ulong(thread_ident), ctypes.c_void_p(None)
        )
        logger.warning(
            "kill_job_thread: PyThreadState_SetAsyncExc affected %d threads for %s",
            res,
            job_id,
        )
        return False
    logger.info(
        "kill_job_thread: injected JobCancelled into thread %s for job %s",
        thread_ident,
        job_id,
    )
    return True


def _activity_conn() -> sqlite3.Connection:
    """Open a connection to the unified DB for durable activity persistence."""
    from alma.config import get_db_path
    from alma.core.sqlite_config import SQLITE_CONNECT_TIMEOUT_S, apply_busy_timeout

    # Activity status/log writes are lightweight but must not vanish under
    # write contention: a 250ms timeout (the original value) dropped job-status
    # rows whenever a foreground transaction held the writer, leaving stuck
    # "in progress" pills AND emitting "database is locked" log noise. The
    # replacement 5 s was the same bug with a longer fuse — it still expired,
    # and still dropped the row (measured 2026-07-26: 5 s per Activity write
    # behind an ungated open transaction). Intra-process contention is now
    # handled by the writer gate in `_run_activity_write`, so this timeout is
    # only the cross-process belt and takes the one canonical value.
    conn = sqlite3.connect(
        str(get_db_path()), check_same_thread=False, timeout=SQLITE_CONNECT_TIMEOUT_S
    )
    conn.row_factory = sqlite3.Row
    apply_busy_timeout(conn)
    # BEGIN IMMEDIATE for every Activity WRITE (task-29 §8.2 "Activity writes
    # bypass the writer gate"). Activity status/log persistence used the default
    # DEFERRED transaction: under WAL a DEFERRED txn starts as a reader and, if
    # another connection already holds the write lock, FAILS the upgrade
    # instantly with "database is locked" instead of waiting — which dropped
    # status/log rows under a write burst (the "only 1 of 8 simultaneous actions
    # logged" symptom). IMMEDIATE acquires the write lock up front, so concurrent
    # Activity + foreground writers serialize via busy_timeout (5 s) rather than
    # racing the upgrade. Read paths through this connection are unaffected:
    # sqlite3 only emits an implicit BEGIN before DML, never before SELECT, so a
    # read-only use never takes the write lock.
    conn.isolation_level = "IMMEDIATE"
    return conn


# An Activity write that already holds the writer gate should be sub-millisecond.
# Anything past this means an ungated connection holds the write lock.
_ACTIVITY_WRITE_STALL_S = 0.5


def _run_activity_write(unit: Callable[[sqlite3.Connection], None], *, label: str) -> None:
    """Run one Activity (`operation_status` / `operation_logs`) write under the
    process writer gate.

    Activity writes deliberately bypassed the gate (task-29 §8.2) and relied on
    ``BEGIN IMMEDIATE`` + ``busy_timeout`` to serialize against the rest of the
    app. That is a busy-poll, not a queue, and it has two failure modes the
    owner's "the database should NEVER be locked" requirement rules out:

    * another thread holds the write lock for longer than ``busy_timeout`` →
      the row is dropped and only a DEBUG line records it;
    * **this** thread holds it (we are inside a write unit) → the lock can
      never be released in time, so the wait is guaranteed to be wasted.

    :func:`alma.core.db_write.run_gated_or_deferred` fixes both: the wait
    becomes a cooperative queue bounded by the actual holder, and the
    self-hold case defers to just after the holder's commit instead of
    deadlocking against itself.

    Failures are still swallowed — an audit line must never fail a user action
    — but at WARNING, not DEBUG. A lost Activity row is a defect to be seen
    (CLAUDE.md: "no silent failures"), and after this change it should not
    happen at all.
    """
    from alma.core.db_write import run_gated_or_deferred

    def _write() -> None:
        started = time.monotonic()
        try:
            conn = _activity_conn()
            try:
                unit(conn)
                conn.commit()
            finally:
                conn.close()
        except Exception:
            logger.warning("Activity write dropped (%s)", label, exc_info=True)
            return
        # The gate already serialized us against every writer that respects it,
        # and the gate's own wait is logged separately. So a slow write here
        # means the lock is held by a connection OUTSIDE the gate — the residual
        # form of the hazard in `run_after_gate_release`: some caller on this
        # process has an open, ungated transaction. There is no way to detect
        # the offending connection from here (sqlite3.Connection is not
        # weak-referenceable, so a registry would leak), so surface the symptom
        # loudly instead of letting it read as mystery latency.
        elapsed = time.monotonic() - started
        if elapsed > _ACTIVITY_WRITE_STALL_S:
            logger.warning(
                "Activity write (%s) took %.0fms despite holding the writer gate — "
                "another connection is holding the SQLite write lock outside the "
                "gate. See tasks/lessons.md → 'The write-lock hazard is the OPEN "
                "TRANSACTION, not the gate'.",
                label,
                elapsed * 1000,
            )

    run_gated_or_deferred(_write, label=f"activity:{label}")


def _parse_activity_time(value: object) -> datetime | None:
    """Parse an Activity timestamp to naive UTC.

    ALMa stores every `operation_status` / `operation_logs` timestamp as
    naive UTC via `utcnow().isoformat()`.  This helper accepts
    naive-UTC, tz-aware (including trailing `Z`), and legacy
    `YYYY-MM-DD HH:MM:SS` strings, and always returns naive UTC so
    comparisons against `utcnow()` are meaningful regardless
    of the dev machine's local timezone.  The pre-2026-04-25 code
    stripped `tzinfo` after converting to local time, producing a
    2-hour offset on timezone-aware inputs and a silent mismatch
    whenever a naive-UTC string was compared to `datetime.now()`.
    """
    if not value:
        return None
    text = str(value).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = f"{text[:-1]}+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        try:
            parsed = datetime.strptime(text, "%Y-%m-%d %H:%M:%S")
        except ValueError:
            return None
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    return parsed


def _is_stale_active_status(status: dict, stale_after_seconds: int = 300) -> bool:
    if str(status.get("status") or "").lower() not in _ACTIVE_STATUSES:
        return False
    stamp = _parse_activity_time(status.get("updated_at")) or _parse_activity_time(
        status.get("started_at")
    )
    if stamp is None:
        return True
    # Stored stamps are naive UTC (see `_parse_activity_time`); compare
    # against naive UTC wall-clock so the 300 s stale threshold is
    # meaningful regardless of local timezone.
    return utcnow() - stamp > timedelta(seconds=max(1, int(stale_after_seconds)))


def _is_abandoned(status: dict, stale_after_seconds: int = 300) -> bool:
    """An active-looking row that nothing is advancing: quiet too long AND no worker or clock behind it.

    A quiet job is not a dead job. Long CPU-bound work (a corpus layout fit) can
    run for many minutes between status writes, and a booked retry writes
    nothing until its clock fires. Closing such a row cancels it AND frees its
    operation_key, so the next caller starts a duplicate: the 5-minute rebuild
    loop on the corpus author network (2026-07-25/26) and the cancelled retries
    of 118 defect 37. Needs ``status["job_id"]``.
    """
    return _is_stale_active_status(status, stale_after_seconds) and not job_worker_is_alive(status)


def _persist_job_status(job_id: str, status: dict) -> None:
    """Persist one job status row into operation_status."""
    known = {
        "job_id",
        "status",
        "message",
        "error",
        "started_at",
        "finished_at",
        "updated_at",
        "processed",
        "total",
        "current_author",
        "operation_key",
        "trigger_source",
        "cancel_requested",
        "result",
    }
    result_json = json_dumps_safe(status.get("result")) if "result" in status else None
    metadata = {k: v for k, v in status.items() if k not in known}
    metadata_json = json_dumps_safe(metadata) if metadata else None
    cancel_requested = 1 if status.get("cancel_requested") else 0

    def _write(conn: sqlite3.Connection) -> None:
        conn.execute(
            """
            INSERT INTO operation_status (
                job_id, status, message, error, started_at, finished_at, updated_at,
                processed, total, current_author, operation_key, trigger_source,
                cancel_requested, result_json, metadata_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(job_id) DO UPDATE SET
                status = excluded.status,
                message = excluded.message,
                error = excluded.error,
                started_at = COALESCE(operation_status.started_at, excluded.started_at),
                finished_at = excluded.finished_at,
                updated_at = excluded.updated_at,
                processed = excluded.processed,
                total = excluded.total,
                current_author = excluded.current_author,
                operation_key = COALESCE(excluded.operation_key, operation_status.operation_key),
                trigger_source = COALESCE(excluded.trigger_source, operation_status.trigger_source),
                cancel_requested = excluded.cancel_requested,
                result_json = excluded.result_json,
                metadata_json = excluded.metadata_json
            """,
            (
                job_id,
                str(status.get("status") or ""),
                status.get("message"),
                status.get("error"),
                status.get("started_at"),
                status.get("finished_at"),
                status.get("updated_at") or utcnow().isoformat(),
                status.get("processed"),
                status.get("total"),
                status.get("current_author"),
                status.get("operation_key"),
                status.get("trigger_source"),
                cancel_requested,
                result_json,
                metadata_json,
            ),
        )

    _run_activity_write(_write, label=f"operation_status {job_id}")


def _persist_job_log(entry: dict) -> None:
    """Persist one operation log row into operation_logs.

    The same write also refreshes the job's ``updated_at``. The orphan sweep
    reads that column as a liveness signal, so a runner that reports progress
    only through logs (every graph phase, every sweep batch) must not look
    frozen to it. One extra UPDATE inside a write we were already doing.
    """
    job_id = str(entry.get("job_id") or "")
    stamp = entry.get("timestamp") or utcnow().isoformat()

    def _write(conn: sqlite3.Connection) -> None:
        conn.execute(
            """
            INSERT INTO operation_logs (job_id, timestamp, level, step, message, data_json)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                job_id,
                stamp,
                entry.get("level") or "INFO",
                entry.get("step"),
                entry.get("message") or "",
                json_dumps_safe(entry.get("data") or {}),
            ),
        )
        _touch_active_status(conn, job_id, stamp)

    _run_activity_write(_write, label=f"operation_logs {entry.get('job_id')}")


def _touch_active_status(conn: sqlite3.Connection, job_id: str, stamp: str) -> None:
    """Refresh ``updated_at`` for an ACTIVE job row, on the caller's connection.

    Terminal rows are left alone: a completed job's timestamps are history.
    """
    if not job_id:
        return
    placeholders = ",".join("?" for _ in _ACTIVE_STATUSES)
    conn.execute(
        f"UPDATE operation_status SET updated_at = ? "
        f"WHERE job_id = ? AND status IN ({placeholders})",
        (stamp, job_id, *sorted(_ACTIVE_STATUSES)),
    )


def _row_to_status(row: sqlite3.Row) -> dict:
    out = {
        "job_id": row["job_id"],
        "status": row["status"],
        "message": row["message"],
        "error": row["error"],
        "started_at": row["started_at"],
        "finished_at": row["finished_at"],
        "updated_at": row["updated_at"],
        "processed": row["processed"],
        "total": row["total"],
        "current_author": row["current_author"],
        "operation_key": row["operation_key"],
        "trigger_source": row["trigger_source"],
        "cancel_requested": bool(row["cancel_requested"]),
    }
    result_json = row["result_json"]
    if result_json:
        try:
            out["result"] = json.loads(result_json)
        except ValueError:
            # A result that is not JSON is shown as the text it is.
            out["result"] = result_json
    meta_json = row["metadata_json"]
    if meta_json:
        try:
            meta = json.loads(meta_json)
            if isinstance(meta, dict):
                out.update(meta)
        except ValueError:
            # Metadata that is not JSON adds no fields; the row itself stands.
            logger.warning("Job %s has metadata that is not JSON; shown without it", out.get("job_id"))
    return redact_sensitive_data(out)


def _status_sort_key(st: dict) -> tuple[str, str]:
    return (str(st.get("updated_at") or ""), str(st.get("job_id") or ""))


def _encode_status_cursor(updated_at: str, job_id: str) -> str:
    raw = f"{updated_at}|{job_id}".encode()
    return base64.urlsafe_b64encode(raw).decode("ascii")


def _decode_status_cursor(cursor: str | None) -> tuple[str, str] | None:
    if not cursor:
        return None
    try:
        raw = base64.urlsafe_b64decode(cursor.encode("ascii")).decode("utf-8")
        updated_at, job_id = raw.split("|", 1)
        return (updated_at, job_id)
    except ValueError:
        # A cursor ALMa did not write (bad base64, text or shape): first page.
        logger.warning("Activity cursor %r is not valid; starting from the first page", cursor)
        return None


def _encode_log_cursor(log_id: int) -> str:
    raw = str(int(log_id)).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii")


def _decode_log_cursor(cursor: str | None) -> int | None:
    if not cursor:
        return None
    try:
        raw = base64.urlsafe_b64decode(cursor.encode("ascii")).decode("utf-8")
        return int(raw.strip())
    except ValueError:
        # A cursor ALMa did not write (bad base64, text or number): first page.
        logger.warning("Log cursor %r is not valid; starting from the first page", cursor)
        return None


def get_job_trigger_source(job_id: str) -> str | None:
    """Return the recorded ``trigger_source`` for ``job_id``, if any.

    Used by chain coordinators to decide whether to auto-queue the
    next stage. A value of ``"user"`` means the job was kicked off by
    a manual Settings click; the per-button contract there is "do
    exactly what the label says," so callers should NOT auto-chain on
    that source. ``"auto:..."`` and ``"scheduler"`` are unattended
    triggers where chaining is the expected continuation.
    """
    if not job_id:
        return None
    with _job_lock:
        cached = _job_status.get(job_id)
        if cached and cached.get("trigger_source"):
            return str(cached.get("trigger_source"))
    row = _load_job_status_from_db(job_id)
    if row and row.get("trigger_source"):
        return str(row.get("trigger_source"))
    return None


def _load_job_status_from_db(job_id: str) -> dict | None:
    """The stored status of one job, or None when it has none.

    A read that fails raises: answering None would turn a broken read into
    "no such job" (a 404 in Activity). Only a database without the Activity
    table has no stored row.
    """

    from alma.core.sql_helpers import table_exists

    conn = _activity_conn()
    try:
        if not table_exists(conn, "operation_status"):
            return None
        row = conn.execute(
            "SELECT * FROM operation_status WHERE job_id = ?",
            (job_id,),
        ).fetchone()
        if not row:
            return None
        return _row_to_status(row)
    finally:
        conn.close()


def _load_statuses_from_db(
    limit: int = _ACTIVITY_STATUS_LIMIT,
    *,
    status: str | None = None,
    trigger_source: str | None = None,
    since: str | None = None,
    before: tuple[str, str] | None = None,
) -> list[dict]:
    """The newest ``limit`` stored statuses matching the filters, newest first.

    Filters, the page cursor (``before`` = ``(updated_at, job_id)``) and the
    limit run in SQL on ``idx_operation_status_updated``. Every Activity poll
    (every 12 s on every page) used to load and decode 2,000 rows to return
    one page: 0.27 s on a laptop, seconds on a Pi (task 100).
    """
    where: list[str] = []
    params: list[object] = []
    if status:
        where.append("lower(status) = ?")
        params.append(status.strip().lower())
    if trigger_source:
        where.append("lower(trigger_source) = ?")
        params.append(trigger_source.strip().lower())
    if since:
        # Operand order keeps the string from reading as an UPDATE to the
        # static writer guard (test_write_gate_open_txn).
        where.append("? <= updated_at")
        params.append(since.strip())
    if before:
        where.append("(updated_at < ? OR (updated_at = ? AND job_id < ?))")
        params.extend([before[0], before[0], before[1]])
    clause = f"WHERE {' AND '.join(where)} " if where else ""
    # A failed read raises (Activity must not show a shorter list as complete);
    # only a database without the Activity table has no stored rows.
    from alma.core.sql_helpers import table_exists

    conn = _activity_conn()
    try:
        if not table_exists(conn, "operation_status"):
            return []
        rows = conn.execute(
            f"SELECT * FROM operation_status {clause}"
            "ORDER BY updated_at DESC, job_id DESC LIMIT ?",
            (*params, max(1, limit)),
        ).fetchall()
        return [_row_to_status(r) for r in rows]
    finally:
        conn.close()


def _load_active_statuses_from_db(operation_key: str) -> list[dict]:
    """Active rows of one operation key, read through its index.

    `find_active_job` runs once per scheduled job, and it used to load and
    redact the 2,000 latest Activity rows to find these: 0.35 s of CPU a call.
    """
    placeholders = ",".join("?" for _ in _ACTIVE_STATUSES)
    try:
        conn = _activity_conn()
        try:
            rows = conn.execute(
                "SELECT * FROM operation_status "
                f"WHERE operation_key = ? AND status IN ({placeholders})",
                (operation_key, *sorted(_ACTIVE_STATUSES)),
            ).fetchall()
            return [_row_to_status(r) for r in rows]
        finally:
            conn.close()
    except sqlite3.OperationalError as exc:
        # No Activity table yet means no active job; a locked or broken store
        # raises, so admission never reads it as "nothing running".
        if not is_missing_table(exc):
            raise
        return []


def _load_job_logs_from_db(job_id: str, limit: int = 100) -> list[dict]:
    try:
        conn = _activity_conn()
        try:
            rows = conn.execute(
                """
                SELECT job_id, timestamp, level, step, message, data_json
                FROM operation_logs
                WHERE job_id = ?
                ORDER BY id DESC
                LIMIT ?
                """,
                (job_id, max(1, min(limit, 500))),
            ).fetchall()
            out: list[dict] = []
            for r in reversed(rows):
                data = {}
                if r["data_json"]:
                    try:
                        parsed = json.loads(r["data_json"])
                        if isinstance(parsed, dict):
                            data = parsed
                    except ValueError:
                        logger.warning(
                            "Log row of %s has unreadable data_json; shown without data",
                            r["job_id"],
                        )
                out.append(
                    {
                        "job_id": r["job_id"],
                        "timestamp": r["timestamp"],
                        "level": r["level"],
                        "step": r["step"],
                        "message": redact_sensitive_text(r["message"] or ""),
                        "data": redact_sensitive_data(data),
                    }
                )
            return out
        finally:
            conn.close()
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
        return []


def _load_job_logs_page_from_db(
    job_id: str,
    *,
    limit: int = 100,
    before_id: int | None = None,
) -> tuple[list[dict], str | None, bool] | None:
    safe_limit = max(1, min(limit, 500))
    try:
        conn = _activity_conn()
        try:
            if before_id:
                rows = conn.execute(
                    """
                    SELECT id, job_id, timestamp, level, step, message, data_json
                    FROM operation_logs
                    WHERE job_id = ? AND id < ?
                    ORDER BY id DESC
                    LIMIT ?
                    """,
                    (job_id, int(before_id), safe_limit + 1),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT id, job_id, timestamp, level, step, message, data_json
                    FROM operation_logs
                    WHERE job_id = ?
                    ORDER BY id DESC
                    LIMIT ?
                    """,
                    (job_id, safe_limit + 1),
                ).fetchall()
            if not rows:
                return ([], None, False)

            has_more = len(rows) > safe_limit
            page_rows = rows[:safe_limit]
            next_cursor = _encode_log_cursor(int(page_rows[-1]["id"])) if has_more else None

            out: list[dict] = []
            for r in reversed(page_rows):
                data = {}
                if r["data_json"]:
                    try:
                        parsed = json.loads(r["data_json"])
                        if isinstance(parsed, dict):
                            data = parsed
                    except ValueError:
                        logger.warning(
                            "Log row of %s has unreadable data_json; shown without data",
                            r["job_id"],
                        )
                out.append(
                    {
                        "job_id": r["job_id"],
                        "timestamp": r["timestamp"],
                        "level": r["level"],
                        "step": r["step"],
                        "message": redact_sensitive_text(r["message"] or ""),
                        "data": redact_sensitive_data(data),
                    }
                )
            return (out, next_cursor, has_more)
        finally:
            conn.close()
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
        return None


def _dismiss_job_from_db(job_id: str) -> bool:
    deleted = False

    def _write(conn: sqlite3.Connection) -> None:
        nonlocal deleted
        c1 = conn.execute("DELETE FROM operation_status WHERE job_id = ?", (job_id,))
        c2 = conn.execute("DELETE FROM operation_logs WHERE job_id = ?", (job_id,))
        deleted = (c1.rowcount or 0) > 0 or (c2.rowcount or 0) > 0

    # Dismiss is a foreground user action, never called from inside a write
    # unit, so `_run_activity_write` runs it inline under the gate and
    # `deleted` is set by the time we read it.
    _run_activity_write(_write, label=f"dismiss {job_id}")
    return deleted


# ---------------------------------------------------------------------------
# Environment configuration helpers
# ---------------------------------------------------------------------------


def _scheduler_enabled() -> bool:
    return os.getenv("SCHEDULER_ENABLED", "true").lower() not in ("false", "0", "no")


def _read_schedule_settings() -> dict[str, str]:
    """The Discovery settings, read on a connection of its own.

    A failed read raises: the scheduler start reports it instead of
    registering the auto-refresh jobs from defaults the user may have changed.
    """
    from alma.api.deps import open_db_connection
    from alma.discovery.defaults import read_discovery_settings

    conn = open_db_connection()
    try:
        return read_discovery_settings(conn)
    finally:
        conn.close()


def _discovery_schedule_interval_hours(key: str) -> int:
    """A schedule interval (hours), as stored or its default, within its bounds."""
    from alma.discovery.defaults import bounded_int

    return bounded_int(_read_schedule_settings(), key)


def _schedule_flag_enabled(key: str) -> bool:
    """A boolean opt-in flag (the ``*_enabled`` auto-refresh switches).

    Stored as "true"/"false"; an unset flag takes its default from
    ``DISCOVERY_SETTINGS_DEFAULTS`` through the settings reader.
    """
    from alma.core.settings_helpers import setting_bool

    return setting_bool(_read_schedule_settings(), key, False)


def _cadence_jobs() -> dict[str, tuple]:
    """Periodic jobs whose interval comes from ``background_cadence``.

    ``job_id -> (runner, name, description)``; the description takes the
    interval and its unit.
    """
    from alma.services.health_snapshots import rebuild_all_forced
    from alma.services.maintenance import maintenance_repair_periodic

    return {
        "health_snapshot_periodic": (
            rebuild_all_forced,
            "Refresh Health snapshots",
            "Rebuilds every Health snapshot every {interval} {unit}",
        ),
        "hydration_drain": (
            drain_pending_hydration_periodic,
            "Pending hydration drain",
            "Resumes the coalescing hydration dispatcher every {interval} {unit} "
            "when durable ledger rows are pending",
        ),
        "local_fill_check": (
            local_fill_check_periodic,
            "Local vector fill check",
            "Starts the local SPECTER2 fill every {interval} {unit} when papers can be embedded here, "
            "then re-embeds vectors an older encoder made",
        ),
        "refresh_author_suggestions": (
            refresh_author_suggestions_periodic,
            "Periodic author suggestion refresh",
            "Refreshes stale author-suggestion caches while idle (checks every {interval} {unit})",
        ),
        "maintenance_repair": (
            maintenance_repair_periodic,
            "Idle maintenance healer",
            "Repairs opted-in health tasks every {interval} {unit}, within per-task "
            "daily caps (default OFF)",
        ),
        "inbox_capture_sweep": (
            inbox_capture_sweep_periodic,
            "Inbox capture sweep",
            "Checks your capture channels every {interval} {unit}",
        ),
        "scoring_calibration_refresh": (
            scoring_calibration_refresh_periodic,
            "Scoring calibration freshness",
            "Re-derives the ranking calibration when the corpus or library changed "
            "significantly, every {interval} {unit}",
        ),
        "maintain_citation_graph": (
            maintain_citation_graph_periodic,
            "Periodic citation graph maintenance",
            "Backfills missing publication references every {interval} {unit}",
        ),
        "warm_taste_caches": (
            warm_taste_caches_periodic,
            "Warm taste caches",
            "Rebuilds the cached author and feedback signals when your library, ratings or the corpus "
            "changed (checks every {interval} {unit})",
        ),
        "library_signal_refresh": (
            library_signal_refresh_periodic,
            "Library signal refresh",
            "Rescores your Library's signal after a rating, save, like or feedback "
            "(checks every {interval} {unit}; local, no network)",
        ),
    }


def register_cadence_job(sched, job_id: str, *, conn=None, next_run_time: datetime | None = None) -> int:
    """(Re-)register one cadence job at the interval in force now; returns it (0 = off).

    ``next_run_time`` sets the first run; by default the job is due one interval
    after its last finished run (:func:`anchored_next_run`), so a restart never
    restarts its clock.
    """
    from alma.services.background_cadence import CADENCES, interval_for

    runner, name, description = _cadence_jobs()[job_id]
    cadence = CADENCES[job_id]
    interval = interval_for(job_id, conn)
    register_interval_job(
        sched,
        job_id=job_id,
        func=runner,
        name=name,
        description=description.format(interval=interval, unit=cadence.unit),
        enabled=interval > 0,
        next_run_time=next_run_time,
        **({"interval_minutes": interval} if cadence.unit == "minutes" else {"interval_hours": interval}),
    )
    return interval


# ---------------------------------------------------------------------------
# Every periodic run is an Activity operation
# ---------------------------------------------------------------------------

#: Operation-key namespace of the row each periodic run gets.
PERIODIC_OPERATION_PREFIX = "scheduler.periodic."
#: Rows of Health's own pipeline (its refresh and its materialized views).
HEALTH_PIPELINE_OPERATION_PREFIX = "materialize.health."
#: Bookkeeping rows: they record ALMa scheduling itself and refreshing Health,
#: never work on your data, so they cannot change a Health input. They neither
#: ask for a Health refresh when they end nor count in the Health plan's
#: fingerprint (``services/health_snapshots.py``); without that, Health's own
#: rows would keep making Health stale and rebuild it in a loop.
BOOKKEEPING_OPERATION_PREFIXES = (PERIODIC_OPERATION_PREFIX, HEALTH_PIPELINE_OPERATION_PREFIX)
#: ``noop`` rows kept per periodic job (and per Health refresh); older ones are pruned.
NOOP_ROWS_KEPT = 20
_PERIODIC_RUN: contextvars.ContextVar[dict | None] = contextvars.ContextVar(
    "alma_periodic_run", default=None
)


def is_bookkeeping_operation(operation_key: str | None) -> bool:
    """True for the rows of :data:`BOOKKEEPING_OPERATION_PREFIXES`."""
    return str(operation_key or "").startswith(BOOKKEEPING_OPERATION_PREFIXES)


def is_periodic_envelope(operation_key: str | None) -> bool:
    """True for the row that wraps one periodic run (not the work it starts)."""
    return str(operation_key or "").startswith(PERIODIC_OPERATION_PREFIX)


def periodic_run_job_id(base: str) -> str:
    """A fresh Activity id for one run of a periodic runner's own operation.

    A fixed id cannot restart: `set_job_status` ignores ``running`` after a
    terminal status and keeps the FIRST ``started_at``, so a fixed periodic
    row showed a July start and never "running" again.
    """
    return f"{base}_{uuid.uuid4().hex[:10]}"


def note_periodic_skip(reason: str, *, level: int = logging.INFO) -> None:
    """Say why this periodic run, or one part of it, did not do its work.

    The one way a runner reports a refusal or a deferral (an idle gate, a daily
    cap, a prerequisite still draining, network work that is off): the reason
    is logged and goes into the run's own Activity row, as its message when the
    run did nothing else and always under ``result.skipped``
    (:func:`_periodic_envelope`). Without it the row said "nothing to do" while
    the work was there and held (owner's rule: every skip has its reason in
    Activity). Outside a periodic run (a direct call) it is only logged.
    """
    run = _PERIODIC_RUN.get()
    # The run id names the job in the log (``periodic_<job>_<hex>``).
    logger.log(level, "%s held: %s", run["op_id"] if run else "periodic job", reason)
    if run is not None:
        run["skipped"].append(str(reason))  # type: ignore[union-attr]


def prune_noop_rows(operation_key: str, *, keep: int = NOOP_ROWS_KEPT) -> int:
    """Keep only the newest ``keep`` ``noop`` rows of ``operation_key`` (Activity and memory).

    A periodic job that finds nothing to do every few minutes would otherwise
    grow Activity without bound; its last runs stay visible and queryable.
    """
    pruned: list[str] = []

    def _write(conn: sqlite3.Connection) -> None:
        rows = conn.execute(
            "SELECT job_id FROM operation_status WHERE operation_key = ? AND status = 'noop' "
            "ORDER BY updated_at DESC LIMIT -1 OFFSET ?",
            (operation_key, max(0, int(keep))),
        ).fetchall()
        ids = [str(row[0]) for row in rows]
        for start in range(0, len(ids), 400):
            chunk = ids[start : start + 400]
            marks = ",".join("?" * len(chunk))
            conn.execute(f"DELETE FROM operation_logs WHERE job_id IN ({marks})", chunk)
            conn.execute(f"DELETE FROM operation_status WHERE job_id IN ({marks})", chunk)
        pruned.extend(ids)

    try:
        _run_activity_write(_write, label=f"prune noop rows {operation_key}")
    except Exception:
        logger.debug("noop-row prune skipped for %s", operation_key, exc_info=True)
        return 0
    with _job_lock:
        for job_id in pruned:
            _job_status.pop(job_id, None)
            _job_logs.pop(job_id, None)
    return len(pruned)


def _periodic_envelope(job_id: str, name: str, func: Callable[..., object]) -> Callable[..., None]:
    """Run ``func`` as ONE Activity operation: start, end, duration, trigger, outcome.

    Each run gets its own row (``periodic_<job_id>_<hex>``, operation key
    ``scheduler.periodic.<job_id>``, trigger ``scheduler``) that is ``running``
    while the runner works and ends:

    - ``failed`` when the runner raised or an operation it started failed;
    - ``completed`` when it started or finished work (a row it wrote, or a
      returned ``{"status": "completed", ...}``);
    - ``noop`` when there was nothing to do, or when the work was held: then
      the message names what held it (:func:`note_periodic_skip`); older
      ``noop`` rows are pruned.

    Whatever the runner held is also listed under ``result.skipped``. There is
    no separate status for a held run: Activity folds and prunes ``noop`` rows,
    and the reason is in the row either way.

    Rows the runner writes while it runs name this row as their parent
    (:func:`set_job_status`), so Activity nests them under it. The wrapper is
    bookkeeping (:func:`is_bookkeeping_operation`): it never triggers a Health
    refresh and does not count as active work for the idle gate.
    """
    operation_key = f"{PERIODIC_OPERATION_PREFIX}{job_id}"

    @functools.wraps(func)
    def run(*args, **kwargs) -> None:
        op_id = f"periodic_{job_id}_{uuid.uuid4().hex[:8]}"
        try:
            # This thread is the run's worker for as long as its row can be active.
            with owns_job_thread(op_id):
                _run_once(op_id, args, kwargs)
        finally:
            # This job caught up, whatever the outcome: the next overdue job in
            # the catch-up lane may start (`_CatchUpLane`).
            _CATCH_UP_LANE.settle(job_id)

    def _run_once(op_id: str, args: tuple, kwargs: dict) -> None:
        run_state: dict[str, object] = {"op_id": op_id, "children": {}, "skipped": []}
        token = _PERIODIC_RUN.set(run_state)
        outcome: object = None
        try:
            set_job_status(
                op_id,
                status="running",
                trigger_source="scheduler",
                operation_key=operation_key,
                started_at=utcnow().isoformat(),
                message=f"{name}: running",
            )
            outcome = func(*args, **kwargs)
        except JobCancelledError:
            set_job_status(
                op_id,
                status="cancelled",
                finished_at=utcnow().isoformat(),
                message=f"{name}: stopped",
            )
            return
        except Exception as exc:
            logger.exception("Periodic job %s failed", job_id)
            set_job_status(
                op_id,
                status="failed",
                finished_at=utcnow().isoformat(),
                message=f"{name}: failed",
                error=f"{type(exc).__name__}: {exc}",
            )
            return
        finally:
            _PERIODIC_RUN.reset(token)

        children: dict[str, str] = dict(run_state["children"])  # type: ignore[arg-type]
        skipped: list[str] = list(run_state["skipped"])  # type: ignore[call-overload]
        reported = outcome if isinstance(outcome, dict) else {}
        failed = sorted(child for child, status in children.items() if status == "failed")
        worked = sorted(child for child, status in children.items() if status != "noop")
        status = str(reported.get("status") or "")
        # A run that did nothing because it was held says by what, in the
        # runner's own words (`note_periodic_skip`), never "nothing to do".
        idle = f"{name}: " + "; ".join(skipped) if skipped else f"{name}: nothing to do"
        if failed or status == "failed":
            status = "failed"
            message = reported.get("message") or f"{name}: {len(failed)} operation(s) failed"
        elif status not in {"completed", "noop"}:
            status = "completed" if worked else "noop"
            message = f"{name}: {len(worked)} operation(s)" if worked else idle
        else:
            message = reported.get("message") or (f"{name}: done" if status == "completed" else idle)
        error = "; ".join(failed) if failed else (str(message) if status == "failed" else None)
        set_job_status(
            op_id,
            status=status,
            finished_at=utcnow().isoformat(),
            message=str(message),
            result={
                "operations": children,
                **({"skipped": skipped} if skipped else {}),
                **({"result": reported.get("result")} if reported.get("result") is not None else {}),
            },
            **({"error": error} if error else {}),
        )
        if status == "noop":
            prune_noop_rows(operation_key)

    return run


def _add_periodic_job(sched, func: Callable[..., object], *, job_id: str, name: str, trigger, **kwargs) -> None:
    """The one way a recurring background job is added: wrapped in its Activity envelope."""
    sched.add_job(
        _periodic_envelope(job_id, name, func),
        trigger=trigger,
        id=job_id,
        name=name,
        replace_existing=True,
        **kwargs,
    )


def register_interval_job(
    sched,
    *,
    job_id: str,
    func,
    name: str,
    description: str,
    enabled: bool,
    interval_hours: int = 0,
    interval_minutes: int = 0,
    next_run_time: datetime | None = None,
    anchor_keys: tuple[str, ...] | None = None,
) -> bool:
    """Register (or remove) an interval-triggered job from one place.

    The single seam for every opt-in periodic refresh: it removes any existing
    copy first (idempotent — safe to call both at startup and on a live
    settings change), then re-adds the job ONLY when it is opted in (`enabled`)
    AND has a positive interval. Returns True when the job is now scheduled,
    False when it is left disabled.

    Pass ``interval_minutes`` for sub-hourly work. The Inbox capture sweep is
    the first such job: a phone capture that took an hour to appear would not
    feel like a capture at all, so it polls on a minutes cadence. Exactly one of
    the two should be set; ``interval_minutes`` wins if both are.

    The first run is due one interval after the job's last finished run
    (:func:`anchored_next_run`; ``anchor_keys`` names the Activity rows that
    count, by default the job's own periodic runs), never one interval after
    this registration: a process that restarts more often than the interval
    would otherwise postpone the job forever. A job that is overdue, or never
    ran, catches up once through the catch-up lane (:class:`_CatchUpLane`):
    the overdue jobs of one start run one after another, not together. An
    explicit ``next_run_time`` from the caller wins, outside the lane (the
    taste-cache warm-up's 90 s, the Health floor run as the start-up rebuild).
    """
    try:
        sched.remove_job(job_id)
    except JobLookupError:
        pass  # Not registered yet: nothing to replace.
    with _job_lock:
        _job_meta.pop(job_id, None)

    minutes = int(interval_minutes or 0)
    hours = int(interval_hours or 0)
    if enabled and (minutes > 0 or hours > 0):
        trigger = IntervalTrigger(minutes=minutes) if minutes > 0 else IntervalTrigger(hours=hours)
        interval = timedelta(minutes=minutes) if minutes > 0 else timedelta(hours=hours)
        due = next_run_time or anchored_next_run(job_id, interval, anchor_keys=anchor_keys)
        if due is None:
            due = _CATCH_UP_LANE.enqueue(sched, job_id, interval)
        else:
            _CATCH_UP_LANE.settle(job_id)  # due on its own clock: no catch-up owed
        _add_periodic_job(
            sched,
            func,
            job_id=job_id,
            name=name,
            trigger=trigger,
            next_run_time=due,
        )
        with _job_lock:
            _job_meta[job_id] = {
                "action": job_id,
                "name": name,
                "description": description,
            }
        cadence = f"{minutes}m" if minutes > 0 else f"{hours}h"
        logger.info("Registered %s job (interval=%s)", job_id, cadence)
        return True

    _CATCH_UP_LANE.settle(job_id)  # off: nothing to catch up
    logger.info("%s disabled (auto-refresh opt-in OFF)", job_id)
    return False


#: An overdue periodic job (or one that never ran) catches up this long after it
#: is registered, so the start itself (bootstrap, the first page loads) is not
#: competing with the catch-ups. Only the first catch-up waits for it: the next
#: one starts when the one before it has finished (`_CatchUpLane`).
CATCH_UP_DELAY_S = 60
#: Feed's full refreshes, manual or periodic: either one satisfies its cadence.
FEED_REFRESH_OPERATION_KEYS = ("feed.refresh_inbox", "feed.refresh_periodic")


class _CatchUpLane:
    """Overdue periodic jobs catch up ONE AFTER ANOTHER, in registration order.

    A start finds every interval job that is overdue or never ran due at once
    (the first start of a release has no periodic rows at all), and on a 4-core,
    2 GiB Pi a 30 s stagger only staggered their starts: about ten jobs ran
    together on top of the start-up Health rebuild, the title-index build and the
    cold taste-cache build (release audit 7d, N2). In the lane, the first
    catch-up is due :data:`CATCH_UP_DELAY_S` after its registration, and each
    next one is released when the run before it has ended (its periodic
    envelope calls :meth:`settle`, whatever the outcome).

    A waiting job keeps its normal tick (one interval after its registration)
    as a backstop: if the lane stalls behind a run that never ends, it still
    runs, and a short-cadence job whose tick comes first simply runs then and
    leaves the lane. Runs go through APScheduler as always, so a job never
    runs twice at once. After its catch-up a job keeps its normal interval.
    The lane belongs to one scheduler: a new scheduler starts an empty lane.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._sched: object | None = None
        self._head: str | None = None  # released, not yet ended
        self._waiting: list[str] = []

    def enqueue(self, sched, job_id: str, interval: timedelta) -> datetime:
        """When the overdue ``job_id`` is due: soon if the lane is free, else at its backstop."""
        now = utcnow().replace(tzinfo=timezone.utc)
        with self._lock:
            if sched is not self._sched:
                self._sched, self._head, self._waiting = sched, None, []
            if job_id in self._waiting:
                self._waiting.remove(job_id)
            if self._head in (None, job_id):
                self._head = job_id
                return now + timedelta(seconds=CATCH_UP_DELAY_S)
            self._waiting.append(job_id)
        return now + interval

    def settle(self, job_id: str) -> None:
        """``job_id`` caught up (a run ended) or owes none (removed, re-registered on its clock).

        When it held the lane, the next waiting job is released to run now.
        """
        with self._lock:
            if job_id in self._waiting:
                self._waiting.remove(job_id)
                return
            if self._head != job_id:
                return
            self._head = self._waiting.pop(0) if self._waiting else None
            released, sched = self._head, self._sched
        if released is None:
            return
        try:
            sched.modify_job(released, next_run_time=utcnow().replace(tzinfo=timezone.utc))  # type: ignore[union-attr]
            logger.info("Catch-up of %s released after %s", released, job_id)
        except Exception as exc:
            # Removed meanwhile (switched off): nothing to run, go on to the next.
            logger.info("Catch-up of %s dropped (%s)", released, type(exc).__name__)
            self.settle(released)

    def pending(self) -> list[str]:
        """The lane in order: the released job first, then the waiting ones (diagnostics, tests)."""
        with self._lock:
            return ([self._head] if self._head else []) + list(self._waiting)


_CATCH_UP_LANE = _CatchUpLane()


def anchored_next_run(
    job_id: str, interval: timedelta, *, anchor_keys: tuple[str, ...] | None = None
) -> datetime | None:
    """When a periodic job is next due: one interval after its last finished run.

    ``None`` when the job is overdue or never ran: it owes a catch-up, which
    :func:`register_interval_job` runs through the catch-up lane.

    APScheduler starts an interval at registration, so a process that restarts
    more often than the interval would postpone the job forever (a Pi
    restarted by every image update never reached its 7-day calibration
    tick). The clock is anchored to Activity instead: the newest row of
    ``anchor_keys`` (default: the job's own periodic runs,
    ``scheduler.periodic.<job_id>``) that finished its check. That is a row
    that ended ``completed`` or ``noop``, except

    - a run held by a gate: a ``noop`` whose result lists ``skipped`` reasons
      (:func:`note_periodic_skip`). It did not do its check, so a held
      catch-up is owed again at the next start instead of pushing the job a
      full interval (release audit 7d, N2). Within a process the held job runs
      again at its normal tick, never sooner: nothing re-reads the anchor
      until the next registration;
    - a run that started an operation which then ended ``failed`` or
      ``cancelled`` (its child row, ``parent_job_id``): the calibration tick
      ends ``completed`` once it has QUEUED its refit, and a refit that failed
      afterwards left the week-long light clock anchored (audit 7d, n3).

    A ``failed`` or ``cancelled`` run (a run the restart killed ends so) does
    not count either. The runner still applies its own gates when it runs.
    """
    now = utcnow()
    keys = anchor_keys or (f"{PERIODIC_OPERATION_PREFIX}{job_id}",)
    last_run = None
    try:
        from alma.api.deps import open_db_connection

        conn = open_db_connection()
        try:
            marks = ",".join("?" * len(keys))
            row = conn.execute(
                f"""SELECT o.finished_at FROM operation_status o
                   WHERE o.operation_key IN ({marks})
                     AND o.status IN ('completed', 'noop') AND o.finished_at IS NOT NULL
                     AND NOT (
                       o.status = 'noop'
                       AND CASE WHEN json_valid(o.result_json)
                                THEN json_extract(o.result_json, '$.skipped') END IS NOT NULL
                     )
                     AND NOT EXISTS (
                       SELECT 1 FROM operation_status c
                       WHERE c.status IN ('failed', 'cancelled')
                         AND CASE WHEN json_valid(c.metadata_json)
                                  THEN json_extract(c.metadata_json, '$.parent_job_id') END = o.job_id
                     )
                   ORDER BY julianday(o.finished_at) DESC LIMIT 1""",
                keys,
            ).fetchone()
            if row:
                last_run = _parse_activity_time(row["finished_at"])
        finally:
            conn.close()
    except Exception as exc:
        logger.warning("%s: run history unavailable (%s); scheduling a catch-up", job_id, type(exc).__name__)
    if last_run is None or last_run + interval <= now:
        return None
    return (last_run + interval).replace(tzinfo=timezone.utc)


# ---------------------------------------------------------------------------
# Scheduler lifecycle
# ---------------------------------------------------------------------------


def _resume_time_ahead(result_json: object, now: datetime) -> bool:
    """True when a row's ``result.resume_at`` is still in the future."""
    try:
        result = json.loads(result_json) if isinstance(result_json, str) else (result_json or {})
        resume_at = datetime.fromisoformat(str(result.get("resume_at") or ""))
    except (TypeError, ValueError, AttributeError):
        return False
    if resume_at.tzinfo is None and now.tzinfo is not None:
        resume_at = resume_at.replace(tzinfo=now.tzinfo)
    elif resume_at.tzinfo is not None and now.tzinfo is None:
        resume_at = resume_at.replace(tzinfo=None)
    return resume_at > now


def active_job_namespaces(
    conn: sqlite3.Connection, *, exclude_operation_key: str | None = None
) -> tuple[set[str], int]:
    """(distinct operation-key namespaces, total count) of currently-active jobs.

    The live input to `job_policy.admit_maintenance` — read-only over
    `operation_status`. The namespace is the first dotted/colon segment of the
    operation key (the same identity the policy catalog is keyed by).
    `exclude_operation_key` drops the caller's OWN op from the count so a running
    background sweep re-checking the gate doesn't count itself as "another op"."""
    try:
        rows = conn.execute(
            "SELECT operation_key, status, result_json FROM operation_status "
            "WHERE status IN ('queued', 'scheduled', 'running', 'cancelling')"
        ).fetchall()
    except sqlite3.OperationalError as exc:
        # No operation_status table yet: nothing is active. Any other store
        # error raises; read as "nothing active" it would admit a second job.
        if is_missing_table(exc):
            return set(), 0
        raise
    exclude = str(exclude_operation_key or "")
    now = utcnow()
    namespaces: set[str] = set()
    total = 0
    for row in rows:
        key = str(row[0] or "")
        # A periodic run's envelope is not work; what it starts is counted itself.
        if not key or (exclude and key == exclude) or is_periodic_envelope(key):
            continue
        # A row waiting for its start time (a retry on a provider's clock, a paused
        # run's resume) holds no thread and no writer until then. Counting it kept
        # the Pi's local fill from ever starting while S2 retries were booked
        # (ledger 123): it counts again once its time has come.
        if str(row[1] or "") == "scheduled" and _resume_time_ahead(row[2], now):
            continue
        total += 1
        namespaces.add(key.split(".", 1)[0].split(":", 1)[0])
    return namespaces, total


def active_user_facing_jobs(
    conn: sqlite3.Connection, *, exclude_operation_key: str | None = None
) -> int:
    """Count of currently-active jobs a USER is waiting on (read-only).

    The live input to `job_policy.admit_maintenance_continue`: a running
    background sweep must yield to the user, but not to its own background
    siblings. "User-facing" is `is_user_facing_trigger` — a manual click
    (``trigger_source='user'``) or the onboarding kick — matching the same
    predicate the runners use to decide whether they may yield at all.
    """
    try:
        rows = conn.execute(
            "SELECT operation_key, trigger_source FROM operation_status "
            "WHERE status IN ('queued', 'scheduled', 'running', 'cancelling')"
        ).fetchall()
    except sqlite3.OperationalError as exc:
        # No operation_status table yet: nothing is active. Any other store
        # error raises; read as "nothing active" it would admit a second job.
        if is_missing_table(exc):
            return 0
        raise
    exclude = str(exclude_operation_key or "")
    total = 0
    for row in rows:
        key = str(row["operation_key"] or "")
        if not key or (exclude and key == exclude):
            continue
        if is_user_facing_trigger(row["trigger_source"]):
            total += 1
    return total


def may_background_continue(
    conn: sqlite3.Connection, *, exclude_operation_key: str | None = None
) -> tuple[bool, str]:
    """The live gate for "may an ALREADY-RUNNING background sweep keep going?"

    Deliberately weaker than `may_background_run` (the START gate): a sweep in
    flight yields to the USER — a user-facing op or a real request landing
    mid-run — not to the background siblings the same drain tick scheduled
    alongside it. See `job_policy.admit_maintenance_continue` for the why.
    """
    from alma.core.job_policy import admit_maintenance_continue
    from alma.core.user_activity import app_is_idle
    from alma.services.background_settings import get_idle_wait_seconds

    return admit_maintenance_continue(
        active_user_facing_jobs(conn, exclude_operation_key=exclude_operation_key),
        app_idle=app_is_idle(get_idle_wait_seconds(conn)),
    )


def may_background_run(
    conn: sqlite3.Connection, *, exclude_operation_key: str | None = None
) -> tuple[bool, str]:
    """The single live gate for "may a BACKGROUND health/maintenance op run NOW?"
    (task 37 A).

    Composes the live active-job count (excluding the caller's own op) with the
    in-memory idle clock, then defers to the pure `admit_maintenance` policy.
    Used at BOTH ends of a background op's life: the idle-maintenance healer checks
    it before STARTING a sweep, and a running sweep re-checks it at each
    continuation boundary so it gracefully yields the moment the user does anything
    (pull-based pause — no per-route signalling needed). Returns ``(ok, reason)``.
    """
    from alma.core.job_policy import admit_maintenance
    from alma.core.user_activity import app_is_idle
    from alma.services.background_settings import get_idle_wait_seconds

    _, active_total = active_job_namespaces(conn, exclude_operation_key=exclude_operation_key)
    return admit_maintenance(active_total, app_idle=app_is_idle(get_idle_wait_seconds(conn)))


# Graceful-stop reasons a BACKGROUND sweep stamps when it yields mid-run (task 37
# A/C). BOTH are RETRYABLE: the op's unprocessed work stays in the eligibility
# pool and the idle-maintenance healer re-drains it once the app is idle again —
# never a terminal no-match. (Per the lessons rule "upstream rate limits are
# retryable states, not no-match evidence".)
BG_PAUSED_FOR_USER = "paused_for_user"
BG_CREDIT_LIMIT = "credit_limit"


# The one-shot enrichment kick scheduled by POST /onboarding/complete (audit
# 39 finding #4). The user is actively watching the wizard finish, so this
# trigger is USER-FACING (never yields to the idle gate / credit reserve and
# takes the fast adaptive source order) — but it is deliberately NOT the
# literal "user": the chain hooks suppress on == "user" exactly, so the
# onboarding kick still auto-chains metadata → S2 vectors → local fill.
ONBOARDING_KICK_REASON = "onboarding_complete"
ONBOARDING_KICK_TRIGGER = f"auto:{ONBOARDING_KICK_REASON}"


# A follow-on of a user's action (118 ingest defects #11/#14): the hydration a
# save, follow or import schedules is PART of that action, so it never yields to
# the user's own activity. Spelled ``user:<reason>``: user-facing, but not the
# literal "user" (the chain hooks suppress on == "user" exactly, so the follow-on
# still chains metadata -> S2 vectors -> local fill), and not ``auto:`` (that
# prefix is the clock's own work).
USER_FOLLOW_ON_PREFIX = "user:"

#: How far `lineage_trigger_source` walks up `parent_job_id` (a cycle guard).
_LINEAGE_MAX_DEPTH = 8


def is_user_facing_trigger(trigger_source: str | None) -> bool:
    """True when a user is actively waiting on this run: a manual Settings
    click ("user"), the onboarding-complete kick, or a follow-on of a user's
    action (``user:<reason>``). User-facing runs never yield to the idle gate,
    ignore the background credit reserve, and pick the fast (paid
    OpenAlex-first) adaptive source order."""
    value = str(trigger_source or "").strip().lower()
    return (
        value == "user"
        or value == ONBOARDING_KICK_TRIGGER
        or value.startswith(USER_FOLLOW_ON_PREFIX)
    )


def lineage_trigger_source(job_id: str | None) -> str | None:
    """The trigger that decides whether ``job_id``'s work is the user's.

    The job's own trigger when it is user-facing, else the first user-facing
    trigger up its ``parent_job_id`` chain (an author deep refresh runs as
    ``identity_lookup`` under the follow's ``user`` job), else the job's own
    trigger. ``None`` without a job.
    """
    own: str | None = None
    seen: set[str] = set()
    current = str(job_id or "").strip()
    for _ in range(_LINEAGE_MAX_DEPTH):
        if not current or current in seen:
            break
        seen.add(current)
        status = get_job_status(current) or {}
        trigger = status.get("trigger_source")
        if own is None:
            own = str(trigger) if trigger else None
        if is_user_facing_trigger(trigger):
            return str(trigger)
        current = str(status.get("parent_job_id") or "").strip()
    return own


def follow_on_trigger(
    reason: str,
    *,
    parent_job_id: str | None = None,
    parent_trigger_source: str | None = None,
) -> str:
    """THE trigger for work one operation schedules for another.

    A follow-on of a user's action (its parent, or the parent's lineage, is
    user-facing) is ``user:<reason>``: it runs to its end as part of the action
    and never yields to the idle gate. The onboarding kick keeps its own trigger
    end-to-end. Anything else is the clock's (``auto:<reason>``) and keeps the
    idle gate.
    """
    parent = parent_trigger_source
    if parent is None and parent_job_id:
        parent = lineage_trigger_source(parent_job_id)
    value = str(parent or "").strip().lower()
    if value == ONBOARDING_KICK_TRIGGER:
        return ONBOARDING_KICK_TRIGGER
    if is_user_facing_trigger(value):
        return f"{USER_FOLLOW_ON_PREFIX}{reason}"
    return f"auto:{reason}"


def is_background_trigger(trigger_source: str | None) -> bool:
    """A background trigger is anything not user-facing.

    Only background ops yield to the user / honour the credit reserve; a
    user-facing op (see `is_user_facing_trigger`) runs to completion and may
    use the full remaining provider quota.
    """
    return not is_user_facing_trigger(trigger_source)


def background_yield_reason(
    conn: sqlite3.Connection,
    operation_key: str,
    *,
    trigger_source: str | None,
    budget_source: str | None = "openalex",
    phase: str = "continue",
) -> tuple[str, str] | None:
    """Should a running BACKGROUND sweep stop NOW, and why? (task 37 A pause + C abort).

    Returns ``None`` to keep going, else ``(reason_code, human_message)``:
    - ``BG_PAUSED_FOR_USER`` — the user needs the machine (a user-facing op is
      active, or a real request landed): the sweep yields rather than compete.
    - ``BG_CREDIT_LIMIT`` — the provider's live remaining quota is at/below the
      user reserve: the sweep stops before eating into the user's headroom.

    Both leave pending work retryable. A user-initiated run (``trigger_source ==
    'user'``) never yields — checked first, so this is a cheap no-op there.

    ``phase`` picks WHICH gate: ``"start"`` is the strict admission gate (never
    add load while anything else runs), ``"continue"`` (the default, used by
    `make_background_cancel_check`) is the weaker keep-going gate that ignores
    background siblings. Asking the START question of a RUNNING sweep is what
    made the drain tick's own jobs abort each other every cycle.
    """
    if not is_background_trigger(trigger_source):
        return None
    gate = may_background_run if phase == "start" else may_background_continue
    ok, reason = gate(conn, exclude_operation_key=operation_key)
    if not ok:
        return (BG_PAUSED_FOR_USER, f"Paused for user activity ({reason}); will resume when idle")
    if budget_source is None:
        return None  # local work (the embedding fill): it spends no provider quota
    refusal = _budget_refusal(conn, budget_source)
    if refusal is not None:
        return (refusal[0], f"Stopped: {refusal[1]}")
    return None


def _budget_refusal(conn: sqlite3.Connection, budget_source: str) -> tuple[str, str] | None:
    """``(BG_CREDIT_LIMIT, why)`` when *budget_source* is down to the user's reserve.

    The one reading of the background reserve, shared by the start gate
    (`scheduled_network_refusal`) and the keep-going tripwire
    (`background_yield_reason`), so both stop at the same number.
    """
    from alma.core.http_sources import provider_budget_ok
    from alma.services.background_settings import get_reserved_api_calls

    reserve = get_reserved_api_calls(conn)
    if provider_budget_ok(budget_source, reserve=reserve):
        return None
    return (
        BG_CREDIT_LIMIT,
        f"{budget_source} quota near its limit "
        f"(reserving {reserve} calls for your manual operations)",
    )


# Why the scheduler did not START a network run (task 85). The two yield reasons
# above stop a sweep midway; these stop a run before it begins, so nothing is left
# half-done and the next tick simply asks again.
BG_UNATTENDED_OFF = "unattended_network_off"
BG_NETWORK_OFF = "network_off"


def scheduled_network_refusal(
    conn: sqlite3.Connection, *, budget_source: str | None = "openalex"
) -> tuple[str, str] | None:
    """THE admission gate for network work the clock starts. ``None`` admits.

    Every run a timer starts and that talks to an external service asks this,
    in this order:

    1. ``BG_UNATTENDED_OFF``: this profile may not start network work on its
       own (`network_policy.unattended_network_enabled`). Only prod may by
       default, because every profile shares one provider key.
    2. ``BG_NETWORK_OFF``: outbound access is switched off. Starting anyway
       would only fail each call at the transport.
    3. ``BG_CREDIT_LIMIT``: *budget_source* is down to the reserve kept for the
       user's own operations. Pass ``budget_source=None`` for runs whose spend
       is the user's own (an Inbox capture they sent) or whose sub-jobs already
       stop at the reserve themselves (the hydration drain's sweeps).

    Work a user asked for never comes through here: a click is not unattended.
    Runners declare themselves with :func:`scheduled_network_job`; dispatcher
    ticks that mix network and local work call this per network branch.
    """
    from alma.core.network_policy import network_access_enabled, unattended_network_enabled

    if not unattended_network_enabled():
        from alma.config import get_env_profile

        return (
            BG_UNATTENDED_OFF,
            f"scheduled network work is off for the '{get_env_profile()}' profile "
            "(set ALMA_UNATTENDED_NETWORK=1 to allow it)",
        )
    if not network_access_enabled():
        return (BG_NETWORK_OFF, "external network access is disabled in Settings")
    if budget_source:
        return _budget_refusal(conn, budget_source)
    return None


def log_scheduled_refusal(label: str, refusal: tuple[str, str]) -> None:
    """Report why a scheduled network run did not start: in its Activity row and the log.

    Goes through :func:`note_periodic_skip`, so the periodic run's row names
    the refusal. The profile refusal is static for the life of the process and
    announced once at startup (`setup_scheduler`), so repeating it in the log
    every tick is DEBUG. The other two change with the day and are worth
    reading in the log.
    """
    code, message = refusal
    level = logging.DEBUG if code == BG_UNATTENDED_OFF else logging.INFO
    note_periodic_skip(f"{label} not started: {message}", level=level)


def scheduled_network_job(
    label: str, *, budget_source: str | None = "openalex"
) -> Callable[[Callable[..., object]], Callable[..., object]]:
    """Declare a clock-started runner that talks to an external service.

    The decorated runner starts only when :func:`scheduled_network_refusal`
    admits it. Otherwise it logs why and returns before opening an Activity row
    of its own; the reason goes back as ``{"status", "message"}``, so the
    periodic run's Activity row says why it did nothing (owner's release rule:
    every skip has its reason in Activity).
    While it runs, the user's credit reserve is BOUND
    (`provider_quota.background_reserve`), so the run also stops at the reserve
    mid-flight rather than spending the pool to zero once admitted.
    The gate travels with the function, so every registration of it (startup,
    a live settings change, a manual trigger of the scheduled job) is admitted
    the same way. ``tests/test_scheduled_network_admission.py`` fails on any
    periodic job that is neither declared here nor classified as local.
    """

    def decorate(runner: Callable[..., object]) -> Callable[..., object]:
        @functools.wraps(runner)
        def admitted(*args, **kwargs) -> object:
            from alma.api.deps import open_db_connection
            from alma.core.provider_quota import background_reserve
            from alma.services.background_settings import get_reserved_api_calls

            try:
                conn = open_db_connection()
                try:
                    reserve = get_reserved_api_calls(conn) if budget_source else 0
                    refusal = scheduled_network_refusal(conn, budget_source=budget_source)
                finally:
                    conn.close()
            except Exception:
                # Unknown admission is not admission: an unattended run that
                # cannot read its own reserve does not get to spend it.
                logger.exception("%s not started: admission check failed", label)
                return {"status": "failed", "message": f"{label} not started: its admission check failed"}
            if refusal is not None:
                log_scheduled_refusal(label, refusal)
                return {"status": "noop", "message": f"{label} not started: {refusal[1]}"}
            # Admission answered "may it start". The reserve stays BOUND for the
            # whole run, so every paid call it makes — including from fanned-out
            # workers — stops while the user's headroom is intact, instead of
            # relying on each loop to re-ask (task 85).
            with background_reserve(reserve):
                return runner(*args, **kwargs)

        admitted.scheduled_network = True  # type: ignore[attr-defined]
        return admitted

    return decorate


def make_background_cancel_check(
    conn: sqlite3.Connection,
    job_id: str,
    operation_key: str,
    original: Callable[[str], bool],
    *,
    trigger_source: str | None,
    sink: dict,
    budget_source: str | None = "openalex",
    min_interval_s: float = 2.0,
) -> Callable[[], bool]:
    """Build the ``is_cancelled`` callable a BACKGROUND sweep feeds its pipeline
    (task 37 A/C) — the ONE shared seam both the title-resolution and
    corpus-rehydrate runners use, so the pause/credit-limit behaviour is DRY.

    Combines the user-cancel probe (``original`` — checked EVERY call, immediate)
    with the background-yield tripwire (`background_yield_reason`, asked in its
    ``continue`` phase — a running sweep yields to the USER, not to the
    background siblings its own drain tick scheduled), the latter
    THROTTLED to at most once per ``min_interval_s`` because it touches the DB
    (a small `operation_status` read) + the provider budget, and a pipeline probes
    is_cancelled on a tight loop. On a yield it records ``(reason, message)`` into
    ``sink`` and stays sticky-True so the sweep tears down promptly. A
    user-triggered run never yields (`background_yield_reason` no-ops on it), so
    this degrades to a plain cancel probe there.
    """
    state = {"last": 0.0, "yielding": False}

    def _check() -> bool:
        try:
            if original(job_id):
                return True
        except sqlite3.Error as exc:
            # The probe could not read the cancel flag; the sweep goes on and
            # asks again on its next check.
            logger.warning("Cancel probe for %s failed: %s", job_id, exc)
        if state["yielding"]:
            return True
        now = time.monotonic()
        if now - state["last"] >= float(min_interval_s):
            state["last"] = now
            info = background_yield_reason(
                conn, operation_key, trigger_source=trigger_source, budget_source=budget_source
            )
            if info is not None:
                sink["reason"], sink["message"] = info
                state["yielding"] = True
                return True
        return False

    return _check


def _scheduler_max_workers() -> int:
    """Concurrent background-job cap, env-overridable, clamped to [1, 16].

    SQLite is single-writer: APScheduler's default ThreadPoolExecutor of 10
    let a burst of user actions (each follow chains backfill → corpus
    rehydrate → s2 → embeddings) run ~10 write-heavy jobs at once, which
    monopolised the writer and made foreground writes (dismiss/follow/merge)
    fail with "database is locked". Capping the pool keeps the writer
    available for the user; background work just queues and catches up.
    """
    raw = os.getenv("ALMA_SCHEDULER_WORKERS", "").strip()
    if not raw:
        return 5
    try:
        return max(1, min(16, int(raw)))
    except ValueError:
        return 5


def get_scheduler() -> BackgroundScheduler:
    """Return the global scheduler, creating and starting it if needed."""
    global _scheduler
    if _scheduler is None:
        from apscheduler.executors.pool import ThreadPoolExecutor as APThreadPoolExecutor

        workers = _scheduler_max_workers()
        _scheduler = BackgroundScheduler(
            executors={"default": APThreadPoolExecutor(max_workers=workers)},
            # max_instances=1 + coalesce stop periodic sweeps from piling up
            # multiple concurrent copies of themselves (another writer-lane
            # multiplier); misfire_grace_time keeps a delayed run valid.
            job_defaults={
                "max_instances": 1,
                "coalesce": True,
                "misfire_grace_time": 3600,
            },
        )
        _scheduler.start()
        logger.info("Background scheduler started (max_workers=%d)", workers)
    return _scheduler


def record_scheduler_start_failure(exc: Exception) -> None:
    """Remember that startup could not bring the scheduler up, for readiness."""
    global _scheduler_start_error
    _scheduler_start_error = str(exc) or type(exc).__name__


def record_startup_task_failure(task: str, label: str, exc: BaseException) -> None:
    """Record a start-up task that failed as a failed Activity row.

    The app's start-up queueing (one-time operations) and the scheduler's
    re-arms run once per start; their failure must be visible in Activity, not
    only in the log. ``task`` names the row's operation key
    (``operations.startup.<task>``), ``label`` is the plain name shown in the message.
    """
    now = utcnow().isoformat()
    set_job_status(
        f"startup_{task}_{uuid.uuid4().hex[:10]}",
        status="failed",
        operation_key=f"operations.startup.{task}",
        trigger_source="system",
        started_at=now,
        finished_at=now,
        message=f"Start-up: {label} did not start",
        error=f"{type(exc).__name__}: {exc}",
    )


def scheduler_readiness() -> str:
    """Say whether background work can run: ``running``, ``disabled`` or ``failed``.

    ``disabled`` is a deliberate ``SCHEDULER_ENABLED=false``. ``failed`` covers a
    start that raised and a scheduler that is simply not running.
    """
    if not _scheduler_enabled():
        return "disabled"
    if _scheduler_start_error is None and get_running_scheduler() is not None:
        return "running"
    return "failed"


def get_running_scheduler() -> BackgroundScheduler | None:
    """Return the existing live scheduler without creating one."""

    if _scheduler is None or not _scheduler.running:
        return None
    return _scheduler


_USER_CANCEL_REAP_MESSAGE = "Operation cancelled"
_USER_CANCEL_REAP_ERROR = (
    "You asked to stop this operation and its worker did not survive to write "
    "the final status (backend restart, reload, or crash). ALMa closed the row "
    "as cancelled. Work committed before the stop is kept."
)


def _reap_closure(job: dict) -> tuple[str, str, int]:
    """Closing ``(message, error, cancel_requested)`` for one reaped row.

    A row the user already asked to stop must NOT be closed with the orphan
    marker: `maintenance.resume_orphaned_sweeps` keys its auto-resume on that
    exact message, so laundering a user cancel into an orphan relaunches the
    very job the user just killed (observed live 2026-07-25 — a cancelled
    title-resolution sweep came back twice across `--reload` restarts). Keep
    `cancel_requested` set so the row still reads as "you stopped this".
    """
    if job.get("cancel_requested"):
        return (_USER_CANCEL_REAP_MESSAGE, _USER_CANCEL_REAP_ERROR, 1)
    return (_ORPHAN_REAP_MESSAGE, _ORPHAN_REAP_ERROR, 0)


def _reap_orphan_jobs_now(stale_after_seconds: int = 300) -> int:
    """Mark jobs abandoned across a process restart as ``cancelled``.

    Worker threads do not survive a backend restart, so any ``operation_status``
    row that still says ``queued / scheduled / running / cancelling`` at
    startup is by definition orphaned — no Python code is advancing it.
    Without this sweep, ghost rows (e.g. a Feed refresh that was mid-cancel
    when the process died) stay "in progress" forever and the UI keeps
    showing a stuck "Cancellation requested" pill.

    To avoid racing a sibling worker that just enqueued a fresh job (this app
    runs uvicorn with multiple workers, each calling ``setup_scheduler`` on
    startup), only rows older than ``stale_after_seconds`` are touched.
    Returns the number of rows reaped.
    """
    try:
        conn = _activity_conn()
        try:
            rows = conn.execute(
                """
                SELECT *
                FROM operation_status
                WHERE status IN ('queued', 'scheduled', 'running', 'cancelling')
                """,
            ).fetchall()
            stale_jobs = []
            for row in rows:
                job = _row_to_status(row)
                # Only close a row when nothing is advancing it (`_is_abandoned`).
                if not _is_abandoned(job, stale_after_seconds):
                    continue
                stale_jobs.append(job)
            if stale_jobs:
                now = utcnow().isoformat()
                conn.executemany(
                    """
                    UPDATE operation_status
                    SET status = 'cancelled',
                        finished_at = COALESCE(finished_at, ?),
                        updated_at = ?,
                        message = ?,
                        error = COALESCE(error, ?),
                        cancel_requested = ?
                    WHERE job_id = ?
                    """,
                    [
                        (
                            now,
                            now,
                            *_reap_closure(job),
                            str(job["job_id"]),
                        )
                        for job in stale_jobs
                    ],
                )
                conn.executemany(
                    """
                    INSERT INTO operation_logs (job_id, timestamp, level, step, message, data_json)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    [
                        (
                            str(job["job_id"]),
                            now,
                            "ERROR",
                            "orphan_reaped",
                            _reap_closure(job)[1],
                            json_dumps_safe(
                                {
                                    "status": "cancelled",
                                    "reason": (
                                        "user_cancelled"
                                        if job.get("cancel_requested")
                                        else "process_restart_or_exit"
                                    ),
                                    "message": _reap_closure(job)[0],
                                    "previous_status": job.get("status"),
                                    "previous_updated_at": job.get("updated_at"),
                                    "operation_key": job.get("operation_key"),
                                    "trigger_source": job.get("trigger_source"),
                                    "stale_after_seconds": stale_after_seconds,
                                }
                            ),
                        )
                        for job in stale_jobs
                    ],
                )
            reaped = len(stale_jobs)
            conn.commit()
            if reaped > 0:
                # Mirror the closure into the in-memory cache. `get_job_status`
                # and the Activity list read `_job_status` FIRST, so a DB-only
                # reap leaves the ghost row on screen — invisible at startup
                # (the cache is empty) but not for the periodic sweep, which
                # runs against a warm process.
                with _job_lock:
                    for job in stale_jobs:
                        job_id = str(job["job_id"])
                        cached = _job_status.get(job_id)
                        if cached is None:
                            continue
                        message, error, cancel_flag = _reap_closure(job)
                        cached.update(
                            status="cancelled",
                            finished_at=cached.get("finished_at") or now,
                            updated_at=now,
                            message=message,
                            error=cached.get("error") or error,
                            cancel_requested=bool(cancel_flag),
                        )
                logger.warning(
                    "Reaped %d orphaned activity job(s) from a previous process",
                    reaped,
                )
            return reaped
        finally:
            conn.close()
    except Exception as exc:
        logger.debug("Orphan job sweep failed: %s", exc)
        return 0


def reap_orphan_jobs(stale_after_seconds: int = 300) -> int:
    """Gated wrapper around the orphan sweep — see `_reap_orphan_jobs_now`.

    The sweep reads `operation_status` and then UPDATEs it on its own
    connection, so it is a writer like any other and must queue on the process
    writer gate rather than race the write lock via `busy_timeout`.

    When this thread already holds the gate, the write is deferred
    past the caller's commit and this call reports 0 — honest, since nothing
    has been reaped *yet*. Callers use the count for logging only, and the
    sweep is idempotent: the next call closes whatever is still stale.
    """
    reaped = 0

    def _sweep() -> None:
        nonlocal reaped
        reaped = _reap_orphan_jobs_now(stale_after_seconds)

    from alma.core.db_write import run_gated_or_deferred

    run_gated_or_deferred(_sweep, label="reap_orphan_jobs")
    return reaped


def setup_scheduler() -> None:
    """Configure and start the scheduler with the core periodic jobs.

    Safe to call multiple times; jobs are registered with
    ``replace_existing=True``.
    """
    if not _scheduler_enabled():
        logger.info("Scheduler disabled via SCHEDULER_ENABLED env var")
        return

    # Clean up ghost jobs left behind by the previous process before we start
    # registering new work. Idempotent and bounded by ``stale_after_seconds``
    # so a sibling worker's in-flight row is never touched.
    try:
        reap_orphan_jobs()
    except Exception as exc:
        logger.warning("Orphan job reap skipped: %s", exc)

    sched = get_scheduler()

    # Say once whether this profile may start network work on its own (task 85).
    # Each tick's refusal is only DEBUG, so this line is where a dev or worktree
    # copy tells you why its background sweeps never run.
    from alma.config import get_env_profile
    from alma.core.network_policy import unattended_network_enabled

    if unattended_network_enabled():
        logger.info("Scheduled network work is ON for profile '%s'", get_env_profile())
    else:
        logger.info(
            "Scheduled network work is OFF for profile '%s': periodic jobs that call "
            "external services will not start. Set ALMA_UNATTENDED_NETWORK=1 to allow them.",
            get_env_profile(),
        )

    # -- Durable Health snapshots -----------------------------------------
    # Health routes are pure stored reads; ONE rebuild at start warms the three
    # dependent snapshots, queued here at once. When the periodic floor is due
    # (overdue, or it never ran), that rebuild is the floor's own run: forced,
    # in its periodic row, so it anchors the floor's clock for the next start.
    # Otherwise it is the fingerprint-gated refresh and the floor keeps its
    # clock. Never both: the floor used to catch up 60 s after a separate
    # start-up rebuild and force every view again (release audit 7d, N2). The
    # floor stays for a process that died between a mutation and its debounced
    # rebuild.
    from alma.services.background_cadence import interval_for
    from alma.services.health_snapshots import request_refresh

    floor_minutes = interval_for("health_snapshot_periodic")
    floor_due = floor_minutes > 0 and (
        anchored_next_run("health_snapshot_periodic", timedelta(minutes=floor_minutes)) is None
    )
    register_cadence_job(
        sched, "health_snapshot_periodic", next_run_time=machine_now() if floor_due else None
    )
    if not floor_due:
        request_refresh(delay_seconds=0)

    # -- Orphan reap sweep (interval) ---------------------------------------
    # The startup reap above only sees rows that were ALREADY 300 s stale when
    # the process came up. A job orphaned seconds before a restart (common with
    # uvicorn --reload) slips through it and, with no later sweep, sits in
    # Activity as "running"/"cancelling" forever. Re-run the reap on a short
    # interval so every ghost row converges to `cancelled` on its own.
    _add_periodic_job(
        sched,
        reap_orphan_jobs,
        job_id="reap_orphan_jobs",
        name="Reap orphaned operations",
        trigger=IntervalTrigger(minutes=_ORPHAN_REAP_INTERVAL_MINUTES),
    )
    with _job_lock:
        _job_meta["reap_orphan_jobs"] = {
            "action": "reap_orphan_jobs",
            "name": "Reap orphaned operations",
            "description": (
                "Closes Activity rows whose worker died with the process, every "
                f"{_ORPHAN_REAP_INTERVAL_MINUTES} min"
            ),
        }

    # -- Add-on jobs (interval, only while their add-on is on) ---------------
    from alma.core import addons

    for addon in addons.present():
        addons.sync_jobs(addon.id, sched)

    # -- Author suggestion discovery (interval, background-owned) ----------
    # Page navigation is a pure read: opening Authors must never enqueue
    # OpenAlex/S2 expansion or thin-author seeding. This idle-gated tick checks
    # the durable cache TTL every few hours; actual network work normally runs
    # once per day (the cache default TTL is 24h).
    register_cadence_job(sched, "refresh_author_suggestions")
    # The taste caches (author signals, feedback signals, the Authors page's
    # suggestion rails) live in memory, so a start begins cold: the warm job's
    # first run is 90 s after the start (it was 10 minutes, and a separate
    # start-up job warmed only the suggestion rails, so the first lens refresh
    # built the rest cold; ledger 111 item 8). Afterwards it runs on its cadence
    # and whenever a read found a cache older than the corpus
    # (`_request_taste_warm`), so a lens refresh does not build them cold:
    # 78.6 s on a Pi.
    register_cadence_job(
        sched,
        "warm_taste_caches",
        next_run_time=machine_now() + timedelta(seconds=_TASTE_WARM_START_DELAY_S),
    )
    from alma.core.sql_helpers import set_taste_warm_requester

    set_taste_warm_requester(_request_taste_warm)
    # The Library signal score's one home (release audit 2026-11-28: it lived in
    # the Discovery refresh, which is off by default, so a rating never updated
    # it). Local, every minute; idle ticks fold in Activity. Its first run
    # rescores once, so it waits until the start-up work has settled.
    register_cadence_job(
        sched,
        "library_signal_refresh",
        next_run_time=machine_now() + timedelta(seconds=_LIBRARY_SIGNAL_START_DELAY_S),
    )

    # -- Discovery recommendation refresh (interval, opt-in) --------------
    # Runs only when the page/Settings toggle (schedule.refresh_enabled) is on
    # AND the interval is > 0. Default OFF.
    refresh_hours = _discovery_schedule_interval_hours("schedule.refresh_interval_hours")
    register_interval_job(
        sched,
        job_id="refresh_recommendations",
        func=refresh_recommendations_periodic,
        name="Periodic recommendation refresh",
        description=f"Refreshes discovery recommendations every {refresh_hours}h",
        enabled=_schedule_flag_enabled("schedule.refresh_enabled"),
        interval_hours=refresh_hours,
    )

    # -- Feed inbox refresh (interval, opt-in) ----------------------------
    # Symmetric to discovery: gated on schedule.feed_refresh_enabled +
    # schedule.feed_refresh_interval_hours. Default OFF.
    feed_refresh_hours = _discovery_schedule_interval_hours("schedule.feed_refresh_interval_hours")
    reschedule_feed_refresh(
        _schedule_flag_enabled("schedule.feed_refresh_enabled"), feed_refresh_hours
    )

    # -- Inbox capture sweep (interval, minutes) ---------------------------
    # Polls the delivery channels that feed the Inbox (Slack today). Registered
    # unconditionally because the runner self-gates on whether any channel is
    # actually configured — a token-less install polls nothing and logs nothing.
    # Minutes, not hours: this is the phone→ALMa loop, and latency is the whole
    # user experience.
    register_cadence_job(sched, "inbox_capture_sweep")

    # -- Scoring calibration freshness (interval) ----------------------------
    # The per-library calibration follows the corpus. Registered unconditionally;
    # the runner self-gates on there being a Library at all.
    register_cadence_job(sched, "scoring_calibration_refresh")

    # -- Citation graph maintenance (interval) -----------------------------
    register_cadence_job(sched, "maintain_citation_graph")

    # -- DB maintenance (daily) -------------------------------------------
    # Reclaims free pages and prunes stale operation_logs. Runs at 04:30
    # UTC, a quiet hour for the single writer.
    _add_periodic_job(
        sched,
        db_maintenance_periodic,
        job_id="db_maintenance",
        name="Daily DB maintenance",
        trigger=CronTrigger(hour=4, minute=30),
    )
    with _job_lock:
        _job_meta["db_maintenance"] = {
            "action": "db_maintenance",
            "name": "Daily DB maintenance",
            "description": "Incremental vacuum + operation_logs retention, daily at 04:30 UTC",
            "cron": "30 4 * * *",
        }
    logger.info("Registered db_maintenance job (cron 04:30 UTC)")

    # -- Idle maintenance healer (interval) -------------------------------
    # Repairs opted-in health dimensions in the background (task 24, Pillar 2).
    # Default OFF per task (toggle on the Health page); ALMA_DISABLE_IDLE_
    # MAINTENANCE is a global hard kill. Low cadence; each tick repairs at most
    # one task with a small batch, bounded by that task's daily cap.
    register_cadence_job(sched, "maintenance_repair")

    # -- Hydration ledger drain (interval) --------------------------------
    # Restart-recovery + residual drain for the durable coalescing dispatcher
    # (task-29 Checkpoint D). Re-schedules the coalescing hydration sweeps when
    # the durable ledgers hold pending rows, so work enqueued before a restart
    # resumes under ONE dispatcher. Idempotent (find_active_job), low cadence.
    register_cadence_job(sched, "hydration_drain")
    register_cadence_job(sched, "local_fill_check")

    # The S2 dispatcher's clocks live in its ledger, not in this process: start
    # a run when S2 work is due now, else arm its alarm at the earliest clock
    # (ledger 120 step 3).
    try:
        from alma.services.s2_dispatch import rearm_at_startup

        rearm_at_startup()
    except Exception as exc:
        logger.warning("S2 dispatcher re-arm at startup skipped: %s", exc)
        record_startup_task_failure("s2_dispatch_rearm", "the Semantic Scholar re-arm", exc)

    # Resume self-rescheduling sweeps that the previous process orphaned
    # mid-run (the reaper above cancelled them but cannot re-arm their
    # continuation). Runs last, with the scheduler already started, so
    # `schedule_immediate` works. Orphan-only + idempotent; never breaks
    # startup. See `services.maintenance.resume_orphaned_sweeps` + tasks/11 A2.
    try:
        from alma.services.maintenance import resume_orphaned_sweeps

        resumed = resume_orphaned_sweeps()
        if resumed:
            logger.warning("Resumed %d orphaned self-rescheduling sweep(s)", resumed)
    except Exception as exc:
        logger.warning("Orphaned-sweep resume skipped: %s", exc)
        record_startup_task_failure(
            "resume_orphaned_sweeps", "the resume of interrupted sweeps", exc
        )


def shutdown_scheduler() -> None:
    """Gracefully shut down the scheduler."""
    global _scheduler, _scheduler_start_error
    from alma.core.sql_helpers import set_taste_warm_requester

    _scheduler_start_error = None
    # No warm job any more: a stale taste-cache read rebuilds in place again.
    set_taste_warm_requester(None)
    if _scheduler is not None:
        try:
            _scheduler.shutdown(wait=False)
            logger.info("Background scheduler stopped")
        except Exception as exc:
            logger.warning("Error during scheduler shutdown: %s", exc)
        _scheduler = None


# ===================================================================
# Core scheduled jobs
# ===================================================================


#: Seconds after a start before the taste caches are first warmed: clear of the
#: start-up reap and bootstrap reads, early enough to beat a first lens refresh.
_TASTE_WARM_START_DELAY_S = 90
# The Library signal job's first run (one full rescore) after a start.
_LIBRARY_SIGNAL_START_DELAY_S = 120
#: A stale taste-cache read asks for the warm job at most this often: a lens
#: refresh reads the caches several times, and one rebuild serves them all.
_TASTE_WARM_REQUEST_MIN_S = 60
_taste_warm_request_lock = threading.Lock()
_last_taste_warm_request = 0.0


def _request_taste_warm() -> None:
    """A taste-cache read served a stale value: run the warm job now.

    Registered with ``core.sql_helpers.set_taste_warm_requester`` at start. It
    only moves the ``warm_taste_caches`` job's next run (in memory, no database
    write), so it is safe from any reader, even one inside a write unit. The
    run itself is a periodic Activity row like every other. What to rebuild is
    not carried here: the cache records every value it served stale, and the
    run rebuilds those. A request sent while a run is in progress is dropped by
    the scheduler (one instance at a time), but its record is not: the run
    takes it in a second pass (``DERIVED.rebuild_pending``), or the next run does.
    """
    global _last_taste_warm_request
    now = time.monotonic()
    with _taste_warm_request_lock:
        if now - _last_taste_warm_request < _TASTE_WARM_REQUEST_MIN_S:
            return
        _last_taste_warm_request = now
    from apscheduler.jobstores.base import JobLookupError

    sched = get_running_scheduler()
    try:
        if sched is None:
            raise JobLookupError("warm_taste_caches")
        sched.modify_job("warm_taste_caches", next_run_time=machine_now())
    except JobLookupError:
        # Cadence off or the scheduler is down: the read keeps the value it
        # has, and the TTL bounds how stale it can get.
        logger.info("A taste cache was served stale, but the warm job is not scheduled")


#: The limit the Authors page asks for (`AUTHOR_SUGGESTION_FETCH_COUNT`).
AUTHOR_SUGGESTION_PAGE_LIMIT = 30


@scheduled_network_job("authors.suggestions_periodic")
def refresh_author_suggestions_periodic() -> None:
    """Refresh stale author-suggestion sources while the app is idle.

    The interval is only a cheap TTL probe. Network expansion and the bounded
    two-paper seeding pass run only when at least one durable source cache is
    stale, so the default 24-hour cache still means roughly daily work.
    """
    job_id = periodic_run_job_id("periodic_author_suggestion_refresh")
    operation_key = "authors.suggestions_periodic"
    from alma.api.deps import _db_path, open_db_connection
    from alma.application import author_network

    conn = open_db_connection()
    try:
        ok, reason = may_background_run(conn, exclude_operation_key=operation_key)
        if not ok:
            note_periodic_skip(f"author suggestion refresh deferred: {reason}")
            return

        sources = (
            (
                author_network.SOURCE_OPENALEX_RELATED,
                author_network.refresh_openalex_related_network,
            ),
            (
                author_network.SOURCE_S2_RELATED,
                author_network.refresh_s2_related_network,
            ),
        )
        stale = [
            (source, runner)
            for source, runner in sources
            if author_network.is_cache_stale(conn, source)
        ]
        if not stale:
            return

        set_job_status(
            job_id,
            status="running",
            trigger_source="scheduler",
            operation_key=operation_key,
            started_at=utcnow().isoformat(),
            processed=0,
            total=len(stale) + 1,
            message="Refreshing author suggestions in the background",
        )

        class _PeriodicSuggestionCtx:
            def __init__(self):
                # The run's job id (`ingest.job_id_of`): the parent of the S2
                # work the seeds hand to the dispatcher.
                self.job_id = job_id

            def log_step(
                self,
                step,
                *,
                message=None,
                processed=None,
                total=None,
                **_,
            ):
                add_job_log(
                    job_id,
                    message or str(step),
                    step=f"suggestion_{step}",
                )

        results: dict[str, dict] = {}
        for index, (source, runner) in enumerate(stale, start=1):
            set_job_status(
                job_id,
                status="running",
                processed=index - 1,
                total=len(stale) + 1,
                message=f"Refreshing {source}",
            )
            results[source] = runner(str(_db_path()), ctx=_PeriodicSuggestionCtx())

        from alma.application.authors import seed_thin_suggestion_authors

        set_job_status(
            job_id,
            status="running",
            processed=len(stale),
            total=len(stale) + 1,
            message="Seeding under-covered suggested authors",
        )
        results["suggestion_seed"] = seed_thin_suggestion_authors(
            str(_db_path()),
            ctx=_PeriodicSuggestionCtx(),
            is_cancellation_requested=lambda: is_cancellation_requested(job_id),
        )
        # Each source's summary carries its own batch; `set_job_status`
        # combines them (`settle_batch_fields`), so a run where every seed
        # failed ends failed and a partial one says so with the counts.
        set_job_status(
            job_id,
            status="completed",
            trigger_source="scheduler",
            operation_key=operation_key,
            processed=len(stale) + 1,
            total=len(stale) + 1,
            finished_at=utcnow().isoformat(),
            message="Author suggestion refresh finished",
            result=results,
        )
        # The refreshed network caches move the rails' inputs: have the one
        # warm route rebuild them now (`warm_taste_caches`), so the Authors page
        # reads a ready list. A non-strict read here would get the old list back.
        _request_taste_warm()
    except Exception as exc:
        logger.exception("Periodic author suggestion refresh failed")
        set_job_status(
            job_id,
            status="failed",
            trigger_source="scheduler",
            operation_key=operation_key,
            finished_at=utcnow().isoformat(),
            message="Author suggestion refresh failed",
            error=f"{type(exc).__name__}: {exc}",
        )
    finally:
        conn.close()


@scheduled_network_job("discovery.refresh_periodic")
def refresh_recommendations_periodic() -> None:
    """Periodically refresh discovery recommendations via the lens system.

    Iterates all active lenses and refreshes recommendations for each.
    If no active lenses exist, auto-creates a default "Library Global" lens
    so the system works out of the box.
    """
    job_id = periodic_run_job_id("periodic_recommendation_refresh")
    operation_key = "discovery.refresh_periodic"
    set_job_status(
        job_id,
        status="running",
        trigger_source="scheduler",
        operation_key=operation_key,
        started_at=utcnow().isoformat(),
        message="Refreshing discovery recommendations (periodic)",
    )
    logger.info("Starting periodic recommendation refresh via lens system")
    try:
        from alma.api.deps import open_db_connection
        from alma.application.discovery import (
            create_lens,
            list_lenses,
            refresh_lens_recommendations,
        )

        conn = open_db_connection()

        lenses = list_lenses(conn, is_active=True)

        # Auto-create default lens if none exist
        if not lenses:
            logger.info("No active lenses found — creating default 'Library Global' lens")
            try:
                # `create_lens` writes on the caller's connection: the caller
                # owns the unit (as the route does). Committed before any lane
                # work starts.
                with write_section(conn, label="default lens"):
                    new_lens = create_lens(
                        conn,
                        name="Library Global",
                        context_type="library_global",
                    )
                lenses = [new_lens]
            except sqlite3.OperationalError:
                conn.close()
                raise

        from alma.api.helpers import ActivityJobContext

        total_inserted = 0
        lens_results = []
        failed_lenses: list[dict] = []
        for lens in lenses:
            # One Activity row per lens, child of this run: the lens refresh
            # nests its lane rows under `ctx.job_id` (`<id>_lane_<name>`), so
            # each lens needs its own id or the second lens's lanes collide
            # with the first's. Same key as the manual refresh route, so a
            # manual refresh sees this one as already running.
            lens_job_id = periodic_run_job_id(f"lens_refresh_{lens['id']}")
            set_job_status(
                lens_job_id,
                status="running",
                trigger_source="scheduler",
                operation_key=f"discovery.lens.refresh:{lens['id']}",
                parent_job_id=job_id,
                started_at=utcnow().isoformat(),
                message=f"Lens refresh ('{lens['name']}'): running",
            )
            try:
                result = refresh_lens_recommendations(
                    conn,
                    lens["id"],
                    trigger_source="scheduler",
                    ctx=ActivityJobContext(lens_job_id),
                )
                if result is None:
                    raise LookupError(f"lens {lens['id']} not found (deleted during the run)")
                # refresh_lens_recommendations commits its own write sections;
                # nothing is pending here (traced, ledger 122 step 2). If that
                # ever stops holding, the write is saved and reported.
                settle_stray_write(conn, lens_job_id, after="the lens refresh")
                inserted = (result or {}).get("inserted", 0)
                total_inserted += inserted
                lens_results.append(
                    {
                        "lens_id": lens["id"],
                        "lens_name": lens["name"],
                        "inserted": inserted,
                        "branch_structure": (result or {}).get("branch_structure"),
                    }
                )
                structure = (result or {}).get("branch_structure") or {}
                if structure.get("reason"):
                    add_job_log(
                        job_id,
                        f"Lens '{lens['name']}': {structure['message']}",
                        step="branches",
                        data=structure,
                    )
                lost_lanes = (result or {}).get("lost_lanes") or []
                if lost_lanes:
                    add_job_log(
                        job_id,
                        f"Lens '{lens['name']}': built without "
                        + ", ".join(str(lane["label"]) for lane in lost_lanes),
                        level="ERROR",
                        step="lost_lanes",
                        data={"lost_lanes": lost_lanes},
                    )
                logger.info(
                    "Lens '%s' (%s): %d recommendations inserted",
                    lens["name"],
                    lens["id"],
                    inserted,
                )
                lens_message = f"Lens '{lens['name']}': {inserted} recommendations generated"
                if lost_lanes:
                    lens_message += "; built without " + ", ".join(
                        str(lane["label"]) for lane in lost_lanes
                    )
                set_job_status(
                    lens_job_id,
                    status="completed",
                    finished_at=utcnow().isoformat(),
                    processed=inserted,
                    message=lens_message,
                    result={"lens_id": lens["id"], "inserted": inserted, "lost_lanes": lost_lanes},
                )
            except Exception as exc:
                logger.error("Failed to refresh lens '%s': %s", lens["name"], exc)
                error = f"{type(exc).__name__}: {exc}"
                entry = {"lens_id": lens["id"], "lens_name": lens["name"], "error": error}
                lens_results.append(entry)
                failed_lenses.append(entry)
                set_job_status(
                    lens_job_id,
                    status="failed",
                    finished_at=utcnow().isoformat(),
                    message=f"Lens '{lens['name']}': refresh failed",
                    error=error,
                )
                add_job_log(
                    job_id,
                    f"Lens '{lens['name']}' failed: {error}",
                    level="ERROR",
                    step="lens_failed",
                    data={"lens_id": lens["id"], "subtask_job_id": lens_job_id},
                )

        # The Library signal score is no longer converged here: its one home is
        # the local `library_signal_refresh` job (this refresh is off by default).
        conn.close()
        refreshed = len(lenses) - len(failed_lenses)
        logger.info(
            "Periodic recommendation refresh: %d total across %d/%d lenses",
            total_inserted,
            refreshed,
            len(lenses),
        )
        # Every lens failed: the run did not do its work, so it ends `failed`
        # and does not anchor the cadence clock (`anchored_next_run` counts
        # only completed runs without failed children).
        all_failed = bool(lenses) and refreshed == 0
        message = (
            f"Periodic recommendation refresh failed: all {len(lenses)} lens(es) failed"
            if all_failed
            else f"Periodic recommendation refresh: {refreshed}/{len(lenses)} lens(es) refreshed"
            + (f", {len(failed_lenses)} failed" if failed_lenses else "")
        )
        set_job_status(
            job_id,
            status="failed" if all_failed else "completed",
            trigger_source="scheduler",
            operation_key=operation_key,
            finished_at=utcnow().isoformat(),
            message=message,
            result={
                "total_inserted": total_inserted,
                "lenses_refreshed": refreshed,
                "lenses_failed": [
                    {"lens_id": e["lens_id"], "lens_name": e["lens_name"], "error": e["error"]}
                    for e in failed_lenses
                ],
                "details": lens_results,
            },
            **({"error": "; ".join(f"{e['lens_name']}: {e['error']}" for e in failed_lenses)} if all_failed else {}),
        )
    except Exception as exc:
        logger.exception("Fatal error in refresh_recommendations_periodic")
        set_job_status(
            job_id,
            status="failed",
            trigger_source="scheduler",
            operation_key=operation_key,
            finished_at=utcnow().isoformat(),
            message="Periodic recommendation refresh failed",
            error=f"{type(exc).__name__}: {exc}",
        )
        add_job_log(
            job_id, f"Fatal error: {type(exc).__name__}: {exc}", step="fatal", level="error"
        )


# No budget gate: a capture is a paper YOU sent, so its lookup is your own spend,
# which is what the reserve exists to protect. The profile and the network
# switch still apply: a dev copy must not poll your real capture channel.
@scheduled_network_job("inbox.capture_sweep", budget_source=None)
def inbox_capture_sweep_periodic() -> dict | None:
    """Poll every configured Inbox delivery channel (Slack today).

    The phone→ALMa loop: you send a paper to your capture channel, this picks it
    up and parks it at ``status='inbox'``. Cadence is minutes, not hours — a
    capture that surfaced an hour later would not read as a capture.

    Uses its own connection and the sweep's gather-then-write path, so it never
    holds the writer gate across the Slack or OpenAlex round-trips. A no-op when
    no channel is configured, which is the normal state until the user sets one.

    Activity: the periodic envelope shows every sweep while it runs; a sweep
    that captured papers (or failed) also gets its own row under it, and an
    empty one reports ``noop`` to the envelope instead of a row every few
    minutes.
    """
    operation_key = "inbox.capture_sweep"
    try:
        from alma.services.inbox_channels import available_channels

        if not available_channels():
            logger.debug("Inbox capture sweep skipped: no channels configured")
            return {"status": "noop", "message": "Inbox capture sweep: no capture channel configured"}
    except Exception as exc:
        # The channels could not even be listed: the sweep failed, it did not
        # find nothing to do (release audit 7e F18, caught by the 7d n5 guard).
        logger.exception("Inbox capture sweep could not list its channels")
        return {"status": "failed", "message": f"Inbox capture sweep failed: could not list its channels: {exc}"}

    started_at = utcnow().isoformat()
    try:
        from alma.api.deps import open_db_connection
        from alma.services.inbox_sweep import run_inbox_sweep

        conn = open_db_connection()
        try:
            result = run_inbox_sweep(conn)
        finally:
            conn.close()
    except Exception as exc:
        logger.exception("Fatal error in inbox_capture_sweep_periodic")
        set_job_status(
            periodic_run_job_id("periodic_inbox_capture"),
            status="failed",
            trigger_source="scheduler",
            operation_key=operation_key,
            started_at=started_at,
            finished_at=utcnow().isoformat(),
            message=f"Inbox capture sweep failed: {exc}",
            error=f"{type(exc).__name__}: {exc}",
        )
        return None

    captured = int((result or {}).get("captured") or 0)
    if not captured:
        return {"status": "noop", "message": "No new papers in your capture channels", "result": result}
    set_job_status(
        periodic_run_job_id("periodic_inbox_capture"),
        status="completed",
        trigger_source="scheduler",
        operation_key=operation_key,
        started_at=started_at,
        finished_at=utcnow().isoformat(),
        message=f"Captured {captured} paper(s) to your Inbox",
        result=result,
    )
    logger.info("Inbox capture sweep captured %d paper(s)", captured)
    return None


def library_signal_refresh_periodic() -> dict:
    """Periodic: rescore the Library signal when its inputs moved (`paper_signal.refresh_library_signal`)."""
    from alma.api.deps import open_db_connection
    from alma.application.paper_signal import refresh_library_signal

    conn = open_db_connection()
    try:
        return refresh_library_signal(conn)
    finally:
        conn.close()


def warm_taste_caches_periodic() -> dict:
    """Periodic: rebuild stale taste-derived caches between lens refreshes (`author_signal.warm_taste_caches`)."""
    from alma.api.deps import open_db_connection
    from alma.application.author_signal import warm_taste_caches

    conn = open_db_connection()
    try:
        return warm_taste_caches(conn, author_suggestion_limit=AUTHOR_SUGGESTION_PAGE_LIMIT)
    finally:
        conn.close()


def scoring_calibration_refresh_periodic() -> dict:
    """Freshness owner for ``scoring:calibration``.

    The derived scoring calibration (corpus percentile tables + family priors)
    must follow the library as it grows: its fingerprint moves when the labels
    or the vector pool the fit reads grew by a 5 % step, or the fit reached its
    maximum age (see `calibration._fit_inputs_fingerprint`). A lens refresh already
    checks it on the way in; this tick catches drift between refreshes so a
    long-idle install does not score its next deck against a stale corpus.
    `mv.get` is the whole logic: one cheap fingerprint SELECT when nothing
    moved, a deduped background rebuild when something did.

    Once the calibration is settled it asks for what reads the ranker through
    it: the outcome evaluation, and a rescore of the Feed items in view whose
    score came from another ranker or calibration version
    (`feed.request_stale_feed_rescore`, a pure read when the Feed is current).
    """
    job_id = "periodic_scoring_calibration"
    try:
        from alma.api.deps import open_db_connection
        from alma.application import feed as feed_app
        from alma.application import materialized_views as mv
        from alma.application.discovery.calibration import CALIBRATION_VIEW_KEY
        from alma.application.discovery.outcome_eval import request_outcome_eval_refresh

        conn = open_db_connection()
        try:
            library = conn.execute(
                "SELECT COUNT(*) FROM papers WHERE status = 'library'"
            ).fetchone()[0]
            if not library:
                logger.debug("%s skipped: no library to calibrate against", job_id)
                return {"status": "noop", "message": "Scoring calibration: no Library to calibrate against"}
            envelope = mv.get(conn, CALIBRATION_VIEW_KEY)
            if envelope.get("stale") or envelope.get("rebuilding"):
                logger.info("Scoring calibration inputs changed; rebuild enqueued")
                return {"status": "completed", "message": "Scoring calibration inputs changed: rebuild queued"}
            # The outcome evaluation and the Feed scores read the ranker THROUGH
            # the calibration, so they wait for a settled one: work against
            # tables about to be replaced would be redone on the next tick.
            queued: list[str] = []
            if request_outcome_eval_refresh(conn):
                logger.info("Ranker outcome evaluation inputs changed; re-run enqueued")
                queued.append("Ranker outcome evaluation inputs changed: re-run queued")
            rescore = feed_app.request_stale_feed_rescore(conn, trigger_source="auto:scoring_calibration_refresh")
            if rescore:
                logger.info("Feed rescore enqueued: %d items (%s)", rescore["items"], rescore["reason"])
                queued.append(f"Feed rescore queued for {rescore['items']} items: {rescore['reason']}")
            if queued:
                return {"status": "completed", "message": "; ".join(queued)}
            return {"status": "noop", "message": "Scoring calibration, outcome evaluation and Feed scores are current"}
        finally:
            conn.close()
    except Exception as exc:
        # Advisory freshness: any failure ends as a failed run with its reason.
        logger.warning("Scoring calibration freshness check failed: %s", exc)
        # The tick survives; its Activity row says it failed and why.
        return {"status": "failed", "message": f"Scoring calibration freshness check failed: {exc}"}


@scheduled_network_job("feed.refresh_periodic")
def refresh_feed_inbox_periodic() -> None:
    """Periodically refresh the feed inbox from active monitors.

    Mirrors the manual ``POST /feed/refresh`` background runner
    (``routes/feed.py``) but stamps ``trigger_source="scheduler"`` so the run
    is muted from toast spam while staying visible in Activity. Opt-in: only
    registered when feed auto-refresh is enabled (see ``reschedule_feed_refresh``
    / ``setup_scheduler``). Uses its own connection and the gather-then-write
    feed path, so it never holds the writer gate across network I/O.

    Each run gets its own job id. One fixed id cannot restart: `set_job_status`
    ignores `running` on a terminal row, so the row kept the `started_at` of its
    first run, and `latest_feed_fetch_window` would have read a five-week window.
    """
    job_id = periodic_run_job_id("periodic_feed_refresh")
    operation_key = "feed.refresh_periodic"
    set_job_status(
        job_id,
        status="running",
        trigger_source="scheduler",
        operation_key=operation_key,
        started_at=utcnow().isoformat(),
        message="Refreshing feed inbox (periodic)",
    )
    logger.info("Starting periodic feed inbox refresh")
    try:
        from alma.api.deps import open_db_connection
        from alma.api.helpers import ActivityJobContext
        from alma.application import feed as feed_app

        conn = open_db_connection()
        try:
            result = feed_app.refresh_feed_inbox(conn, ctx=ActivityJobContext(job_id))
        finally:
            conn.close()

        items_created = int((result or {}).get("items_created") or 0)
        final_status, final_message = feed_app.feed_refresh_outcome(result)
        set_job_status(
            job_id,
            status=final_status,
            trigger_source="scheduler",
            operation_key=operation_key,
            finished_at=utcnow().isoformat(),
            message=final_message,
            result=result,
        )
        logger.info("Periodic feed inbox refresh complete: %d items created", items_created)
    except Exception as exc:
        logger.exception("Fatal error in refresh_feed_inbox_periodic")
        set_job_status(
            job_id,
            status="failed",
            trigger_source="scheduler",
            operation_key=operation_key,
            finished_at=utcnow().isoformat(),
            message="Periodic feed inbox refresh failed",
            error=f"{type(exc).__name__}: {exc}",
        )
        add_job_log(
            job_id, f"Fatal error: {type(exc).__name__}: {exc}", step="fatal", level="error"
        )


@scheduled_network_job("graphs.reference_backfill")
def maintain_citation_graph_periodic() -> None:
    """Backfill citation edges, then rebuild and vectorize offline frontier."""
    job_id = periodic_run_job_id("periodic_citation_graph_maintenance")
    set_job_status(
        job_id,
        status="running",
        trigger_source="scheduler",
        started_at=utcnow().isoformat(),
        operation_key="graphs.reference_backfill",
        message="Backfilling publication references (periodic)",
    )
    logger.info("Starting periodic citation graph maintenance")
    try:
        from alma.api.deps import open_db_connection
        from alma.application.discovery.frontier import run_frontier_maintenance
        from alma.openalex.client import backfill_missing_publication_references

        conn = open_db_connection()
        try:
            references = backfill_missing_publication_references(conn, limit=500)
            # backfill_missing_publication_references commits its own upsert
            # sections; nothing is pending here (traced, ledger 122 step 2). If
            # that ever stops holding, the write is saved and reported.
            settle_stray_write(conn, job_id, after="the reference backfill")
            # Golden rule 3: each stage leaves a step log with its counts, so a
            # run that did nothing is visibly a run that did nothing.
            add_job_log(
                job_id,
                "Reference backfill finished",
                step="references_backfilled",
                data=references if isinstance(references, dict) else {"result": references},
            )

            # The three frontier phases and the commit between each network
            # phase live in ONE place, shared with the Health task
            # `discovery_frontier` (the on-demand rebuild).
            frontier = run_frontier_maintenance(conn, job_id=job_id)
            add_job_log(
                job_id,
                "Offline frontier rebuilt",
                step="frontier_maintained",
                data=frontier if isinstance(frontier, dict) else {"result": frontier},
            )
            result = {"references": references, **frontier}
            set_job_status(
                job_id,
                status="completed",
                trigger_source="scheduler",
                operation_key="graphs.reference_backfill",
                finished_at=utcnow().isoformat(),
                message="Periodic citation graph maintenance complete",
                result=result,
            )
        finally:
            conn.close()
    except Exception as exc:
        logger.exception("Fatal error in maintain_citation_graph_periodic")
        set_job_status(
            job_id,
            status="failed",
            trigger_source="scheduler",
            operation_key="graphs.reference_backfill",
            finished_at=utcnow().isoformat(),
            message="Periodic citation graph maintenance failed",
            error=f"{type(exc).__name__}: {exc}",
        )
        add_job_log(
            job_id, f"Fatal error: {type(exc).__name__}: {exc}", step="fatal", level="error"
        )


def _operation_log_retention_days() -> int:
    """Days of `operation_logs` history to keep before pruning. Default 30."""
    raw = os.getenv("ALMA_OPERATION_LOG_RETENTION_DAYS", "").strip()
    if not raw:
        return 30
    try:
        return max(1, int(raw))
    except ValueError:
        return 30


def run_db_housekeeping(conn: sqlite3.Connection, *, job_id: str | None = None) -> dict[str, object]:
    """Prune stale ``operation_logs`` and ``source_calls`` + incremental-vacuum on an OPEN connection.

    The single source of truth for the housekeeping pass, shared by the daily
    ``db_maintenance_periodic`` scheduler job and the on-demand ``housekeeping``
    maintenance task (task-29 Checkpoint C). Caller owns connection lifecycle
    and Activity status; this does the cheap steps and reports counts. With
    ``job_id``, a step that deletes rows also writes its own Activity log line.
    """
    summary: dict[str, object] = {}
    # Operation log retention — one gated write unit of its own, so the VACUUM
    # below has clean ground and no other write waits on an ungated lock.
    retention_days = _operation_log_retention_days()
    cutoff = (utcnow() - timedelta(days=retention_days)).isoformat()
    try:
        from alma.core.db_write import write_section

        with write_section(conn, label="operation_logs prune"):
            deleted = conn.execute("DELETE FROM operation_logs WHERE timestamp < ?", (cutoff,)).rowcount
        summary["operation_logs_pruned"] = deleted
        summary["operation_logs_retention_days"] = retention_days
    except sqlite3.OperationalError as exc:
        logger.warning("operation_logs prune skipped: %s", exc)

    # Outgoing-call ledger retention (14 days).
    try:
        from alma.core.call_log import SOURCE_CALL_RETENTION_DAYS, prune_source_calls

        pruned = prune_source_calls(conn, older_than_days=SOURCE_CALL_RETENTION_DAYS)
        summary["source_calls_pruned"] = pruned
        summary["source_calls_retention_days"] = SOURCE_CALL_RETENTION_DAYS
        if job_id:
            add_job_log(
                job_id,
                f"Deleted {pruned} outgoing-call row(s) older than {SOURCE_CALL_RETENTION_DAYS} days",
                step="source_calls_pruned",
                data={"deleted": pruned, "retention_days": SOURCE_CALL_RETENTION_DAYS},
            )
    except sqlite3.Error as exc:
        logger.warning("source_calls prune skipped: %s", exc)
        if job_id:
            add_job_log(
                job_id,
                f"Outgoing-call prune skipped: {type(exc).__name__}: {exc}",
                step="source_calls_pruned",
                level="warning",
            )

    # Paper PDF files no row points at any more (a deleted paper, a merge that
    # kept the root's own file, an abandoned upload). Files only — no writes.
    try:
        from alma.application.pdfs.store import prune_orphan_files

        summary["pdf_files_pruned"] = prune_orphan_files(conn)
    except (OSError, sqlite3.Error) as exc:
        # Files only, no rows: a failed prune leaves orphans for the next run.
        logger.warning("PDF orphan prune skipped: %s", exc)

    # Incremental vacuum runs in autocommit and releases all currently-free
    # pages. Cheap when there's little to free.
    try:
        free_before = conn.execute("PRAGMA freelist_count").fetchone()[0]
        if free_before:
            conn.isolation_level = None
            conn.execute("PRAGMA incremental_vacuum")
            free_after = conn.execute("PRAGMA freelist_count").fetchone()[0]
            summary["pages_freed"] = free_before - free_after
        else:
            summary["pages_freed"] = 0
    except sqlite3.OperationalError as exc:
        logger.warning("incremental_vacuum skipped: %s", exc)
    return summary


def db_maintenance_periodic() -> None:
    """Reclaim free pages and prune stale ``operation_logs`` rows.

    Runs daily. Two cheap maintenance steps that share one connection:

    1. ``PRAGMA incremental_vacuum`` — releases pages freed by deletes
       since the last run. Only meaningful when the DB was created (or
       converted) with ``auto_vacuum=INCREMENTAL`` (handled in
       ``init_db_schema``).
    2. ``DELETE FROM operation_logs WHERE timestamp < cutoff`` — caps
       the activity-log table at ``ALMA_OPERATION_LOG_RETENTION_DAYS``
       (default 30). Without this cap, every run accumulates dozens of
       rows and the table grows unbounded.
    """
    job_id = periodic_run_job_id("periodic_db_maintenance")
    set_job_status(
        job_id,
        status="running",
        trigger_source="scheduler",
        started_at=utcnow().isoformat(),
        operation_key="db.maintenance",
        message="Running DB maintenance",
    )
    summary: dict[str, object] = {}
    try:
        from alma.api.deps import open_db_connection

        conn = open_db_connection()
        try:
            summary = run_db_housekeeping(conn, job_id=job_id)
        finally:
            conn.close()
        set_job_status(
            job_id,
            status="completed",
            trigger_source="scheduler",
            operation_key="db.maintenance",
            finished_at=utcnow().isoformat(),
            message="DB maintenance complete",
            result=summary,
        )
    except Exception as exc:
        logger.exception("Fatal error in db_maintenance_periodic")
        set_job_status(
            job_id,
            status="failed",
            trigger_source="scheduler",
            operation_key="db.maintenance",
            finished_at=utcnow().isoformat(),
            message="DB maintenance failed",
            error=f"{type(exc).__name__}: {exc}",
        )
        add_job_log(
            job_id, f"Fatal error: {type(exc).__name__}: {exc}", step="fatal", level="error"
        )


def drain_pending_hydration_periodic() -> dict | None:
    """Restart-recovery + residual drain for the durable hydration ledgers
    (task-29 Checkpoint D — durable coalescing dispatcher).

    The paper/author enrichment ledgers are durable SQLite tables, so pending
    work survives a restart — but the insert hooks only SCHEDULE a coalescing
    sweep at insert time. Without this tick, rows enqueued just before a restart
    (or left pending after a bounded sweep) would sit idle until the next insert.
    This periodically re-schedules the COALESCING drains — idempotent via
    `find_active_job`, so it never spawns a second dispatcher when one is live —
    whenever pending rows exist, guaranteeing one dispatcher resumes the durable
    queue. Cheap: two COUNT(*) reads, then at most two idempotent schedule calls.
    It also wakes the S2 dispatcher when stored S2 work is due.

    The tick mixes network and local work, so it is not a `scheduled_network_job`
    as a whole: its network branches (the two sweeps, the S2 wake) ask
    `scheduled_network_refusal`, and the local-fill convergence runs regardless.
    """
    from alma.api.deps import open_db_connection

    # No database, no drain: that is a failure the periodic run records, not a
    # quiet "nothing to do".
    conn = open_db_connection()
    try:
        # Local, first on the fresh connection (its section starts with a
        # rollback): key the rows a raw writer inserted without a dedup title
        # key, so the resolver's NULL-key fallback stays small.
        try:
            from alma.core.paper_updates import refill_missing_title_keys

            refill_missing_title_keys(conn)
        except Exception:
            logger.exception("title-key refill failed")

        def _pending(table: str) -> int:
            try:
                return int(
                    conn.execute(
                        f"SELECT COUNT(*) FROM {table} WHERE status = 'pending'"
                    ).fetchone()[0]
                    or 0
                )
            except sqlite3.OperationalError as exc:
                # A ledger table not created yet holds no pending rows; any
                # other store error raises instead of reading as "drained".
                if is_missing_table(exc):
                    return 0
                raise

        # 41.4: retire pending ledger rows for papers that have nothing left to
        # hydrate BEFORE counting, so a fully-satisfied ledger stops scheduling
        # zero-work sweeps (which also hold the "another op is active" slot and
        # starve real background ops).
        try:
            from alma.services.corpus_rehydrate import reconcile_satisfied_pending

            reconcile_satisfied_pending(conn)
        except Exception:
            logger.exception("pending-ledger reconcile failed")
        # The author ledger's twin: retire rows no source serves, retry the
        # broken-contract S2 stamps once (ledger 104, Codex review).
        try:
            from alma.services.author_hydrate import reconcile_author_ledger

            author_fix = reconcile_author_ledger(conn)
            if any(author_fix.values()):
                logger.info("author-ledger reconcile: %s", author_fix)
        except Exception:
            logger.exception("author-ledger reconcile failed")
        # The paper side of the same rule: S2 rows answered under an old field
        # list go back to work once, declared in Activity (ledger 117 item 4).
        try:
            from alma.services.s2_dispatch import rearm_old_s2_fields

            rearm_old_s2_fields(conn)
        except Exception:
            logger.exception("S2 field-list re-arm failed")

        papers_pending = _pending("paper_enrichment_status")
        authors_pending = _pending("author_enrichment_status")
        # Coverage-driven metadata orphans (task 47 P9): papers with a missing
        # metadata/abstract gap that were never enqueued — e.g. legacy
        # author-backfill rows predating the enqueue-on-insert. The metadata
        # sweep is coverage-driven (selects FROM papers with a missing-field
        # gap), so triggering it here recovers their abstracts and chains
        # S2→local — "abstract recovery first". Reuse the runner's own candidate
        # count (excludes the exhausted floor → reaches 0 when converged);
        # short-circuit so the fuller scan only runs once the ledger is drained.
        from alma.services.corpus_rehydrate import count_corpus_metadata_candidates

        metadata_work = bool(papers_pending) or count_corpus_metadata_candidates(conn) > 0
        # The paper/author sweeps and the S2 re-arm below talk to providers; the
        # local-fill convergence at the end does not. Ask the admission gate once
        # for the network branches only. No budget here: each sweep already stops
        # itself at the reserve (`make_background_cancel_check`).
        network_refusal = scheduled_network_refusal(conn, budget_source=None)
    finally:
        conn.close()

    if network_refusal is not None:
        if metadata_work or authors_pending:
            log_scheduled_refusal("hydration drain", network_refusal)
        metadata_work = False
        authors_pending = 0

    # Each branch is independent: one that fails does not stop the others, and
    # the run ends `failed` with every failure named instead of "nothing to do".
    failures: list[str] = []
    if metadata_work:
        try:
            from alma.services.corpus_rehydrate import schedule_pending_hydration_sweep

            schedule_pending_hydration_sweep(reason="coverage_drain")
        except Exception as exc:
            logger.exception("coverage hydration drain (papers) failed to schedule")
            failures.append(f"paper hydration sweep not scheduled: {type(exc).__name__}: {exc}")
    if authors_pending:
        try:
            from alma.services.author_hydrate import schedule_pending_author_hydration_sweep

            schedule_pending_author_hydration_sweep(reason="restart_drain")
        except Exception as exc:
            logger.exception("restart hydration drain (authors) failed to schedule")
            failures.append(f"author hydration sweep not scheduled: {type(exc).__name__}: {exc}")

    # Wake the Semantic Scholar dispatcher when stored S2 work is due (ledger 120
    # step 3): a retry clock or a recheck interval that has passed, or work a
    # yielded run left. Only once idle admission passes, which holds only after
    # the metadata sweeps above have drained (an active sweep counts as
    # activity), so S2 runs after metadata, never in competition with it.
    try:
        from alma.services.s2_dispatch import has_due_papers, request_s2_dispatch

        conn2 = open_db_connection()
        try:
            ok, reason = may_background_run(conn2)
            if not ok:
                note_periodic_skip(f"S2 dispatch wake deferred: {reason}")
            elif has_due_papers(conn2):
                if network_refusal is not None:
                    log_scheduled_refusal("S2 dispatch", network_refusal)
                else:
                    request_s2_dispatch(reason="s2_due")
            # The local-fill check has its own cadence: `local_fill_check_periodic`.
        finally:
            conn2.close()
    except Exception as exc:
        logger.exception("S2 dispatch wake failed")
        failures.append(f"S2 dispatch wake failed: {type(exc).__name__}: {exc}")
    if failures:
        return {"status": "failed", "message": "Pending hydration drain: " + "; ".join(failures)}
    return None


def local_fill_check_periodic() -> dict | None:
    """Start the local vector fill when papers can be embedded here (ledger 123).

    Coverage-driven LOCAL convergence (task 47 P9): has-abstract papers still
    missing an active-model vector, whatever the S2 stage did with them.
    `schedule_post_s2_chain` is the canonical local-fill scheduler: it skips when
    the provider is not local SPECTER2 or there are no candidates, and joins a
    running fill (one operation key). When the fill has no candidate left, the
    re-embedding of vectors an older encoder made starts
    (`schedule_local_reencode`, ledger 129). Waits while the background gate refuses.
    """
    from alma.api.deps import open_db_connection
    from alma.services import embedding_chain

    conn = open_db_connection()
    try:
        ok, reason = may_background_run(conn)
        if not ok:
            note_periodic_skip(f"local fill check deferred: {reason}")
            return None
        fill = embedding_chain.schedule_post_s2_chain(conn, trigger_reason="coverage_sweep")
        # Missing vectors first; once none is left, the vectors an older encoder made.
        if fill.get("skipped") == "no_candidates":
            embedding_chain.schedule_local_reencode(conn, trigger_reason="coverage_sweep")
    except Exception as exc:
        logger.exception("local fill check failed")
        return {"status": "failed", "message": f"Local fill check failed: {type(exc).__name__}: {exc}"}
    finally:
        conn.close()
    return None


# ===================================================================
# Public scheduler API
# ===================================================================


def list_jobs() -> list[dict]:
    """List all scheduled jobs with metadata."""
    sched = get_scheduler()
    jobs = []
    with _job_lock:
        for j in sched.get_jobs():
            meta = _job_meta.get(j.id, {})
            jobs.append(
                {
                    "id": j.id,
                    "cron": meta.get("cron"),
                    "action": meta.get("action"),
                    "name": meta.get("name") or j.name,
                    "description": meta.get("description"),
                    "next_run": j.next_run_time.isoformat() if j.next_run_time else None,
                }
            )
    return jobs


def get_job_status(job_id: str) -> dict | None:
    """Get the latest in-memory OR durable status dict for a job.

    Process-isolated graph workers write phase progress through their own
    scheduler module instance. The API process therefore must compare its local
    snapshot with SQLite instead of returning local state unconditionally;
    otherwise Activity stays frozen on the pre-spawn "queued/running" message
    until the parent supervisor writes the terminal status.
    """
    with _job_lock:
        status = dict(_job_status.get(job_id) or {})
    db_status = _load_job_status_from_db(job_id)
    if db_status and str(db_status.get("updated_at") or "") >= str(status.get("updated_at") or ""):
        with _job_lock:
            _job_status[job_id] = dict(db_status)
        return db_status
    return status or None


def find_active_job(operation_key: str) -> dict | None:
    """Read the latest active job by operation key without writing or scheduling.

    Active statuses are ``queued``, ``scheduled``, and ``running``.
    Abandoned rows (`_is_abandoned`: quiet too long with no worker or start
    clock behind them) are excluded without changing them. Startup and the
    periodic orphan sweep own cleanup; stored-data GETs also use this lookup.
    """
    if not operation_key:
        return None
    with _job_lock:
        active = [
            (job_id, dict(st))
            for job_id, st in _job_status.items()
            if st.get("operation_key") == operation_key and st.get("status") in _ACTIVE_STATUSES
        ]
    active.extend((str(st.get("job_id")), st) for st in _load_active_statuses_from_db(operation_key))
    # Liveness is looked up outside `_job_lock`: it asks the scheduler.
    candidates = [(job_id, st) for job_id, st in active if not _is_abandoned({**st, "job_id": job_id})]
    if not candidates:
        return None
    candidates.sort(key=lambda item: str(item[1].get("updated_at") or ""))
    job_id, st = candidates[-1]
    return {"job_id": job_id, **st}


def has_active_job_in_memory(operation_key: str) -> bool:
    """Cheap process-local activity check for read-latency metadata."""

    if not operation_key:
        return False
    with _job_lock:
        return any(
            st.get("operation_key") == operation_key
            and st.get("status") in _ACTIVE_STATUSES
            # A quiet row is still active while its worker runs (a long rebuild).
            and (not _is_stale_active_status(st) or job_id in _job_threads)
            for job_id, st in _job_status.items()
        )


def is_cancellation_requested(job_id: str) -> bool:
    """Return True if cancellation has been requested for a job."""
    st = get_job_status(job_id) or {}
    return bool(st.get("cancel_requested"))


def _raise_if_cancel_checkpoint(job_id: str, *, step: str | None = None) -> None:
    """Stop cooperative runners at the next Activity checkpoint.

    Graceful stops (``cancel_mode == "graceful"``) never raise here: the
    runner keeps control and exits on its own at the next
    ``is_cancellation_requested`` loop boundary, so in-flight work is
    finished and committed instead of aborted mid-unit."""
    if not job_id:
        return
    allowed_steps = {"status", "cancel_requested", "cancelled"}
    if step in allowed_steps:
        return
    st = get_job_status(job_id) or {}
    if str(st.get("cancel_mode") or "hard") == "graceful":
        return
    if st.get("cancel_requested") and str(st.get("status") or "").lower() not in _TERMINAL_STATUSES:
        raise JobCancelled(str(st.get("message") or "Operation cancelled"))


def settle_stray_write(conn: sqlite3.Connection, job_id: str | None, *, after: str) -> bool:
    """After a step that commits its own writes: save and REPORT anything it left unsaved.

    The job-side half of `db_write.save_stray_write`: the write is kept, and the
    job's Activity log gets an error naming the step, so the defect is seen
    instead of the data being dropped when the job closes its connection.
    """
    if not save_stray_write(conn, label=after):
        return False
    if job_id:
        add_job_log(
            job_id,
            f"A write was still unsaved after {after}. It was saved now; "
            "the step must save its own writes (defect, please report).",
            level="ERROR",
            step="stray_write",
            data={"after": after},
        )
    return True


def add_job_log(
    job_id: str,
    message: str,
    *,
    level: str = "INFO",
    step: str | None = None,
    data: dict | None = None,
) -> None:
    """Append a structured log entry for a job."""
    _raise_if_cancel_checkpoint(job_id, step=step)
    safe_message = redact_sensitive_text(message or "")
    safe_data = redact_sensitive_data(data or {})
    entry = {
        "timestamp": utcnow().isoformat(),
        "job_id": job_id,
        "level": (level or "INFO").upper(),
        "step": step,
        "message": safe_message,
        "data": safe_data,
    }
    with _job_lock:
        buf = _job_logs.setdefault(job_id, collections.deque(maxlen=500))
        buf.append(entry)
    _persist_job_log(entry)
    line = f"[{job_id}]"
    if step:
        line += f"[{step}]"
    line += f" {safe_message}"
    lvl = entry["level"]
    if lvl in ("ERROR", "CRITICAL"):
        logger.error(line)
    elif lvl == "WARNING":
        logger.warning(line)
    elif lvl == "DEBUG":
        logger.debug(line)
    else:
        logger.info(line)


def get_job_logs_page(
    job_id: str,
    *,
    limit: int = 100,
    cursor: str | None = None,
) -> tuple[list[dict], str | None, bool]:
    """Return one page of structured logs for a job."""
    safe_limit = max(1, min(limit, 500))
    before_id = _decode_log_cursor(cursor)
    db_page = _load_job_logs_page_from_db(job_id, limit=safe_limit, before_id=before_id)
    if db_page is not None:
        return db_page

    with _job_lock:
        entries = list(_job_logs.get(job_id, collections.deque()))
    if not entries:
        return ([], None, False)

    # In-memory fallback uses an offset cursor against newest-first slices.
    try:
        offset = int(before_id or 0)
    except (TypeError, ValueError):
        # A cursor that is not a number starts the page from the newest entry.
        offset = 0
    reversed_entries = list(reversed(entries))
    page_rev = reversed_entries[offset : offset + safe_limit + 1]
    has_more = len(page_rev) > safe_limit
    page_rev = page_rev[:safe_limit]
    next_cursor = _encode_log_cursor(offset + safe_limit) if has_more else None
    return (list(reversed(page_rev)), next_cursor, has_more)


def set_job_status(job_id: str, **kwargs) -> None:
    """Merge status information for a job.

    This is the one write every terminal status crosses, whether a runner
    stamps it or `schedule_immediate` finalizes it, so a batch outcome is
    settled here and a sweep cannot end green with its failures left in logs.
    """
    kwargs = settle_batch_fields(redact_sensitive_data(kwargs))
    # Inside a periodic run, every operation the runner writes is its child
    # (Activity nests it), and the run learns whether it did any work.
    periodic_run = _PERIODIC_RUN.get()
    if periodic_run is not None and job_id == periodic_run["op_id"]:
        periodic_run = None
    if periodic_run is not None and "status" in kwargs:
        periodic_run["children"][job_id] = str(kwargs["status"])  # type: ignore[index]
    prev_status = None
    prev_message = None
    with _job_lock:
        status = _job_status.get(job_id, {})
        if not status:
            db_status = _load_job_status_from_db(job_id)
            if db_status:
                status = dict(db_status)
        # Only a row the run creates becomes its child: a row that already
        # exists (a user's job the runner re-arms or logs into) keeps its parent.
        if periodic_run is not None and not status:
            kwargs.setdefault("parent_job_id", periodic_run["op_id"])
        existing_status = str(status.get("status") or "").lower()
        incoming_status = str(kwargs.get("status") or "").lower() if "status" in kwargs else ""
        if existing_status in _TERMINAL_STATUSES and incoming_status in _ACTIVE_STATUSES:
            # Inside a periodic run this is a runner reusing a fixed id: its
            # new run would vanish from Activity, so say so above debug
            # (`periodic_run_job_id` names a fresh row; guard:
            # tests/test_periodic_run_id_guard.py).
            logger.log(
                logging.WARNING if periodic_run is not None else logging.DEBUG,
                "Ignoring active-status regression for terminal job %s (%s -> %s)",
                job_id,
                existing_status,
                incoming_status,
            )
            return
        incoming_cancel_request = bool(kwargs.get("cancel_requested"))
        cancellation_requested = bool(status.get("cancel_requested") or incoming_cancel_request)
        if cancellation_requested and existing_status not in _TERMINAL_STATUSES:
            if (
                status.get("cancel_requested")
                and not incoming_cancel_request
                and incoming_status in {"queued", "scheduled", "running"}
                # Graceful stops never abort the runner from inside a status
                # write — the runner exits at its own loop boundary instead.
                and str(status.get("cancel_mode") or "hard") != "graceful"
            ):
                raise JobCancelled(str(status.get("message") or "Operation cancelled"))
            kwargs["cancel_requested"] = True
            if incoming_status in {"queued", "scheduled", "running"}:
                kwargs["status"] = "cancelling"
                kwargs.setdefault("message", "Cancellation requested; stopping at next checkpoint")
            elif incoming_status == "completed":
                kwargs["status"] = "cancelled"
                kwargs.setdefault("finished_at", utcnow().isoformat())
                kwargs.setdefault("message", "Operation cancelled")
        prev_status = status.get("status")
        prev_message = status.get("message")
        status.update(kwargs)
        status.setdefault("job_id", job_id)
        status["updated_at"] = utcnow().isoformat()
        _job_status[job_id] = status
        persisted = dict(status)
    _persist_job_status(job_id, persisted)
    status_changed = ("status" in kwargs) and (kwargs.get("status") != prev_status)
    message_changed = ("message" in kwargs) and (kwargs.get("message") != prev_message)
    status_msg = kwargs.get("message")
    status_val = kwargs.get("status")
    if status_val and status_msg and (status_changed or message_changed):
        add_job_log(
            job_id,
            str(status_msg),
            level="ERROR" if status_val == "failed" else "INFO",
            step="status",
            data={"status": status_val} if status_val else None,
        )
    elif status_val and status_changed:
        add_job_log(
            job_id,
            f"Status changed to {status_val}",
            level="ERROR" if status_val == "failed" else "INFO",
            step="status",
        )
    # A completed/failed/cancelled background operation may have changed corpus
    # health after the HTTP enqueue request's earlier debounce. Reassess once at
    # the terminal boundary. Bookkeeping rows (a periodic run's envelope,
    # Health's own refresh and views) cannot change Health: they never ask.
    if (
        status_changed
        and str(persisted.get("status") or "").lower() in _TERMINAL_STATUSES
        and not is_bookkeeping_operation(persisted.get("operation_key"))
    ):
        try:
            from alma.services.health_snapshots import request_refresh

            request_refresh(delay_seconds=2)
        except Exception:
            logger.debug("Health snapshot terminal refresh unavailable", exc_info=True)


def list_all_job_statuses(
    *,
    status: str | None = None,
    trigger_source: str | None = None,
    since: str | None = None,
    limit: int = _ACTIVITY_STATUS_LIMIT,
    before: tuple[str, str] | None = None,
) -> list[dict]:
    """Return job statuses with optional filtering, newest first.

    The stored rows come pre-filtered and pre-limited from SQL; the live
    in-memory statuses of this process are merged over them (they are newer),
    then the same filters, cursor and limit apply to the union.
    """
    # +1: a full page asks for one more row to know whether another page exists.
    safe_limit = max(1, min(limit, _ACTIVITY_STATUS_LIMIT + 1))
    with _job_lock:
        live = {job_id: dict(st_val) for job_id, st_val in _job_status.items()}
    merged: dict[str, dict] = {}
    # A stored row whose job has a newer live status is replaced by it and may
    # then drop out of the page, so fetch one extra stored row per live status:
    # the page is still full whatever the merge replaces.
    for st in _load_statuses_from_db(
        limit=safe_limit + len(live),
        status=status,
        trigger_source=trigger_source,
        since=since,
        before=before,
    ):
        jid = str(st.get("job_id") or "")
        if jid:
            merged[jid] = st
    for job_id, st_val in live.items():
        existing = merged.get(job_id)
        if not existing:
            merged[job_id] = {"job_id": job_id, **st_val}
            continue
        if str(st_val.get("updated_at") or "") >= str(existing.get("updated_at") or ""):
            merged[job_id] = {"job_id": job_id, **st_val}
    items = list(merged.values())

    if status:
        wanted = status.strip().lower()
        items = [s for s in items if str(s.get("status") or "").lower() == wanted]
    if trigger_source:
        src = trigger_source.strip().lower()
        items = [s for s in items if str(s.get("trigger_source") or "").lower() == src]
    if since:
        since_norm = since.strip()
        items = [s for s in items if str(s.get("updated_at") or "") >= since_norm]
    if before:
        items = [s for s in items if _status_sort_key(s) < before]

    items.sort(key=_status_sort_key, reverse=True)
    return items[:safe_limit]


def list_all_job_statuses_page(
    *,
    status: str | None = None,
    trigger_source: str | None = None,
    since: str | None = None,
    limit: int = 200,
    cursor: str | None = None,
) -> tuple[list[dict], str | None, bool]:
    """Return one page of job statuses with a cursor for older results."""
    safe_limit = max(1, min(limit, _ACTIVITY_STATUS_LIMIT))
    # One row more than the page tells whether an older page exists.
    page = list_all_job_statuses(
        status=status,
        trigger_source=trigger_source,
        since=since,
        limit=safe_limit + 1,
        before=_decode_status_cursor(cursor),
    )
    has_more = len(page) > safe_limit
    page = page[:safe_limit]
    next_cursor: str | None = None
    if has_more and page:
        last = page[-1]
        next_cursor = _encode_status_cursor(
            str(last.get("updated_at") or ""),
            str(last.get("job_id") or ""),
        )
    return (page, next_cursor, has_more)


def dismiss_job_status(job_id: str) -> bool:
    """Remove a job from Activity state and its detailed logs."""
    removed = False
    with _job_lock:
        if job_id in _job_status:
            _job_status.pop(job_id, None)
            removed = True
        if job_id in _job_logs:
            _job_logs.pop(job_id, None)
            removed = True
    removed = _dismiss_job_from_db(job_id) or removed
    return removed


def activity_envelope(
    job_id: str,
    *,
    status: str,
    operation_key: str | None = None,
    message: str | None = None,
    **extra,
) -> dict:
    """Build a canonical async operation response envelope."""
    payload = {
        "status": status,
        "job_id": job_id,
        "operation_id": job_id,
        "activity_url": f"/api/v1/activity/{job_id}/logs",
    }
    if operation_key:
        payload["operation_key"] = operation_key
    if message:
        payload["message"] = message
    payload.update(extra)
    return payload


#: The fallback resume clock of a paused background run when the idle wait
#: cannot be read (the Settings knob is the normal source).
_DEFAULT_RESUME_DELAY_SECONDS = 180.0


def defer_job(
    job_id: str,
    resume: Callable[[], object],
    *,
    reason: str,
    message: str,
    result: dict | None = None,
    delay_seconds: float | None = None,
) -> str:
    """End a run that PAUSED as ``scheduled`` with a resume clock, and book the resume.

    A background run that yields to the user has not finished: ending it
    ``completed`` read as done and left the rest to whoever drained next (118
    ingest defect #11). Here the row stays ``scheduled`` (active, visible in
    Activity, cancellable), its message and ``result.resume_at`` name the time,
    and the scheduler runs ``resume`` under the SAME job id at that time. A
    resumed run that must yield again defers again; one that finishes ends the
    row as usual. ``delay_seconds`` defaults to the idle wait (Settings).

    Returns the ISO time of the resume.
    """
    delay = delay_seconds
    if delay is None:
        try:
            from alma.api.deps import open_db_connection
            from alma.services.background_settings import get_idle_wait_seconds

            conn = open_db_connection()
            try:
                delay = get_idle_wait_seconds(conn)
            finally:
                conn.close()
        except sqlite3.Error as exc:
            # The pause must still book its resume: when the configured idle
            # wait cannot be read, the shipped wait is used and the log says so.
            logger.warning(
                "Job %s: idle wait unreadable (%s); resuming after the default %ss",
                job_id,
                exc,
                _DEFAULT_RESUME_DELAY_SECONDS,
            )
            delay = _DEFAULT_RESUME_DELAY_SECONDS
    resume_at = utcnow() + timedelta(seconds=max(1.0, float(delay)))
    payload = dict(result or {})
    payload.update({"abort_reason": reason, "resume_at": resume_at.isoformat()})
    text = f"{message} (resumes at {resume_at.strftime('%H:%M')} UTC)"
    payload["message"] = text
    set_job_status(job_id, status="scheduled", message=text, result=payload)
    add_job_log(
        job_id,
        text,
        step="deferred",
        data={"abort_reason": reason, "resume_at": resume_at.isoformat()},
    )
    run_job_later(job_id, resume, delay_seconds=delay)
    return resume_at.isoformat()


def run_job_later(job_id: str, func: Callable[[], object], *, delay_seconds: float) -> None:
    """Run ``func`` as ``job_id`` (through `schedule_immediate`) after ``delay_seconds``.

    The one clock for "this operation continues later": a paused run's resume
    (`defer_job`) and a follow-on that must wait for a provider's retry clock
    (`job_envelope.schedule_with_envelope(start_after=...)`). The job's row is
    the caller's to write (``scheduled``, with ``result.resume_at``).
    """
    run_at = machine_now() + timedelta(seconds=max(1.0, float(delay_seconds)))
    get_scheduler().add_job(
        _start_after_clock,
        trigger=DateTrigger(run_date=run_at),
        args=[job_id, func],
        id=_start_clock_id(job_id),
        replace_existing=True,
        misfire_grace_time=3600,
    )


def _start_after_clock(job_id: str, func: Callable[[], object]) -> bool:
    """The start clock of ``job_id`` has fired: hand the job to a worker.

    The row has been quiet for the whole wait and its clock is gone once this
    returns, so a `scheduled` row is stamped `queued` first. That gives it the
    grace of any freshly queued job while it waits for a free worker; without
    the stamp the orphan sweep could close it between the clock and the worker.
    A row cancelled during the wait is left as it is (`schedule_immediate`'s
    wrapper ends it).
    """
    if (get_job_status(job_id) or {}).get("status") == "scheduled":
        set_job_status(job_id, status="queued")
    return schedule_immediate(job_id, func)


def _is_deferred(status: dict) -> bool:
    """A row `defer_job` parked: ``scheduled`` with a resume clock in its result."""
    result = status.get("result")
    return status.get("status") == "scheduled" and isinstance(result, dict) and bool(result.get("resume_at"))


def schedule_immediate(job_id: str, func, *args, **kwargs) -> bool:
    """Schedule a function to run immediately in the background."""
    sched = get_scheduler()

    # Ensure every immediate job appears in Activity even if the function
    # itself does not emit status updates.
    existing = get_job_status(job_id) or {}
    if not existing:
        set_job_status(
            job_id,
            status="scheduled",
            message=f"Scheduled: {job_id}",
            started_at=utcnow().isoformat(),
        )

    def _wrapped():
        # Register the worker thread *before* anything else so a concurrent
        # `kill_job_thread(job_id)` can inject JobCancelled even if the job
        # is still in the pre-run set_job_status / DB roundtrip below. The same
        # block scopes the job's outgoing calls (`owns_job_thread`).
        with owns_job_thread(job_id):
            # Bound this job's nested fan-out (any ThreadPoolExecutor it spawns) to
            # its policy budget for the duration of the runner. Visible only to
            # `core.concurrency.bounded_thread_pool` calls on this worker thread, so
            # interactive request-path fan-out is untouched. Resolved from the job's
            # own operation_key — fail-open (no clamp) when unclassified.
            operation_key = (get_job_status(job_id) or {}).get("operation_key")
            try:
                with enter_job_fanout(operation_key):
                    _run_job_body()
            except JobCancelled:
                set_job_status(
                    job_id,
                    status="cancelled",
                    cancel_requested=True,
                    finished_at=utcnow().isoformat(),
                    message="Operation cancelled",
                    result={"success": False, "cancelled": True},
                )
            except Exception as exc:
                logger.exception("Immediate job %s failed: %s", job_id, exc)
                set_job_status(
                    job_id,
                    status="failed",
                    finished_at=utcnow().isoformat(),
                    error=str(exc),
                    message=f"Failed: {str(exc)[:300]}",
                )
                raise

    def _run_job_body():
        # The actual run, executed inside the fan-out budget context above.
        # Exceptions propagate to _wrapped (JobCancelled / failure handling +
        # thread unregister live there, around the budget context).
        st = get_job_status(job_id) or {}
        if st.get("status") == "cancelled" or st.get("cancel_requested"):
            set_job_status(
                job_id,
                status="cancelled",
                finished_at=utcnow().isoformat(),
                message=st.get("message") or f"Cancelled: {job_id}",
            )
            return
        if st.get("status") in ("scheduled", "queued", "running", None):
            set_job_status(
                job_id,
                status="running",
                started_at=st.get("started_at") or utcnow().isoformat(),
                message=st.get("message") or f"Running: {job_id}",
            )
        result = func(*args, **kwargs)
        st_after = get_job_status(job_id) or {}
        # A cancel is what someone ASKED for (`cancel_requested`, set by the
        # Stop button or a kill). A `cancelled` row the runner wrote on its own
        # is that runner's ending and is kept below like `completed`/`failed`:
        # reading it as a user cancel stamped `cancel_requested` and replaced the
        # runner's message with "Operation cancelled" (ledger 109 live check: a
        # sweep that paused for the user read as stopped by the user).
        if st_after.get("cancel_requested") or st_after.get("status") == "cancelling":
            cancel_result = {
                "success": False,
                "cancelled": True,
                "message": "Operation cancelled",
            }
            if isinstance(result, dict):
                cancel_result.update(result)
                cancel_result["cancelled"] = True
                cancel_result["success"] = False
            set_job_status(
                job_id,
                status="cancelled",
                cancel_requested=True,
                finished_at=utcnow().isoformat(),
                message="Operation cancelled",
                result=cancel_result,
            )
        elif _is_deferred(st_after):
            # The runner paused and booked its own resume (`defer_job`): the
            # row stays `scheduled` until that run ends it.
            pass
        elif st_after.get("status") not in _TERMINAL_STATUSES:
            # Terminal-message contract: prefer a runner-provided
            # `message` in the return dict; otherwise fall back to a
            # bland default.  Pre-2026-04-25 we read whatever
            # `message` was on the latest in-progress
            # `set_job_status` call, which left every Activity row
            # stuck on a stale running line ("Recomputing author
            # centroid", "Fetching SPECTER2 vectors for 4 papers"…)
            # even though the job had moved on.  Runners that want a
            # specific terminal message return
            # `{..., "message": "Refreshed N → M new"}`.
            done_message: str | None = None
            if isinstance(result, dict):
                candidate = result.get("message")
                if isinstance(candidate, str) and candidate.strip():
                    done_message = candidate.strip()
            # A batch result writes its own headline in `set_job_status`.
            has_batch = isinstance(result, dict) and "batch" in result
            if not done_message and not has_batch:
                done_message = f"Completed: {job_id}"
            # A runner that found nothing to change says so as the periodic
            # envelope reads it (`{"status": "noop", ...}`): its row ends
            # `noop`, which Activity folds, and older ones are pruned.
            idle = isinstance(result, dict) and result.get("status") == "noop"
            payload = {
                "status": "noop" if idle else "completed",
                "finished_at": utcnow().isoformat(),
                "message": done_message,
            }
            if isinstance(result, dict):
                payload["result"] = result
            set_job_status(job_id, **payload)
            if idle and st_after.get("operation_key"):
                prune_noop_rows(str(st_after["operation_key"]))

    if os.getenv("PYTEST_CURRENT_TEST"):
        # Tests normally run immediate jobs inline so a single call can exercise
        # the whole chain. Save/insert-contract tests opt OUT with
        # ALMA_TEST_DEFER_JOBS=1: the job is left queued (exactly as a
        # backgrounded production run would be at this instant) instead of
        # running synchronously in the request thread — which otherwise fans out
        # the hydration chain inline (slow + SQLite write contention). This is
        # test-execution config, not a mock: nothing about the job is faked, it
        # simply isn't run yet, matching prod's async scheduler.
        if os.getenv("ALMA_TEST_DEFER_JOBS") == "1":
            logger.info("Deferring immediate job %s (ALMA_TEST_DEFER_JOBS)", job_id)
            return True
        logger.info("Running immediate job %s inline under pytest", job_id)
        _wrapped()
        return True

    sched.add_job(
        _wrapped,
        trigger=DateTrigger(run_date=machine_now()),
        id=job_id,
        replace_existing=True,
    )
    logger.info("Scheduled immediate job %s", job_id)
    return True


def reschedule_discovery_refresh(enabled: bool, interval_hours: int) -> None:
    """Update or remove the periodic recommendation refresh job.

    The job runs only when auto-refresh is opted in (`enabled`) AND the
    interval is > 0. Called live from the discovery-settings PUT handler so a
    toggle/interval change takes effect without a restart.

    Args:
        enabled: Whether discovery auto-refresh is opted in.
        interval_hours: Refresh interval in hours. 0 = disabled.
    """
    register_interval_job(
        get_scheduler(),
        job_id="refresh_recommendations",
        func=refresh_recommendations_periodic,
        name="Periodic recommendation refresh",
        description=f"Refreshes discovery recommendations every {interval_hours}h",
        enabled=enabled,
        interval_hours=interval_hours,
    )


def reschedule_feed_refresh(enabled: bool, interval_hours: int) -> None:
    """Update or remove the periodic feed-inbox refresh job.

    Symmetric to `reschedule_discovery_refresh`. The job runs only when feed
    auto-refresh is opted in (`enabled`) AND the interval is > 0. Called live
    from the feed-settings PUT handler.

    Args:
        enabled: Whether feed auto-refresh is opted in.
        interval_hours: Refresh interval in hours. 0 = disabled.
    """
    register_interval_job(
        get_scheduler(),
        job_id="refresh_feed_inbox",
        func=refresh_feed_inbox_periodic,
        name="Periodic feed refresh",
        description=f"Refreshes the feed inbox every {interval_hours}h",
        enabled=enabled,
        interval_hours=interval_hours,
        # A manual full refresh satisfies the cadence too, and a refused
        # periodic run writes no Feed row, so Feed anchors on its own rows.
        anchor_keys=FEED_REFRESH_OPERATION_KEYS,
    )
