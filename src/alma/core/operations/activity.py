"""Persistence helpers for operation lifecycle and logs."""

from __future__ import annotations

import json
import logging
import sqlite3
import uuid
from collections.abc import Callable, Sequence
from typing import Any

from alma.core.db_retry import commit_with_retry
from alma.core.redaction import redact_sensitive_data, redact_sensitive_text
from alma.core.sql_helpers import is_missing_table
from alma.core.time import utcnow
from alma.core.utils import json_dumps_safe

from .models import OperationContext

logger = logging.getLogger(__name__)


def write_lifecycle(
    db: sqlite3.Connection,
    write: Callable[[], None],
    *,
    label: str,
) -> None:
    """Persist one Activity row of a synchronous operation through the gate.

    The request's own connection takes the same queue as every other writer. A
    bare write here waits inside `busy_timeout` instead, and when a background
    unit holds the lock past 30 s the row is lost and the request answers 503.

    Writes a handler left open on ``db`` are committed first, on purpose: the
    unit starts with a rollback, and those writes hold the SQLite lock, so
    waiting for the gate with them open could block the gate's holder.
    Inside a caller's unit this only stages the row and that unit commits it.
    """
    from alma.core.db_write import gate_held_by_current_thread, run_write_unit

    if gate_held_by_current_thread():
        write()
        return
    if db.in_transaction:
        commit_with_retry(db, label=label)
    run_write_unit(db, write, label=label)


def persist_operation_status(
    db: sqlite3.Connection,
    ctx: OperationContext,
    *,
    processed: int | None = None,
    total: int | None = None,
    current_author: str | None = None,
    cancel_requested: bool = False,
    metadata: dict[str, Any] | None = None,
) -> None:
    """Upsert one lifecycle snapshot into operation_status."""
    # Every foreground Activity row crosses here, and rows travel in backups.
    error_value: str | None = None
    if ctx.error is not None:
        error_value = json_dumps_safe(redact_sensitive_data(ctx.error))

    result_json = (
        json_dumps_safe(redact_sensitive_data(ctx.result)) if ctx.result is not None else None
    )
    metadata_json = json_dumps_safe(redact_sensitive_data(metadata)) if metadata else None

    db.execute(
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
            ctx.operation_id,
            ctx.status,
            redact_sensitive_text(ctx.message or "") or ctx.message,
            error_value,
            ctx.started_at,
            ctx.finished_at,
            utcnow().isoformat(),
            processed,
            total,
            current_author,
            ctx.operation_key,
            ctx.trigger_source,
            1 if cancel_requested else 0,
            result_json,
            metadata_json,
        ),
    )


def record_foreground_action(
    db: sqlite3.Connection,
    *,
    operation_key: str,
    message: str,
    result: dict[str, Any] | None = None,
    job_id: str | None = None,
    status: str = "completed",
) -> str:
    """Record ONE Activity entry for a synchronous foreground action.

    A user action that runs inside the request (no background-job envelope —
    an author "…"-menu action, a Signal Lab purge, attaching a PDF) still has
    to be visible and auditable in Activity. This writes a single finished
    ``operation_status`` row; ``list_all_job_statuses`` merges that table into
    the Activity list, so its ``message`` and structured ``result`` show up.

    Written through the request's OWN gated ``db`` connection inside a short
    ``run_write_unit`` — never the scheduler's second connection, whose plain
    ``BEGIN DEFERRED`` loses the read→write upgrade race under a burst of
    near-simultaneous actions and silently drops the row (lessons:
    "Activity/status rows for foreground actions go through the GATED
    connection").

    Call it AFTER the action's own write unit has returned: it commits as its
    own independent unit, and it is best-effort — a logging failure is logged
    at debug and never reaches the user's action. Returns the job id, so a
    caller can hand it back to the client. ``job_id`` lets a caller that
    already owns one (its application layer logged lines under it) make the
    status row and those lines ONE Activity entry.
    """
    from alma.core.db_write import run_write_unit

    now = utcnow().isoformat()
    namespace = operation_key.split(".", 1)[0].split(":", 1)[0] or "action"
    jid = job_id or f"{namespace}_action_{uuid.uuid4().hex[:10]}"
    ctx = OperationContext(
        operation_key=operation_key,
        trigger_source="user",
        actor="api_user",
        correlation_id=jid,
        operation_id=jid,
        started_at=now,
        finished_at=now,
        status=status,
        message=message,
        result=result,
    )
    try:
        run_write_unit(
            db,
            lambda: persist_operation_status(db, ctx),
            label=f"activity:{operation_key}",
        )
    except sqlite3.Error as exc:
        # The action itself succeeded; its Activity row could not be stored.
        logger.warning("Activity row for %s not stored: %s", operation_key, exc)
    return jid


def last_completed_result(db: sqlite3.Connection, operation_key: str) -> dict | None:
    """The result of the newest completed row for an operation key, or None.

    None also when that row stored no result. The newest is by finish time,
    by last update for a row that has none.
    """
    row = db.execute(
        """
        SELECT result_json FROM operation_status
        WHERE operation_key = ? AND status = 'completed'
        ORDER BY COALESCE(finished_at, updated_at) DESC
        LIMIT 1
        """,
        (operation_key,),
    ).fetchone()
    if row is None or not row[0]:
        return None
    return json.loads(row[0])


def latest_completed_window(
    db: sqlite3.Connection, keys: Sequence[str], prefixes: Sequence[str] = ()
) -> tuple[str | None, str | None]:
    """Start and finish of the latest successful run among some operations.

    A run counts when it completed or was a no-op and has both timestamps.
    ``keys`` match ``operation_key`` exactly and ``prefixes`` match its start
    (one per-item family such as ``feed.monitor.refresh:``). Returns
    ``(None, None)`` when no run qualifies or the store has no
    ``operation_status`` table yet.
    """
    # Build one OR over the exact keys and the key prefixes.
    clauses = []
    params: list[str] = []
    if keys:
        clauses.append(f"operation_key IN ({', '.join('?' for _ in keys)})")
        params.extend(keys)
    for prefix in prefixes:
        clauses.append("operation_key LIKE ?")
        params.append(f"{prefix}%")
    if not clauses:
        raise ValueError("latest_completed_window needs at least one key or prefix")
    try:
        row = db.execute(
            f"""
            SELECT started_at, finished_at
            FROM operation_status
            WHERE status IN ('completed', 'noop')
              AND COALESCE(started_at, '') <> ''
              AND COALESCE(finished_at, '') <> ''
              AND ({' OR '.join(clauses)})
            ORDER BY finished_at DESC
            LIMIT 1
            """,
            params,
        ).fetchone()
    except sqlite3.OperationalError as exc:
        # A fresh store without the table has no run yet; any other error raises.
        if not is_missing_table(exc):
            raise
        return None, None
    if not row:
        return None, None
    # Blank timestamps read as None, so callers never compare an empty string.
    return str(row[0] or "").strip() or None, str(row[1] or "").strip() or None


def persist_operation_log(
    db: sqlite3.Connection,
    *,
    operation_id: str,
    level: str = "INFO",
    step: str | None = None,
    message: str,
    data: dict[str, Any] | None = None,
) -> None:
    """Append a single lifecycle log row into operation_logs."""
    db.execute(
        """
        INSERT INTO operation_logs (job_id, timestamp, level, step, message, data_json)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        (
            operation_id,
            utcnow().isoformat(),
            level,
            step,
            redact_sensitive_text(message),
            json_dumps_safe(redact_sensitive_data(data or {})),
        ),
    )


def persist_step(
    db: sqlite3.Connection,
    ctx: OperationContext,
    *,
    step: str,
    message: str,
    level: str = "INFO",
    data: dict[str, Any] | None = None,
    processed: int | None = None,
    total: int | None = None,
) -> None:
    """Write an operation's status snapshot and one log line as one gated unit.

    The one step write of a synchronous operation: its intermediate steps
    (``OperationContext.log_step``) and its lifecycle edges
    (``OperationRunner``) both go through it.

    Parameters
    ----------
    db : sqlite3.Connection
        The request's own connection.
    ctx : OperationContext
        The operation whose status row is upserted.
    step, message, level, data
        The log line (``persist_operation_log``).
    processed, total : int or None
        Progress counts for the status row, when known.
    """

    def _write() -> None:
        persist_operation_status(db, ctx, processed=processed, total=total)
        persist_operation_log(
            db,
            operation_id=ctx.operation_id,
            level=level,
            step=step,
            message=message,
            data=data,
        )

    write_lifecycle(db, _write, label=f"operation {step}")
