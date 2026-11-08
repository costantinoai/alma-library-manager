"""The Alerts runners: one digest evaluation, and the hourly sweep of due digests.

``run_alert_evaluation`` is THE runner for one evaluation, whichever trigger
started it: the manual ``POST /alerts/{id}/evaluate`` schedules it, and the
sweep calls it once per due digest as a child of its own Activity row. Before
2026-11-08 the route and the sweep each had their own copy, and they disagreed
on what a failed delivery was.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from typing import Any

from alma.core.db_write import write_section
from alma.core.operations.batch_outcome import batch_outcome
from alma.core.time import utcnow

logger = logging.getLogger(__name__)


def alert_check_interval_minutes() -> int:
    """Minutes between sweeps, from ``ALERT_CHECK_INTERVAL_HOURS`` (default 1)."""
    try:
        return max(1, int(os.getenv("ALERT_CHECK_INTERVAL_HOURS", "1"))) * 60
    except (ValueError, TypeError):
        return 60


def _schedule_config(alert: dict) -> dict:
    """The stored ``schedule_config`` as a dict; anything unreadable is no config."""
    try:
        parsed = json.loads(alert.get("schedule_config") or "null")
    except (TypeError, ValueError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _delivery_message(name: str, evaluated: dict) -> tuple[bool, str, str | None]:
    """``(ok, message, error)`` for one evaluation, from its per-channel results.

    ``ok`` only when every channel either sent or had nothing new; each other
    channel keeps its reason. A digest where NO channel could deliver (none
    ticked, or every one skipped) is held by the runner, not failed
    (:func:`_held_without_channel`).
    """
    sent = int(evaluated.get("papers_sent") or 0)
    new = int(evaluated.get("papers_new") or 0)
    channel_results = evaluated.get("channel_results") or {}
    results = channel_results if isinstance(channel_results, dict) else {}
    statuses = [str(result.get("status") or "") for result in results.values()]
    # A switched-off or unset channel ("skipped") is the user's choice, not a
    # refused send: the evaluation is ok when no channel failed and at least one
    # active channel sent or had nothing new. All skipped (or none) is held by
    # the runner.
    ok = "failed" not in statuses and any(value in ("sent", "empty") for value in statuses)
    problems = [
        f"{channel}: {result.get('error') or result.get('status')}"
        for channel, result in results.items()
        if str(result.get("status") or "") not in ("sent", "empty")
    ]
    error = "; ".join(problems) or (None if statuses else "the alert has no delivery channel")

    skipped_note = f" (skipped: {error})" if ok and error else ""
    if ok and sent:
        message = f"Sent {sent} new paper(s) for '{name}'{skipped_note}"
    elif ok:
        message = f"No new papers for '{name}'{skipped_note}"
    elif sent:
        message = f"Sent {sent} new paper(s) for '{name}', but delivery failed on {error}"
    elif "failed" in statuses:
        message = f"Digest delivery failed for '{name}': {error}"
    elif "skipped" in statuses:
        message = f"Digest delivery skipped for '{name}': {error}"
    else:
        message = f"Evaluated alert '{name}': {new} new, {sent} sent; {error}"
    return ok, message, error


def _held_without_channel(evaluated: dict) -> bool:
    """True when no channel sent or refused: none ticked, or each one skipped."""
    channel_results = evaluated.get("channel_results") or {}
    results = channel_results if isinstance(channel_results, dict) else {}
    statuses = [str(result.get("status") or "") for result in results.values()]
    return all(value == "skipped" for value in statuses)


def run_alert_evaluation(
    alert_id: str,
    *,
    job_id: str,
    trigger_source: str,
    parent_job_id: str | None = None,
) -> dict[str, Any]:
    """Evaluate one digest as one Activity operation, and end it explicitly.

    THE runner for a digest evaluation: the manual route schedules it, and the
    sweep calls it inline with ``parent_job_id`` set to its own row, so Activity
    nests each digest under the sweep. Opens its own connection: it runs on a
    scheduler thread, never on a request's.

    The row ends ``completed`` when every channel sent or had nothing new, and
    ``failed`` with each channel's reason otherwise. A failed delivery is a
    terminal state for this evaluation with a stated retry: ``evaluate_digest``
    records a dedup row only for a channel that delivered, so the undelivered
    papers go out at the digest's next slot (``result["retry_at"]``), or at the
    next manual evaluation for a manual digest.

    Returns the evaluation result with ``ok``, ``message`` and ``retry_at``.
    """
    from alma.addons.alerts import service as alerts_app
    from alma.api.deps import open_db_connection
    from alma.api.scheduler import get_job_status, set_job_status

    lineage = {"parent_job_id": parent_job_id} if parent_job_id else {}

    def _end(status: str, message: str, error: str | None, result: dict) -> dict:
        set_job_status(
            job_id,
            status=status,
            finished_at=utcnow().isoformat(),
            message=message,
            error=error,
            result=result,
            **lineage,
        )
        return result

    started_at = (get_job_status(job_id) or {}).get("started_at") or utcnow().isoformat()
    set_job_status(
        job_id,
        status="running",
        operation_key=f"alerts.evaluate:{alert_id}",
        trigger_source=trigger_source,
        started_at=started_at,
        message=f"Evaluating alert {alert_id}",
        **lineage,
    )

    conn = None
    try:
        conn = open_db_connection()
        alert_row = conn.execute(
            "SELECT name, schedule, schedule_config FROM alerts WHERE id = ?", (alert_id,)
        ).fetchone()
        alert = dict(alert_row) if alert_row else None
        evaluated = (
            asyncio.run(alerts_app.evaluate_digest(conn, alert_id, trigger_source=trigger_source))
            if alert is not None
            else None
        )
    except Exception as exc:
        # The read, send or record phase raised: nothing says which papers went
        # out, so this is a loud failure, not a delivery outcome.
        logger.exception("Evaluating alert %s failed", alert_id)
        error = f"{type(exc).__name__}: {exc}"
        message = f"Evaluating alert {alert_id} failed: {error}"
        return _end(
            "failed",
            message,
            error,
            {"alert_id": alert_id, "ok": False, "message": message, "retry_at": None},
        )
    finally:
        if conn is not None:
            conn.close()

    if alert is None or evaluated is None:
        message = f"Alert {alert_id} not found"
        return _end(
            "failed",
            message,
            "Alert not found",
            {"alert_id": alert_id, "ok": False, "message": message, "retry_at": None},
        )

    name = str(alert.get("name") or alert_id)
    ok, message, error = _delivery_message(name, evaluated)
    if not ok and _held_without_channel(evaluated):
        # No channel could deliver (none ticked, or each switched off / not set
        # up): nothing was refused and nothing is retried until a channel is
        # active, so this run is held with its reason, not a failed delivery.
        # Health names a digest without an active sender separately.
        message = f"Digest '{name}' held: no active delivery channel ({error})"
        return _end(
            "noop",
            message,
            None,
            {**evaluated, "ok": False, "held": True, "message": message, "retry_at": None},
        )
    retry_at: str | None = None
    if not ok:
        slot = alerts_app.next_slot(
            str(alert.get("schedule") or ""), _schedule_config(alert), utcnow()
        )
        retry_at = slot.isoformat() if slot else None
        message += (
            f". Undelivered papers are retried at the next slot, {retry_at}"
            if retry_at
            else ". Undelivered papers are retried at the next evaluation"
        )
    return _end(
        "completed" if ok else "failed",
        message,
        None if ok else error,
        {**evaluated, "ok": ok, "message": message, "retry_at": retry_at},
    )


def _due_alert_ids() -> tuple[list[str], int]:
    """``(ids of the digests due now, enabled non-manual digests)``, read once."""
    from alma.addons.alerts import service as alerts_app
    from alma.api.deps import open_db_connection

    conn = open_db_connection()
    try:
        rows = conn.execute(
            "SELECT id, schedule, schedule_config, last_evaluated_at FROM alerts "
            "WHERE enabled = 1 AND schedule != 'manual'"
        ).fetchall()
    except Exception as exc:
        # The add-on creates its tables when it is switched on, and this job
        # runs only while it is on: an unreadable table is a failure, and the
        # row must end, not stay `running`.
        raise RuntimeError(f"Cannot read the alerts table: {exc}") from exc
    finally:
        conn.close()

    now = utcnow()
    due = [
        str(row["id"])
        for row in rows
        if alerts_app.is_due(
            schedule=str(row["schedule"] or "").strip().lower(),
            schedule_config=_schedule_config(dict(row)),
            last_evaluated_at=str(row["last_evaluated_at"] or "").strip() or None,
            now=now,
        )
    ]
    return due, len(rows)


def _prune_alert_history() -> int:
    """Trim history past retention in one gated write section."""
    from alma.addons.alerts import service as alerts_app
    from alma.api.deps import open_db_connection

    conn = open_db_connection()
    try:
        with write_section(conn, label="alerts.prune_history"):
            return alerts_app.prune_alert_history(conn)
    finally:
        conn.close()


def evaluate_scheduled_alerts() -> None:
    """Sweep all enabled, non-manual digests and evaluate the due ones.

    Each due digest is a child operation (``run_alert_evaluation`` with this
    sweep's id as its parent). The sweep's result carries a batch outcome, so
    it ends ``completed`` when every evaluated digest delivered, "Partial: …"
    when some failed, and ``failed`` when all of them did.
    """
    from alma.api.scheduler import add_job_log, periodic_run_job_id, set_job_status

    # A fresh row per sweep, like the core periodic runners: a fixed id could
    # not restart (`set_job_status` ignores `running` after a terminal status
    # and keeps the first `started_at`), and an existing row keeps its parent,
    # so the sweep never nested under its periodic run again.
    job_id = periodic_run_job_id("periodic_alert_evaluation")
    operation_key = "alerts.evaluate_scheduled"
    set_job_status(
        job_id,
        status="running",
        trigger_source="scheduler",
        operation_key=operation_key,
        started_at=utcnow().isoformat(),
        message="Evaluating scheduled alerts",
    )
    logger.info("Starting scheduled alert evaluation sweep")
    try:
        due, total = _due_alert_ids()

        evaluated = failed = sent_total = failed_papers = 0
        for alert_id in due:
            outcome = run_alert_evaluation(
                alert_id,
                job_id=f"{job_id}_alert_{alert_id[:12]}",
                trigger_source="scheduler",
                parent_job_id=job_id,
            )
            evaluated += 1
            failed += 0 if (outcome.get("ok") or outcome.get("held")) else 1
            sent_total += int(outcome.get("papers_sent") or 0)
            failed_papers += int(outcome.get("papers_failed") or 0)

        # Retention: trim history older than the application-defined window
        # (kept well above the 90-day Insights trend horizon).
        pruned = _prune_alert_history()
        if pruned:
            logger.info("Pruned %d alert_history rows past retention", pruned)

        set_job_status(
            job_id,
            status="completed",
            trigger_source="scheduler",
            operation_key=operation_key,
            finished_at=utcnow().isoformat(),
            message="Scheduled alert evaluation complete",
            result={
                "evaluated": evaluated,
                "due": len(due),
                "total": total,
                "papers_sent": sent_total,
                "papers_failed": failed_papers,
                "history_pruned": pruned,
                "batch": batch_outcome(attempted=evaluated, failed=failed, noun="alerts"),
            },
        )

    except Exception as exc:
        logger.exception("Fatal error in evaluate_scheduled_alerts")
        set_job_status(
            job_id,
            status="failed",
            trigger_source="scheduler",
            operation_key=operation_key,
            finished_at=utcnow().isoformat(),
            message="Scheduled alert evaluation failed",
            error=f"{type(exc).__name__}: {exc}",
        )
        add_job_log(
            job_id, f"Fatal error: {type(exc).__name__}: {exc}", step="fatal", level="error"
        )
