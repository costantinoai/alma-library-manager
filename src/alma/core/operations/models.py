"""Typed models for operation lifecycle tracking."""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from typing import Any, Literal

from alma.core.time import utcnow_iso

OperationStatus = Literal[
    "queued",
    "running",
    "completed",
    "failed",
    "cancelled",
    "noop",
]

TerminalOperationStatus = Literal["completed", "failed", "cancelled", "noop"]
TriggerSource = Literal["user", "scheduler", "system"]


@dataclass(slots=True)
class OperationContext:
    """Canonical operation context shared across layers."""

    operation_key: str
    trigger_source: TriggerSource
    actor: str
    correlation_id: str
    operation_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    requested_at: str = field(default_factory=utcnow_iso)
    started_at: str | None = None
    finished_at: str | None = None
    status: OperationStatus = "queued"
    message: str | None = None
    result: dict[str, Any] | None = None
    error: dict[str, Any] | None = None
    _db: Any = field(default=None, repr=False)

    def log_step(
        self,
        step: str,
        message: str,
        *,
        data: dict[str, Any] | None = None,
        processed: int | None = None,
        total: int | None = None,
    ) -> None:
        """Log an intermediate step and update the operation's status message.

        Call from inside operation handlers to provide visible progress.
        """
        if self._db is None:
            return
        from .activity import persist_step

        self.message = message
        persist_step(
            self._db, self, step=step, message=message, data=data, processed=processed, total=total
        )

    def to_envelope(self) -> dict[str, Any]:
        """Serialize operation state to a response envelope."""
        return {
            "job_id": self.operation_id,
            "operation_id": self.operation_id,
            "operation_key": self.operation_key,
            "trigger_source": self.trigger_source,
            "actor": self.actor,
            "requested_at": self.requested_at,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "status": self.status,
            "message": self.message,
            "result": self.result,
            "error": self.error,
            "correlation_id": self.correlation_id,
            "activity_url": f"/api/v1/activity/{self.operation_id}/logs",
        }


@dataclass(slots=True)
class OperationOutcome:
    """Normalized terminal outcome returned by operation handlers."""

    status: TerminalOperationStatus = "completed"
    message: str | None = None
    result: dict[str, Any] | None = None
    error: dict[str, Any] | None = None


class ActivityJobContext:
    """Job context whose ``log_step`` reports to a scheduler job's Activity row and log.

    The scheduler-backed counterpart of :class:`OperationContext`, for work that
    runs as a scheduler job (``alma.api.scheduler``) rather than through the
    operation runner. Each step is one log line; what it also writes on the
    job's status row depends on who owns that row.

    Parameters
    ----------
    job_id : str
        The scheduler job to report on. Empty means no job: nothing is written.
    row_update : {"message", "counts", "none"}
        What a step writes on the job's status row. ``"message"``: the step's
        message and its ``processed``/``total`` counts, for a job the context
        owns. ``"counts"``: only the counts, when the job's message belongs to
        the caller (a maintenance run). ``"none"``: nothing, when the caller
        reports its own progress over several sub-runs (the periodic author
        suggestion refresh).
    step_prefix : str
        Prefixed to every step name in the log, to tell sub-runs apart.
    """

    def __init__(
        self,
        job_id: str,
        *,
        row_update: Literal["message", "counts", "none"] = "message",
        step_prefix: str = "",
    ):
        self.job_id = str(job_id or "").strip()
        self.row_update = row_update
        self.step_prefix = step_prefix

    def log_step(
        self,
        step: str,
        message: str,
        *,
        data: dict[str, Any] | None = None,
        processed: int | None = None,
        total: int | None = None,
        level: str = "INFO",
    ) -> None:
        """Persist one step of a background job into Activity.

        ``level`` marks a step that went wrong but did not end the job (a
        source that was down, a candidate that was rejected) so it stands out
        in the Activity log without failing the operation.
        """
        # No job, no Activity row to write to.
        if not self.job_id:
            return
        from alma.api.scheduler import add_job_log, set_job_status

        # The status row gets what this context owns of it (see ``row_update``).
        payload: dict[str, Any] = {}
        if self.row_update == "message":
            payload["message"] = message
        if self.row_update != "none":
            if processed is not None:
                payload["processed"] = processed
            if total is not None:
                payload["total"] = total
        if payload:
            set_job_status(self.job_id, **payload)
        # Every step is one log line.
        add_job_log(self.job_id, message, level=level, step=self.step_prefix + step, data=data)


def log_job_step(ctx: OperationContext | None, step: str, message: str, **kwargs: Any) -> None:
    """Log one step of a job on its Activity row, when it runs as an operation.

    Jobs that can also run outside the operation runner (a direct call, a test)
    take an optional context; without one there is no Activity row and nothing
    is logged. A failed write raises like any other write: Activity is the
    record of what the job did, so a lost step is an error, not a debug line.
    ``kwargs`` are the keyword arguments of :meth:`OperationContext.log_step`
    (``data``, ``processed``, ``total``).
    """
    if ctx is not None:
        # By keyword: every job context names it `message`, and some take it
        # keyword-only (the author deep refresh).
        ctx.log_step(step, message=message, **kwargs)
