"""Idempotent Activity-job envelope.

Every background sweep (paper hydration, author hydration, S2 vector
backfill, local SPECTER2 fill) shares the same lifecycle:

1. Look up an active job for ``operation_key`` — if one is in flight,
   return its id (idempotent against double-fire).
2. Otherwise mint a new ``{prefix}_{nonce}`` job id, stamp it with
   ``set_job_status(status='queued', operation_key=...)``, log the
   queued event, and call ``schedule_immediate`` with the runner.

Steps 1 and the stamp of step 2 run under one process lock
(:func:`_find_or_publish`), so two callers cannot both read "none" and each
start a job. One process owns the scheduler (one uvicorn worker). Work a
caller runs itself, in its own thread, claims its key through the same step
(:func:`claim_inline`).

The scheduler module is imported lazily so this helper stays importable
from CLI / test contexts where the FastAPI app isn't wired. Returns
``None`` when the scheduler is not installed (an ``ImportError``); callers
treat that as a no-op. Any other failure to load it raises: a broken
import is an error, never "no scheduler".
"""
from __future__ import annotations

import hashlib
import threading
import uuid
from collections.abc import Callable, Iterable, Mapping
from datetime import timedelta
from typing import Any


def target_scoped_operation_key(
    operation_key: str,
    target_ids: Iterable[str] | None,
    *,
    scope: str = "target",
) -> str:
    """Return a stable target-scoped key, or the base key for bulk work.

    Bulk jobs and targeted action jobs must not dedup each other: otherwise a
    broad backlog drain can hide a newly inserted or followed target. The target
    set is sorted so callers get the same key for the same set regardless of
    order, while Activity payloads can still preserve the original display order.
    """
    ids = sorted({str(item).strip() for item in (target_ids or []) if str(item).strip()})
    if not ids:
        return operation_key
    digest = hashlib.sha1("|".join(ids).encode("utf-8")).hexdigest()[:12]
    return f"{operation_key}:{scope}:{digest}"


_launch_lock = threading.RLock()
"""Held from "is a job active for this key" until the new row is published.

Re-entrant, so a status hook that launches a follow-on cannot deadlock. Never
taken while holding the scheduler's status lock, and released before the
runner is handed to the scheduler: only the lookup and one status write run
under it.
"""


def _find_or_publish(
    operation_key: str,
    job_id_prefix: str,
    status_kwargs: Mapping[str, Any],
    *,
    before_publish: Callable[[str], None] | None = None,
) -> tuple[str | None, bool]:
    """Join the active job for ``operation_key``, or publish a new row for it.

    The lookup and the status write run under one lock, so of two callers at
    once one publishes and the other finds that row. Returns ``(job_id,
    joined)``.
    """
    from alma.api.scheduler import find_active_job, set_job_status

    with _launch_lock:
        existing = find_active_job(operation_key)
        if existing:
            return str(existing.get("job_id") or "") or None, True
        job_id = f"{job_id_prefix}_{uuid.uuid4().hex[:10]}"
        if before_publish is not None:
            before_publish(job_id)
        # Published before the lock is released: the next caller finds this row.
        set_job_status(job_id, operation_key=operation_key, **status_kwargs)
    return job_id, False


def claim_inline(
    *,
    operation_key: str,
    job_id_prefix: str,
    status_fields: Mapping[str, Any],
) -> tuple[str | None, bool]:
    """Claim ``operation_key`` for work the caller runs itself, in its own thread.

    The inline form of :func:`start_or_join`: the same lookup and publish under
    the same lock, so an inline run and a scheduled job on one key never both
    start. The row is published as ``running`` with ``status_fields``; the
    caller runs the work and writes the final status. Returns ``(job_id,
    joined)``: the active job and ``True`` when one holds the key (the caller
    skips), else the new row and ``False``.
    """
    return _find_or_publish(operation_key, job_id_prefix, {**status_fields, "status": "running"})


def schedule_with_envelope(**kwargs: Any) -> str | None:
    """:func:`start_or_join` for callers that only need the job id."""
    return start_or_join(**kwargs)[0]


def start_or_join(
    *,
    operation_key: str,
    job_id_prefix: str,
    trigger_source: str,
    queued_message: str,
    runner_factory: Callable[[str], Callable[..., Any]],
    chain_id: str | None = None,
    chain_step: str | None = None,
    parent_job_id: str | None = None,
    log_step: str = "queued",
    log_message: str | None = None,
    log_data: Mapping[str, Any] | None = None,
    extra_status_fields: Mapping[str, Any] | None = None,
    start_after: timedelta | None = None,
    before_publish: Callable[[str], None] | None = None,
) -> tuple[str | None, bool]:
    """Schedule ``runner_factory(job_id)`` under an idempotent Activity job.

    Returns ``(job_id, joined)``: the active job and ``True`` when one was
    already in flight for ``operation_key``, else the newly queued job and
    ``False``. ``(None, False)`` when the scheduler is not installed (an
    ``ImportError``, e.g. a CLI tool); any other import failure raises. Finding and publishing are one step: of two
    callers at once, one starts the job and the other joins it.

    Optional kwargs let callers stamp:

    - ``chain_id`` / ``chain_step`` on the Activity row (chain coordinator).
    - ``parent_job_id``: the operation that scheduled this one, so Activity
      nests the child under it (golden rule 3). Every follow-on names it here.
    - extra ``set_job_status`` kwargs via ``extra_status_fields`` —
      sweep callers use this for ``started_at`` / ``processed`` / ``total``.
    - extra ``add_job_log`` payload via ``log_data``.
    - a custom ``log_message`` / ``log_step`` for the queued log event.
    - ``start_after``: the run waits for a clock (a provider's retry time). The
      row is ``scheduled`` with ``result.resume_at`` and the time in its
      message, visible and cancellable in Activity until it starts.
    - ``before_publish(job_id)``: runs under the launch lock with the new id,
      before the row is visible, so state a joining caller reads is already
      there when it can find the job.
    """
    try:
        from alma.api.scheduler import (
            add_job_log,
            schedule_immediate,
            set_job_status,
        )
    except ImportError:
        return None, False

    status_kwargs: dict[str, Any] = {
        "status": "queued",
        "trigger_source": trigger_source,
        "message": queued_message,
    }
    if chain_id is not None:
        status_kwargs["chain_id"] = chain_id
    if chain_step is not None:
        status_kwargs["chain_step"] = chain_step
    if parent_job_id:
        status_kwargs["parent_job_id"] = parent_job_id
    if extra_status_fields:
        status_kwargs.update(extra_status_fields)

    job_id, joined = _find_or_publish(
        operation_key, job_id_prefix, status_kwargs, before_publish=before_publish
    )
    if joined:
        return job_id, True

    log_payload: dict[str, Any] = {}
    if chain_id is not None:
        log_payload["chain_id"] = chain_id
    if chain_step is not None:
        log_payload["chain_step"] = chain_step
    if log_data:
        log_payload.update(log_data)
    add_job_log(
        job_id,
        log_message or "Auto-queued",
        step=log_step,
        data=log_payload,
    )

    if start_after is not None and start_after.total_seconds() > 0:
        from alma.api.scheduler import run_job_later
        from alma.core.time import utcnow

        resume_at = utcnow() + start_after
        text = f"{queued_message} (starts at {resume_at.strftime('%H:%M')} UTC)"
        set_job_status(
            job_id,
            status="scheduled",
            message=text,
            result={"resume_at": resume_at.isoformat(), "message": text},
        )
        run_job_later(job_id, runner_factory(job_id), delay_seconds=start_after.total_seconds())
        return job_id, False
    schedule_immediate(job_id, runner_factory(job_id))
    return job_id, False
