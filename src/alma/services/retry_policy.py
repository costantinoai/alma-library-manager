"""Shared enrichment retry and freshness horizons.

Status writers across paper, author, title-resolution, and duplicate-scan
pipelines must use the same clocks so Health can explain one policy truth.
"""

import uuid
from datetime import timedelta

from alma.core.fetch_outcome import SourceRequestError
from alma.core.time import utcnow_iso

TRANSIENT_RETRY_AFTER = timedelta(hours=6)
#: Shortest job-level clock after a rate limit. No provider figure; ALMa
#: choice: a job-level retry is a new sweep, and anything shorter is the
#: transport's own in-request retries (which have already run out by now).
MIN_RATE_LIMITED_RETRY_AFTER = timedelta(minutes=1)
UNCHANGED_RECHECK_AFTER = timedelta(days=30)
WORKS_RECHECK_AFTER = timedelta(days=14)


def rate_limited_retry_after(source: str, *, retry_after_seconds: float | None = None) -> timedelta:
    """THE job-level clock after ``source`` said "slow down" ("ask again soon, the paper was never looked at").

    It follows what the provider said, in this order:

    1. ``retry_after_seconds``: the time its answer named (a Retry-After, or
       OpenAlex's daily-budget reset), as `SourceRequestError.retry_after_seconds`
       carries it;
    2. without one, the source's last known daily-pool state
       (`http_sources.provider_retry_after_seconds`): a spent OpenAlex budget
       waits for its ``X-RateLimit-Reset`` (midnight UTC), never ten minutes;
    3. else the source's window (`SourcePolicy.rate_limit_retry_window_seconds`,
       documented per source in `core/http_sources.py`).

    Never shorter than :data:`MIN_RATE_LIMITED_RETRY_AFTER`.
    """
    from alma.core.http_sources import provider_retry_after_seconds, rate_limit_retry_window_seconds

    seconds = retry_after_seconds
    if seconds is None:
        seconds = provider_retry_after_seconds(source)
    if seconds is None:
        seconds = rate_limit_retry_window_seconds(source)
    return max(MIN_RATE_LIMITED_RETRY_AFTER, timedelta(seconds=max(0.0, float(seconds))))


def source_error_retry(exc: SourceRequestError) -> tuple[str, timedelta]:
    """Ledger reason and retry clock for a failed provider request.

    A failed request is never "no match": the paper stays retryable. A rate
    limit (a 429, or ORCID's 503) comes back after
    :func:`rate_limited_retry_after`, any other failure after
    `TRANSIENT_RETRY_AFTER`. The reason names the source and the status.
    """
    if exc.rate_limited:
        return f"{exc.source}_rate_limited", rate_limited_retry_after(
            exc.source, retry_after_seconds=exc.retry_after_seconds
        )
    status = exc.status_code if exc.status_code is not None else "transport"
    return f"{exc.source}_error:{status}", TRANSIENT_RETRY_AFTER


#: One ledger stamp a re-arm sent back to work: (source, purpose, old fields
#: key, reason written on the rows, rows re-armed).
RearmedStamp = tuple[str, str, str, str, int]


def declare_rearm(
    *,
    operation_key: str,
    job_prefix: str,
    ledger: str,
    rearmed_stamps: list[RearmedStamp],
) -> None:
    """Record one re-arm of settled ledger rows as its own Activity operation.

    A re-arm sends rows a source has already answered back to work when the
    contract they were written under changes (a new field list, a fixed
    request), so it is never silent (old ledger 107: "never a silent mass
    re-arm"). One step log per old contract names the source, purpose, old
    fields key, the rows re-armed and the reason; the terminal row carries the
    total. Inside a periodic run (the hydration drain) the row nests under that
    run. ``ledger`` names the rows in the messages ("author ledger").

    Call it after the write section that re-armed the rows has closed: the
    Activity row goes through the scheduler's own connection, never while the
    caller's connection holds the write lock.
    """
    from alma.api.scheduler import add_job_log, set_job_status

    job_id = f"{job_prefix}_{uuid.uuid4().hex[:10]}"
    total = sum(stamp[-1] for stamp in rearmed_stamps)
    set_job_status(
        job_id,
        status="running",
        trigger_source="system",
        operation_key=operation_key,
        started_at=utcnow_iso(),
        message=f"Re-arming {ledger} rows stamped under an old contract",
    )
    for source, purpose, old_key, why, count in rearmed_stamps:
        add_job_log(
            job_id,
            f"Re-armed {count} {source} {purpose} row(s) stamped under {old_key}: {why}",
            step="rearm",
            data={
                "source": source,
                "purpose": purpose,
                "fields_key": old_key,
                "reason": why,
                "rows": count,
            },
        )
    set_job_status(
        job_id,
        status="completed",
        finished_at=utcnow_iso(),
        processed=total,
        total=total,
        message=f"Re-armed {total} {ledger} row(s) stamped under an old contract",
        result={
            "rearmed_old_contract": total,
            "by_reason": {why: count for _source, _purpose, _key, why, count in rearmed_stamps},
        },
    )
