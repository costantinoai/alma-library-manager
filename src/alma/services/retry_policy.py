"""Shared enrichment retry and freshness horizons.

Status writers across paper, author, title-resolution, and duplicate-scan
pipelines must use the same clocks so Health can explain one policy truth.
"""

from datetime import timedelta

from alma.core.fetch_outcome import SourceRequestError

TRANSIENT_RETRY_AFTER = timedelta(hours=6)
#: A provider said "slow down": ask again soon, the paper was never looked at.
RATE_LIMITED_RETRY_AFTER = timedelta(minutes=10)
UNCHANGED_RECHECK_AFTER = timedelta(days=30)
WORKS_RECHECK_AFTER = timedelta(days=14)


def source_error_retry(exc: SourceRequestError) -> tuple[str, timedelta]:
    """Ledger reason and retry clock for a failed provider request.

    A failed request is never "no match": the paper stays retryable. A 429
    comes back after `RATE_LIMITED_RETRY_AFTER`, any other failure after
    `TRANSIENT_RETRY_AFTER`. The reason names the source and the status.
    """
    if exc.rate_limited:
        return f"{exc.source}_rate_limited", RATE_LIMITED_RETRY_AFTER
    status = exc.status_code if exc.status_code is not None else "transport"
    return f"{exc.source}_error:{status}", TRANSIENT_RETRY_AFTER
