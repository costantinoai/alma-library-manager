"""The one result type of a batched identifier lookup, for every provider.

Moved here from ``discovery/semantic_scholar.py`` (ledger 106 step 2) so the
OpenAlex client can return the same outcome without importing the S2 module.
``discovery.semantic_scholar`` re-exports it, so existing imports keep working.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class IdentifierFetchOutcome:
    """Result of a batched lookup, keyed by the id the CALLER asked for.

    `terminal_ids` include rejected ids and successful lookups with no match.
    `not_found_ids` identifies the latter so callers need not report normal
    coverage gaps as transport failures. `retryable_ids` hit provider/authentication
    failures or congestion and MUST stay
    eligible; collapsing the two is what turned transient rate limits into
    permanent `terminal_no_match` stamps.
    """

    rows_by_requested_id: dict[str, dict]
    terminal_ids: frozenset[str]
    retryable_ids: frozenset[str]
    request_count: int
    not_found_ids: frozenset[str] = frozenset()


class SourceRequestError(RuntimeError):
    """One provider request failed: the answer is "not now", never "no match".

    Raised by single-query lookups (title search, title match) for a failed
    request: transport error, timeout, HTTP status other than the documented
    miss, or a malformed answer. A caller turns it into a retryable outcome
    with a clock. Admission refusals (network switched off, quota reserve) are
    NOT wrapped: they stay `ExternalAccessError` and stop the operation.
    """

    def __init__(self, message: str, *, source: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.source = source
        self.status_code = status_code

    @property
    def rate_limited(self) -> bool:
        """The provider said "slow down" (HTTP 429)."""
        return self.status_code == 429
