"""The one result type of a batched identifier lookup, for every provider.

Moved here from ``discovery/semantic_scholar.py`` (ledger 106 step 2) so the
OpenAlex client can return the same outcome without importing the S2 module.
``discovery.semantic_scholar`` re-exports it, so existing imports keep working.
"""

from __future__ import annotations

from collections.abc import Callable, Collection
from dataclasses import dataclass
from typing import Any, Generic, TypeVar

import requests

from alma.core.network_policy import ExternalAccessError

R = TypeVar("R")


@dataclass(frozen=True)
class IdentifierFetchOutcome(Generic[R]):
    """Result of a batched lookup, keyed by the id the CALLER asked for.

    ``R`` is what a found id maps to: a raw provider row (works, S2) or a record
    (OpenAlex authors, `core.author_record.AuthorRecord`).

    `terminal_ids` include rejected ids and successful lookups with no match.
    `not_found_ids` identifies the latter so callers need not report normal
    coverage gaps as transport failures. `retryable_ids` hit provider/authentication
    failures or congestion and MUST stay
    eligible; collapsing the two is what turned transient rate limits into
    permanent `terminal_no_match` stamps.
    """

    rows_by_requested_id: dict[str, R]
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


def request_json(
    client: Any,
    path: str,
    *,
    source: str,
    what: str,
    params: dict[str, Any] | None = None,
    timeout: float = 20,
    miss_statuses: Collection[int] = (404,),
    on_error_response: Callable[[Any], None] | None = None,
    **kwargs: Any,
) -> Any | None:
    """One provider GET whose failure is "not now", never "no match".

    THE single-request primitive for lookups that may stamp a miss (ledger 106
    step 6a). Returns the parsed JSON body, or None when the provider answered
    with a documented miss status (404 by default). A transport error, a
    timeout, any other status (the client's retry ladder may end in an
    ``HTTPError`` that carries the last response, so a 429 still reads as
    rate-limited) or a body that is not JSON raises `SourceRequestError`.
    Transport failures are `requests` exceptions and deadline timeouts; any
    other exception is ALMa's own fault and propagates unchanged.
    Network-off and quota refusals (`ExternalAccessError`) propagate unchanged:
    they stop the operation. ``what`` names the request in the message;
    ``on_error_response`` sees a failed response before the raise (S2 logs a
    broken field contract there).
    """
    try:
        resp = client.get(path, params=params, timeout=timeout, **kwargs)
    except ExternalAccessError:
        raise
    except (requests.exceptions.RequestException, TimeoutError) as exc:
        # Only a failed REQUEST is "not now". A local failure (a read-only
        # config folder, a bug) is not the provider's: it propagates, loud.
        status = getattr(getattr(exc, "response", None), "status_code", None)
        if status in miss_statuses:
            return None
        raise SourceRequestError(f"{what} failed: {exc}", source=source, status_code=status) from exc
    if resp.status_code in miss_statuses:
        return None
    if resp.status_code != 200:
        if on_error_response is not None:
            on_error_response(resp)
        raise SourceRequestError(f"{what} HTTP {resp.status_code}", source=source, status_code=resp.status_code)
    try:
        return resp.json()
    except ValueError as exc:
        raise SourceRequestError(f"{what} sent malformed JSON", source=source) from exc
