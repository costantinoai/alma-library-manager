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
from alma.core.url_safety import AddressUnresolvedError

R = TypeVar("R")

#: What "the request did not get an answer" looks like at the transport: a
#: `requests` exception, a deadline, or a provider host that does not resolve.
#: Every adapter catches THIS tuple, so a new transport failure is added once.
TRANSPORT_FAILURES: tuple[type[BaseException], ...] = (
    requests.exceptions.RequestException,
    TimeoutError,
    AddressUnresolvedError,
)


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
    permanent `terminal_no_match` stamps. `rate_limited_ids` is the slice of
    `retryable_ids` the provider answered with HTTP 429, so a caller can give it
    the short rate-limit clock (`retry_policy.source_error_retry`).

    `stopped` names why the provider refused the REQUEST ITSELF, so that no
    further request of the same kind can succeed until it is fixed:
    ``"access_refused"`` (the key, HTTP 401/403) or ``"field_contract"`` (a
    field the provider does not serve). The ids are in `retryable_ids`; a caller
    that loops over chunks stops sending and says so once.
    """

    rows_by_requested_id: dict[str, R]
    terminal_ids: frozenset[str]
    retryable_ids: frozenset[str]
    request_count: int
    not_found_ids: frozenset[str] = frozenset()
    rate_limited_ids: frozenset[str] = frozenset()
    stopped: str | None = None


class SourceRequestError(RuntimeError):
    """One provider request failed: the answer is "not now", never "no match".

    Raised by single-query lookups (title search, title match) for a failed
    request: transport error, timeout, HTTP status other than the documented
    miss, or a malformed answer. A caller turns it into a retryable outcome
    with a clock. Admission refusals (network switched off, quota reserve) are
    NOT wrapped: they stay `ExternalAccessError` and stop the operation.

    ``retry_after_seconds`` is when the provider said to ask again, read from
    its answer by `http_sources.provider_retry_after_seconds` (a Retry-After,
    a daily reset); None when it said nothing. The job clock
    (`retry_policy.source_error_retry`) uses it.
    """

    def __init__(
        self,
        message: str,
        *,
        source: str,
        status_code: int | None = None,
        retry_after_seconds: float | None = None,
    ) -> None:
        super().__init__(message)
        self.source = source
        self.status_code = status_code
        self.retry_after_seconds = retry_after_seconds

    @property
    def rate_limited(self) -> bool:
        """The provider said "slow down": a 429, or another status its policy names (ORCID's 503)."""
        from alma.core.http_sources import is_rate_limit_status

        return self.status_code == 429 or is_rate_limit_status(self.source, self.status_code)


def failure_kind(exc: BaseException) -> str:
    """Name in one word why a provider gave no answer.

    The word is what a surface shows next to the source; the exception's own
    message stays the detail. One owner, so "unreachable" means the same in
    Find & add, Feed and the logs.

    - ``rate_limited``: HTTP 429.
    - ``http_error``: any other failing status.
    - ``timeout``: no answer in time.
    - ``unreachable``: no connection (refused, no route, no DNS, proxy down).
    - ``malformed``: the provider answered with a body ALMa cannot read.
    - ``refused``: ALMa did not send it (network switched off, quota reserve).
    - ``internal``: not a provider failure, ALMa's own fault.
    """
    if isinstance(exc, ExternalAccessError):
        return "refused"
    if isinstance(exc, SourceRequestError):
        if exc.rate_limited:
            return "rate_limited"
        if exc.status_code is not None:
            return "http_error"
        # No status and no cause: ALMa raised it on a body it could not read.
        return "malformed" if exc.__cause__ is None else failure_kind(exc.__cause__)
    if isinstance(exc, AddressUnresolvedError):
        return "unreachable"
    if isinstance(exc, (requests.exceptions.Timeout, TimeoutError)):
        return "timeout"
    if isinstance(exc, requests.exceptions.HTTPError):
        status = getattr(getattr(exc, "response", None), "status_code", None)
        return "rate_limited" if status == 429 else "http_error"
    if isinstance(exc, requests.exceptions.ConnectionError):
        return "unreachable"
    # A body that does not parse (JSON, XML): `requests`' own JSON error is a
    # ValueError too, so this comes before the generic transport case.
    if isinstance(exc, (ValueError, SyntaxError)):
        return "malformed"
    if isinstance(exc, requests.exceptions.RequestException):
        return "unreachable"
    return "internal"


def _provider_retry_after(source: str, response: Any, status: int | None) -> float | None:
    """When a rate-limited answer said to ask again (`http_sources.provider_retry_after_seconds`); else None."""
    from alma.core.http_sources import is_rate_limit_status, provider_retry_after_seconds

    if response is None or not (status == 429 or is_rate_limit_status(source, status)):
        return None
    return provider_retry_after_seconds(source, response)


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
    except TRANSPORT_FAILURES as exc:
        # Only a failed REQUEST is "not now". A local failure (a read-only
        # config folder, a bug) is not the provider's: it propagates, loud.
        failed = getattr(exc, "response", None)
        status = getattr(failed, "status_code", None)
        if status in miss_statuses:
            return None
        raise SourceRequestError(
            f"{what} failed: {exc}", source=source, status_code=status,
            retry_after_seconds=_provider_retry_after(source, failed, status),
        ) from exc
    if resp.status_code in miss_statuses:
        return None
    if resp.status_code != 200:
        if on_error_response is not None:
            on_error_response(resp)
        raise SourceRequestError(
            f"{what} HTTP {resp.status_code}", source=source, status_code=resp.status_code,
            retry_after_seconds=_provider_retry_after(source, resp, resp.status_code),
        )
    try:
        return resp.json()
    except ValueError as exc:
        raise SourceRequestError(f"{what} sent malformed JSON", source=source) from exc
