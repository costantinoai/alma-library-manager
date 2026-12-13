"""The one door to Google Scholar (D14).

Scraping Scholar is opt-in, and every path that wants the `scholarly` client
gets it here, so three questions are answered once: does a setting allow this
kind of contact, is outbound network allowed at all, and does every page the
client asks for go through the shared transport (``core.http_sources``, source
``google_scholar``): its pacing, retries, rate-limit clock and outgoing-call
ledger, as for every other provider.

``auto`` is work nobody asked for in the moment: maintenance, a refresh, identity
resolution. ``manual`` is a person pressing a button. Each has its own setting,
and an absent key means off whatever a caller elsewhere assumes. The
``backend=scholar`` publication fetcher (``core/fetcher.py``) is the third,
separate opt-in (the ``backend`` setting, D14): it asks
:func:`scholarly_for_publications`, which raises when the network is off.

There is ONE client. `scholarly` reads every page through one method of a
process-wide ``Navigator`` singleton (``_get_page``), with its own sessions,
sleeps and retry loop. That method is replaced here by :func:`_read_page`, so
`scholarly` only parses: the request is the transport's, and a page Scholar
refuses (HTTP 403 or a captcha) ends in :class:`ScholarBlockedError` instead of
`scholarly`'s minutes-long waits for another session.
"""

from __future__ import annotations

import logging
from functools import partial
from typing import Any, Literal

from alma.config import get_setting
from alma.core.fetch_outcome import TRANSPORT_FAILURES, SourceRequestError
from alma.core.network_policy import network_access_enabled, require_network_access

logger = logging.getLogger(__name__)

ScholarIntent = Literal["auto", "manual"]

#: Source name of a Google Scholar request: its transport policy and its rows
#: in the outgoing-call ledger.
SCHOLAR_SOURCE = "google_scholar"

_SETTING_BY_INTENT: dict[str, str] = {
    "auto": "id_resolution_scholar_scrape_auto_enabled",
    "manual": "id_resolution_scholar_scrape_manual_enabled",
}


class ScholarUnavailableError(RuntimeError):
    """The `scholarly` client cannot be used: not installed, or its pages cannot be routed."""


class ScholarBlockedError(SourceRequestError):
    """Google Scholar refused a page: HTTP 403, or a captcha in place of the page.

    Asking again at once meets the same refusal, so the caller's run stops
    with this outcome; the message names the page and what Scholar answered.
    """


def scholar_contact_allowed(intent: ScholarIntent) -> bool:
    """Whether this kind of Scholar contact may happen right now."""
    return get_setting(_SETTING_BY_INTENT[intent], False) is True and network_access_enabled()


def scholarly_client(intent: ScholarIntent) -> Any | None:
    """Return the `scholarly` client, or None when contact is not allowed.

    None is an ordinary answer, not an error: identity carries on through
    OpenAlex, ORCID and Semantic Scholar. A client whose pages cannot be routed
    through the transport is not handed out either (logged at WARNING).
    """
    if not scholar_contact_allowed(intent):
        return None
    try:
        return _routed_client()
    except ScholarUnavailableError as exc:
        logger.warning("Google Scholar not contacted: %s", exc)
        return None


def scholarly_for_publications() -> Any:
    """The client for the ``backend=scholar`` publication fetcher.

    Raises ``NetworkAccessDisabledError`` when the network switch is off and
    :class:`ScholarUnavailableError` when the client cannot be used: that
    fetcher reports a failed author refresh, never an empty one.
    """
    require_network_access(SCHOLAR_SOURCE)
    return _routed_client()


def _routed_client() -> Any:
    """The process's one `scholarly` client, every page it reads sent by the transport."""
    try:
        from scholarly import scholarly
    except ImportError as exc:
        raise ScholarUnavailableError(f"the scholarly package is not installed ({exc})") from exc
    navigator = _navigator(scholarly)
    # The navigator is a singleton: install the page reader once per process.
    if not getattr(navigator, "_alma_pages_routed", False):
        navigator._get_page = partial(_read_page, navigator)
        navigator._alma_pages_routed = True
    return scholarly


def _navigator(client: Any) -> Any:
    """The client's page navigator, checked to have the two methods this module uses."""
    navigator = getattr(client, "_Scholarly__nav", None)
    if navigator is None:
        raise ScholarUnavailableError(
            "this scholarly version keeps no navigator; its pages cannot be routed"
        )
    for name in ("_get_page", "_requests_has_captcha"):
        if not callable(getattr(navigator, name, None)):
            raise ScholarUnavailableError(
                f"this scholarly version changed its navigator (no {name})"
            )
    return navigator


def _read_page(navigator: Any, pagerequest: str, premium: bool = False) -> str:
    """One Scholar page through the shared transport, for `scholarly` to parse.

    Takes the place of ``Navigator._get_page`` (same arguments). ``premium``
    picks one of `scholarly`'s proxy sessions there; ALMa uses none of them,
    so it is accepted and not used. Returns the page's HTML. Every other answer
    raises: a request that got no answer, or a status other than 200 after the
    transport's retries, is a `SourceRequestError`; a 403 or a captcha page is
    a :class:`ScholarBlockedError`. Network-off refusals propagate unchanged.
    """
    from alma.core.http_sources import (
        get_source_http_client,
        is_rate_limit_status,
        provider_retry_after_seconds,
    )

    try:
        response = get_source_http_client(SCHOLAR_SOURCE).get(pagerequest)
    except TRANSPORT_FAILURES as exc:
        # No answer (connection, timeout): "not now", never an empty page.
        raise SourceRequestError(
            f"Google Scholar page {pagerequest} could not be fetched: {exc}", source=SCHOLAR_SOURCE
        ) from exc
    status = response.status_code
    # Scholar's own refusal: a 403, or a captcha served in place of the page.
    captcha = _shows_captcha(navigator, response.text)
    if status == 403 or captcha:
        answer = f"HTTP {status}" + (" with a captcha" if captcha else "")
        raise ScholarBlockedError(
            f"Google Scholar refused the page {pagerequest} ({answer})",
            source=SCHOLAR_SOURCE,
            status_code=status,
        )
    # Any other failing status: a 404, or a 429 or 5xx the retries did not clear.
    if status != 200:
        raise SourceRequestError(
            f"Google Scholar page {pagerequest}: HTTP {status}",
            source=SCHOLAR_SOURCE,
            status_code=status,
            retry_after_seconds=(
                provider_retry_after_seconds(SCHOLAR_SOURCE, response)
                if is_rate_limit_status(SCHOLAR_SOURCE, status)
                else None
            ),
        )
    return response.text


def _shows_captcha(navigator: Any, html: str) -> bool:
    """Whether Scholar served a captcha instead of the page (`scholarly`'s own markers).

    `scholarly` raises its ``DOSException`` for the "unusual traffic" page
    instead of answering; that page is a captcha too.
    """
    from scholarly import DOSException

    try:
        return bool(navigator._requests_has_captcha(html))
    except DOSException:
        return True
