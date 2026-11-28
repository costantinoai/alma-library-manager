"""The one door to Google Scholar (D14).

Scraping Scholar is opt-in, and every path that wants the `scholarly` client
gets it here, so three questions are answered once: does a setting allow this
kind of contact, is outbound network allowed at all, and is every page the
client fetches recorded in the outgoing-call ledger (``core.call_log``).

``auto`` is work nobody asked for in the moment: maintenance, a refresh, identity
resolution. ``manual`` is a person pressing a button. Each has its own setting,
and an absent key means off whatever a caller elsewhere assumes. The legacy
``backend=scholar`` publication fetcher (``core/fetcher.py``) is the third,
separate opt-in (the ``backend`` setting, D14): it asks
:func:`scholarly_for_publications`, which raises when the network is off.

There is ONE client. `scholarly` keeps its connections in a process-wide
``Navigator`` singleton, so a second ``_Scholarly`` instance (the fetcher once
kept one per thread) shares the same sessions anyway; it only looked separate.
"""

from __future__ import annotations

import logging
from typing import Any, Literal

from alma.config import get_setting
from alma.core.network_policy import network_access_enabled, require_network_access

logger = logging.getLogger(__name__)

ScholarIntent = Literal["auto", "manual"]

#: Source name of a Google Scholar row in the outgoing-call ledger.
SCHOLAR_SOURCE = "google_scholar"

_SETTING_BY_INTENT: dict[str, str] = {
    "auto": "id_resolution_scholar_scrape_auto_enabled",
    "manual": "id_resolution_scholar_scrape_manual_enabled",
}


class ScholarUnavailableError(RuntimeError):
    """The `scholarly` client cannot be used: not installed, or its calls cannot be logged."""


def scholar_contact_allowed(intent: ScholarIntent) -> bool:
    """Whether this kind of Scholar contact may happen right now."""
    return get_setting(_SETTING_BY_INTENT[intent], False) is True and network_access_enabled()


def scholarly_client(intent: ScholarIntent) -> Any | None:
    """Return the `scholarly` client, or None when contact is not allowed.

    None is an ordinary answer, not an error: identity carries on through
    OpenAlex, ORCID and Semantic Scholar. A client whose calls cannot be logged
    is not handed out either (logged at WARNING).
    """
    if not scholar_contact_allowed(intent):
        return None
    try:
        return _logged_client()
    except ScholarUnavailableError as exc:
        logger.warning("Google Scholar not contacted: %s", exc)
        return None


def scholarly_for_publications() -> Any:
    """The client for the legacy ``backend=scholar`` publication fetcher.

    Raises ``NetworkAccessDisabledError`` when the network switch is off and
    :class:`ScholarUnavailableError` when the client cannot be used: that
    fetcher reports a failed author refresh, never an empty one.
    """
    require_network_access(SCHOLAR_SOURCE)
    return _logged_client()


def new_scholar_session() -> None:
    """Replace the client's connections (after `scholarly` closed one under a block).

    Goes through the same logged session factory as every other session.
    """
    require_network_access(SCHOLAR_SOURCE)
    navigator = _navigator(_logged_client())
    navigator._new_session(premium=True)
    navigator._new_session(premium=False)


def _logged_client() -> Any:
    """The process's one `scholarly` client, with every session it uses logged."""
    try:
        from scholarly import scholarly
    except ImportError as exc:
        raise ScholarUnavailableError(f"the scholarly package is not installed ({exc})") from exc
    _log_sessions(_navigator(scholarly))
    return scholarly


def _navigator(client: Any) -> Any:
    navigator = getattr(client, "_Scholarly__nav", None)
    if navigator is None:
        raise ScholarUnavailableError("this scholarly version keeps no navigator; its calls cannot be logged")
    return navigator


def _log_sessions(navigator: Any) -> None:
    """Hook every httpx session the navigator uses, now and after it makes a new one.

    `scholarly` fetches every page through ``Navigator._get_page`` on the
    session of one of its two proxy managers, and each manager makes every new
    session in ``_new_session`` (after a 403, a captcha, a proxy change). So the
    current sessions are hooked, and each manager's factory is wrapped once to
    hook what it builds. Idempotent.
    """
    from alma.core.http_sources import log_httpx_client_calls

    try:
        managers = [navigator.pm1, navigator.pm2]
    except AttributeError as exc:
        raise ScholarUnavailableError(f"this scholarly version changed its navigator ({exc})") from exc
    for manager in managers:
        if not getattr(manager, "_alma_sessions_logged", False):
            build = manager._new_session

            def _new_session(*args: Any, _build: Any = build, **kwargs: Any) -> Any:
                return log_httpx_client_calls(_build(*args, **kwargs), SCHOLAR_SOURCE)

            manager._new_session = _new_session
            manager._alma_sessions_logged = True
        log_httpx_client_calls(getattr(manager, "_session", None), SCHOLAR_SOURCE)
    for name in ("_session1", "_session2"):
        log_httpx_client_calls(getattr(navigator, name, None), SCHOLAR_SOURCE)
