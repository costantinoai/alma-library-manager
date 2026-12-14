"""User-configurable knobs for background-ops governance (task 37).

The idle-wait and the external-API reserve ship as named constants
(`user_activity.IDLE_THRESHOLD_SECONDS`, `http_sources.RESERVED_USER_CALLS`) but are
overridable from Settings → Data & system. They live in the shared `discovery_settings`
KV store (the same store the feed/discovery settings use); the constants are the
DEFAULTS when a key is unset. ONE reader per knob so the scheduler gate, the per-sweep
yield check, and the Health budget payload all resolve the same value.
"""

from __future__ import annotations

import sqlite3

from alma.core.http_sources import RESERVED_USER_CALLS
from alma.core.user_activity import IDLE_THRESHOLD_SECONDS

# KV keys (namespaced under `maintenance.` like the other scheduler/maintenance knobs).
IDLE_WAIT_MINUTES_KEY = "maintenance.idle_wait_minutes"
RESERVED_API_CALLS_KEY = "maintenance.reserved_api_calls"

# Defaults derived from the shipped constants — single source of truth.
DEFAULT_IDLE_WAIT_MINUTES = int(round(IDLE_THRESHOLD_SECONDS / 60.0))  # 3
DEFAULT_RESERVED_API_CALLS = int(RESERVED_USER_CALLS)  # 200


def _read_raw(conn: sqlite3.Connection, key: str) -> str | None:
    """The stored text of ``key``, or None when the store has no value for it.

    A missing key, or a store without the settings table yet (a fresh or
    partial schema), reads as None so the caller uses the shipped default.
    Every other SQLite error (a locked or busy database, a disk error) means
    the store could not answer, so it is raised: a gate must not run on a
    default it only assumed.
    """
    from alma.core.sql_helpers import is_missing_table
    from alma.discovery import defaults

    try:
        return defaults.read_discovery_settings(conn).get(key)
    except sqlite3.OperationalError as exc:
        if is_missing_table(exc):
            return None
        raise


def _read_count(conn: sqlite3.Connection, key: str, default: int) -> int:
    """A stored whole-number setting, at least 0.

    Parameters
    ----------
    conn : sqlite3.Connection
        Open database connection.
    key : str
        The ``discovery_settings`` key.
    default : int
        The shipped value, used when the key is missing or not a number.

    Returns
    -------
    int
        The stored value, truncated to a whole number and clamped at 0.
    """
    raw = _read_raw(conn, key)
    if raw is None:
        return default
    # A value typed as "2.5" or "3" is read through float, then truncated.
    try:
        return max(0, int(float(raw)))
    except (TypeError, ValueError):
        return default


def get_idle_wait_minutes(conn: sqlite3.Connection) -> int:
    """Configured idle-wait in minutes (0 = run as soon as nothing else is active)."""
    return _read_count(conn, IDLE_WAIT_MINUTES_KEY, DEFAULT_IDLE_WAIT_MINUTES)


def get_idle_wait_seconds(conn: sqlite3.Connection) -> float:
    """Idle-wait as seconds for `user_activity.app_is_idle(threshold_seconds=…)`."""
    return float(get_idle_wait_minutes(conn)) * 60.0


def get_reserved_api_calls(conn: sqlite3.Connection) -> int:
    """Configured number of provider calls a BACKGROUND op leaves for the user."""
    return _read_count(conn, RESERVED_API_CALLS_KEY, DEFAULT_RESERVED_API_CALLS)
