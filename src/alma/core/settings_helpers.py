"""Canonical readers for the KV settings stores (discovery_settings, feed
monitor defaults, source policy, …), and the one writer of ``discovery_settings``.

These were duplicated as private `_setting_bool` / `_setting_int` /
`_setting_float` helpers across `application/feed.py`, `discovery/source_search.py`
and others. One source of truth here; callers import and alias to their legacy
private names. ``lo``/``hi`` are optional — pass both to clamp (the feed
monitor-defaults behaviour); omit them for an unbounded read (the source-search
weight behaviour).

``discovery_settings`` is the app-wide key/value store (discovery weights, feed
schedule, AI provider, add-on schema versions, rotation cursors, walkthroughs,
onboarding). Every row it gains, changes or loses goes through
:func:`upsert_discovery_setting` or :func:`delete_discovery_settings`. The upsert
used to be hand-written in six modules in three SQL shapes, the delete in four. Schema
bootstrap (``api/deps.init_db_schema``) and migrators (``core/migrations``) keep
their own SQL. Guard: ``tests/test_core_discovery_settings_one_writer.py``.
"""

from __future__ import annotations

import sqlite3

from alma.core.scoring_math import clamp
from alma.core.time import utcnow_iso

_TRUTHY = {"1", "true", "yes", "on"}


def setting_bool(settings: dict | None, key: str, default: bool) -> bool:
    raw = (settings or {}).get(key)
    if raw is None:
        return default
    return str(raw).strip().lower() in _TRUTHY


def setting_int(
    settings: dict | None, key: str, default: int,
    lo: int | None = None, hi: int | None = None,
) -> int:
    raw = (settings or {}).get(key)
    if raw is None:
        return default
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return default
    if lo is not None and hi is not None:
        return int(clamp(value, lo, hi))
    return value


def setting_float(
    settings: dict | None, key: str, default: float,
    lo: float | None = None, hi: float | None = None,
) -> float:
    raw = (settings or {}).get(key)
    if raw is None:
        return default
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return default
    if lo is not None and hi is not None:
        return clamp(value, lo, hi)
    return value


def upsert_discovery_setting(conn: sqlite3.Connection, key: str, value: str) -> None:
    """Insert or update one ``discovery_settings`` row. The caller owns the write unit.

    ``updated_at`` is ALMa's clock (``alma.core.time``) in SQLite's
    ``datetime()`` text form, the same format as the table's column default.
    """
    conn.execute(
        """
        INSERT INTO discovery_settings (key, value, updated_at)
        VALUES (?, ?, datetime(?))
        ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
        """,
        (key, value, utcnow_iso()),
    )


def delete_discovery_settings(conn: sqlite3.Connection, *keys: str) -> None:
    """Delete the ``discovery_settings`` rows with these keys. The caller owns the write unit.

    A key with no row is not an error; no keys is a no-op.
    """
    if not keys:
        return
    placeholders = ", ".join("?" for _ in keys)
    conn.execute(f"DELETE FROM discovery_settings WHERE key IN ({placeholders})", keys)  # noqa: S608 -- placeholders only
