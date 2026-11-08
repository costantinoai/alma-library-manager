"""Alerts schema migrations, run by ``core.addons.ensure_schema``.

The validator is the stored schema version (``addon.alerts.schema_version`` in
``discovery_settings``). When it is below :data:`SCHEMA_VERSION`, every migration
above it runs once, inside the schema write unit and before the DDL. On a new
database the tables do not exist yet, so each migration does nothing there and
the DDL creates the current shape.

A shipped migration is frozen: append a new one, never edit an old one.
"""

from __future__ import annotations

import json
import logging
import sqlite3
from collections.abc import Callable

logger = logging.getLogger(__name__)

#: The current shape. Bump it together with a new entry in :data:`MIGRATIONS`.
SCHEMA_VERSION = 2

#: Tables whose ``channels`` column holds a digest's delivery integrations.
_CHANNEL_TABLES: tuple[str, ...] = ("alerts", "alert_rules")


def _drop_email_channel(conn: sqlite3.Connection) -> None:
    """v2: Email delivery left this line (kept on the branch ``feature/email-addon``).

    ``service.validate_delivery_channels`` keeps ids no send integration serves
    out of durable state. A stored ``"email"`` would fail the digest on every run
    ("Unsupported channel type: email") and refuse every edit that sends the
    channel list back, so it is dropped from the delivery configuration of
    digests and rules.

    History is left as it is: ``alert_history`` and ``alerted_publications`` rows
    on the ``email`` channel record what was delivered. A digest left with no
    channel stays enabled, and Health names it ("no activated and configured
    sender") until a channel is ticked or the digest is switched off.
    """
    placeholders = ", ".join("?" for _ in _CHANNEL_TABLES)
    existing = {
        str(row[0])
        for row in conn.execute(
            f"SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ({placeholders})",  # noqa: S608
            _CHANNEL_TABLES,
        ).fetchall()
    }
    changed: dict[str, int] = {}
    for table in _CHANNEL_TABLES:
        if table not in existing:
            continue
        for row in conn.execute(f"SELECT id, channels FROM {table}").fetchall():  # noqa: S608
            try:
                channels = json.loads(row[1])
            except (json.JSONDecodeError, TypeError):
                logger.warning(
                    "Alerts schema v2: %s row %s has unreadable channels %r; left as is",
                    table,
                    row[0],
                    row[1],
                )
                continue
            if channels is None:
                continue
            if not isinstance(channels, list):
                logger.warning(
                    "Alerts schema v2: %s row %s has non-list channels %r; left as is",
                    table,
                    row[0],
                    row[1],
                )
                continue
            if "email" not in channels:
                continue
            kept = [channel for channel in channels if channel != "email"]
            conn.execute(
                f"UPDATE {table} SET channels = ? WHERE id = ?",  # noqa: S608
                (json.dumps(kept), row[0]),
            )
            changed[table] = changed.get(table, 0) + 1
    if changed:
        logger.info("Alerts schema v2: dropped the email channel from %s", changed)


#: ``(version, migrate)`` pairs for ``AddOn.migrations``.
MIGRATIONS: tuple[tuple[int, Callable[[sqlite3.Connection], None]], ...] = (
    (2, _drop_email_channel),
)
