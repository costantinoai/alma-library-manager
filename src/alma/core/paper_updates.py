"""Canonical paper-row update primitives.

Paper metadata arrives from several source adapters. Most source writes
must be fill-only: use a value only when the local field is still empty,
and use max-only for counters where larger source counts are improvements.
Keeping that policy here prevents each source runner from hand-rolling a
slightly different ``UPDATE papers SET ... CASE`` block.
"""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Iterable, Mapping
from typing import Any

from alma.core.time import utcnow
from alma.core.utils import clean_display_text, normalize_title_key

logger = logging.getLogger(__name__)

# Display-text columns on ``papers`` that get HTML-strip + NFC + dotless-ı repair
# at write time (mirrors the frontend repair allowlist). Identifier / URL / date
# columns are deliberately excluded — they must round-trip byte-for-byte.
_DISPLAY_TEXT_FIELDS = frozenset({"title", "authors", "journal", "abstract", "tldr"})


# ============================================================================
# papers.title_key — the stored dedup title key (migration 61, ledger 106 step 5)
# ============================================================================
#
# The year + title step of the dedup ladder (`core.utils.resolve_existing_paper_ids`)
# used to normalise every title of the candidate years in Python on each call:
# 402,811 `normalize_title_key` calls for 37 single-paper upserts on the Pi-scale
# copy (7e, `tasks/113/evidence/upsert_ab_*.txt`). The key is now stored and
# indexed with the year, so the step is one indexed `IN` per batch.
#
# The rule, one owner (this block):
# - The value is `normalize_title_key(title)` and nothing else ('' for a title
#   with no letters or digits). NULL means "not computed yet".
# - An INSERT writes it: `title_key=normalize_title_key(title)`.
# - A title UPDATE never writes it. The trigger below sets it to NULL whenever the
#   title changes, from ANY writer (raw SQL in a route included), so a key is
#   never stale, only missing. A writer that changed a title then calls
#   `refresh_title_keys(conn, [paper_id])`; rows it misses are refilled by the
#   hydration drain (`refill_missing_title_keys`).
# - The resolver keys NULL rows of the wanted years in Python, so a missing key
#   costs speed, never a duplicate.
# A Python SQL function in the trigger would compute the key directly, but the
# sqlite3 CLI and a restored backup would then fail on every title write.

TITLE_KEY_INDEX_SQL = (
    "CREATE INDEX IF NOT EXISTS idx_papers_title_key_year ON papers(title_key, year)"
)
TITLE_KEY_TRIGGER_SQL = """CREATE TRIGGER IF NOT EXISTS papers_title_key_stale
    AFTER UPDATE OF title ON papers
    WHEN NEW.title IS NOT OLD.title
    BEGIN
        UPDATE papers SET title_key = NULL WHERE id = NEW.id;
    END"""
TITLE_KEY_DDL: tuple[str, ...] = (TITLE_KEY_INDEX_SQL, TITLE_KEY_TRIGGER_SQL)

#: Rows keyed per statement batch.
_TITLE_KEY_CHUNK = 500
#: Rows the periodic drain keys per tick: bounded so one tick stays short.
TITLE_KEY_REFILL_BATCH = 5000


def refresh_title_keys(
    conn: sqlite3.Connection,
    paper_ids: Iterable[str] | None = None,
    *,
    limit: int | None = None,
) -> int:
    """Compute ``title_key`` for rows whose key is NULL. Returns how many were keyed.

    ``paper_ids`` limits it to those rows (a writer that just changed their
    titles); ``None`` keys every NULL row, oldest first, up to ``limit``. Writes
    and does not commit: it runs inside the caller's write unit or section (the
    migration, a paper writer, :func:`refill_missing_title_keys`).
    """
    keyed = 0
    if paper_ids is not None:
        ids = [str(pid) for pid in dict.fromkeys(paper_ids) if pid]
        for start in range(0, len(ids), _TITLE_KEY_CHUNK):
            chunk = ids[start : start + _TITLE_KEY_CHUNK]
            rows = conn.execute(
                f"SELECT id, title FROM papers WHERE title_key IS NULL "
                f"AND id IN ({','.join('?' * len(chunk))})",
                chunk,
            ).fetchall()
            keyed += _write_title_keys(conn, rows)
        return keyed
    last_rowid = 0
    while limit is None or keyed < limit:
        size = _TITLE_KEY_CHUNK if limit is None else min(_TITLE_KEY_CHUNK, limit - keyed)
        rows = conn.execute(
            "SELECT rowid, id, title FROM papers WHERE title_key IS NULL AND rowid > ? "
            "ORDER BY rowid LIMIT ?",
            (last_rowid, size),
        ).fetchall()
        if not rows:
            break
        last_rowid = int(rows[-1][0])
        keyed += _write_title_keys(conn, [(row[1], row[2]) for row in rows])
    return keyed


def _write_title_keys(conn: sqlite3.Connection, rows: Iterable) -> int:
    """One UPDATE batch: each ``(id, title)`` gets its key, guarded on the title read."""
    params = [(normalize_title_key(row[1]), row[0], row[1]) for row in rows]
    if params:
        conn.executemany(
            "UPDATE papers SET title_key = ? WHERE id = ? AND title IS ?",
            params,
        )
    return len(params)


def refill_missing_title_keys(conn: sqlite3.Connection, *, limit: int = TITLE_KEY_REFILL_BATCH) -> int:
    """Key up to ``limit`` NULL-key rows in short gated writes. Local, no network.

    The net under the trigger: rows written by a writer that does not call
    :func:`refresh_title_keys` (Feed's candidate insert, a route's title edit)
    get their key on the next hydration drain tick. Read, then keyed in
    sections cut by time, so a large backlog never holds the gate in one
    transaction (release audit 2026-11-28).
    """
    from alma.core.db_write import write_in_timed_sections

    rows = conn.execute(
        "SELECT id, title FROM papers WHERE title_key IS NULL ORDER BY rowid LIMIT ?",
        (int(limit),),
    ).fetchall()
    chunks = [rows[i : i + _TITLE_KEY_CHUNK] for i in range(0, len(rows), _TITLE_KEY_CHUNK)]
    counts: list[int] = []
    write_in_timed_sections(
        conn, chunks, lambda chunk: counts.append(_write_title_keys(conn, chunk)), label="refill papers.title_key"
    )
    keyed = sum(counts)
    if keyed:
        logger.info("title keys: keyed %d papers", keyed)
    return keyed


def _normalize_write_value(field: str, value: Any) -> Any:
    """Strip strings; additionally clean display-text fields (HTML + NFC + dotless-ı)."""
    if not isinstance(value, str):
        return value
    if field in _DISPLAY_TEXT_FIELDS:
        return clean_display_text(value).strip()
    return value.strip()


def _is_empty(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, str):
        return not value.strip()
    return False


def _usable(value: Any) -> bool:
    if value is None:
        return False
    if isinstance(value, str):
        return bool(value.strip())
    return True


def _is_jan_first(value: Any) -> bool:
    """True iff ``value`` is a YYYY-01-01 string (the year-only fallback)."""
    if not isinstance(value, str):
        return False
    return value.strip().endswith("-01-01")


def fill_only_update_paper(
    conn: sqlite3.Connection,
    paper_id: str,
    *,
    fill_fields: Mapping[str, Any] | None = None,
    fill_null_fields: Mapping[str, Any] | None = None,
    max_int_fields: Mapping[str, Any] | None = None,
    always_fields: Mapping[str, Any] | None = None,
    prefer_specific_date_fields: Mapping[str, Any] | None = None,
    touch_updated_at: bool = True,
) -> list[str]:
    """Apply canonical fill-only updates to one ``papers`` row.

    Returns the field names that changed. ``fill_fields`` writes only
    when the existing value is NULL/blank; ``fill_null_fields`` writes
    only when the existing value is NULL; ``max_int_fields`` writes only
    when the new integer is larger than the current value;
    ``always_fields`` is for source-owned fields that should replace the
    local value only when the caller has already decided that is correct;
    ``prefer_specific_date_fields`` upgrades a stored ``YYYY-01-01``
    year-only fallback to a full ``YYYY-MM-DD`` date when the source
    provides one (and otherwise behaves like ``fill_fields``).
    """

    # Catch caller mistakes early: the same field key in two mode-dicts
    # would silently let the later loop overwrite the earlier one's
    # decision. Always-loud rather than ambiguous-quiet.
    field_groups = (
        ("fill_fields", fill_fields),
        ("fill_null_fields", fill_null_fields),
        ("max_int_fields", max_int_fields),
        ("always_fields", always_fields),
        ("prefer_specific_date_fields", prefer_specific_date_fields),
    )
    seen_in: dict[str, str] = {}
    fields: list[str] = []
    for group_name, group in field_groups:
        if not group:
            continue
        for key in group.keys():
            key_str = str(key)
            prior = seen_in.get(key_str)
            if prior is not None and prior != group_name:
                raise ValueError(
                    f"fill_only_update_paper: field {key_str!r} appears in "
                    f"both {prior!r} and {group_name!r} — pick exactly one mode"
                )
            seen_in[key_str] = group_name
            fields.append(key_str)
    fields = list(dict.fromkeys(fields))
    if not fields:
        return []

    select_cols = ", ".join(fields)
    row = conn.execute(
        f"SELECT {select_cols} FROM papers WHERE id = ?",
        (paper_id,),
    ).fetchone()
    if row is None:
        return []

    updates: dict[str, Any] = {}

    for field, value in (fill_fields or {}).items():
        if _usable(value) and _is_empty(row[field]):
            updates[str(field)] = _normalize_write_value(str(field), value)

    for field, value in (fill_null_fields or {}).items():
        if _usable(value) and row[field] is None:
            updates[str(field)] = _normalize_write_value(str(field), value)

    for field, value in (max_int_fields or {}).items():
        try:
            new_value = int(value)
        except (TypeError, ValueError):
            continue
        try:
            old_value = int(row[field] or 0)
        except (TypeError, ValueError):
            old_value = 0
        if new_value > old_value:
            updates[str(field)] = new_value

    for field, value in (always_fields or {}).items():
        if not _usable(value):
            continue
        normalized = _normalize_write_value(str(field), value)
        if row[field] != normalized:
            updates[str(field)] = normalized

    for field, value in (prefer_specific_date_fields or {}).items():
        if not _usable(value):
            continue
        normalized = _normalize_write_value(str(field), value)
        existing = row[field]
        # Upgrade only when the new date is a real day (not Jan 1) and
        # the existing slot is empty or itself a Jan-1 fallback. A new
        # Jan-1 still fills an empty slot (we have nothing better) but
        # never overwrites an already-stored date.
        if not _is_jan_first(normalized):
            if _is_empty(existing) or _is_jan_first(existing):
                if existing != normalized:
                    updates[str(field)] = normalized
        elif _is_empty(existing):
            updates[str(field)] = normalized

    if not updates:
        return []

    changed = list(updates.keys())
    assignments = [f"{field} = ?" for field in changed]
    params = [updates[field] for field in changed]
    if touch_updated_at:
        assignments.append("updated_at = ?")
        params.append(utcnow().isoformat())
    params.append(paper_id)
    conn.execute(
        f"UPDATE papers SET {', '.join(assignments)} WHERE id = ?",
        params,
    )
    if "title" in updates:
        # The title trigger cleared the stored dedup key; key it again now.
        refresh_title_keys(conn, [paper_id])
    return changed
