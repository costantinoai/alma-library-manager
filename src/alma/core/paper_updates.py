"""The stored dedup title key of ``papers`` (``title_key``) and the record of hand edits.

Paper metadata merges (fill-only text, counters by max, OpenAlex-owned
columns) belong to THE paper writer, `application.ingest.persist` and its
merge mode `merge_into_paper`; the per-source fill-only helper that lived
here is gone (guard: ``tests/test_ingest_persist_one_writer.py``).
"""

from __future__ import annotations

import json
import logging
import sqlite3
from collections.abc import Iterable, Mapping
from typing import Any

from alma.core.utils import normalize_title_key

logger = logging.getLogger(__name__)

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


# ============================================================================
# papers.edited_fields — the columns the user edited by hand
# ============================================================================
#
# The Library edit dialog (`library.update_paper`, the one edit route) writes
# title, authors and abstract. Each of these the user CHANGED is listed in
# ``papers.edited_fields`` (a JSON list of column names; NULL = none), and no
# source writes a listed column again: neither the paper writer's merge rule
# (`ingest._merge_updates`) nor a twin merge (`paper_groups.merged_metadata`).
# A column the dialog sends with its stored value is not an edit.

#: Columns the user can edit by hand.
HAND_EDITABLE_COLUMNS = ("title", "authors", "abstract")
#: DDL of the column, shared by the bootstrap schema and its migration.
EDITED_FIELDS_COLUMN_DDL = "TEXT"


def hand_edited_columns(row: Mapping[str, Any] | sqlite3.Row) -> frozenset[str]:
    """The columns of a stored ``papers`` row the user edited by hand (no source writes them)."""
    text = row["edited_fields"] if "edited_fields" in row.keys() else None
    return frozenset(json.loads(text)) if text else frozenset()


def not_hand_edited_sql(column: str) -> str:
    """SQL predicate on ``papers``: the user has not edited ``column`` by hand.

    The write-time form of :func:`hand_edited_columns`, for a guarded UPDATE:
    a hand edit made after the writer read the row (even one that kept the
    same text) still stops the write.
    """
    if column not in HAND_EDITABLE_COLUMNS:
        raise ValueError(f"{column!r} is not a hand-editable column")
    return (
        "NOT EXISTS (SELECT 1 FROM json_each(COALESCE(edited_fields, '[]')) "
        f"WHERE value = '{column}')"
    )


def record_hand_edits(stored: Mapping[str, Any], changes: Mapping[str, Any]) -> str | None:
    """The new ``edited_fields`` value after a hand edit, or None when no listed column changed.

    ``stored`` is the row before the edit, ``changes`` the columns the edit writes.
    """
    known = hand_edited_columns(stored)
    edited = {
        column
        for column in HAND_EDITABLE_COLUMNS
        if column in changes and changes[column] != stored.get(column)
    }
    if edited <= known:
        return None
    return json.dumps(sorted(known | edited))
