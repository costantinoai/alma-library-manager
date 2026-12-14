"""A stored field known to be incomplete, on the paper enrichment ledger.

ONE owner for "this paper's author list is cut; ask again" (release audit M1).
OpenAlex LIST answers carry at most 100 authorships per work; a work whose
single-work completion failed is stored with the listed authors and marked
here. The mark is a sparse row in the SAME ledger the hydration runner uses
(`paper_enrichment_status`, PK ``(paper_id, source, purpose)``), with its own
``purpose`` so the metadata readers, which filter ``purpose = 'metadata'``, do
not see it:

- ``source = 'openalex'``, ``purpose = 'authorships'``;
- open: ``status = 'retryable_error'`` with ``attempts`` and a retry clock
  (``next_retry_at``); every failed completion moves the clock;
- closed: ``status = 'enriched'``, no clock (a complete list was stored).

A paper that never had a cut list has no row. The rehydrate runner selects a
paper whose mark is due (`authorships_due_sql`) and its merge replaces the
stored rows while the mark is open (`authorships_incomplete`).

These helpers only write on the caller's connection: the enclosing write unit
(`run_write_unit` / `write_section`) owns the commit, like the sidecar writer
that calls them.
"""

from __future__ import annotations

import sqlite3
from datetime import timedelta

from alma.core.time import utcnow, utcnow_sql
from alma.services.retry_policy import TRANSIENT_RETRY_AFTER

AUTHORSHIPS_SOURCE = "openalex"
AUTHORSHIPS_PURPOSE = "authorships"
_OPEN = "retryable_error"
_CLOSED = "enriched"


def mark_authorships_incomplete(
    conn: sqlite3.Connection,
    paper_id: str,
    *,
    lookup_key: str,
    reason: str = "openalex_list_cap",
    retry_after: timedelta = TRANSIENT_RETRY_AFTER,
) -> None:
    """Record that ``paper_id`` holds a cut author list; ask again after ``retry_after``.

    Each call is one failed completion: ``attempts`` grows and the clock moves
    to ``now + retry_after``.
    """
    now = utcnow()
    conn.execute(
        """
        INSERT INTO paper_enrichment_status (
            paper_id, source, purpose, lookup_key, fields_key, status, reason,
            attempts, last_attempt_at, next_retry_at, updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?)
        ON CONFLICT(paper_id, source, purpose) DO UPDATE SET
            lookup_key = excluded.lookup_key,
            status = excluded.status,
            reason = excluded.reason,
            attempts = CASE
                WHEN paper_enrichment_status.status = excluded.status
                THEN paper_enrichment_status.attempts + 1
                ELSE 1
            END,
            last_attempt_at = excluded.last_attempt_at,
            next_retry_at = excluded.next_retry_at,
            updated_at = excluded.updated_at
        """,
        (
            paper_id,
            AUTHORSHIPS_SOURCE,
            AUTHORSHIPS_PURPOSE,
            lookup_key or "",
            AUTHORSHIPS_PURPOSE,
            _OPEN,
            reason,
            now.isoformat(),
            (now + retry_after).isoformat(),
            now.isoformat(),
        ),
    )


def clear_authorships_incomplete(conn: sqlite3.Connection, paper_id: str) -> bool:
    """Close an open mark after a complete author list was stored. True if one was open."""
    now = utcnow().isoformat()
    cur = conn.execute(
        """
        UPDATE paper_enrichment_status
        SET status = ?, reason = 'complete', next_retry_at = NULL,
            last_attempt_at = ?, updated_at = ?
        WHERE paper_id = ? AND source = ? AND purpose = ? AND status = ?
        """,
        (_CLOSED, now, now, paper_id, AUTHORSHIPS_SOURCE, AUTHORSHIPS_PURPOSE, _OPEN),
    )
    return cur.rowcount > 0


def authorships_incomplete(conn: sqlite3.Connection, paper_id: str) -> bool:
    """True while ``paper_id``'s stored author list is marked cut (due or not)."""
    row = conn.execute(
        """
        SELECT 1 FROM paper_enrichment_status
        WHERE paper_id = ? AND source = ? AND purpose = ? AND status = ?
        """,
        (paper_id, AUTHORSHIPS_SOURCE, AUTHORSHIPS_PURPOSE, _OPEN),
    ).fetchone()
    return row is not None


def authorships_due_sql(alias: str = "p") -> str:
    """EXISTS predicate (papers alias ``alias``): an open mark whose clock has passed.

    Param-free so a selector can OR it in without touching its bind order:
    "now" is the owner's instant as a literal (`core.time.utcnow_sql`), read
    when the fragment is built. ``next_retry_at`` is naive-UTC ISO
    (`core.time.utcnow`), which compares as text against ``strftime`` of the
    same shape.
    """
    return f"""EXISTS (
        SELECT 1 FROM paper_enrichment_status fs
        WHERE fs.paper_id = {alias}.id
          AND fs.source = '{AUTHORSHIPS_SOURCE}'
          AND fs.purpose = '{AUTHORSHIPS_PURPOSE}'
          AND fs.status = '{_OPEN}'
          AND (fs.next_retry_at IS NULL
               OR fs.next_retry_at <= strftime('%Y-%m-%dT%H:%M:%f', {utcnow_sql()}))
    )"""


def defer_due_authorships(conn: sqlite3.Connection, paper_id: str, *, lookup_key: str, reason: str) -> bool:
    """Move the clock of a mark that is still due after a re-ask that settled nothing.

    The runner calls it for every paper it asked about. A completed list closed
    the mark and a failed completion already moved its clock; anything else
    (the batch request failed, the work is gone, it came back without authors)
    leaves a due mark, which would be picked again on every run. True if moved.
    """
    row = conn.execute(
        f"SELECT 1 FROM papers p WHERE p.id = ? AND {authorships_due_sql('p')}",
        (paper_id,),
    ).fetchone()
    if row is None:
        return False
    mark_authorships_incomplete(conn, paper_id, lookup_key=lookup_key, reason=reason)
    return True
