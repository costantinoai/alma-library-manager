"""Paper ingest tiers: the ONE owner of LIGHT / FULL (ledger 106 step 1b).

Owner decision 2026-11-08: two tiers decide upkeep, not what is fetched.

- **FULL**: Library, followed authors' works, anything Feed or Discovery has
  shown. Enriched, re-checked, counted by Health. Every existing row is FULL
  (migration 63 default), so nothing changes until a row is marked LIGHT.
- **LIGHT**: fetched once in batch (identity, title, year, authorships,
  vector), never re-fetched, never counted by Health, no local SPECTER2 fill
  ("vector unavailable" is a valid end state). Promoted to FULL the moment it
  is followed, saved or shown, and never demoted by a later LIGHT delivery.

Storage is one column, ``papers.ingest_tier`` (``'light'`` / ``'full'``), so
every upkeep selector filters with one predicate and promotion is one UPDATE.

What lives here, and nowhere else:

- the column DDL and the LIGHT index (shared by the bootstrap DDL and the
  migration);
- the SQL predicates: :func:`full_tier_sql` and :func:`maintained_paper_sql`
  (standalone AND full: the universe of every upkeep selector and Health count);
- the read API for ledger 108: :func:`tiers_of`, :func:`light_papers_for_author`;
- the one promotion writer: :func:`promote_to_full`, called by the owner of
  each event (follow: ``followed_authors.apply_follow_state``; save:
  ``library.add_to_library``; Inbox capture: ``paper_actions.promote_to_inbox``;
  shown: ``feed._insert_feed_item`` and ``discovery._materialize_slate``);
- the declared one-time operation that marks the background-only works LIGHT
  (:func:`schedule_mark_background_works_light`);
- the one demotion writer, :func:`demote_to_light`, which that operation and
  ``authors.delete_author`` (a skip-only paper kept as its skip's anchor) use.

Dedup, sidecars and same-work settling keep seeing LIGHT rows (they use
``standalone_paper_sql`` / ``is_standalone_paper``, not the predicate here):
a LIGHT row is still the paper's identity, and hiding it from dedup would
create duplicates.

Write discipline: nothing here opens a write unit except the one-time
operation (:func:`mark_background_works_light`, the outermost writer on the
job's own connection, short units per chunk). :func:`promote_to_full` writes
on the caller's connection inside the caller's unit, and schedules only through
``run_after_gate_release``.
"""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Iterable, Iterator
from typing import Any, Literal

from alma.core.sql_helpers import standalone_paper_sql
from alma.core.utils import normalize_id_list

logger = logging.getLogger(__name__)

Tier = Literal["light", "full"]
LIGHT: Tier = "light"
FULL: Tier = "full"
TIERS: tuple[Tier, ...] = (LIGHT, FULL)

#: Column DDL, one copy for the bootstrap schema and migration 63. Every
#: existing row lands FULL: adding the column changes no behaviour.
INGEST_TIER_COLUMN_DDL = (
    "TEXT NOT NULL DEFAULT 'full' CHECK (ingest_tier IN ('light', 'full'))"
)
#: LIGHT rows are the minority; a partial index keeps the tier reads cheap.
LIGHT_TIER_INDEX_SQL = (
    "CREATE INDEX IF NOT EXISTS idx_papers_light ON papers(id) WHERE ingest_tier = 'light'"
)

#: Belt for "no silent Library subset": a row that enters the Library or the
#: Inbox is FULL whatever writer moved it (the owners below also promote
#: explicitly, before their status write, so the promotion re-queues upkeep).
#: The same trigger fires when a writer sets LIGHT on a Library / Inbox row, so
#: such a row can never be LIGHT. Shared by the bootstrap DDL and migration 63.
USER_STATUS_FULL_TRIGGER_SQL = (
    "CREATE TRIGGER IF NOT EXISTS trg_papers_user_status_full "
    "AFTER UPDATE OF status, ingest_tier ON papers "
    "WHEN NEW.ingest_tier = 'light' AND NEW.status IN ('library', 'inbox') "
    "BEGIN UPDATE papers SET ingest_tier = 'full' WHERE id = NEW.id; END"
)
TIER_DDL: tuple[str, ...] = (LIGHT_TIER_INDEX_SQL, USER_STATUS_FULL_TRIGGER_SQL)

#: Activity identity of the declared one-time operation.
MARK_BACKGROUND_LIGHT_OPERATION_KEY = "papers.tier.mark_background_light"

#: SQLite's default variable limit is 32,766 on current builds; stay far below.
_CHUNK = 500


def _chunks(values: list[str], size: int = _CHUNK) -> Iterator[list[str]]:
    for start in range(0, len(values), size):
        yield values[start:start + size]


def _placeholders(values: list[Any]) -> str:
    return ",".join("?" for _ in values)


# ---------------------------------------------------------------------------
# SQL predicates
# ---------------------------------------------------------------------------


def full_tier_sql(alias: str = "p") -> str:
    """SQL predicate: the row is FULL (maintained, counted, re-checked)."""
    p = f"{alias}." if alias else ""
    return f"{p}ingest_tier = '{FULL}'"


def maintained_paper_sql(alias: str = "p") -> str:
    """SQL predicate for the upkeep universe: a standalone paper in the FULL tier.

    Every Health count, maintenance selector, rehydration / vector / local-fill
    selector reads this, so a LIGHT paper is neither re-fetched nor counted.
    Per the Health H-1 rule a metric uses it for numerator, denominator,
    fingerprint and drilldown together.
    """
    return f"({standalone_paper_sql(alias)} AND {full_tier_sql(alias)})"


# ---------------------------------------------------------------------------
# Read API (ledger 108)
# ---------------------------------------------------------------------------


def tiers_of(conn: sqlite3.Connection, paper_ids: Iterable[str]) -> dict[str, Tier]:
    """Tier of each known paper id. Unknown ids are absent from the result."""
    ids = normalize_id_list(list(paper_ids))
    out: dict[str, Tier] = {}
    for chunk in _chunks(ids):
        for row in conn.execute(
            f"SELECT id, ingest_tier FROM papers WHERE id IN ({_placeholders(chunk)})",
            chunk,
        ):
            out[str(row[0])] = str(row[1])  # type: ignore[assignment]
    return out


def light_papers_for_author(conn: sqlite3.Connection, author_openalex_id: str | None) -> list[str]:
    """LIGHT paper ids linked to one author through ``publication_authors``.

    The id is canonicalised first (an authorship is stored under the merge
    survivor's id), then matched case-insensitively, which rides the
    ``idx_pubauthors_oid_lower`` expression index.
    """
    from alma.core.author_identity import canonical_author_oid

    oid = canonical_author_oid(conn, author_openalex_id)
    if not oid:
        return []
    rows = conn.execute(
        """
        SELECT DISTINCT p.id
        FROM publication_authors pa
        JOIN papers p ON p.id = pa.paper_id
        WHERE lower(pa.openalex_id) = lower(?)
          AND p.ingest_tier = ?
        ORDER BY p.id
        """,
        (oid, LIGHT),
    ).fetchall()
    return [str(row[0]) for row in rows]


def tier_counts(conn: sqlite3.Connection) -> dict[str, int]:
    """Rows per tier plus the background-only FULL rows the one-time op would mark."""
    counts = {tier: 0 for tier in TIERS}
    for row in conn.execute("SELECT ingest_tier, COUNT(*) FROM papers GROUP BY ingest_tier"):
        counts[str(row[0])] = int(row[1] or 0)
    candidates = conn.execute(
        f"SELECT COUNT(*) FROM papers p WHERE {background_only_works_sql('p')}"
    ).fetchone()
    return {
        "full": counts[FULL],
        "light": counts[LIGHT],
        "background_only_full": int(candidates[0] or 0),
    }


# ---------------------------------------------------------------------------
# Promotion: the one writer LIGHT -> FULL
# ---------------------------------------------------------------------------


def promote_to_full(
    conn: sqlite3.Connection,
    paper_ids: Iterable[str],
    *,
    reason: str,
    auto_schedule: bool = True,
) -> list[str]:
    """Promote LIGHT papers to FULL and put them back in upkeep. Returns the promoted ids.

    Called by the owner of each event that makes a paper FULL (follow, save,
    Inbox capture, Feed item, Discovery slate). Never demotes: a FULL id is
    left alone, so the call is safe on any id list and costs one indexed
    UPDATE when nothing is LIGHT.

    A promoted paper had no upkeep while LIGHT, so it is enqueued for
    hydration (ledger rows only). ``auto_schedule=True`` then asks for ONE
    coalesced sweep after the caller's commit (``run_after_gate_release`` with
    the same coalesce key ``enqueue_pending_hydration`` uses). A caller that
    schedules its own target-scoped sweep (the Discovery slate), or that may
    hold an ungated transaction it must not have committed early (follow, the
    Feed refresh loop), passes False: the durable ``pending`` ledger rows are
    then swept by ``drain_pending_hydration_periodic``.

    Writes on the caller's connection inside the caller's transaction; opens
    no unit of its own.
    """
    ids = normalize_id_list(list(paper_ids))
    if not ids:
        return []
    promoted: list[str] = []
    for chunk in _chunks(ids):
        rows = conn.execute(
            f"UPDATE papers SET ingest_tier = ? "
            f"WHERE ingest_tier = ? AND id IN ({_placeholders(chunk)}) RETURNING id",
            (FULL, LIGHT, *chunk),
        ).fetchall()
        promoted.extend(str(row[0]) for row in rows)
    if not promoted:
        return []
    logger.info("promoted %d LIGHT paper(s) to FULL (%s)", len(promoted), reason)

    from alma.services.corpus_rehydrate import enqueue_pending_hydration

    queued = False
    for paper_id in promoted:
        queued = enqueue_pending_hydration(conn, paper_id, auto_schedule=False) or queued
    if queued and auto_schedule:
        schedule_hydration_after_promotion(conn, reason=reason)
    return promoted


def schedule_hydration_after_promotion(conn: sqlite3.Connection, *, reason: str) -> None:
    """Ask for ONE coalesced hydration sweep after the caller's commit.

    For an owner that promotes BEFORE its own status write (``auto_schedule=False``,
    so the belt trigger cannot swallow the promotion) and asks for the sweep
    after its last write, so an ungated caller is never committed halfway.
    """
    from alma.core.db_write import run_after_gate_release
    from alma.services.corpus_rehydrate import schedule_pending_hydration_sweep

    def _schedule() -> None:
        try:
            schedule_pending_hydration_sweep(reason=f"tier_promotion:{reason}")
        except Exception as exc:
            # The promotion is committed and its ledger rows are durable: the
            # next drain re-arms them, so a scheduling failure is a warning.
            logger.warning("hydration sweep after tier promotion not scheduled: %s", exc)

    run_after_gate_release(
        _schedule,
        conn=conn,
        label="promote_to_full",
        coalesce_key="pending_hydration_sweep",
    )


def promote_author_works(conn: sqlite3.Connection, author_id: str, *, reason: str) -> list[str]:
    """Promote the LIGHT works of one author row (``authors.id``): the follow event.

    Enqueues only (``auto_schedule=False``): the follow flip must stay one
    transaction, and an ungated caller would otherwise be committed early by
    ``run_after_gate_release``. The durable ``pending`` ledger rows are swept by
    ``drain_pending_hydration_periodic``.
    """
    row = conn.execute("SELECT openalex_id FROM authors WHERE id = ?", (author_id,)).fetchone()
    oid = str((row[0] if row else "") or "").strip()
    if not oid:
        return []
    return promote_to_full(
        conn, light_papers_for_author(conn, oid), reason=reason, auto_schedule=False
    )


# ---------------------------------------------------------------------------
# The declared one-time operation: background-only works -> LIGHT
# ---------------------------------------------------------------------------


def background_only_works_sql(alias: str = "p") -> str:
    """SQL predicate: a FULL paper that is in the corpus only through a background co-author.

    The co-authors' works pulled in with imported Library papers. Conservative: any sign that
    the user met the paper keeps it FULL.

    - FULL, standalone, still ``tracked`` (not Library, Inbox, dismissed or
      removed), unrated, and with no provenance (the author-works writer never
      sets ``added_from``; Feed, Discovery and imports do);
    - at least one active background author, and no followed author;
    - never shown or judged: no Feed item, no Discovery recommendation, no Inbox
      message, no feedback event other than a skip. A skip claims no paper;
      its signal outlives the demotion because a LIGHT
      paper keeps its row and vector.

    Set-shaped on purpose: each author / surface set is an uncorrelated ``IN``
    list SQLite builds once per statement. The join form (``lower()`` on both
    sides) could not use the authors index and took 15 s on an 18k-paper copy;
    this form takes 0.1 s there and selects the same 2,729 rows.
    """
    # The event vocabulary lives in `services`, which imports `core`: read at call time.
    from alma.services.feedback_substrate import SKIP_EVENT

    p = alias
    return f"""(
        {p}.ingest_tier = '{FULL}'
        AND {standalone_paper_sql(p)}
        AND {p}.status = 'tracked'
        AND COALESCE({p}.rating, 0) = 0
        AND COALESCE(TRIM({p}.added_from), '') = ''
        AND EXISTS (
            SELECT 1 FROM publication_authors bpa
            WHERE bpa.paper_id = {p}.id
              AND lower(bpa.openalex_id) IN (
                  SELECT lower(ba.openalex_id) FROM authors ba
                  WHERE COALESCE(ba.author_type, '') = 'background'
                    AND COALESCE(ba.status, '') <> 'removed'
                    AND COALESCE(TRIM(ba.openalex_id), '') <> ''
              )
        )
        AND NOT EXISTS (
            SELECT 1 FROM publication_authors fpa
            WHERE fpa.paper_id = {p}.id
              AND lower(fpa.openalex_id) IN (
                  SELECT lower(fa.openalex_id) FROM authors fa
                  JOIN followed_authors ff ON ff.author_id = fa.id
                  WHERE COALESCE(TRIM(fa.openalex_id), '') <> ''
              )
        )
        AND {p}.id NOT IN (SELECT paper_id FROM feed_items WHERE paper_id IS NOT NULL)
        AND {p}.id NOT IN (SELECT paper_id FROM recommendations WHERE paper_id IS NOT NULL)
        AND {p}.id NOT IN (SELECT paper_id FROM inbox_messages WHERE paper_id IS NOT NULL)
        AND {p}.id NOT IN (
            SELECT entity_id FROM feedback_events
            WHERE entity_type IN ('publication', 'paper') AND entity_id IS NOT NULL
              AND event_type <> '{SKIP_EVENT}'
        )
    )"""


def _mark_light_chunk(conn: sqlite3.Connection, ids: list[str]) -> tuple[int, int]:
    """Mark one chunk LIGHT inside the caller's unit. Returns (marked, ledger rows removed).

    The selection is re-checked in the UPDATE: a paper shown, saved or followed
    between the read and this write stays FULL.
    """
    return demote_to_light(conn, ids, where=background_only_works_sql("papers"))


def demote_to_light(
    conn: sqlite3.Connection, ids: list[str], *, where: str = "1=1"
) -> tuple[int, int]:
    """Mark the given papers LIGHT inside the caller's unit: the one demotion writer.

    A LIGHT paper keeps its row and its vector but has no upkeep, so its
    never-run ``pending`` / ``queued`` hydration ledger rows are removed in the
    same unit. Promotion (:func:`promote_to_full`) reverses it.

    Parameters
    ----------
    conn : sqlite3.Connection
        The database, inside the caller's write unit.
    ids : list of str
        The papers to demote.
    where : str
        An extra SQL condition on ``papers`` that each paper must still meet.

    Returns
    -------
    tuple of (int, int)
        The papers marked LIGHT and the ledger rows removed.
    """
    if not ids:
        return 0, 0
    marked = [
        str(row[0])
        for row in conn.execute(
            f"UPDATE papers SET ingest_tier = ? "
            f"WHERE id IN ({_placeholders(ids)}) AND ({where}) "
            f"RETURNING id",
            (LIGHT, *ids),
        ).fetchall()
    ]
    if not marked:
        return 0, 0
    removed = conn.execute(
        f"DELETE FROM paper_enrichment_status "
        f"WHERE status IN ('pending', 'queued') AND paper_id IN ({_placeholders(marked)})",
        marked,
    ).rowcount
    return len(marked), int(removed or 0)


def mark_background_works_light(conn: sqlite3.Connection) -> dict[str, Any]:
    """Mark the background-only works LIGHT: the body of the one-time operation.

    The outermost writer (the job runner calls it on its own connection): the
    selection and the counts are plain reads, and each chunk of
    ``_CHUNK`` ids is written in its own short ``run_write_unit``, so the write
    lock is never held across the whole corpus (golden rule 1).

    Idempotent: a second run finds nothing to mark. Reversible by promotion:
    each marked paper goes back to FULL (and is re-enqueued) the moment it is
    followed, saved or shown.

    A LIGHT paper has no upkeep, so its never-run ``pending`` / ``queued``
    hydration ledger rows are removed in the same unit; otherwise the
    hydration drain would keep counting them and scheduling sweeps whose
    selectors skip LIGHT. Attempted rows (outcomes, clocks) stay as history.
    Promotion re-enqueues through ``enqueue_pending_hydration``.
    """
    from alma.core.db_write import run_write_unit

    before = tier_counts(conn)
    ids = [
        str(row[0])
        for row in conn.execute(
            f"SELECT p.id FROM papers p WHERE {background_only_works_sql('p')} ORDER BY p.id"
        )
    ]
    marked = 0
    ledger_rows_removed = 0
    for chunk in _chunks(ids):
        chunk_marked, chunk_removed = run_write_unit(
            conn,
            lambda chunk=chunk: _mark_light_chunk(conn, chunk),
            label=MARK_BACKGROUND_LIGHT_OPERATION_KEY,
        )
        marked += chunk_marked
        ledger_rows_removed += chunk_removed
    after = tier_counts(conn)
    return {
        "marked_light": int(marked),
        "pending_ledger_rows_removed": int(ledger_rows_removed),
        "before": before,
        "after": after,
    }


def schedule_mark_background_works_light(*, trigger_source: str = "user") -> str | None:
    """Queue the declared one-time operation as an Activity job. Returns its job id.

    Not run at startup: an operator triggers it once (``POST
    /api/v1/health/one-time/mark-background-light``). Idempotent against an
    already-running copy (``schedule_with_envelope``) and against a second run
    (nothing left to mark). The Activity row's result carries the tier counts
    before and after.
    """
    from alma.core.job_envelope import schedule_with_envelope

    def _runner_factory(job_id: str):
        def _run() -> dict[str, Any]:
            from alma.api.deps import open_db_connection
            from alma.api.scheduler import add_job_log

            conn = open_db_connection()
            try:
                result = mark_background_works_light(conn)
            finally:
                conn.close()
            message = (
                f"Marked {result['marked_light']} background-only work(s) LIGHT "
                f"(FULL {result['before']['full']} → {result['after']['full']}, "
                f"LIGHT {result['before']['light']} → {result['after']['light']}; "
                f"{result['pending_ledger_rows_removed']} never-run hydration row(s) dropped)"
            )
            add_job_log(job_id, message, step="marked", data=result)
            return {**result, "message": message}

        return _run

    return schedule_with_envelope(
        operation_key=MARK_BACKGROUND_LIGHT_OPERATION_KEY,
        job_id_prefix="papers_tier_light",
        trigger_source=trigger_source,
        queued_message="Mark background-only works LIGHT (one-time)",
        runner_factory=_runner_factory,
        log_message="One-time operation queued: background-only works to the LIGHT tier",
    )
