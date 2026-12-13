"""Helpers for canonical followed-author identity management."""

from __future__ import annotations

import logging
import math
import sqlite3
from datetime import datetime, timedelta
from typing import Any

from alma.core.author_identity import author_operation_key, canonical_author_oid
from alma.core.sql_helpers import is_missing_table, standalone_paper_sql, table_exists
from alma.core.time import utcnow
from alma.core.utils import normalize_openalex_id

logger = logging.getLogger(__name__)
# An author goes STALE when nothing has pulled them in over ~4 months —
# where "pulled" means ANY successful ingest path: a full-history backfill
# (operation_status success) OR the author's feed monitor completing a
# refresh (feed_monitors.last_success_at). An author flowing through an
# active monitor is being kept current and must not be called stale just
# because the formal backfill is old.
_AUTHOR_BACKFILL_STALE_AFTER_DAYS = 120
_AUTHOR_BACKFILL_MIN_EXPECTED = 5
_AUTHOR_BACKFILL_EXPECTED_RATIO = 0.20

# Why an author's historical corpus is kept current. A followed author is kept
# because the user follows them; a Library author because they wrote a paper
# the user saved, without being followed. The scope changes one thing: the
# follow action builds a followed author's first corpus, while nothing builds a
# Library author's first corpus except the upkeep sweep.
UPKEEP_FOLLOWED = "followed"
UPKEEP_LIBRARY = "library"

# A Library author (named on saved papers, not followed) is kept current like a
# followed author once they are named on at least this many saved, first-class
# papers. The other Library authors are not kept current, and Health says how
# many they are.
LIBRARY_UPKEEP_MIN_SAVED_PAPERS = 3

# Why a row made while canonicalizing followed_authors exists.
_CANONICALIZATION_REASON = "Created from followed_authors canonicalization"


def _parse_iso_datetime(value: object) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        # A stored timestamp that is not ISO reads as unknown (no age, not stale).
        logger.warning("Followed-author timestamp unreadable, read as unknown: %r", text)
        return None


def _insert_author_row(
    db: sqlite3.Connection,
    *,
    author_id: str,
    name: str,
    openalex_id: str | None = None,
    author_type: str = "followed",
    reason: str = _CANONICALIZATION_REASON,
) -> None:
    payload: dict[str, object] = {
        "id": author_id,
        "name": name,
        "author_type": author_type,
        "added_at": utcnow().isoformat(),
        "id_resolution_status": "resolved_manual" if openalex_id else "unresolved",
        "id_resolution_reason": reason,
        "id_resolution_updated_at": utcnow().isoformat(),
    }
    if openalex_id:
        payload["openalex_id"] = openalex_id

    col_sql = ", ".join(payload.keys())
    placeholder_sql = ", ".join("?" for _ in payload)
    db.execute(
        f"INSERT OR IGNORE INTO authors ({col_sql}) VALUES ({placeholder_sql})",
        list(payload.values()),
    )


def resolve_canonical_author_id(
    db: sqlite3.Connection,
    author_ref: str,
    *,
    create_if_missing: bool = False,
    fallback_name: str | None = None,
    author_type: str = "followed",
    creation_reason: str = _CANONICALIZATION_REASON,
) -> str | None:
    """Resolve any author reference to the canonical ``authors.id`` contract.

    With ``create_if_missing``, a reference no row holds gets a new row of
    ``author_type`` whose ``id_resolution_reason`` is ``creation_reason``.
    """
    if not table_exists(db, "authors"):
        return str(author_ref or "").strip() or None

    raw = str(author_ref or "").strip()
    if not raw:
        return None
    # A merged-away id means its survivor, whatever row it still has.
    raw = canonical_author_oid(db, raw)

    try:
        # OpenAlex author ids are case-insensitive identifiers, and the two
        # tables disagree on case: `authors.id` is stored lower-cased while
        # `publication_authors.openalex_id` (what the author map's nodes are
        # keyed by) is upper-cased. A case-SENSITIVE match therefore missed the
        # existing row and `create_if_missing` minted a duplicate author under
        # the other casing. Exact match still wins; the case-folded match is the
        # fallback (2026-07-26).
        row = db.execute(
            "SELECT id FROM authors WHERE id = ? OR lower(id) = lower(?) "
            "ORDER BY (id = ?) DESC LIMIT 1",
            (raw, raw, raw),
        ).fetchone()
        if row:
            return str(row["id"] if isinstance(row, sqlite3.Row) else row[0])
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
        return raw

    normalized_oa = normalize_openalex_id(raw)
    if normalized_oa:
        row = db.execute(
            "SELECT id FROM authors WHERE lower(openalex_id) = lower(?) LIMIT 1",
            (normalized_oa,),
        ).fetchone()
        if row:
            return str(row["id"] if isinstance(row, sqlite3.Row) else row[0])

    if not create_if_missing:
        return None

    canonical_id = normalized_oa or raw
    name = (fallback_name or normalized_oa or raw).strip() or canonical_id
    try:
        _insert_author_row(
            db,
            author_id=canonical_id,
            name=name,
            openalex_id=normalized_oa or None,
            author_type=author_type,
            reason=creation_reason,
        )
    except Exception as exc:
        logger.warning("Failed to create canonical author row for '%s': %s", raw, exc)
        return None
    return canonical_id


def library_author_identities_sql() -> str:
    """SELECT of every OpenAlex identity named on a saved, first-class Library paper.

    Each row is ``(author_oid, saved_papers, name, followed)``: the lower-cased
    OpenAlex id, the number of saved papers that name it, one display name from
    those authorships, and 1 when a followed author row holds the identity.
    Saved means ``papers.status = 'library'``; first-class means not a dedup
    twin, a part-of child or a component (``standalone_paper_sql``).
    """
    # The alias is `author_oid`, never `oid`: in SQLite `oid` names the rowid.
    return f"""
        SELECT lower(trim(pa.openalex_id)) AS author_oid,
               COUNT(DISTINCT p.id) AS saved_papers,
               MIN(pa.display_name) AS name,
               lower(trim(pa.openalex_id)) IN (
                   SELECT lower(trim(fa_a.openalex_id))
                   FROM authors fa_a
                   JOIN followed_authors fa ON fa.author_id = fa_a.id
                   WHERE COALESCE(TRIM(fa_a.openalex_id), '') <> ''
               ) AS followed
        FROM publication_authors pa
        JOIN papers p ON p.id = pa.paper_id
        WHERE p.status = 'library'
          AND {standalone_paper_sql('p')}
          AND COALESCE(TRIM(pa.openalex_id), '') <> ''
        GROUP BY author_oid
    """


def library_upkeep_identities_sql() -> str:
    """SELECT ``(author_oid, name)`` of the Library authors kept current.

    Not followed, and named on at least ``LIBRARY_UPKEEP_MIN_SAVED_PAPERS``
    saved, first-class papers. Followed authors are kept current as followed.
    """
    return f"""
        SELECT author_oid, name FROM ({library_author_identities_sql()})
        WHERE NOT followed AND saved_papers >= {int(LIBRARY_UPKEEP_MIN_SAVED_PAPERS)}
    """


def count_library_authors_not_kept_current(db: sqlite3.Connection) -> int:
    """How many Library authors the upkeep leaves out: not followed, below the threshold."""
    row = db.execute(
        f"""
        SELECT COUNT(*) FROM ({library_author_identities_sql()})
        WHERE NOT followed AND saved_papers < {int(LIBRARY_UPKEEP_MIN_SAVED_PAPERS)}
        """
    ).fetchone()
    return int(row[0] or 0)


def library_not_kept_current_text(count: int) -> str:
    """The one sentence Health and Activity use for the Library authors left out."""
    return (
        f"{count} Library authors are not kept current: only followed authors and "
        f"Library authors with {int(LIBRARY_UPKEEP_MIN_SAVED_PAPERS)}+ saved papers are."
    )


def library_authors_missing_rows(db: sqlite3.Connection) -> list[tuple[str, str]]:
    """The kept-current Library identities no ``authors`` row holds yet. A read.

    Returns ``(openalex_id, name)`` pairs. A row in any status counts as held,
    so an author the user removed is never brought back.
    """
    rows = db.execute(
        f"""
        SELECT author_oid, name FROM ({library_upkeep_identities_sql()})
        WHERE author_oid NOT IN (
            SELECT lower(trim(openalex_id)) FROM authors
            WHERE COALESCE(TRIM(openalex_id), '') <> ''
        )
        ORDER BY author_oid
        """
    ).fetchall()
    return [(str(r[0]), str(r[1] or "").strip()) for r in rows]


def create_library_author_rows(db: sqlite3.Connection, identities: list[tuple[str, str]]) -> int:
    """Give each kept-current Library identity a background ``authors`` row.

    The write step after ``library_authors_missing_rows``: the caller holds the
    write section. Each row goes through ``resolve_canonical_author_id``, which
    looks the identity up again, so a row another writer made since the read is
    reused, not doubled. Returns the number of identities handled; a row that
    cannot be written raises.
    """
    for openalex_id, name in identities:
        author_id = resolve_canonical_author_id(
            db,
            openalex_id,
            create_if_missing=True,
            fallback_name=name or None,
            author_type="background",
            creation_reason=(
                f"Library author: named on {int(LIBRARY_UPKEEP_MIN_SAVED_PAPERS)}+ saved papers"
            ),
        )
        if not author_id:
            raise RuntimeError(f"No authors row could be written for Library author {openalex_id}")
    return len(identities)


def ensure_followed_author_contract(db: sqlite3.Connection) -> int:
    """Backfill ``followed_authors`` so every row references a real, active author."""
    if not table_exists(db, "followed_authors"):
        return 0

    rows = db.execute(
        "SELECT author_id, followed_at, notify_new_papers FROM followed_authors"
    ).fetchall()
    changed = 0

    for row in rows:
        raw_author_id = str(row["author_id"] if isinstance(row, sqlite3.Row) else row[0]).strip()
        followed_at = str(row["followed_at"] if isinstance(row, sqlite3.Row) else row[1] or "")
        notify_new = int((row["notify_new_papers"] if isinstance(row, sqlite3.Row) else row[2]) or 0)
        canonical_id = resolve_canonical_author_id(
            db,
            raw_author_id,
            create_if_missing=True,
            fallback_name=normalize_openalex_id(raw_author_id) or raw_author_id,
        )
        if not canonical_id:
            continue
        if canonical_id == raw_author_id:
            continue

        existing = db.execute(
            "SELECT followed_at, notify_new_papers FROM followed_authors WHERE author_id = ?",
            (canonical_id,),
        ).fetchone()
        if existing:
            existing_followed_at = str(existing["followed_at"] if isinstance(existing, sqlite3.Row) else existing[0] or "")
            merged_followed_at = min(
                [v for v in (followed_at, existing_followed_at) if v],
                default=utcnow().isoformat(),
            )
            merged_notify = max(
                notify_new,
                int((existing["notify_new_papers"] if isinstance(existing, sqlite3.Row) else existing[1]) or 0),
            )
            db.execute(
                "UPDATE followed_authors SET followed_at = ?, notify_new_papers = ? WHERE author_id = ?",
                (merged_followed_at, merged_notify, canonical_id),
            )
            db.execute("DELETE FROM followed_authors WHERE author_id = ?", (raw_author_id,))
        else:
            db.execute(
                "UPDATE followed_authors SET author_id = ? WHERE author_id = ?",
                (canonical_id, raw_author_id),
            )
        changed += 1

    # A follow can reach a soft-removed row by rekeying above or by an author
    # merge. Follow wins, so such a row is active.
    changed += db.execute(
        "UPDATE authors SET status = 'active' WHERE status = 'removed' "
        "AND id IN (SELECT author_id FROM followed_authors)"
    ).rowcount

    return changed


def apply_follow_state(
    db: sqlite3.Connection,
    author_id: str,
    *,
    followed: bool,
) -> bool:
    """Atomically flip one author's follow state across all three tables.

    Three tables encode follow state and they must stay in lock-step:

    1. ``followed_authors`` — the canonical list surfaced on the Authors
       page. Primary source of truth.
    2. ``authors.author_type`` — denormalized flag read by list/detail
       endpoints (``followed`` vs ``background``).
    3. ``feed_monitors`` (``monitor_type='author'``) — the monitor row
       that powers Feed refresh for this author.

    Historically these drifted because each write path touched a subset
    (import pipelines set ``author_type='followed'`` without inserting
    into ``followed_authors``; ``_sync_follow_state`` in the authors route
    updated two of three and left the monitor for the next Feed refresh).
    This helper is the single entry point: callers flip follow state
    through here and every table lands in the same state, same
    transaction, same request.

    Returns True when a hydration row was enqueued for this author — the
    CALLER must invoke ``schedule_pending_author_hydration_sweep(...)``
    AFTER its transaction commits. Scheduling from inside the open write
    transaction self-deadlocks: the job envelope's ``find_active_job`` →
    ``reap_orphan_jobs`` writes through the scheduler's OWN connection,
    which then blocks on the very write lock this transaction still holds
    (caught live 2026-06-05 in a thread dump, which ``py-spy dump`` takes
    now; same rule as the author-merge tail — sweeps are scheduled
    post-commit, see ``author_merge.merge_author_profiles``).
    """
    ensure_followed_author_contract(db)
    # ``followed_authors`` is the primary key in this module; the other
    # two are mirrors.
    db.execute(
        """CREATE TABLE IF NOT EXISTS followed_authors (
            author_id TEXT PRIMARY KEY,
            followed_at TEXT NOT NULL,
            notify_new_papers INTEGER DEFAULT 1
        )"""
    )
    now = utcnow().isoformat()
    if followed:
        db.execute(
            """
            INSERT OR IGNORE INTO followed_authors (author_id, followed_at, notify_new_papers)
            VALUES (?, ?, 1)
            """,
            (author_id, now),
        )
        # Follow wins over an earlier soft-removal: a followed author is active.
        db.execute(
            "UPDATE authors SET author_type = 'followed', status = 'active' WHERE id = ?",
            (author_id,),
        )
        # Follow is a FULL event (ledger 106 step 1b): the author's LIGHT works
        # rejoin upkeep. Ledger rows only, nothing scheduled from inside this
        # transaction (see the docstring); the hydration drain sweeps them.
        from alma.core.paper_tiers import promote_author_works

        promote_author_works(db, author_id, reason="follow")
    else:
        db.execute("DELETE FROM followed_authors WHERE author_id = ?", (author_id,))
        db.execute("UPDATE authors SET author_type = 'background' WHERE id = ?", (author_id,))

    # Mirror into feed_monitors. Import here to avoid a circular dep at
    # module load — feed_monitors imports from followed_authors as well.
    from alma.application.feed_monitors import sync_author_monitors

    sync_author_monitors(db)

    # Follow-time metadata hydration is targeted to this author. It fills
    # profile fields, affiliation evidence, and ORCID aliases without making
    # the follow request wait on external sources. ONLY the enqueue happens
    # here (a same-connection write that belongs in this transaction); the
    # sweep that processes the row is the caller's post-commit job — see
    # the docstring for the self-deadlock this avoids.
    needs_hydration_sweep = False
    if followed:
        try:
            from alma.services.author_hydrate import enqueue_pending_author_hydration

            needs_hydration_sweep = bool(
                enqueue_pending_author_hydration(
                    db,
                    author_id,
                    priority="high",
                    reason="author_follow",
                )
            )
        except Exception as exc:
            logger.debug("author hydration enqueue skipped for %s: %s", author_id, exc)

    # Eager GC after unfollow: the author may now be orphan (no live
    # paper attachment AND no longer followed). Audited soft-remove.
    # Skipped on the follow path because following an author is by
    # definition a "reason to keep" — `is_orphan_author` would
    # short-circuit anyway, but skipping the call is cheaper.
    if not followed:
        from alma.application.author_lifecycle import gc_author_if_orphan
        from alma.application.gap_radar import record_missing_author_remove

        gc_author_if_orphan(db, author_id, reason="unfollowed")

        # Suppress this author from /authors/suggestions. Without this,
        # an unfollowed author whose corpus already lives in the local
        # publication_authors / publication_references graph immediately
        # re-surfaces in `library_core` / `adjacent` / `cited_by_high_signal`
        # buckets — the author rail uses `missing_author_feedback` as the
        # single suppression mechanism (`get_missing_author_feedback_state`
        # → `suppressed`), and unfollow used to skip writing it.
        # Hard signal (-0.82, 120d half-life) because unfollow is a
        # deliberate "stop showing me this person" action, stronger than
        # a one-off suggestion dismiss.
        oid_row = db.execute(
            "SELECT openalex_id FROM authors WHERE id = ?", (author_id,),
        ).fetchone()
        oid = str((oid_row["openalex_id"] if oid_row else "") or "").strip()
        if oid:
            try:
                record_missing_author_remove(db, oid, hard=True)
            except ValueError:
                pass

    return needs_hydration_sweep


def schedule_followed_author_historical_backfill(
    author_id: str,
    *,
    trigger: str = "follow",
    parent_job_id: str | None = None,
    identity_checked: bool = False,
) -> dict | None:
    """Queue a full-history author refresh for a followed author.

    Consolidated 2026-04-24: this used to create an `authors.history_backfill`
    operation_key distinct from `authors.deep_refresh:{id}`, which meant the
    two jobs didn't dedup and could race on the same author's papers (the 2h
    double-failure under a `UNIQUE constraint failed: papers.openalex_id`).
    Both entry points now share `authors.deep_refresh:{author_id}` as their
    canonical operation_key, and `job_envelope.start_or_join` finds and
    publishes under one lock, so a second queuing (even at the same moment)
    returns the in-flight job.
    """
    author_key = str(author_id or "").strip()
    if not author_key:
        return None

    from alma.api.deps import open_db_connection
    from alma.api.scheduler import activity_envelope, add_job_log
    from alma.core.job_envelope import start_or_join

    def _runner(job_id: str) -> dict:
        conn = open_db_connection()
        try:
            from alma.api.routes.authors import _refresh_author_cache_impl

            add_job_log(
                job_id,
                f"Historical corpus backfill started for {author_key}",
                step="history_backfill_start",
                data={"author_id": author_key, "trigger": trigger},
            )
            result = _refresh_author_cache_impl(
                conn,
                author_key,
                mode="deep",
                job_id=job_id,
                identity_checked=identity_checked,
            )
            add_job_log(
                job_id,
                f"Historical corpus backfill finished for {author_key}",
                step="history_backfill_done",
                data=result,
            )
            conn.commit()
            return result
        finally:
            conn.close()

    operation_key = author_operation_key("deep_refresh", author_key)
    started_at = utcnow().isoformat()
    queued_message = f"Queued historical backfill for followed author {author_key}"
    # Find and publish are one step: two follows at once give one job.
    job_id, joined = start_or_join(
        operation_key=operation_key,
        job_id_prefix="author_deep_refresh",
        trigger_source=trigger,
        queued_message=queued_message,
        runner_factory=lambda jid: lambda: _runner(jid),
        parent_job_id=parent_job_id,
        log_message=queued_message,
        extra_status_fields={
            "started_at": started_at,
            "updated_at": started_at,
            "current_author": author_key,
        },
    )
    if job_id is None:
        raise RuntimeError("Could not queue the author backfill: the scheduler is not available")
    if joined:
        return activity_envelope(
            job_id,
            status="already_running",
            operation_key=operation_key,
            message=f"Author refresh already running for {author_key}",
        )
    return activity_envelope(
        job_id,
        status="queued",
        operation_key=operation_key,
        message=f"Queued historical corpus backfill for {author_key}",
    )


def queue_follow_ons(
    db: sqlite3.Connection,
    author_id: str,
    *,
    needs_hydration_sweep: bool,
    trigger: str,
) -> dict | None:
    """Queue what a new follow starts, after its write unit has committed.

    The one owner of "after a follow, queue its follow-ons" for the follow
    routes: the author hydration sweep (only when ``apply_follow_state``
    enqueued a hydration row) and the historical works backfill. Call it on
    the request's ``db`` after the follow unit returns, never inside it
    (scheduling inside the open transaction self-deadlocks, see
    ``apply_follow_state``).

    The follow itself has committed, so a failure to queue does not undo it;
    it is never silent either: a WARNING and one failed Activity row through
    the request's gated connection say the author's works were not fetched.
    Returns the backfill's Activity envelope, or None when queuing failed.
    """
    from alma.core.operations.activity import record_foreground_action
    from alma.services.author_hydrate import schedule_pending_author_hydration_sweep

    try:
        if needs_hydration_sweep:
            schedule_pending_author_hydration_sweep(
                reason="author_follow",
                target_author_ids=[author_id],
            )
        return schedule_followed_author_historical_backfill(author_id, trigger=trigger)
    except Exception as exc:
        logger.warning("Could not queue the follow-ons of %s: %s", author_id, exc, exc_info=True)
        record_foreground_action(
            db,
            operation_key="authors.follow_ons",
            message=f"Followed {author_id}, but its works backfill was not queued: {exc}",
            result={"author_id": author_id, "trigger": trigger, "error": str(exc)},
            status="failed",
        )
        return None


def get_followed_author_backfill_status(
    db: sqlite3.Connection,
    author_id: str,
    *,
    scope: str = UPKEEP_FOLLOWED,
    background_publications: int | None = None,
    library_publications: int | None = None,
    works_count: int | None = None,
) -> dict[str, Any]:
    """Return freshness and maintenance status for an author's historical corpus.

    Parameters
    ----------
    db : sqlite3.Connection
        Open database connection.
    author_id : str
        The ``authors.id`` to classify.
    scope : str
        ``UPKEEP_FOLLOWED`` (default): the author must be followed, otherwise
        the "not_followed" status is returned. ``UPKEEP_LIBRARY``: the caller
        selected the author as an author of a Library paper, so no follow is
        required.
    background_publications, library_publications, works_count : int or None
        Pre-computed counts; each is read from the database when None.

    Returns
    -------
    dict
        The status record built by ``_backfill_status_from_inputs``.
    """
    author_key = str(author_id or "").strip()
    base = {
        "author_id": author_key,
        "is_followed": False,
        "state": "not_followed",
        "stale": False,
        "thin": False,
        "background_publications": int(background_publications or 0),
        "works_count": int(works_count or 0),
        "coverage_ratio": None,
        "expected_background_floor": 0,
        "last_job_id": None,
        "last_status": None,
        "last_started_at": None,
        "last_finished_at": None,
        "last_success_at": None,
        "last_error": None,
        "age_days": None,
        "detail": "Author is not currently followed.",
        "recent_runs": [],
    }
    if not author_key:
        return base
    if scope == UPKEEP_FOLLOWED:
        if not table_exists(db, "followed_authors"):
            return base
        followed_row = db.execute(
            "SELECT 1 FROM followed_authors WHERE author_id = ? LIMIT 1",
            (author_key,),
        ).fetchone()
        if not followed_row:
            return base

    background_count = int(background_publications or 0)
    if background_publications is None and table_exists(db, "publication_authors"):
        try:
            row = db.execute(
                f"""
                SELECT COUNT(DISTINCT p.id) AS c
                FROM papers p
                JOIN publication_authors pa ON pa.paper_id = p.id
                JOIN authors a ON lower(a.openalex_id) = lower(pa.openalex_id)
                WHERE a.id = ?
                  AND p.status <> 'library'
                  AND {standalone_paper_sql('p')}
                """,
                (author_key,),
            ).fetchone()
            background_count = int((row["c"] if row else 0) or 0)
        except sqlite3.OperationalError as exc:
            if not is_missing_table(exc):
                raise
            background_count = int(background_publications or 0)

    library_count = int(library_publications or 0)
    if library_publications is None and table_exists(db, "publication_authors"):
        try:
            row = db.execute(
                f"""
                SELECT COUNT(DISTINCT p.id) AS c
                FROM papers p
                JOIN publication_authors pa ON pa.paper_id = p.id
                JOIN authors a ON lower(a.openalex_id) = lower(pa.openalex_id)
                WHERE a.id = ?
                  AND p.status = 'library'
                  AND {standalone_paper_sql('p')}
                """,
                (author_key,),
            ).fetchone()
            library_count = int((row["c"] if row else 0) or 0)
        except sqlite3.OperationalError as exc:
            if not is_missing_table(exc):
                raise
            library_count = 0

    total_works = int(works_count or 0)
    if works_count is None and table_exists(db, "authors"):
        try:
            row = db.execute(
                "SELECT COALESCE(works_count, 0) AS works_count FROM authors WHERE id = ?",
                (author_key,),
            ).fetchone()
            total_works = int((row["works_count"] if row else 0) or 0)
        except sqlite3.OperationalError as exc:
            if not is_missing_table(exc):
                raise
            total_works = int(works_count or 0)

    rows: list[sqlite3.Row] = []
    if table_exists(db, "operation_status"):
        try:
            rows = db.execute(
                """
                SELECT
                    job_id,
                    status,
                    message,
                    error,
                    started_at,
                    finished_at,
                    updated_at,
                    operation_key,
                    trigger_source
                FROM operation_status
                WHERE (operation_key = 'authors.history_backfill' AND current_author = ?)
                   OR operation_key = ?
                ORDER BY COALESCE(finished_at, updated_at, started_at) DESC
                LIMIT 8
                """,
                (author_key, author_operation_key("deep_refresh", author_key)),
            ).fetchall()
        except sqlite3.OperationalError as exc:
            if not is_missing_table(exc):
                raise
            rows = []

    return _backfill_status_from_inputs(
        author_key=author_key,
        scope=scope,
        background_count=background_count,
        library_count=library_count,
        total_works=total_works,
        operation_rows=rows,
        monitor_last_pull_at=_monitor_last_pull_at(db, author_key),
    )


def _monitor_last_pull_at(db: sqlite3.Connection, author_id: str) -> str | None:
    """Newest successful feed-monitor pull for this author, or None."""
    if not table_exists(db, "feed_monitors"):
        return None
    try:
        row = db.execute(
            """
            SELECT MAX(last_success_at) AS t
            FROM feed_monitors
            WHERE author_id = ? AND monitor_type = 'author'
            """,
            (author_id,),
        ).fetchone()
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
        return None
    value = str((row["t"] if row else "") or "").strip()
    return value or None


def _backfill_status_from_inputs(
    *,
    author_key: str,
    scope: str | None,
    background_count: int,
    library_count: int,
    total_works: int,
    operation_rows: list[sqlite3.Row],
    monitor_last_pull_at: str | None = None,
) -> dict[str, Any]:
    base = {
        "author_id": author_key,
        "is_followed": False,
        "state": "not_followed",
        "stale": False,
        "thin": False,
        "background_publications": int(background_count or 0),
        "works_count": int(total_works or 0),
        "coverage_ratio": None,
        "expected_background_floor": 0,
        "last_job_id": None,
        "last_status": None,
        "last_started_at": None,
        "last_finished_at": None,
        "last_success_at": None,
        "last_error": None,
        "age_days": None,
        "detail": "Author is not currently followed.",
        "recent_runs": [],
    }
    # No scope: the author is neither followed nor selected as a Library author.
    if not author_key or scope is None:
        return base

    # What ALMa holds of this author, wherever it sits: a paper in the Library is
    # as much in the corpus as one outside it.
    held_count = int(background_count or 0) + int(library_count or 0)
    expected_floor = 0
    coverage_ratio = None
    if total_works > 0:
        # Never above what the author has published: 4 of 4 papers is not thin.
        expected_floor = min(
            25,
            total_works,
            max(_AUTHOR_BACKFILL_MIN_EXPECTED, int(math.ceil(total_works * _AUTHOR_BACKFILL_EXPECTED_RATIO))),
        )
        coverage_ratio = round(held_count / float(total_works), 3)

    latest = operation_rows[0] if operation_rows else None
    recent_runs: list[dict[str, Any]] = []
    latest_success: sqlite3.Row | None = None
    latest_failure: sqlite3.Row | None = None
    active_run: sqlite3.Row | None = None
    for row in operation_rows:
        status = str(row["status"] or "").strip().lower()
        if active_run is None and status in {"queued", "running", "cancelling"}:
            active_run = row
        if latest_success is None and status == "completed":
            latest_success = row
        if latest_failure is None and status == "failed":
            latest_failure = row
        recent_runs.append(
            {
                "job_id": str(row["job_id"] or "").strip(),
                "status": status or "unknown",
                "message": str(row["message"] or "").strip() or None,
                "started_at": str(row["started_at"] or "").strip() or None,
                "finished_at": str(row["finished_at"] or "").strip() or None,
                "operation_key": str(row["operation_key"] or "").strip() or None,
                "trigger_source": str(row["trigger_source"] or "").strip() or None,
            }
        )

    success_at = _parse_iso_datetime((latest_success["finished_at"] if latest_success else None) or (latest_success["updated_at"] if latest_success else None))
    age_days: int | None = None
    if success_at is not None:
        age_days = max(0, int((utcnow() - success_at).total_seconds() // 86400))

    # "Last pulled" = the newest of ANY successful ingest for this author —
    # full-history backfill or a feed-monitor pull. Staleness is judged on
    # this, not on the backfill alone: a monitor-covered author is current.
    monitor_pull = _parse_iso_datetime(monitor_last_pull_at)
    pulled_at = max((d for d in (success_at, monitor_pull) if d is not None), default=None)
    pull_age_days: int | None = None
    if pulled_at is not None:
        pull_age_days = max(0, int((utcnow() - pulled_at).total_seconds() // 86400))

    thin = bool(expected_floor and held_count < expected_floor)
    # A corpus still thin after a good pull is thin because the source has no
    # more, and fetching again cannot repair that. The pull settles it for as
    # long as a pull counts as current.
    thin_settled = bool(
        thin
        and success_at is not None
        and utcnow() - success_at < timedelta(days=_AUTHOR_BACKFILL_STALE_AFTER_DAYS)
    )
    stale = bool(
        success_at is not None
        and pull_age_days is not None
        and pull_age_days >= _AUTHOR_BACKFILL_STALE_AFTER_DAYS
    )

    if active_run is not None:
        state = "running"
        detail = "Historical corpus backfill is currently running."
    elif latest_success is None and background_count <= 0 and scope == UPKEEP_FOLLOWED:
        # The follow action builds this first corpus; until it runs there is
        # nothing to repair.
        state = "pending"
        detail = "Historical corpus has not been built yet for this followed author."
    elif latest_success is None and background_count > 0:
        state = "unverified"
        detail = "Background corpus exists, but ALMa has no successful full-history backfill recorded yet."
    elif latest_success is None:
        # A Library author: no follow action builds the first corpus, so the
        # upkeep sweep must.
        state = "unverified"
        detail = "ALMa has not pulled this Library author's history yet."
    elif stale:
        state = "stale"
        detail = (
            f"No successful pull in {pull_age_days} days — no monitor refresh or "
            f"backfill has touched this author (last backfill {age_days} days ago)."
        )
    elif thin_settled:
        state = "fresh"
        detail = (
            f"Pulled {age_days} days ago; ALMa holds {held_count}/{total_works} papers, "
            "and another run would not add more."
        )
    elif thin:
        state = "thin"
        if total_works > 0:
            detail = (
                f"Corpus looks thin: {held_count}/{total_works} papers held, Library included."
            )
        else:
            detail = "Background corpus exists but still looks thin."
    elif latest_failure is not None and latest_success is None:
        state = "failed"
        detail = "The last historical corpus attempt failed."
    else:
        state = "fresh"
        detail = "Historical corpus is present and recent enough for downstream learning."

    return {
        "author_id": author_key,
        "is_followed": scope == UPKEEP_FOLLOWED,
        "scope": scope,
        "state": state,
        "stale": stale,
        "thin": thin,
        "background_publications": background_count,
        "works_count": total_works,
        "coverage_ratio": coverage_ratio,
        "expected_background_floor": expected_floor,
        "last_job_id": str(latest["job_id"] or "").strip() if latest else None,
        "last_status": str(latest["status"] or "").strip().lower() if latest else None,
        "last_started_at": str(latest["started_at"] or "").strip() if latest and str(latest["started_at"] or "").strip() else None,
        "last_finished_at": str(latest["finished_at"] or "").strip() if latest and str(latest["finished_at"] or "").strip() else None,
        "last_success_at": success_at.isoformat() if success_at is not None else None,
        "last_pulled_at": pulled_at.isoformat() if pulled_at is not None else None,
        "pull_age_days": pull_age_days,
        "last_error": str(latest_failure["error"] or latest_failure["message"] or "").strip() if latest_failure else None,
        "age_days": age_days,
        "detail": detail,
        "recent_runs": recent_runs[:4],
    }


def get_followed_author_backfill_status_map(
    db: sqlite3.Connection,
    author_rows: list[dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    """Batch freshness and maintenance status for followed author rows."""
    author_ids = [
        str(row.get("id") or "").strip()
        for row in author_rows
        if str(row.get("id") or "").strip()
    ]
    if not author_ids:
        return {}

    followed_ids: set[str] = set()
    if table_exists(db, "followed_authors"):
        placeholders = ",".join("?" for _ in author_ids)
        followed_ids = {
            str(row["author_id"] or "").strip()
            for row in db.execute(
                f"SELECT author_id FROM followed_authors WHERE author_id IN ({placeholders})",
                author_ids,
            ).fetchall()
        }

    background_counts: dict[str, int] = {author_id: 0 for author_id in author_ids}
    library_counts: dict[str, int] = {author_id: 0 for author_id in author_ids}
    if (
        table_exists(db, "publication_authors")
        and table_exists(db, "papers")
        and table_exists(db, "authors")
    ):
        placeholders = ",".join("?" for _ in author_ids)
        for row in db.execute(
            f"""
            SELECT a.id AS author_id, p.status = 'library' AS in_library, COUNT(DISTINCT p.id) AS c
            FROM authors a
            JOIN publication_authors pa ON lower(a.openalex_id) = lower(pa.openalex_id)
            JOIN papers p ON p.id = pa.paper_id
            WHERE a.id IN ({placeholders})
            GROUP BY a.id, in_library
            """,
            author_ids,
        ).fetchall():
            target = library_counts if row["in_library"] else background_counts
            target[str(row["author_id"] or "").strip()] = int(row["c"] or 0)

    operation_rows_by_author: dict[str, list[sqlite3.Row]] = {author_id: [] for author_id in author_ids}
    if table_exists(db, "operation_status"):
        deep_keys = [author_operation_key("deep_refresh", author_id) for author_id in author_ids]
        history_placeholders = ",".join("?" for _ in author_ids)
        deep_placeholders = ",".join("?" for _ in deep_keys)
        try:
            rows = db.execute(
                f"""
                SELECT
                    job_id,
                    status,
                    message,
                    error,
                    started_at,
                    finished_at,
                    updated_at,
                    operation_key,
                    trigger_source,
                    current_author
                FROM operation_status
                WHERE (operation_key = 'authors.history_backfill' AND current_author IN ({history_placeholders}))
                   OR operation_key IN ({deep_placeholders})
                ORDER BY COALESCE(finished_at, updated_at, started_at) DESC
                """,
                [*author_ids, *deep_keys],
            ).fetchall()
        except sqlite3.OperationalError as exc:
            if not is_missing_table(exc):
                raise
            rows = []
        for row in rows:
            operation_key = str(row["operation_key"] or "").strip()
            if operation_key.startswith("authors.deep_refresh:"):
                author_id = operation_key.split(":", 1)[1]
            else:
                author_id = str(row["current_author"] or "").strip()
            if author_id in operation_rows_by_author and len(operation_rows_by_author[author_id]) < 8:
                operation_rows_by_author[author_id].append(row)

    # Newest successful monitor pull per author, one grouped query — same
    # signal the single-author path reads via _monitor_last_pull_at.
    monitor_pulls: dict[str, str] = {}
    if table_exists(db, "feed_monitors") and author_ids:
        placeholders = ",".join("?" for _ in author_ids)
        try:
            for row in db.execute(
                f"""
                SELECT author_id, MAX(last_success_at) AS t
                FROM feed_monitors
                WHERE monitor_type = 'author' AND author_id IN ({placeholders})
                GROUP BY author_id
                """,
                author_ids,
            ).fetchall():
                value = str(row["t"] or "").strip()
                if value:
                    monitor_pulls[str(row["author_id"] or "").strip()] = value
        except sqlite3.OperationalError as exc:
            if not is_missing_table(exc):
                raise
            monitor_pulls = {}

    statuses: dict[str, dict[str, Any]] = {}
    for row in author_rows:
        author_id = str(row.get("id") or "").strip()
        if not author_id:
            continue
        works_count_raw = row.get("works_count")
        try:
            works_count = int(works_count_raw) if works_count_raw is not None else 0
        except (TypeError, ValueError):
            works_count = 0
        statuses[author_id] = _backfill_status_from_inputs(
            author_key=author_id,
            scope=UPKEEP_FOLLOWED if author_id in followed_ids else None,
            background_count=background_counts.get(author_id, 0) if author_id in followed_ids else 0,
            library_count=library_counts.get(author_id, 0) if author_id in followed_ids else 0,
            total_works=works_count,
            operation_rows=operation_rows_by_author.get(author_id, []),
            monitor_last_pull_at=monitor_pulls.get(author_id),
        )
    return statuses
