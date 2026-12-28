"""Which stored papers Semantic Scholar (S2) is asked about, and when.

One owner for the rule (ledger 120 step 1). The dispatcher below, the Health
count, the Health list and the AI status read these predicates; none spells
its own SQL. The request clock is the S2 row of the metadata ledger
(`paper_enrichment_status.next_retry_at`): the vector ledger
(`publication_embedding_fetch_status`) records outcomes only and has no clock.

State of one paper for an S2 vector, read from stored data:

==============  ==============================================================
state           stored as
==============  ==============================================================
no channel      no S2 id and no DOI: S2 cannot be asked
has vector      an S2-sourced row in `publication_embeddings` for the S2 model
final           a fetch-status row for the CURRENT lookup key with a status in
                `S2_VECTOR_FINAL_STATUSES`; asked again only when the key
                changes (the ids of the paper changed)
asked again     like final, but S2 said "not found" (any paper: S2's DOI lookup
later           failed for papers it has always known, 2026-12-01), or "no
                vector" for a recent paper (S2 indexes new papers weeks after
                OpenAlex). "Not found" is asked again every
                `S2_NOT_FOUND_RECHECK_DAYS`, "no vector" every
                `S2_RECHECK_INTERVAL_DAYS` and only while the paper is younger than
                `S2_RECHECK_HORIZON_DAYS`. Derived from the row's `updated_at`
                and the paper's `publication_date`: no stored clock. Until the interval has
                passed the paper is NOT an open gap (S2 has nothing to give
                now) and not final either; Health names it apart.
waiting         an open gap whose S2 clock is running (S2 refused a moment ago)
due             an open gap with no clock running: never asked, an `error` row
                whose clock has passed, a deferred row stored without a clock,
                or a recent paper whose recheck interval has passed
==============  ==============================================================

``gap`` = waiting + due = what Health shows as fetchable. ``due`` = what a
fetch run asks now. Every predicate takes the alias of the `papers` table and
is combined by the caller with its own universe (`maintained_paper_sql`).

The dispatcher (ledger 120 step 3) is the one route that asks S2 about stored
papers: :func:`request_s2_dispatch` wakes it, :func:`run_dispatch` sends the due
papers in bounded slices (:func:`select_due_papers`: metadata due OR vector due,
Library first, a quarter of each slice for the oldest due), and applies every
answer in a short write unit after reading the paper again. One process owns it
(one uvicorn worker): a lock, the live job id and a "woken while running" flag
live in memory; the retry clocks live in the ledger, so a restart re-arms from it
(:func:`rearm_at_startup`).

This module imports the two ledgers' owners; they read it lazily inside their
selectors.
"""

from __future__ import annotations

import functools
import logging
import sqlite3
import threading
import time
import uuid
from collections import Counter
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from alma.ai.embedding_sources import EMBEDDING_SOURCE_SEMANTIC_SCHOLAR
from alma.core.db_write import write_in_timed_sections, write_section
from alma.core.paper_tiers import maintained_paper_sql
from alma.core.time import utcnow, utcnow_sql
from alma.core.utils import normalize_id_list
from alma.discovery.semantic_scholar import S2_SPECTER2_MODEL
from alma.services.corpus_rehydrate import (
    METADATA_PURPOSE,
    RETRYABLE_STATUS,
    S2_FIELDS_KEY,
    S2_SOURCE,
    UNCHANGED_RETRY_AFTER,
    s2_retry_clock_sql,
    write_ledger,
)
from alma.services.retry_policy import TRANSIENT_RETRY_AFTER
from alma.services.s2_vectors import TERMINAL_FETCH_STATUSES

logger = logging.getLogger(__name__)

S2_VECTOR_FINAL_STATUSES: tuple[str, ...] = tuple(sorted(TERMINAL_FETCH_STATUSES))
# Answers that can change with time. "Not found" at any age: S2's own lookup
# fails at times (2026-12-01: "not found" for a Nature 2015 DOI). "No vector"
# only for a recent paper: S2 indexes new papers late, old ones stay as they are.
# A malformed DOI or a lookup S2 rejects does not change with time.
S2_RECHECK_ANY_AGE_STATUSES: tuple[str, ...] = ("unmatched",)
S2_RECHECK_RECENT_STATUSES: tuple[str, ...] = ("missing_vector",)
S2_RECHECK_INTERVAL_DAYS = 30
# "Not found" is asked again sooner: S2's own lookup fails for days at a time
# (2026-12-01), and the cost is small (500 papers a request). Owner 2026-12-01:
# S2 where possible, nothing waits on it for a month.
S2_NOT_FOUND_RECHECK_DAYS = 7
S2_RECHECK_HORIZON_DAYS = 365

def _sql_list(values: tuple[str, ...]) -> str:
    """Code constants as a SQL list; never used for values read from data."""
    return ", ".join(f"'{value}'" for value in values)


def s2_lookup_key_sql(alias: str = "p") -> str:
    """The stored `lookup_key` of a paper: ``<s2 id>|<doi>``, lower-cased."""
    return (
        f"lower(trim(COALESCE({alias}.semantic_scholar_id, ''))) || '|' || "
        f"lower(trim(COALESCE({alias}.doi, '')))"
    )


def s2_channel_sql(alias: str = "p") -> str:
    """The paper has an id S2 can be asked with (S2 id, DOI, PubMed, PMC or MAG id)."""
    columns = ("semantic_scholar_id", "doi", "pmid", "pmcid", "mag_id")
    return "(" + " OR ".join(f"COALESCE(NULLIF(TRIM({alias}.{c}), ''), '') != ''" for c in columns) + ")"


def s2_vector_stored_sql(alias: str = "p") -> str:
    """The paper has its S2-sourced vector. A local vector does not count: S2's replaces it."""
    return f"""EXISTS (
        SELECT 1 FROM publication_embeddings s2pe
        WHERE s2pe.paper_id = {alias}.id
          AND s2pe.model = '{S2_SPECTER2_MODEL}'
          AND s2pe.source = '{EMBEDDING_SOURCE_SEMANTIC_SCHOLAR}'
    )"""


def s2_answer_recheck_sql(*, status: str, answered_at: str, published: str, due: bool) -> str:
    """An S2 answer without a vector that is asked again, over the caller's own columns.

    THE recheck rule, for stored papers and for Discovery leads
    (`discovery/frontier.py`): "not found" is asked again at any age of the
    paper, "no vector" only while the paper is recent (no publication date: not
    recent). Any other status is not asked again.

    ``status``, ``answered_at`` and ``published`` are SQL expressions: the
    status of the answer, when it came, and the paper's publication date.
    ``due`` = only answers whose interval has passed: `S2_NOT_FOUND_RECHECK_DAYS`
    for "not found", `S2_RECHECK_INTERVAL_DAYS` for "no vector".
    """

    def asked_again(statuses: tuple[str, ...], interval_days: int) -> str:
        known = f"COALESCE({status}, '') IN ({_sql_list(statuses)})"
        if not due:
            return known
        passed = f"strftime('%Y-%m-%dT%H:%M:%f', {utcnow_sql()}, '-{interval_days} days')"
        return f"{known} AND {answered_at} <= {passed}"

    recent = f"COALESCE({published}, '') >= date({utcnow_sql()}, '-{S2_RECHECK_HORIZON_DAYS} days')"
    return (
        f"(({asked_again(S2_RECHECK_ANY_AGE_STATUSES, S2_NOT_FOUND_RECHECK_DAYS)}) "
        f"OR ({asked_again(S2_RECHECK_RECENT_STATUSES, S2_RECHECK_INTERVAL_DAYS)} AND {recent}))"
    )


def s2_answer_open_sql(*, status: str, answered_at: str, published: str) -> str:
    """S2 can be asked now: it gave no final answer, or its answer is due again."""
    recheck_due = s2_answer_recheck_sql(status=status, answered_at=answered_at, published=published, due=True)
    return f"(COALESCE({status}, '') NOT IN ({_sql_list(S2_VECTOR_FINAL_STATUSES)}) OR {recheck_due})"


def _answer_row_sql(alias: str, condition: str) -> str:
    """EXISTS: an S2 answer (``s2fs``) for the paper's current ids that meets ``condition``."""
    return f"""EXISTS (
        SELECT 1 FROM publication_embedding_fetch_status s2fs
        WHERE s2fs.paper_id = {alias}.id
          AND s2fs.model = '{S2_SPECTER2_MODEL}'
          AND s2fs.source = '{EMBEDDING_SOURCE_SEMANTIC_SCHOLAR}'
          AND s2fs.lookup_key = {s2_lookup_key_sql(alias)}
          AND {condition}
    )"""


def _recheck_answer_sql(alias: str, *, due: bool) -> str:
    """The paper's stored answer is asked again (`s2_answer_recheck_sql`)."""
    return _answer_row_sql(
        alias,
        s2_answer_recheck_sql(
            status="s2fs.status", answered_at="s2fs.updated_at", published=f"{alias}.publication_date", due=due
        ),
    )


def s2_vector_recheck_sql(alias: str = "p") -> str:
    """S2 answered without a vector, and the answer can change: asked again later, not final."""
    return _recheck_answer_sql(alias, due=False)


def s2_vector_recheck_due_sql(alias: str = "p") -> str:
    """A recheck whose interval has passed since the last answer."""
    return _recheck_answer_sql(alias, due=True)


def s2_vector_recheck_waiting_sql(alias: str = "p") -> str:
    """A recent paper S2 had nothing for, whose next ask is not due yet."""
    return f"({s2_vector_recheck_sql(alias)} AND NOT {s2_vector_recheck_due_sql(alias)})"


def s2_vector_final_sql(alias: str = "p") -> str:
    """S2 gave a final answer without a vector for the paper's current ids."""
    final = f"COALESCE(s2fs.status, '') IN ({_sql_list(S2_VECTOR_FINAL_STATUSES)})"
    return f"({_answer_row_sql(alias, final)} AND NOT {s2_vector_recheck_sql(alias)})"


def s2_vector_gap_sql(alias: str = "p") -> str:
    """An open gap: S2 can be asked for this paper's vector, now or when its clock ends.

    A recent paper that is only asked again later is not in it: S2 has answered
    and has nothing to give until the next ask.
    """
    return (
        f"({s2_channel_sql(alias)} AND NOT {s2_vector_stored_sql(alias)} "
        f"AND NOT {s2_vector_final_sql(alias)} AND NOT {s2_vector_recheck_waiting_sql(alias)})"
    )


def s2_vector_waiting_sql(alias: str = "p") -> str:
    """An open gap whose S2 clock is running."""
    return f"({s2_vector_gap_sql(alias)} AND {s2_retry_clock_sql(alias)})"


def s2_vector_due_sql(alias: str = "p") -> str:
    """An open gap S2 is asked about now."""
    return f"({s2_vector_gap_sql(alias)} AND NOT {s2_retry_clock_sql(alias)})"


def s2_vector_asked_again_later_sql(alias: str = "p") -> str:
    """No S2 vector, and the only thing left is the next scheduled ask (Health's note)."""
    return (
        f"({s2_channel_sql(alias)} AND NOT {s2_vector_stored_sql(alias)} "
        f"AND {s2_vector_recheck_waiting_sql(alias)})"
    )


def s2_passed_clocks_sql() -> str:
    """Two scalar subqueries for Health's fingerprint: S2 clocks and rechecks that have passed.

    Time passing changes no row, so a fingerprint built from row counts and
    `updated_at` alone keeps serving "waiting" after the wait is over.
    """
    return f"""(SELECT COUNT(*) FROM paper_enrichment_status
        WHERE source = '{S2_SOURCE}' AND purpose = '{METADATA_PURPOSE}'
          AND next_retry_at IS NOT NULL
          AND next_retry_at <= strftime('%Y-%m-%dT%H:%M:%f', {utcnow_sql()})),
      (SELECT COUNT(*) FROM papers s2rp WHERE {s2_vector_recheck_due_sql('s2rp')})"""


def s2_metadata_due_sql(ledger_alias: str = "es", alias: str = "p") -> str:
    """The S2 metadata row of a paper is due now. Takes ONE bound value: the time.

    ``ledger_alias`` is the caller's LEFT JOIN of `paper_enrichment_status` on
    the S2 source and the metadata purpose. Due: no row yet; the row was
    written for other ids; enqueued; deferred or "unchanged" with a clock that
    has passed or was never stored (rows of older versions); or a status this
    version does not know. A row written for another field set is not due by
    itself: :func:`rearm_old_s2_fields` re-arms it, declared in Activity.
    """
    es = ledger_alias
    return f"""(
        {es}.paper_id IS NULL
        OR COALESCE({es}.lookup_key, '') != {s2_lookup_key_sql(alias)}
        OR COALESCE({es}.status, '') IN ('pending', 'queued')
        OR (
            {es}.status IN ('{RETRYABLE_STATUS}', 'unchanged')
            AND ({es}.next_retry_at IS NULL OR {es}.next_retry_at <= ?)
        )
        OR COALESCE({es}.status, '') NOT IN (
            'enriched', 'unchanged', 'terminal_no_match',
            '{RETRYABLE_STATUS}', 'pending', 'queued'
        )
    )"""


FIELDS_REARM_OPERATION_KEY = "papers.s2_fields_rearm"
"""Activity key of the declared re-arm of S2 rows written for an old field list."""
_SETTLED_METADATA_STATUSES = ("enriched", "unchanged", "terminal_no_match")


def rearm_old_s2_fields(conn: sqlite3.Connection) -> int:
    """Send settled S2 metadata rows of an old field list back to work, declared in Activity.

    When `S2_FIELDS_KEY` changes (S2 is asked for other fields), a row S2
    answered under the old list holds less than ALMa now reads. Such rows go
    back to ``pending`` with a reason naming the new list, and one Activity
    operation (`FIELDS_REARM_OPERATION_KEY`, through `retry_policy.declare_rearm`)
    says how many per old list: never a silent mass re-arm (old ledger 107).
    Only papers the dispatcher asks (upkeep universe, an id S2 takes), so a
    re-armed row is work it will pick. A row still on its retry clock keeps the
    clock; its answer is written under the new list. Idempotent: a re-armed row
    is pending, and its answer carries the current key. Run by the hydration
    drain before it wakes the dispatcher. Returns the rows re-armed.
    """
    from alma.services.retry_policy import declare_rearm

    why = f"rearmed_for_{S2_FIELDS_KEY}"
    statuses = _sql_list(_SETTLED_METADATA_STATUSES)
    old_rows_sql = f"""
        FROM paper_enrichment_status es
        WHERE es.source = ? AND es.purpose = ?
          AND COALESCE(es.fields_key, '') != ?
          AND COALESCE(es.status, '') IN ({statuses})
          AND EXISTS (
              SELECT 1 FROM papers p
              WHERE p.id = es.paper_id AND {maintained_paper_sql('p')} AND {s2_channel_sql('p')}
          )
    """
    params = (S2_SOURCE, METADATA_PURPOSE, S2_FIELDS_KEY)
    with write_section(conn, label="s2 fields re-arm"):
        # Count per old list first, for the declaration, then re-arm the same rows.
        by_old_key = conn.execute(
            f"SELECT COALESCE(es.fields_key, '') AS old_key, COUNT(*) AS n {old_rows_sql} GROUP BY 1",
            params,
        ).fetchall()
        if by_old_key:
            conn.execute(
                f"""
                UPDATE paper_enrichment_status
                SET status = 'pending', reason = ?, attempts = 0, next_retry_at = NULL, updated_at = ?
                WHERE source = ? AND purpose = ?
                  AND paper_id IN (SELECT es.paper_id {old_rows_sql})
                """,
                (why, utcnow().isoformat(), S2_SOURCE, METADATA_PURPOSE, *params),
            )
    # After the section closed: the Activity row goes through the scheduler's
    # own connection, never while this one holds the write lock.
    rearmed = [(S2_SOURCE, METADATA_PURPOSE, str(row[0]), why, int(row[1])) for row in by_old_key]
    if rearmed:
        declare_rearm(
            operation_key=FIELDS_REARM_OPERATION_KEY,
            job_prefix="s2_fields_rearm",
            ledger="Semantic Scholar paper",
            rearmed_stamps=rearmed,
        )
    return sum(stamp[-1] for stamp in rearmed)


# ---------------------------------------------------------------------------
# The dispatcher (ledger 120 step 3)
# ---------------------------------------------------------------------------

DISPATCH_OPERATION_KEY = "papers.s2_dispatch"
"""Activity key of the automatic dispatch job (namespace ``papers`` in `job_policy`)."""
DISPATCH_JOB_PREFIX = "s2_dispatch"
ALARM_JOB_ID = "s2_dispatch_alarm"
"""The one scheduler entry that wakes the dispatcher at the earliest S2 retry clock."""
COALESCE_SECONDS = 30.0
"""A wake starts the job this much later, so arrivals of the same minute go out together."""
SLICE_MAX_REQUESTS = 3
"""Batch requests in one slice; the due set is read again before the next slice."""
SLICE_MAX_SECONDS = 120.0
"""No new request after this much time in one slice; the rest stays due."""
AGING_SHARE = 4
"""One paper in this many of each slice is the oldest due paper of any tier."""

_lock = threading.RLock()
"""Held from "is a dispatch job live" until the answer is acted on, and at the job's end.

Re-entrant: under pytest a job runs inline inside the call that starts it.
"""
_live_job_id: str | None = None
"""The dispatch job this process runs now; ``None`` after a restart, whatever Activity says."""
_woken_while_running = False
"""A wake arrived while the job ran: the job starts again when it ends."""
_slice_lock = threading.Lock()
"""One slice at a time, automatic or scoped: one S2 request in flight per process."""


def _job_will_run(job_id: str) -> bool:
    """Whether the dispatch job ``job_id`` runs (or will run) its body in this process.

    Its worker thread runs it; or it waits, not stopped, for its start clock or
    for a free worker. A job stopped during its wait, whose clock was dropped (a
    misfire past the grace time) or lost with a stopped scheduler never reaches
    `_end_automatic`, so its id must not keep the dispatcher taken (audit 131 A1).
    """
    from alma.api.scheduler import get_job_status, has_pending_start_clock, has_running_thread

    if has_running_thread(job_id):
        return True
    status = get_job_status(job_id) or {}
    if status.get("cancel_requested"):
        return False
    state = status.get("status")
    return state == "queued" or (state == "scheduled" and has_pending_start_clock(job_id))


def _drop_dead_live_job() -> None:
    """Forget the live job when it will never run its body; a later wake starts a new one."""
    global _live_job_id, _woken_while_running
    job_id = _live_job_id
    if job_id is None or _job_will_run(job_id):
        return
    logger.warning(
        "S2 dispatch job %s ended without running; the next wake starts a new one", job_id
    )
    _live_job_id = None
    _woken_while_running = False


def dispatch_busy() -> bool:
    """A dispatch job is scheduled or running in this process, or an S2 slice is in flight.

    The one read-only look at the dispatcher's state for other work that gives
    way to it (the local fill on the CPU, `embeddings`): the live automatic job,
    while it will still run, and the one-slice-at-a-time lock a scoped run holds too.
    """
    if _slice_lock.locked():
        return True
    with _lock:
        _drop_dead_live_job()
        return _live_job_id is not None


def _due_order_sql(ledger_alias: str = "es", alias: str = "p") -> str:
    """Oldest due first: the clock that passed first, else the oldest answer, else the paper."""
    return (
        f"COALESCE({ledger_alias}.next_retry_at, {ledger_alias}.updated_at, "
        f"{alias}.created_at, '') ASC, {alias}.id ASC"
    )


def select_due_papers(
    conn: sqlite3.Connection,
    *,
    limit: int | None,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
) -> list[sqlite3.Row]:
    """The papers S2 is asked about now: metadata due OR vector due, in order of work.

    One predicate for both needs: a paper with an id S2 takes, in the upkeep
    universe, whose S2 metadata row is due (`s2_metadata_due_sql`) or whose S2
    vector is an open gap with no clock running (`s2_vector_due_sql`). Order:
    the tier of `work_priority` (Library and rated papers, then the Feed window,
    then the rest), oldest due first inside a tier. With a ``limit`` of at least
    `AGING_SHARE` papers, one paper in `AGING_SHARE` is the oldest due paper of
    any tier, so a stream of Library papers cannot hold back the rest for ever.
    """
    from alma.services.work_priority import (
        paper_priority_tier_sql,
        priority_tier_params,
    )

    target_ids = normalize_id_list(target_paper_ids)
    target_clause = ""
    if target_ids:
        target_clause = f"AND p.id IN ({','.join('?' for _ in target_ids)})"

    def _query(
        order_sql: str, order_params: list[Any], rows_wanted: int | None
    ) -> list[sqlite3.Row]:
        params: list[Any] = [
            S2_SOURCE,
            METADATA_PURPOSE,
            *target_ids,
            utcnow().isoformat(),
            *order_params,
        ]
        limit_clause = ""
        if rows_wanted is not None:
            limit_clause = "LIMIT ?"
            params.append(max(1, int(rows_wanted)))
        return conn.execute(
            f"""
            SELECT p.id, p.title, p.doi, p.semantic_scholar_id, p.pmid, p.pmcid, p.mag_id,
                   p.abstract, es.status AS s2_status, es.requested_by_job_id
            FROM papers p
            LEFT JOIN paper_enrichment_status es
              ON es.paper_id = p.id AND es.source = ? AND es.purpose = ?
            WHERE {maintained_paper_sql('p')}
              {target_clause}
              AND {s2_channel_sql('p')}
              AND ({s2_metadata_due_sql('es', 'p')} OR {s2_vector_due_sql('p')})
            ORDER BY {order_sql}
            {limit_clause}
            """,
            params,
        ).fetchall()

    by_tier = _query(
        f"{paper_priority_tier_sql('p')}, {_due_order_sql()}",
        priority_tier_params(),
        limit,
    )
    if limit is None or limit < AGING_SHARE:
        return by_tier
    oldest = _query(_due_order_sql(), [], limit // AGING_SHARE)
    picked: dict[str, sqlite3.Row] = {str(row["id"]): row for row in oldest}
    for row in by_tier:
        if len(picked) >= limit:
            break
        picked.setdefault(str(row["id"]), row)
    return list(picked.values())


def has_due_papers(
    conn: sqlite3.Connection,
    *,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
) -> bool:
    """Whether S2 has a paper (of ``target_paper_ids``, if given) to be asked about now."""
    return bool(select_due_papers(conn, limit=1, target_paper_ids=target_paper_ids))


def earliest_clock(conn: sqlite3.Connection) -> datetime | None:
    """The earliest S2 retry clock still ahead, read from the metadata ledger; ``None`` without one.

    Only stored clocks (`next_retry_at`) of papers S2 can be asked about. The
    recheck of an old "not found" or "no vector" answer has no stored clock: the
    hydration drain tick finds it (`has_due_papers`).
    """
    row = conn.execute(
        f"""
        SELECT MIN(es.next_retry_at)
        FROM paper_enrichment_status es
        JOIN papers p ON p.id = es.paper_id
        WHERE es.source = ? AND es.purpose = ?
          AND es.status IN ('{RETRYABLE_STATUS}', 'unchanged')
          AND es.next_retry_at > ?
          AND {maintained_paper_sql('p')}
          AND {s2_channel_sql('p')}
        """,
        (S2_SOURCE, METADATA_PURPOSE, utcnow().isoformat()),
    ).fetchone()
    value = row[0] if row else None
    if not value:
        return None
    # Stored as UTC; a time without its zone is UTC, never the host's local time.
    at = datetime.fromisoformat(str(value))
    return at if at.tzinfo else at.replace(tzinfo=UTC)


# -- One slice ---------------------------------------------------------------


def _apply_answer(
    conn: sqlite3.Connection,
    row: sqlite3.Row,
    *,
    lookup_ids: list[str],
    fetched: dict[str, dict],
    terminal: dict[str, str],
    retryable: dict[str, Any],
) -> str:
    """Write what S2 said about one paper. Caller holds the write unit. Returns the outcome.

    The paper is read again first: an answer for ids the paper no longer has (an
    edit, a merge, a resolution during the request) is not written; the next
    slice asks with the new ids. Answers are matched by the id asked.
    """
    from alma.services.s2_vectors import (
        apply_s2_answer,
        defer_s2_vector,
        lookup_key_for_row,
        store_s2_no_match,
        upsert_fetch_status,
    )

    paper_id = str(row["id"])
    lookup_key = lookup_key_for_row(row)
    current = conn.execute(
        "SELECT semantic_scholar_id, doi FROM papers WHERE id = ?", (paper_id,)
    ).fetchone()
    if current is None or lookup_key_for_row(current) != lookup_key:
        return "identity_changed"
    if not lookup_ids:
        # Only a DOI that fails the registry's shape: sending it costs a sure 400.
        # Final until the DOI is rewritten (the id-change trigger clears it).
        upsert_fetch_status(
            conn,
            row=row,
            model=S2_SPECTER2_MODEL,
            status="bad_local_doi",
            reason=(
                "Local DOI fails registry-shape regex; fix the import or rerun hydration "
                "to rewrite the DOI before retrying."
            ),
            lookup_ids=[],
        )
        write_ledger(
            conn,
            paper_id=paper_id,
            source=S2_SOURCE,
            lookup_key=lookup_key,
            status="terminal_no_match",
            reason="bad_local_doi",
            fields_filled=[],
            fields_key=S2_FIELDS_KEY,
        )
        return "bad_local_doi"
    paper = next((fetched[item] for item in lookup_ids if item in fetched), None)
    if paper is None:
        errors = [retryable[item] for item in lookup_ids if item in retryable]
        if errors:
            # A rate limit on any id gives the short clock: S2 said "slow down".
            error = next((err for err in errors if err.rate_limited), errors[0])
            defer_s2_vector(conn, row=row, lookup_ids=lookup_ids, exc=error)
            return "rate_limited" if error.rate_limited else "deferred"
        reason = (
            next((terminal[item] for item in lookup_ids if terminal.get(item)), "") or "s2_no_match"
        )
        write_ledger(
            conn,
            paper_id=paper_id,
            source=S2_SOURCE,
            lookup_key=lookup_key,
            status="terminal_no_match",
            reason=reason,
            fields_filled=[],
            fields_key=S2_FIELDS_KEY,
        )
        store_s2_no_match(
            conn,
            row=row,
            lookup_ids=lookup_ids,
            reason=f"Semantic Scholar has no paper for this lookup: {reason}",
        )
        return "not_found"
    try:
        filled, vector = apply_s2_answer(
            conn, row=row, paper=paper, lookup_ids=lookup_ids, path="s2_dispatch"
        )
    except Exception as exc:  # recorded with a clock, never lost
        logger.warning("S2 apply failed for %s: %s", paper_id, exc)
        write_ledger(
            conn,
            paper_id=paper_id,
            source=S2_SOURCE,
            lookup_key=lookup_key,
            status=RETRYABLE_STATUS,
            reason=str(exc),
            fields_filled=[],
            fields_key=S2_FIELDS_KEY,
            retry_after=TRANSIENT_RETRY_AFTER,
        )
        return "apply_error"
    write_ledger(
        conn,
        paper_id=paper_id,
        source=S2_SOURCE,
        lookup_key=lookup_key,
        status="enriched" if filled else "unchanged",
        reason=f"filled:{len(filled)}" if filled else "no_local_improvements",
        fields_filled=filled,
        fields_key=S2_FIELDS_KEY,
        retry_after=None if filled else UNCHANGED_RETRY_AFTER,
    )
    return f"vector_{vector}"


_ASKED_AGAIN_OUTCOMES = frozenset({"identity_changed", "deferred", "rate_limited", "apply_error"})
"""Outcomes after which the paper is asked again: its requester stays recorded."""


def _clear_requester(conn: sqlite3.Connection, paper_id: str) -> None:
    """Forget who asked for the paper's S2 work. Caller holds the write unit."""
    conn.execute(
        "UPDATE paper_enrichment_status SET requested_by_job_id = NULL "
        "WHERE paper_id = ? AND source = ? AND purpose = ?",
        (paper_id, S2_SOURCE, METADATA_PURPOSE),
    )


def _record_parents(job_id: str, by_parent: dict[str, Counter[str]]) -> None:
    """One completed Activity row under each operation whose papers went out in this request.

    Activity nests a job under one parent; a request carries the papers of
    several operations (two follows, an import), so each of them gets its own
    child row with its own counts and the dispatch job's id (ledger 120 step 5).
    Written after the request's write unit, through the scheduler's connection.
    """
    if not by_parent:
        return
    from alma.api.scheduler import set_job_status

    now = utcnow().isoformat()
    for parent, counts in by_parent.items():
        result = {k: int(v) for k, v in counts.items()}
        result["dispatch_job_id"] = job_id
        set_job_status(
            f"{DISPATCH_JOB_PREFIX}_part_{uuid.uuid4().hex[:10]}",
            status="completed",
            operation_key=DISPATCH_OPERATION_KEY,
            trigger_source="auto:s2_dispatch",
            parent_job_id=parent,
            message=f"Semantic Scholar ({job_id}): " + _summary_text(counts),
            result=result,
            started_at=now,
            finished_at=now,
        )


def note_requester(paper_ids: list[str], parent_job_id: str) -> None:
    """Record that ``parent_job_id`` asked for these papers' S2 work, in its own write unit.

    Stored on the paper's S2 metadata row (`requested_by_job_id`), so the
    attribution survives a restart before the request. A paper without a row
    gets its due ``pending`` row for its current ids. Runs after the producer's
    commit (it opens its own connection).
    """
    from alma.api.deps import open_db_connection
    from alma.core.db_write import run_write_unit

    ids = normalize_id_list(paper_ids)
    if not ids:
        return
    conn = open_db_connection()
    try:

        def _unit() -> None:
            marks = ",".join("?" for _ in ids)
            conn.execute(
                f"UPDATE paper_enrichment_status SET requested_by_job_id = ? "
                f"WHERE source = ? AND purpose = ? AND paper_id IN ({marks})",
                (parent_job_id, S2_SOURCE, METADATA_PURPOSE, *ids),
            )
            conn.execute(
                f"""
                INSERT INTO paper_enrichment_status (
                    paper_id, source, purpose, lookup_key, fields_key, status,
                    attempts, updated_at, requested_by_job_id
                )
                SELECT p.id, ?, ?, {s2_lookup_key_sql('p')}, ?, 'pending', 0, ?, ?
                FROM papers p
                WHERE p.id IN ({marks}) AND {s2_channel_sql('p')}
                  AND NOT EXISTS (
                      SELECT 1 FROM paper_enrichment_status es
                      WHERE es.paper_id = p.id AND es.source = ? AND es.purpose = ?
                  )
                """,
                (
                    S2_SOURCE,
                    METADATA_PURPOSE,
                    S2_FIELDS_KEY,
                    utcnow().isoformat(),
                    parent_job_id,
                    *ids,
                    S2_SOURCE,
                    METADATA_PURPOSE,
                ),
            )

        run_write_unit(conn, _unit, label="s2_dispatch requester")
    finally:
        conn.close()


def run_slice(
    conn: sqlite3.Connection,
    rows: list[sqlite3.Row],
    *,
    job_id: str,
    is_cancelled: Callable[[], bool],
) -> Counter[str]:
    """Send ``rows`` to S2 in at most `SLICE_MAX_REQUESTS` batch requests and apply the answers.

    Each request carries the lookup ids of its papers (the S2 id and the DOI, or
    the next ids S2 takes), as many papers as the transport's byte and id caps
    allow (`s2_vectors.max_vector_chunk_papers`). The request runs outside any
    write; its answers are written in one short unit. A refused key or field
    (`IdentifierFetchOutcome.stopped`) ends the slice after that request: the
    papers not sent get the same clock without a request. Papers not sent
    because the slice ran out of time stay due.
    """
    from alma.api.scheduler import add_job_log
    from alma.application.author_backfill import take_centroid_refresh_counts
    from alma.discovery.semantic_scholar import SemanticScholarBatchError
    from alma.services.s2_vectors import (
        defer_s2_vector,
        fetch_lookup_ids_resilient,
        lookup_ids_for_row,
        lookup_key_for_row,
        max_vector_chunk_papers,
    )

    summary: Counter[str] = Counter()
    chunk = max_vector_chunk_papers()
    deadline = time.monotonic() + SLICE_MAX_SECONDS
    lookup_ids = {str(row["id"]): lookup_ids_for_row(row) for row in rows}
    for start in range(0, len(rows), chunk):
        if (
            summary["requests"] >= SLICE_MAX_REQUESTS
            or time.monotonic() > deadline
            or is_cancelled()
        ):
            break
        part = rows[start : start + chunk]
        ids = list(dict.fromkeys(item for row in part for item in lookup_ids[str(row["id"])]))
        fetched, terminal, retryable, stopped = fetch_lookup_ids_resilient(
            ids,
            job_id=job_id,
            batch_label=f"s2_dispatch:{start}",
        )
        summary["requests"] += 1 if ids else 0
        outcomes: Counter[str] = Counter()
        by_parent: dict[str, Counter[str]] = {}
        take_centroid_refresh_counts()  # count only this request's refreshes

        def _apply_one(row: sqlite3.Row) -> None:
            """Write S2's answer for one paper (local only: the request is done)."""
            outcome = _apply_answer(
                conn,
                row,
                lookup_ids=lookup_ids[str(row["id"])],
                fetched=fetched,
                terminal=terminal,
                retryable=retryable,
            )
            outcomes[outcome] += 1
            parent = str(row["requested_by_job_id"] or "")
            if parent:
                by_parent.setdefault(parent, Counter()).update({outcome: 1, "sent": 1})
                if outcome not in _ASKED_AGAIN_OUTCOMES:
                    # A final answer ends the attribution; a deferred paper keeps
                    # its parent for the request that answers it.
                    _clear_requester(conn, str(row["id"]))

        # One answer holds up to a chunk of papers, each a paper merge, a vector
        # and two ledger rows: written in sections cut by time, so no section
        # holds the writer gate for the whole answer (audit 131 A2).
        write_in_timed_sections(conn, part, _apply_one, label="s2_dispatch apply")
        outcomes["sent"] = len(part)
        summary.update(outcomes)
        summary.update(take_centroid_refresh_counts())
        add_job_log(
            job_id,
            f"Semantic Scholar request: {len(part)} paper(s), {len(ids)} id(s)",
            step="s2_request",
            data={"lookup_ids": len(ids), **dict(outcomes)},
        )
        _record_parents(job_id, by_parent)
        if stopped:
            # S2 refused the request itself (the log says why, once): the next
            # request would be refused too, so the rest gets the clock unsent.
            summary["provider_stopped"] = 1
            refusal = SemanticScholarBatchError(
                f"not sent: Semantic Scholar refused the request ({stopped})"
            )

            def _defer_one(row: sqlite3.Row) -> None:
                """Give one unsent paper the refusal's clock, if its ids are unchanged."""
                current = conn.execute(
                    "SELECT semantic_scholar_id, doi FROM papers WHERE id = ?",
                    (str(row["id"]),),
                ).fetchone()
                if current is None or lookup_key_for_row(current) != lookup_key_for_row(row):
                    return
                defer_s2_vector(
                    conn,
                    row=row,
                    lookup_ids=lookup_ids[str(row["id"])],
                    exc=refusal,
                )
                summary["deferred_unsent"] += 1

            write_in_timed_sections(
                conn, rows[start + chunk :], _defer_one, label="s2_dispatch stop"
            )
            break
    return summary


# -- One run ---------------------------------------------------------------


def run_dispatch(
    job_id: str,
    *,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
    cap: int | None = None,
) -> dict[str, Any]:
    """Ask S2 about the due papers, slice after slice, until none is due. Returns the summary.

    ``target_paper_ids`` and ``cap`` make a scoped run (a repair the user asked
    for): only those papers, at most ``cap`` of them. The due set is read again
    before every slice, so a Library paper that arrives meanwhile goes out next.
    A background run yields to the user (`scheduler.make_background_cancel_check`);
    a paper is asked at most once per run. The caller ends the job's row.
    """
    from alma.api.deps import open_db_connection
    from alma.api.scheduler import (
        add_job_log,
        get_job_trigger_source,
        is_cancellation_requested,
        make_background_cancel_check,
        set_job_status,
    )

    conn = open_db_connection()
    try:
        target_ids = normalize_id_list(target_paper_ids)
        yield_sink: dict[str, str] = {}
        is_cancelled = make_background_cancel_check(
            conn,
            job_id,
            DISPATCH_OPERATION_KEY,
            is_cancellation_requested,
            trigger_source=get_job_trigger_source(job_id),
            sink=yield_sink,
            budget_source=None,
        )
        from alma.services.s2_vectors import max_vector_chunk_papers

        slice_papers = SLICE_MAX_REQUESTS * max_vector_chunk_papers()
        totals: Counter[str] = Counter()
        asked: set[str] = set()
        slices = 0
        while not is_cancelled():
            room = slice_papers if cap is None else min(slice_papers, cap - totals["sent"])
            if room <= 0:
                break
            due = select_due_papers(conn, limit=room, target_paper_ids=target_ids or None)
            rows = [row for row in due if str(row["id"]) not in asked]
            if not rows:
                # Nothing due, or only papers this run asked already (an answer
                # that could not be stored): the next run asks them again.
                break
            with _slice_lock:
                summary = run_slice(
                    conn,
                    rows,
                    job_id=job_id,
                    is_cancelled=is_cancelled,
                )
            slices += 1
            asked.update(str(row["id"]) for row in rows)
            totals.update(summary)
            set_job_status(
                job_id,
                status="running",
                processed=int(totals["sent"]),
                total=int(totals["sent"]) + len(rows) - int(summary["sent"]),
                message=_summary_text(totals),
            )
            if summary.get("provider_stopped") or not summary["sent"]:
                break
        result: dict[str, Any] = {
            **{k: int(v) for k, v in totals.items()},
            "slices": slices,
        }
        result["message"] = _summary_text(totals) if slices else _nothing_due_text(conn, target_ids)
        if yield_sink:
            result["abort_reason"] = yield_sink.get("reason", "")
            result["message"] = yield_sink.get("message", result["message"])
        if target_ids:
            result["target_paper_ids"] = target_ids
        add_job_log(
            job_id,
            "Semantic Scholar dispatch done",
            step="s2_dispatch_done",
            data=result,
        )
        return result
    finally:
        conn.close()


def _nothing_due_text(conn: sqlite3.Connection, target_ids: list[str]) -> str:
    """What a run with nothing due says: what still waits, and for what.

    So "nothing to do" is not read as "nothing left" (ledger 120 step 2).
    """
    from alma.services.embedding_chain import (
        count_s2_fetch_candidates,
        count_s2_recheck_waiting,
    )

    parts = ["No papers are due at Semantic Scholar"]
    if target_ids:
        return parts[0]
    on_clock = count_s2_fetch_candidates(conn)
    later = count_s2_recheck_waiting(conn)
    if on_clock:
        parts.append(f"{on_clock} wait for its retry time")
    if later:
        parts.append(
            f"{later} paper{'s' if later != 1 else ''} it did not know or had no vector for "
            f"{'are' if later != 1 else 'is'} asked again later"
        )
    return "; ".join(parts)


def _summary_text(totals: Counter[str]) -> str:
    """The Activity line of a run: papers sent, requests, and what S2 said."""
    deferred = totals["deferred"] + totals["rate_limited"] + totals["deferred_unsent"]
    return (
        f"Semantic Scholar: {int(totals['sent'])} paper(s) in {int(totals['requests'])} request(s); "
        f"vector stored {int(totals['vector_stored'])}, no vector {int(totals['vector_missing_vector'])}, "
        f"not found {int(totals['not_found'])}, deferred {int(deferred)}"
    )


# -- Lifecycle ---------------------------------------------------------------


def request_s2_dispatch(
    *,
    reason: str,
    parent_job_id: str | None = None,
    paper_ids: list[str] | None = None,
    delay_seconds: float | None = None,
) -> str | None:
    """Wake the dispatcher: the one call every producer of S2 work makes, after its commit.

    Under the dispatch lock: a live job notes the wake and runs again when it
    ends; otherwise a job starts `COALESCE_SECONDS` later (``delay_seconds``
    overrides), so arrivals of the same moment go out together. The live job is
    the one THIS process runs: an Activity row left ``running`` by a process
    that died does not swallow the wake, nor does a job of this process that
    will never run its body (`_drop_dead_live_job`). ``paper_ids`` with ``parent_job_id``:
    the papers are attributed to that operation (:func:`note_requester`), which
    gets its own child row after each request that carries them. Returns the
    job id, ``None`` when the scheduler cannot be loaded (a CLI).
    """
    global _woken_while_running
    if paper_ids and parent_job_id:
        note_requester(paper_ids, parent_job_id)
    with _lock:
        _drop_dead_live_job()
        if _live_job_id is not None:
            _woken_while_running = True
            return _live_job_id
        return _start_locked(reason, parent_job_id=parent_job_id, delay_seconds=delay_seconds)


def _start_locked(
    reason: str, *, parent_job_id: str | None, delay_seconds: float | None
) -> str | None:
    """Publish a new dispatch job and hand it to the scheduler. Caller holds `_lock`."""
    global _live_job_id
    try:
        from alma.api.scheduler import (
            follow_on_trigger,
            run_job_later,
            schedule_immediate,
            set_job_status,
        )
    except ImportError:
        # Only an absent scheduler means "no scheduler loaded"; any other
        # failure while loading it is a real error and must stay loud.
        return None
    job_id = f"{DISPATCH_JOB_PREFIX}_{uuid.uuid4().hex[:10]}"
    wait = COALESCE_SECONDS if delay_seconds is None else max(0.0, float(delay_seconds))
    # S2 work is background work whoever asked for it: it never holds a user's
    # operation open (the follow boundary, ledger 120).
    trigger = follow_on_trigger(reason, parent_trigger_source="")
    set_job_status(
        job_id,
        status="scheduled" if wait > 0 else "queued",
        operation_key=DISPATCH_OPERATION_KEY,
        trigger_source=trigger,
        message=f"Semantic Scholar dispatch ({reason})",
        started_at=utcnow().isoformat(),
        result={"requested_by": parent_job_id} if parent_job_id else None,
    )
    _live_job_id = job_id
    runner = functools.partial(_run_automatic, job_id)
    if wait > 0:
        run_job_later(job_id, runner, delay_seconds=wait)
    else:
        schedule_immediate(job_id, runner)
    return job_id


def _run_automatic(job_id: str) -> dict[str, Any]:
    """The automatic dispatch job: admission, the run, then its own ending under the lock."""
    from alma.api.deps import open_db_connection
    from alma.api.scheduler import scheduled_network_refusal

    result: dict[str, Any] = {}
    try:
        conn = open_db_connection()
        try:
            refusal = scheduled_network_refusal(conn, budget_source=None)
        finally:
            conn.close()
        if refusal is not None:
            result = {
                "message": f"Semantic Scholar dispatch not started: {refusal[1]}",
                "refused": refusal[0],
            }
        else:
            result = run_dispatch(job_id)
    finally:
        _end_automatic(job_id, result)
    return result


def _end_automatic(job_id: str, result: dict[str, Any]) -> None:
    """End the job under the lock, then start again (woken meanwhile) or arm the alarm.

    The row is ended HERE, inside the lock: a wake that arrives after the run's
    last empty read and before this point finds the job live and sets the flag
    that starts the next run. A run that yielded or was refused does not start
    again on its own: the drain tick asks again when the app is idle.
    """
    global _live_job_id, _woken_while_running
    from alma.api.scheduler import set_job_status

    with _lock:
        if result:
            set_job_status(
                job_id,
                status="completed",
                processed=int(result.get("sent", 0)),
                total=int(result.get("sent", 0)),
                message=result.get("message", ""),
                result=result,
                finished_at=utcnow().isoformat(),
            )
        _live_job_id = None
        woken = _woken_while_running
        _woken_while_running = False
        if woken and result and not result.get("abort_reason") and not result.get("refused"):
            _start_locked("woken_while_running", parent_job_id=None, delay_seconds=None)
            return
    arm_alarm()
    if result.get("slices"):
        _chain_local_fill(job_id)


def _chain_local_fill(job_id: str) -> None:
    """After S2 has answered: the local SPECTER2 fill for what S2 had no vector for."""
    try:
        from alma.api.deps import open_db_connection
        from alma.services.embedding_chain import schedule_post_s2_chain

        conn = open_db_connection()
        try:
            schedule_post_s2_chain(conn, trigger_reason="post_s2_dispatch", parent_job_id=job_id)
        finally:
            conn.close()
    except Exception as exc:  # the local fill check finds the same papers
        logger.warning("local fill after S2 dispatch %s not scheduled: %s", job_id, exc)


def arm_alarm() -> datetime | None:
    """Set the one alarm to the earliest stored S2 retry clock ahead; returns it (``None``: no alarm)."""
    from alma.api.deps import open_db_connection
    from alma.api.scheduler import get_scheduler

    conn = open_db_connection()
    try:
        at = earliest_clock(conn)
    finally:
        conn.close()
    scheduler = get_scheduler()
    if at is None:
        if scheduler.get_job(ALARM_JOB_ID) is not None:
            scheduler.remove_job(ALARM_JOB_ID)
        return None
    from apscheduler.triggers.date import DateTrigger

    scheduler.add_job(
        _alarm_fired,
        trigger=DateTrigger(run_date=at),
        id=ALARM_JOB_ID,
        replace_existing=True,
        misfire_grace_time=3600,
    )
    return at


def _alarm_fired() -> None:
    """A stored retry clock has passed: wake the dispatcher now."""
    request_s2_dispatch(reason="retry_clock", delay_seconds=0)


def rearm_at_startup() -> str | None:
    """After a restart: start a run when work is due now, else arm the alarm from the ledger."""
    from alma.api.deps import open_db_connection

    conn = open_db_connection()
    try:
        due = has_due_papers(conn)
    finally:
        conn.close()
    if due:
        return request_s2_dispatch(reason="startup")
    arm_alarm()
    return None
