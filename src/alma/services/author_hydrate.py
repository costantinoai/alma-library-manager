"""Author metadata hydration jobs.

Mirrors the corpus paper rehydration ledger for author profile and
affiliation metadata. Fetching is explicit and Activity-backed; read
endpoints only inspect the ledger/evidence tables.
"""

from __future__ import annotations

import hashlib
import logging
import sqlite3
import uuid
from collections import Counter
from collections.abc import Callable, Iterable
from datetime import timedelta
from typing import Any, Literal

from alma.application.author_affiliation import (
    ensure_author_affiliation_evidence_table,
    recompute_display_affiliation,
    score_affiliation_candidates,
)
from alma.application.author_profile import apply_author_profile_update
from alma.core.author_record import OPENALEX_AUTHOR_SELECT, AuthorInstitution, author_from_s2
from alma.core.db_write import write_section
from alma.core.fetch_outcome import SourceRequestError, request_json
from alma.core.utils import (
    json_dumps_sorted,
    normalize_id_list,
    normalize_openalex_id,
    normalize_orcid,
)
from alma.core.utils import (
    utcnow as _utcnow,
)
from alma.core.utils import (
    utcnow_iso as _utcnow_iso,
)
from alma.discovery.orcid import fetch_record_by_orcid
from alma.discovery.semantic_scholar import IdentifierFetchOutcome
from alma.openalex.client import (
    fetch_author_record,
)
from alma.services.retry_policy import (
    TRANSIENT_RETRY_AFTER,
    UNCHANGED_RECHECK_AFTER,
    WORKS_RECHECK_AFTER,
    source_error_retry,
)

logger = logging.getLogger(__name__)

OPENALEX_SOURCE = "openalex"
ORCID_SOURCE = "orcid"
S2_SOURCE = "semantic_scholar"
CROSSREF_SOURCE = "crossref"
PROFILE_PURPOSE = "profile"
AFFILIATION_PURPOSE = "affiliation"
ALIASES_PURPOSE = "aliases"
WORKS_PURPOSE = "works"
"""The author-works expansion's fetch-outcome purpose.

Deliberately NOT a member of `SOURCE_PURPOSES` below: that map drives the
profile-hydration fanout (`hydrate_author_metadata`, `enqueue_pending_author_hydration`),
and a `works` entry there would make the profile sweep try to paginate works
through `_hydrate_openalex`. The works runner owns this purpose and writes it
through `record_author_works_outcome`; the ledger row is only ever an *outcome*
record, never an enrichment instruction."""
PENDING_STATUS = "pending"
RETRYABLE_STATUS = "retryable_error"
TERMINAL_NO_MATCH_STATUS = "terminal_no_match"
TERMINAL_STATUSES = {"enriched", "unchanged", TERMINAL_NO_MATCH_STATUS}
UNCHANGED_RETRY_AFTER = UNCHANGED_RECHECK_AFTER
# A source outage is not evidence that an author is unchanged. Retry transient
# failures on the same short cadence as the works fetcher instead of hiding the
# author for a month.
RETRYABLE_RETRY_AFTER = TRANSIENT_RETRY_AFTER

# -- author works fetch outcomes -------------------------------------
#
# The works expansion needs its OWN freshness horizon: `UNCHANGED_RETRY_AFTER`
# (30 d) is the profile-hydration cadence, and works coverage is re-checked
# more often than a display name changes.
WORKS_FIELDS_KEY = "openalex_author_works_v1"
WORKS_STALE_AFTER = WORKS_RECHECK_AFTER
WORKS_RETRY_AFTER = TRANSIENT_RETRY_AFTER
WORKS_FETCHED_STATUS = "fetched"
WORKS_SKIPPED_STATUS = "already_complete"
WORKS_EXHAUSTED_STATUS = "source_exhausted"
WORKS_OK_STATUSES = (WORKS_FETCHED_STATUS, WORKS_SKIPPED_STATUS)
"""Outcomes that mean "we reached OpenAlex and the author's works are covered".
They settle the author for `WORKS_STALE_AFTER`, then become eligible again."""
WORKS_TERMINAL_STATUSES = (WORKS_EXHAUSTED_STATUS, TERMINAL_NO_MATCH_STATUS)
"""Outcomes with no remaining fixable work. These leave the pool permanently —
they are an *observed* gap, not pending repair, and must never be presented as
work the user can run away (the same fixable/observed split the seed card uses)."""
OPENALEX_AUTHOR_FIELDS_KEY = (
    "openalex_authors:"
    + hashlib.sha1(OPENALEX_AUTHOR_SELECT.encode("utf-8")).hexdigest()[:12]
)
# v2: the profile purpose reads `researcher-urls` and writes the Google Scholar
# id (ledger 106 step 6e). A v1 profile stamp never read them;
# `reconcile_author_ledger` re-asks those once.
ORCID_FIELDS_KEY = "orcid_record_v2"
# v2: `aliases` left the S2 author projection (2026-11-07). Under v1 every
# `/author/batch` call answered 400 and each author was stamped "not found";
# `reconcile_author_ledger` retries those v1 stamps once.
S2_AUTHOR_FIELDS_KEY = "s2_author_v2"
CROSSREF_AUTHOR_FIELDS_KEY = "crossref_author_orcid_v1"

#: Ledger stamps written under a contract that has since changed, re-asked ONCE
#: by `reconcile_author_ledger`: (source, purpose, old fields key, statuses,
#: reason or None for any, why). A row re-armed to `pending` is fetched under
#: the current key, so it never matches again. Add a line here when a source's
#: contract changes what a settled row would have read; never a second re-arm.
_OLD_CONTRACT_STAMPS: tuple[tuple[str, str, str, tuple[str, ...], str | None, str], ...] = (
    # Every S2 author batch 400'd on `aliases`; each author was stamped not found.
    ("semantic_scholar", "profile", "s2_author_v1", ("terminal_no_match",), "semantic_scholar_author_not_found",
     "rearmed_after_s2_aliases_fix"),
    # The ORCID profile purpose did not read researcher-urls, so no Scholar id.
    ("orcid", "profile", "orcid_record_v1", ("enriched", "unchanged"), None, "rearmed_for_orcid_researcher_urls"),
)
#: The Activity operation that declares a re-arm of `_OLD_CONTRACT_STAMPS`.
REARM_OPERATION_KEY = "authors.ledger_rearm"

SOURCE_PURPOSES: dict[str, tuple[str, ...]] = {
    OPENALEX_SOURCE: (PROFILE_PURPOSE, AFFILIATION_PURPOSE, ALIASES_PURPOSE),
    ORCID_SOURCE: (PROFILE_PURPOSE, AFFILIATION_PURPOSE),
    # S2 serves no author aliases since May 2024 (the field 400s), so it can
    # only answer the profile purpose.
    S2_SOURCE: (PROFILE_PURPOSE,),
    CROSSREF_SOURCE: (AFFILIATION_PURPOSE,),
}


def reconcile_author_ledger(conn: sqlite3.Connection) -> dict[str, int]:
    """Keep the author ledger runnable: the author twin of `reconcile_satisfied_pending`.

    Two repairs, both idempotent and bounded, run by the hydration drain before it
    counts pending work (so "pending" means a runner will take it):

    - **Retire rows no source serves.** A (source, purpose) pair that is not in
      `SOURCE_PURPOSES` (today: S2 `aliases`) is work no selector picks; a pending
      one made the drain schedule empty sweeps forever. Such rows describe work
      ALMa no longer does, so they are deleted, whatever their state.
    - **Re-ask stamps of an old contract once** (`_OLD_CONTRACT_STAMPS`). Under
      `s2_author_v1` every S2 author batch failed on `aliases` and each author was
      stamped `terminal_no_match` ("semantic_scholar_author_not_found"); a genuine
      v1 miss cannot be told apart from a poisoned one. Under `orcid_record_v1`
      the profile purpose never read the ORCID researcher links (the Scholar id).
      Those rows go back to `pending` once; the next fetch writes them under the
      current key. A re-arm that touched rows is declared in Activity
      (`_declare_rearm`): how many rows, per old contract, and why.

    Returns the counts. Writes through `write_section`; no network.
    """
    ensure_author_hydration_tables(conn)
    served = [(source, purpose) for source, purposes in SOURCE_PURPOSES.items() for purpose in purposes]
    served_sql = " OR ".join("(source = ? AND purpose = ?)" for _ in served)
    served_params = [value for pair in served for value in pair]
    with write_section(conn, label="reconcile author ledger"):
        retired = conn.execute(
            f"""
            DELETE FROM author_enrichment_status
            WHERE source IN ({','.join('?' for _ in SOURCE_PURPOSES)})
              AND purpose <> ?
              AND NOT ({served_sql})
            """,
            (*SOURCE_PURPOSES.keys(), WORKS_PURPOSE, *served_params),
        ).rowcount
        # (source, purpose, old fields key, why, rows) of every stamp that re-armed rows.
        rearmed_stamps: list[tuple[str, str, str, str, int]] = []
        for source, purpose, old_key, statuses, reason, why in _OLD_CONTRACT_STAMPS:
            reason_clause = "AND reason = ?" if reason is not None else ""
            count = conn.execute(
                f"""
                UPDATE author_enrichment_status
                SET status = ?, reason = ?, attempts = 0, next_retry_at = NULL, updated_at = ?
                WHERE source = ? AND purpose = ? AND fields_key = ?
                  AND status IN ({','.join('?' for _ in statuses)}) {reason_clause}
                """,
                (
                    PENDING_STATUS,
                    why,
                    _utcnow_iso(),
                    source,
                    purpose,
                    old_key,
                    *statuses,
                    *([reason] if reason is not None else []),
                ),
            ).rowcount
            if count:
                rearmed_stamps.append((source, purpose, old_key, why, int(count)))
    # After the section closed: the Activity row goes through the scheduler's
    # own connection, never while this one holds the write lock.
    if rearmed_stamps:
        _declare_rearm(rearmed_stamps)
    rearmed = sum(stamp[-1] for stamp in rearmed_stamps)
    return {"retired_unserved": int(retired or 0), "rearmed_old_contract": rearmed}


def _declare_rearm(rearmed_stamps: list[tuple[str, str, str, str, int]]) -> None:
    """Record one re-arm as its own Activity operation (`REARM_OPERATION_KEY`).

    A re-arm sends settled rows back to work, so it is never silent: one step
    log per old contract names the source, purpose, old fields key, the rows
    re-armed and the reason, and the terminal row carries the total. Inside a
    periodic run (the hydration drain) the row nests under that run.
    """
    from alma.api.scheduler import add_job_log, set_job_status

    job_id = f"author_ledger_rearm_{uuid.uuid4().hex[:10]}"
    total = sum(stamp[-1] for stamp in rearmed_stamps)
    set_job_status(
        job_id,
        status="running",
        trigger_source="system",
        operation_key=REARM_OPERATION_KEY,
        started_at=_utcnow_iso(),
        message="Re-arming author ledger rows stamped under an old contract",
    )
    for source, purpose, old_key, why, count in rearmed_stamps:
        add_job_log(
            job_id,
            f"Re-armed {count} {source} {purpose} row(s) stamped under {old_key}: {why}",
            step="rearm",
            data={
                "source": source,
                "purpose": purpose,
                "fields_key": old_key,
                "reason": why,
                "rows": count,
            },
        )
    set_job_status(
        job_id,
        status="completed",
        finished_at=_utcnow_iso(),
        processed=total,
        total=total,
        message=f"Re-armed {total} author ledger row(s) stamped under an old contract",
        result={
            "rearmed_old_contract": total,
            "by_reason": {why: count for _source, _purpose, _key, why, count in rearmed_stamps},
        },
    )


def _row_value(row: sqlite3.Row, key: str) -> Any:
    try:
        return row[key]
    except Exception:
        return None


def _ensure_author_enrichment_status_table(conn: sqlite3.Connection) -> None:
    conn.execute(
        """CREATE TABLE IF NOT EXISTS author_enrichment_status (
            author_id TEXT NOT NULL REFERENCES authors(id) ON DELETE CASCADE,
            source TEXT NOT NULL,
            purpose TEXT NOT NULL,
            lookup_key TEXT NOT NULL DEFAULT '',
            fields_key TEXT NOT NULL DEFAULT '',
            status TEXT NOT NULL,
            reason TEXT,
            fields_requested_json TEXT,
            fields_filled_json TEXT,
            attempts INTEGER NOT NULL DEFAULT 0,
            last_attempt_at TEXT,
            next_retry_at TEXT,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (author_id, source, purpose)
        )"""
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_author_enrichment_status_lookup "
        "ON author_enrichment_status(source, purpose, lookup_key, fields_key, status)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_author_enrichment_status_retry "
        "ON author_enrichment_status(source, purpose, status, next_retry_at)"
    )


def ensure_author_hydration_tables(conn: sqlite3.Connection) -> None:
    _ensure_author_enrichment_status_table(conn)
    ensure_author_affiliation_evidence_table(conn)


def _fields_key(source: str) -> str:
    if source == OPENALEX_SOURCE:
        return OPENALEX_AUTHOR_FIELDS_KEY
    if source == ORCID_SOURCE:
        return ORCID_FIELDS_KEY
    if source == S2_SOURCE:
        return S2_AUTHOR_FIELDS_KEY
    if source == CROSSREF_SOURCE:
        return CROSSREF_AUTHOR_FIELDS_KEY
    return f"{source}_v1"


def _lookup_key(source: str, row: sqlite3.Row) -> str:
    if source == OPENALEX_SOURCE:
        oid = normalize_openalex_id(str(_row_value(row, "openalex_id") or ""))
        return f"openalex:{oid.lower()}" if oid else ""
    if source in {ORCID_SOURCE, CROSSREF_SOURCE}:
        orcid = normalize_orcid(str(_row_value(row, "orcid") or ""))
        return f"orcid:{orcid.lower()}" if orcid else ""
    if source == S2_SOURCE:
        sid = str(_row_value(row, "semantic_scholar_id") or "").strip()
        return f"s2:{sid}" if sid else ""
    return ""


def _source_available(source: str, row: sqlite3.Row) -> bool:
    return bool(_lookup_key(source, row))


def _upsert_enrichment_status(
    conn: sqlite3.Connection,
    *,
    author_id: str,
    source: str,
    purpose: str,
    lookup_key: str,
    fields_key: str,
    status: str,
    reason: str = "",
    fields_requested: list[str] | None = None,
    fields_filled: list[str] | None = None,
    retry_after: timedelta | None = None,
) -> None:
    """Record one (author, source, purpose) fetch outcome.

    `retry_after` overrides the profile-hydration cadence for callers whose
    purpose has its own horizon (the works expansion). A transient failure
    retries sooner than an unchanged response. Passing an override keeps ONE
    upsert for every enrichment ledger row instead of growing a second writer.
    """
    now = _utcnow_iso()
    next_retry_at = None
    if status in {RETRYABLE_STATUS, "unchanged"}:
        cadence = RETRYABLE_RETRY_AFTER if status == RETRYABLE_STATUS else UNCHANGED_RETRY_AFTER
        next_retry_at = (_utcnow() + (retry_after if retry_after is not None else cadence)).isoformat()
    conn.execute(
        """
        INSERT INTO author_enrichment_status (
            author_id, source, purpose, lookup_key, fields_key, status, reason,
            fields_requested_json, fields_filled_json, attempts,
            last_attempt_at, next_retry_at, updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?)
        ON CONFLICT(author_id, source, purpose) DO UPDATE SET
            lookup_key = excluded.lookup_key,
            fields_key = excluded.fields_key,
            status = excluded.status,
            reason = excluded.reason,
            fields_requested_json = excluded.fields_requested_json,
            fields_filled_json = excluded.fields_filled_json,
            attempts = CASE
                WHEN author_enrichment_status.lookup_key = excluded.lookup_key
                 AND author_enrichment_status.fields_key = excluded.fields_key
                THEN author_enrichment_status.attempts + 1
                ELSE 1
            END,
            last_attempt_at = excluded.last_attempt_at,
            next_retry_at = excluded.next_retry_at,
            updated_at = excluded.updated_at
        """,
        (
            author_id,
            source,
            purpose,
            lookup_key,
            fields_key,
            status,
            reason[:1000],
            json_dumps_sorted(fields_requested or []),
            json_dumps_sorted(fields_filled or []),
            now,
            next_retry_at,
            now,
        ),
    )


def record_author_works_outcome(
    conn: sqlite3.Connection,
    *,
    openalex_id: str,
    status: str,
    reason: str = "",
) -> int:
    """Stamp the OpenAlex works-fetch outcome for one author identity.

    This is the ONLY thing that clears an author from the `author_works`
    pending pool. It is written for every terminal outcome — success, skip,
    exhausted source, and failure — and independently of whether a centroid
    could be computed afterwards.

    Why it must not key on the centroid: `refresh_author_centroid` deletes the
    centroid row for an author with no usable vectors, so an author whose
    papers are simply un-embedded could never clear a centroid-derived pool.
    They were re-fetched from OpenAlex on every run, forever. A derived
    artifact cannot testify that a source was read.

    The pool groups by OpenAlex id but the ledger keys on `authors.id`, so
    every author row sharing this identity is stamped. Returns how many rows
    were written (0 when the identity resolves to no author row).
    """
    oid = str(openalex_id or "").strip().lower()
    if not oid:
        return 0
    rows = conn.execute(
        "SELECT id FROM authors WHERE lower(trim(openalex_id)) = ?", (oid,)
    ).fetchall()
    for row in rows:
        _upsert_enrichment_status(
            conn,
            author_id=str(row["id"]),
            source=OPENALEX_SOURCE,
            purpose=WORKS_PURPOSE,
            lookup_key=oid,
            fields_key=WORKS_FIELDS_KEY,
            status=status,
            reason=reason,
            retry_after=WORKS_RETRY_AFTER,
        )
    return len(rows)


def has_author_works_outcome(conn: sqlite3.Connection, author_id: str) -> bool:
    """Whether a works fetch outcome (any status) was ever stamped for this author row.

    False means nobody ever fetched the author's works: the works lane has
    nothing of its own for this author yet. A pure read.
    """
    return (
        conn.execute(
            "SELECT 1 FROM author_enrichment_status WHERE author_id = ? AND source = ? AND purpose = ? LIMIT 1",
            (author_id, OPENALEX_SOURCE, WORKS_PURPOSE),
        ).fetchone()
        is not None
    )


def authors_needing_works_sql() -> str:
    """Shared SELECT body for the `author_works` pending count AND the runner's
    candidate selection, so the Health card's number is exactly the set a run
    would walk (the precedent is `_authors_needing_centroid_sql`).

    An author identity is pending when no settled works-fetch outcome exists
    for it. Settled means one of:
      * a successful fetch inside `WORKS_STALE_AFTER`,
      * a terminal outcome (exhausted source / no match) — an observed gap
        with no fixable work, which must leave the pool rather than sit in it,
      * a retryable failure still inside its backoff window.

    Binds, in order: source, purpose, ok-status list, fresh-cutoff,
    terminal-status list, retryable status, now.
    """
    ok_placeholders = ", ".join("?" for _ in WORKS_OK_STATUSES)
    terminal_placeholders = ", ".join("?" for _ in WORKS_TERMINAL_STATUSES)
    # NB: the alias is `author_oid`, never `oid`. In SQLite `oid` is a built-in
    # alias for `rowid`, so `GROUP BY oid` silently groups by row id and two
    # author rows sharing one OpenAlex identity never collapse.
    return f"""
        SELECT lower(trim(a.openalex_id)) AS author_oid
        FROM authors a
        WHERE COALESCE(TRIM(a.openalex_id), '') <> ''
          AND COALESCE(a.status, '') <> 'removed'
          AND NOT EXISTS (
              SELECT 1
              FROM author_enrichment_status es
              JOIN authors sib ON sib.id = es.author_id
              WHERE lower(trim(sib.openalex_id)) = lower(trim(a.openalex_id))
                AND es.source = ?
                AND es.purpose = ?
                AND (
                      (es.status IN ({ok_placeholders}) AND es.last_attempt_at >= ?)
                   OR (es.status IN ({terminal_placeholders}))
                   OR (es.status = ? AND es.next_retry_at > ?)
                )
          )
        GROUP BY author_oid
        ORDER BY author_oid
    """


def authors_needing_works_params() -> tuple:
    """Bind values for `authors_needing_works_sql`, computed once so the count
    and the runner cannot drift apart on the staleness horizon."""
    now = _utcnow()
    return (
        OPENALEX_SOURCE,
        WORKS_PURPOSE,
        *WORKS_OK_STATUSES,
        (now - WORKS_STALE_AFTER).isoformat(),
        *WORKS_TERMINAL_STATUSES,
        RETRYABLE_STATUS,
        now.isoformat(),
    )


def count_authors_needing_works(conn: sqlite3.Connection) -> int:
    """Pending count for the `author_works` maintenance task. Measurement
    failures propagate to the caller — an unreadable ledger is not zero work."""
    row = conn.execute(
        f"SELECT COUNT(*) AS n FROM ({authors_needing_works_sql()})",
        authors_needing_works_params(),
    ).fetchone()
    return int((row["n"] if row else 0) or 0)


def _insert_affiliation_evidence(
    conn: sqlite3.Connection,
    *,
    author_id: str,
    source: str,
    institution_name: str,
    role: str,
    institution_openalex_id: str | None = None,
    institution_ror: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    is_current: bool = False,
    evidence_url: str | None = None,
    confidence: float | None = None,
) -> bool:
    name = str(institution_name or "").strip()
    if not name:
        return False
    start_key = str(start_date or "").strip()
    cur = conn.execute(
        """
        INSERT INTO author_affiliation_evidence (
            author_id, source, institution_openalex_id, institution_ror,
            institution_name, role, start_date, end_date, is_current,
            evidence_url, confidence, observed_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(author_id, source, institution_name, role, start_date)
        DO UPDATE SET
            institution_openalex_id = COALESCE(excluded.institution_openalex_id, author_affiliation_evidence.institution_openalex_id),
            institution_ror = COALESCE(excluded.institution_ror, author_affiliation_evidence.institution_ror),
            end_date = COALESCE(excluded.end_date, author_affiliation_evidence.end_date),
            is_current = MAX(COALESCE(author_affiliation_evidence.is_current, 0), COALESCE(excluded.is_current, 0)),
            evidence_url = COALESCE(excluded.evidence_url, author_affiliation_evidence.evidence_url),
            confidence = COALESCE(excluded.confidence, author_affiliation_evidence.confidence),
            observed_at = excluded.observed_at
        """,
        (
            author_id,
            source,
            institution_openalex_id,
            institution_ror,
            name,
            role,
            start_key,
            end_date,
            1 if is_current else 0,
            evidence_url,
            confidence,
            _utcnow_iso(),
        ),
    )
    return (cur.rowcount or 0) > 0


def _clear_affiliation_evidence(conn: sqlite3.Connection, *, author_id: str, source: str) -> None:
    conn.execute(
        "DELETE FROM author_affiliation_evidence WHERE author_id = ? AND source = ?",
        (author_id, source),
    )


#: How much one kind of affiliation statement is trusted (display affiliation pick).
_EVIDENCE_CONFIDENCE = {
    "employment": 1.0,  # ORCID employment: the person said so
    "last_known_institution": 0.86,
    "affiliation": 0.78,
    "education": 0.72,
    "recent_authorship": 0.54,  # Crossref: printed on a recent paper
}


def _write_institution_evidence(
    conn: sqlite3.Connection, *, author_id: str, source: str, institutions: Iterable[AuthorInstitution]
) -> int:
    """Replace one source's affiliation evidence with these institutions; returns rows written.

    The one evidence writer for every lane (OpenAlex, ORCID, Crossref): each
    institution comes from a record reader with its role, dates and link.
    """
    _clear_affiliation_evidence(conn, author_id=author_id, source=source)
    written = 0
    for inst in institutions:
        if _insert_affiliation_evidence(
            conn,
            author_id=author_id,
            source=source,
            institution_name=inst.name,
            institution_ror=inst.ror or None,
            role=inst.role,
            start_date=inst.start_date or None,
            end_date=inst.end_date or None,
            is_current=inst.is_current,
            evidence_url=inst.evidence_url or None,
            confidence=_EVIDENCE_CONFIDENCE.get(inst.role),
        ):
            written += 1
    return written


def _author_row(conn: sqlite3.Connection, author_id: str) -> sqlite3.Row | None:
    return conn.execute("SELECT * FROM authors WHERE id = ?", (author_id,)).fetchone()


def _hydrate_openalex(conn: sqlite3.Connection, row: sqlite3.Row, purposes: tuple[str, ...]) -> dict[str, Any]:
    author_id = str(row["id"])
    lookup_key = _lookup_key(OPENALEX_SOURCE, row)
    fields_key = _fields_key(OPENALEX_SOURCE)
    oid = normalize_openalex_id(str(row["openalex_id"] or ""))
    if not oid:
        # Terminal-status write, no network on this branch — still gated so the
        # commit is BEGIN IMMEDIATE + writer-serialized, never a raw DEFERRED
        # commit that can lose the lock-upgrade race under concurrency.
        with write_section(conn, label="author hydrate: openalex no-id"):
            for purpose in purposes:
                _upsert_enrichment_status(
                    conn,
                    author_id=author_id,
                    source=OPENALEX_SOURCE,
                    purpose=purpose,
                    lookup_key="",
                    fields_key=fields_key,
                    status=TERMINAL_NO_MATCH_STATUS,
                    reason="missing_openalex_id",
                )
        return {"source": OPENALEX_SOURCE, "status": TERMINAL_NO_MATCH_STATUS, "filled": []}

    # Free singleton GET ($0) — a batch-of-1 list+filter call here spent one
    # credit per hydrated author for the identical payload.
    record = fetch_author_record(oid)
    # ONE gated write window for the profile + affiliation writes, opened AFTER
    # the OpenAlex fetch above so the writer lock is never held across network.
    # The no-detail terminal write returns from inside the section (committed on
    # exit). ALIASES is handled separately below: it fires its OWN network call
    # (record_orcid_aliases), so it must run with NO gate held.
    filled_by_purpose: dict[str, list[str]] = {}
    with write_section(conn, label="author hydrate: openalex profile/affiliation"):
        if record is None:
            for purpose in purposes:
                _upsert_enrichment_status(
                    conn,
                    author_id=author_id,
                    source=OPENALEX_SOURCE,
                    purpose=purpose,
                    lookup_key=lookup_key,
                    fields_key=fields_key,
                    status=TERMINAL_NO_MATCH_STATUS,
                    reason="openalex_author_not_found",
                )
            return {"source": OPENALEX_SOURCE, "status": TERMINAL_NO_MATCH_STATUS, "filled": []}

        if PROFILE_PURPOSE in purposes:
            result = apply_author_profile_update(conn, author_id, record)
            filled_by_purpose[PROFILE_PURPOSE] = list(result.get("updated") or [])
            _upsert_enrichment_status(
                conn,
                author_id=author_id,
                source=OPENALEX_SOURCE,
                purpose=PROFILE_PURPOSE,
                lookup_key=lookup_key,
                fields_key=fields_key,
                status="enriched" if filled_by_purpose[PROFILE_PURPOSE] else "unchanged",
                fields_requested=OPENALEX_AUTHOR_SELECT.split(","),
                fields_filled=filled_by_purpose[PROFILE_PURPOSE],
            )

        if AFFILIATION_PURPOSE in purposes:
            evidence_count = _write_institution_evidence(
                conn,
                author_id=author_id,
                source=OPENALEX_SOURCE,
                institutions=(record.value("current_institutions") or ()) + (record.value("institution_history") or ()),
            )
            filled = ["affiliation_evidence"] if evidence_count else []
            filled_by_purpose[AFFILIATION_PURPOSE] = filled
            _upsert_enrichment_status(
                conn,
                author_id=author_id,
                source=OPENALEX_SOURCE,
                purpose=AFFILIATION_PURPOSE,
                lookup_key=lookup_key,
                fields_key=fields_key,
                status="enriched" if evidence_count else "unchanged",
                fields_requested=["last_known_institutions", "affiliations"],
                fields_filled=filled,
            )

    if ALIASES_PURPOSE in purposes:
        alias_count = 0
        # record_orcid_aliases does OpenAlex discovery FIRST then self-gates its
        # own write loop. Call it with NO gate held — the profile/affiliation
        # section above has already closed, so we are gate-free here (the gate is
        # non-reentrant; calling it under a held gate would deadlock).
        try:
            from alma.application.author_merge import record_orcid_aliases

            alias_result = record_orcid_aliases(
                conn,
                author_id,
                known_orcid=record.ids.get("orcid"),
            )
            alias_count = int(alias_result.get("aliases_recorded") or alias_result.get("recorded") or 0)
        except Exception as exc:
            logger.debug("OpenAlex ORCID alias hydration skipped for %s: %s", author_id, exc)
        filled = ["orcid_aliases"] if alias_count else []
        filled_by_purpose[ALIASES_PURPOSE] = filled
        # Gated write of the aliases enrichment-status row.
        with write_section(conn, label="author hydrate: openalex aliases status"):
            _upsert_enrichment_status(
                conn,
                author_id=author_id,
                source=OPENALEX_SOURCE,
                purpose=ALIASES_PURPOSE,
                lookup_key=lookup_key,
                fields_key=fields_key,
                status="enriched" if alias_count else "unchanged",
                fields_requested=["orcid_aliases"],
                fields_filled=filled,
            )

    return {"source": OPENALEX_SOURCE, "status": "ok", "filled": filled_by_purpose}


def prefetch_s2_authors(rows: list[sqlite3.Row] | tuple[sqlite3.Row, ...]) -> IdentifierFetchOutcome:
    """One batched `/author/batch` call covering every S2 id in ``rows``.

    S2 is rate-limited to 1 request/second even with a key, and `/author/batch`
    accepts 1,000 ids per call — so hydrating a phase of N authors costs ONE
    second batched, versus N seconds one-at-a-time (task 61 F5).

    The outcome keeps hits, "not found" and retryable failures apart: a failed
    call must leave its authors retryable, never "not found".
    """
    from alma.discovery.semantic_scholar import fetch_authors_batch

    sids = [
        sid
        for row in rows
        if (sid := str(row["semantic_scholar_id"] or "").strip())
    ]
    if not sids:
        return IdentifierFetchOutcome({}, frozenset(), frozenset(), 0)
    return fetch_authors_batch(list(dict.fromkeys(sids)))


def _hydrate_s2(
    conn: sqlite3.Connection,
    row: sqlite3.Row,
    purposes: tuple[str, ...],
    s2_outcome: IdentifierFetchOutcome,
) -> dict[str, Any]:
    """Apply one author's already-fetched S2 record. Performs no network I/O.

    ``s2_outcome`` comes from `prefetch_s2_authors` — keeping the fetch in the
    caller is what makes the batching possible, and it also keeps this function
    free of network I/O so its `write_section` can never wrap a request. Only an
    id S2 answered with a null row is "not found"; an id whose call failed stays
    retryable.
    """
    author_id = str(row["id"])
    lookup_key = _lookup_key(S2_SOURCE, row)
    fields_key = _fields_key(S2_SOURCE)
    sid = str(row["semantic_scholar_id"] or "").strip()
    if not sid:
        with write_section(conn, label="author hydrate: s2 no-id"):
            for purpose in purposes:
                _upsert_enrichment_status(
                    conn,
                    author_id=author_id,
                    source=S2_SOURCE,
                    purpose=purpose,
                    lookup_key="",
                    fields_key=fields_key,
                    status=TERMINAL_NO_MATCH_STATUS,
                    reason="missing_semantic_scholar_id",
                )
        return {"source": S2_SOURCE, "status": TERMINAL_NO_MATCH_STATUS, "filled": []}

    data = s2_outcome.rows_by_requested_id.get(sid)
    # One gated write window opened AFTER the S2 fetch — everything below is
    # local-only (no further network), including the no-data branches.
    filled_by_purpose: dict[str, list[str]] = {}
    with write_section(conn, label="author hydrate: s2"):
        if sid in s2_outcome.retryable_ids:
            # The call failed (outage, rate limit, refused key, broken field
            # contract): S2 said nothing about this author, so retry later.
            for purpose in purposes:
                _upsert_enrichment_status(
                    conn,
                    author_id=author_id,
                    source=S2_SOURCE,
                    purpose=purpose,
                    lookup_key=lookup_key,
                    fields_key=fields_key,
                    status=RETRYABLE_STATUS,
                    reason="semantic_scholar_request_failed",
                )
            return {"source": S2_SOURCE, "status": RETRYABLE_STATUS, "filled": []}
        if not data:
            for purpose in purposes:
                _upsert_enrichment_status(
                    conn,
                    author_id=author_id,
                    source=S2_SOURCE,
                    purpose=purpose,
                    lookup_key=lookup_key,
                    fields_key=fields_key,
                    status=TERMINAL_NO_MATCH_STATUS,
                    reason="semantic_scholar_author_not_found",
                )
            return {"source": S2_SOURCE, "status": TERMINAL_NO_MATCH_STATUS, "filled": []}

        if PROFILE_PURPOSE in purposes:
            result = apply_author_profile_update(
                conn, author_id, author_from_s2(data, observed_at=_utcnow_iso())
            )
            filled = list(result.get("updated") or [])
            filled_by_purpose[PROFILE_PURPOSE] = filled
            _upsert_enrichment_status(
                conn,
                author_id=author_id,
                source=S2_SOURCE,
                purpose=PROFILE_PURPOSE,
                lookup_key=lookup_key,
                fields_key=fields_key,
                status="enriched" if filled else "unchanged",
                fields_requested=["name", "citationCount", "hIndex", "paperCount"],
                fields_filled=filled,
            )
    return {"source": S2_SOURCE, "status": "ok", "filled": filled_by_purpose}


def _hydrate_orcid(conn: sqlite3.Connection, row: sqlite3.Row, purposes: tuple[str, ...]) -> dict[str, Any]:
    author_id = str(row["id"])
    lookup_key = _lookup_key(ORCID_SOURCE, row)
    fields_key = _fields_key(ORCID_SOURCE)
    orcid = normalize_orcid(str(row["orcid"] or ""))
    if not orcid:
        with write_section(conn, label="author hydrate: orcid no-id"):
            for purpose in purposes:
                _upsert_enrichment_status(
                    conn,
                    author_id=author_id,
                    source=ORCID_SOURCE,
                    purpose=purpose,
                    lookup_key="",
                    fields_key=fields_key,
                    status=TERMINAL_NO_MATCH_STATUS,
                    reason="missing_orcid",
                )
        return {"source": ORCID_SOURCE, "status": TERMINAL_NO_MATCH_STATUS, "filled": []}

    record = fetch_record_by_orcid(orcid)
    # One gated write window opened AFTER the ORCID fetch — everything below is
    # local-only (no further network), including the no-record terminal branch.
    filled_by_purpose: dict[str, list[str]] = {}
    with write_section(conn, label="author hydrate: orcid"):
        if not record:
            for purpose in purposes:
                _upsert_enrichment_status(
                    conn,
                    author_id=author_id,
                    source=ORCID_SOURCE,
                    purpose=purpose,
                    lookup_key=lookup_key,
                    fields_key=fields_key,
                    status=TERMINAL_NO_MATCH_STATUS,
                    reason="orcid_record_not_found",
                )
            return {"source": ORCID_SOURCE, "status": TERMINAL_NO_MATCH_STATUS, "filled": []}

        if PROFILE_PURPOSE in purposes:
            from alma.application.author_profile import claim_record_identifiers

            # The Google Scholar id comes only from the person's own ORCID links
            # (ledger 106 step 6e), written through the one ownership rule.
            filled = (["other_names"] if record.value("other_names") else []) + [
                column for column in claim_record_identifiers(conn, author_id, record) if column == "scholar_id"
            ]
            _upsert_enrichment_status(
                conn,
                author_id=author_id,
                source=ORCID_SOURCE,
                purpose=PROFILE_PURPOSE,
                lookup_key=lookup_key,
                fields_key=fields_key,
                status="enriched" if filled else "unchanged",
                fields_requested=["person.name", "person.other_names", "person.researcher-urls"],
                fields_filled=filled,
            )
            filled_by_purpose[PROFILE_PURPOSE] = filled

        if AFFILIATION_PURPOSE in purposes:
            evidence_count = _write_institution_evidence(
                conn, author_id=author_id, source=ORCID_SOURCE, institutions=record.value("institution_history") or ()
            )
            filled = ["affiliation_evidence"] if evidence_count else []
            _upsert_enrichment_status(
                conn,
                author_id=author_id,
                source=ORCID_SOURCE,
                purpose=AFFILIATION_PURPOSE,
                lookup_key=lookup_key,
                fields_key=fields_key,
                status="enriched" if evidence_count else "unchanged",
                fields_requested=["activities-summary.employments", "activities-summary.educations"],
                fields_filled=filled,
            )
            filled_by_purpose[AFFILIATION_PURPOSE] = filled
    return {"source": ORCID_SOURCE, "status": "ok", "filled": filled_by_purpose}


def _fetch_crossref_affiliations(orcid: str) -> list[str]:
    """Affiliation names on the author's recent Crossref works.

    A failed request raises `SourceRequestError`; the dispatcher keeps the
    author retryable with the shared clock (ledger 106 step 6a).
    """
    from alma.core.http_sources import get_source_http_client

    normalized = normalize_orcid(orcid or "")
    if not normalized:
        return []
    payload = request_json(
        get_source_http_client(CROSSREF_SOURCE),
        "/works",
        source=CROSSREF_SOURCE,
        what=f"Crossref works for ORCID {normalized}",
        params={
            "filter": f"orcid:{normalized}",
            "rows": 20,
            "select": "DOI,title,author,issued",
            "sort": "published",
            "order": "desc",
        },
        timeout=25,
        miss_statuses=(),
    )
    message = payload.get("message") if isinstance(payload, dict) else None
    items = message.get("items") if isinstance(message, dict) else None
    if not isinstance(items, list):
        raise SourceRequestError(f"Crossref works for ORCID {normalized}: no items list", source=CROSSREF_SOURCE)
    out: list[str] = []
    for item in items:
        for author in (item or {}).get("author") or []:
            if not isinstance(author, dict):
                continue
            raw_orcid = normalize_orcid(str(author.get("ORCID") or author.get("orcid") or ""))
            if raw_orcid and raw_orcid != normalized:
                continue
            for aff in author.get("affiliation") or []:
                if not isinstance(aff, dict):
                    continue
                name = str(aff.get("name") or "").strip()
                if name:
                    out.append(name)
    return list(dict.fromkeys(out))


def _hydrate_crossref(conn: sqlite3.Connection, row: sqlite3.Row, purposes: tuple[str, ...]) -> dict[str, Any]:
    author_id = str(row["id"])
    lookup_key = _lookup_key(CROSSREF_SOURCE, row)
    fields_key = _fields_key(CROSSREF_SOURCE)
    orcid = normalize_orcid(str(row["orcid"] or ""))
    if not orcid:
        with write_section(conn, label="author hydrate: crossref no-id"):
            _upsert_enrichment_status(
                conn,
                author_id=author_id,
                source=CROSSREF_SOURCE,
                purpose=AFFILIATION_PURPOSE,
                lookup_key="",
                fields_key=fields_key,
                status=TERMINAL_NO_MATCH_STATUS,
                reason="missing_orcid",
            )
        return {"source": CROSSREF_SOURCE, "status": TERMINAL_NO_MATCH_STATUS, "filled": []}

    names = _fetch_crossref_affiliations(orcid)
    # One gated write window opened AFTER the Crossref fetch — everything below
    # is local-only (no further network). A failed fetch raised above.
    with write_section(conn, label="author hydrate: crossref"):
        evidence_count = _write_institution_evidence(
            conn,
            author_id=author_id,
            source=CROSSREF_SOURCE,
            institutions=(
                AuthorInstitution(name=name, role="recent_authorship", evidence_url=f"https://orcid.org/{orcid}")
                for name in names
            ),
        )
        filled = ["affiliation_evidence"] if evidence_count else []
        _upsert_enrichment_status(
            conn,
            author_id=author_id,
            source=CROSSREF_SOURCE,
            purpose=AFFILIATION_PURPOSE,
            lookup_key=lookup_key,
            fields_key=fields_key,
            status="enriched" if evidence_count else "unchanged",
            fields_requested=["works.author.affiliation"],
            fields_filled=filled,
        )
    return {"source": CROSSREF_SOURCE, "status": "ok", "filled": {AFFILIATION_PURPOSE: filled}}


def hydrate_author_metadata(
    conn: sqlite3.Connection,
    author_id: str,
    *,
    sources: tuple[str, ...] = (OPENALEX_SOURCE, ORCID_SOURCE, S2_SOURCE, CROSSREF_SOURCE),
    purposes: tuple[str, ...] = (PROFILE_PURPOSE, AFFILIATION_PURPOSE, ALIASES_PURPOSE),
    s2_outcome: IdentifierFetchOutcome | None = None,
) -> dict[str, Any]:
    """Best-effort metadata hydration for one author.

    ``s2_outcome`` is the pre-fetched `/author/batch` outcome from
    `prefetch_s2_authors`. The batch sweep passes one outcome covering the whole
    phase so S2 is hit once instead of once per author; a single-author caller
    omits it and gets a batch of one.
    """
    ensure_author_hydration_tables(conn)
    author_key = str(author_id or "").strip()
    row = _author_row(conn, author_key)
    if row is None:
        return {"author_id": author_key, "success": False, "message": "author_not_found"}
    if s2_outcome is None:
        s2_outcome = (
            prefetch_s2_authors([row])
            if S2_SOURCE in sources
            else IdentifierFetchOutcome({}, frozenset(), frozenset(), 0)
        )

    results: dict[str, Any] = {}
    evidence_touched = False
    for source in sources:
        allowed_purposes = tuple(p for p in purposes if p in SOURCE_PURPOSES.get(source, ()))
        if not allowed_purposes:
            continue
        try:
            if source == OPENALEX_SOURCE:
                result = _hydrate_openalex(conn, row, allowed_purposes)
            elif source == S2_SOURCE:
                result = _hydrate_s2(conn, row, allowed_purposes, s2_outcome)
            elif source == ORCID_SOURCE:
                result = _hydrate_orcid(conn, row, allowed_purposes)
            elif source == CROSSREF_SOURCE:
                result = _hydrate_crossref(conn, row, allowed_purposes)
            else:
                continue
            results[source] = result
            filled = result.get("filled") if isinstance(result, dict) else {}
            if isinstance(filled, dict) and AFFILIATION_PURPOSE in filled and filled[AFFILIATION_PURPOSE]:
                evidence_touched = True
            # No commit here. Each _hydrate_* now self-gates its own write window
            # (write_section = writer gate + BEGIN IMMEDIATE, opened AFTER its
            # network fetch), so its writes are already committed when it returns
            # and the writer lock is never held across the NEXT source's fetch.
        except Exception as exc:
            logger.warning("Author hydration failed for %s via %s: %s", author_key, source, exc)
            # A failed provider request is "not now": the shared reason and clock
            # (a 429 comes back sooner). Anything else keeps the default cadence.
            reason, retry_after = (
                source_error_retry(exc) if isinstance(exc, SourceRequestError) else (str(exc), None)
            )
            lookup_key = _lookup_key(source, row)
            # Gated write of the retryable error statuses — the failed _hydrate_*
            # has already returned, so no network is in flight under the gate.
            with write_section(conn, label="author hydrate: source error"):
                for purpose in allowed_purposes:
                    _upsert_enrichment_status(
                        conn,
                        author_id=author_key,
                        source=source,
                        purpose=purpose,
                        lookup_key=lookup_key,
                        fields_key=_fields_key(source),
                        status=RETRYABLE_STATUS,
                        reason=reason,
                        retry_after=retry_after,
                    )
            results[source] = {"source": source, "status": RETRYABLE_STATUS, "error": reason}

    # Final display-affiliation recompute (local aggregation over the evidence
    # just written), gated. Skipped entirely when no evidence changed — there is
    # nothing to write, so no transaction is opened.
    decision = None
    if evidence_touched:
        with write_section(conn, label="author hydrate: display affiliation"):
            decision = recompute_display_affiliation(conn, author_key)
    return {
        "author_id": author_key,
        "success": True,
        "sources": results,
        "display_affiliation": decision.selected_affiliation if decision else None,
        "affiliation_changed": bool(decision.changed) if decision else False,
        "affiliation_conflict": bool(decision.conflict) if decision else False,
    }


def enqueue_pending_author_hydration(
    conn: sqlite3.Connection,
    author_id: str,
    *,
    priority: Literal["high", "low"],
    reason: str = "author_seen",
) -> bool:
    """Mark an author as needing hydration (ledger write only).

    High-priority callers reset terminal rows so the author re-enters the
    eligible pool; low-priority callers leave terminal rows alone (they ride
    the next sweep). This function does NOT schedule a sweep — that is a
    visible, separate step the caller owns (call
    ``schedule_pending_author_hydration_sweep`` explicitly after a
    user-facing high-priority enqueue like follow/merge). Decoupling the two
    keeps "mark needs hydration" free of a hidden background-job side-effect,
    and stops ``_enqueue_candidates_for_run`` (which runs *inside* a sweep)
    from recursively re-scheduling sweeps. ``reason`` is retained for the
    caller's intent/logging.
    """
    if priority not in {"high", "low"}:
        raise ValueError("priority must be 'high' or 'low'")
    ensure_author_hydration_tables(conn)
    row = _author_row(conn, author_id)
    if row is None:
        return False
    now = _utcnow_iso()
    queued = False
    for source, source_purposes in SOURCE_PURPOSES.items():
        if not _source_available(source, row):
            continue
        for purpose in source_purposes:
            existing = conn.execute(
                """
                SELECT status FROM author_enrichment_status
                WHERE author_id = ? AND source = ? AND purpose = ?
                """,
                (author_id, source, purpose),
            ).fetchone()
            existing_status = str(existing["status"] if existing else "" or "")
            if priority == "low" and existing_status in TERMINAL_STATUSES:
                continue
            conn.execute(
                """
                INSERT INTO author_enrichment_status (
                    author_id, source, purpose, lookup_key, fields_key, status,
                    fields_requested_json, fields_filled_json, attempts,
                    last_attempt_at, next_retry_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, '[]', '[]', 0, NULL, NULL, ?)
                ON CONFLICT(author_id, source, purpose) DO UPDATE SET
                    lookup_key = excluded.lookup_key,
                    fields_key = excluded.fields_key,
                    status = CASE
                        WHEN ? = 'low'
                         AND author_enrichment_status.status IN ('enriched', 'unchanged', 'terminal_no_match')
                        THEN author_enrichment_status.status
                        ELSE excluded.status
                    END,
                    next_retry_at = CASE WHEN ? = 'high' THEN NULL ELSE author_enrichment_status.next_retry_at END,
                    updated_at = excluded.updated_at
                """,
                (
                    author_id,
                    source,
                    purpose,
                    _lookup_key(source, row),
                    _fields_key(source),
                    PENDING_STATUS,
                    now,
                    priority,
                    priority,
                ),
            )
            queued = True
    return queued


def _enqueue_candidates_for_run(
    conn: sqlite3.Connection,
    *,
    limit: int | None,
    force: bool,
    target_author_ids: list[str] | tuple[str, ...] | None = None,
) -> int:
    ensure_author_hydration_tables(conn)
    target_ids = normalize_id_list(target_author_ids)
    params: list[Any] = []
    target_clause = ""
    if target_ids:
        target_clause = f"AND id IN ({','.join('?' for _ in target_ids)})"
        params.extend(target_ids)
    limit_clause = ""
    if limit is not None:
        params.append(max(1, int(limit)))
        limit_clause = "LIMIT ?"
    rows = conn.execute(
        f"""
        SELECT *
        FROM authors
        WHERE COALESCE(status, 'active') != 'removed'
          AND (
            COALESCE(NULLIF(TRIM(openalex_id), ''), '') != ''
            OR COALESCE(NULLIF(TRIM(orcid), ''), '') != ''
            OR COALESCE(NULLIF(TRIM(semantic_scholar_id), ''), '') != ''
          )
          {target_clause}
        ORDER BY
            CASE WHEN author_type = 'followed' THEN 0 ELSE 1 END,
            COALESCE(last_fetched_at, added_at, '') DESC,
            name ASC
        {limit_clause}
        """,
        params,
    ).fetchall()
    # Gated enqueue loop (no network here — pure local ledger writes). One
    # BEGIN IMMEDIATE section instead of a raw DEFERRED commit that could lose
    # the lock-upgrade race against a concurrent foreground write.
    count = 0
    with write_section(conn, label="author hydrate: enqueue candidates"):
        for row in rows:
            if enqueue_pending_author_hydration(
                conn,
                str(row["id"]),
                priority="high" if force else "low",
                reason="manual_rehydrate_prepare",
            ):
                count += 1
    return count


def _select_source_candidates(
    conn: sqlite3.Connection,
    *,
    source: str,
    limit: int | None,
    force: bool,
    target_author_ids: list[str] | tuple[str, ...] | None = None,
) -> list[sqlite3.Row]:
    ensure_author_hydration_tables(conn)
    now = _utcnow_iso()
    # Only this sweep's own purposes. A `works` row shares `source='openalex'` but
    # only the works runner can settle it, so a lapsed works failure here reselects
    # the author forever and, because metadata is a required predecessor of that
    # runner, keeps the failure from ever being retried.
    purposes = SOURCE_PURPOSES[source]
    params: list[Any] = [source, *purposes]
    target_ids = normalize_id_list(target_author_ids)
    target_clause = ""
    if target_ids:
        target_clause = f"AND a.id IN ({','.join('?' for _ in target_ids)})"
        params.extend(target_ids)
    force_clause = "1 = 1" if force else """
    (
        es.status IN ('pending', 'queued')
        OR (
            es.status = ?
            AND (es.next_retry_at IS NULL OR es.next_retry_at <= ?)
        )
        OR (
            a.author_type = 'followed'
            AND es.status = 'unchanged'
            AND (es.next_retry_at IS NULL OR es.next_retry_at <= ?)
        )
        OR (
            a.author_type != 'followed'
            AND es.status = 'pending'
        )
    )
    """
    if not force:
        params.extend([RETRYABLE_STATUS, now, now])
    limit_clause = ""
    if limit is not None:
        params.append(max(1, int(limit)))
        limit_clause = "LIMIT ?"
    return conn.execute(
        f"""
        SELECT DISTINCT a.*
        FROM author_enrichment_status es
        JOIN authors a ON a.id = es.author_id
        WHERE es.source = ?
          AND es.purpose IN ({','.join('?' for _ in purposes)})
          AND COALESCE(a.status, 'active') != 'removed'
          {target_clause}
          AND {force_clause}
        ORDER BY
            CASE WHEN a.author_type = 'followed' THEN 0 ELSE 1 END,
            COALESCE(es.updated_at, '') ASC,
            a.name ASC
        {limit_clause}
        """,
        params,
    ).fetchall()


def count_metadata_candidates(
    conn: sqlite3.Connection,
    *,
    force: bool = False,
    target_author_ids: list[str] | tuple[str, ...] | None = None,
) -> int:
    """Total author-source fetches a metadata rehydration would make right now —
    the sum of eligible candidates across the OpenAlex / S2 / ORCID / Crossref
    phases (one upstream call each). Drives the Health card's pending count + ETA."""
    ensure_author_hydration_tables(conn)
    total = 0
    for source in (OPENALEX_SOURCE, S2_SOURCE, ORCID_SOURCE, CROSSREF_SOURCE):
        total += len(
            _select_source_candidates(
                conn,
                source=source,
                limit=None,
                force=force,
                target_author_ids=target_author_ids,
            )
        )
    return int(total)


def run_author_metadata_rehydration(
    job_id: str | None = None,
    *,
    limit: int,
    force: bool = False,
    target_author_ids: list[str] | tuple[str, ...] | None = None,
    set_job_status: Callable[..., Any] | None = None,
    add_job_log: Callable[..., Any] | None = None,
    is_cancellation_requested: Callable[[str], bool] | None = None,
) -> dict[str, Any]:
    """Activity runner for author profile/affiliation hydration.

    `limit` is REQUIRED and is the run's total budget in author-source attempts
    (the unit) shared across all sources — see the per-source selection loop.
    Every caller declares it: the maintenance tick passes the registry cap, the
    admin route its full-sweep budget. There is no unbounded mode.
    """
    from alma.api.deps import open_db_connection

    conn = open_db_connection()
    close_conn = True
    jid = job_id or f"author_metadata_rehydrate_{uuid.uuid4().hex[:10]}"
    summary: Counter[str] = Counter()
    try:
        ensure_author_hydration_tables(conn)
        bounded_limit = max(1, min(int(limit), 100_000))
        target_ids = normalize_id_list(target_author_ids)
        enqueued = _enqueue_candidates_for_run(
            conn,
            limit=bounded_limit,
            force=force,
            target_author_ids=target_ids,
        )
        if add_job_log:
            add_job_log(
                jid,
                "Prepared author hydration ledger",
                step="prepare",
                data={"enqueued": enqueued, "limit": bounded_limit, "target_author_ids": target_ids},
            )

        phases = [
            ("openalex", OPENALEX_SOURCE),
            ("semantic_scholar", S2_SOURCE),
            ("orcid", ORCID_SOURCE),
            ("crossref", CROSSREF_SOURCE),
        ]
        # ONE total budget across all sources: the unit is one author-source
        # attempt, so the cap bounds the SUM of per-source candidates, not each
        # source independently. Previously every source selected up to `limit`,
        # so a run could make ~4× the budget in attempts. Sources are filled in
        # `phases` order (OpenAlex first) until the shared budget is spent; the
        # rest carry over to the next run.
        total_candidates = 0
        source_rows: dict[str, list[sqlite3.Row]] = {}
        remaining = bounded_limit
        for _, source in phases:
            if remaining <= 0:
                source_rows[source] = []
                continue
            rows = _select_source_candidates(
                conn,
                source=source,
                limit=remaining,
                force=force,
                target_author_ids=target_ids,
            )
            source_rows[source] = rows
            total_candidates += len(rows)
            remaining = max(0, remaining - len(rows))
        processed = 0
        if set_job_status:
            set_job_status(
                jid,
                status="running",
                processed=0,
                total=total_candidates,
                message=(
                    f"Hydrating metadata for {total_candidates} author-source candidate(s)"
                    if not target_ids
                    else f"Hydrating metadata for {total_candidates} source candidate(s) on {len(target_ids)} target author(s)"
                ),
            )

        for phase_name, source in phases:
            rows = source_rows[source]
            if add_job_log:
                add_job_log(jid, f"{phase_name} phase selected {len(rows)} author(s)", step=f"{phase_name}_phase_prepare")
            # Gather the whole phase's S2 ids and spend ONE request on them,
            # before the per-author loop. At S2's 1 req/s a 200-author phase
            # was 200 seconds of pure round-trip; batched it is one.
            phase_s2_outcome: IdentifierFetchOutcome | None = None
            if source == S2_SOURCE and rows:
                phase_s2_outcome = prefetch_s2_authors(rows)
                if add_job_log:
                    found = len(phase_s2_outcome.rows_by_requested_id)
                    retry = len(phase_s2_outcome.retryable_ids)
                    add_job_log(
                        jid,
                        (
                            f"Semantic Scholar: {found} author record(s) in one batch, "
                            f"{len(phase_s2_outcome.not_found_ids)} not found, {retry} left to retry"
                        ),
                        step=f"{phase_name}_phase_prefetch",
                        level="WARNING" if retry else "INFO",
                        data={
                            "authors": len(rows),
                            "records": found,
                            "not_found": len(phase_s2_outcome.not_found_ids),
                            "retryable": retry,
                            "requests": phase_s2_outcome.request_count,
                        },
                    )
            for row in rows:
                if is_cancellation_requested and is_cancellation_requested(jid):
                    if set_job_status:
                        set_job_status(jid, status="cancelling", message="Cancellation requested")
                    try:
                        from alma.api.scheduler import JobCancelled

                        raise JobCancelled()
                    except ImportError:
                        raise RuntimeError("Operation cancelled")
                author_id = str(row["id"])
                result = hydrate_author_metadata(
                    conn, author_id, sources=(source,), s2_outcome=phase_s2_outcome
                )
                processed += 1
                summary[f"{source}.processed"] += 1
                if result.get("affiliation_changed"):
                    summary["display.changed"] += 1
                if result.get("affiliation_conflict"):
                    summary["display.conflicts"] += 1
                source_payload = result.get("sources", {}).get(source, {})
                filled = source_payload.get("filled") if isinstance(source_payload, dict) else {}
                if isinstance(filled, dict):
                    for purpose, values in filled.items():
                        if values:
                            summary[f"{source}.{purpose}.enriched"] += 1
                        else:
                            summary[f"{source}.{purpose}.unchanged"] += 1
                if set_job_status:
                    set_job_status(
                        jid,
                        status="running",
                        processed=processed,
                        total=total_candidates,
                        current_author=str(row["name"] or author_id),
                        message=f"Hydrated {processed}/{total_candidates} author-source candidate(s)",
                    )
            if add_job_log:
                add_job_log(jid, f"{phase_name} phase completed", step=f"{phase_name}_phase_done", data=dict(summary))

        msg = (
            "Author metadata rehydration complete: "
            f"OpenAlex={summary.get('openalex.processed', 0)}, "
            f"S2={summary.get('semantic_scholar.processed', 0)}, "
            f"ORCID={summary.get('orcid.processed', 0)}, "
            f"Crossref={summary.get('crossref.processed', 0)}, "
            f"display_changed={summary.get('display.changed', 0)}, "
            f"conflicts={summary.get('display.conflicts', 0)}"
        )
        if add_job_log:
            add_job_log(jid, msg, step="done", data=dict(summary))
        return {
            "success": True,
            "message": msg,
            "summary": dict(summary),
            "processed": processed,
            "total": total_candidates,
            "target_author_ids": target_ids,
        }
    finally:
        if close_conn:
            conn.close()


def schedule_pending_author_hydration_sweep(
    *,
    reason: str = "author_follow",
    limit: int | None = None,
    target_author_ids: list[str] | tuple[str, ...] | None = None,
    parent_job_id: str | None = None,
) -> str | None:
    """Idempotent author-metadata hydration sweep.

    Mirrors :func:`alma.services.corpus_rehydrate.schedule_pending_hydration_sweep`
    but for the ``authors`` table. Both go through the canonical
    Activity envelope (:func:`alma.core.job_envelope.schedule_with_envelope`).
    ``parent_job_id`` is the Activity job of the action that asked (a follow):
    the sweep nests under it and, as part of that action, never yields to the
    user's own activity (`scheduler.follow_on_trigger`).
    """
    from alma.api.scheduler import follow_on_trigger
    from alma.core.job_envelope import schedule_with_envelope

    # The runner takes a REQUIRED budget, so "all eligible" (limit=None on this
    # auto sweep) resolves to an explicit full-sweep budget — the same 100k
    # ceiling the runner clamps to — rather than passing None downstream.
    full_sweep = limit is None
    bounded_limit = 100_000 if full_sweep else max(1, min(int(limit), 100_000))
    target_ids = normalize_id_list(target_author_ids)
    if target_ids:
        queued_message = (
            f"Author metadata hydration drain coalesced (triggered by {len(target_ids)} "
            "high-priority author(s))"
        )
    elif not full_sweep:
        queued_message = f"Author metadata hydration auto-queued for up to {bounded_limit} author(s)"
    else:
        queued_message = "Author metadata hydration auto-queued for all eligible authors"
    # COALESCING DISPATCHER (task-29 Checkpoint D). The triggering author is
    # already durable + high-priority in `author_enrichment_status` (the caller
    # ran `enqueue_pending_author_hydration(priority="high")` first), so we drain
    # the ledger under the FIXED key rather than mint a per-target-set job. Five
    # rapid follows therefore coalesce into ONE ordered author lane instead of
    # five jobs racing the same APIs + writer lock. No starvation: the high-
    # priority enqueue makes the fresh author eligible, and the eligible pool is
    # bounded to authors actually DUE (followed-first), so the lane processes the
    # fresh follow alongside any other due authors — never skips it.
    operation_key = "authors.rehydrate_metadata"

    def _runner_factory(job_id: str) -> Callable[[], dict[str, Any]]:
        from alma.api.scheduler import (
            add_job_log,
            is_cancellation_requested,
            set_job_status,
        )

        def _runner() -> dict[str, Any]:
            return run_author_metadata_rehydration(
                job_id,
                limit=bounded_limit,
                force=False,
                target_author_ids=None,  # drain the ledger, not a per-call target set
                set_job_status=set_job_status,
                add_job_log=add_job_log,
                is_cancellation_requested=is_cancellation_requested,
            )

        return _runner

    return schedule_with_envelope(
        operation_key=operation_key,
        job_id_prefix="author_metadata_rehydrate",
        trigger_source=follow_on_trigger(reason, parent_job_id=parent_job_id),
        queued_message=queued_message,
        runner_factory=_runner_factory,
        parent_job_id=parent_job_id,
        log_message="Auto-queued author metadata hydration",
        log_data={
            "reason": reason,
            # Record the REQUESTED budget (None = "all eligible") as the intent;
            # the runner is invoked with the resolved explicit budget above.
            "limit": limit,
            # The sweep now drains the eligible ledger (coalesced), so a full
            # sweep IS an all-eligible drain regardless of which targets triggered it.
            "all_eligible": full_sweep,
            "trigger_author_ids": target_ids,
            "trigger_count": len(target_ids),
        },
        extra_status_fields={
            "started_at": _utcnow_iso(),
            "processed": 0,
            "total": len(target_ids) or bounded_limit or 0,
        },
    )


def list_author_affiliations(conn: sqlite3.Connection, author_id: str) -> dict[str, Any]:
    row = _author_row(conn, author_id)
    if row is None:
        return {"author_id": author_id, "found": False, "items": []}
    items = score_affiliation_candidates(conn, author_id)
    return {
        "author_id": author_id,
        "author_name": str(row["name"] or author_id),
        "display_affiliation": str(row["affiliation"] or "") or None,
        "items": items,
    }
