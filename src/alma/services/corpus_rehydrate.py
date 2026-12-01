"""Corpus metadata rehydration jobs.

Repairs local paper metadata from authoritative external IDs while
keeping per-paper bookkeeping so reruns skip already-covered work.
"""

from __future__ import annotations

import functools
import hashlib
import html
import json
import logging
import sqlite3
from collections import Counter
from collections.abc import Callable
from datetime import timedelta
from typing import Any

from alma.application.ingest import merge_into_paper, write_count
from alma.core.db_write import write_section
from alma.core.fetch_pipeline import FetchError, run_fetch_write_pipeline
from alma.core.paper_field_state import authorships_due_sql, defer_due_authorships
from alma.core.paper_groups import is_standalone_paper
from alma.core.paper_tiers import FULL as FULL_TIER
from alma.core.paper_tiers import maintained_paper_sql
from alma.core.utils import (
    normalize_doi,
    normalize_id_list,
    normalize_title_key,
)
from alma.core.utils import (
    utcnow as _utcnow,
)
from alma.core.utils import (
    utcnow_iso as _utcnow_iso,
)
from alma.openalex.client import (
    _WORKS_SELECT_FIELDS,
    _normalize_work,
    complete_capped_authorships,
    normalize_openalex_work_id,
)
from alma.openalex.http import get_client
from alma.services.retry_policy import (
    TRANSIENT_RETRY_AFTER,
    UNCHANGED_RECHECK_AFTER,
)

logger = logging.getLogger(__name__)

OPENALEX_SOURCE = "openalex"
S2_SOURCE = "semantic_scholar"
CROSSREF_SOURCE = "crossref"
DATACITE_SOURCE = "datacite"
ABSTRACT_RECOVERY_SOURCE = "abstract_recovery"
# Synthetic source of the title-resolution ledger (Phase 0). Phase 4 of
# `tasks/13_END_TO_END_HYDRATION_VECTOR_CHAIN.md`. Distinct from
# `openalex` / `semantic_scholar` because the lookup is by title, not
# by an existing identifier — different inputs, different retry policy.
TITLE_RESOLUTION_SOURCE = "title_resolution"
METADATA_PURPOSE = "metadata"
PENDING_STATUS = "pending"
OPENALEX_WORKS_FIELDS = [field.strip() for field in _WORKS_SELECT_FIELDS.split(",") if field.strip()]
OPENALEX_WORKS_FIELDS_KEY = (
    "openalex_works:"
    + hashlib.sha1(_WORKS_SELECT_FIELDS.encode("utf-8")).hexdigest()[:12]
)
TERMINAL_STATUSES = {"enriched", "unchanged", "terminal_no_match"}
RETRYABLE_STATUS = "retryable_error"
# The S2 row's `fields_key`: a row written for another field set is asked again.
S2_FIELDS_KEY = "s2_paper_v1"
# How long to wait before re-fetching an OpenAlex work that returned no
# new fields last time. OpenAlex backfills abstracts months after first
# indexing (especially for ARVO / Journal of Vision proceedings and other
# venues that publish abstracts late), so an `unchanged` outcome must
# expire — otherwise local SPECTER2 stays starved of input text forever.
UNCHANGED_RETRY_AFTER = UNCHANGED_RECHECK_AFTER
_AUTO_PAPER_INSERT_HYDRATION_LIMIT = 25

# Phase-3 abstract recovery fan-out. The `publisher` / `unpaywall` source
# clients cap their own concurrency (max_concurrency=1, polite), so the real
# HTTP parallelism stays low regardless of this number — its value is the
# fetch/write DECOUPLING (writer off the network path + batched) plus the small
# overlap between a paper's Unpaywall lookup and another's landing-page fetch.
_ABSTRACT_FETCH_WORKERS = 6
_ABSTRACT_WRITE_BATCH = 25


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)


def _openalex_work_id(raw: str) -> str:
    return normalize_openalex_work_id(str(raw or "").strip()).strip()


def openalex_lookup_key(raw: str) -> str:
    work_id = _openalex_work_id(raw)
    return f"openalex:{work_id.lower()}" if work_id else ""


def _s2_lookup_key_for_values(semantic_scholar_id: str, doi: str) -> str:
    s2_id = str(semantic_scholar_id or "").strip().lower()
    doi_value = str(doi or "").strip().lower()
    return f"{s2_id}|{doi_value}"


def _crossref_lookup_key(raw_doi: str) -> str:
    doi = normalize_doi(str(raw_doi or "")) or str(raw_doi or "").strip()
    return f"crossref:{doi.lower()}" if doi else ""


def _due_ids(
    rows: list[sqlite3.Row],
    lookup_key: Callable[[sqlite3.Row], str],
    *,
    limit: int | None,
) -> list[str]:
    """Ids of ``rows`` whose ledger entry is due, capped at ``limit``.

    The stored key is compared here, through the same builder the writer uses,
    because SQL cannot rebuild it: `trim` strips only spaces, `lower` folds only
    ASCII, and neither knows the DOI forms `normalize_doi` strips. A row that
    disagreed was picked again on every run, forever.
    """
    due = [
        str(row["id"])
        for row in rows
        if row["ledger_due"] or row["stored_key"] != lookup_key(row)
    ]
    return due if limit is None else due[: max(1, int(limit))]


def _ensure_enrichment_status_table(conn: sqlite3.Connection) -> None:
    conn.execute(
        """CREATE TABLE IF NOT EXISTS paper_enrichment_status (
            paper_id TEXT NOT NULL REFERENCES papers(id) ON DELETE CASCADE,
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
            PRIMARY KEY (paper_id, source, purpose)
        )"""
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_paper_enrichment_status_lookup "
        "ON paper_enrichment_status(source, purpose, lookup_key, fields_key, status)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_paper_enrichment_status_retry "
        "ON paper_enrichment_status(source, purpose, status, next_retry_at)"
    )


def _openalex_lookup_expr() -> str:
    return (
        "'openalex:' || lower(trim(CASE "
        "WHEN lower(trim(p.openalex_id)) LIKE 'https://openalex.org/%' THEN substr(trim(p.openalex_id), 22) "
        "WHEN lower(trim(p.openalex_id)) LIKE 'http://openalex.org/%' THEN substr(trim(p.openalex_id), 21) "
        "WHEN lower(trim(p.openalex_id)) LIKE 'openalex.org/%' THEN substr(trim(p.openalex_id), 14) "
        "ELSE trim(p.openalex_id) END))"
    )


def _missing_metadata_clause() -> str:
    return """
    (
        COALESCE(NULLIF(TRIM(p.doi), ''), '') = ''
        OR COALESCE(NULLIF(TRIM(p.abstract), ''), '') = ''
        OR COALESCE(NULLIF(TRIM(p.url), ''), '') = ''
        OR COALESCE(NULLIF(TRIM(p.publication_date), ''), '') = ''
        OR COALESCE(NULLIF(TRIM(p.authors), ''), '') = ''
        OR COALESCE(NULLIF(TRIM(p.journal), ''), '') = ''
        OR NOT EXISTS (SELECT 1 FROM publication_authors pa WHERE pa.paper_id = p.id)
        OR NOT EXISTS (SELECT 1 FROM publication_topics pt WHERE pt.paper_id = p.id)
        OR NOT EXISTS (SELECT 1 FROM publication_references pr WHERE pr.paper_id = p.id)
    )
    """


# --- "Still needed" per source: ONE owner each -------------------------------
# Each fragment (alias `p`) says whether that source's runner would still do
# work for the paper. The runner's selector AND `reconcile_satisfied_pending`
# read the same fragment, so "a pending row exists" and "the runner will pick
# it" cannot drift apart again (ledger 104 item 4: 788 Crossref rows sat pending
# on papers that already had an abstract, and the drain fired for them forever).


def _abstract_missing_sql() -> str:
    return "COALESCE(NULLIF(TRIM(p.abstract), ''), '') = ''"


def _crossref_need_sql() -> str:
    """Crossref is asked for abstracts only, and only by DOI."""
    return (
        f"({maintained_paper_sql('p')} AND {_abstract_missing_sql()} "
        "AND COALESCE(NULLIF(TRIM(p.doi), ''), '') != '')"
    )


def _abstract_recovery_need_sql() -> str:
    """Landing-page abstract recovery needs a missing abstract and somewhere to look."""
    return f"""({maintained_paper_sql('p')} AND {_abstract_missing_sql()} AND (
        COALESCE(NULLIF(TRIM(p.oa_url), ''), '') != ''
        OR COALESCE(NULLIF(TRIM(p.url), ''), '') != ''
        OR COALESCE(NULLIF(TRIM(p.doi), ''), '') != ''
    ))"""


def _abstract_no_channel_sql() -> str:
    """No source is left to ask for this paper's abstract (alias ``p``, no binds).

    OpenAlex already answered for the paper (its metadata row is settled), and
    there is no DOI (Crossref, S2, Unpaywall), URL or open-access URL (landing
    page) and no S2 id to look it up by. A known state, not a gap a run can fill.
    """
    return f"""(
        COALESCE(NULLIF(TRIM(p.doi), ''), '') = ''
        AND COALESCE(NULLIF(TRIM(p.url), ''), '') = ''
        AND COALESCE(NULLIF(TRIM(p.oa_url), ''), '') = ''
        AND COALESCE(NULLIF(TRIM(p.semantic_scholar_id), ''), '') = ''
        AND EXISTS (
            SELECT 1 FROM paper_enrichment_status oa
            WHERE oa.paper_id = p.id AND oa.source = '{OPENALEX_SOURCE}' AND oa.purpose = '{METADATA_PURPOSE}'
              AND oa.status IN ('enriched', 'unchanged', 'terminal_no_match')
        )
    )"""


def _title_resolution_need_sql() -> str:
    """Title resolution's "still needed": THE identity-unresolved predicate.

    `title_resolution.identity_unresolved_sql` is the one definition Health's
    ``identity.unresolved`` counts too, so the drain queues and works on
    exactly what Health reports (118 ingest defect #3).
    """
    from alma.services.title_resolution import identity_unresolved_sql

    return identity_unresolved_sql("p")


def queued_metadata_exists_sql(alias: str = "p") -> str:
    """EXISTS predicate: this paper has an OpenAlex-metadata enrichment-ledger row
    that is ENQUEUED but NEVER attempted (status pending/queued, attempts=0).

    Such a paper's whole gap (missing identity, missing fields, missing vector) is
    background work-in-progress the pipeline simply hasn't reached yet — not a
    defect. Every enrichment-serviced Health dimension counts this subset as
    `queued` (41.3), so a freshly-onboarded corpus reads "N queued — runs when
    idle" instead of red. Shared here so the identity / metadata / S2 / local
    counts all agree on what "queued" means. ``alias`` is the papers-table alias.
    """
    return f"""EXISTS (
        SELECT 1 FROM paper_enrichment_status es
        WHERE es.paper_id = {alias}.id
          AND es.source = '{OPENALEX_SOURCE}'
          AND es.purpose = '{METADATA_PURPOSE}'
          AND COALESCE(es.status, '') IN ('pending', 'queued')
          AND COALESCE(es.attempts, 0) = 0
    )"""


def s2_retry_clock_sql(alias: str = "p") -> str:
    """EXISTS predicate: Semantic Scholar did not answer for this paper and its
    retry clock is still running (`s2_vectors.defer_s2_vector`).

    Work in progress with a known time, like an enqueued row: Health counts it
    as queued for the S2-vector dimension, not as a gap (118 ingest defect #12).
    """
    return f"""EXISTS (
        SELECT 1 FROM paper_enrichment_status s2es
        WHERE s2es.paper_id = {alias}.id
          AND s2es.source = '{S2_SOURCE}'
          AND s2es.purpose = '{METADATA_PURPOSE}'
          AND s2es.status = '{RETRYABLE_STATUS}'
          AND s2es.next_retry_at > strftime('%Y-%m-%dT%H:%M:%f', 'now')
    )"""


def source_untried_sql(source: str, alias: str = "p") -> str:
    """NOT EXISTS predicate: ``source`` has not tried this paper yet.

    No ``source`` ledger row at all, or only a pending one never attempted
    (status pending/queued, attempts=0). The hydration sweep and its drain
    select such a paper for that source on their own (the abstract-recovery
    and title-resolution selectors take a paper with no row), so its gap is
    work in progress, not a defect. Since a FULL ingest stamps the OpenAlex
    row as fetched (118 row 1), the OpenAlex-only `queued_metadata_exists_sql`
    no longer sees that work: a followed author's 385 works read as 150
    critical missing abstracts and 72 unresolved identities while the follow's
    own sweep still had them in hand (118 row 29, Pi pilot 2026-11-29).
    """
    return f"""NOT EXISTS (
        SELECT 1 FROM paper_enrichment_status utes
        WHERE utes.paper_id = {alias}.id
          AND utes.source = '{source}'
          AND utes.purpose = '{METADATA_PURPOSE}'
          AND NOT (
              COALESCE(utes.status, '') IN ('pending', 'queued')
              AND COALESCE(utes.attempts, 0) = 0
          )
    )"""


def abstract_untried_sql() -> str:
    """A missing abstract whose last channel, abstract recovery, has not tried yet (alias ``p``).

    Recovery (Unpaywall, landing page, preprint twin) runs after OpenAlex,
    Semantic Scholar and Crossref and is the channel whose terminal stamp makes
    the gap a known state (`build_enrichment_status` ``exhausted``). Until it
    has tried, the paper is queued work; once it has, the gap is either
    exhausted or a retry with a clock. Disjoint from the exhausted slice.
    """
    return f"({_abstract_recovery_need_sql()} AND {source_untried_sql(ABSTRACT_RECOVERY_SOURCE)})"


#: The metadata sources whose running retry clock is THE "waiting to retry" set.
#: Title resolution is one: a title search that met a rate limit is stamped
#: with a clock and leaves ``identity.unresolved`` while it runs, so it must
#: show here rather than vanish (118 row 29).
RETRY_CLOCK_SOURCES = (OPENALEX_SOURCE, S2_SOURCE, TITLE_RESOLUTION_SOURCE)
_RETRY_CLOCK_SOURCES_SQL = ", ".join(f"'{source}'" for source in RETRY_CLOCK_SOURCES)


def retry_clock_running_sql(alias: str = "p") -> str:
    """EXISTS predicate: a metadata source (`RETRY_CLOCK_SOURCES`: OpenAlex,
    Semantic Scholar, title resolution) did not answer for this paper and its
    retry clock is still running.

    THE "waiting to retry" set: Health's ``ledger.retry_waiting`` count and its
    drilldown both read it, so a deferred S2 metadata fetch (a 429 on
    ``/paper/batch``) is a visible, queued state with a time, not invisible
    (118 row 18).
    """
    return f"""EXISTS (
        SELECT 1 FROM paper_enrichment_status rwes
        WHERE rwes.paper_id = {alias}.id
          AND rwes.source IN ({_RETRY_CLOCK_SOURCES_SQL})
          AND rwes.purpose = '{METADATA_PURPOSE}'
          AND rwes.status = '{RETRYABLE_STATUS}'
          AND rwes.next_retry_at > strftime('%Y-%m-%dT%H:%M:%f', 'now')
    )"""


def retry_clock_next_sql(alias: str = "p") -> str:
    """Scalar subquery: the earliest running retry clock of this paper (the
    rows :func:`retry_clock_running_sql` matches)."""
    return f"""(
        SELECT MIN(rwes.next_retry_at) FROM paper_enrichment_status rwes
        WHERE rwes.paper_id = {alias}.id
          AND rwes.source IN ({_RETRY_CLOCK_SOURCES_SQL})
          AND rwes.purpose = '{METADATA_PURPOSE}'
          AND rwes.status = '{RETRYABLE_STATUS}'
          AND rwes.next_retry_at > strftime('%Y-%m-%dT%H:%M:%f', 'now')
    )"""


def _eligible_status_clause(force: bool) -> str:
    if force:
        return "1 = 1"
    lookup_expr = _openalex_lookup_expr()
    # `unchanged` is treated like `retryable_error` for retry timing:
    # the row only returns to the candidate pool once `next_retry_at`
    # has elapsed. A NULL `next_retry_at` on an `unchanged` row is
    # legacy state from before the cooldown was added — also eligible.
    return f"""
    (
        es.paper_id IS NULL
        OR COALESCE(es.lookup_key, '') != {lookup_expr}
        OR COALESCE(es.fields_key, '') != ?
        OR COALESCE(es.status, '') IN ('pending', 'queued')
        OR (
            es.status IN ('{RETRYABLE_STATUS}', 'unchanged')
            AND (es.next_retry_at IS NULL OR es.next_retry_at <= ?)
        )
        OR COALESCE(es.status, '') NOT IN (
            'enriched', 'unchanged', 'terminal_no_match', '{RETRYABLE_STATUS}', 'pending', 'queued'
        )
    )
    """


# Hydration stops at the paper, never its parts. A version or component is inert
# by contract: it is not shown, counted or ranked, so fetching metadata for it
# spends provider calls on a row nobody reads — and every attempt writes a
# `paper_enrichment_status` row, which the group ledger then reports as "a child
# carrying sidecar state". Reconcile purged those, the next sweep re-created
# them, and the pair looped forever (observed on a live corpus, 2026-09-20).
# `canonical_paper_filter` only excludes dedup twins; components need the full
# standalone gate, and LIGHT papers have no upkeep (ledger 106 step 1b):
# `maintained_paper_sql` is both.
def _select_openalex_candidates(
    conn: sqlite3.Connection,
    *,
    limit: int | None,
    force: bool = False,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
) -> list[sqlite3.Row]:
    _ensure_enrichment_status_table(conn)
    lookup_expr = _openalex_lookup_expr()
    params: list[Any] = [OPENALEX_SOURCE, METADATA_PURPOSE]
    status_clause = _eligible_status_clause(force)
    target_ids = normalize_id_list(target_paper_ids)
    target_clause = ""
    if target_ids:
        target_clause = f"AND p.id IN ({','.join('?' for _ in target_ids)})"
        params.extend(target_ids)
    if not force:
        params.extend([OPENALEX_WORKS_FIELDS_KEY, _utcnow_iso()])
    limit_clause = ""
    if limit is not None:
        params.append(max(1, int(limit)))
        limit_clause = "LIMIT ?"
    return conn.execute(
        f"""
        SELECT
            p.id,
            p.title,
            p.openalex_id,
            {lookup_expr} AS lookup_key,
            es.status AS enrichment_status,
            es.lookup_key AS previous_lookup_key,
            es.fields_key AS previous_fields_key,
            es.next_retry_at
        FROM papers p
        LEFT JOIN paper_enrichment_status es
          ON es.paper_id = p.id
         AND es.source = ?
         AND es.purpose = ?
        WHERE COALESCE(NULLIF(TRIM(p.openalex_id), ''), '') != ''
          AND {maintained_paper_sql('p')}
          {target_clause}
          AND (
              ({_missing_metadata_clause()} AND {status_clause})
              -- A stored author list marked cut is re-asked when its clock is
              -- due, even with every metadata field present (audit M1).
              OR {authorships_due_sql('p')}
          )
        ORDER BY
            CASE WHEN es.status = '{RETRYABLE_STATUS}' THEN 0 ELSE 1 END,
            COALESCE(p.fetched_at, p.updated_at, p.created_at, '') DESC,
            p.id ASC
        {limit_clause}
        """,
        params,
    ).fetchall()


def _select_s2_candidates(
    conn: sqlite3.Connection,
    *,
    limit: int | None,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
) -> list[sqlite3.Row]:
    """Pick papers eligible for the batched Semantic Scholar phase.

    Eligibility: has DOI or `semantic_scholar_id`, isn't a canonical
    duplicate, and the S2 ledger row is missing, stale for a changed
    lookup, pending, or past its retry clock. The phase exists because
    S2 carries fields OpenAlex doesn't — `tldr`,
    `influentialCitationCount` — that the Discovery ranker and
    PaperCard surfaces actively consume.
    """
    _ensure_enrichment_status_table(conn)
    params: list[Any] = [S2_SOURCE, METADATA_PURPOSE]
    target_ids = normalize_id_list(target_paper_ids)
    target_clause = ""
    if target_ids:
        target_clause = f"AND p.id IN ({','.join('?' for _ in target_ids)})"
        params.extend(target_ids)
    params.append(_utcnow_iso())
    # Order of work (owner): Library, reading list and rated papers, then the
    # Feed's window, then the rest (`work_priority`). S2 refuses about half of
    # the requests, so what is asked first is what is answered first.
    from alma.services.work_priority import paper_priority_tier_sql, priority_tier_params

    params.extend(priority_tier_params())
    limit_clause = ""
    if limit is not None:
        params.append(max(1, int(limit)))
        limit_clause = "LIMIT ?"
    # The one S2 rule (`s2_dispatch`): which papers S2 can be asked about, and
    # which of them are due for metadata now.
    from alma.services.s2_dispatch import s2_channel_sql, s2_metadata_due_sql

    return conn.execute(
        f"""
        SELECT
            p.id,
            p.title,
            p.doi,
            p.semantic_scholar_id,
            p.pmid,
            p.pmcid,
            p.mag_id,
            p.abstract,
            es.status AS s2_status
        FROM papers p
        LEFT JOIN paper_enrichment_status es
          ON es.paper_id = p.id
         AND es.source = ?
         AND es.purpose = ?
        WHERE {maintained_paper_sql('p')}
          {target_clause}
          AND {s2_channel_sql('p')}
          AND {s2_metadata_due_sql('es', 'p')}
        ORDER BY
            {paper_priority_tier_sql('p')},
            CASE WHEN COALESCE(NULLIF(TRIM(p.tldr), ''), '') = '' THEN 0 ELSE 1 END,
            CASE WHEN COALESCE(NULLIF(TRIM(p.abstract), ''), '') = '' THEN 0 ELSE 1 END,
            COALESCE(p.fetched_at, p.updated_at, p.created_at, '') DESC,
            p.id ASC
        {limit_clause}
        """,
        params,
    ).fetchall()


def count_corpus_metadata_candidates(conn: sqlite3.Connection) -> int:
    """Distinct papers eligible in ANY corpus-metadata phase (42.3).

    OpenAlex, S2-metadata, Crossref-abstract, and abstract-recovery each have
    INDEPENDENT eligibility — an insert hook can leave an S2/Crossref/recovery
    row pending while the OpenAlex row is already ``enriched``. The maintenance
    op's pending / noop-gate must count the UNION; using OpenAlex ``eligible_now``
    alone made "Rehydrate metadata" noop while thousands of S2/Crossref/recovery
    candidates waited (measured: OpenAlex 0 · S2 2,851 · Crossref 12 · recovery
    1,054). Reuses the SAME selectors the runner uses (Phase 0's included) — no new SQL.
    """
    ids: set[str] = set()
    for row in _select_openalex_candidates(conn, limit=None):
        ids.add(str(row["id"]))
    for row in _select_s2_candidates(conn, limit=None):
        ids.add(str(row["id"]))
    ids.update(str(i) for i in _select_crossref_abstract_candidates(conn, limit=None))
    ids.update(str(i) for i in _select_abstract_recovery_candidates(conn, limit=None))
    # Phase 0: a paper whose identity is unresolved is work for the drain even
    # when no ingest path ever enqueued it (118 ingest defect #3).
    ids.update(str(row["id"]) for row in _select_title_resolution_candidates(conn, limit=None))
    return len(ids)


def _candidate_count(conn: sqlite3.Connection) -> int:
    lookup_expr = _openalex_lookup_expr()
    row = conn.execute(
        f"""
        SELECT COUNT(*) AS c
        FROM papers p
        LEFT JOIN paper_enrichment_status es
          ON es.paper_id = p.id
         AND es.source = ?
         AND es.purpose = ?
        WHERE COALESCE(NULLIF(TRIM(p.openalex_id), ''), '') != ''
          AND {maintained_paper_sql('p')}
          AND ((
              {_missing_metadata_clause()}
              AND (
                  es.paper_id IS NULL
                  OR COALESCE(es.lookup_key, '') != {lookup_expr}
                  OR COALESCE(es.fields_key, '') != ?
                  OR COALESCE(es.status, '') IN ('pending', 'queued')
                  OR (
                      es.status IN ('{RETRYABLE_STATUS}', 'unchanged')
                      AND (es.next_retry_at IS NULL OR es.next_retry_at <= ?)
                  )
                  OR COALESCE(es.status, '') NOT IN (
                      'enriched', 'unchanged', 'terminal_no_match', '{RETRYABLE_STATUS}', 'pending', 'queued'
                  )
              )
          ) OR {authorships_due_sql('p')})
        """,
        (OPENALEX_SOURCE, METADATA_PURPOSE, OPENALEX_WORKS_FIELDS_KEY, _utcnow_iso()),
    ).fetchone()
    return int(row["c"] or 0) if row else 0


def _upsert_enrichment_status(
    conn: sqlite3.Connection,
    *,
    paper_id: str,
    lookup_key: str,
    status: str,
    reason: str = "",
    fields_filled: list[str] | None = None,
    retry_after: timedelta | None = None,
) -> None:
    now = _utcnow()
    next_retry_at = (now + retry_after).isoformat() if retry_after else None
    conn.execute(
        """
        INSERT INTO paper_enrichment_status (
            paper_id, source, purpose, lookup_key, fields_key, status, reason,
            fields_requested_json, fields_filled_json, attempts,
            last_attempt_at, next_retry_at, updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?)
        ON CONFLICT(paper_id, source, purpose) DO UPDATE SET
            lookup_key = excluded.lookup_key,
            fields_key = excluded.fields_key,
            status = excluded.status,
            reason = excluded.reason,
            fields_requested_json = excluded.fields_requested_json,
            fields_filled_json = excluded.fields_filled_json,
            attempts = CASE
                WHEN paper_enrichment_status.lookup_key = excluded.lookup_key
                 AND paper_enrichment_status.fields_key = excluded.fields_key
                THEN paper_enrichment_status.attempts + 1
                ELSE 1
            END,
            last_attempt_at = excluded.last_attempt_at,
            next_retry_at = excluded.next_retry_at,
            updated_at = excluded.updated_at
        """,
        (
            paper_id,
            OPENALEX_SOURCE,
            METADATA_PURPOSE,
            lookup_key,
            OPENALEX_WORKS_FIELDS_KEY,
            status,
            reason,
            _json(OPENALEX_WORKS_FIELDS),
            _json(fields_filled or []),
            now.isoformat(),
            next_retry_at,
            now.isoformat(),
        ),
    )


def _fetch_openalex_chunk(chunk_ids: list[str]) -> tuple[dict[str, dict], dict[str, str], int]:
    """Fetch one OpenAlex-ID chunk.

    Returns `(works_by_id, retryable_errors_by_id, remote_calls)`.
    A whole-chunk network/API failure marks every requested paper
    retryable; a 200 with missing IDs is treated by the caller as a
    terminal no-match.
    """
    clean_ids = []
    seen: set[str] = set()
    for raw in chunk_ids:
        work_id = _openalex_work_id(raw)
        key = work_id.lower()
        if not work_id or key in seen:
            continue
        seen.add(key)
        clean_ids.append(work_id)
    if not clean_ids:
        return {}, {}, 0

    client = get_client()

    def _request(ids: list[str]) -> tuple[dict[str, dict], dict[str, str], int]:
        pipe_filter = "openalex_id:" + "|".join(f"https://openalex.org/{wid}" for wid in ids)
        try:
            resp = client.get(
                "/works",
                params={
                    "filter": pipe_filter,
                    "per-page": len(ids),
                    "select": _WORKS_SELECT_FIELDS,
                },
                timeout=30,
            )
        except Exception as exc:
            return {}, {wid: str(exc) for wid in ids}, 1

        if resp.status_code == 200:
            out: dict[str, dict] = {}
            # Listed author lists stop at 100; each capped one is completed here
            # by a single-work fetch (network phase). The merge stores a
            # completed list in place of a list marked cut and closes the mark;
            # a failed completion keeps the mark and moves its retry clock
            # (`core.paper_field_state`). A list stored cut WITHOUT the mark is
            # not repaired here: the merge fills authorships only when none are
            # stored.
            for work in complete_capped_authorships((resp.json() or {}).get("results") or []):
                work_id = _openalex_work_id(str(work.get("id") or ""))
                if work_id:
                    out[work_id.lower()] = work
            return out, {}, 1
        if resp.status_code in {400, 414} and len(ids) > 1:
            midpoint = max(1, len(ids) // 2)
            left, left_errors, left_calls = _request(ids[:midpoint])
            right, right_errors, right_calls = _request(ids[midpoint:])
            left.update(right)
            left_errors.update(right_errors)
            return left, left_errors, left_calls + right_calls
        return {}, {wid: f"OpenAlex returned HTTP {resp.status_code}" for wid in ids}, 1

    return _request(clean_ids)


def papers_the_s2_sweep_will_ask(
    conn: sqlite3.Connection, paper_ids: list[str] | tuple[str, ...] | set[str]
) -> set[str]:
    """Of ``paper_ids``, those the sweep's Semantic Scholar phase will ask.

    The sweep's own candidate rule answers (`_select_s2_candidates`), so a
    caller cannot drift from it. That one S2 call carries the paper's vector
    with its metadata: a caller about to schedule the sweep for these papers
    must not ask S2 for their vector itself (118 defect 39: every new paper of
    a followed author was sent to S2 twice).
    """
    ids = [str(pid).strip() for pid in paper_ids if str(pid or "").strip()]
    if not ids:
        return set()
    return {str(row["id"]) for row in _select_s2_candidates(conn, limit=None, target_paper_ids=ids)}


def _run_s2_batched_phase(
    conn: sqlite3.Connection,
    *,
    limit: int | None,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
    job_id: str,
    set_job_status: Callable[..., None],
    add_job_log: Callable[..., None],
    is_cancellation_requested: Callable[[str], bool],
    base_processed: int,
    base_total: int,
    deferred: dict[str, timedelta] | None = None,
) -> Counter[str]:
    """Phase 1.5 — batched Semantic Scholar pass.

    Runs after the OpenAlex Phase 1 batched loop. For every paper with
    DOI or `semantic_scholar_id` whose S2 ledger row isn't already
    `enriched`/`terminal_no_match`, calls `fetch_papers_batch` in
    chunks of 100 and applies fill-only metadata via `_apply_s2_paper`
    (which also persists `tldr` + `influential_citation_count`).
    Writes an S2 ledger row per paper so reruns skip covered work.

    A paper S2 did not answer for (a 429, a 5xx, a transport error) is deferred
    through the vector owner (`s2_vectors.defer_s2_vector`): the same call
    carries its metadata and its vector, so it gets the same clock
    (`retry_policy.source_error_retry`; S2's rate-limit window after a 429). Its id and clock go
    into ``deferred`` (first deferrals only) so the run can book the retry
    (`s2_vectors.schedule_vector_retry`) once it has finished (118 row 18).
    """
    from alma.application.author_backfill import take_centroid_refresh_counts
    from alma.discovery.semantic_scholar import SemanticScholarBatchError
    from alma.services.s2_vectors import (
        _fetch_lookup_ids_resilient,
        _lookup_ids_for_row,
        _lookup_key_for_row,
        defer_s2_vector,
        max_vector_chunk_papers,
        store_s2_no_match,
    )

    summary: Counter[str] = Counter()
    rows = _select_s2_candidates(conn, limit=limit, target_paper_ids=target_paper_ids)
    summary["candidates"] = len(rows)
    if not rows:
        return summary

    add_job_log(
        job_id,
        f"Phase 1.5: batched Semantic Scholar fill for {len(rows)} paper(s)",
        step="s2_phase_prepare",
        data={"papers": len(rows)},
    )

    paper_lookup_ids: dict[str, list[str]] = {
        str(row["id"]): _lookup_ids_for_row(row) for row in rows
    }

    # Papers per S2 `/paper/batch` call come from the transport's own plan
    # (`plan_paper_batch`: the id cap at 2 lookup ids per paper AND the response
    # byte cap with the vector in the projection), the same chunk the vector job
    # uses, so one call per chunk carries metadata and vector together.
    chunk_size = max_vector_chunk_papers()
    processed = 0
    for start in range(0, len(rows), chunk_size):
        if is_cancellation_requested(job_id):
            break
        chunk_rows = rows[start:start + chunk_size]
        lookup_ids: list[str] = []
        for row in chunk_rows:
            lookup_ids.extend(paper_lookup_ids.get(str(row["id"]), []))
        lookup_ids = list(dict.fromkeys(lookup_ids))
        fetched, terminal_lookup_errors, retryable_lookup_errors, provider_stopped = _fetch_lookup_ids_resilient(
            lookup_ids,
            job_id=job_id,
            add_job_log=add_job_log,
            batch_label=f"s2_metadata:{start}",
        )

        # `fetched` is keyed by the id that was ASKED. An answer belongs to the
        # paper that asked for it, whatever `paperId` or DOI S2 returns: S2
        # answers a merged paper's old id under its new one, and often returns
        # no DOI at all (ledger 120 step 3).
        summary["remote_calls"] += 1 if lookup_ids else 0

        # Network I/O for this chunk is done (_fetch_lookup_ids_resilient
        # above) — the per-row writes below are local-only, so the whole
        # window rides one writer-gated IMMEDIATE transaction (commit on
        # exit). Job-status calls stay OUTSIDE the section: they write
        # through a separate connection and would contend with our lock.
        take_centroid_refresh_counts()  # count only this section's refresh
        with write_section(conn, label="corpus_rehydrate s2 batch"):
            for row in chunk_rows:
                paper_id = str(row["id"])
                lookup_key = _lookup_key_for_row(row)
                # The request ran outside any write. A paper whose ids changed
                # meanwhile (an edit, a merge, a resolution) is another question
                # now: nothing is written for the old ids, and the next run asks
                # with the new ones (no ledger row for them yet).
                current = conn.execute(
                    "SELECT semantic_scholar_id, doi FROM papers WHERE id = ?", (paper_id,)
                ).fetchone()
                if current is None or _lookup_key_for_row(current) != lookup_key:
                    summary["identity_changed"] += 1
                    processed += 1
                    continue
                row_lookup_ids = paper_lookup_ids.get(paper_id, [])
                paper = next((fetched[item] for item in row_lookup_ids if item in fetched), None)
                if paper is None:
                    retry_errors = [
                        retryable_lookup_errors[item]
                        for item in row_lookup_ids
                        if item in retryable_lookup_errors
                    ]
                    if retry_errors:
                        # A rate limit on any of the paper's lookup ids gives the
                        # short clock: S2 said "slow down", not "broken".
                        retry_error = next(
                            (err for err in retry_errors if err.rate_limited), retry_errors[0]
                        )
                        clock = defer_s2_vector(
                            conn, row=row, lookup_ids=row_lookup_ids, exc=retry_error
                        )
                        # Only a FIRST deferral books a retry: a paper that was
                        # already waiting on a clock keeps its new clock for the
                        # background drain, so a sustained rate limit cannot
                        # turn into a booked retry every ten minutes.
                        if str(row["s2_status"] or "") == RETRYABLE_STATUS:
                            summary["deferred_again"] += 1
                        elif deferred is not None:
                            deferred[paper_id] = clock
                        summary["retryable_error"] += 1
                        if retry_error.rate_limited:
                            summary["rate_limited"] += 1
                        processed += 1
                        continue
                    terminal_reason = next(
                        (
                            terminal_lookup_errors.get(item)
                            for item in row_lookup_ids
                            if terminal_lookup_errors.get(item)
                        ),
                        "",
                    )
                    write_ledger(
                        conn,
                        paper_id=paper_id,
                        source=S2_SOURCE,
                        lookup_key=lookup_key,
                        status="terminal_no_match",
                        reason=terminal_reason or "s2_no_match",
                        fields_filled=[],
                        fields_key=S2_FIELDS_KEY,
                    )
                    # The vector job would ask S2 the same question again.
                    store_s2_no_match(
                        conn,
                        row=row,
                        lookup_ids=row_lookup_ids,
                        reason=f"Semantic Scholar has no paper for this lookup: {terminal_reason or 's2_no_match'}",
                    )
                    summary["terminal_no_match"] += 1
                    processed += 1
                    continue
                try:
                    fields_filled = _apply_s2_paper(
                        conn, paper_id=paper_id, row=row, paper=paper
                    )
                except Exception as exc:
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
                    summary["retryable_error"] += 1
                    processed += 1
                    continue
                # The vector at ingest (ledger 106 step 3b): this answer already
                # carries `embedding.specter_v2`; `_apply_s2_paper` settles the
                # vector, or S2's "no vector", through the vector owner, so the
                # vector job has nothing left to ask S2 for these papers.

                if fields_filled:
                    status_value = "enriched"
                    reason = f"filled:{len(fields_filled)}"
                    summary["enriched"] += 1
                    retry = None
                    for field in fields_filled:
                        summary[f"field.{field}"] += 1
                else:
                    status_value = "unchanged"
                    reason = "no_local_improvements"
                    summary["unchanged"] += 1
                    retry = UNCHANGED_RETRY_AFTER
                write_ledger(
                    conn,
                    paper_id=paper_id,
                    source=S2_SOURCE,
                    lookup_key=lookup_key,
                    status=status_value,
                    reason=reason,
                    fields_filled=fields_filled,
                    fields_key=S2_FIELDS_KEY,
                    retry_after=retry,
                )
                processed += 1

        # Co-author centroids of the stored vectors refreshed when the section
        # committed, through the vector owner's hook
        # (`author_backfill.refresh_centroids_after_write`, which logs on this job).
        summary.update(take_centroid_refresh_counts())
        set_job_status(
            job_id,
            status="running",
            processed=base_processed,
            total=base_total,
            message=(
                f"Phase 1.5 (S2 batched): {processed}/{len(rows)} paper(s), "
                f"enriched={int(summary['enriched'])} unchanged={int(summary['unchanged'])} "
                f"no_match={int(summary['terminal_no_match'])}"
            ),
        )
        if provider_stopped:
            # S2 refused the request itself (the key, or a field): the job log
            # says why, once. The next chunk would be refused too, so the papers
            # not sent yet get the same clock without a request.
            summary["provider_stopped"] = 1
            unsent = rows[start + chunk_size:]
            refusal = SemanticScholarBatchError(
                f"not sent: Semantic Scholar refused the request ({provider_stopped})"
            )
            for at in range(0, len(unsent), chunk_size):
                with write_section(conn, label="corpus_rehydrate s2 stop"):
                    for row in unsent[at:at + chunk_size]:
                        current = conn.execute(
                            "SELECT semantic_scholar_id, doi FROM papers WHERE id = ?", (str(row["id"]),)
                        ).fetchone()
                        if current is None or _lookup_key_for_row(current) != _lookup_key_for_row(row):
                            continue
                        defer_s2_vector(
                            conn, row=row, lookup_ids=paper_lookup_ids.get(str(row["id"]), []), exc=refusal
                        )
                        summary["deferred_unsent"] += 1
                        summary["retryable_error"] += 1
            break

    add_job_log(
        job_id,
        "Phase 1.5 batched S2 complete",
        step="s2_phase_done",
        data=dict(summary),
    )
    return summary


def _book_s2_deferral_retry(
    job_id: str,
    deferred: dict[str, timedelta],
    *,
    add_job_log: Callable[..., None],
) -> str | None:
    """Book the retry of the papers this run's S2 phase deferred (118 row 18).

    Their ledger rows carry the clock (`s2_vectors.defer_s2_vector`); without a
    booked run only the unattended drain would ever look at them again. One
    targeted sweep under this job (`s2_vectors.schedule_vector_retry`, the route
    the vector deferral uses), when the longest clock is due. ``deferred`` holds
    first deferrals only (`_run_s2_batched_phase`). Call it after the job's own
    status is final, so the retry is not coalesced into this still-active job.
    """
    from alma.services.s2_vectors import schedule_vector_retry

    paper_ids = sorted(deferred)
    clock = max(deferred.values())
    try:
        retry_job = schedule_vector_retry(paper_ids, retry_after=clock, parent_job_id=job_id)
    except Exception as exc:  # the deferrals are durable; the drain still finds them
        logger.warning("S2 deferral retry not booked for %s: %s", job_id, exc)
        retry_job = None
    add_job_log(
        job_id,
        f"Semantic Scholar deferred {len(paper_ids)} paper(s); retry "
        + (
            f"{retry_job} booked in {int(clock.total_seconds() // 60)} min"
            if retry_job
            else "not booked (the hydration drain retries them)"
        ),
        level="WARNING" if not retry_job else "INFO",
        step="s2_deferred",
        data={
            "paper_ids": paper_ids,
            "retry_after_seconds": int(clock.total_seconds()),
            "retry_job_id": retry_job,
        },
    )
    return retry_job


def _select_crossref_abstract_candidates(
    conn: sqlite3.Connection,
    *,
    limit: int | None,
    seed_paper_ids: list[str] | None = None,
) -> list[str]:
    """Pick DOI papers that still need Crossref abstract fallback.

    This selector is intentionally independent of the OpenAlex phase.
    Insert hooks may create pending Crossref ledger rows even when the
    OpenAlex row is already ``enriched``; those papers must not be
    stranded just because there are zero OpenAlex candidates.
    """

    _ensure_enrichment_status_table(conn)
    params: list[Any] = [_utcnow_iso(), CROSSREF_SOURCE, METADATA_PURPOSE]
    seed_clause = ""
    if seed_paper_ids:
        unique = list(dict.fromkeys(str(pid) for pid in seed_paper_ids if str(pid).strip()))
        if unique:
            placeholders = ",".join("?" for _ in unique)
            seed_clause = f"AND p.id IN ({placeholders})"
            params.extend(unique)
    rows = conn.execute(
        f"""
        SELECT
            p.id,
            p.doi,
            es.lookup_key AS stored_key,
            (
                es.paper_id IS NULL
                OR COALESCE(es.fields_key, '') != 'crossref_v1'
                OR COALESCE(es.status, '') IN ('pending', 'queued')
                OR (
                    es.status IN ('{RETRYABLE_STATUS}', 'unchanged')
                    AND (es.next_retry_at IS NULL OR es.next_retry_at <= ?)
                )
                OR COALESCE(es.status, '') NOT IN (
                    'enriched', 'unchanged', 'terminal_no_match', '{RETRYABLE_STATUS}', 'pending', 'queued'
                )
            ) AS ledger_due
        FROM papers p
        LEFT JOIN paper_enrichment_status es
          ON es.paper_id = p.id
         AND es.source = ?
         AND es.purpose = ?
        WHERE {_crossref_need_sql()}
          {seed_clause}
        ORDER BY COALESCE(p.fetched_at, p.updated_at, p.created_at, '') DESC, p.id ASC
        """,
        params,
    ).fetchall()
    return _due_ids(rows, lambda row: _crossref_lookup_key(row["doi"]), limit=limit)


def _run_crossref_abstract_phase(
    conn: sqlite3.Connection,
    *,
    paper_ids: list[str],
    job_id: str,
    set_job_status: Callable[..., None],
    add_job_log: Callable[..., None],
    is_cancellation_requested: Callable[[str], bool],
    base_processed: int,
    base_total: int,
) -> Counter[str]:
    """Phase 2 — batched Crossref abstract fallback."""

    fallback_summary: Counter[str] = Counter()
    paper_ids = list(dict.fromkeys(pid for pid in paper_ids if pid))
    if not paper_ids:
        return fallback_summary

    from alma.core.utils import normalize_doi as _normalize_doi
    from alma.discovery.crossref import fetch_works_by_dois

    paper_to_doi: dict[str, str] = {}
    for pid in paper_ids:
        row_doi = conn.execute("SELECT doi FROM papers WHERE id = ?", (pid,)).fetchone()
        if row_doi is None:
            continue
        norm = _normalize_doi(str(row_doi["doi"] or ""))
        if norm:
            paper_to_doi[pid] = norm

    unique_dois = list({norm for norm in paper_to_doi.values()})
    add_job_log(
        job_id,
        "Phase 2: Crossref abstract fallback (batched)",
        step="fallback_prepare",
        data={
            "papers": len(paper_ids),
            "unique_dois": len(unique_dois),
            "expected_http_calls": (len(unique_dois) + 49) // 50,
        },
    )
    batch = fetch_works_by_dois(unique_dois, batch_size=50)
    if batch.failed:
        add_job_log(
            job_id,
            f"Crossref could not answer for {len(batch.failed)} DOI(s); those papers are deferred for retry",
            level="ERROR",
            step="fallback_error",
            data={"causes": sorted(set(batch.failed.values()))[:5]},
        )

    applied = 0
    seen = 0
    datacite_candidates: list[str] = []
    chunk_size = 50
    for chunk_start in range(0, len(paper_ids), chunk_size):
        if is_cancellation_requested(job_id):
            break
        chunk = paper_ids[chunk_start:chunk_start + chunk_size]
        # All Crossref I/O happened in the single batched fetch above —
        # this window is local-only, one writer-gated IMMEDIATE transaction
        # per chunk (commit on exit). Job-status calls stay OUTSIDE the
        # section: they write through a separate connection and would
        # contend with our held write lock.
        with write_section(conn, label="corpus_rehydrate crossref batch"):
            for pid in chunk:
                seen += 1
                doi = paper_to_doi.get(pid)
                if not doi:
                    fallback_summary["skipped_no_doi"] += 1
                    continue
                cand = batch.works.get(doi.lower())
                lookup_key = _crossref_lookup_key(doi)
                failure = batch.failed.get(doi.lower())
                if failure:
                    # Provider failure is not evidence that the DOI is absent:
                    # back off and try again instead of lying terminal or
                    # hot-looping.
                    write_ledger(
                        conn,
                        paper_id=pid,
                        source=CROSSREF_SOURCE,
                        lookup_key=lookup_key,
                        status=RETRYABLE_STATUS,
                        reason=f"crossref_batch_failed:{failure}",
                        fields_filled=[],
                        fields_key="crossref_v1",
                        retry_after=TRANSIENT_RETRY_AFTER,
                    )
                    fallback_summary["retryable_error"] += 1
                    continue
                if cand is None:
                    write_ledger(
                        conn,
                        paper_id=pid,
                        source=CROSSREF_SOURCE,
                        lookup_key=lookup_key,
                        status="terminal_no_match",
                        reason="crossref_doi_not_found",
                        fields_filled=[],
                        fields_key="crossref_v1",
                    )
                    fallback_summary["terminal_no_match"] += 1
                    # Not in Crossref is where DataCite lives: datasets, software
                    # and supplements are registered there, and they are exactly
                    # the rows that carry a "supplement to <article>" relation.
                    datacite_candidates.append(pid)
                    continue
                try:
                    fields_filled = _apply_crossref_candidate(
                        conn, paper_id=pid, candidate=cand
                    )
                except Exception as exc:
                    logger.warning("Phase 2 apply failed for %s: %s", pid, exc)
                    write_ledger(
                        conn,
                        paper_id=pid,
                        source=CROSSREF_SOURCE,
                        lookup_key=lookup_key,
                        status=RETRYABLE_STATUS,
                        reason=str(exc),
                        fields_filled=[],
                        fields_key="crossref_v1",
                        retry_after=TRANSIENT_RETRY_AFTER,
                    )
                    fallback_summary["retryable_error"] += 1
                    continue
                applied += 1
                fallback_summary["attempted"] += 1
                if fields_filled:
                    status_value = "enriched"
                    reason = f"filled:{len(fields_filled)}"
                    retry: timedelta | None = None
                    fallback_summary["enriched"] += 1
                    fallback_summary["source.crossref"] += 1
                else:
                    status_value = "unchanged"
                    reason = "no_local_improvements"
                    retry = UNCHANGED_RETRY_AFTER
                write_ledger(
                    conn,
                    paper_id=pid,
                    source=CROSSREF_SOURCE,
                    lookup_key=lookup_key,
                    status=status_value,
                    reason=reason,
                    fields_filled=fields_filled,
                    fields_key="crossref_v1",
                    retry_after=retry,
                )
                if "abstract" in (fields_filled or []):
                    fallback_summary["abstract_filled"] += 1
        set_job_status(
            job_id,
            status="running",
            processed=base_processed,
            total=base_total,
            message=(
                f"Cross-source fallback: {seen}/{len(paper_ids)} applied, "
                f"{int(fallback_summary['abstract_filled'])} abstracts filled"
            ),
        )
    _link_datacite_components(
        conn,
        paper_ids=datacite_candidates,
        paper_to_doi=paper_to_doi,
        job_id=job_id,
        add_job_log=add_job_log,
        summary=fallback_summary,
    )
    add_job_log(
        job_id,
        "Phase 2 cross-source fallback complete",
        step="fallback_done",
        data={**dict(fallback_summary), "applied": applied},
    )
    return fallback_summary


# Page metas that carry an abstract, most specific first (page order decides
# among them, as before).
_ABSTRACT_META_NAMES = (
    "citation_abstract",
    "dc.description",
    "dcterms.description",
    "description",
    "og:description",
)
#: How many DataCite lookups one sweep makes. Each is a single request for a DOI
#: Crossref does not have, so the tail is naturally small; the cap keeps a corpus
#: full of dataset DOIs from turning one sweep into thousands of calls.
_DATACITE_LOOKUP_LIMIT = 50


def _unasked_datacite_dois(conn: sqlite3.Connection, dois: list[str]) -> list[str]:
    """The DOIs whose DataCite answer we do not already hold.

    One sweep's misses are the next sweep's candidates unless the answer is
    remembered, so the ledger decides what is worth a request: never asked, or
    asked long enough ago that its retry window has passed.
    """
    if not dois:
        return []
    keys = {f"datacite:{doi.lower()}": doi for doi in dois}
    placeholders = ",".join("?" for _ in keys)
    try:
        rows = conn.execute(
            f"""
            SELECT lookup_key, status, next_retry_at
            FROM paper_enrichment_status
            WHERE source = ? AND lookup_key IN ({placeholders})
            """,
            (DATACITE_SOURCE, *keys.keys()),
        ).fetchall()
    except sqlite3.OperationalError:
        return dois
    now = _utcnow_iso()
    settled = {
        str(row["lookup_key"])
        for row in rows
        if str(row["status"] or "") == "enriched"
        or (row["next_retry_at"] and str(row["next_retry_at"]) > now)
    }
    return [doi for key, doi in keys.items() if key not in settled]


def _link_datacite_components(
    conn: sqlite3.Connection,
    *,
    paper_ids: list[str],
    paper_to_doi: dict[str, str],
    job_id: str,
    add_job_log: Callable[..., None],
    summary: Counter[str],
) -> None:
    """Ask DataCite whether a DOI Crossref does not have is a supplement.

    The registry that holds datasets, software and supplements is the one that
    knows they belong to an article. A match flows through the SAME component
    path as the Crossref relation (`_apply_crossref_candidate` →
    `resolve_component`), so "what is a component" stays spelled once.

    Network first, then one short write window: the lookups happen outside the
    writer entirely.
    """
    if not paper_ids:
        return
    from alma.discovery.datacite import fetch_parent_dois

    candidates = list(dict.fromkeys(paper_to_doi[pid] for pid in paper_ids if pid in paper_to_doi))
    if not candidates:
        return
    wanted = _unasked_datacite_dois(conn, candidates)[:_DATACITE_LOOKUP_LIMIT]
    if not wanted:
        return
    add_job_log(
        job_id,
        f"Phase 2: DataCite relation lookup for {len(wanted)} DOI(s) Crossref does not have",
        step="datacite_prepare",
        data={"dois": len(wanted)},
    )
    parents = fetch_parent_dois(wanted)

    linked = 0
    asked = {doi.lower() for doi in wanted}
    with write_section(conn, label="corpus_rehydrate datacite relations"):
        for pid in paper_ids:
            doi = paper_to_doi.get(pid)
            if (doi or "").lower() not in asked:
                continue  # beyond this sweep's cap: it is asked on the next one
            parent = parents.get((doi or "").lower())
            if not parent:
                # Record the miss, or every sweep asks the same registry the
                # same question about the same DOI forever. A registry that
                # does not hold a relation today may hold one later, so this is
                # a dated outcome rather than a terminal one.
                write_ledger(
                    conn,
                    paper_id=pid,
                    source=DATACITE_SOURCE,
                    lookup_key=f"datacite:{(doi or '').lower()}",
                    status="unchanged",
                    reason="no_supplement_relation",
                    fields_filled=[],
                    fields_key="datacite_v1",
                    retry_after=UNCHANGED_RETRY_AFTER,
                )
                summary["datacite_no_relation"] += 1
                continue
            try:
                fields_filled = _apply_crossref_candidate(
                    conn, paper_id=pid, candidate={"doi": doi, "parent_doi": parent}
                )
            except Exception as exc:
                logger.warning("DataCite relation apply failed for %s: %s", pid, exc)
                continue
            if fields_filled:
                linked += 1
            write_ledger(
                conn,
                paper_id=pid,
                source=DATACITE_SOURCE,
                lookup_key=f"datacite:{(doi or '').lower()}",
                status="enriched" if fields_filled else "unchanged",
                reason=f"supplement_to:{parent}" if fields_filled else "relation_not_local",
                fields_filled=fields_filled,
                fields_key="datacite_v1",
                retry_after=None if fields_filled else UNCHANGED_RETRY_AFTER,
            )
    summary["datacite_linked"] += linked
    add_job_log(
        job_id,
        f"Phase 2: DataCite linked {linked} component(s) to their parent paper",
        step="datacite_done",
        data={"looked_up": len(wanted), "linked": linked},
    )



def _clean_recovered_abstract(text: str) -> str:
    return " ".join(html.unescape(str(text or "")).split()).strip()


def _is_usable_recovered_abstract(text: str) -> bool:
    cleaned = _clean_recovered_abstract(text)
    if len(cleaned) < 40:
        return False
    lower = cleaned.lower()
    if lower.startswith(("http://", "https://")):
        return False
    return " " in cleaned


def _extract_abstract_from_html(text: str) -> str:
    """First usable abstract advertised in the page's ``<meta>`` tags."""
    from alma.core.html_meta import meta_values, parse_html

    for content in meta_values(parse_html(text), _ABSTRACT_META_NAMES):
        if _is_usable_recovered_abstract(content):
            return _clean_recovered_abstract(content)
    return ""


# Cap on how much publisher HTML we parse for one meta-tag abstract. Landing
# pages past this are truncated (the <meta> block lives in <head>, always
# within the first chunk) — protects against multi-MB pages from arbitrary
# publisher hosts.
_HTML_ABSTRACT_MAX_BYTES = 2_000_000


def _fetch_html_abstract(url: str) -> str:
    raw_url = str(url or "").strip()
    if not raw_url.lower().startswith(("http://", "https://")):
        return ""
    try:
        from alma.core.http_sources import get_source_http_client

        resp = get_source_http_client("publisher").get(raw_url, timeout=20)
    except Exception as exc:
        logger.debug("abstract recovery HTML fetch failed for %s: %s", raw_url, exc)
        return ""
    if not (200 <= int(resp.status_code) < 400):
        return ""
    content_type = (resp.headers.get("content-type") or "").lower()
    if "pdf" in content_type:
        return ""
    try:
        from alma.core.url_safety import safe_charset

        body = resp.content[:_HTML_ABSTRACT_MAX_BYTES]
        text = body.decode(safe_charset(resp.encoding), errors="replace")
        return _extract_abstract_from_html(text)
    except Exception:
        return ""


def _unpaywall_urls_for_doi(doi: str) -> list[str]:
    """Every URL Unpaywall lists for ``doi`` (landing, url, pdf), best first.

    A projection of the shared adapter; abstract recovery is best-effort, so
    an Unpaywall outage is logged and reads as "no URLs".
    """
    from alma.discovery.unpaywall import fetch_oa_locations

    try:
        locations = fetch_oa_locations(doi)
    except Exception as exc:
        logger.debug("Unpaywall lookup failed for %s: %s", doi, exc)
        return []
    urls: list[str] = []
    for loc in locations:
        for value in (loc.url_for_landing_page, loc.url, loc.url_for_pdf):
            if value and value not in urls:
                urls.append(value)
    return urls


def _select_abstract_recovery_candidates(
    conn: sqlite3.Connection,
    *,
    limit: int | None,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
) -> list[str]:
    _ensure_enrichment_status_table(conn)
    params: list[Any] = [_utcnow_iso(), ABSTRACT_RECOVERY_SOURCE, METADATA_PURPOSE]
    target_ids = normalize_id_list(target_paper_ids)
    target_clause = ""
    if target_ids:
        target_clause = f"AND p.id IN ({','.join('?' for _ in target_ids)})"
        params.extend(target_ids)
    rows = conn.execute(
        f"""
        SELECT
            p.id,
            p.oa_url,
            p.url,
            p.doi,
            p.status,
            p.rating,
            p.reading_status,
            p.publication_date,
            p.year,
            es.lookup_key AS stored_key,
            (
                es.paper_id IS NULL
                OR COALESCE(es.fields_key, '') != 'abstract_recovery_v2'
                OR COALESCE(es.status, '') IN ('pending', 'queued')
                OR (
                    es.status IN ('{RETRYABLE_STATUS}', 'unchanged')
                    AND (es.next_retry_at IS NULL OR es.next_retry_at <= ?)
                )
                OR COALESCE(es.status, '') NOT IN (
                    'enriched', 'unchanged', 'terminal_no_match', '{RETRYABLE_STATUS}', 'pending', 'queued'
                )
            ) AS ledger_due
        FROM papers p
        LEFT JOIN paper_enrichment_status es
          ON es.paper_id = p.id
         AND es.source = ?
         AND es.purpose = ?
        WHERE {_abstract_recovery_need_sql()}
          {target_clause}
        ORDER BY COALESCE(p.fetched_at, p.updated_at, p.created_at, '') DESC, p.id ASC
        """,
        params,
    ).fetchall()
    return _due_ids(rows, _abstract_recovery_lookup_key, limit=limit)


def _run_abstract_recovery_phase(
    conn: sqlite3.Connection,
    *,
    limit: int | None,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
    job_id: str,
    set_job_status: Callable[..., None],
    add_job_log: Callable[..., None],
    is_cancellation_requested: Callable[[str], bool],
    base_processed: int,
    base_total: int,
) -> Counter[str]:
    summary: Counter[str] = Counter()
    paper_ids = _select_abstract_recovery_candidates(
        conn, limit=limit, target_paper_ids=target_paper_ids
    )
    if not paper_ids:
        return summary
    add_job_log(
        job_id,
        "Phase 3: OA / landing-page abstract recovery",
        step="abstract_recovery_prepare",
        data={"papers": len(paper_ids)},
    )

    # Read the candidate rows up front (local reads) so the fetch workers do
    # network ONLY. Skip any that already gained an abstract since selection.
    rows = [
        row
        for pid in paper_ids
        if (row := _read_hydration_row(conn, pid)) is not None and not _abstract_present(row)
    ]
    if not rows:
        add_job_log(
            job_id,
            "Phase 3 abstract recovery complete",
            step="abstract_recovery_done",
            data=dict(summary),
        )
        return summary

    # Decoupled fetch/write: concurrent OA/landing-page probes feed a single
    # batched writer. The `publisher`/`unpaywall` source clients keep the HTTP
    # itself polite (their own concurrency caps), so the win here is the writer
    # being off the network path + batched, not raw parallelism. See tasks/11.
    def _write(batch: list) -> None:
        with write_section(conn, label="abstract recovery batch"):
            for r in batch:
                summary["attempted"] += 1
                if isinstance(r, FetchError):
                    row = r.item
                    write_ledger(
                        conn,
                        paper_id=str(row["id"]),
                        source=ABSTRACT_RECOVERY_SOURCE,
                        lookup_key=_abstract_recovery_lookup_key(row),
                        status=RETRYABLE_STATUS,
                        reason=f"{type(r.error).__name__}: {r.error}",
                        fields_filled=[],
                        fields_key="abstract_recovery_v2",
                        retry_after=TRANSIENT_RETRY_AFTER,
                    )
                    summary["retryable_error"] += 1
                    continue
                status, filled = _apply_abstract_recovery(conn, r)
                summary[status] += 1
                if "abstract" in filled:
                    summary["abstract_filled"] += 1

    def _progress(done: int, total_now: int) -> None:
        set_job_status(
            job_id,
            status="running",
            processed=base_processed,
            total=base_total,
            message=(
                f"Abstract recovery: {done}/{total_now} checked, "
                f"{int(summary['abstract_filled'])} abstracts filled"
            ),
        )

    run_fetch_write_pipeline(
        rows,
        fetch_one=_fetch_abstract_recovery,
        write_batch=_write,
        fetch_workers=_ABSTRACT_FETCH_WORKERS,
        batch_size=_ABSTRACT_WRITE_BATCH,
        is_cancelled=lambda: is_cancellation_requested(job_id),
        on_progress=_progress,
    )
    add_job_log(
        job_id,
        "Phase 3 abstract recovery complete",
        step="abstract_recovery_done",
        data=dict(summary),
    )
    return summary


def build_enrichment_status(conn: sqlite3.Connection) -> dict[str, Any]:
    """Return pure-read corpus enrichment bookkeeping for Settings/API."""
    _ensure_enrichment_status_table(conn)
    status_rows = conn.execute(
        """
        SELECT status, COUNT(*) AS count
        FROM paper_enrichment_status
        WHERE source = ? AND purpose = ?
        GROUP BY status
        ORDER BY status
        """,
        (OPENALEX_SOURCE, METADATA_PURPOSE),
    ).fetchall()
    missing = conn.execute(
        f"""
        SELECT
            COUNT(*) AS total,
            SUM(CASE WHEN COALESCE(NULLIF(TRIM(openalex_id), ''), '') != '' THEN 1 ELSE 0 END) AS with_openalex_id,
            SUM(CASE WHEN COALESCE(NULLIF(TRIM(openalex_id), ''), '') = '' THEN 1 ELSE 0 END) AS without_openalex_id,
            SUM(CASE WHEN COALESCE(NULLIF(TRIM(openalex_id), ''), '') != ''
                      AND COALESCE(NULLIF(TRIM(doi), ''), '') = '' THEN 1 ELSE 0 END) AS missing_doi,
            SUM(CASE WHEN COALESCE(NULLIF(TRIM(openalex_id), ''), '') != ''
                      AND COALESCE(NULLIF(TRIM(abstract), ''), '') = '' THEN 1 ELSE 0 END) AS missing_abstract,
            SUM(CASE WHEN COALESCE(NULLIF(TRIM(openalex_id), ''), '') != ''
                      AND COALESCE(NULLIF(TRIM(url), ''), '') = '' THEN 1 ELSE 0 END) AS missing_url,
            SUM(CASE WHEN COALESCE(NULLIF(TRIM(openalex_id), ''), '') != ''
                      AND COALESCE(NULLIF(TRIM(publication_date), ''), '') = '' THEN 1 ELSE 0 END) AS missing_publication_date,
            SUM(CASE WHEN COALESCE(NULLIF(TRIM(openalex_id), ''), '') != ''
                      AND NOT EXISTS (SELECT 1 FROM publication_authors pa WHERE pa.paper_id = papers.id)
                     THEN 1 ELSE 0 END) AS missing_authorships,
            SUM(CASE WHEN COALESCE(NULLIF(TRIM(openalex_id), ''), '') != ''
                      AND NOT EXISTS (SELECT 1 FROM publication_topics pt WHERE pt.paper_id = papers.id)
                     THEN 1 ELSE 0 END) AS missing_topics,
            SUM(CASE WHEN COALESCE(NULLIF(TRIM(openalex_id), ''), '') != ''
                      AND NOT EXISTS (SELECT 1 FROM publication_references pr WHERE pr.paper_id = papers.id)
                     THEN 1 ELSE 0 END) AS missing_references
        FROM papers
        WHERE {maintained_paper_sql("papers")}
        """
    ).fetchone()
    retry_waiting = conn.execute(
        f"""
        SELECT COUNT(*) AS c
        FROM papers p
        WHERE {maintained_paper_sql("p")}
          AND {retry_clock_running_sql("p")}
        """
    ).fetchone()
    # Per-field EXHAUSTED counts: papers still missing a field whose OpenAlex
    # metadata fetch already COMPLETED (`status='enriched'`) — i.e. the source has
    # no value to give, so no rehydrate run can fill them. This is why the Health
    # "Rehydrate metadata" op can read pending=0 while the missing-* dimensions
    # show thousands: most of that gap is exhausted, not pending. Surfacing it lets
    # each dimension show "N missing · M already tried" and rank severity on the
    # FIXABLE remainder, so the card's pending agrees with its gap. Same field
    # predicates as `missing` above, restricted to already-enriched papers.
    exhausted = conn.execute(
        f"""
        SELECT
            SUM(CASE WHEN COALESCE(NULLIF(TRIM(doi), ''), '') = '' THEN 1 ELSE 0 END) AS doi,
            SUM(CASE WHEN COALESCE(NULLIF(TRIM(abstract), ''), '') = '' THEN 1 ELSE 0 END) AS abstract,
            SUM(CASE WHEN COALESCE(NULLIF(TRIM(url), ''), '') = '' THEN 1 ELSE 0 END) AS url,
            SUM(CASE WHEN COALESCE(NULLIF(TRIM(publication_date), ''), '') = '' THEN 1 ELSE 0 END) AS publication_date,
            SUM(CASE WHEN NOT EXISTS (SELECT 1 FROM publication_authors pa WHERE pa.paper_id = papers.id)
                     THEN 1 ELSE 0 END) AS authorships,
            SUM(CASE WHEN NOT EXISTS (SELECT 1 FROM publication_topics pt WHERE pt.paper_id = papers.id)
                     THEN 1 ELSE 0 END) AS topics
        FROM papers
        WHERE {maintained_paper_sql("papers")}
          AND COALESCE(NULLIF(TRIM(openalex_id), ''), '') != ''
          AND EXISTS (
              SELECT 1 FROM paper_enrichment_status es
              WHERE es.paper_id = papers.id AND es.source = ? AND es.purpose = ?
                AND es.status = 'enriched'
          )
        """,
        (OPENALEX_SOURCE, METADATA_PURPOSE),
    ).fetchone()
    # References EXHAUSTED (42.1): standalone, OpenAlex-identified papers still
    # missing references that carry a TERMINAL references-ledger stamp — OpenAlex
    # reported the work has zero references, so no backfill run can ever fill
    # them. Its own `source='references'` ledger (never colliding with the
    # metadata/S2/crossref ledgers) is the drain signal.
    references_exhausted_row = conn.execute(
        f"""
        SELECT COUNT(*) AS c
        FROM papers p
        WHERE {maintained_paper_sql("p")}
          AND COALESCE(NULLIF(TRIM(p.openalex_id), ''), '') != ''
          AND NOT EXISTS (SELECT 1 FROM publication_references pr WHERE pr.paper_id = p.id)
          AND EXISTS (
              SELECT 1 FROM paper_enrichment_status es
              WHERE es.paper_id = p.id
                AND es.source = 'references' AND es.purpose = ?
                AND es.status IN ('enriched', 'terminal_no_match')
          )
        """,
        (METADATA_PURPOSE,),
    ).fetchone()
    references_exhausted = int((references_exhausted_row["c"] if references_exhausted_row else 0) or 0)
    # Abstract EXHAUSTED consulting ALL channels (42.3): a missing abstract is
    # only "no fix" once the LAST channel — abstract-recovery (Unpaywall /
    # landing page / preprint twin) — has a terminal stamp. The OpenAlex-only
    # exhausted (below) marked papers no-fix that recovery never tried (measured:
    # only 71 of 1,114 abstract-less papers were ever attempted), so the abstract
    # dimension lied "1,114 no fix". A paper reaching a terminal recovery row has
    # been through every earlier channel too, so this is the true floor.
    #
    # A missing abstract with NO channel left is the same known state (118
    # ingest defect #10): OpenAlex already answered, and there is no DOI, URL,
    # open-access URL or S2 id for Crossref, S2 or recovery to ask with
    # (`_abstract_no_channel_sql`). Counted fixable, it stayed "fixable" forever.
    abstract_exhausted_row = conn.execute(
        f"""
        SELECT COUNT(*) AS c
        FROM papers p
        WHERE {maintained_paper_sql("p")}
          AND COALESCE(NULLIF(TRIM(p.openalex_id), ''), '') != ''
          AND COALESCE(NULLIF(TRIM(p.abstract), ''), '') = ''
          AND (
              EXISTS (
                  SELECT 1 FROM paper_enrichment_status es
                  WHERE es.paper_id = p.id AND es.source = ? AND es.purpose = ?
                    AND es.status IN ('unchanged', 'terminal_no_match', 'enriched')
              )
              OR {_abstract_no_channel_sql()}
          )
        """,
        (ABSTRACT_RECOVERY_SOURCE, METADATA_PURPOSE),
    ).fetchone()
    abstract_exhausted_all = int((abstract_exhausted_row["c"] if abstract_exhausted_row else 0) or 0)
    return {
        "source": OPENALEX_SOURCE,
        "purpose": METADATA_PURPOSE,
        "fields_key": OPENALEX_WORKS_FIELDS_KEY,
        "fields_requested": OPENALEX_WORKS_FIELDS,
        "status_counts": {str(row["status"]): int(row["count"] or 0) for row in status_rows},
        "eligible_now": _candidate_count(conn),
        "retryable_waiting": int(retry_waiting["c"] or 0) if retry_waiting else 0,
        "papers_total": int(missing["total"] or 0) if missing else 0,
        "with_openalex_id": int(missing["with_openalex_id"] or 0) if missing else 0,
        "without_openalex_id": int(missing["without_openalex_id"] or 0) if missing else 0,
        "missing": {
            "doi": int(missing["missing_doi"] or 0) if missing else 0,
            "abstract": int(missing["missing_abstract"] or 0) if missing else 0,
            "url": int(missing["missing_url"] or 0) if missing else 0,
            "publication_date": int(missing["missing_publication_date"] or 0) if missing else 0,
            "authorships": int(missing["missing_authorships"] or 0) if missing else 0,
            "topics": int(missing["missing_topics"] or 0) if missing else 0,
            "references": int(missing["missing_references"] or 0) if missing else 0,
        },
        # Subset of `missing` that a source already tried and can't fill (no value
        # to give). `references` now carries its OWN terminal stamp (42.1): a work
        # OpenAlex reports zero references for is exhausted, so the dimension can
        # show "N missing · M no fix" and its op can drain to zero.
        "exhausted": {
            "doi": int(exhausted["doi"] or 0) if exhausted else 0,
            # 42.3: abstract exhaustion consults the recovery ledger, not just the
            # OpenAlex row, so recovery-untried papers read as fixable.
            "abstract": abstract_exhausted_all,
            "url": int(exhausted["url"] or 0) if exhausted else 0,
            "publication_date": int(exhausted["publication_date"] or 0) if exhausted else 0,
            "authorships": int(exhausted["authorships"] or 0) if exhausted else 0,
            "topics": int(exhausted["topics"] or 0) if exhausted else 0,
            "references": references_exhausted,
        },
    }


# Source -> its "still needed" fragment. A pending row whose paper fails its
# source's fragment is work no runner will ever pick.
_SOURCE_NEED_SQL: dict[str, Callable[[], str]] = {
    OPENALEX_SOURCE: _missing_metadata_clause,
    CROSSREF_SOURCE: _crossref_need_sql,
    ABSTRACT_RECOVERY_SOURCE: _abstract_recovery_need_sql,
    TITLE_RESOLUTION_SOURCE: _title_resolution_need_sql,
}


def reconcile_satisfied_pending(conn: sqlite3.Connection) -> int:
    """Retire `pending`/`queued` metadata rows whose paper no longer needs that
    source (41.4, extended to every source by ledger 104), returning the count.

    Each source is judged by the SAME fragment its runner selects with
    (`_SOURCE_NEED_SQL`), so "pending work exists" is truthful. Without this a
    satisfied row stays pending forever and the drain schedules zero-work sweeps
    (measured on prod: 2,258 of 2,276 drain sweeps in 30 days did nothing, from
    788 Crossref and 34 title-resolution rows no runner would pick). Retired rows
    become `enriched` with reason `reconciled_no_work_left`; a later changed
    lookup (new DOI, new field list) re-queues them through
    `enqueue_pending_hydration`. Write via `write_section`; no network held.
    """
    _ensure_enrichment_status_table(conn)
    retired = 0
    with write_section(conn, label="reconcile satisfied pending ledger"):
        now = _utcnow_iso()
        for source, need_sql in _SOURCE_NEED_SQL.items():
            cur = conn.execute(
                f"""
                UPDATE paper_enrichment_status
                SET status = 'enriched',
                    reason = 'reconciled_no_work_left',
                    updated_at = ?
                WHERE source = ? AND purpose = ?
                  AND status IN ('pending', 'queued')
                  AND EXISTS (
                      SELECT 1 FROM papers p
                      WHERE p.id = paper_enrichment_status.paper_id
                        AND NOT {need_sql()}
                  )
                """,
                (now, source, METADATA_PURPOSE),
            )
            retired += int(cur.rowcount or 0)
    return retired


def _select_title_resolution_candidates(
    conn: sqlite3.Connection,
    *,
    limit: int | None,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
) -> list[sqlite3.Row]:
    """Papers whose identity is unresolved (`_title_resolution_need_sql`), up to ``limit``.

    `title_resolution.select_unresolved`, the selector Phase 0 runs with; the
    predicate already leaves out dead ends (a sticky stamp, or a retry clock
    still running), so a stale title is not asked again every sweep.
    """
    from alma.services.title_resolution import select_unresolved

    return select_unresolved(conn, limit=limit, target_paper_ids=target_paper_ids)


def _run_title_resolution_phase(
    conn: sqlite3.Connection,
    *,
    job_id: str,
    limit: int | None,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
    add_job_log: Callable[..., None],
    is_cancellation_requested: Callable[[str], bool],
) -> dict[str, int]:
    """Identity resolution by title for the unresolved papers (Phase 0).

    The SAME run as the standalone "Resolve missing identity" sweep
    (`title_resolution.run_title_resolution_pipeline`: the one paper resolver,
    chunked on a worker pool, one writer), in the same adaptive order with one
    paid-search budget (`title_search_plan`). Every outcome is stamped in the
    `title_resolution` ledger, so a stale title leaves the pool. Bounded like
    the standalone sweep (papers and wall clock): the drain queues every
    unresolved paper, and the next sweep takes the rest. Returns a small
    summary the parent runner attaches to its own job result.
    """
    from alma.core.fetch_pipeline import make_deadline
    from alma.services.title_resolution import (
        _PER_RUN_SECONDS,
        TITLE_RESOLUTION_PER_RUN_BUDGET,
        new_counters,
        run_title_resolution_pipeline,
        select_unresolved,
        title_search_plan,
    )

    cap = TITLE_RESOLUTION_PER_RUN_BUDGET if limit is None else min(int(limit), TITLE_RESOLUTION_PER_RUN_BUDGET)
    candidates = select_unresolved(conn, limit=cap, target_paper_ids=target_paper_ids)
    summary = {"attempted": 0, "resolved": 0}
    if not candidates:
        return summary

    add_job_log(
        job_id,
        "Phase 0: title-resolution for unresolved papers",
        step="title_resolution_prepare",
        data={"candidates": len(candidates)},
    )
    openalex_first, budget = title_search_plan(job_id, len(candidates))
    counters = new_counters()
    result = run_title_resolution_pipeline(
        candidates,
        conn=conn,
        counters=counters,
        budget=budget,
        openalex_first=openalex_first,
        is_cancelled=lambda: is_cancellation_requested(job_id),
        deadline=make_deadline(_PER_RUN_SECONDS),
        parent_job_id=job_id,
    )
    summary["attempted"] = result.processed
    summary["resolved"] = counters["resolved_via_openalex"] + counters["resolved_via_s2"]

    add_job_log(
        job_id,
        "Phase 0 title-resolution complete",
        step="title_resolution_done",
        data={
            **summary,
            **counters,
            "order": "openalex_first" if openalex_first else "s2_first",
            "openalex_title_searches": budget.calls,
            "openalex_rate_limited": budget.blocked,
        },
    )
    return summary


def run_corpus_metadata_rehydration(
    job_id: str,
    *,
    limit: int | None = None,
    force: bool = False,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
    set_job_status: Callable[..., None],
    add_job_log: Callable[..., None],
    is_cancellation_requested: Callable[[str], bool],
) -> dict[str, Any]:
    """Rehydrate missing paper metadata from batched OpenAlex work-ID fetches."""
    from alma.api.deps import open_db_connection

    conn = open_db_connection()
    if limit is not None:
        limit = max(1, min(int(limit), 100_000))
    target_ids = normalize_id_list(target_paper_ids)
    # OpenAlex `/works?filter=openalex_id:a|b|...` ORs up to 100 values per
    # filter (and `per-page` max is 100), so 100 ids/call is the documented
    # ceiling — half the calls (and, under the api-key credit model, half the
    # credits) of the old 50. `_fetch_openalex_chunk` splits on 400/414 if a URL
    # ever runs long, so 100 is safe. See `tasks/11` B2.
    batch_size = 100
    retry_after = TRANSIENT_RETRY_AFTER
    summary: Counter[str] = Counter()
    field_counts: Counter[str] = Counter()

    # ONE total budget across every phase of this logical run (title resolution
    # → OpenAlex → batched S2 → Crossref → landing-page recovery). Each phase
    # selects and claims from the SAME remaining pool, so a run can never process
    # more than `limit` paper-slots in total. Previously each phase independently
    # selected up to `limit`, multiplying the real work by the number of phases —
    # the root of "I raised the limit and it didn't change anything". `None`
    # means no cap configured (unbounded, legacy behavior).
    budget_total = limit
    claimed_units = 0

    def _phase_limit() -> int | None:
        return None if budget_total is None else max(0, budget_total - claimed_units)

    def _budget_exhausted() -> bool:
        # When the shared budget is spent, a phase must be SKIPPED entirely — not
        # called with limit=0. The candidate selectors floor their LIMIT at
        # max(1, limit), so passing 0 would still fetch one paper and overrun the
        # total budget (e.g. 7 → 10 across four phases). None budget = unbounded.
        return budget_total is not None and claimed_units >= budget_total

    try:
        _ensure_enrichment_status_table(conn)

        # Background governance (task 37 A/C): wrap the injected cancel probe ONCE
        # with the shared, throttled background-yield tripwire, so every phase
        # guard + pipeline `is_cancelled` below honours "yield to the user" (pause)
        # and the OpenAlex credit reserve (credit_limit) with NO per-phase edits.
        # The factory's callable is no-arg; this one-arg adapter keeps the phases'
        # `is_cancellation_requested(job_id)` call sites unchanged. A user-triggered
        # run is unaffected (the tripwire no-ops on trigger_source='user'); the
        # reason is captured in `_yield_sink` for the result + chain-skip below.
        from alma.api.scheduler import (
            BG_CREDIT_LIMIT as _BG_CREDIT_LIMIT,
        )
        from alma.api.scheduler import (
            BG_PAUSED_FOR_USER as _BG_PAUSED_FOR_USER,
        )
        from alma.api.scheduler import (
            get_job_status as _get_job_status,
        )
        from alma.api.scheduler import (
            get_job_trigger_source as _get_trigger_source,
        )
        from alma.api.scheduler import (
            make_background_cancel_check,
        )

        _yield_sink: dict[str, str] = {}
        # The caller's own check, kept for a resumed run (`defer_job`): the wrap
        # below shadows the name.
        _caller_is_cancellation_requested = is_cancellation_requested
        _self_op_key = str((_get_job_status(job_id) or {}).get("operation_key") or "")
        _bg_check = make_background_cancel_check(
            conn,
            job_id,
            _self_op_key,
            is_cancellation_requested,
            trigger_source=_get_trigger_source(job_id),
            sink=_yield_sink,
        )

        def is_cancellation_requested(_jid: str) -> bool:  # noqa: F811 - intentional wrap
            return _bg_check()

        # Phase 0: identifier resolution for title-only papers. Runs
        # FIRST because a successful resolution lands an openalex_id /
        # DOI / s2_id that the OpenAlex / S2 / Crossref selectors below
        # then pick up in the same run. Bounded by `limit` so a huge
        # backlog of title-only papers can't starve the existing
        # phases. Phase 4–5 of
        # `tasks/13_END_TO_END_HYDRATION_VECTOR_CHAIN.md`.
        title_resolution_summary = _run_title_resolution_phase(
            conn,
            job_id=job_id,
            limit=_phase_limit(),
            target_paper_ids=target_ids,
            add_job_log=add_job_log,
            is_cancellation_requested=is_cancellation_requested,
        )
        summary["title_resolution_attempted"] = title_resolution_summary["attempted"]
        summary["title_resolution_resolved"] = title_resolution_summary["resolved"]
        claimed_units += int(title_resolution_summary["attempted"])

        rows = (
            []
            if _budget_exhausted()
            else _select_openalex_candidates(
                conn, limit=_phase_limit(), force=force, target_paper_ids=target_ids
            )
        )
        total = len(rows)
        summary["candidates"] = total

        # Local-only preflight before any remote metadata phase starts. Activity
        # previously exposed OpenAlex's candidate count as the job total even
        # when S2/Crossref/landing-page phases had work; this log makes the
        # real multi-phase budget visible without changing runner semantics.
        s2_preflight_rows = _select_s2_candidates(
            conn, limit=limit, target_paper_ids=target_ids
        )
        crossref_preflight_ids = _select_crossref_abstract_candidates(
            conn, limit=limit, seed_paper_ids=target_ids or None
        )
        abstract_preflight_ids = _select_abstract_recovery_candidates(
            conn, limit=limit, target_paper_ids=target_ids
        )
        phase_preflight = {
            "title_resolution_attempted": int(summary["title_resolution_attempted"]),
            "title_resolution_resolved": int(summary["title_resolution_resolved"]),
            "openalex_candidates": total,
            "s2_candidates": len(s2_preflight_rows),
            "crossref_candidates": len(crossref_preflight_ids),
            "abstract_recovery_candidates": len(abstract_preflight_ids),
            "total_phase_candidates": (
                total
                + len(s2_preflight_rows)
                + len(crossref_preflight_ids)
                + len(abstract_preflight_ids)
            ),
            "limit": limit,
            "force": force,
            "target_paper_ids": target_ids,
            "estimated_remote_calls": {
                "openalex": (total + batch_size - 1) // batch_size,
                "semantic_scholar": (len(s2_preflight_rows) + 249) // 250,
                "crossref": 1 if crossref_preflight_ids else 0,
                "abstract_recovery": len(abstract_preflight_ids),
            },
        }
        summary["phase_preflight_total"] = phase_preflight["total_phase_candidates"]
        add_job_log(
            job_id,
            "Prepared corpus metadata phase budget",
            step="phase_preflight",
            data=phase_preflight,
        )
        if total == 0:
            add_job_log(
                job_id,
                "No papers need OpenAlex metadata rehydration; continuing downstream phases",
                step="prepare",
                data={"candidates": 0, "force": force},
            )

        set_job_status(
            job_id,
            status="running",
            processed=0,
            total=total,
            message=(
                f"Rehydrating OpenAlex metadata for {total} paper(s)"
                if total
                else "Running downstream hydration phases"
            ),
        )
        add_job_log(
            job_id,
            "Prepared OpenAlex metadata rehydration",
            step="prepare",
            data={
                "candidates": total,
                "batch_size": batch_size,
                "force": force,
                "target_paper_ids": target_ids,
                "fields_key": OPENALEX_WORKS_FIELDS_KEY,
                "max_remote_calls": (total + batch_size - 1) // batch_size,
            },
        )

        processed = 0
        for start in range(0, total, batch_size):
            if is_cancellation_requested(job_id):
                # Nothing pending on `conn`: the previous batch's write_section
                # already committed.
                if _yield_sink:
                    # A background yield (paused for the user, or the credit
                    # reserve) is a pause, not a cancel. Leave the loop: the later
                    # phases see the same sticky probe and skip, and the tail
                    # ends the run the way every other pause ends — `completed`,
                    # the pause message, `abort_reason`, the chain skipped and
                    # re-armed. Returning here as `cancelled` read in Activity as
                    # if the user had stopped it (ledger 109 live check).
                    add_job_log(
                        job_id,
                        _yield_sink.get("message", "Paused"),
                        step="yielded",
                        data={"processed": processed, "total": total, "abort_reason": _yield_sink.get("reason", "")},
                    )
                    break
                # A user cancel: report it and return.
                stop_message = "Corpus metadata rehydration cancelled"
                set_job_status(
                    job_id,
                    status="cancelled",
                    processed=processed,
                    total=total,
                    message=stop_message,
                    finished_at=_utcnow_iso(),
                )
                add_job_log(job_id, stop_message, step="cancelled")
                return {
                    **dict(summary),
                    "field_counts": dict(field_counts),
                    "cancelled": True,
                    "message": stop_message,
                }

            batch_rows = rows[start:start + batch_size]
            batch_ids = [_openalex_work_id(str(row["openalex_id"] or "")) for row in batch_rows]
            batch_ids = [work_id for work_id in batch_ids if work_id]
            works_by_id, retryable_errors, remote_calls = _fetch_openalex_chunk(batch_ids)
            summary["remote_calls"] += remote_calls
            summary["requested"] += len(batch_ids)
            summary["fetched"] += len(works_by_id)

            batch_summary: Counter[str] = Counter()
            # All network I/O for this batch is done (_fetch_openalex_chunk
            # above) — the writes below are local-only, so the whole window
            # rides one writer-gated IMMEDIATE transaction (commit on exit).
            # Job-status / job-log calls stay OUTSIDE the section: they
            # write through a separate connection and would contend with
            # our held write lock.
            with write_section(conn, label="corpus_rehydrate openalex batch"):
                for row in batch_rows:
                    paper_id = str(row["id"])
                    work_id = _openalex_work_id(str(row["openalex_id"] or ""))
                    lookup_key = openalex_lookup_key(work_id)
                    key = work_id.lower()
                    if not work_id:
                        _upsert_enrichment_status(
                            conn,
                            paper_id=paper_id,
                            lookup_key="",
                            status="terminal_no_match",
                            reason="missing_openalex_id",
                        )
                        summary["terminal_no_match"] += 1
                        batch_summary["terminal_no_match"] += 1
                        processed += 1
                        continue

                    if work_id in retryable_errors or key in retryable_errors:
                        reason = retryable_errors.get(work_id) or retryable_errors.get(key) or "openalex_error"
                        _upsert_enrichment_status(
                            conn,
                            paper_id=paper_id,
                            lookup_key=lookup_key,
                            status=RETRYABLE_STATUS,
                            reason=reason,
                            retry_after=retry_after,
                        )
                        summary["retryable_error"] += 1
                        batch_summary["retryable_error"] += 1
                        processed += 1
                        continue

                    raw_work = works_by_id.get(key)
                    if raw_work is None:
                        _upsert_enrichment_status(
                            conn,
                            paper_id=paper_id,
                            lookup_key=lookup_key,
                            status="terminal_no_match",
                            reason="openalex_id_not_found",
                        )
                        summary["terminal_no_match"] += 1
                        batch_summary["terminal_no_match"] += 1
                        processed += 1
                        continue

                    normalized = _normalize_work(raw_work)
                    merged = merge_into_paper(conn, paper_id, normalized, path="rehydrate")
                    fields_filled = [str(field) for field in merged.fields_filled]
                    for field in fields_filled:
                        field_counts[field] += 1
                    db_writes = write_count(merged)
                    summary["db_writes"] += db_writes
                    if fields_filled:
                        status_value = "enriched"
                        reason = f"filled:{len(fields_filled)}"
                        summary["enriched"] += 1
                        batch_summary["enriched"] += 1
                    else:
                        status_value = "unchanged"
                        reason = "no_local_improvements"
                        summary["unchanged"] += 1
                        batch_summary["unchanged"] += 1
                    # Cooldown for `unchanged` so missing-field papers (e.g.
                    # ARVO / Journal of Vision works that OpenAlex hasn't
                    # indexed abstracts for yet) re-enter the candidate pool
                    # later instead of becoming a permanent dead end.
                    unchanged_retry = (
                        UNCHANGED_RETRY_AFTER if status_value == "unchanged" else None
                    )
                    _upsert_enrichment_status(
                        conn,
                        paper_id=paper_id,
                        lookup_key=lookup_key,
                        status=status_value,
                        reason=reason,
                        fields_filled=fields_filled,
                        retry_after=unchanged_retry,
                    )
                    processed += 1
                # A cut author list this batch re-asked but did not settle keeps
                # its mark with a new clock, or every run would pick it again.
                for row in batch_rows:
                    defer_due_authorships(
                        conn,
                        str(row["id"]),
                        lookup_key=openalex_lookup_key(str(row["openalex_id"] or "")),
                        reason="openalex_authorships_not_completed",
                    )
            set_job_status(
                job_id,
                status="running",
                processed=processed,
                total=total,
                message=f"Rehydrated {processed}/{total} paper(s)",
            )
            add_job_log(
                job_id,
                f"OpenAlex rehydration batch {start // batch_size + 1} complete",
                step="batch",
                data={
                    "processed": processed,
                    "total": total,
                    "remote_calls": remote_calls,
                    "requested": len(batch_ids),
                    "fetched": len(works_by_id),
                    "enriched": int(batch_summary["enriched"]),
                    "unchanged": int(batch_summary["unchanged"]),
                    "terminal_no_match": int(batch_summary["terminal_no_match"]),
                    "retryable_error": int(batch_summary["retryable_error"]),
                },
            )

        # Phase 1.5 — batched Semantic Scholar pass. Runs on every paper
        # with DOI or s2_id whose S2 ledger isn't already
        # `enriched`/`terminal_no_match`. Distinct from the existing
        # `services/s2_vectors.run_s2_vector_backfill` job (which is
        # vector-fetch-flow specific and skips papers that already have
        # an S2 vector); this phase fills `tldr` +
        # `influential_citation_count` + abstract-fallback for every
        # eligible paper, since those S2-only fields drive the Discovery
        # ranker (`citation_quality`) and PaperCard's TLDR display.
        # OpenAlex phase done — claim what it processed against the shared budget.
        claimed_units += processed

        s2_summary: Counter[str] = Counter()
        s2_deferred: dict[str, timedelta] = {}
        if not is_cancellation_requested(job_id) and not _budget_exhausted():
            try:
                s2_summary = _run_s2_batched_phase(
                    conn,
                    limit=_phase_limit(),
                    target_paper_ids=target_ids,
                    job_id=job_id,
                    set_job_status=set_job_status,
                    add_job_log=add_job_log,
                    is_cancellation_requested=is_cancellation_requested,
                    base_processed=processed,
                    base_total=total,
                    deferred=s2_deferred,
                )
            except Exception as exc:
                logger.warning("Phase 1.5 batched S2 failed: %s", exc)
                add_job_log(
                    job_id,
                    f"Phase 1.5 batched S2 failed: {exc}",
                    level="WARNING",
                    step="s2_phase_error",
                    data={"error": str(exc)},
                )

        # Phase 2 — Crossref abstract fallback. This selector is not
        # gated on OpenAlex candidates: insert hooks can leave a pending
        # Crossref row when OpenAlex is already enriched, and the sweep
        # must still process it.
        # S2 phase done — claim its attempted papers.
        claimed_units += int(s2_summary.get("candidates", 0))

        fallback_summary: Counter[str] = Counter()
        if not is_cancellation_requested(job_id) and not _budget_exhausted():
            crossref_ids = _select_crossref_abstract_candidates(
                conn, limit=_phase_limit(), seed_paper_ids=target_ids or None
            )
            try:
                fallback_summary = _run_crossref_abstract_phase(
                    conn,
                    paper_ids=crossref_ids,
                    job_id=job_id,
                    set_job_status=set_job_status,
                    add_job_log=add_job_log,
                    is_cancellation_requested=is_cancellation_requested,
                    base_processed=processed,
                    base_total=total,
                )
            except Exception as exc:
                logger.warning("Phase 2 Crossref fallback failed: %s", exc)
                add_job_log(
                    job_id,
                    f"Phase 2 Crossref fallback failed: {exc}",
                    level="WARNING",
                    step="fallback_error",
                    data={"error": str(exc)},
                )

        # Phase 3 — public landing-page/OA abstract metadata recovery.
        # Crossref phase done — claim its attempted papers.
        claimed_units += int(fallback_summary.get("attempted", 0))

        abstract_recovery_summary: Counter[str] = Counter()
        if not is_cancellation_requested(job_id) and not _budget_exhausted():
            try:
                abstract_recovery_summary = _run_abstract_recovery_phase(
                    conn,
                    limit=_phase_limit(),
                    target_paper_ids=target_ids,
                    job_id=job_id,
                    set_job_status=set_job_status,
                    add_job_log=add_job_log,
                    is_cancellation_requested=is_cancellation_requested,
                    base_processed=processed,
                    base_total=total,
                )
            except Exception as exc:
                logger.warning("Phase 3 abstract recovery failed: %s", exc)
                add_job_log(
                    job_id,
                    f"Phase 3 abstract recovery failed: {exc}",
                    level="WARNING",
                    step="abstract_recovery_error",
                    data={"error": str(exc)},
                )

        result = {
            "source": OPENALEX_SOURCE,
            "purpose": METADATA_PURPOSE,
            "fields_key": OPENALEX_WORKS_FIELDS_KEY,
            "candidates": int(summary["candidates"]),
            "requested": int(summary["requested"]),
            "fetched": int(summary["fetched"]),
            "enriched": int(summary["enriched"]),
            "unchanged": int(summary["unchanged"]),
            "terminal_no_match": int(summary["terminal_no_match"]),
            "retryable_error": int(summary["retryable_error"]),
            "db_writes": int(summary["db_writes"]),
            "remote_calls": int(summary["remote_calls"]),
            "field_counts": dict(field_counts),
            "s2_phase": dict(s2_summary),
            "fallback": dict(fallback_summary),
            "abstract_recovery": dict(abstract_recovery_summary),
            "force": force,
            "target_paper_ids": target_ids,
            "message": (
                "Corpus metadata rehydration complete: "
                f"OA enriched={int(summary['enriched'])} unchanged={int(summary['unchanged'])} "
                f"retry={int(summary['retryable_error'])}; "
                f"S2 enriched={int(s2_summary.get('enriched', 0))} "
                f"unchanged={int(s2_summary.get('unchanged', 0))} "
                f"no_match={int(s2_summary.get('terminal_no_match', 0))} "
                f"deferred={int(s2_summary.get('retryable_error', 0))}; "
                f"Crossref abstracts_filled={int(fallback_summary.get('abstract_filled', 0))}; "
                f"OA/landing abstracts_filled={int(abstract_recovery_summary.get('abstract_filled', 0))}"
            ),
        }
        # task 37 A/C: a BACKGROUND run that yielded mid-sweep (pause or
        # credit_limit) carries the reason + (for a credit stop) the live remaining
        # credits, so the Health card can report "last operation aborted due to
        # credit limit (N left)". The unprocessed work stays retryable — the idle
        # healer re-drains it — and the post-hydration chain is skipped below.
        if _yield_sink:
            result["abort_reason"] = _yield_sink.get("reason", "")
            result["message"] = _yield_sink.get("message", result["message"])
            if _yield_sink.get("reason") == _BG_CREDIT_LIMIT:
                from alma.core.http_sources import provider_remaining_credits

                result["openalex_credits_remaining"] = provider_remaining_credits("openalex")
        paused = _yield_sink.get("reason") == _BG_PAUSED_FOR_USER
        if paused:
            # A pause is not an ending (118 ingest defect #11): the row stays
            # `scheduled` with its resume clock and the same job resumes then.
            from alma.api.scheduler import defer_job

            set_job_status(job_id, processed=processed, total=total)
            defer_job(
                job_id,
                functools.partial(
                    run_corpus_metadata_rehydration,
                    job_id,
                    limit=limit,
                    force=force,
                    target_paper_ids=target_ids,
                    set_job_status=set_job_status,
                    add_job_log=add_job_log,
                    is_cancellation_requested=_caller_is_cancellation_requested,
                ),
                reason=_BG_PAUSED_FOR_USER,
                message=result["message"],
                result=result,
            )
        else:
            set_job_status(
                job_id,
                status="completed",
                processed=processed,
                total=total,
                message=result["message"],
                result=result,
                finished_at=_utcnow_iso(),
            )
            add_job_log(job_id, "OpenAlex metadata rehydration complete", step="done", data=result)

        if s2_deferred:
            _book_s2_deferral_retry(job_id, s2_deferred, add_job_log=add_job_log)

        # Auto-chain to the S2 vector backfill only when this run was
        # *not* started by a manual Settings click. The per-button
        # contract there is "do exactly what the label says": clicking
        # "Rehydrate corpus" must not silently start an S2 vector
        # fetch (which has its own button and its own quota cost).
        # Auto-chain still fires for the per-insert / scheduler paths
        # where there's no user click to confuse.
        try:
            from alma.api.scheduler import get_job_trigger_source
            from alma.services.embedding_chain import schedule_post_hydration_chain

            trigger_source = get_job_trigger_source(job_id) or ""
            if trigger_source == "user" or _yield_sink:
                # Skip the chain on a user-triggered run (button = "do exactly the
                # label") OR a background yield (task 37: we stopped early to give
                # the user the writer / quota — don't immediately fan out S2; the
                # idle healer resumes the whole sweep when the app is idle again).
                add_job_log(
                    job_id,
                    "Skipped post-hydration chain"
                    + (" (background yield)" if _yield_sink else ": user-triggered run"),
                    step="chain_post_hydration_skipped",
                    data={"trigger_source": trigger_source, "abort_reason": _yield_sink.get("reason", "")},
                )
                # 41.2: a NON-user run that yielded still OWES the S2-vector chain.
                # The metadata sweep resumes off the durable ledger, but the chain
                # hook has no durable pending rows — record a marker so the idle
                # drain re-arms it once metadata has drained. (A user run never
                # yields and must never chain, so it is excluded.)
                if _yield_sink and trigger_source != "user":
                    try:
                        from alma.services.embedding_chain import (
                            mark_post_hydration_chain_pending,
                        )

                        with write_section(conn, label="mark post-hydration chain pending"):
                            mark_post_hydration_chain_pending(conn)
                    except Exception as mark_exc:
                        logger.debug("chain-pending marker not set: %s", mark_exc)
            else:
                chain = schedule_post_hydration_chain(
                    conn,
                    trigger_reason="post_hydration",
                    parent_trigger_source=trigger_source,
                    parent_job_id=job_id,
                    limit=limit,
                    target_paper_ids=target_ids,
                )
                if chain.get("scheduled_jobs"):
                    chain_id = str(chain.get("chain_id") or "").strip()
                    if chain_id:
                        # Stamp the starter so /api/v1/activity exposes chain
                        # membership on this row too — Activity UI groups
                        # every job sharing a chain_id under one envelope.
                        from alma.api.scheduler import set_job_status

                        set_job_status(
                            job_id,
                            chain_id=chain_id,
                            chain_step="hydrate",
                        )
                    add_job_log(
                        job_id,
                        (
                            "Chained local SPECTER2 fill auto-scheduled (S2 had nothing left to give)"
                            if chain.get("local_fill")
                            else "Chained S2 vector backfill auto-scheduled"
                        ),
                        step="chain_post_hydration",
                        data=chain,
                    )
        except Exception as exc:
            logger.debug("post-hydration chain skipped: %s", exc)

        # Late-arrival follow-up (onboarding race, 2026-07-04): papers inserted
        # WHILE this sweep ran (e.g. author backfills landing works after the
        # onboarding kick selected its candidates) enqueued pending ledger rows
        # whose auto-schedule was coalesced away against THIS active job — with
        # no re-arm they'd sit "queued" until the 15-min drain. An untargeted,
        # non-user, non-yield run therefore self-continues while
        # enqueued-never-attempted rows remain: retire satisfied rows first
        # (41.4) so the check is truthful, then schedule a fresh sweep carrying
        # the parent reason (an onboarding-kick continuation stays user-facing
        # end-to-end; each pass attempts the queued rows, so the set strictly
        # shrinks and the loop terminates).
        try:
            from alma.api.scheduler import get_job_trigger_source as _get_trigger

            followup_trigger = str(_get_trigger(job_id) or "").strip().lower()
            if not target_ids and not _yield_sink and followup_trigger != "user":
                reconcile_satisfied_pending(conn)
                queued_row = conn.execute(
                    f"SELECT COUNT(*) AS c FROM papers p "
                    f"WHERE {maintained_paper_sql('p')} AND {queued_metadata_exists_sql('p')}"
                ).fetchone()
                queued_remaining = int((queued_row["c"] if queued_row else 0) or 0)
                if queued_remaining > 0:
                    followup_reason = (
                        followup_trigger.removeprefix("auto:")
                        if followup_trigger.startswith("auto:")
                        else "pending_backlog"
                    )
                    followup_id = schedule_pending_hydration_sweep(reason=followup_reason)
                    add_job_log(
                        job_id,
                        f"Follow-up sweep scheduled: {queued_remaining} papers were "
                        "enqueued while this run was in flight",
                        step="pending_followup",
                        data={
                            "queued_remaining": queued_remaining,
                            "followup_job_id": followup_id,
                            "reason": followup_reason,
                        },
                    )
        except Exception as exc:
            logger.debug("pending follow-up check skipped: %s", exc)

        return result
    except Exception:
        conn.rollback()
        logger.exception("Corpus metadata rehydration failed")
        raise
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Per-paper hydration with cross-source fallback
# ---------------------------------------------------------------------------
#
# The apply halves of the sweep's phases: each takes an answer the phase
# already fetched and merges it through THE paper writer (merge mode). The
# per-paper `hydrate_paper_metadata` fan-out that also used them had no caller
# and is gone; every paper is hydrated by the batched sweep.

_HYDRATE_FIELDS = (
    "id",
    "title",
    "authors",
    "abstract",
    "url",
    "doi",
    "journal",
    "publication_date",
    "year",
    "openalex_id",
    "semantic_scholar_id",
    "semantic_scholar_corpus_id",
    "cited_by_count",
    "influential_citation_count",
    "tldr",
    "oa_url",
    # Abstract recovery reads them to decide whether pages are asked (`_may_fetch_abstract_pages`).
    "status",
    "rating",
    "reading_status",
)


def _read_hydration_row(conn: sqlite3.Connection, paper_id: str) -> sqlite3.Row | None:
    return conn.execute(
        f"SELECT {', '.join(_HYDRATE_FIELDS)} FROM papers WHERE id = ?",
        (paper_id,),
    ).fetchone()


def _abstract_present(row: sqlite3.Row | None) -> bool:
    if row is None:
        return False
    return bool(str(row["abstract"] or "").strip())


def _apply_s2_paper(
    conn: sqlite3.Connection,
    *,
    paper_id: str,
    row: sqlite3.Row,
    paper: dict,
) -> list[str]:
    """Merge a Semantic Scholar paper answer into ``paper_id`` and settle its vector.

    Through the S2 answer owner (`s2_vectors.apply_s2_answer`: THE paper
    writer in merge mode, then the vector owner), the same route the vector
    job takes, so the two cannot drift. Returns the filled fields, plus
    ``specter2_vector`` when a vector was stored.
    """
    from alma.services.s2_vectors import apply_s2_answer

    filled, vector = apply_s2_answer(conn, row=row, paper=paper, lookup_ids=[], path="rehydrate_s2")
    if vector == "stored":
        filled.append("specter2_vector")
    return filled


def _apply_crossref_candidate(
    conn: sqlite3.Connection, *, paper_id: str, candidate: dict
) -> list[str]:
    """Merge a Crossref candidate into ``paper_id`` through THE paper writer (merge mode).

    Crossref is not an authority: text and ids fill blanks, the year and the
    component link are set while NULL, the citation count by max
    (`application.ingest.merge_into_paper`).
    """
    from alma.application.ingest import merge_into_paper
    from alma.core.components import resolve_component
    from alma.core.paper_groups import record_paper_relations
    from alma.core.utils import normalize_doi

    doi = normalize_doi(str(candidate.get("doi") or "")) or ""

    # Phase-2 component linkage: a Crossref `is-supplement-to` relation can name
    # this work's parent paper. When that parent is already in the corpus, mark
    # + link the component so it leaves the Feed and shows under its parent.
    # Both are set only while NULL (a dataset typed at ingest keeps its type; a
    # parent link is set once). No relation: both None, nothing written.
    component_type: str | None = None
    parent_paper_id: str | None = None
    relation_parent_doi = str(candidate.get("parent_doi") or "").strip() or None
    if relation_parent_doi:
        wt_row = conn.execute(
            "SELECT work_type FROM papers WHERE id = ?", (paper_id,)
        ).fetchone()
        work_type = wt_row["work_type"] if wt_row is not None else None
        component_type, parent_paper_id = resolve_component(
            conn, doi=doi, work_type=work_type, relation_parent_doi=relation_parent_doi
        )
        if parent_paper_id == paper_id:  # never self-link
            parent_paper_id = None

    work = {
        "abstract": candidate.get("abstract"),
        "journal": candidate.get("journal"),
        "publication_date": candidate.get("publication_date"),
        "year": candidate.get("year"),
        "url": candidate.get("url"),
        "doi": doi,
        "cited_by_count": candidate.get("cited_by_count"),
        "component_type": component_type,
        "parent_paper_id": parent_paper_id,
    }
    filled = [
        str(name)
        for name in merge_into_paper(conn, paper_id, work, path="rehydrate_crossref", source="crossref").fields_filled
    ]
    record_paper_relations(conn, paper_id, candidate.get("same_work_dois"), source="crossref")
    # Settle the group like every other writer that touches these two columns.
    # Without this, a row Crossref newly classified as a component kept its
    # vectors, clusters, feed rows, enrichment status and preference rows —
    # regenerating `subordinate_sidecars` (and `orphan_components` when the
    # relation parent isn't in the corpus) on every scheduler rehydrate pass,
    # between reconcile runs. Feed, the importer, the OpenAlex upsert and Library
    # all settle; this was the one ingestion path that did not.
    if str(component_type or "").strip():
        from alma.core.paper_groups import settle_new_paper_group

        # Read back what actually landed: both columns are fill-only/fill-null, so
        # a row that already carried a component_type or a parent keeps its own —
        # settling on the CANDIDATE values would absorb it into the wrong parent.
        settled = conn.execute(
            "SELECT doi, component_type, parent_paper_id FROM papers WHERE id = ?",
            (paper_id,),
        ).fetchone()
        if settled is not None and str(settled["component_type"] or "").strip():
            settle_new_paper_group(
                conn,
                paper_id,
                component_type=str(settled["component_type"]),
                parent_paper_id=str(settled["parent_paper_id"] or "").strip() or None,
                doi=str(settled["doi"] or "").strip() or None,
                reason="crossref_component_fill",
            )
    return filled


def write_ledger(
    conn: sqlite3.Connection,
    *,
    paper_id: str,
    source: str,
    lookup_key: str,
    status: str,
    reason: str,
    fields_filled: list[str],
    fields_key: str,
    retry_after: timedelta | None = None,
) -> None:
    """Generic ledger writer mirroring `_upsert_enrichment_status` for any source."""
    now = _utcnow()
    next_retry_at = (now + retry_after).isoformat() if retry_after else None
    conn.execute(
        """
        INSERT INTO paper_enrichment_status (
            paper_id, source, purpose, lookup_key, fields_key, status, reason,
            fields_requested_json, fields_filled_json, attempts,
            last_attempt_at, next_retry_at, updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?)
        ON CONFLICT(paper_id, source, purpose) DO UPDATE SET
            lookup_key = excluded.lookup_key,
            fields_key = excluded.fields_key,
            status = excluded.status,
            reason = excluded.reason,
            fields_requested_json = excluded.fields_requested_json,
            fields_filled_json = excluded.fields_filled_json,
            attempts = CASE
                WHEN paper_enrichment_status.lookup_key = excluded.lookup_key
                 AND paper_enrichment_status.fields_key = excluded.fields_key
                THEN paper_enrichment_status.attempts + 1
                ELSE 1
            END,
            last_attempt_at = excluded.last_attempt_at,
            next_retry_at = excluded.next_retry_at,
            updated_at = excluded.updated_at
        """,
        (
            paper_id, source, METADATA_PURPOSE, lookup_key, fields_key,
            status, reason, _json([fields_key]), _json(fields_filled),
            now.isoformat(), next_retry_at, now.isoformat(),
        ),
    )


#: Owner 2026-12-01 ("Your papers + recent ones"): publisher pages and Unpaywall
#: are asked for an abstract only for the owner's papers and papers published within
#: this many days. On the Pi's corpus none of the owner's papers needed it, 134 of
#: 11,318 papers gained a vector through it, and a filled abstract cost about 60
#: page fetches. Other papers get the preprint-twin lookup only.
ABSTRACT_PAGES_RECENT_DAYS = 730
_TWIN_ONLY_KEY_SUFFIX = "|twin_only"


def _may_fetch_abstract_pages(row: sqlite3.Row) -> bool:
    """The owner's paper (Library, reading list, rated) or one published within two years.

    Reads the columns directly: a row without them is a caller's bug, never "an old paper".
    """
    if str(row["status"] or "") == "library" or int(row["rating"] or 0) != 0:
        return True
    if str(row["reading_status"] or "").strip():
        return True
    from alma.core.time import utcnow

    cutoff = (utcnow() - timedelta(days=ABSTRACT_PAGES_RECENT_DAYS)).date()
    published = str(row["publication_date"] or "").strip()
    if published[:10] and published[:10] >= cutoff.isoformat():
        return True
    year = str(row["year"] or "").strip()
    return not published and year.isdigit() and int(year) >= cutoff.year


def _abstract_recovery_lookup_key(row: sqlite3.Row) -> str:
    """Fingerprint only local inputs; changing a URL/DOI immediately rearms.

    A paper that may not use pages carries a suffix, so it is asked again, with
    pages, once it joins the Library or is rated.
    """

    key = "|".join(
        str(row[field] or "").strip().lower() for field in ("oa_url", "url", "doi")
    )
    return key if _may_fetch_abstract_pages(row) else key + _TWIN_ONLY_KEY_SUFFIX


def _fetch_abstract_recovery(row: sqlite3.Row) -> dict:
    """FETCH (worker): recover an abstract for a paper that has none.

    NETWORK ONLY — never touches the DB. Two channels, highest-precision
    first:
      1. **Preprint twin** (`preprint_abstract`): the arXiv / bioRxiv
         structured APIs serve the abstract unconditionally and clean.
      2. **Landing-page scrape**: Unpaywall OA locations + the candidate
         landing pages' `<meta>` tags.
    Returns the recovered abstract + reason + ledger lookup_key for the
    writer. The `arxiv` / `biorxiv` / `publisher` / `unpaywall` source clients
    enforce their own (polite) concurrency, so fanning this out stays polite
    regardless of the fetch-pool width.
    """
    from alma.core.utils import canonical_lookup_doi

    paper_id = str(row["id"])
    urls: list[str] = []
    for field in ("oa_url", "url"):
        value = str(row[field] or "").strip()
        if value and value not in urls:
            urls.append(value)

    doi = canonical_lookup_doi(str(row["doi"] or "")) or ""
    pages = _may_fetch_abstract_pages(row)
    if doi and pages:
        for value in _unpaywall_urls_for_doi(doi):
            if value and value not in urls:
                urls.append(value)

    lookup_key = _abstract_recovery_lookup_key(row)

    # Channel 1 — structured preprint-twin recovery (arXiv / bioRxiv).
    # Preprint servers expose clean abstracts with no paywall, so this
    # outranks landing-page scraping. Returns "" → fall through to channel 2.
    from alma.services.preprint_abstract import recover_preprint_abstract

    twin_abstract, twin_reason = recover_preprint_abstract(
        doi=doi,
        urls=urls,
    )
    if twin_abstract:
        return {
            "paper_id": paper_id,
            "abstract": twin_abstract,
            "reason": twin_reason,
            "lookup_key": lookup_key,
        }

    # Channel 2 — landing-page <meta>-tag scrape (oa_url / url / Unpaywall).
    abstract = ""
    reason = "no_candidate_urls" if pages else "pages_not_asked_older_tracked_paper"
    for url in urls if pages else []:
        if url.lower().endswith(".pdf"):
            continue
        fetched = _fetch_html_abstract(url)
        if not fetched:
            reason = "no_html_meta_abstract"
            continue
        abstract = fetched
        reason = "html_meta_abstract"
        break

    return {
        "paper_id": paper_id,
        "abstract": abstract,
        "reason": reason,
        "lookup_key": lookup_key,
    }


def _apply_abstract_recovery(conn: sqlite3.Connection, result: dict) -> tuple[str, list[str]]:
    """WRITE: fill the recovered abstract + stamp the abstract_recovery ledger.

    Caller OWNS the transaction (no `write_section` here) — the single-paper
    path wraps one call, the bulk pipeline wraps a whole batch. NO network.
    Returns ``(status, fields_filled)``.
    """
    from alma.application.ingest import merge_into_paper

    paper_id = str(result["paper_id"])
    abstract = str(result.get("abstract") or "")
    reason = str(result.get("reason") or "")
    lookup_key = str(result.get("lookup_key") or "")

    fields_filled: list[str] = []
    if abstract:
        fields_filled = [
            str(name)
            for name in merge_into_paper(
                conn, paper_id, {"abstract": abstract}, path="abstract_recovery", source="abstract_recovery"
            ).fields_filled
        ]
    if fields_filled:
        status_value = "enriched"
        retry: timedelta | None = None
    else:
        status_value = "unchanged"
        retry = UNCHANGED_RETRY_AFTER
    write_ledger(
        conn,
        paper_id=paper_id,
        source=ABSTRACT_RECOVERY_SOURCE,
        lookup_key=lookup_key,
        status=status_value,
        reason=reason,
        fields_filled=fields_filled,
        fields_key="abstract_recovery_v2",
        retry_after=retry,
    )
    return (status_value, fields_filled)


def schedule_pending_hydration_sweep(
    *,
    reason: str = "paper_insert",
    limit: int | None = None,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
    parent_job_id: str | None = None,
    start_after: timedelta | None = None,
) -> str | None:
    """Kick off an Activity-enveloped rehydration job in the background.

    ``start_after`` makes the sweep wait for a provider's retry clock
    (``scheduled`` in Activity until then; `job_envelope.schedule_with_envelope`).

    ``parent_job_id`` names the job whose writes asked for this sweep (an
    ingest path's operation), so Activity nests the sweep under it. When that
    job is a user's action (or descends from one), the sweep is part of the
    action (``user:<reason>``, `scheduler.follow_on_trigger`) and never yields
    to the user's own activity (118 ingest defect #11).

    Idempotent: if a job is already active for this operation key,
    returns its job_id without queueing a new one. Otherwise queues
    a fresh ``paper_metadata_rehydrate_*`` job through the canonical
    Activity envelope (:func:`core.job_envelope.schedule_with_envelope`)
    so on-add hydration shows up in the Activity tab and cancels
    cleanly.

    Returns the active or newly-queued job_id; returns None if the
    scheduler isn't importable (e.g., during tests or CLI tools).
    """
    from alma.api.scheduler import follow_on_trigger
    from alma.core.job_envelope import schedule_with_envelope, target_scoped_operation_key

    target_ids = normalize_id_list(target_paper_ids)
    if limit is None and reason == "paper_insert":
        target_limit = len(target_ids) or _AUTO_PAPER_INSERT_HYDRATION_LIMIT
        limit = max(1, min(_AUTO_PAPER_INSERT_HYDRATION_LIMIT, target_limit))
    bounded_limit = None if limit is None else max(1, min(int(limit), 100_000))
    if target_ids:
        queued_message = (
            "Paper metadata rehydration auto-queued for "
            f"{len(target_ids)} target paper(s)"
        )
    elif bounded_limit is not None:
        queued_message = (
            f"OpenAlex metadata rehydration auto-queued for up to {bounded_limit} paper(s)"
        )
    else:
        queued_message = "OpenAlex metadata rehydration auto-queued for all eligible papers"

    def _runner_factory(job_id: str) -> Callable[[], dict[str, Any]]:
        from alma.api.scheduler import (
            add_job_log,
            is_cancellation_requested,
            set_job_status,
        )

        def _runner() -> dict[str, Any]:
            return run_corpus_metadata_rehydration(
                job_id,
                limit=bounded_limit,
                force=False,
                target_paper_ids=target_ids,
                set_job_status=set_job_status,
                add_job_log=add_job_log,
                is_cancellation_requested=is_cancellation_requested,
            )

        return _runner

    return schedule_with_envelope(
        operation_key=target_scoped_operation_key(
            "papers.rehydrate_metadata:openalex:metadata",
            target_ids,
        ),
        job_id_prefix="paper_metadata_rehydrate",
        trigger_source=follow_on_trigger(reason, parent_job_id=parent_job_id),
        queued_message=queued_message,
        runner_factory=_runner_factory,
        parent_job_id=parent_job_id,
        log_message="Auto-queued by paper-insert hook",
        log_data={
            "limit": bounded_limit,
            "all_eligible": bounded_limit is None,
            "trigger_reason": reason,
            "target_paper_ids": target_ids,
            "target_count": len(target_ids),
        },
        extra_status_fields={
            "started_at": _utcnow_iso(),
            "processed": 0,
            "total": len(target_ids) or bounded_limit or 0,
        },
        start_after=start_after,
    )


def enqueue_pending_hydration(
    conn: sqlite3.Connection,
    paper_id: str,
    *,
    auto_schedule: bool = True,
) -> bool:
    """Mark a paper as needing hydration without fetching synchronously.

    Used by the canonical paper-insert sites (Library, Feed, Discovery)
    so a freshly-added row enters the rehydration/vector chain on the
    next sweep instead of waiting for the user to click a Settings
    button. Cheap: one INSERT OR IGNORE per relevant source the paper
    has, no HTTP, no OpenAlex projection check.

    When `auto_schedule=True` (the default) and at least one new pending
    ledger row was written, also schedules a background rehydration job
    through the same Activity envelope as the user-facing trigger —
    async, observable, idempotent against an already-running sweep.
    """
    _ensure_enrichment_status_table(conn)
    row = conn.execute(
        "SELECT id, openalex_id, doi, semantic_scholar_id, title, abstract, ingest_tier "
        "FROM papers WHERE id = ?",
        (paper_id,),
    ).fetchone()
    if row is None or not is_standalone_paper(conn, paper_id):
        return False
    # A LIGHT paper has no upkeep (ledger 106 step 1b): no ledger row, no sweep.
    # `paper_tiers.promote_to_full` enqueues it the moment it turns FULL.
    if row["ingest_tier"] != FULL_TIER:
        return False
    has_oa = bool(str(row["openalex_id"] or "").strip())
    has_doi = bool(str(row["doi"] or "").strip())
    has_s2 = bool(str(row["semantic_scholar_id"] or "").strip())
    has_title = bool(str(row["title"] or "").strip())
    needs_abstract = not bool(str(row["abstract"] or "").strip())
    # Phase 5 of `tasks/13_END_TO_END_HYDRATION_VECTOR_CHAIN.md`: a paper
    # with a title enters the pool even with no identifier. A paper with
    # neither has nothing for the rehydrator to grip; skip it.
    if not (has_oa or has_doi or has_s2 or has_title):
        return False
    queued = False
    now = _utcnow_iso()
    sources_to_queue: list[tuple[str, str, str]] = []
    # Title resolution is queued for exactly the papers Health counts as
    # `identity.unresolved` (one predicate, 118 ingest defect #3): no
    # identifier at all, or no channel to a vector (an OpenAlex id with no DOI
    # and no abstract). Phase 0 of the sweep then resolves them by title.
    if conn.execute(
        f"SELECT 1 FROM papers p WHERE p.id = ? AND {_title_resolution_need_sql()}", (paper_id,)
    ).fetchone():
        sources_to_queue.append((
            TITLE_RESOLUTION_SOURCE,
            "title_resolution_v1",
            f"title:{normalize_title_key(str(row['title'] or ''))}",
        ))
    if has_oa:
        sources_to_queue.append((
            OPENALEX_SOURCE,
            OPENALEX_WORKS_FIELDS_KEY,
            openalex_lookup_key(str(row["openalex_id"] or "")),
        ))
    if has_s2 or has_doi:
        sources_to_queue.append((
            S2_SOURCE,
            S2_FIELDS_KEY,
            _s2_lookup_key_for_values(
                str(row["semantic_scholar_id"] or ""),
                str(row["doi"] or ""),
            ),
        ))
    if has_doi and needs_abstract:
        sources_to_queue.append((
            CROSSREF_SOURCE,
            "crossref_v1",
            _crossref_lookup_key(str(row["doi"] or "")),
        ))
    for source, fields_key, lookup_key in sources_to_queue:
        existing = conn.execute(
            """
            SELECT status, lookup_key, fields_key
            FROM paper_enrichment_status
            WHERE paper_id = ? AND source = ? AND purpose = ?
            """,
            (paper_id, source, METADATA_PURPOSE),
        ).fetchone()
        # Same lookup, same field list: the row already owns this work, whatever
        # its state. Its own retry clock decides when it is due again. Resetting
        # it here (the old rule kept only enriched/terminal rows) turned every
        # re-delivery by Feed, author works or Discovery into a fresh fetch and a
        # fresh "queued" Health item (957 `unchanged` S2 rows were re-fetched
        # inside their 30-day cooldown on prod, audit 2026-11-06).
        if (
            existing is not None
            and str(existing["lookup_key"] or "") == lookup_key
            and str(existing["fields_key"] or "") == fields_key
        ):
            continue
        # New lookup, or a changed one (new identifier, new field list): due now.
        conn.execute(
            """
            INSERT INTO paper_enrichment_status (
                paper_id, source, purpose, lookup_key, fields_key, status, reason,
                fields_requested_json, fields_filled_json, attempts,
                last_attempt_at, next_retry_at, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, NULL, '[]', '[]', 0, NULL, NULL, ?)
            ON CONFLICT(paper_id, source, purpose) DO UPDATE SET
                lookup_key = excluded.lookup_key,
                fields_key = excluded.fields_key,
                status = excluded.status,
                reason = excluded.reason,
                fields_requested_json = excluded.fields_requested_json,
                fields_filled_json = excluded.fields_filled_json,
                attempts = excluded.attempts,
                last_attempt_at = excluded.last_attempt_at,
                next_retry_at = excluded.next_retry_at,
                updated_at = excluded.updated_at
            """,
            (paper_id, source, METADATA_PURPOSE, lookup_key, fields_key, PENDING_STATUS, now),
        )
        queued = True
    if queued and auto_schedule:
        # Fire-and-forget: idempotent against an already-active job. The
        # scheduler import is lazy so this helper stays callable from
        # CLI / test contexts where `alma.api.scheduler` isn't wired.
        #
        # Deferred past the writer gate: this hook runs from paper-insert
        # sites that sit INSIDE an open write transaction (e.g. the
        # author-backfill works-upsert section). The envelope persists job
        # status through the scheduler's OWN connection, which would block
        # on the very write lock the calling thread holds — a same-thread
        # self-deadlock (caught live 2026-06-05 in a thread dump, which
        # `py-spy dump` takes now).
        # run_after_gate_release runs it immediately when no gate is held.
        from alma.core.db_write import run_after_gate_release

        def _schedule() -> None:
            try:
                # COALESCING DISPATCHER (task-29 Checkpoint D). The paper is
                # already durably in `paper_enrichment_status` (above), so we kick
                # ONE ledger-draining sweep under the FIXED operation key instead
                # of a per-paper target-scoped job. N inserts upsert N ledger rows
                # but coalesce into a single dispatcher (`find_active_job` dedups
                # the fixed key), killing the 1,530-key / 1,557-job storm that
                # author-works expansion produced. No starvation: the OpenAlex
                # selector drains newest-first (`created_at DESC`), so this very
                # paper is serviced in the first chunk, not buried under backlog.
                schedule_pending_hydration_sweep(reason="paper_insert")
            except Exception as exc:
                logger.debug("auto schedule_pending_hydration_sweep skipped: %s", exc)

        # The ledger INSERTs above are STILL UNCOMMITTED on `conn`. Handing the
        # connection to `run_after_gate_release` is what makes that safe: inside
        # a gated unit it defers `_schedule` past the commit; on the importer's
        # standalone `_create_library_paper` path (no gate held, open implicit
        # txn) it commits `conn` first, so the write lock is free before the
        # envelope's Activity write needs it on the scheduler's own connection.
        # Without that, `_schedule` fired against our uncommitted rows, blocked
        # until `busy_timeout` expired, logged "database is locked" and DROPPED
        # the row — every Activity write in the ensuing sweep paid the same 5 s,
        # which is why `test_importer_create_paper_parity` took ~310 s.
        #
        # One sweep per write unit: the sweep drains the whole ledger, so a
        # 200-work unit needs one, not 200 `find_active_job` reads after commit.
        run_after_gate_release(
            _schedule,
            conn=conn,
            label="enqueue_pending_hydration",
            coalesce_key="pending_hydration_sweep",
        )
    return queued
