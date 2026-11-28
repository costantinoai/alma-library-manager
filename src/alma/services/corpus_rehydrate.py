"""Corpus metadata rehydration jobs.

Repairs local paper metadata from authoritative external IDs while
keeping per-paper bookkeeping so reruns skip already-covered work.
"""

from __future__ import annotations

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
from alma.core.fetch_outcome import SourceRequestError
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
    search_works_by_title,
)
from alma.openalex.http import get_client
from alma.services.retry_policy import (
    TRANSIENT_RETRY_AFTER,
    UNCHANGED_RECHECK_AFTER,
    source_error_retry,
)

logger = logging.getLogger(__name__)

OPENALEX_SOURCE = "openalex"
S2_SOURCE = "semantic_scholar"
CROSSREF_SOURCE = "crossref"
DATACITE_SOURCE = "datacite"
ABSTRACT_RECOVERY_SOURCE = "abstract_recovery"
# Synthetic source used by `_resolve_identifiers_via_title`. Phase 4 of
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


def _title_resolution_need_sql() -> str:
    """Title resolution only helps a paper that has a title and no identifier yet."""
    return """(
        COALESCE(NULLIF(TRIM(p.title), ''), '') != ''
        AND COALESCE(NULLIF(TRIM(p.openalex_id), ''), '') = ''
        AND COALESCE(NULLIF(TRIM(p.doi), ''), '') = ''
        AND COALESCE(NULLIF(TRIM(p.semantic_scholar_id), ''), '') = ''
    )"""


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
    limit_clause = ""
    if limit is not None:
        params.append(max(1, int(limit)))
        limit_clause = "LIMIT ?"
    lookup_expr = (
        "lower(trim(COALESCE(p.semantic_scholar_id, ''))) || '|' || "
        "lower(trim(COALESCE(p.doi, '')))"
    )
    return conn.execute(
        f"""
        SELECT
            p.id,
            p.title,
            p.doi,
            p.semantic_scholar_id,
            p.abstract,
            es.status AS s2_status
        FROM papers p
        LEFT JOIN paper_enrichment_status es
          ON es.paper_id = p.id
         AND es.source = ?
         AND es.purpose = ?
        WHERE {maintained_paper_sql('p')}
          {target_clause}
          AND (
              COALESCE(NULLIF(TRIM(p.doi), ''), '') != ''
              OR COALESCE(NULLIF(TRIM(p.semantic_scholar_id), ''), '') != ''
          )
          AND (
              es.paper_id IS NULL
              OR COALESCE(es.lookup_key, '') != {lookup_expr}
              OR COALESCE(es.fields_key, '') != 's2_paper_v1'
              OR COALESCE(es.status, '') IN ('pending', 'queued')
              OR (
                  es.status IN ('{RETRYABLE_STATUS}', 'unchanged')
                  AND (es.next_retry_at IS NULL OR es.next_retry_at <= ?)
              )
              OR COALESCE(es.status, '') NOT IN (
                  'enriched', 'unchanged', 'terminal_no_match',
                  '{RETRYABLE_STATUS}', 'pending', 'queued'
              )
          )
        ORDER BY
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
    1,054). Reuses the SAME selectors the runner's preflight uses — no new SQL.
    """
    ids: set[str] = set()
    for row in _select_openalex_candidates(conn, limit=None):
        ids.add(str(row["id"]))
    for row in _select_s2_candidates(conn, limit=None):
        ids.add(str(row["id"]))
    ids.update(str(i) for i in _select_crossref_abstract_candidates(conn, limit=None))
    ids.update(str(i) for i in _select_abstract_recovery_candidates(conn, limit=None))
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
) -> Counter[str]:
    """Phase 1.5 — batched Semantic Scholar pass.

    Runs after the OpenAlex Phase 1 batched loop. For every paper with
    DOI or `semantic_scholar_id` whose S2 ledger row isn't already
    `enriched`/`terminal_no_match`, calls `fetch_papers_batch` in
    chunks of 100 and applies fill-only metadata via `_apply_s2_paper`
    (which also persists `tldr` + `influential_citation_count`).
    Writes an S2 ledger row per paper so reruns skip covered work.
    """
    from alma.discovery import semantic_scholar
    from alma.services.s2_vectors import (
        _fetch_lookup_ids_resilient,
        _lookup_ids_for_row,
        _lookup_key_for_row,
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
        fetched, terminal_lookup_errors, retryable_lookup_errors = _fetch_lookup_ids_resilient(
            lookup_ids,
            job_id=job_id,
            add_job_log=add_job_log,
            batch_label=f"s2_metadata:{start}",
        )

        # Index responses by paperId AND DOI for downstream matching.
        fetched_by_s2: dict[str, dict] = {}
        fetched_by_doi: dict[str, dict] = {}
        for paper in fetched.values():
            pid = str(paper.get("paperId") or "").strip()
            if pid:
                fetched_by_s2[pid] = paper
            doi = ""
            try:
                doi = str((paper.get("externalIds") or {}).get("DOI") or "").strip().lower()
            except Exception:
                doi = ""
            if doi:
                fetched_by_doi[doi] = paper

        summary["remote_calls"] += 1 if lookup_ids else 0
        vector_paper_ids: list[str] = []

        # Network I/O for this chunk is done (_fetch_lookup_ids_resilient
        # above) — the per-row writes below are local-only, so the whole
        # window rides one writer-gated IMMEDIATE transaction (commit on
        # exit). Job-status calls stay OUTSIDE the section: they write
        # through a separate connection and would contend with our lock.
        with write_section(conn, label="corpus_rehydrate s2 batch"):
            for row in chunk_rows:
                paper_id = str(row["id"])
                s2_id = str(row["semantic_scholar_id"] or "").strip()
                doi = str(row["doi"] or "").strip()
                paper = (
                    fetched_by_s2.get(s2_id) if s2_id else None
                ) or (
                    fetched_by_doi.get(doi.lower()) if doi else None
                )
                lookup_key = _lookup_key_for_row(row)
                if paper is None:
                    row_lookup_ids = paper_lookup_ids.get(paper_id, [])
                    retry_reason = next(
                        (
                            retryable_lookup_errors.get(item)
                            for item in row_lookup_ids
                            if retryable_lookup_errors.get(item)
                        ),
                        "",
                    )
                    if retry_reason:
                        write_ledger(
                            conn,
                            paper_id=paper_id,
                            source=S2_SOURCE,
                            lookup_key=lookup_key,
                            status=RETRYABLE_STATUS,
                            reason=retry_reason,
                            fields_filled=[],
                            fields_key="s2_paper_v1",
                            retry_after=TRANSIENT_RETRY_AFTER,
                        )
                        summary["retryable_error"] += 1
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
                        fields_key="s2_paper_v1",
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
                        fields_key="s2_paper_v1",
                        retry_after=TRANSIENT_RETRY_AFTER,
                    )
                    summary["retryable_error"] += 1
                    processed += 1
                    continue
                # The vector at ingest (ledger 106 step 3b): this answer already
                # carries `embedding.specter_v2`; `_apply_s2_paper` settles the
                # vector, or S2's "no vector", through the vector owner, so the
                # vector job has nothing left to ask S2 for these papers.
                if "specter2_vector" in fields_filled:
                    vector_paper_ids.append(paper_id)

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
                    fields_key="s2_paper_v1",
                    retry_after=retry,
                )
                processed += 1

        if vector_paper_ids:
            # After the section: the owner reads and averages with the gate
            # free, then writes the centroids its readers use (step 4b).
            from alma.application.author_backfill import refresh_centroids_for_papers

            try:
                summary["centroids_updated"] += refresh_centroids_for_papers(
                    conn, vector_paper_ids, model=semantic_scholar.S2_SPECTER2_MODEL
                )
            except Exception as exc:  # the vectors stay stored; the failure is logged loud
                logger.warning("centroid refresh after the S2 phase failed: %s", exc, exc_info=True)
                summary["centroid_refresh_failed"] += 1
                add_job_log(
                    job_id,
                    f"Author centroid refresh after the S2 batch failed: {exc}",
                    level="WARNING",
                    step="centroid_refresh_failed",
                )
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

    add_job_log(
        job_id,
        "Phase 1.5 batched S2 complete",
        step="s2_phase_done",
        data=dict(summary),
    )
    return summary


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
        """
        SELECT COUNT(*) AS c
        FROM paper_enrichment_status
        WHERE source = ?
          AND purpose = ?
          AND status = ?
          AND next_retry_at IS NOT NULL
          AND next_retry_at > ?
        """,
        (OPENALEX_SOURCE, METADATA_PURPOSE, RETRYABLE_STATUS, _utcnow_iso()),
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
    abstract_exhausted_row = conn.execute(
        f"""
        SELECT COUNT(*) AS c
        FROM papers p
        WHERE {maintained_paper_sql("p")}
          AND COALESCE(NULLIF(TRIM(p.openalex_id), ''), '') != ''
          AND COALESCE(NULLIF(TRIM(p.abstract), ''), '') = ''
          AND EXISTS (
              SELECT 1 FROM paper_enrichment_status es
              WHERE es.paper_id = p.id AND es.source = ? AND es.purpose = ?
                AND es.status IN ('unchanged', 'terminal_no_match', 'enriched')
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
    """Pick title-only papers whose identifiers haven't been resolved yet.

    A paper is in the pool iff:
    - it has a non-empty title;
    - it has none of `openalex_id` / `doi` / `semantic_scholar_id`;
    - the `paper_enrichment_status` row for `title_resolution` is not
      already `enriched` or `terminal_no_match` (sticky terminal states
      keep us from hammering the same dead-end title).

    Phase 4 of `tasks/13_END_TO_END_HYDRATION_VECTOR_CHAIN.md`.
    """
    bound = "" if limit is None else "LIMIT ?"
    params: list[Any] = [TITLE_RESOLUTION_SOURCE, METADATA_PURPOSE]
    target_ids = normalize_id_list(target_paper_ids)
    target_clause = ""
    if target_ids:
        target_clause = f"AND p.id IN ({','.join('?' for _ in target_ids)})"
        params.extend(target_ids)
    if limit is not None:
        params.append(int(limit))
    return list(
        conn.execute(
            f"""
            SELECT p.id, p.title, p.year,
                   p.openalex_id, p.doi, p.semantic_scholar_id, p.abstract
            FROM papers p
            LEFT JOIN paper_enrichment_status pes
              ON pes.paper_id = p.id
             AND pes.source = ?
             AND pes.purpose = ?
            WHERE {_title_resolution_need_sql()}
              {target_clause}
              AND (
                  pes.status IS NULL
                  OR pes.status NOT IN ('enriched', 'terminal_no_match')
              )
            {bound}
            """,
            params,
        ).fetchall()
    )


def _run_title_resolution_phase(
    conn: sqlite3.Connection,
    *,
    job_id: str,
    limit: int | None,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
    add_job_log: Callable[..., None],
    is_cancellation_requested: Callable[[str], bool],
) -> dict[str, int]:
    """Bulk identifier resolution for title-only papers (Phase 0).

    Decoupled fetch/write via the SAME staged title-resolution pipeline the
    standalone "Resolve missing identity" sweep uses
    (`title_resolution.run_title_resolution_pipeline`), so the free S2 stage
    and the paid OpenAlex fallback run as two INDEPENDENT concurrent source
    stages and the single writer batches its `write_section` flushes — one
    title-resolution engine across both ops (DRY; tasks/11 B5 + tasks/38).
    Every outcome is stamped in the `title_resolution` ledger, so a stale
    title leaves the pool. Returns a small summary the parent runner attaches
    to its own job result.
    """
    from alma.discovery import semantic_scholar
    from alma.services.title_resolution import (
        OPENALEX_FALLBACK_PER_RUN_BUDGET,
        _FallbackGate,
        run_title_resolution_pipeline,
    )

    candidates = _select_title_resolution_candidates(
        conn, limit=limit, target_paper_ids=target_paper_ids
    )
    summary = {"attempted": 0, "resolved": 0}
    if not candidates:
        return summary

    add_job_log(
        job_id,
        "Phase 0: title-resolution for title-only papers",
        step="title_resolution_prepare",
        data={"candidates": len(candidates)},
    )

    model = semantic_scholar.S2_SPECTER2_MODEL
    counters: dict[str, int] = {
        "resolved_via_openalex": 0,
        "resolved_via_s2": 0,
        "vectors_captured": 0,
        "no_match": 0,
        "errors": 0,
    }
    # Adaptive order, same policy as the standalone sweep: a user-facing
    # rehydrate (manual click or the onboarding-complete kick) with a healthy
    # budget resolves OpenAlex-first (~0.3 s/paper, user waiting); background
    # runs go free-S2-first (~6 s/paper).
    from alma.api.scheduler import (
        get_job_trigger_source as _get_trigger,
    )
    from alma.api.scheduler import (
        is_user_facing_trigger as _is_user_facing,
    )
    from alma.core.http_sources import RESERVED_USER_CALLS as _RESERVED
    from alma.openalex.http import SEARCH_COST_CREDITS
    from alma.openalex.http import get_client as _oa_client

    # One candidate = one ?search = SEARCH_COST_CREDITS budget units (see
    # openalex.http) — reserve in credit units, not paper counts.
    openalex_first = (
        _is_user_facing(_get_trigger(job_id))
        and not _oa_client().budget_drained(
            reserve=len(candidates) * SEARCH_COST_CREDITS + _RESERVED
        )
    )
    fallback_gate = _FallbackGate(OPENALEX_FALLBACK_PER_RUN_BUDGET)
    result = run_title_resolution_pipeline(
        candidates,
        conn=conn,
        model=model,
        counters=counters,
        fallback_gate=fallback_gate,
        is_cancelled=lambda: is_cancellation_requested(job_id),
        openalex_first=openalex_first,
    )
    summary["attempted"] = result.processed
    summary["resolved"] = counters["resolved_via_openalex"] + counters["resolved_via_s2"]

    add_job_log(
        job_id,
        "Phase 0 title-resolution complete",
        step="title_resolution_done",
        data={**summary, **counters},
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
            get_job_status as _get_job_status,
        )
        from alma.api.scheduler import (
            get_job_trigger_source as _get_trigger_source,
        )
        from alma.api.scheduler import (
            make_background_cancel_check,
        )

        _yield_sink: dict[str, str] = {}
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
                f"no_match={int(s2_summary.get('terminal_no_match', 0))}; "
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
                from alma.services.embedding_chain import chain_trigger_reason

                chain = schedule_post_hydration_chain(
                    conn,
                    trigger_reason=chain_trigger_reason(trigger_source, "post_hydration"),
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
# `hydrate_paper_metadata` is the canonical entry point for filling missing
# bibliographic fields on ONE local paper. It fans out OpenAlex → Semantic
# Scholar → Crossref by DOI, fill-only on every step, and stops once
# `abstract` is non-empty (the field local SPECTER2 actually requires).
# Used by the rehydration bulk runner AND by the canonical paper-insert
# sites so newly-added papers get hydrated without waiting for a manual
# corpus-maintenance click.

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
    """Fill-only paper UPDATE from a Semantic Scholar paper response.

    Wraps `services/s2_vectors._apply_s2_metadata` (which fills the
    canonical bibliographic fields) and ALSO persists `tldr` and
    `influential_citation_count` plus the free SPECTER2 vector from the
    same response — those are S2-only signals that the user asked us to
    capture everywhere we can ("enrich all possible").
    """
    from alma.services.s2_vectors import (
        _apply_s2_metadata as _s2_apply,
    )
    from alma.services.s2_vectors import store_s2_vector_answer

    before = _read_hydration_row(conn, paper_id)
    _s2_apply(conn, paper_id=paper_id, row=row, paper=paper)
    # tldr + influential_citation_count: S2 returns these in the same
    # batch projection so writing them is free. Mirrors
    # `s2_vectors.run_s2_vector_backfill` lines 507-519.
    tldr_obj = paper.get("tldr") if isinstance(paper, dict) else None
    tldr_text = ""
    if isinstance(tldr_obj, dict):
        tldr_text = str(tldr_obj.get("text") or "").strip()
    try:
        influential_count = int(paper.get("influentialCitationCount") or 0)
    except (TypeError, ValueError):
        influential_count = 0
    if tldr_text or influential_count > 0:
        from alma.core.paper_updates import fill_only_update_paper

        fill_only_update_paper(
            conn,
            paper_id,
            fill_fields={"tldr": tldr_text},
            max_int_fields={"influential_citation_count": influential_count},
        )
    # The vector, or S2's "no vector", through the vector owner, AFTER the
    # metadata write above: a new S2 id or DOI fires the trigger that clears
    # the paper's vector ledger row (ledger 106 step 3b).
    vector_stored = store_s2_vector_answer(conn, row=row, paper=paper, lookup_ids=[]) == "stored"
    after = _read_hydration_row(conn, paper_id)
    if before is None or after is None:
        return []
    filled: list[str] = []
    for field in (
        "abstract",
        "url",
        "doi",
        "publication_date",
        "year",
        "semantic_scholar_id",
        "semantic_scholar_corpus_id",
        "cited_by_count",
        "influential_citation_count",
        "tldr",
    ):
        if str(before[field] or "") != str(after[field] or ""):
            filled.append(field)
    if vector_stored:
        filled.append("specter2_vector")
    return filled


def _apply_crossref_candidate(
    conn: sqlite3.Connection, *, paper_id: str, candidate: dict
) -> list[str]:
    """Fill-only paper UPDATE from a Crossref candidate dict."""
    from alma.core.components import resolve_component
    from alma.core.paper_groups import record_paper_relations
    from alma.core.paper_updates import fill_only_update_paper
    from alma.core.utils import normalize_doi

    abstract = str(candidate.get("abstract") or "").strip()
    journal = str(candidate.get("journal") or "").strip()
    publication_date = str(candidate.get("publication_date") or "").strip()
    url = str(candidate.get("url") or "").strip()
    doi = normalize_doi(str(candidate.get("doi") or "")) or ""
    try:
        year = int(candidate.get("year")) if candidate.get("year") is not None else None
    except (TypeError, ValueError):
        year = None
    try:
        cited_by_count = int(candidate.get("cited_by_count") or 0)
    except (TypeError, ValueError):
        cited_by_count = 0

    # Phase-2 component linkage: a Crossref `is-supplement-to` relation can name
    # this work's parent paper. When that parent is already in the corpus, mark
    # + link the component so it leaves the Feed and shows under its parent.
    # component_type is fill-only (won't override a dataset typed at ingest);
    # parent_paper_id is fill-null (set-once link). No relation → both None,
    # skipped by fill_only_update_paper.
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

    filled = fill_only_update_paper(
        conn,
        paper_id,
        fill_fields={
            "abstract": abstract,
            "journal": journal,
            "publication_date": publication_date,
            "url": url,
            "doi": doi,
            "component_type": component_type,
        },
        fill_null_fields={"year": year, "parent_paper_id": parent_paper_id},
        max_int_fields={"cited_by_count": cited_by_count},
    )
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


def _has_any_identifier(row: sqlite3.Row) -> bool:
    """True iff the paper carries any identifier the source helpers can use."""
    return bool(
        str(row["openalex_id"] or "").strip()
        or str(row["doi"] or "").strip()
        or str(row["semantic_scholar_id"] or "").strip()
    )


def _resolve_identifiers_via_title(
    conn: sqlite3.Connection, paper_id: str, row: sqlite3.Row
) -> tuple[str, list[str]]:
    """Phase 0 of `hydrate_paper_metadata`: acquire an identifier when
    a title-only paper has none.

    Calls **OpenAlex** `/works?search=...` first because:

    - OpenAlex's polite pool (mailto-tagged, configured) gives us
      ~10 RPS with consistent latency and a 100 K/day soft cap per
      user — orders of magnitude more headroom than S2.
    - Semantic Scholar's `/paper/search` is throttled to 1 RPS even
      with an API key and shares an anonymous pool of 5 000 req /
      5 min. Hitting it first burns a budget we want to spend on the
      title-search rescue inside the vector backfill.

    Falls back to S2 only when OpenAlex returned nothing acceptable.
    The S2 search response carries `embedding.specter_v2` when present,
    but that vector is also recoverable via the resolved DOI / s2_id
    on the next vector-backfill pass — so calling S2 here isn't on
    the critical path.

    Accepts the top result iff title token Jaccard >= 0.92 AND
    |year_delta| <= 1 — same threshold as the title-search rescue
    inside `run_s2_vector_backfill` so a paper has one match contract
    end-to-end.

    On accept, fill-only writes any of `semantic_scholar_id` / `doi` /
    `openalex_id` the candidate offers; the existing OpenAlex / S2 /
    Crossref helpers downstream then run with the resolved id and pull
    full metadata. Records the outcome under `TITLE_RESOLUTION_SOURCE`
    so reruns skip resolved or terminal-no-match papers.

    Returns ``("skipped" | "enriched" | "unchanged" | "terminal_no_match" | "retryable_error", filled)``.
    """
    if _has_any_identifier(row):
        return ("skipped", [])
    title = str(row["title"] or "").strip()
    if not title:
        return ("skipped", [])

    from alma.core.utils import normalize_title_key as _norm_title_key

    # Skip if a recent terminal_no_match already exhausted this title.
    # The `unchanged` TTL applies to "we found a candidate but it gave
    # us no new fields"; for `terminal_no_match` we leave it sticky
    # until the title itself changes (handled below via `lookup_key`).
    lookup_key = f"title:{_norm_title_key(title)}"
    if not lookup_key.endswith(":") and len(lookup_key) > len("title:"):
        existing = conn.execute(
            """
            SELECT status, lookup_key
            FROM paper_enrichment_status
            WHERE paper_id = ? AND source = ? AND purpose = ?
            """,
            (paper_id, TITLE_RESOLUTION_SOURCE, METADATA_PURPOSE),
        ).fetchone()
        if existing and str(existing["lookup_key"]) == lookup_key:
            if str(existing["status"]) in TERMINAL_STATUSES:
                return (str(existing["status"]), [])

    try:
        local_year = int(row["year"]) if row["year"] is not None else None
    except (TypeError, ValueError):
        local_year = None

    from alma.services.title_resolution import (
        TITLE_RESOLUTION_MAX_RESULTS,
        TITLE_RESOLUTION_QUERY_MAX_CHARS,
        _accept_match,
    )

    query_text = title[:TITLE_RESOLUTION_QUERY_MAX_CHARS]

    def _accepts(cand_title: str, cand_year: int | None) -> tuple[bool, float]:
        # Thin closure over the canonical helper so the per-paper
        # local_title / local_year don't have to be threaded through
        # every call site below.
        return _accept_match(title, local_year, cand_title or "", cand_year)

    fields_filled: list[str] = []
    matched_via: str | None = None

    # 1) OpenAlex first. Polite pool (mailto-tagged, see
    #    `core.http_sources._POLICIES["openalex"]`) gives the largest
    #    rate budget and the most consistent latency, and OpenAlex
    #    indexes a much larger long tail than S2 for non-STEM venues.
    # A failed request is kept (never read as "no candidates"): it makes the
    # outcome retryable below instead of a sticky terminal_no_match.
    source_error: SourceRequestError | None = None
    try:
        oa_candidates = search_works_by_title(
            query_text, per_page=TITLE_RESOLUTION_MAX_RESULTS
        )
    except SourceRequestError as exc:
        logger.info("title-resolution: OpenAlex search failed for %s: %s", paper_id, exc)
        source_error = exc
        oa_candidates = []

    best_oa = None
    best_oa_score = 0.0
    for cand in oa_candidates:
        cand_title = str(cand.get("display_name") or "").strip()
        try:
            cand_year = (
                int(cand.get("publication_year"))
                if cand.get("publication_year") is not None
                else None
            )
        except (TypeError, ValueError):
            cand_year = None
        accept, score = _accepts(cand_title, cand_year)
        if accept and score > best_oa_score:
            best_oa = cand
            best_oa_score = score

    if best_oa is not None:
        # Reuse the standalone sweep's OpenAlex-match writer: fill id+doi AND
        # merge the FULL metadata the search already returned (B1 — so Phase 1
        # does NOT re-fetch the same work), stamping the OpenAlex enrichment
        # ledger `enriched`. One shared apply helper across both title resolvers
        # (DRY — tasks/11 B1/B5).
        from alma.services.title_resolution import _apply_openalex_title_match

        # OpenAlex search (network) is done — gate the fill+merge. In this
        # branch S2 is then skipped (the row now has an identifier), so no
        # network follows this write.
        with write_section(conn, label="title-resolution oa fill"):
            oa_fields, merged_into = _apply_openalex_title_match(conn, paper_id, best_oa)
        if merged_into is not None:
            # Same-openalex_id duplicate: _apply_openalex_title_match soft-merged
            # THIS row into its keeper (D3 — canonical_paper_id stamp, no hard
            # delete) so Feed / Discovery collapse to one card. Sticky terminal
            # keeps the now-hidden loser out of the candidate pool.
            with write_section(conn, label="title-resolution ledger"):
                write_ledger(
                    conn,
                    paper_id=paper_id,
                    source=TITLE_RESOLUTION_SOURCE,
                    lookup_key=lookup_key,
                    status="terminal_no_match",
                    reason=f"duplicate_merged:{merged_into}",
                    fields_filled=oa_fields,
                    fields_key="title_resolution_v1",
                )
            return ("terminal_no_match", oa_fields)
        for field in oa_fields:
            if field not in fields_filled:
                fields_filled.append(field)
        matched_via = f"oa_search:{best_oa_score:.2f}"

    # 2) Semantic Scholar — fallback only when OpenAlex didn't resolve.
    #    Skipping when OpenAlex already handed us identifiers saves a
    #    1-RPS budget call we'd rather spend on the title-search rescue
    #    inside the vector backfill (which has no OpenAlex equivalent).
    if not _has_any_identifier(
        conn.execute(
            "SELECT openalex_id, doi, semantic_scholar_id FROM papers WHERE id = ?",
            (paper_id,),
        ).fetchone()
    ):
        try:
            from alma.discovery import semantic_scholar

            # Purpose-built closest-title endpoint rather than relevance search:
            # one row instead of N, and it still carries `abstract` + the
            # SPECTER2 vector. Acceptance stays with the local Jaccard/year
            # contract in `_accepts` — S2's `matchScore` is unbounded and not
            # comparable across queries.
            _s2_row = semantic_scholar.match_paper_by_title(query_text)
            s2_candidates = (
                [c for c in (semantic_scholar.s2_to_candidate(_s2_row),) if c]
                if _s2_row
                else []
            )
        except SourceRequestError as exc:
            logger.info("title-resolution: S2 title match failed for %s: %s", paper_id, exc)
            source_error = source_error or exc
            s2_candidates = []

        best_s2 = None
        best_s2_score = 0.0
        for cand in s2_candidates:
            cand_title = str(cand.get("title") or "").strip()
            try:
                cand_year_raw = cand.get("year")
                cand_year = (
                    int(cand_year_raw) if cand_year_raw is not None else None
                )
            except (TypeError, ValueError):
                cand_year = None
            accept, score = _accepts(cand_title, cand_year)
            if accept and score > best_s2_score:
                best_s2 = cand
                best_s2_score = score

        if best_s2 is not None:
            from alma.core.utils import canonical_lookup_doi as _canonical

            new_s2_id = str(best_s2.get("semantic_scholar_id") or "").strip()
            new_doi = _canonical(str(best_s2.get("doi") or "")) or ""
            if new_s2_id or new_doi:
                # S2 search (network) is done — gate the short id fill (THE
                # writer, merge mode: fill-only).
                with write_section(conn, label="title-resolution s2 fill"):
                    changed = merge_into_paper(
                        conn,
                        paper_id,
                        {"semantic_scholar_id": new_s2_id, "doi": new_doi},
                        path="title_resolution",
                        source="semantic_scholar",
                    ).fields_filled
                for field in changed:
                    if field in ("semantic_scholar_id", "doi") and field not in fields_filled:
                        fields_filled.append(field)
                matched_via = (
                    matched_via + "+s2_search"
                    if matched_via
                    else f"s2_search:{best_s2_score:.2f}"
                )

    if fields_filled:
        status_value = "enriched"
        reason = f"title_match:{matched_via}" if matched_via else "title_match"
        retry: timedelta | None = None
    elif matched_via:
        # Found a candidate but neither side gave us a new identifier
        # the local row didn't already have. Keep retryable so a future
        # change in upstream coverage can fill in.
        status_value = "unchanged"
        reason = "title_match_no_new_ids"
        retry = UNCHANGED_RETRY_AFTER
    elif source_error is not None:
        # A source never answered: retry with a clock, never terminal.
        status_value = RETRYABLE_STATUS
        reason, retry = source_error_retry(source_error)
    else:
        status_value = "terminal_no_match"
        reason = "title_search_no_candidates_above_threshold"
        retry = None
    # All network done above — gate the ledger write.
    with write_section(conn, label="title-resolution ledger"):
        write_ledger(
            conn,
            paper_id=paper_id,
            source=TITLE_RESOLUTION_SOURCE,
            lookup_key=lookup_key,
            status=status_value,
            reason=reason,
            fields_filled=fields_filled,
            fields_key="title_resolution_v1",
            retry_after=retry,
        )
    return (status_value, fields_filled)


def _hydrate_via_openalex(conn: sqlite3.Connection, paper_id: str, row: sqlite3.Row) -> tuple[str, list[str]]:
    """Returns `(status, fields_filled)`."""
    work_id = _openalex_work_id(str(row["openalex_id"] or ""))
    if not work_id:
        return ("skipped", [])
    lookup_key = openalex_lookup_key(work_id)
    works_by_id, retryable, _ = _fetch_openalex_chunk([work_id])
    key = work_id.lower()
    if key in retryable or work_id in retryable:
        reason = retryable.get(work_id) or retryable.get(key) or "openalex_error"
        _upsert_enrichment_status(
            conn, paper_id=paper_id, lookup_key=lookup_key,
            status=RETRYABLE_STATUS, reason=reason,
            retry_after=TRANSIENT_RETRY_AFTER,
        )
        return (RETRYABLE_STATUS, [])
    raw_work = works_by_id.get(key)
    if raw_work is None:
        _upsert_enrichment_status(
            conn, paper_id=paper_id, lookup_key=lookup_key,
            status="terminal_no_match", reason="openalex_id_not_found",
        )
        return ("terminal_no_match", [])
    merged = merge_into_paper(conn, paper_id, _normalize_work(raw_work), path="rehydrate")
    fields_filled = [str(f) for f in merged.fields_filled]
    if fields_filled:
        status_value = "enriched"
        reason = f"filled:{len(fields_filled)}"
    else:
        status_value = "unchanged"
        reason = "no_local_improvements"
    _upsert_enrichment_status(
        conn, paper_id=paper_id, lookup_key=lookup_key,
        status=status_value, reason=reason, fields_filled=fields_filled,
        retry_after=UNCHANGED_RETRY_AFTER if status_value == "unchanged" else None,
    )
    return (status_value, fields_filled)


def _hydrate_via_s2(conn: sqlite3.Connection, paper_id: str, row: sqlite3.Row) -> tuple[str, list[str]]:
    """Try Semantic Scholar by paperId then DOI."""
    from alma.discovery import semantic_scholar
    from alma.services.s2_vectors import _lookup_ids_for_row, _lookup_key_for_row

    lookup_ids = _lookup_ids_for_row(row)
    lookup_key = _lookup_key_for_row(row)
    if not lookup_ids:
        return ("skipped", [])
    try:
        fetched = semantic_scholar.fetch_papers_batch(
            lookup_ids,
            batch_size=len(lookup_ids),
            raise_on_error=True,
        )
    except semantic_scholar.SemanticScholarBatchError as exc:
        status_code = getattr(exc, "status_code", None)
        retryable = (
            status_code is None
            or status_code in {401, 403, 408, 425, 429}
            or (status_code is not None and status_code >= 500)
        )
        if not retryable:
            write_ledger(
                conn, paper_id=paper_id, source=S2_SOURCE, lookup_key=lookup_key,
                status="terminal_no_match", reason=str(exc), fields_filled=[],
                fields_key="s2_paper_v1",
            )
            return ("terminal_no_match", [])
        write_ledger(
            conn, paper_id=paper_id, source=S2_SOURCE, lookup_key=lookup_key,
            status=RETRYABLE_STATUS, reason=str(exc), fields_filled=[],
            fields_key="s2_paper_v1", retry_after=TRANSIENT_RETRY_AFTER,
        )
        return (RETRYABLE_STATUS, [])
    except Exception as exc:
        write_ledger(
            conn, paper_id=paper_id, source=S2_SOURCE, lookup_key=lookup_key,
            status=RETRYABLE_STATUS, reason=str(exc), fields_filled=[],
            fields_key="s2_paper_v1", retry_after=TRANSIENT_RETRY_AFTER,
        )
        return (RETRYABLE_STATUS, [])
    paper = None
    s2_id = str(row["semantic_scholar_id"] or "").strip()
    doi = str(row["doi"] or "").strip()
    for candidate in fetched.values():
        cand_paper_id = str(candidate.get("paperId") or "").strip()
        cand_doi = ""
        try:
            cand_doi = str((candidate.get("externalIds") or {}).get("DOI") or "").strip()
        except Exception:
            cand_doi = ""
        if s2_id and cand_paper_id == s2_id:
            paper = candidate
            break
        if doi and cand_doi.lower() == doi.lower():
            paper = candidate
            break
    if paper is None:
        write_ledger(
            conn, paper_id=paper_id, source=S2_SOURCE, lookup_key=lookup_key,
            status="terminal_no_match", reason="s2_no_match", fields_filled=[],
            fields_key="s2_paper_v1",
        )
        return ("terminal_no_match", [])
    fields_filled = _apply_s2_paper(conn, paper_id=paper_id, row=row, paper=paper)
    if fields_filled:
        status_value = "enriched"
        reason = f"filled:{len(fields_filled)}"
        retry = None
    else:
        status_value = "unchanged"
        reason = "no_local_improvements"
        retry = UNCHANGED_RETRY_AFTER
    write_ledger(
        conn, paper_id=paper_id, source=S2_SOURCE, lookup_key=lookup_key,
        status=status_value, reason=reason, fields_filled=fields_filled,
        fields_key="s2_paper_v1", retry_after=retry,
    )
    return (status_value, fields_filled)


def _hydrate_via_crossref(conn: sqlite3.Connection, paper_id: str, row: sqlite3.Row) -> tuple[str, list[str]]:
    """Try Crossref by DOI."""
    from alma.core.utils import normalize_doi
    from alma.discovery.crossref import fetch_work_by_doi

    doi = normalize_doi(str(row["doi"] or "")) or ""
    if not doi:
        return ("skipped", [])
    lookup_key = _crossref_lookup_key(doi)
    try:
        candidate = fetch_work_by_doi(doi)
    except Exception as exc:
        write_ledger(
            conn, paper_id=paper_id, source=CROSSREF_SOURCE, lookup_key=lookup_key,
            status=RETRYABLE_STATUS, reason=str(exc), fields_filled=[],
            fields_key="crossref_v1", retry_after=TRANSIENT_RETRY_AFTER,
        )
        return (RETRYABLE_STATUS, [])
    if candidate is None:
        write_ledger(
            conn, paper_id=paper_id, source=CROSSREF_SOURCE, lookup_key=lookup_key,
            status="terminal_no_match", reason="crossref_doi_not_found",
            fields_filled=[], fields_key="crossref_v1",
        )
        return ("terminal_no_match", [])
    fields_filled = _apply_crossref_candidate(conn, paper_id=paper_id, candidate=candidate)
    if fields_filled:
        status_value = "enriched"
        reason = f"filled:{len(fields_filled)}"
        retry = None
    else:
        status_value = "unchanged"
        reason = "no_local_improvements"
        retry = UNCHANGED_RETRY_AFTER
    write_ledger(
        conn, paper_id=paper_id, source=CROSSREF_SOURCE, lookup_key=lookup_key,
        status=status_value, reason=reason, fields_filled=fields_filled,
        fields_key="crossref_v1", retry_after=retry,
    )
    return (status_value, fields_filled)


def _abstract_recovery_lookup_key(row: sqlite3.Row) -> str:
    """Fingerprint only local inputs; changing a URL/DOI immediately rearms."""

    return "|".join(
        str(row[field] or "").strip().lower() for field in ("oa_url", "url", "doi")
    )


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
    if doi:
        for value in _unpaywall_urls_for_doi(doi):
            if value and value not in urls:
                urls.append(value)

    lookup_key = _abstract_recovery_lookup_key(row)

    # Channel 1 — structured preprint-twin recovery (arXiv / bioRxiv).
    # Preprint servers expose clean abstracts with no paywall, so this
    # outranks landing-page scraping. Returns "" → fall through to channel 2.
    from alma.services.preprint_abstract import recover_preprint_abstract

    try:
        year_val = int(row["year"]) if row["year"] is not None else None
    except (TypeError, ValueError):
        year_val = None
    twin_abstract, twin_reason = recover_preprint_abstract(
        title=str(row["title"] or ""),
        year=year_val,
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
    reason = "no_candidate_urls"
    for url in urls:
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
    from alma.core.paper_updates import fill_only_update_paper

    paper_id = str(result["paper_id"])
    abstract = str(result.get("abstract") or "")
    reason = str(result.get("reason") or "")
    lookup_key = str(result.get("lookup_key") or "")

    fields_filled: list[str] = []
    if abstract:
        fields_filled = fill_only_update_paper(
            conn, paper_id, fill_fields={"abstract": abstract}
        )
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


def _hydrate_via_abstract_recovery(
    conn: sqlite3.Connection, paper_id: str, row: sqlite3.Row
) -> tuple[str, list[str]]:
    """Recover an abstract from public OA / publisher metadata (single paper).

    Safe default only: fetch known landing pages, parse standard metadata
    tags, and ask Unpaywall for OA locations when the app has a contact email.
    Scholar, Sci-Hub, and PDF parsing remain policy / dependency decisions
    outside this default path. Network OUTSIDE the gate, one gated write — the
    bulk Phase-3 path reuses the same `_fetch_abstract_recovery` /
    `_apply_abstract_recovery` halves through the fetch pipeline (DRY).
    """
    if _abstract_present(row):
        return ("skipped", [])
    result = _fetch_abstract_recovery(row)  # network OUTSIDE the gate
    with write_section(conn, label="abstract recovery"):
        return _apply_abstract_recovery(conn, result)


def hydrate_paper_metadata(
    conn: sqlite3.Connection,
    paper_id: str,
    *,
    sources: tuple[str, ...] = (
        OPENALEX_SOURCE,
        S2_SOURCE,
        CROSSREF_SOURCE,
        ABSTRACT_RECOVERY_SOURCE,
    ),
) -> dict[str, Any]:
    """Best-effort metadata hydration for ONE local paper.

    Fans out OpenAlex (by openalex_id) → Semantic Scholar (by paperId/DOI)
    → Crossref (by DOI), **fill-only on every step, every source runs**.
    Each source contributes whatever fields it has that the local row
    doesn't — abstract, journal, publication_date, citations, tldr,
    influential_citation_count, OA flags, biblio, keywords, etc. The
    helper does NOT short-circuit on abstract presence, because each
    source carries data the others don't (S2 has tldr + influential
    citation count; Crossref has the authoritative bibliographic
    metadata for some venues; OpenAlex has the topology). Per-source
    `paper_enrichment_status` rows let reruns skip work the ledger has
    already covered.

    Skipping by source happens only when the paper lacks the required
    identifier for that source (no openalex_id → skip OpenAlex; no
    DOI/s2_id → skip S2; no DOI → skip Crossref). Already-`enriched`
    or `terminal_no_match` ledger rows from a previous run also skip
    unless the source-specific lookup key has changed.
    """
    _ensure_enrichment_status_table(conn)
    row = _read_hydration_row(conn, paper_id)
    if row is None:
        return {
            "paper_id": paper_id,
            "exists": False,
            "sources_attempted": [],
            "sources_filled": [],
            "abstract_filled": False,
        }

    import time as _time

    summary: dict[str, Any] = {
        "paper_id": paper_id,
        "exists": True,
        "sources_attempted": [],
        "sources_filled": [],
        "fields_by_source": {},
        "abstract_filled": False,
        "abstract_already_present": _abstract_present(row),
        # Per-source wall-clock seconds — phase 7 of
        # `tasks/13_END_TO_END_HYDRATION_VECTOR_CHAIN.md`. Empty for any
        # source whose helper returned `skipped` (so a downstream
        # profiler can tell "didn't run" from "ran in 0 seconds").
        "wall_seconds_by_source": {},
    }

    # Phase 0: identifier resolution by title. Runs before the source
    # loop so a title-only paper acquires an openalex_id / DOI / s2_id
    # the source helpers can then use. Cheap no-op when the row already
    # carries any identifier.
    t0 = _time.perf_counter()
    pre_status, pre_filled = _resolve_identifiers_via_title(conn, paper_id, row)
    if pre_status not in ("skipped",):
        summary["wall_seconds_by_source"][TITLE_RESOLUTION_SOURCE] = round(
            _time.perf_counter() - t0, 4
        )
        summary["sources_attempted"].append(TITLE_RESOLUTION_SOURCE)
        if pre_filled:
            summary["sources_filled"].append(TITLE_RESOLUTION_SOURCE)
            summary["fields_by_source"][TITLE_RESOLUTION_SOURCE] = pre_filled
            # Re-read the row so the downstream loop sees the freshly
            # resolved identifiers.
            row = _read_hydration_row(conn, paper_id) or row

    for source in sources:
        # Re-read row each iteration so a downstream source sees the
        # fields a prior source already filled (avoids redundant writes
        # and lets the ledger note "no_local_improvements" correctly).
        row = _read_hydration_row(conn, paper_id) or row
        t_src = _time.perf_counter()
        if source == OPENALEX_SOURCE:
            status, filled = _hydrate_via_openalex(conn, paper_id, row)
        elif source == S2_SOURCE:
            status, filled = _hydrate_via_s2(conn, paper_id, row)
        elif source == CROSSREF_SOURCE:
            status, filled = _hydrate_via_crossref(conn, paper_id, row)
        elif source == ABSTRACT_RECOVERY_SOURCE:
            status, filled = _hydrate_via_abstract_recovery(conn, paper_id, row)
        else:
            continue
        if status == "skipped":
            continue
        summary["sources_attempted"].append(source)
        summary["wall_seconds_by_source"][source] = round(
            _time.perf_counter() - t_src, 4
        )
        if filled:
            summary["sources_filled"].append(source)
            summary["fields_by_source"][source] = filled

    final_row = _read_hydration_row(conn, paper_id)
    summary["abstract_filled"] = _abstract_present(final_row) and not summary["abstract_already_present"]
    summary["wall_seconds_total"] = round(
        sum(summary["wall_seconds_by_source"].values()), 4
    )
    return summary


def schedule_pending_hydration_sweep(
    *,
    reason: str = "paper_insert",
    limit: int | None = None,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
    parent_job_id: str | None = None,
) -> str | None:
    """Kick off an Activity-enveloped rehydration job in the background.

    ``parent_job_id`` names the job whose writes asked for this sweep (an
    ingest path's operation), so Activity nests the sweep under it.

    Idempotent: if a job is already active for this operation key,
    returns its job_id without queueing a new one. Otherwise queues
    a fresh ``paper_metadata_rehydrate_*`` job through the canonical
    Activity envelope (:func:`core.job_envelope.schedule_with_envelope`)
    so on-add hydration shows up in the Activity tab and cancels
    cleanly.

    Returns the active or newly-queued job_id; returns None if the
    scheduler isn't importable (e.g., during tests or CLI tools).
    """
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
        trigger_source=f"auto:{reason}",
        queued_message=queued_message,
        runner_factory=_runner_factory,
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
            **({"parent_job_id": parent_job_id} if parent_job_id else {}),
        },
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
    # Phase 5 of `tasks/13_END_TO_END_HYDRATION_VECTOR_CHAIN.md`:
    # title-only papers (no DOI / openalex_id / s2_id but a usable
    # title) also enter the pool — `_resolve_identifiers_via_title`
    # will try to acquire an identifier on the next sweep, and the
    # downstream OpenAlex / S2 / Crossref helpers run with whatever it
    # finds. A paper with neither identifier nor title has nothing for
    # the rehydrator to grip; skip it.
    if not (has_oa or has_doi or has_s2 or has_title):
        return False
    queued = False
    now = _utcnow_iso()
    sources_to_queue: list[tuple[str, str, str]] = []
    if not (has_oa or has_doi or has_s2) and has_title:
        # Title-only paper: queue under TITLE_RESOLUTION_SOURCE so the
        # sweep's per-paper dispatcher knows to try title resolution
        # first. The downstream sources will be queued automatically
        # once resolution lands an identifier.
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
            "s2_paper_v1",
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
