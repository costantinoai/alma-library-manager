"""Title-search-based identity resolution, on the one paper resolver.

Which papers: THE predicate `identity_unresolved_sql` (no identifier at all,
or no channel to a SPECTER2 vector), shared with Health's
``identity.unresolved`` and the hydration drain, so the drain queues exactly
what Health counts (118 ingest defect #3).

How: `application.ingest.resolve_identities`, the one paper resolver (ledger
106 item (ii)): the ids the paper has first (OpenAlex by DOI / id, S2 by the
best id), then the title steps. Order per run (`title_search_plan`, 2026-07-04
benchmark: OpenAlex ``?search`` ≈ 0.3 s/paper at $1.00/1k; S2
``/paper/search/match`` free but ≈ 1 RPS):

- **User-triggered run with a healthy budget: OpenAlex first.** The user is
  waiting; the budget is one search per paper, picked only when the remaining
  credits cover it plus the user reserve.
- **Background / low-budget run: S2 first.** Free; the paid OpenAlex search is
  capped at ``OPENALEX_FALLBACK_PER_RUN_BUDGET`` for the whole run (one
  `TitleSearchBudget` its workers share), each search checking the credit
  reserve first. A paper past the cap is stamped retryable, never terminal:
  OpenAlex never saw it.

On a match (token Jaccard ≥ 0.92, |Δyear| ≤ 1) the record is merged through
THE paper writer (`merge_into_paper`, fill-only), the S2 vector or S2's "no
vector" through its owner (`s2_vectors.store_resolved_s2_vector`), and the
OpenAlex / S2 metadata ledgers are stamped so the sweep does not ask again.

Chunks of papers run on a worker pool (`core.fetch_pipeline`): their id
lookups are batch requests, and a single writer (the job's thread) applies
results in batched ``write_section``s, so the writer gate is never held across
a network call.

Every attempt is stamped in the ``paper_enrichment_status`` ledger
(``title_resolution`` source): resolved → identifiers; genuine no-match →
sticky ``terminal_no_match``; rate-limit/error/budget → ``retryable_error``
with a clock. The predicate excludes those, so a stale title leaves the pool.

Self-rescheduling: each invocation processes at most
``TITLE_RESOLUTION_PER_RUN_BUDGET`` (500) papers OR ``_PER_RUN_SECONDS``
of wall-clock, whichever comes first. When eligible candidates remain AND
we made forward progress (processed > 0 — safe because every attempt is
stamped) AND we weren't cancelled AND ``continuation_depth <
_MAX_CONTINUATION_DEPTH``, the runner queues a continuation with the same
``operation_key`` and the parent's ``trigger_source``. A restart that
orphans a run mid-flight is healed by ``maintenance.resume_orphaned_sweeps``
at startup, so a user-initiated backlog drains without a re-click.
"""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Callable
from dataclasses import replace
from datetime import timedelta

from alma.ai.embedding_sources import EMBEDDING_SOURCE_SEMANTIC_SCHOLAR
from alma.application.ingest import (
    PaperIntent,
    Resolution,
    TitleSearchBudget,
    intent_for_paper,
    resolve_identities,
)
from alma.core.db_write import write_section
from alma.core.fetch_pipeline import (
    FetchError,
    FetchStage,
    PipelineResult,
    make_deadline,
    run_staged_fetch_pipeline,
)
from alma.core.paper_tiers import maintained_paper_sql
from alma.core.time import utcnow, utcnow_sql
from alma.core.utils import title_tokens as _title_tokens
from alma.core.utils import utcnow_iso as _utcnow_iso
from alma.discovery import semantic_scholar
from alma.openalex.client import normalize_openalex_work_id
from alma.services.retry_policy import TRANSIENT_RETRY_AFTER

logger = logging.getLogger(__name__)

# The `paper_enrichment_status` ledger source/purpose this sweep writes an
# outcome row under — the SAME values `corpus_rehydrate` uses for its Phase-0
# title resolver, so the two share one ledger contract (a resolved/no-match
# title stamped by either is honored by both).
_TITLE_RESOLUTION_SOURCE = "title_resolution"
_METADATA_PURPOSE = "metadata"
# Wall-clock budget for one outer run. With a concurrent fetch pool an outer
# run finishes well inside this; the deadline is the belt that caps the
# worst case so a uvicorn `--reload` can only ever orphan ≤ this much work
# (the continuation/resume then drains the rest). See `tasks/11`.
_PER_RUN_SECONDS = 75.0
# This sweep's canonical operation key (job-policy namespace `ai`). Used by the
# task-37 background-yield gate to exclude this op's own row from the
# "another operation is active?" check.
_TITLE_SWEEP_OPERATION_KEY = "ai.title_resolution_sweep"
# Worker width: each worker resolves one chunk of papers. Clamped down to the
# running job's `fanout_budget` by `bounded_thread_pool` (default 4 for the
# `ai` maintenance namespace); the run's one `TitleSearchBudget` caps the paid
# OpenAlex searches regardless of width, and the S2 client self-serialises to
# its 1 RPS.
_FETCH_WORKERS = 8

# Match threshold. Jaccard token-set on lowercased alpha-numeric
# tokens. Tight enough that a clean title-only match almost certainly
# identifies the same work, while leaving room for differing
# punctuation, articles, or acronym expansions.
TITLE_RESOLUTION_JACCARD_THRESHOLD = 0.92
TITLE_RESOLUTION_YEAR_DELTA = 1
# Per outer-run cap on papers attempted. S2 is free but
# 1 RPS; the `_PER_RUN_SECONDS` deadline is the effective cap per run and
# the continuation loop drains the rest.
TITLE_RESOLUTION_PER_RUN_BUDGET = 500
# Per outer-run cap on PAID OpenAlex `/works?search=` fallback calls
# ($0.001 each — 100 calls = $0.10 = 10% of the free daily budget). Papers
# past the cap are stamped retryable, not terminal, so the next run
# retries them.
OPENALEX_FALLBACK_PER_RUN_BUDGET = 100
# Self-rescheduling depth cap. 50 outer runs × 500 papers = 25 000
# papers per click — generous for any realistic backlog and bounded
# so a stuck loop can't run away.
_MAX_CONTINUATION_DEPTH = 50


def _jaccard(a: frozenset[str], b: frozenset[str]) -> float:
    if not a or not b:
        return 0.0
    union = a | b
    return len(a & b) / len(union) if union else 0.0


def _accept_match(
    local_title: str,
    local_year: int | None,
    cand_title: str,
    cand_year: int | None,
) -> tuple[bool, float]:
    """Score a candidate by Jaccard + year-delta. Returns (accept, score).

    Public helper — also imported by ``corpus_rehydrate.py`` so the
    rehydration-side title-resolution flow uses the same threshold
    semantics as the standalone sweep.
    """
    if not cand_title:
        return False, 0.0
    score = _jaccard(_title_tokens(local_title), _title_tokens(cand_title))
    if score < TITLE_RESOLUTION_JACCARD_THRESHOLD:
        return False, score
    if (
        local_year is not None
        and cand_year is not None
        and abs(local_year - cand_year) > TITLE_RESOLUTION_YEAR_DELTA
    ):
        return False, score
    return True, score


def _present(alias: str, column: str) -> str:
    return f"COALESCE(NULLIF(TRIM({alias}.{column}), ''), '') != ''"


#: The paper's S2 vector-fetch status for the S2 SPECTER2 model ('' when none);
#: correlated on the papers alias ``p``.
_FETCH_STATUS_SQL = f"""COALESCE((
            SELECT fs.status FROM publication_embedding_fetch_status fs
            WHERE fs.paper_id = p.id
              AND fs.model = '{semantic_scholar.S2_SPECTER2_MODEL}'
              AND fs.source = '{EMBEDDING_SOURCE_SEMANTIC_SCHOLAR}'
        ), '')"""


def identity_unresolved_sql(alias: str = "p") -> str:
    """THE predicate "this paper's identity is unresolved" (papers alias ``alias``, no binds).

    One definition for Health's ``identity.unresolved`` (count and drilldown),
    the title-resolution sweep, and the hydration sweep's Phase 0 (selector,
    the enqueue at ingest, the reconcile of pending rows), so what Health counts
    is exactly what the drain queues and works on (118 ingest defect #3). A
    maintained paper with a title is unresolved when

    - it has no identifier at all (no DOI, S2 id or OpenAlex id), or
    - it has no SPECTER2 vector and no channel to one: S2 cannot be asked
      (no DOI or S2 id, or S2 refused them: ``unmatched`` / ``bad_local_doi``)
      and there is no abstract for the local model. A paper with an OpenAlex
      id and no DOI is therefore NOT unresolved when it has an abstract;

    and title resolution has not reached a dead end for it: a sticky
    ``enriched`` / ``terminal_no_match`` stamp, or a retry clock still running
    (``next_retry_at`` is naive-UTC ISO, compared as text with ``strftime`` of
    ALMa's clock, as `core.paper_field_state.authorships_due_sql` does).
    """
    a = alias
    model = semantic_scholar.S2_SPECTER2_MODEL
    no_identifier = (
        f"NOT ({_present(a, 'doi')} OR {_present(a, 'semantic_scholar_id')} OR {_present(a, 'openalex_id')})"
    )
    s2_channel = f"""(({_present(a, 'doi')} OR {_present(a, 'semantic_scholar_id')})
            AND NOT EXISTS (
                SELECT 1 FROM publication_embedding_fetch_status fs
                WHERE fs.paper_id = {a}.id
                  AND fs.model = '{model}'
                  AND fs.source = '{EMBEDDING_SOURCE_SEMANTIC_SCHOLAR}'
                  AND fs.status IN ('unmatched', 'bad_local_doi')
            ))"""
    has_vector = f"""EXISTS (
            SELECT 1 FROM publication_embeddings pe
            WHERE pe.paper_id = {a}.id AND pe.model = '{model}'
        )"""
    return f"""({maintained_paper_sql(a)}
        AND {_present(a, 'title')}
        AND (
            {no_identifier}
            OR (NOT {has_vector} AND NOT {s2_channel} AND NOT {_present(a, 'abstract')})
        )
        AND NOT EXISTS (
            SELECT 1 FROM paper_enrichment_status tre
            WHERE tre.paper_id = {a}.id
              AND tre.source = '{_TITLE_RESOLUTION_SOURCE}'
              AND tre.purpose = '{_METADATA_PURPOSE}'
              AND (
                  tre.status IN ('enriched', 'terminal_no_match')
                  OR (
                      tre.status IN ('{_RETRYABLE_STATUS}', 'unchanged')
                      AND tre.next_retry_at IS NOT NULL
                      AND tre.next_retry_at > strftime('%Y-%m-%dT%H:%M:%f', {utcnow_sql()})
                  )
              )
        ))"""


def _count_remaining_eligible(conn: sqlite3.Connection, *, queued_only: bool = False) -> int:
    """Count papers `identity_unresolved_sql` holds (``queued_only``: and not tried yet).

    Not tried yet: the OpenAlex fetch is queued, or title resolution has not
    tried the paper (`corpus_rehydrate.source_untried_sql`; its selector takes a
    paper with no row, so the sweep and the drain will). A FULL ingest stamps
    the OpenAlex fetch as done, so the OpenAlex queue alone read a follow's
    no-DOI works as 72 unresolved while the follow's own sweep still had them
    in hand (118 row 29).
    """
    extra = ""
    if queued_only:
        from alma.services.corpus_rehydrate import queued_metadata_exists_sql, source_untried_sql

        extra = (
            f" AND ({queued_metadata_exists_sql('p')}"
            f" OR {source_untried_sql(_TITLE_RESOLUTION_SOURCE, 'p')})"
        )
    row = conn.execute(
        f"SELECT COUNT(*) AS c FROM papers p WHERE {identity_unresolved_sql('p')}{extra}"
    ).fetchone()
    return int(row["c"]) if row else 0


def count_remaining_eligible(
    conn: sqlite3.Connection, model: str | None = None, *, queued_only: bool = False
) -> int:
    """Public count of papers whose identity is unresolved (`identity_unresolved_sql`).

    The Health ``identity.unresolved`` count, the maintenance op's pending count,
    this op's drilldown and the hydration drain ALL read that one predicate, so
    the dimension reconciles with its repair op, its drilldown and the queue.
    ``model`` is accepted for the callers' signature and ignored: the vector a
    resolved identity unlocks is the S2 SPECTER2 one.

    ``queued_only`` restricts to the enqueued-but-never-attempted subset (41.3),
    so Health can show "N queued, runs when idle" for a fresh corpus.
    """
    del model
    return _count_remaining_eligible(conn, queued_only=queued_only)


def list_remaining_eligible(
    conn: sqlite3.Connection,
    model: str | None = None,
    *,
    limit: int = 20,
    offset: int = 0,
) -> list[sqlite3.Row]:
    """Paginated papers whose identity is unresolved: the drilldown behind Health's
    ``identity.unresolved`` (the same `identity_unresolved_sql` as the count and
    the runners). Rows carry ``paper_id``, title, date, authors, status, doi,
    openalex_id and the S2 vector-fetch status."""
    del model
    limit = max(1, min(int(limit), 100))
    offset = max(0, int(offset))
    return conn.execute(
        f"""
        SELECT p.id AS paper_id, p.title, p.publication_date, p.authors, p.status,
               p.doi, p.openalex_id, {_FETCH_STATUS_SQL} AS resolution_status
        FROM papers p
        WHERE {identity_unresolved_sql('p')}
        ORDER BY COALESCE(p.publication_date, '') DESC, p.title
        LIMIT ? OFFSET ?
        """,
        (limit, offset),
    ).fetchall()


# ----------------------------------------------------------------------
# The run: one paper resolver on the network side, one writer on the DB side.
#
# The network side is `application.ingest.resolve_identities`, the one paper
# resolver (ledger 106 item (ii)): ids first (OpenAlex by DOI / id, S2 by the
# best id, the return edge), then the title steps in the run's order, the paid
# OpenAlex search drawing on ONE budget the run's workers share. Chunks of
# papers run on a worker pool (`core.fetch_pipeline`), so their id lookups are
# batch requests; the single writer below (this thread) applies each chunk in
# batched `write_section`s, so the writer gate is never held across a call.
# ----------------------------------------------------------------------

# Per-paper title-resolution ledger fields key (versioned so a future field
# change re-opens the pool). Shared shape with corpus_rehydrate Phase 0.
_TITLE_LEDGER_FIELDS_KEY = "title_resolution_v1"
_RETRYABLE_STATUS = "retryable_error"
#: Papers per resolver call: their id lookups share one request per source.
_RESOLVE_CHUNK = 10
#: Chunks the writer applies in one `write_section`.
_WRITE_BATCH_CHUNKS = 5
#: Columns a candidate row carries (what `intent_for_paper` and the writer read).
_CANDIDATE_COLUMNS = (
    "p.id, p.title, p.year, p.doi, p.openalex_id, p.semantic_scholar_id, "
    "p.semantic_scholar_corpus_id, p.pmid, p.pmcid, p.mag_id, p.url, p.journal, "
    f"{_FETCH_STATUS_SQL} AS resolution_status"
)


def _title_ledger_key(title: str) -> str:
    """Ledger ``lookup_key`` for a title (so a changed title re-opens it)."""
    from alma.core.utils import normalize_title_key

    return f"title:{normalize_title_key(title or '')}"


def select_unresolved(
    conn: sqlite3.Connection,
    *,
    limit: int | None,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
) -> list[sqlite3.Row]:
    """The papers `identity_unresolved_sql` holds, oldest-dated last, up to ``limit``.

    The one selector of the standalone sweep and the hydration sweep's Phase 0.
    """
    from alma.core.utils import normalize_id_list

    params: list = []
    target_ids = normalize_id_list(target_paper_ids)
    target_clause = ""
    if target_ids:
        target_clause = f"AND p.id IN ({','.join('?' for _ in target_ids)})"
        params.extend(target_ids)
    limit_clause = ""
    if limit is not None:
        limit_clause = "LIMIT ?"
        params.append(max(1, int(limit)))
    return conn.execute(
        f"""
        SELECT {_CANDIDATE_COLUMNS}
        FROM papers p
        WHERE {identity_unresolved_sql('p')}
          {target_clause}
        ORDER BY COALESCE(p.publication_date, '') DESC, p.id
        {limit_clause}
        """,
        params,
    ).fetchall()


def title_search_plan(job_id: str, papers: int) -> tuple[bool, TitleSearchBudget]:
    """The source order and the paid-search budget of one run (adaptive order).

    A user-facing run (a manual click, the onboarding kick) whose remaining
    OpenAlex credits cover a search per paper plus the user reserve goes
    OpenAlex-first: the user is waiting, and the budget is one search per paper.
    Any other run goes S2-first (free) with the paid OpenAlex search capped at
    ``OPENALEX_FALLBACK_PER_RUN_BUDGET`` for the whole run, each search first
    checking that the credits stay above the user reserve. Returns
    ``(openalex_first, budget)``.
    """
    from alma.api.scheduler import get_job_trigger_source, is_user_facing_trigger
    from alma.core.http_sources import RESERVED_USER_CALLS
    from alma.openalex.http import SEARCH_COST_CREDITS, get_client

    if is_user_facing_trigger(get_job_trigger_source(job_id)) and not get_client().budget_drained(
        reserve=papers * SEARCH_COST_CREDITS + RESERVED_USER_CALLS
    ):
        return True, TitleSearchBudget(papers)
    return False, TitleSearchBudget(
        OPENALEX_FALLBACK_PER_RUN_BUDGET, credit_reserve=SEARCH_COST_CREDITS + RESERVED_USER_CALLS
    )


def _intent(row: sqlite3.Row) -> PaperIntent:
    """The resolver's intent for a candidate row; a DOI S2 refused as malformed is left out.

    A ``bad_local_doi`` is wrong, so it may not reject the title match that
    corrects it (`resolve_identities` rejects a candidate whose DOI contradicts
    the intent's).
    """
    intent = intent_for_paper(row)
    if str(row["resolution_status"] or "") == "bad_local_doi":
        intent.ids.pop("doi", None)
    return intent


def _resolve_chunk(
    rows: list[sqlite3.Row], *, budget: TitleSearchBudget, openalex_first: bool
) -> list[tuple[sqlite3.Row, Resolution]]:
    """NETWORK (worker): the one paper resolver for a chunk of candidates. No DB."""
    resolutions = resolve_identities(
        [_intent(row) for row in rows],
        observed_at=_utcnow_iso(),
        title_search_budget=budget,
        title_order="openalex_first" if openalex_first else "s2_first",
        want_s2_record=True,
    )
    return list(zip(rows, resolutions, strict=True))


def _stamp(
    conn: sqlite3.Connection,
    row: sqlite3.Row,
    status: str,
    reason: str,
    fields: list[str],
    retry_after: timedelta | None,
) -> None:
    from alma.services.corpus_rehydrate import write_ledger

    write_ledger(
        conn,
        paper_id=str(row["id"]),
        source=_TITLE_RESOLUTION_SOURCE,
        lookup_key=_title_ledger_key(str(row["title"] or "")),
        status=status,
        reason=reason,
        fields_filled=fields,
        fields_key=_TITLE_LEDGER_FIELDS_KEY,
        retry_after=retry_after,
    )


def _apply_resolution(
    conn: sqlite3.Connection, row: sqlite3.Row, res: Resolution, counters: dict[str, int]
) -> str | None:
    """WRITE: one paper's resolution, its vector and its ledger stamps. No network.

    - ``retryable`` (a source failed, the budget ran out): stamped with the
      failure's clock, never terminal;
    - ``not_found`` (every source answered no): sticky ``terminal_no_match``,
      and S2's "no paper" for the vector job when S2 was asked by id;
    - found, with an OpenAlex id another row owns: this row is the same paper,
      soft-merged into the owner (D3), stamped terminal ``duplicate_merged``;
    - found: merged through THE paper writer (`merge_into_paper`, fill-only),
      the vector or S2's "no vector" through the vector owner
      (`s2_vectors.store_resolved_s2_vector`), and the OpenAlex / S2 metadata
      ledgers stamped from what the record carried, so the hydration sweep does
      not ask the same question again;
    - found by OpenAlex while the Semantic Scholar lookup failed (a 429 on the
      title match): what OpenAlex gave is merged, but the paper is stamped
      retryable with the failure's clock, not ``enriched``. The S2 lookup is
      the only channel to a vector for a no-DOI work; a sticky stamp after a
      failed request dropped it for good (118 row 29: 71 of 119 S2 calls
      answered 429 on the Pi pilot). Only a lookup S2 answered is a known state.

    Returns the vector outcome (``"stored"`` when a vector was stored).
    """
    from alma.application.ingest import IngestItem, merge_into_paper
    from alma.services.corpus_rehydrate import (
        S2_FIELDS_KEY,
        S2_SOURCE,
        _upsert_enrichment_status,
        openalex_lookup_key,
        write_ledger,
    )
    from alma.services.s2_vectors import lookup_key_for_values, store_resolved_s2_vector

    paper_id = str(row["id"])
    status = res.status
    if status == "retryable":
        reason, retry_after = res.retry_reason()
        _stamp(conn, row, _RETRYABLE_STATUS, reason, [], retry_after)
        counters["errors"] += 1
        return None
    if status == "not_found":
        store_resolved_s2_vector(conn, paper_row=row, resolution=res)
        _stamp(conn, row, "terminal_no_match", "title_no_match", [], None)
        counters["no_match"] += 1
        return None

    oa = res.record("openalex")
    oa_id = normalize_openalex_work_id(str(oa.ids.get("openalex") or "")) if oa is not None else ""
    if oa_id:
        owner = conn.execute(
            "SELECT id FROM papers WHERE openalex_id = ? AND id <> ?", (oa_id, paper_id)
        ).fetchone()
        if owner is not None:
            # Same OpenAlex id, same paper: soft-merge THIS row into the owner
            # (D3, `canonical_paper_id` stamp, no hard delete) so Feed and
            # Discovery show one card. Writing the id here would trip the UNIQUE
            # index; the sticky terminal keeps the hidden row out of the pool.
            from alma.application.preprint_dedup import merge_duplicate_paper_rows

            owner_id = str(owner["id"])
            merge_duplicate_paper_rows(
                conn, loser_id=paper_id, keeper_id=owner_id, reason=f"duplicate_identity:{owner_id}"
            )
            _stamp(conn, row, "terminal_no_match", f"duplicate_merged:{owner_id}", [], None)
            counters["duplicate_merged"] += 1
            return None

    item = IngestItem.from_resolution(res, paper_id=paper_id)
    fields = [
        str(name)
        for name in merge_into_paper(
            conn, paper_id, item.work, path="title_resolution", source=item.source
        ).fields_filled
    ]
    after = conn.execute(
        "SELECT id, doi, openalex_id, semantic_scholar_id FROM papers WHERE id = ?", (paper_id,)
    ).fetchone()
    vector = store_resolved_s2_vector(conn, paper_row=after, resolution=res)
    if oa_id and normalize_openalex_work_id(str(after["openalex_id"] or "")) == oa_id:
        # The record is the full works projection: the sweep's OpenAlex phase
        # has nothing left to ask for this work.
        _upsert_enrichment_status(
            conn,
            paper_id=paper_id,
            lookup_key=openalex_lookup_key(oa_id),
            status="enriched",
            reason="title_resolution_inline_merge",
            fields_filled=fields,
        )
    if res.record("semantic_scholar") is not None:
        write_ledger(
            conn,
            paper_id=paper_id,
            source=S2_SOURCE,
            lookup_key=lookup_key_for_values(
                str(after["semantic_scholar_id"] or ""), str(after["doi"] or "")
            ),
            status="enriched",
            reason="title_resolution_inline_merge",
            fields_filled=fields,
            fields_key=S2_FIELDS_KEY,
        )
    counters["resolved_via_openalex" if oa is not None else "resolved_via_s2"] += 1
    if vector == "stored":
        counters["vectors_captured"] += 1
        fields.append("specter2_vector")
    if res.record("semantic_scholar") is None and any(
        outcome == "retryable" for step, outcome in res.steps if step.startswith("s2:")
    ):
        reason, retry_after = res.retry_reason()
        _stamp(conn, row, _RETRYABLE_STATUS, reason, fields, retry_after)
        counters["s2_deferred"] += 1
        return vector
    found = ",".join(step for step, outcome in res.steps if outcome == "found")
    _stamp(conn, row, "enriched", f"title_match:{found}", fields, None)
    return vector


def _write_title_results(
    conn: sqlite3.Connection, results: list, *, counters: dict[str, int]
) -> None:
    """WRITE (caller thread): apply a batch of resolved chunks in ONE ``write_section``.

    Every paper gets a ``title_resolution`` ledger row, so a dead-end title
    leaves the pool (`identity_unresolved_sql`). A chunk whose resolver raised
    is stamped retryable for each of its papers. Co-author centroids of the
    papers that gained a vector refresh after the section through the vector
    owner's hook (`author_backfill.refresh_centroids_after_write`). NO network here.
    """
    with write_section(conn, label="title resolution batch"):
        for chunk in results:
            if isinstance(chunk, FetchError):
                for row in chunk.item or []:
                    _stamp(conn, row, _RETRYABLE_STATUS, f"fetch_error:{chunk.error}", [],
                           TRANSIENT_RETRY_AFTER)
                    counters["errors"] += 1
                    counters["processed"] += 1
                continue
            for row, res in chunk:
                counters["processed"] += 1
                _apply_resolution(conn, row, res, counters)


def new_counters() -> dict[str, int]:
    """The counters one run reports (Activity result and progress message)."""
    return dict.fromkeys(
        ("processed", "resolved_via_openalex", "resolved_via_s2", "vectors_captured",
         "no_match", "duplicate_merged", "errors", "s2_deferred", "retry_booked", "not_reached"),
        0,
    )


def run_title_resolution_pipeline(
    rows: list,
    *,
    conn: sqlite3.Connection,
    counters: dict[str, int],
    budget: TitleSearchBudget,
    openalex_first: bool,
    is_cancelled: Callable[[], bool],
    on_progress: Callable[[int, int], None] | None = None,
    deadline: float | None = None,
    parent_job_id: str | None = None,
) -> PipelineResult:
    """Resolve ``rows`` through the one paper resolver, chunked on a worker pool.

    ONE definition of the title-resolution run, shared by the standalone sweep
    and the hydration sweep's Phase 0. The writer (`_write_title_results`)
    runs on THIS (caller) thread and owns every DB write; ``budget`` is shared
    by every worker, so the run never pays for more OpenAlex searches than it
    was given. ``processed`` in the result counts papers, not chunks.

    After the run, the papers a rate limit deferred for the first time get one
    targeted retry when their clock is due (`_book_rate_limited_retry`, under
    ``parent_job_id`` in Activity); a repeat deferral waits for the drain.

    ``deadline`` bounds the run: a chunk a worker takes after it is not asked
    (`core.fetch_pipeline`), so its papers stay untried, read as queued in
    Health, and the next run (the drain, a booked retry, the standalone
    sweep's continuation) takes them. ``not_reached`` counts them (118 row 31).
    """
    chunks = [rows[i : i + _RESOLVE_CHUNK] for i in range(0, len(rows), _RESOLVE_CHUNK)]
    stage = FetchStage(
        fetch_one=lambda chunk: _resolve_chunk(chunk, budget=budget, openalex_first=openalex_first),
        name="title_resolution",
        workers=_FETCH_WORKERS,
        thread_name_prefix="alma-title",
    )
    result = run_staged_fetch_pipeline(
        chunks,
        stages=[stage],
        write_batch=lambda batch: _write_title_results(conn, batch, counters=counters),
        batch_size=_WRITE_BATCH_CHUNKS,
        deadline=deadline,
        is_cancelled=is_cancelled,
        on_progress=(lambda _done, _total: on_progress(counters["processed"], len(rows)))
        if on_progress is not None
        else None,
    )
    counters["not_reached"] += max(0, len(rows) - counters["processed"])
    counters["retry_booked"] += _book_rate_limited_retry(
        conn, [str(row["id"]) for row in rows], parent_job_id=parent_job_id
    )
    return replace(result, processed=counters["processed"])


def _book_rate_limited_retry(
    conn: sqlite3.Connection, paper_ids: list[str], *, parent_job_id: str | None
) -> int:
    """Book one targeted hydration sweep for this run's first rate-limit deferrals.

    A title lookup a provider refused with a rate limit is stamped retryable
    with a short clock (`retry_policy.rate_limited_retry_after`). Without a
    booked run it waited for the unattended drain (every 6 h on a light
    profile), and Health counted it as unresolved once the clock ran out. One
    targeted sweep (Phase 0 takes the papers again) starts when the earliest
    clock is due, nested under the run in Activity; a paper deferred again
    (``attempts`` > 1) is left to the drain, so a lasting rate limit cannot
    loop. Reads only; call it outside any write unit. Returns the papers booked.
    """
    if not paper_ids:
        return 0
    rows = conn.execute(
        f"""
        SELECT paper_id, next_retry_at FROM paper_enrichment_status
        WHERE source = ? AND purpose = ? AND status = ?
          AND attempts = 1 AND reason LIKE '%rate_limited'
          AND next_retry_at IS NOT NULL
          AND paper_id IN ({",".join("?" for _ in paper_ids)})
        """,
        (_TITLE_RESOLUTION_SOURCE, _METADATA_PURPOSE, _RETRYABLE_STATUS, *paper_ids),
    ).fetchall()
    if not rows:
        return 0
    from datetime import datetime

    from alma.services.corpus_rehydrate import schedule_pending_hydration_sweep

    now = utcnow().replace(tzinfo=None)
    due = min(datetime.fromisoformat(str(r["next_retry_at"])).replace(tzinfo=None) for r in rows)
    schedule_pending_hydration_sweep(
        reason="title_resolution_retry",
        target_paper_ids=[str(r["paper_id"]) for r in rows],
        parent_job_id=parent_job_id,
        start_after=max(timedelta(seconds=1), due - now),
    )
    return len(rows)


def run_title_resolution_sweep(
    job_id: str,
    *,
    limit: int = 500,
    set_job_status: Callable[..., None],
    add_job_log: Callable[..., None],
    is_cancellation_requested: Callable[[str], bool],
    continuation_depth: int = 0,
) -> None:
    """Resolve the identity of the papers `identity_unresolved_sql` holds, by title.

    Through the one paper resolver (`run_title_resolution_pipeline`), in the
    run's adaptive order (`title_search_plan`). Bounded per outer run by
    ``min(limit, TITLE_RESOLUTION_PER_RUN_BUDGET)`` papers, the paid OpenAlex
    budget and ``_PER_RUN_SECONDS``. Self-reschedules a continuation job when
    more remain (see the module docstring).
    """
    from alma.api.deps import open_db_connection

    conn = open_db_connection()
    model = semantic_scholar.S2_SPECTER2_MODEL
    try:
        budget = max(1, min(int(limit or 500), TITLE_RESOLUTION_PER_RUN_BUDGET))

        rows = select_unresolved(conn, limit=budget)

        total = len(rows)
        if total == 0:
            set_job_status(
                job_id,
                status="completed",
                processed=0,
                total=0,
                message="No papers need title resolution",
                finished_at=utcnow().isoformat(),
            )
            return

        # Adaptive order (benchmarked 2026-07-04: OpenAlex ≈ 0.3 s/paper paid,
        # S2 ≈ 6 s/paper free), one paid-search budget for the whole run.
        openalex_first, search_budget = title_search_plan(job_id, total)
        order_label = "OpenAlex first, S2 fallback" if openalex_first else "S2 first, OpenAlex fallback"

        set_job_status(
            job_id,
            status="running",
            processed=0,
            total=total,
            message=f"Resolving identity for {total} papers ({order_label})",
        )
        add_job_log(
            job_id,
            "Prepared title-resolution sweep",
            step="prepare",
            data={
                "papers": total,
                "order": "openalex_first" if openalex_first else "s2_first",
                "run_budget": budget,
                "openalex_title_search_budget": total if openalex_first else OPENALEX_FALLBACK_PER_RUN_BUDGET,
                "continuation_depth": continuation_depth,
            },
        )

        # Network on the worker pool (the one paper resolver, chunk by chunk),
        # every write on this thread in batched write_sections: the writer
        # gate is never held across a call. The deadline caps the run so a
        # restart orphans at most ~_PER_RUN_SECONDS of work; the continuation
        # or the resume drains the rest.
        counters = new_counters()

        # Background governance (task 37 A/C): a BACKGROUND sweep yields the
        # moment the user does anything (pause) or the OpenAlex quota nears the
        # user reserve (credit_limit). ONE central tripwire feeds is_cancelled;
        # `yield_sink` captures the reason so we stamp the graceful, RETRYABLE
        # outcome below and skip the continuation (the idle healer re-drains it).
        # A user-triggered run never yields (background_yield_reason no-ops).
        from alma.api.scheduler import (
            BG_CREDIT_LIMIT as _BG_CREDIT_LIMIT,
        )
        from alma.api.scheduler import (
            get_job_trigger_source,
            make_background_cancel_check,
        )

        trigger_source = get_job_trigger_source(job_id)
        yield_sink: dict[str, str] = {}
        _is_cancelled = make_background_cancel_check(
            conn,
            job_id,
            _TITLE_SWEEP_OPERATION_KEY,
            is_cancellation_requested,
            trigger_source=trigger_source,
            sink=yield_sink,
        )

        def _progress(done: int, total_now: int) -> None:
            # Runs on THIS (writer) thread, between batched write_sections, so
            # the scheduler's own-connection status write never contends with a
            # held writer gate (the lessons rule on foreground/job status writes).
            set_job_status(
                job_id,
                status="running",
                processed=done,
                total=total_now,
                message=(
                    f"Title resolution: s2={counters['resolved_via_s2']}, "
                    f"openalex={counters['resolved_via_openalex']}, "
                    f"vectors={counters['vectors_captured']}"
                ),
            )

        pipeline_result = run_title_resolution_pipeline(
            rows,
            conn=conn,
            counters=counters,
            budget=search_budget,
            openalex_first=openalex_first,
            deadline=make_deadline(_PER_RUN_SECONDS),
            is_cancelled=_is_cancelled,
            on_progress=_progress,
            parent_job_id=job_id,
        )

        processed = pipeline_result.processed
        resolved_via_openalex = counters["resolved_via_openalex"]
        resolved_via_s2 = counters["resolved_via_s2"]
        vectors_captured = counters["vectors_captured"]
        openalex_fallback_calls = search_budget.calls
        openalex_rate_limited = search_budget.blocked

        # Stopped mid-pipeline (do NOT reschedule a continuation either way):
        if pipeline_result.cancelled:
            if yield_sink:
                # Graceful BACKGROUND yield — pause (user active) or credit_limit
                # (quota near the reserve). RETRYABLE: unprocessed papers stay
                # eligible and the idle healer re-drains them. We stamp 'completed'
                # (this run finished gracefully) and carry `abort_reason` +, for a
                # credit stop, the live remaining credits so the Health card can
                # report "last operation aborted due to credit limit (N left)".
                reason = yield_sink.get("reason", "")
                message = yield_sink.get("message", "Background sweep yielded")
                result_payload: dict = {
                    "success": True,
                    "yielded": True,
                    "abort_reason": reason,
                    "processed": processed,
                    "resolved_via_s2": resolved_via_s2,
                    "resolved_via_openalex_fallback": resolved_via_openalex,
                }
                if reason == _BG_CREDIT_LIMIT:
                    from alma.core.http_sources import provider_remaining_credits

                    result_payload["openalex_credits_remaining"] = provider_remaining_credits(
                        "openalex"
                    )
                set_job_status(
                    job_id,
                    status="completed",
                    processed=processed,
                    total=total,
                    message=message,
                    finished_at=utcnow().isoformat(),
                    result=result_payload,
                )
                add_job_log(job_id, message, step=reason or "background_yield", data=result_payload)
                return
            set_job_status(
                job_id,
                status="cancelled",
                processed=processed,
                total=total,
                message="Title resolution cancelled",
                finished_at=utcnow().isoformat(),
            )
            return

        # No final commit: every result's writes were committed inside the
        # pipeline's batched write_sections (gather-from-network → gated write),
        # so nothing is left pending here.

        # Self-rescheduling decision. Queue a continuation when:
        # - we made forward progress (processed > 0). Safe against infinite
        #   loops now that EVERY processed paper is stamped in the
        #   title-resolution ledger (resolved → has ids; no-match → sticky
        #   terminal; retryable → TTL'd), so the eligible pool strictly shrinks
        #   each run. This replaces the old `resolved > 0` guard, which stalled
        #   the whole sweep whenever a (now time-boxed) chunk hit a prefix of
        #   unresolvable titles.
        # - more eligible candidates remain (work to do)
        # - depth cap not tripped (runaway guard)
        # - not cancelled (don't re-fire after Cancel)
        remaining = _count_remaining_eligible(conn)
        cancelled = is_cancellation_requested(job_id)
        # One total budget across continuations: ``limit`` carries the REMAINING
        # session budget (the first run gets the user's full limit; each
        # continuation is handed limit−processed), so the whole logical run can
        # never resolve more than the original limit. Previously the continuation
        # re-passed the per-run budget, resetting the cap on every chunk.
        remaining_session = max(0, int(limit or 500) - processed)
        will_continue = (
            not cancelled
            and processed > 0
            and remaining > 0
            and remaining_session > 0
            and continuation_depth < _MAX_CONTINUATION_DEPTH
        )

        # 42.2: a run can "complete" having done nothing because it hit its
        # deadline sitting in provider throttling. Carry deadline_hit / dropped /
        # a no-progress warning so the message and the Health card tell the truth
        # instead of reporting a clean success.
        deadline_hit = bool(pipeline_result.deadline_hit)
        dropped = int(pipeline_result.dropped)
        no_progress_throttled = processed == 0 and (deadline_hit or openalex_rate_limited)
        result_data: dict = {
            "processed": processed,
            "resolved_via_s2": resolved_via_s2,
            "resolved_via_openalex_fallback": resolved_via_openalex,
            "vectors_captured": vectors_captured,
            "duplicate_merged": counters["duplicate_merged"],
            "openalex_fallback_calls": openalex_fallback_calls,
            "openalex_rate_limited": openalex_rate_limited,
            "remaining_eligible": remaining,
            "remaining_session_budget": remaining_session,
            "continuation_depth": continuation_depth,
            "deadline_hit": deadline_hit,
            "dropped_chunks": dropped,
            "model": model,
        }
        if no_progress_throttled:
            result_data["no_progress"] = True
            result_data["warning"] = (
                "OpenAlex / Semantic Scholar is throttling — this run made no "
                "progress. The papers stay eligible and will retry when the app "
                "is idle; try again later."
            )

        if will_continue:
            from uuid import uuid4

            # Lazy import the route wrapper to avoid the routes ↔
            # services cycle (routes/ai.py imports this module).
            from alma.api.routes.ai import _run_title_resolution_sweep
            from alma.api.scheduler import (
                get_job_status,
                get_job_trigger_source,
                schedule_immediate,
            )
            from alma.api.scheduler import (
                set_job_status as _set_job_status,
            )

            parent_source = get_job_trigger_source(job_id) or "auto:continuation"
            parent_status = get_job_status(job_id) or {}
            parent_chain_id = str(parent_status.get("chain_id") or "").strip()
            parent_chain_step = str(parent_status.get("chain_step") or "title_resolution").strip()
            new_job_id = f"title_resolution_{uuid4().hex[:8]}"
            status_kwargs = {
                "status": "queued",
                "operation_key": _TITLE_SWEEP_OPERATION_KEY,
                "trigger_source": parent_source,
                "message": (
                    f"Title resolution continuation queued "
                    f"({remaining} eligible, depth {continuation_depth + 1})"
                ),
                "started_at": utcnow().isoformat(),
            }
            if parent_chain_id:
                status_kwargs["chain_id"] = parent_chain_id
                status_kwargs["chain_step"] = parent_chain_step or "title_resolution"
            _set_job_status(new_job_id, **status_kwargs)
            schedule_immediate(
                new_job_id,
                _run_title_resolution_sweep,
                new_job_id,
                remaining_session,
                continuation_depth + 1,
            )
            result_data["continuation_job_id"] = new_job_id
            add_job_log(
                job_id,
                "Title resolution continuation queued",
                step="continuation_queued",
                data={
                    "next_job_id": new_job_id,
                    "remaining": remaining,
                    "depth": continuation_depth + 1,
                    "trigger_source": parent_source,
                    "chain_id": parent_chain_id or None,
                },
            )

        if no_progress_throttled:
            # 0 processed + throttled/deadline: do NOT report "complete" — say so.
            message = (
                f"Title resolution made no progress (provider throttling); "
                f"remaining={remaining} — will retry."
            )
        else:
            message = (
                f"Title resolution complete: "
                f"openalex={resolved_via_openalex}, "
                f"s2_fallback={resolved_via_s2}, "
                f"vectors={vectors_captured}, "
                f"remaining={remaining}"
            )
            if deadline_hit:
                message += ", deadline hit"
            if dropped:
                message += f", dropped={dropped}"
        if will_continue:
            message += ", continuation queued"

        set_job_status(
            job_id,
            status="completed",
            processed=processed,
            total=total,
            message=message,
            result=result_data,
            finished_at=utcnow().isoformat(),
        )
        add_job_log(
            job_id,
            "Title resolution sweep complete",
            step="summary",
            data=result_data,
        )
    except Exception as exc:
        logger.exception("Title resolution sweep failed: %s", exc)
        set_job_status(
            job_id,
            status="failed",
            message=f"Title resolution sweep failed: {exc}",
            finished_at=utcnow().isoformat(),
        )
    finally:
        conn.close()
