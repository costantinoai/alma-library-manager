"""Semantic Scholar SPECTER2 vector ingestion.

This module is the *vector* leg of the embedding chain. Its sole
external trigger is ``POST /paper/batch`` against Semantic Scholar to
retrieve SPECTER2 embeddings for papers that already carry a usable
``semantic_scholar_id`` or DOI. Metadata (``abstract``, ``doi``,
``year``, etc.) that arrives in the same batch response is persisted
opportunistically as a fill-only side-effect — free data we already
paid for, never used to overwrite a curated value.

Identity resolution (title-search rescue for papers without a usable
ID) is *not* this job's concern: it lives in
``alma.services.title_resolution`` and runs on its own cadence. A
paper that S2 cannot match here gets stamped ``unmatched`` /
``bad_local_doi`` and is left for the title-resolution sweep to
unblock; once that sweep writes a new identity, the trigger
``papers_clear_fetch_status_on_id_change`` drops the terminal status
and the next vector sweep picks the paper up cleanly.
"""

from __future__ import annotations

import json
import logging
import sqlite3
import time
from collections.abc import Callable
from datetime import timedelta

from alma.ai.embedding_sources import EMBEDDING_SOURCE_SEMANTIC_SCHOLAR
from alma.core.db_write import write_section
from alma.core.paper_tiers import maintained_paper_sql
from alma.core.time import utcnow
from alma.core.utils import (
    canonical_lookup_doi,
    normalize_doi,
    normalize_id_list,
    validate_doi_shape,
)
from alma.discovery import semantic_scholar

logger = logging.getLogger(__name__)

FETCH_SOURCE = EMBEDDING_SOURCE_SEMANTIC_SCHOLAR
# `bad_local_doi` is also terminal: it means the local DOI fails the
# registry-shape regex, so re-sending the same string produces the same
# 400. The status clears via `clear_terminal_fetch_status_for_paper`
# when the DOI is rewritten by hydration.
TERMINAL_FETCH_STATUSES = {
    "unmatched",
    "missing_vector",
    "lookup_error",
    "bad_local_doi",
}

# Per outer-run cap on papers processed. With chunk_size=250 and S2's
# 1.05 s/req gate, ~6 batches × 2.5 s ≈ 15–30 s wall-clock per outer
# run — short enough that any single uvicorn `--reload` only loses one
# chunk's worth of work, and the next continuation picks up cleanly.
# Operation key for the S2 backfill (42.6) — the background-governance tripwire
# and the Activity row use the same value.
_S2_BACKFILL_OPERATION_KEY = "ai.backfill_s2_vectors"

_PER_RUN_PAPERS = 1500

#: One local paper yields up to TWO S2 lookup ids (`semantic_scholar_id` and
#: `DOI:`), so the API's per-request id cap translates to half as many *papers*.
#: Conflating the two is why a "500 papers" batch setting silently emitted
#: 1 000 ids and got re-chunked behind the user's back.
LOOKUP_IDS_PER_PAPER = 2
DEFAULT_VECTOR_CHUNK_PAPERS = 250


def max_vector_chunk_papers() -> int:
    """Largest papers-per-chunk that keeps one request inside BOTH API caps.

    Derived from the transport's own `plan_paper_batch`, so the ETA
    (`services/eta.py`) and the runner read one source of truth. Vector-bearing
    rows are ~19 KB each, so in practice the 10 MB response cap binds before
    the 500-id cap does.
    """
    plan = semantic_scholar.plan_paper_batch(
        semantic_scholar.S2_MAX_PAPER_BATCH_IDS,
        fields=semantic_scholar.FIELDS,
    )
    return max(1, plan.chunk_size // LOOKUP_IDS_PER_PAPER)
# Self-rescheduling depth cap. 50 outer runs × 1500 papers = 75 000
# papers per click — generous and bounded so a stuck loop can't run
# away.
_MAX_CONTINUATION_DEPTH = 50


def _doi_from_s2(row: dict) -> str:
    """Return the canonical-lookup DOI from an S2 paper's externalIds."""
    external = row.get("externalIds") or {}
    return canonical_lookup_doi(str(external.get("DOI") or "")) or ""


def _lookup_ids_for_values(semantic_scholar_id: str, doi: str) -> list[str]:
    """Return S2 Graph API lookup ids for one identifier pair.

    DOIs are emitted via `canonical_lookup_doi` (lowercased / decoded)
    so the `_requested_id` round-trip on the response side compares
    apples to apples regardless of the original case in `papers.doi`.
    Malformed DOIs (failing `validate_doi_shape`) are intentionally
    dropped here — the caller marks them `bad_local_doi` instead of
    emitting a guaranteed-to-fail HTTP request.

    Both ids are emitted when present (s2_id AND DOI) ON PURPOSE — this is
    the lessons rule "try every identifier already known for a paper". S2
    paper ids are not stable (papers get merged and re-id'd upstream), so the
    DOI is the fallback that resolves a paper whose stored s2_id has gone
    stale. Sending both slightly lowers batch density (the same paper can come
    back twice, deduped response-side), but that robustness is worth more than
    the density — so task 11 deliberately did NOT trim the DOI here (B4).
    """
    # Spelling and validation: THE owner, `semantic_scholar.s2_lookup_ids`.
    # This job's ledger (`_lookup_key_for_values`) keys on these two ids only.
    return semantic_scholar.s2_lookup_ids(
        {"s2": semantic_scholar_id, "doi": doi}, namespaces=("s2", "doi")
    )


#: The ids that may take a slot the S2 id or the DOI leaves free, best first
#: (`semantic_scholar.S2_LOOKUP_ORDER`). S2 resolves them when its DOI lookup
#: fails (2026-12-01: 82 of 100 MAG-only papers known, DOIs "not found").
_SECOND_CHANCE_NAMESPACES = ("arxiv", "pmid", "pmcid", "mag")


def _lookup_ids_for_row(row: sqlite3.Row) -> list[str]:
    """Return S2 Graph API lookup ids for one local paper: at most `LOOKUP_IDS_PER_PAPER`.

    The S2 id and the DOI first; a slot either leaves free takes the paper's
    next id in `S2_LOOKUP_ORDER` (PubMed, PMC, MAG). The stored lookup key
    stays ``<s2 id>|<doi>``.
    """
    ids = _lookup_ids_for_values(
        str(row["semantic_scholar_id"] or ""),
        str(row["doi"] or ""),
    )
    if len(ids) < LOOKUP_IDS_PER_PAPER:
        extra = semantic_scholar.s2_lookup_ids(
            semantic_scholar.s2_lookup_namespaces(row), namespaces=_SECOND_CHANCE_NAMESPACES
        )
        ids = list(dict.fromkeys(ids + extra))[:LOOKUP_IDS_PER_PAPER]
    return ids


def _lookup_key_for_values(semantic_scholar_id: str, doi: str) -> str:
    """Stable per-paper lookup key for `publication_embedding_fetch_status`.

    Uses raw `lower(trim(...))` to match the SQL JOIN expression in the
    SELECT (which can't call Python helpers). External-API canonicalization
    (URL-decode, fragment strip) happens in `canonical_lookup_doi`,
    which is *not* applied here — the small mismatch only affects DOIs
    that carry trailing fragments, which are rare and self-heal on the
    next sweep when the upsert overwrites the prior key.
    """
    s2_id = str(semantic_scholar_id or "").strip().lower()
    doi_value = str(doi or "").strip().lower()
    return f"{s2_id}|{doi_value}"


def _lookup_key_for_row(row: sqlite3.Row) -> str:
    return _lookup_key_for_values(
        str(row["semantic_scholar_id"] or ""),
        str(row["doi"] or ""),
    )


def _lookup_status_for_s2_paper(row: sqlite3.Row, paper: dict, lookup_ids: list[str]) -> tuple[str, list[str]]:
    """Return the post-fetch lookup key and lookup IDs for status writes."""
    s2_id = str(row["semantic_scholar_id"] or "").strip() or str(paper.get("paperId") or "").strip()
    doi = str(row["doi"] or "").strip() or _doi_from_s2(paper)
    effective_lookup_ids = list(dict.fromkeys(lookup_ids + _lookup_ids_for_values(s2_id, doi)))
    return _lookup_key_for_values(s2_id, doi), effective_lookup_ids


def _ensure_fetch_status_table(conn: sqlite3.Connection) -> None:
    conn.execute(
        """CREATE TABLE IF NOT EXISTS publication_embedding_fetch_status (
            paper_id TEXT NOT NULL REFERENCES papers(id) ON DELETE CASCADE,
            model TEXT NOT NULL,
            source TEXT NOT NULL,
            status TEXT NOT NULL,
            reason TEXT,
            lookup_key TEXT,
            lookup_ids_json TEXT,
            attempts INTEGER NOT NULL DEFAULT 0,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (paper_id, model, source)
        )"""
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_embedding_fetch_status_model "
        "ON publication_embedding_fetch_status(model, source, status)"
    )


def _upsert_fetch_status(
    conn: sqlite3.Connection,
    *,
    row: sqlite3.Row,
    model: str,
    status: str,
    reason: str,
    lookup_ids: list[str],
    lookup_key: str | None = None,
) -> None:
    conn.execute(
        """
        INSERT INTO publication_embedding_fetch_status
            (paper_id, model, source, status, reason, lookup_key, lookup_ids_json, attempts, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?)
        ON CONFLICT(paper_id, model, source) DO UPDATE SET
            status = excluded.status,
            reason = excluded.reason,
            lookup_key = excluded.lookup_key,
            lookup_ids_json = excluded.lookup_ids_json,
            attempts = publication_embedding_fetch_status.attempts + 1,
            updated_at = excluded.updated_at
        """,
        (
            str(row["id"]),
            model,
            FETCH_SOURCE,
            status,
            reason,
            lookup_key or _lookup_key_for_row(row),
            json.dumps(lookup_ids),
            utcnow().isoformat(),
        ),
    )


def _clear_fetch_status(conn: sqlite3.Connection, *, paper_id: str, model: str) -> None:
    conn.execute(
        """
        DELETE FROM publication_embedding_fetch_status
        WHERE paper_id = ? AND model = ? AND source = ?
        """,
        (paper_id, model, FETCH_SOURCE),
    )


def store_s2_vector_answer(
    conn: sqlite3.Connection,
    *,
    row: sqlite3.Row,
    paper: dict,
    lookup_ids: list[str],
) -> str:
    """Settle the vector half of one Semantic Scholar answer for one paper.

    The one owner of "S2 answered for this paper; what about its vector?", for
    every caller that already holds an S2 ``/paper/batch`` answer: this vector
    job and the hydration sweep's S2 phase, which asks the same endpoint with
    the same projection when a paper is ingested (ledger 106 step 3b). Without
    it the sweep kept the vector but not the "no vector" answer, so the vector
    job asked S2 a second time for every new paper S2 has no vector for.

    Writes only; the caller holds the write unit. Returns ``"stored"`` (new or
    upgraded S2 vector), ``"present"`` (the S2 vector was already stored),
    ``"missing_vector"`` (S2 knows the paper but has no vector),
    ``"refused_vector"`` (S2 sent a vector that `vector_blob.validate_vector`
    refuses; recorded under the ``missing_vector`` status, which every selector
    and the local fill already treat as "no usable S2 vector", with the
    refusal reason) or ``"error"``.
    """
    model = semantic_scholar.S2_SPECTER2_MODEL
    paper_id = str(row["id"])
    status_lookup_key, status_lookup_ids = _lookup_status_for_s2_paper(row, paper, lookup_ids)
    vector, refusal = semantic_scholar.specter2_vector_admission(paper)
    # S2 sent a vector no reader can use: its own outcome, with the reason.
    if refusal is not None:
        logger.warning("S2 vector for %s refused: %s", paper_id, refusal)
        _upsert_fetch_status(
            conn,
            row=row,
            model=model,
            status="missing_vector",
            reason=f"Semantic Scholar's embedding.specter_v2 was refused: {refusal}",
            lookup_ids=status_lookup_ids,
            lookup_key=status_lookup_key,
        )
        return "refused_vector"
    if not vector:
        _upsert_fetch_status(
            conn,
            row=row,
            model=model,
            status="missing_vector",
            reason="Semantic Scholar returned the paper without embedding.specter_v2",
            lookup_ids=status_lookup_ids,
            lookup_key=status_lookup_key,
        )
        return "missing_vector"
    try:
        stored = semantic_scholar.upsert_specter2_vector(
            conn,
            paper_id,
            vector,
            source=EMBEDDING_SOURCE_SEMANTIC_SCHOLAR,
            created_at=utcnow().isoformat(),
        )
        _clear_fetch_status(conn, paper_id=paper_id, model=model)
        if stored:
            # Its co-authors' centroids follow, after the caller's unit (118 row 21).
            from alma.application.author_backfill import refresh_centroids_after_write

            refresh_centroids_after_write(conn, [paper_id], model=model)
    except Exception as exc:  # recorded as a retryable `error` row, never lost
        logger.warning("S2 vector store failed for %s: %s", paper_id, exc)
        _upsert_fetch_status(
            conn,
            row=row,
            model=model,
            status="error",
            reason=str(exc),
            lookup_ids=status_lookup_ids,
            lookup_key=status_lookup_key,
        )
        return "error"
    return "stored" if stored else "present"


def store_s2_no_match(
    conn: sqlite3.Connection,
    *,
    row: sqlite3.Row,
    lookup_ids: list[str],
    reason: str,
) -> None:
    """Record that Semantic Scholar has no paper for this row's lookup ids.

    Same terminal ``unmatched`` row the vector job writes, so a paper the
    hydration sweep already asked about is not asked again by the vector job.
    Cleared when the paper's identifiers change (trigger
    ``papers_clear_fetch_status_on_id_change``). Writes only.
    """
    _upsert_fetch_status(
        conn,
        row=row,
        model=semantic_scholar.S2_SPECTER2_MODEL,
        status="unmatched",
        reason=reason,
        lookup_ids=lookup_ids,
    )


def defer_s2_vector(
    conn: sqlite3.Connection,
    *,
    row: sqlite3.Row,
    lookup_ids: list[str],
    exc: Exception,
) -> timedelta:
    """Record that Semantic Scholar did not answer for this paper's vector.

    A failed request (a 429, a timeout, a 5xx) is never "no vector": the paper
    stays fetchable, its vector ledger row says why (``error``), and its S2
    enrichment row gets the retry clock of `retry_policy.source_error_retry`
    (S2's rate-limit window after a 429), which the hydration sweep's S2 phase
    honours. Health counts it as queued while that clock runs (118 ingest
    defect #12). Writes only; the caller holds the write unit. Returns the
    clock, for the caller to book the retry (:func:`schedule_vector_retry`).
    """
    from alma.core.fetch_outcome import SourceRequestError
    from alma.services.corpus_rehydrate import (
        RETRYABLE_STATUS,
        S2_FIELDS_KEY,
        S2_SOURCE,
        write_ledger,
    )
    from alma.services.retry_policy import TRANSIENT_RETRY_AFTER, source_error_retry

    if isinstance(exc, SourceRequestError):
        reason, retry_after = source_error_retry(exc)
    else:
        reason, retry_after = f"semantic_scholar_error:{type(exc).__name__}", TRANSIENT_RETRY_AFTER
    lookup_key = _lookup_key_for_row(row)
    _upsert_fetch_status(
        conn,
        row=row,
        model=semantic_scholar.S2_SPECTER2_MODEL,
        status="error",
        reason=reason,
        lookup_ids=lookup_ids,
        lookup_key=lookup_key,
    )
    write_ledger(
        conn,
        paper_id=str(row["id"]),
        source=S2_SOURCE,
        lookup_key=lookup_key,
        status=RETRYABLE_STATUS,
        reason=reason,
        fields_filled=[],
        fields_key=S2_FIELDS_KEY,
        retry_after=retry_after,
    )
    return retry_after


def schedule_vector_retry(
    paper_ids: list[str],
    *,
    retry_after: timedelta,
    parent_job_id: str | None = None,
) -> str | None:
    """Book the sweep that asks Semantic Scholar again when the clock is due.

    The deferred papers' hydration sweep (its S2 phase carries the vector),
    targeted, under ``parent_job_id`` in Activity, ``scheduled`` until
    ``retry_after`` has passed. Call it after the write unit, never inside one.
    """
    from alma.services.corpus_rehydrate import schedule_pending_hydration_sweep

    if not paper_ids:
        return None
    return schedule_pending_hydration_sweep(
        reason="s2_vector_retry",
        target_paper_ids=paper_ids,
        parent_job_id=parent_job_id,
        start_after=retry_after,
    )


def store_resolved_s2_vector(conn: sqlite3.Connection, *, paper_row, resolution) -> str | None:
    """Settle a paper's S2 vector from what the paper route already fetched.

    ``resolve_identities`` asks S2 ``/paper/batch`` with the full projection, so
    its S2 record carries ``embedding.specter_v2`` (or S2's "no vector"). The
    ingest writer that holds that ``Resolution`` passes it here, after it knows
    the local paper id, so the vector lands at ingest and the vector job never
    asks S2 again for it (ledger 106 step 3b; 118 ingest defect #5).

    ``paper_row`` is the paper's row as read before the write (``id``, ``doi``,
    ``semantic_scholar_id``). Writes only; the caller holds the write unit and
    has its co-author centroids refreshed by the vector owner when this
    returns ``"stored"``. Returns the :func:`store_s2_vector_answer` outcome,
    ``"unmatched"`` when every S2 id lookup answered "no", or ``None`` when S2
    said nothing final about the vector (not asked, a failed request, or a
    projection without the vector: the vector job asks later).
    """
    from alma.core.records import Presence

    record = resolution.record("semantic_scholar")
    if record is not None:
        if record.raw is None or record.vector.state not in (Presence.PRESENT, Presence.ABSENT):
            return None
        return store_s2_vector_answer(conn, row=paper_row, paper=record.raw, lookup_ids=[])
    s2_steps = [(step, outcome) for step, outcome in resolution.steps if step.startswith("s2:")]
    id_steps = [outcome for step, outcome in s2_steps if step != "s2:title"]
    if id_steps and all(outcome in ("not_found", "rejected") for _, outcome in s2_steps):
        store_s2_no_match(
            conn,
            row=paper_row,
            lookup_ids=[],
            reason="Semantic Scholar has no paper for this paper's ids (paper route at ingest)",
        )
        return "unmatched"
    return None


def store_candidate_s2_vector(conn: sqlite3.Connection, *, paper_id: str, candidate: dict) -> str | None:
    """Settle a paper's S2 vector from the retrieval candidate it was saved from.

    The Discovery slate saves candidates the retrieval lanes already fetched;
    an S2 candidate carries S2's vector as ``specter2_embedding`` (model
    ``specter2_model``). This hands it to :func:`store_s2_vector_answer`, so
    the slate stores it and clears the fetch-status row exactly as the vector
    job does. A candidate without a vector says nothing final: the bulk and
    recommendation lanes never ask S2 for the vector, so no ``missing_vector``
    is stamped and the vector job asks later. A vector of another model (a
    local one, from the frontier) is not an S2 vector and is not stored here.

    Writes only; the caller holds the write unit and refreshes centroids after
    it through the vector owner's hook when this returns ``"stored"``.
    Returns the :func:`store_s2_vector_answer` outcome or ``None``.
    """
    if str(candidate.get("specter2_model") or "").strip() != semantic_scholar.S2_SPECTER2_MODEL:
        return None
    vector = candidate.get("specter2_embedding")
    if not isinstance(vector, list) or not vector:
        return None
    found = conn.execute(
        "SELECT id, doi, semantic_scholar_id FROM papers WHERE id = ?", (paper_id,)
    ).fetchone()
    if found is None:
        return None
    row = {"id": found[0], "doi": found[1], "semantic_scholar_id": found[2]}
    paper = {"paperId": str(candidate.get("semantic_scholar_id") or ""), "embedding": {"vector": vector}}
    return store_s2_vector_answer(conn, row=row, paper=paper, lookup_ids=[])


def apply_s2_answer(
    conn: sqlite3.Connection,
    *,
    row: sqlite3.Row,
    paper: dict,
    lookup_ids: list[str],
    path: str,
) -> tuple[list[str], str]:
    """Merge one S2 ``/paper/batch`` answer into its paper, then settle its vector.

    The one owner for "S2 answered for a paper we hold": the metadata (ids,
    abstract, date, counters, TLDR, influential count, open copy) goes through
    THE paper writer in merge mode (`application.ingest.merge_into_paper`,
    fill-only, counters by max: S2 is not the authority for OpenAlex's columns);
    the vector, or S2's "no vector", through :func:`store_s2_vector_answer`,
    AFTER the metadata (a new S2 id or DOI fires the trigger that clears the
    vector ledger row). Writes only; the caller holds the write unit.

    Returns ``(fields_filled, vector_outcome)``.
    """
    from alma.application.ingest import merge_into_paper, s2_work

    merged = merge_into_paper(conn, str(row["id"]), s2_work(paper), path=path, source="semantic_scholar")
    filled = [str(name) for name in merged.fields_filled]
    # The DOI S2 gave may have folded this row into the paper that already had it
    # (`persist` merge mode): the vector belongs to the paper that stays.
    if merged.root_id and merged.root_id != str(row["id"]):
        row = conn.execute("SELECT * FROM papers WHERE id = ?", (merged.root_id,)).fetchone() or row
    return filled, store_s2_vector_answer(conn, row=row, paper=paper, lookup_ids=lookup_ids)


S2_STOP_TEXT = {
    "access_refused": "Semantic Scholar refused the API key (HTTP 401/403): check the key in Settings.",
    "field_contract": (
        "Semantic Scholar rejected a field this version asks for: this needs a fix in ALMa (please report)."
    ),
}
"""What the owner reads when S2 refuses the request itself (`IdentifierFetchOutcome.stopped`)."""


def _fetch_lookup_ids_resilient(
    lookup_ids: list[str],
    *,
    job_id: str,
    add_job_log: Callable[..., None],
    batch_label: str,
) -> tuple[dict[str, dict], dict[str, str], dict[str, semantic_scholar.SemanticScholarBatchError], str | None]:
    """Fetch lookup ids and isolate per-id failures.

    Returns fetched papers, terminal lookup errors, retryable lookup errors, and
    the reason S2 refused the request itself (``None`` normally). With a reason,
    no further request can succeed: the caller stops sending (`S2_STOP_TEXT`
    went to the job log here, once per refused call).
    Retryable errors must not be recorded as no-match terminal misses. Each
    retryable id maps to the request error it hit (``status_code`` 429 when S2
    rate-limited it), which :func:`defer_s2_vector` turns into the retry clock.

    The batching, the 10 MB split and the terminal/retryable classification all
    live in `semantic_scholar.fetch_vectors_for_identifiers` — this used to
    carry its own recursive-split copy of that logic, which meant two
    implementations of the same contract could drift (`CLAUDE.md` → "fix the
    primitive"). What stays here is the job-log narration, which is a service
    concern the transport must not know about.
    """
    deduped = [item for item in dict.fromkeys(lookup_ids) if item]
    if not deduped:
        return {}, {}, {}, None

    outcome = semantic_scholar.fetch_vectors_for_identifiers(deduped)

    if outcome.stopped:
        add_job_log(
            job_id,
            S2_STOP_TEXT.get(outcome.stopped, f"Semantic Scholar refused the request ({outcome.stopped})")
            + " Nothing more is sent in this run; the papers stay queued.",
            level="ERROR",
            step="s2_provider_stopped",
            data={"batch": batch_label, "reason": outcome.stopped, "requests": outcome.request_count},
        )
    elif outcome.retryable_ids:
        add_job_log(
            job_id,
            "S2/SPECTER2 vector fetch deferred by upstream service",
            level="WARNING",
            step="retryable_lookup_error",
            data={
                "batch": batch_label,
                "lookup_ids": len(outcome.retryable_ids),
                "requests": outcome.request_count,
            },
        )
        # Back off once so the next chunk does not walk straight into the same
        # congestion window.
        time.sleep(2)
    if outcome.not_found_ids:
        add_job_log(
            job_id,
            f"Semantic Scholar has no matching record for {len(outcome.not_found_ids)} lookup id(s)",
            level="INFO",
            step="lookup_no_match",
            data={"batch": batch_label, "count": len(outcome.not_found_ids),
                  "lookup_ids": sorted(outcome.not_found_ids)},
        )
    rejected = outcome.terminal_ids - outcome.not_found_ids
    if rejected:
        add_job_log(
            job_id,
            f"Semantic Scholar rejected {len(rejected)} lookup id(s)",
            level="WARNING",
            step="lookup_error",
            data={"batch": batch_label, "count": len(rejected), "lookup_ids": sorted(rejected)},
        )

    return (
        dict(outcome.rows_by_requested_id),
        {lookup_id: ("not found in Semantic Scholar" if lookup_id in outcome.not_found_ids
                     else "rejected by Semantic Scholar") for lookup_id in outcome.terminal_ids},
        {
            lookup_id: semantic_scholar.SemanticScholarBatchError(
                "rate limited by Semantic Scholar"
                if lookup_id in outcome.rate_limited_ids
                else "deferred by Semantic Scholar",
                status_code=429 if lookup_id in outcome.rate_limited_ids else None,
            )
            for lookup_id in outcome.retryable_ids
        },
        outcome.stopped,
    )


def run_s2_vector_backfill(
    job_id: str,
    *,
    limit: int = 200,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
    chunk_size: int = 250,
    set_job_status: Callable[..., None],
    add_job_log: Callable[..., None],
    is_cancellation_requested: Callable[[str], bool],
    continuation_depth: int = 0,
) -> None:
    """Fetch API-sourced S2 SPECTER2 vectors for known DOI/S2-backed papers.

    Self-rescheduling: ``limit`` is the SESSION cap (max papers across
    all continuations of this user click); each outer run processes at
    most ``_PER_RUN_PAPERS`` papers and queues a continuation when more
    eligible candidates remain. See module docstring.
    """
    from alma.api.deps import open_db_connection

    conn = open_db_connection()
    model = semantic_scholar.S2_SPECTER2_MODEL
    try:
        _ensure_fetch_status_table(conn)

        # 42.6: give scheduler/auto-triggered S2 runs the SAME background
        # governance the sibling network sweeps have — yield to the user
        # (paused_for_user) and honor the credit reserve. A user-triggered run
        # never yields (the tripwire checks trigger_source internally), so manual
        # "Fetch missing S2 vectors" clicks run to completion as before.
        from alma.api.scheduler import (
            BG_CREDIT_LIMIT as _BG_CREDIT_LIMIT,
        )
        from alma.api.scheduler import (
            get_job_trigger_source,
            make_background_cancel_check,
        )

        _trigger_source = get_job_trigger_source(job_id)
        _yield_sink: dict[str, str] = {}
        _is_cancelled = make_background_cancel_check(
            conn,
            job_id,
            _S2_BACKFILL_OPERATION_KEY,
            is_cancellation_requested,
            trigger_source=_trigger_source,
            sink=_yield_sink,
        )
        limit = max(1, min(int(limit or 200), 5000))
        # Per outer-run cap. Reload-resilience: each chunk is ~30 s
        # wall, so any single `--reload` only loses one chunk; the
        # continuation picks up off the eligibility query.
        inner_limit = min(limit, _PER_RUN_PAPERS)
        target_ids = normalize_id_list(target_paper_ids)
        target_clause = ""
        params: list[object] = []
        if target_ids:
            target_clause = f"AND p.id IN ({','.join('?' for _ in target_ids)})"
            params.extend(target_ids)
        # Order of work (owner): the owner's papers first (`work_priority`).
        from alma.services.work_priority import paper_priority_tier_sql, priority_tier_params

        params.extend(priority_tier_params())
        params.append(inner_limit)
        # The one rule (`s2_dispatch`): an id S2 can be asked with, no
        # S2-sourced vector yet (a local vector is upgradeable: S2's replaces
        # it), no final answer for the current ids, and no S2 retry clock
        # running. A paper S2 refused a moment ago waits for its clock.
        from alma.services.s2_dispatch import s2_vector_due_sql

        rows = conn.execute(
            f"""
            SELECT p.id, p.title, p.year, p.doi, p.semantic_scholar_id, p.pmid, p.pmcid, p.mag_id
            FROM papers p
            WHERE {s2_vector_due_sql("p")}
            AND {maintained_paper_sql("p")}
            {target_clause}
            ORDER BY {paper_priority_tier_sql("p")},
                     COALESCE(p.fetched_at, p.updated_at, p.created_at, '') DESC, p.id ASC
            LIMIT ?
            """,
            params,
        ).fetchall()

        total = len(rows)
        if total == 0:
            from alma.services.embedding_chain import (
                _count_s2_fetch_candidates,
                _count_s2_recheck_waiting,
            )

            # Nothing is due: say what still waits and for what, so "nothing to
            # do" is not read as "nothing left".
            on_clock = _count_s2_fetch_candidates(conn, target_paper_ids=target_ids or None) if not target_ids else 0
            later = _count_s2_recheck_waiting(conn) if not target_ids else 0
            parts = ["No papers are due at Semantic Scholar"]
            if on_clock:
                parts.append(f"{on_clock} wait for its retry time")
            if later:
                parts.append(
                    f"{later} paper{'s' if later != 1 else ''} it did not know or had no vector for "
                    f"{'are' if later != 1 else 'is'} asked again later"
                )
            set_job_status(
                job_id,
                status="completed",
                processed=0,
                total=0,
                message="; ".join(parts),
                finished_at=utcnow().isoformat(),
            )
            return

        set_job_status(
            job_id,
            status="running",
            processed=0,
            total=total,
            message=f"Fetching remote S2/SPECTER2 vectors for {total} papers",
        )

        paper_lookup_ids = {str(row["id"]): _lookup_ids_for_row(row) for row in rows}
        lookup_ids = [lookup_id for ids in paper_lookup_ids.values() for lookup_id in ids]

        lookup_ids = list(dict.fromkeys(lookup_ids))
        # `with_doi` reports DOIs that survived shape validation — i.e.
        # the count we'll actually send to S2. Pre-validation totals are
        # available via `with_doi_raw` for diagnostic comparison.
        validated_doi = sum(
            1 for row in rows if validate_doi_shape(str(row["doi"] or ""))
        )
        raw_doi = sum(
            1 for row in rows if normalize_doi(str(row["doi"] or ""))
        )
        add_job_log(
            job_id,
            "Prepared S2/SPECTER2 vector lookup",
            step="prepare",
            data={
                "papers": total,
                "lookup_ids": len(lookup_ids),
                "with_semantic_scholar_id": sum(1 for row in rows if str(row["semantic_scholar_id"] or "").strip()),
                "with_doi": validated_doi,
                "with_doi_raw": raw_doi,
                "with_bad_local_doi": raw_doi - validated_doi,
                "remote_fetch_only": True,
                "local_compute": False,
                "target_paper_ids": target_ids,
            },
        )

        processed = 0
        stored = 0
        missing = 0
        refused = 0
        unmatched = 0
        errors = 0
        lookup_failures = 0
        bad_local_doi = 0
        # `chunk_size` counts PAPERS, but the API's caps are on lookup IDs and
        # on response bytes — and one paper contributes up to two ids (s2_id +
        # DOI). So the papers-per-chunk ceiling is derived from the transport's
        # own declared plan rather than hard-coded here; a second copy of that
        # arithmetic is what let the old 500 setting emit 1 000 ids and quietly
        # re-chunk. `services/eta.py` reads the same plan, so the estimate and
        # the run can no longer disagree.
        chunk_size = max(1, min(int(chunk_size or DEFAULT_VECTOR_CHUNK_PAPERS), max_vector_chunk_papers()))

        for start in range(0, total, chunk_size):
            if _is_cancelled():
                if _yield_sink:
                    # Background yield (paused_for_user / credit_limit): RETRYABLE.
                    # Stamp 'completed' + abort_reason so the Health budget card can
                    # report the pause; unprocessed papers keep their eligibility
                    # (no terminal stamp). Re-arm the vector chain (41.2) so the idle
                    # drain resumes S2 once the app is idle — S2 has no durable
                    # pending rows, so without this the yielded work would be lost.
                    reason = _yield_sink.get("reason", "")
                    msg = _yield_sink.get("message", "S2 vector fetch paused for user activity")
                    payload: dict = {
                        "success": True,
                        "yielded": True,
                        "abort_reason": reason,
                        "processed": processed,
                    }
                    if reason == _BG_CREDIT_LIMIT:
                        from alma.core.http_sources import provider_remaining_credits

                        payload["openalex_credits_remaining"] = provider_remaining_credits("openalex")
                    try:
                        from alma.services.embedding_chain import mark_post_hydration_chain_pending

                        with write_section(conn, label="mark s2 chain pending"):
                            mark_post_hydration_chain_pending(conn)
                    except Exception as mark_exc:
                        logger.debug("s2 chain-pending marker not set: %s", mark_exc)
                    set_job_status(
                        job_id,
                        status="completed",
                        processed=processed,
                        total=total,
                        message=msg,
                        finished_at=utcnow().isoformat(),
                        result=payload,
                    )
                    add_job_log(job_id, msg, step=reason or "background_yield", data=payload)
                    return
                set_job_status(
                    job_id,
                    status="cancelled",
                    processed=processed,
                    total=total,
                    message="S2/SPECTER2 vector fetch cancelled",
                    finished_at=utcnow().isoformat(),
                )
                return

            batch_rows = rows[start:start + chunk_size]
            batch_lookup_ids_by_paper = {
                str(row["id"]): paper_lookup_ids.get(str(row["id"]), [])
                for row in batch_rows
            }
            batch_ids = [
                lookup_id
                for row in batch_rows
                for lookup_id in paper_lookup_ids.get(str(row["id"]), [])
            ]
            fetched, terminal_lookup_errors, retryable_lookup_errors, provider_stopped = _fetch_lookup_ids_resilient(
                batch_ids,
                job_id=job_id,
                add_job_log=add_job_log,
                batch_label=str(start),
            )
            lookup_errors = len(terminal_lookup_errors) + len(retryable_lookup_errors)
            errors += lookup_errors

            batch_stored_before = stored
            batch_missing_before = missing
            batch_refused_before = refused
            batch_unmatched_before = unmatched
            batch_lookup_failures_before = lookup_failures
            fetched_by_s2 = {
                str(paper.get("paperId") or "").strip(): paper
                for paper in fetched.values()
                if str(paper.get("paperId") or "").strip()
            }
            fetched_by_doi = {
                doi: paper
                for paper in fetched.values()
                if (doi := _doi_from_s2(paper))
            }
            fetched_by_request = {
                str(paper.get("_requested_id") or "").strip(): paper
                for paper in fetched.values()
                if str(paper.get("_requested_id") or "").strip()
            }

            batch_bad_local_doi_before = bad_local_doi
            # Network I/O for this chunk is done (_fetch_lookup_ids_resilient
            # above) — the per-row writes below are local-only, so the whole
            # window rides one writer-gated IMMEDIATE transaction (commit on
            # exit). Job-status / job-log calls stay OUTSIDE the section.
            with write_section(conn, label="s2_vectors batch"):
                for row in batch_rows:
                    paper_id = str(row["id"])
                    s2_id = str(row["semantic_scholar_id"] or "").strip()
                    # Match on the canonical-lookup DOI form so the
                    # response-side keys (which were also built from
                    # `canonical_lookup_doi`) round-trip cleanly. The local
                    # `papers.doi` may be mixed-case or URL-encoded; that
                    # cosmetic difference must not block a match.
                    doi = canonical_lookup_doi(str(row["doi"] or "")) or ""
                    processed += 1

                    # `bad_local_doi`: row has no s2_id and a DOI that
                    # fails the registry-shape regex. Sending it would
                    # produce a guaranteed-to-fail HTTP 400; the right
                    # remediation is fixing the import (DOI typo, fragment
                    # not stripped, etc.) — not retrying the same string.
                    # The status clears via
                    # `clear_terminal_fetch_status_for_paper` when the DOI
                    # is rewritten by hydration.
                    raw_local_doi = str(row["doi"] or "").strip()
                    if (
                        not s2_id
                        and raw_local_doi
                        and not validate_doi_shape(raw_local_doi)
                    ):
                        bad_local_doi += 1
                        _upsert_fetch_status(
                            conn,
                            row=row,
                            model=model,
                            status="bad_local_doi",
                            reason=(
                                "Local DOI fails registry-shape regex; "
                                "fix the import or rerun hydration to "
                                "rewrite the DOI before retrying."
                            ),
                            lookup_ids=batch_lookup_ids_by_paper.get(paper_id, []),
                        )
                        continue

                    paper = (fetched_by_s2.get(s2_id) if s2_id else None) or (
                        fetched_by_doi.get(doi) if doi else None
                    ) or (
                        fetched_by_request.get(semantic_scholar.s2_lookup_id("doi", doi) or "")
                        if doi
                        else None
                    ) or (
                        fetched_by_request.get(s2_id) if s2_id else None
                    )
                    if paper is None:
                        lookup_ids_for_paper = batch_lookup_ids_by_paper.get(paper_id, [])
                        retryable_for_paper = {
                            lookup_id: retryable_lookup_errors[lookup_id]
                            for lookup_id in lookup_ids_for_paper
                            if lookup_id in retryable_lookup_errors
                        }
                        terminal_for_paper = {
                            lookup_id: terminal_lookup_errors[lookup_id]
                            for lookup_id in lookup_ids_for_paper
                            if lookup_id in terminal_lookup_errors
                        }
                        if retryable_for_paper:
                            _upsert_fetch_status(
                                conn,
                                row=row,
                                model=model,
                                status="error",
                                reason=(
                                    "Semantic Scholar lookup was deferred by a retryable "
                                    f"batch/API error: {next(iter(retryable_for_paper.values()))}"
                                ),
                                lookup_ids=lookup_ids_for_paper,
                            )
                            continue
                        if terminal_for_paper:
                            # A terminal identifier includes a successful 200
                            # batch position whose row is null/absent. At the
                            # paper level that is a durable no-match, not a
                            # transport/contract error.
                            unmatched += 1
                            store_s2_no_match(
                                conn,
                                row=row,
                                reason=(
                                    "Semantic Scholar returned no paper for the "
                                    "current DOI/S2 lookup id: "
                                    f"{next(iter(terminal_for_paper.values()))}"
                                ),
                                lookup_ids=lookup_ids_for_paper,
                            )
                            continue
                        unmatched += 1
                        store_s2_no_match(
                            conn,
                            row=row,
                            reason="Semantic Scholar returned no paper for current DOI/S2 lookup ids",
                            lookup_ids=batch_lookup_ids_by_paper.get(paper_id, []),
                        )
                        # The title-resolution sweep
                        # (`alma.services.title_resolution`) handles the
                        # `unmatched` backlog on its own cadence; this job
                        # leaves the row stamped and moves on.
                        continue

                    lookup_ids_for_paper = batch_lookup_ids_by_paper.get(paper_id, [])
                    # Metadata (TLDR and influential count included: the
                    # projection already carries them) through THE paper
                    # writer, then the vector through its owner.
                    _filled, outcome = apply_s2_answer(
                        conn, row=row, paper=paper, lookup_ids=lookup_ids_for_paper, path="s2_vectors"
                    )
                    if outcome == "missing_vector":
                        missing += 1
                    elif outcome == "refused_vector":
                        refused += 1
                    elif outcome == "error":
                        errors += 1
                    elif outcome == "stored":
                        stored += 1

            # Co-author centroids: `store_s2_vector_answer` hooked them; they refresh
            # once after this section (`author_backfill.refresh_centroids_after_write`).
            add_job_log(
                job_id,
                "S2/SPECTER2 vector batch processed",
                step="batch",
                data={
                    "batch_start": start,
                    "paper_count": len(batch_rows),
                    "lookup_ids": len(batch_ids),
                    "fetched": len(fetched),
                    "stored": stored - batch_stored_before,
                    "missing_vectors": missing - batch_missing_before,
                    "refused_vectors": refused - batch_refused_before,
                    "unmatched_papers": unmatched - batch_unmatched_before,
                    "bad_local_doi": bad_local_doi - batch_bad_local_doi_before,
                    "terminal_lookup_failures": lookup_failures - batch_lookup_failures_before,
                    "lookup_errors": lookup_errors,
                    "processed_papers": processed,
                    "total_papers": total,
                    "remote_fetch_only": True,
                    "local_compute": False,
                },
            )
            set_job_status(
                job_id,
                status="running",
                processed=min(total, processed),
                total=total,
                errors=errors,
                message=(
                    f"S2 fetch only: stored {stored}, no vector {missing}, refused vector {refused}, "
                    f"unmatched {unmatched}, bad local DOI {bad_local_doi}, "
                    f"bad lookup {lookup_failures}, lookup errors {errors}"
                ),
            )
            if provider_stopped:
                # S2 refused the request itself (the job log says why): the
                # next chunk would be refused too. The papers stay queued.
                break

        set_job_status(
            job_id,
            status="completed",
            processed=total,
            total=total,
            errors=errors,
            message=(
                f"S2 fetch complete: stored {stored}, no vector {missing}, refused vector {refused}, "
                f"unmatched {unmatched}, bad local DOI {bad_local_doi}, "
                f"bad lookup {lookup_failures}, lookup errors {errors}"
            ),
            result={
                "processed": total,
                "stored": stored,
                "missing_vectors": missing,
                "refused_vectors": refused,
                "unmatched": unmatched,
                "bad_local_doi": bad_local_doi,
                "lookup_failures": lookup_failures,
                "errors": errors,
                "model": model,
                "target_paper_ids": target_ids,
            },
            finished_at=utcnow().isoformat(),
        )
        add_job_log(
            job_id,
            "S2/SPECTER2 vector fetch complete",
            step="summary",
            data={
                "stored": stored,
                "missing_vectors": missing,
                "refused_vectors": refused,
                "unmatched": unmatched,
                "bad_local_doi": bad_local_doi,
                "lookup_failures": lookup_failures,
                "errors": errors,
                "remote_fetch_only": True,
                "local_compute": False,
                "target_paper_ids": target_ids,
            },
        )

        # Self-rescheduling decision. Queue a continuation when:
        # - we made progress this run (at least one paper got a
        #   definitive state — vector stored or terminal status
        #   stamped; pure-error runs from a 429 storm short-circuit
        #   so the throttle can drain)
        # - more eligible candidates remain in the DB
        # - we still have session budget left (limit minus what we
        #   just processed)
        # - depth cap hasn't tripped (runaway guard)
        # - not cancelled
        from alma.services.embedding_chain import _count_s2_fetch_candidates

        made_progress = (
            stored + missing + refused + unmatched + lookup_failures + bad_local_doi
        ) > 0
        remaining_session_budget = max(0, limit - processed)
        remaining_eligible = _count_s2_fetch_candidates(
            conn, target_paper_ids=target_ids or None, due_only=True
        )
        will_continue = (
            not is_cancellation_requested(job_id)
            and made_progress
            and remaining_session_budget > 0
            and remaining_eligible > 0
            and continuation_depth < _MAX_CONTINUATION_DEPTH
        )

        if will_continue:
            # Defer the chain hook to the final continuation; queue
            # the next chunk with the parent's trigger_source so the
            # chain remains a single logical user click.
            from uuid import uuid4

            # Lazy import the wrapper to avoid the routes ↔ services
            # cycle (routes/ai.py imports this module).
            from alma.api.routes.ai import _run_s2_vector_backfill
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
            parent_chain_step = str(parent_status.get("chain_step") or "s2_fetch").strip()
            new_job_id = f"backfill_s2_vectors_{uuid4().hex[:8]}"
            status_kwargs = {
                "status": "queued",
                "operation_key": "ai.backfill_s2_vectors",
                "trigger_source": parent_source,
                "message": (
                    f"S2/SPECTER2 vector continuation queued "
                    f"({remaining_eligible} eligible, "
                    f"depth {continuation_depth + 1})"
                ),
                "started_at": utcnow().isoformat(),
            }
            if parent_chain_id:
                status_kwargs["chain_id"] = parent_chain_id
                status_kwargs["chain_step"] = parent_chain_step or "s2_fetch"
            _set_job_status(new_job_id, **status_kwargs)
            schedule_immediate(
                new_job_id,
                _run_s2_vector_backfill,
                new_job_id,
                remaining_session_budget,
                continuation_depth + 1,
                target_ids or None,
            )
            add_job_log(
                job_id,
                "S2 vector backfill continuation queued",
                step="continuation_queued",
                data={
                    "next_job_id": new_job_id,
                    "remaining_eligible": remaining_eligible,
                    "remaining_session_budget": remaining_session_budget,
                    "depth": continuation_depth + 1,
                    "trigger_source": parent_source,
                    "chain_id": parent_chain_id or None,
                },
            )
        else:
            # Final run of this user click. Fire the chain hook only
            # when *not* a manual Settings run — the per-button
            # contract is "do exactly what the label says." Auto /
            # per-insert / scheduler paths chain normally.
            try:
                from alma.api.scheduler import get_job_status, get_job_trigger_source
                from alma.services.embedding_chain import schedule_post_s2_chain

                trigger_source = get_job_trigger_source(job_id) or ""
                parent_status = get_job_status(job_id) or {}
                parent_chain_id = str(parent_status.get("chain_id") or "").strip()
                if trigger_source == "user":
                    add_job_log(
                        job_id,
                        "Skipped post-S2 chain: user-triggered run",
                        step="chain_post_s2_skipped",
                        data={"trigger_source": trigger_source},
                    )
                else:
                    chain = schedule_post_s2_chain(
                        conn,
                        chain_id=parent_chain_id or None,
                        trigger_reason="post_s2_fetch",
                        parent_trigger_source=trigger_source,
                        parent_job_id=job_id,
                        limit=remaining_session_budget or limit,
                        target_paper_ids=target_ids,
                    )
                    if chain.get("scheduled_jobs"):
                        chain_id = str(chain.get("chain_id") or "").strip()
                        if chain_id:
                            from alma.api.scheduler import set_job_status

                            set_job_status(
                                job_id,
                                chain_id=chain_id,
                                chain_step="s2_fetch",
                            )
                        add_job_log(
                            job_id,
                            "Chained local SPECTER2 fill auto-scheduled",
                            step="chain_post_s2",
                            data=chain,
                        )
            except Exception as exc:
                logger.debug("post-S2 chain skipped: %s", exc)
    except Exception as exc:
        logger.exception("S2 vector fetch failed: %s", exc)
        set_job_status(
            job_id,
            status="failed",
            message=f"S2/SPECTER2 vector fetch failed: {exc}",
            finished_at=utcnow().isoformat(),
        )
    finally:
        conn.close()
