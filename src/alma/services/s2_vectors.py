"""Semantic Scholar SPECTER2 vectors: the owner of what one S2 answer means for a paper.

The S2 dispatcher (`s2_dispatch`) sends ``POST /paper/batch`` for stored
papers; this module owns the pieces it uses: the lookup ids of a paper and
its stored lookup key (``<s2 id>|<doi>``, lower-cased), the request with its
job-log narration, and the writes of one answer (metadata through the paper
writer, the vector or S2's "no vector" through :func:`store_s2_vector_answer`,
a deferral with its clock through :func:`defer_s2_vector`). Metadata that
arrives with the vector is persisted fill-only, never over a curated value.

Identity resolution (title-search rescue for papers without a usable
ID) is *not* this module's concern: it lives in
``alma.services.title_resolution`` and runs on its own cadence. A
paper that S2 cannot match gets stamped ``unmatched`` /
``bad_local_doi`` and is left for the title-resolution sweep to
unblock; once that sweep writes a new identity, the trigger
``papers_clear_fetch_status_on_id_change`` drops the terminal status
and the dispatcher asks again with the new ids.
"""

from __future__ import annotations

import json
import logging
import sqlite3
import time
from collections.abc import Callable
from datetime import timedelta

from alma.ai.embedding_sources import EMBEDDING_SOURCE_SEMANTIC_SCHOLAR
from alma.core.time import utcnow
from alma.core.utils import (
    canonical_lookup_doi,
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
    # This job's ledger (`lookup_key_for_values`) keys on these two ids only.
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


def lookup_key_for_values(semantic_scholar_id: str, doi: str) -> str:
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
    return lookup_key_for_values(
        str(row["semantic_scholar_id"] or ""),
        str(row["doi"] or ""),
    )


def _lookup_status_for_s2_paper(row: sqlite3.Row, paper: dict, lookup_ids: list[str]) -> tuple[str, list[str]]:
    """Return the post-fetch lookup key and lookup IDs for status writes."""
    s2_id = str(row["semantic_scholar_id"] or "").strip() or str(paper.get("paperId") or "").strip()
    doi = str(row["doi"] or "").strip() or _doi_from_s2(paper)
    effective_lookup_ids = list(dict.fromkeys(lookup_ids + _lookup_ids_for_values(s2_id, doi)))
    return lookup_key_for_values(s2_id, doi), effective_lookup_ids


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
    every caller that already holds an S2 ``/paper/batch`` answer: the S2
    dispatcher (`s2_dispatch`), the paper route at ingest and the retrieval
    lanes (ledger 106 step 3b). Without it a caller kept the vector but not the
    "no vector" answer, so S2 was asked a second time for every new paper it
    has no vector for.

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
    (S2's rate-limit window after a 429), which the S2 dispatcher honours and
    arms its alarm from (`s2_dispatch.arm_alarm`). Health counts it as queued while that clock runs (118 ingest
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

    The deferred papers' hydration sweep, targeted, under ``parent_job_id`` in
    Activity, ``scheduled`` until ``retry_after`` has passed; it wakes the S2
    dispatcher when it ends. Call it after the write unit, never inside one.
    Its last caller is the author vector pass, which ledger 120 step 6 moves
    onto the dispatcher; the dispatcher's own alarm needs no booked run.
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
