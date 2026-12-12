"""Shared embedding-computation worker used by API and scheduler flows."""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field

from alma.ai.embedding_sources import (
    EMBEDDING_SOURCE_LOCAL,
    EMBEDDING_SOURCE_SEMANTIC_SCHOLAR,
    source_for_provider_name,
)
from alma.core.db_write import write_section
from alma.core.operations.batch_outcome import batch_outcome
from alma.core.paper_tiers import maintained_paper_sql
from alma.core.time import utcnow
from alma.core.utils import normalize_id_list

logger = logging.getLogger(__name__)

FETCH_SOURCE_SEMANTIC_SCHOLAR = "semantic_scholar"


def prepare_publication_embedding_text(title: str, abstract: str) -> str:
    """Build the text sent to SPECTER2: canonical `title + [SEP] + abstract`.

    Noisy OpenAlex taxonomy labels stay out of it, as task 10 established:
    structured topics are ranking and display evidence, not vector text.
    """
    from alma.discovery.similarity import prepare_text_specter2

    return prepare_text_specter2(title or "", abstract or "")


#: The fill works in slices (ledger 121 step 4): one job embeds this many papers
#: or runs this long, ends, and the next slice starts after a short breath.
#: Whatever waits for quiet gets it every few minutes, and nothing is one job of
#: hours; the fill also stops at once when the owner uses the app.
FILL_SLICE_PAPERS = 2000
FILL_SLICE_SECONDS = 300.0
FILL_SLICE_PAUSE_S = 5.0
_FILL_OPERATION_KEY = "embeddings.local_specter2_fill"
#: The operation that computes again every local vector an older encoder made.
REENCODE_OPERATION_KEY = "embeddings.local_specter2_reencode"


def local_reencode_due_sql(alias: str = "p") -> tuple[str, list[str]]:
    """``(sql, params)``: the paper has a local vector its encoder did not make with the current encoder.

    The one definition of "computed again once" (`store_local_vectors` marks
    every vector it writes with `onnx_embedder.ENCODER`; a row with no mark or
    another one is due). A writer that changes a paper's text in place clears
    the mark of its local vector to make it due
    (`services.abstract_cleanup`). Semantic Scholar's rows are never due.
    """
    from alma.discovery.onnx_embedder import ENCODER
    from alma.discovery.semantic_scholar import S2_SPECTER2_MODEL

    sql = (
        "EXISTS (SELECT 1 FROM publication_embeddings due_pe "
        f"WHERE due_pe.paper_id = {alias}.id AND due_pe.model = ? AND due_pe.source = ? "
        "AND (due_pe.encoder IS NULL OR due_pe.encoder != ?))"
    )
    return sql, [S2_SPECTER2_MODEL, EMBEDDING_SOURCE_LOCAL, ENCODER]


#: The scopes of a local run. ``missing`` and ``missing_stale``: no vector for
#: the model (a paper with only another model's vector is missing too);
#: ``stale``: another model's vector but none for this one; ``reencode``: a
#: local vector an older encoder made; ``all``: every embeddable paper.
LOCAL_EMBED_SCOPES = ("missing", "missing_stale", "stale", "reencode", "all")
#: A paper whose local embedding failed this many times with the same title and
#: abstract is not tried again until its text changes (ledger 121 step 4): a
#: failing Library paper would otherwise be the first paper of every run.
LOCAL_EMBED_MAX_ATTEMPTS = 2
#: The reason a background fill on the CPU gives way to Semantic Scholar work.
YIELD_S2_DISPATCH = "s2_dispatch_live"


def _local_input_key_sql(alias: str = "p") -> str:
    """SQL for the text a local attempt used, as stored with its failure record.

    The raw title and abstract joined by a unit separator: any edit of either
    gives another key, so a failed paper is tried again once its text changes.
    :func:`_local_input_key` is the same value in Python.
    """
    return f"COALESCE({alias}.title, '') || char(31) || COALESCE({alias}.abstract, '')"


def _local_input_key(title: str | None, abstract: str | None) -> str:
    """The value of :func:`_local_input_key_sql` for one paper's stored text."""
    return f"{title or ''}\x1f{abstract or ''}"


def _local_embed_where(
    scope: str,
    *,
    model: str,
    target_paper_ids: list[str] | tuple[str, ...] | None,
    queued_only: bool,
    failed: bool,
) -> tuple[str, list[object]]:
    """``(sql, params)``: the WHERE predicate of :func:`local_embed_candidates` for papers ``p``.

    A paper is embeddable here when it is maintained (no component, no twin,
    no LIGHT paper: owner 2026-11-08), has a title and an abstract, and fits
    ``scope``. ``failed`` turns the last condition around: the papers left out
    because their embedding failed `LOCAL_EMBED_MAX_ATTEMPTS` times with their
    current text, for the run's log and for Health.
    """
    if scope not in LOCAL_EMBED_SCOPES:
        raise ValueError(
            f"Unknown local embedding scope {scope!r}; expected one of {LOCAL_EMBED_SCOPES}"
        )
    # What the scope asks of the paper's stored vectors.
    if scope in ("missing", "missing_stale"):
        scope_sql = "NOT EXISTS (SELECT 1 FROM publication_embeddings pe WHERE pe.paper_id = p.id AND pe.model = ?)"
        params: list[object] = [model]
    elif scope == "stale":
        scope_sql = (
            "EXISTS (SELECT 1 FROM publication_embeddings pe WHERE pe.paper_id = p.id AND pe.model <> ?) "
            "AND NOT EXISTS (SELECT 1 FROM publication_embeddings pe WHERE pe.paper_id = p.id AND pe.model = ?)"
        )
        params = [model, model]
    elif scope == "reencode":
        scope_sql, due_params = local_reencode_due_sql("p")
        params = list(due_params)
    else:
        scope_sql, params = "1 = 1", []
    clauses = [
        scope_sql,
        maintained_paper_sql("p"),
        "COALESCE(NULLIF(TRIM(p.title), ''), '') != ''",
        "COALESCE(NULLIF(TRIM(p.abstract), ''), '') != ''",
    ]
    # The run's own papers only, when it names them.
    target_ids = normalize_id_list(target_paper_ids)
    if target_ids:
        clauses.append(f"p.id IN ({','.join('?' for _ in target_ids)})")
        params.extend(target_ids)
    # Health's "queued" split: enqueued and never attempted (41.3).
    if queued_only:
        from alma.services.corpus_rehydrate import queued_metadata_exists_sql

        clauses.append(queued_metadata_exists_sql("p"))
    # A paper that failed too often with its current text waits for a new text.
    failed_sql = (
        "EXISTS (SELECT 1 FROM publication_embedding_fetch_status lfs "
        "WHERE lfs.paper_id = p.id AND lfs.model = ? AND lfs.source = ? "
        f"AND lfs.attempts >= ? AND lfs.lookup_key = {_local_input_key_sql('p')})"
    )
    clauses.append(failed_sql if failed else f"NOT {failed_sql}")
    params.extend([model, EMBEDDING_SOURCE_LOCAL, LOCAL_EMBED_MAX_ATTEMPTS])
    return " AND ".join(f"({c})" for c in clauses), params


def local_embed_candidates(
    conn: sqlite3.Connection,
    *,
    scope: str,
    model: str,
    limit: int | None = None,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
) -> list[sqlite3.Row]:
    """The papers a local run embeds, in the order of work. The one eligibility selector.

    Every local fill reads it: the automatic one (the chain, the periodic
    check) and the manual ones (Settings -> AI, the maintenance repair). Order
    (owner, `work_priority`): Library, reading list and rated papers, then the
    Feed's window, then the rest; the newest fetch first inside a tier. Rows
    carry ``id``, ``title`` and ``abstract``.
    """
    from alma.services.work_priority import paper_priority_tier_sql, priority_tier_params

    where, params = _local_embed_where(
        scope, model=model, target_paper_ids=target_paper_ids, queued_only=False, failed=False
    )
    # SQLite reads LIMIT -1 as "no limit".
    return conn.execute(
        f"""
        SELECT p.id, p.title, p.abstract
        FROM papers p
        WHERE {where}
        ORDER BY {paper_priority_tier_sql('p')},
                 COALESCE(p.fetched_at, p.updated_at, p.created_at, '') DESC, p.id ASC
        LIMIT ?
        """,
        [*params, *priority_tier_params(), -1 if limit is None else max(1, int(limit))],
    ).fetchall()


def count_local_embed_candidates(
    conn: sqlite3.Connection,
    *,
    scope: str,
    model: str,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
    queued_only: bool = False,
    failed: bool = False,
) -> int:
    """How many papers :func:`local_embed_candidates` selects (``failed``: how many it leaves out as failed)."""
    where, params = _local_embed_where(
        scope,
        model=model,
        target_paper_ids=target_paper_ids,
        queued_only=queued_only,
        failed=failed,
    )
    row = conn.execute(f"SELECT COUNT(*) FROM papers p WHERE {where}", params).fetchone()
    return int(row[0] or 0)


def _record_local_failure(
    conn: sqlite3.Connection, *, paper_id: str, model: str, input_key: str, reason: str
) -> int:
    """Count one failed local attempt for the paper's current text; returns the attempts so far.

    Kept in the per-source fetch ledger (`publication_embedding_fetch_status`,
    source ``local``; its other readers ask for Semantic Scholar's rows only).
    ``lookup_key`` holds the text the attempt used: an attempt on another text
    starts the count again. Runs inside the caller's write section.
    """
    conn.execute(
        """
        INSERT INTO publication_embedding_fetch_status
            (paper_id, model, source, status, reason, lookup_key, attempts, updated_at)
        VALUES (?, ?, ?, 'failed', ?, ?, 1, ?)
        ON CONFLICT(paper_id, model, source) DO UPDATE SET
            attempts = CASE WHEN publication_embedding_fetch_status.lookup_key = excluded.lookup_key
                            THEN publication_embedding_fetch_status.attempts + 1 ELSE 1 END,
            status = excluded.status,
            reason = excluded.reason,
            lookup_key = excluded.lookup_key,
            updated_at = excluded.updated_at
        """,
        (paper_id, model, EMBEDDING_SOURCE_LOCAL, reason, input_key, utcnow().isoformat()),
    )
    row = conn.execute(
        "SELECT attempts FROM publication_embedding_fetch_status WHERE paper_id = ? AND model = ? AND source = ?",
        (paper_id, model, EMBEDDING_SOURCE_LOCAL),
    ).fetchone()
    return int(row[0])


def _s2_dispatch_busy() -> bool:
    """A Semantic Scholar dispatch job is due or running, or a scoped S2 slice is in flight.

    Read-only look at the dispatcher's own state (`s2_dispatch`): the live
    automatic job (scheduled or running) and the one-slice-at-a-time lock.
    """
    from alma.services import s2_dispatch

    return s2_dispatch._live_job_id is not None or s2_dispatch._slice_lock.locked()


@dataclass
class LocalStoreOutcome:
    """What one `store_local_vectors` call did, by paper id."""

    written: list[str] = field(default_factory=list)
    # Semantic Scholar's vector is already stored: it stays.
    kept_s2: list[str] = field(default_factory=list)
    # The paper's title or abstract changed after the vector was computed.
    text_changed: list[str] = field(default_factory=list)
    # The model returned no usable vector: ``(paper id, reason)`` from
    # `vector_blob.validate_vector` (wrong dimension, non-finite, zero norm).
    refused: list[tuple[str, str]] = field(default_factory=list)


def store_local_vectors(
    conn: sqlite3.Connection,
    items: Iterable[tuple[str, Sequence[float], str]],
    *,
    model: str,
    source: str,
) -> LocalStoreOutcome:
    """Store locally computed vectors. The one writer of non-S2 vectors (ledger 121 step 2).

    ``items`` are ``(paper_id, vector, text the vector was computed from)``.
    The model runs outside any write, so the stored state can have moved since
    the paper was picked. Checked here, inside the caller's write section:

    * a Semantic Scholar vector for (paper, model) is never replaced: S2's
      vector is the reference, and `semantic_scholar.store_s2_vector` replaces a
      local one when it arrives later (the other half of the same rule);
    * a vector whose text is no longer the paper's text is not stored: the
      paper is picked again with its new text.

    * a vector that is not a usable embedding of ``model`` (wrong dimension,
      a non-finite value, zero norm) is not stored: it is listed in
      ``refused`` with the reason and logged.

    A local vector replaces an older local one, and names the encoder that
    made it (``encoder``, `onnx_embedder.ENCODER`): a vector of an older
    encoder is computed again once (`embedding_chain.schedule_local_reencode`).
    The co-author centroid refresh is asked for the papers actually written,
    never for a skipped one; a written paper's failure record is removed
    (`_record_local_failure`).
    """
    from alma.application import author_backfill
    from alma.core.vector_blob import VectorRefusedError, encode_vector
    from alma.discovery.onnx_embedder import ENCODER

    outcome = LocalStoreOutcome()
    for paper_id, vector, text in items:
        pid = str(paper_id)
        row = conn.execute("SELECT title, abstract FROM papers WHERE id = ?", (pid,)).fetchone()
        current = prepare_publication_embedding_text(row["title"] or "", row["abstract"] or "") if row else ""
        if current != text:
            outcome.text_changed.append(pid)
            continue
        # The one admission check refuses a vector no reader can use.
        try:
            blob = encode_vector(vector, model=model)
        except VectorRefusedError as exc:
            logger.warning("Local vector for %s not stored: %s", pid, exc.reason)
            outcome.refused.append((pid, exc.reason))
            continue
        cursor = conn.execute(
            """
            INSERT INTO publication_embeddings (paper_id, embedding, model, source, created_at, encoder)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(paper_id, model) DO UPDATE SET
                embedding  = excluded.embedding,
                source     = excluded.source,
                created_at = excluded.created_at,
                encoder    = excluded.encoder
            WHERE publication_embeddings.source != ?
            """,
            (pid, blob, model, source, utcnow().isoformat(), ENCODER, EMBEDDING_SOURCE_SEMANTIC_SCHOLAR),
        )
        if cursor.rowcount > 0:
            outcome.written.append(pid)
        else:
            outcome.kept_s2.append(pid)
    if outcome.written:
        # A stored vector ends the paper's failure record (`_record_local_failure`).
        conn.executemany(
            "DELETE FROM publication_embedding_fetch_status WHERE paper_id = ? AND model = ? AND source = ?",
            [(pid, model, EMBEDDING_SOURCE_LOCAL) for pid in outcome.written],
        )
        # Co-author centroids follow after the section (118 row 21).
        author_backfill.refresh_centroids_after_write(conn, outcome.written, model=model)
    return outcome


def run_embedding_computation(
    job_id: str,
    *,
    scope: str = "missing_stale",
    limit: int | None = None,
    target_paper_ids: list[str] | tuple[str, ...] | None = None,
    set_job_status: Callable[..., None],
    add_job_log: Callable[..., None],
    is_cancellation_requested: Callable[[str], bool],
) -> None:
    """Compute embeddings for missing/stale publication vectors."""
    from alma.ai.environment import get_dependency_environment
    from alma.ai.providers import get_active_provider
    from alma.api.deps import open_db_connection

    conn = open_db_connection()

    try:
        provider = get_active_provider(conn)
        if provider is None:
            set_job_status(
                job_id,
                status="failed",
                message="No active embedding provider available",
                finished_at=utcnow().isoformat(),
            )
            return

        dep_env = get_dependency_environment(conn)
        add_job_log(
            job_id,
            "Dependency environment resolved",
            step="environment",
            data={
                "configured_type": dep_env.configured_type,
                "configured_path": dep_env.configured_path,
                "valid": dep_env.valid,
                "effective_python_executable": dep_env.effective_python_executable,
                "effective_python_version": dep_env.effective_python_version,
                "selected_python_executable": dep_env.selected_python_executable,
            },
        )

        provider_runtime = {"provider": provider.name, "model": provider.model_name}
        try:
            # Loads the model once and says where it runs (encoder, device, threads).
            provider_runtime.update(provider.preflight())
            add_job_log(
                job_id,
                f"Embedding provider ready: {provider.name} (device={provider_runtime['device']})",
                step="preflight",
                data=provider_runtime,
            )
        except Exception as exc:
            # Diagnostics only: the preflight below embeds once more and fails
            # the job loudly if the model really cannot run.
            add_job_log(
                job_id, f"Embedding device not resolved: {type(exc).__name__}: {exc}", level="WARNING", step="preflight"
            )

        try:
            probe = provider.embed(["embedding preflight"])
            if not probe or not probe[0]:
                raise RuntimeError("Provider returned empty embedding in preflight")
        except Exception as exc:
            raw_msg = str(exc)
            user_msg = f"Embedding provider preflight failed: {raw_msg}"
            if "numpy.dtype size changed" in raw_msg:
                user_msg = (
                    "Embedding provider preflight failed due to binary dependency mismatch "
                    "(numpy/scipy/sklearn/onnxruntime were built against incompatible versions). "
                    "Reinstall these packages in the SAME selected dependency environment and retry."
                )
            add_job_log(
                job_id,
                user_msg,
                level="ERROR",
                step="preflight_error",
                data={
                    "raw_error": raw_msg,
                    "provider": provider.name,
                    "effective_python_executable": dep_env.effective_python_executable,
                    "effective_python_version": dep_env.effective_python_version,
                },
            )
            set_job_status(
                job_id,
                status="failed",
                message=user_msg,
                finished_at=utcnow().isoformat(),
            )
            return

        set_job_status(
            job_id,
            status="running",
            message=f"Computing embeddings with {provider.name} ({scope})",
        )

        model_hf_id = provider.model_name
        storage_model = model_hf_id
        target_ids = normalize_id_list(target_paper_ids)
        # The one selector: maintained papers with a title and an abstract that
        # fit the scope, in the owner's order of work, minus the papers that
        # failed too often with their current text (counted for the log).
        rows = local_embed_candidates(
            conn, scope=scope, model=storage_model, limit=limit, target_paper_ids=target_ids
        )
        failed_before = count_local_embed_candidates(
            conn, scope=scope, model=storage_model, target_paper_ids=target_ids, failed=True
        )

        total = len(rows)
        try:
            local_fill_rows = conn.execute(
                """
                SELECT status, COUNT(*) AS c
                FROM publication_embedding_fetch_status
                WHERE model = ?
                  AND source = ?
                  AND status IN ('unmatched', 'missing_vector')
                GROUP BY status
                """,
                (model_hf_id, FETCH_SOURCE_SEMANTIC_SCHOLAR),
            ).fetchall()
            local_fill_counts = {str(row["status"]): int(row["c"] or 0) for row in local_fill_rows}
        except sqlite3.OperationalError:
            local_fill_counts = {}

        # On the CPU a background fill gives way to Semantic Scholar work (owner
        # 2026-11-30: slow local embedding never takes priority over S2); on a
        # GPU it keeps its pace. A run the user started never gives way.
        from time import monotonic

        from alma.api.scheduler import (
            get_job_trigger_source,
            is_background_trigger,
            make_background_cancel_check,
        )

        trigger_source = get_job_trigger_source(job_id)
        gives_way_to_s2 = provider_runtime.get("device") != "cuda" and is_background_trigger(
            trigger_source
        )
        add_job_log(
            job_id,
            "Local SPECTER2 will compute again the vectors an older encoder made"
            if scope == "reencode"
            else "Local SPECTER2 will compute cached vectors for papers still missing after S2 fetch",
            step="local_specter2_reencode" if scope == "reencode" else "local_specter2_fill",
            data={
                "candidate_papers": total,
                "failed_before": failed_before,
                "max_attempts": LOCAL_EMBED_MAX_ATTEMPTS,
                "s2_terminal_misses": local_fill_counts,
                "requires_title_and_abstract": True,
                "gives_way_to_s2": gives_way_to_s2,
                "target_paper_ids": target_ids,
                "limit": limit,
            },
        )
        if total == 0:
            left_out = (
                f"; {failed_before} left out after {LOCAL_EMBED_MAX_ATTEMPTS} failures with their current text"
                if failed_before
                else ""
            )
            set_job_status(
                job_id,
                status="completed",
                message=f"No papers matched embedding scope '{scope}'{left_out}",
                processed=0,
                total=0,
                finished_at=utcnow().isoformat(),
            )
            return

        processed = 0
        errors = 0
        error_types: dict[str, int] = {}
        error_details_logged = 0
        # One paper at a time, in slices, giving way to the user between papers
        # (ledger 121 step 4). A user-started run never yields; it is still sliced.
        slice_started = monotonic()
        yield_sink: dict[str, str] = {}
        should_stop = make_background_cancel_check(
            conn,
            job_id,
            REENCODE_OPERATION_KEY if scope == "reencode" else _FILL_OPERATION_KEY,
            lambda _job: False,  # the user-cancel branch below keeps its own ending
            trigger_source=trigger_source,
            sink=yield_sink,
            budget_source=None,  # local work spends no provider quota
            min_interval_s=0.0,
        )
        sliced = False
        yielded = False
        # Computed but not stored, each with its reason (`store_local_vectors`).
        kept_s2 = 0
        text_changed = 0
        refused = 0
        # (paper id, reason) of each refused vector, logged in the summary: this
        # counter runs inside the write section, where no job log is written.
        refused_reasons: list[tuple[str, str]] = []
        # Papers that reached `LOCAL_EMBED_MAX_ATTEMPTS` in this run: their final outcome.
        failed_final: list[dict[str, str]] = []

        def _count_store(outcome: LocalStoreOutcome) -> None:
            nonlocal kept_s2, text_changed, refused
            kept_s2 += len(outcome.kept_s2)
            text_changed += len(outcome.text_changed)
            refused += len(outcome.refused)
            refused_reasons.extend(outcome.refused)

        def _record_error(row: sqlite3.Row, exc: Exception) -> None:
            nonlocal errors, error_details_logged
            errors += 1
            err_name = exc.__class__.__name__
            error_types[err_name] = error_types.get(err_name, 0) + 1
            logger.warning("Failed to embed paper %s: %s", row["id"], exc)
            if error_details_logged < 20:
                add_job_log(
                    job_id,
                    f"{err_name} for paper {row['id']}: {exc}",
                    level="ERROR",
                    step="embed_error",
                    data={"paper_id": row["id"], "title": row["title"]},
                )
                error_details_logged += 1

        def _record_failure(row: sqlite3.Row, reason: str) -> None:
            # Counted against the paper's current text; at the bound it is left
            # out of every run until its title or abstract changes.
            with write_section(conn, label="embeddings failure"):
                attempts = _record_local_failure(
                    conn,
                    paper_id=str(row["id"]),
                    model=storage_model,
                    input_key=_local_input_key(row["title"], row["abstract"]),
                    reason=reason,
                )
            if attempts >= LOCAL_EMBED_MAX_ATTEMPTS:
                failed_final.append({"paper_id": str(row["id"]), "reason": reason})
                add_job_log(
                    job_id,
                    f"Paper {row['id']} failed {attempts} times; not tried again until its title or abstract changes",
                    level="WARNING",
                    step="embed_failed_final",
                    data={"paper_id": str(row["id"]), "attempts": attempts, "reason": reason},
                )

        for row in rows:
            if is_cancellation_requested(job_id):
                add_job_log(job_id, "Cancellation requested; stopping embedding loop", step="cancelled")
                set_job_status(
                    job_id,
                    status="cancelled",
                    processed=processed,
                    total=total,
                    errors=errors,
                    message="Embedding computation cancelled by user",
                    finished_at=utcnow().isoformat(),
                    result={
                        "processed": processed,
                        "total": total,
                        "errors": errors,
                        "cancelled": True,
                    },
                )
                return
            if should_stop():
                yielded = True
                break
            if gives_way_to_s2 and _s2_dispatch_busy():
                yielded = True
                yield_sink["reason"] = YIELD_S2_DISPATCH
                yield_sink["message"] = (
                    "Paused for a Semantic Scholar dispatch; resumes when it ends"
                )
                break
            if processed >= FILL_SLICE_PAPERS or monotonic() - slice_started >= FILL_SLICE_SECONDS:
                sliced = True
                break

            text = prepare_publication_embedding_text(row["title"] or "", row["abstract"] or "")
            failure: str | None = None
            try:
                # Model inference stays OUTSIDE the write section: it must not
                # hold the writer gate / SQLite write lock.
                vector = provider.embed([text])[0]
                with write_section(conn, label="embeddings item"):
                    outcome = store_local_vectors(
                        conn,
                        [(str(row["id"]), vector, text)],
                        model=storage_model,
                        source=source_for_provider_name(provider.name),
                    )
                _count_store(outcome)
                if outcome.refused:
                    failure = outcome.refused[0][1]
            except Exception as exc:
                _record_error(row, exc)
                failure = f"{type(exc).__name__}: {exc}"
            if failure is not None:
                _record_failure(row, failure)
            processed += 1

            if processed % 25 == 0 or processed == total:
                set_job_status(
                    job_id,
                    status="running",
                    processed=processed,
                    total=total,
                    errors=errors,
                    message=f"Computed {processed}/{total} embeddings",
                )
                add_job_log(
                    job_id,
                    f"Progress {processed}/{total} (errors={errors}, scope={scope})",
                    step="progress",
                    data={
                        "error_types": dict(error_types),
                        "scope": scope,
                        "kept_s2_vector": kept_s2,
                        "text_changed": text_changed,
                        "vector_refused": refused,
                    },
                )

        add_job_log(
            job_id,
            "Embedding computation summary",
            step="summary",
            data={
                "processed": processed,
                "total": total,
                "errors": errors,
                "kept_s2_vector": kept_s2,
                "text_changed": text_changed,
                "vector_refused": refused,
                "vector_refused_reasons": [
                    {"paper_id": pid, "reason": why} for pid, why in refused_reasons
                ],
                "failed_final": failed_final,
                "failed_before": failed_before,
                "error_types": dict(error_types),
                "scope": scope,
                "target_paper_ids": target_ids,
                "limit": limit,
            },
        )
        not_stored = ""
        if kept_s2 or text_changed or refused:
            not_stored = (
                f"; {kept_s2} not stored, Semantic Scholar's vector arrived first"
                f"; {text_changed} not stored, the paper's text changed meanwhile"
                f"; {refused} not stored, the model's vector was not usable"
            )
        if failed_final or failed_before:
            not_stored += (
                f"; {len(failed_final) + failed_before} left out after {LOCAL_EMBED_MAX_ATTEMPTS} "
                "failures until their text changes"
            )
        left = max(0, total - processed)
        result: dict = {
            "batch": batch_outcome(attempted=processed, failed=errors + refused, noun="papers")
        }
        stopped_early = ""
        if yielded:
            result["yielded"] = True
            result["yield_reason"] = yield_sink.get("reason", "")
            stopped_early = f"; paused with {left} left, resumes when the app is idle"
            add_job_log(
                job_id,
                yield_sink.get("message") or "Paused for user activity; resumes when idle",
                step=yield_sink.get("reason") or "background_yield",
                data={"embedded": processed, "left": left},
            )
        elif sliced:
            result["slice"] = {"embedded": processed, "left": left}
            stopped_early = f"; {left} left, next slice in {int(FILL_SLICE_PAUSE_S)} s"
        set_job_status(
            job_id,
            status="completed",
            processed=processed,
            total=total,
            errors=errors,
            message=(
                f"Completed ({scope}): {processed - errors}/{total} embeddings computed "
                f"({errors} errors{not_stored}{stopped_early})"
            ),
            result=result,
            finished_at=utcnow().isoformat(),
        )
        if sliced and left > 0:
            # Booked after this job's own ending, so the launcher starts a new
            # job instead of joining this one, named as this one's child. After a
            # yield nothing is booked: the idle tick starts the work again.
            from datetime import timedelta

            from alma.services import embedding_chain

            next_slice = (
                embedding_chain.schedule_local_reencode
                if scope == "reencode"
                else embedding_chain.schedule_post_s2_chain
            )
            next_slice(
                conn,
                trigger_reason="local_fill_slice",
                parent_job_id=job_id,
                limit=limit,
                target_paper_ids=target_ids or None,
                start_after=timedelta(seconds=FILL_SLICE_PAUSE_S),
            )
    except Exception as exc:
        logger.exception("Embedding computation failed: %s", exc)
        set_job_status(
            job_id,
            status="failed",
            message=f"Embedding computation failed: {exc}",
            finished_at=utcnow().isoformat(),
        )
    finally:
        conn.close()
