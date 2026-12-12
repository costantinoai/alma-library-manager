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
    never for a skipped one.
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
        local_specter2_text_filter = """
                AND COALESCE(NULLIF(TRIM(p.title), ''), '') != ''
                AND COALESCE(NULLIF(TRIM(p.abstract), ''), '') != ''
            """
        # Never embed a subordinate row: a dedup twin (preprint merged upward)
        # or a part-of component (figure / SI / dataset / peer-review) is an
        # inert appendix, not a paper to vectorize. Nor a LIGHT paper: owner
        # decision 2026-11-08, no local SPECTER2 for LIGHT ("vector
        # unavailable" is a valid end state). One gate, every scope.
        standalone_filter = "AND " + maintained_paper_sql("p")
        target_ids = normalize_id_list(target_paper_ids)
        target_clause = ""
        if target_ids:
            target_clause = f"AND p.id IN ({','.join('?' for _ in target_ids)})"
        # Order of work (owner): Library, reading list and rated papers, then the
        # Feed's window, then the rest; inside a tier the newest fetch first.
        from alma.services.work_priority import paper_priority_tier_sql, priority_tier_params

        order_clause = (
            f"ORDER BY {paper_priority_tier_sql('p')}, "
            "COALESCE(p.fetched_at, p.updated_at, p.created_at, '') DESC, p.id ASC"
        )
        order_params: list[object] = list(priority_tier_params())
        limit_clause = ""
        limit_params: list[object] = []
        if limit is not None:
            limit_clause = "LIMIT ?"
            limit_params.append(max(1, int(limit)))

        if scope == "missing":
            # "Missing" means "no row for the active model", not "no row at all".
            # With the (paper_id, model) PK the paper may have a vector from
            # a previous model yet still need one for the current model.
            rows = conn.execute(
                f"""
                SELECT p.id, p.title, p.abstract
                FROM papers p
                LEFT JOIN publication_embeddings pe
                  ON pe.paper_id = p.id AND pe.model = ?
                WHERE pe.paper_id IS NULL
                {standalone_filter}
                {local_specter2_text_filter}
                {target_clause}
                {order_clause}
                {limit_clause}
                """,
                [storage_model, *target_ids, *order_params, *limit_params],
            ).fetchall()
        elif scope == "stale":
            # A paper is "stale" for the active model if it has vectors under
            # some other model but no vector under the active one.
            rows = conn.execute(
                f"""
                SELECT p.id, p.title, p.abstract
                FROM papers p
                WHERE EXISTS (
                    SELECT 1 FROM publication_embeddings pe
                    WHERE pe.paper_id = p.id AND pe.model <> ?
                )
                AND NOT EXISTS (
                    SELECT 1 FROM publication_embeddings pe
                    WHERE pe.paper_id = p.id AND pe.model = ?
                )
                {standalone_filter}
                {local_specter2_text_filter}
                {target_clause}
                {order_clause}
                {limit_clause}
                """,
                [storage_model, storage_model, *target_ids, *order_params, *limit_params],
            ).fetchall()
        elif scope == "reencode":
            # A local vector an older encoder made: computed again once, in place.
            due_sql, due_params = local_reencode_due_sql("p")
            rows = conn.execute(
                f"""
                SELECT p.id, p.title, p.abstract
                FROM papers p
                WHERE {due_sql}
                {standalone_filter}
                {local_specter2_text_filter}
                {target_clause}
                {order_clause}
                {limit_clause}
                """,
                [*due_params, *target_ids, *order_params, *limit_params],
            ).fetchall()
        elif scope == "all":
            rows = conn.execute(
                f"""
                SELECT p.id, p.title, p.abstract
                FROM papers p
                WHERE 1 = 1
                {standalone_filter}
                {local_specter2_text_filter}
                {target_clause}
                {order_clause}
                {limit_clause}
                """,
                [*target_ids, *order_params, *limit_params],
            ).fetchall()
        else:
            rows = conn.execute(
                f"""
                SELECT p.id, p.title, p.abstract
                FROM papers p
                LEFT JOIN publication_embeddings pe
                  ON pe.paper_id = p.id AND pe.model = ?
                WHERE pe.paper_id IS NULL
                {standalone_filter}
                {local_specter2_text_filter}
                {target_clause}
                {order_clause}
                {limit_clause}
                """,
                [storage_model, *target_ids, *order_params, *limit_params],
            ).fetchall()

        total = len(rows)
        if total == 0:
            set_job_status(
                job_id,
                status="completed",
                message=f"No papers matched embedding scope '{scope}'",
                processed=0,
                total=0,
                finished_at=utcnow().isoformat(),
            )
            return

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
        add_job_log(
            job_id,
            "Local SPECTER2 will compute again the vectors an older encoder made"
            if scope == "reencode"
            else "Local SPECTER2 will compute cached vectors for papers still missing after S2 fetch",
            step="local_specter2_reencode" if scope == "reencode" else "local_specter2_fill",
            data={
                "candidate_papers": total,
                "s2_terminal_misses": local_fill_counts,
                "requires_title_and_abstract": True,
                "manual_user_action": True,
                "target_paper_ids": target_ids,
                "limit": limit,
            },
        )

        processed = 0
        errors = 0
        skipped_empty = 0
        error_types: dict[str, int] = {}
        error_details_logged = 0
        # One paper at a time, in slices, giving way to the user between papers
        # (ledger 121 step 4). A user-started run never yields; it is still sliced.
        from time import monotonic

        from alma.api.scheduler import get_job_trigger_source, make_background_cancel_check

        batch_size = 1
        slice_started = monotonic()
        yield_sink: dict[str, str] = {}
        should_stop = make_background_cancel_check(
            conn,
            job_id,
            REENCODE_OPERATION_KEY if scope == "reencode" else _FILL_OPERATION_KEY,
            lambda _job: False,  # the user-cancel branch below keeps its own ending
            trigger_source=get_job_trigger_source(job_id),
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

        def _count_store(outcome: LocalStoreOutcome) -> None:
            nonlocal kept_s2, text_changed, refused
            kept_s2 += len(outcome.kept_s2)
            text_changed += len(outcome.text_changed)
            refused += len(outcome.refused)
            refused_reasons.extend(outcome.refused)

        def _record_error(row: sqlite3.Row, exc: Exception, step: str = "embed_error") -> None:
            nonlocal errors, error_details_logged
            errors += 1
            err_name = exc.__class__.__name__
            error_types[err_name] = error_types.get(err_name, 0) + 1
            logger.warning(
                "Failed to embed paper %s: %s",
                row["id"],
                exc,
            )
            if error_details_logged < 20:
                add_job_log(
                    job_id,
                    f"{err_name} for paper {row['id']}: {exc}",
                    level="ERROR",
                    step=step,
                    data={
                        "paper_id": row["id"],
                        "title": row["title"],
                    },
                )
                error_details_logged += 1

        i = 0
        while i < total:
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
                        "skipped_empty": skipped_empty,
                        "cancelled": True,
                    },
                )
                return
            if should_stop():
                yielded = True
                break
            if processed >= FILL_SLICE_PAPERS or monotonic() - slice_started >= FILL_SLICE_SECONDS:
                sliced = True
                break

            chunk = rows[i:i + batch_size]
            payload: list[tuple[sqlite3.Row, str]] = []
            for row in chunk:
                text = prepare_publication_embedding_text(row["title"] or "", row["abstract"] or "")
                if not text:
                    skipped_empty += 1
                    processed += 1
                    continue
                payload.append((row, text))

            if payload:
                try:
                    # Model inference stays OUTSIDE the write section — it
                    # can take 100-500ms per batch and must not hold the
                    # writer gate / SQLite write lock.
                    embeddings = provider.embed([p[1] for p in payload])
                    if len(embeddings) != len(payload):
                        raise RuntimeError(
                            f"Provider returned {len(embeddings)} embeddings for {len(payload)} inputs"
                        )

                    with write_section(conn, label="embeddings batch"):
                        _count_store(
                            store_local_vectors(
                                conn,
                                [(str(row["id"]), emb, text) for (row, text), emb in zip(payload, embeddings)],
                                model=storage_model,
                                source=source_for_provider_name(provider.name),
                            )
                        )
                    processed += len(payload)
                except Exception as batch_exc:
                    add_job_log(
                        job_id,
                        f"Batch embed failed for chunk starting at {i + 1}: {batch_exc}. Falling back to per-item.",
                        level="WARNING",
                        step="batch_fallback",
                    )
                    for row, text in payload:
                        try:
                            # Inference outside the write section; each item
                            # commits its own short transaction so the
                            # writer lock is never held across the NEXT
                            # item's inference.
                            emb = provider.embed([text])[0]
                            with write_section(conn, label="embeddings item"):
                                _count_store(
                                    store_local_vectors(
                                        conn,
                                        [(str(row["id"]), emb, text)],
                                        model=storage_model,
                                        source=source_for_provider_name(provider.name),
                                    )
                                )
                        except Exception as exc:
                            _record_error(row, exc)
                        finally:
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
                    f"Progress {processed}/{total} (errors={errors}, skipped_empty={skipped_empty}, scope={scope})",
                    step="progress",
                    data={
                        "error_types": dict(error_types),
                        "scope": scope,
                        "kept_s2_vector": kept_s2,
                        "text_changed": text_changed,
                        "vector_refused": refused,
                    },
                )
            i += batch_size

        add_job_log(
            job_id,
            "Embedding computation summary",
            step="summary",
            data={
                "processed": processed,
                "total": total,
                "errors": errors,
                "skipped_empty": skipped_empty,
                "kept_s2_vector": kept_s2,
                "text_changed": text_changed,
                "vector_refused": refused,
                "vector_refused_reasons": [
                    {"paper_id": pid, "reason": why} for pid, why in refused_reasons
                ],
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
        left = max(0, total - processed)
        # An empty text was never encoded, so it is not an attempt.
        result: dict = {
            "batch": batch_outcome(
                attempted=processed - skipped_empty, failed=errors + refused, noun="papers"
            )
        }
        stopped_early = ""
        if yielded:
            result["yielded"] = True
            result["yield_reason"] = yield_sink.get("reason", "")
            stopped_early = f"; paused for you with {left} left, resumes when the app is idle"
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
                f"Completed ({scope}): {processed - errors - skipped_empty}/{total} embeddings computed "
                f"({errors} errors, {skipped_empty} empty texts skipped{not_stored}{stopped_early})"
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
