"""Discovery API endpoints: recommendations and settings."""

import hashlib
import json
import logging
import sqlite3
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query

from alma.api.deps import get_current_user, get_db, open_db_connection
from alma.api.helpers import raise_internal
from alma.api.models import (
    DiscoveryBranchSettings,
    DiscoveryCache,
    DiscoveryImpressionBatch,
    DiscoveryImpressionBatchResponse,
    DiscoveryLimits,
    DiscoveryMonitorDefaults,
    DiscoverySchedule,
    DiscoverySettingsResponse,
    DiscoverySettingsUpdate,
    DiscoverySourcePolicy,
    DiscoverySources,
    DiscoveryWeights,
    RecommendationExplainResponse,
    SimilarityRequest,
    SimilarityResponse,
    SimilarityResultItem,
)
from alma.application import discovery as discovery_app
from alma.application.discovery.outcome_eval import (
    load_outcome_summary,
    request_outcome_eval_refresh,
)
from alma.config import get_db_path
from alma.core.db_write import run_write_unit
from alma.core.operations import OperationOutcome, OperationRunner
from alma.core.redaction import redact_sensitive_text
from alma.core.settings_helpers import upsert_discovery_setting
from alma.core.sql_helpers import standalone_paper_sql
from alma.core.time import utcnow
from alma.discovery.defaults import DEFAULT_SIGNAL_WEIGHTS, DISCOVERY_SETTINGS_DEFAULTS

logger = logging.getLogger(__name__)

router = APIRouter(
    dependencies=[Depends(get_current_user)],
    responses={401: {"description": "Unauthorized"}},
)


def _reevaluate_after_weights_change(db: sqlite3.Connection) -> None:
    """The stored outcome evaluation judged the PREVIOUS weights: ask for a
    background re-run. Call AFTER the write unit closed (it schedules a job).
    The save already succeeded, so a scheduling failure is logged, not raised;
    the periodic scoring tick asks again."""
    try:
        request_outcome_eval_refresh(db)
    except Exception as e:  # noqa: BLE001
        logger.warning("Could not request the ranker outcome re-evaluation: %s", e)


def _read_settings(db: sqlite3.Connection) -> DiscoverySettingsResponse:
    """Read all discovery_settings rows and return a structured response."""
    kv: dict[str, str] = discovery_app.read_settings(db)
    from alma.application.discovery.calibration import load_calibration
    from alma.application.discovery.ranker import resolve_family_weights, typical_prior_score

    return DiscoverySettingsResponse(
        effective_weights={k: round(v, 4) for k, v in resolve_family_weights(kv).items()},
        reference_score=round(typical_prior_score(kv, load_calibration(db)), 1),
        # `read_settings` merges the defaults table, so every weight key is
        # present: read them off the one owner instead of a second fallback map.
        weights=DiscoveryWeights(**{name: float(kv[f"weights.{name}"]) for name in DEFAULT_SIGNAL_WEIGHTS}),
        limits=DiscoveryLimits(
            min_score=float(kv.get("limits.min_score", "0")),
            max_candidates_per_strategy=int(kv.get("limits.max_candidates_per_strategy", "20")),
            recency_window_years=int(kv.get("limits.recency_window_years", "10")),
        ),
        schedule=DiscoverySchedule(
            refresh_enabled=kv.get("schedule.refresh_enabled", "false").lower() == "true",
            refresh_interval_hours=int(kv.get("schedule.refresh_interval_hours", "6")),
            graph_maintenance_interval_hours=int(kv.get("schedule.graph_maintenance_interval_hours", "24")),
        ),
        cache=DiscoveryCache(
            similarity_ttl_hours=int(kv.get("cache.similarity_ttl_hours", "24")),
        ),
        sources=DiscoverySources(
            openalex=DiscoverySourcePolicy(
                enabled=kv.get("sources.openalex.enabled", "true").lower() == "true",
            ),
            semantic_scholar=DiscoverySourcePolicy(
                enabled=kv.get("sources.semantic_scholar.enabled", "true").lower() == "true",
            ),
            crossref=DiscoverySourcePolicy(
                enabled=kv.get("sources.crossref.enabled", "true").lower() == "true",
            ),
            arxiv=DiscoverySourcePolicy(
                enabled=kv.get("sources.arxiv.enabled", "true").lower() == "true",
            ),
            biorxiv=DiscoverySourcePolicy(
                enabled=kv.get("sources.biorxiv.enabled", "true").lower() == "true",
            ),
            europe_pmc=DiscoverySourcePolicy(
                enabled=kv.get("sources.europe_pmc.enabled", "true").lower() == "true",
            ),
        ),
        branches=DiscoveryBranchSettings(
            temperature=float(kv.get("branches.temperature", "0.28")),
            max_clusters=int(
                kv.get("branches.max_clusters", DISCOVERY_SETTINGS_DEFAULTS["branches.max_clusters"])
            ),
            max_active_for_retrieval=int(kv.get("branches.max_active_for_retrieval", "4")),
            query_core_variants=int(kv.get("branches.query_core_variants", "2")),
            query_explore_variants=int(kv.get("branches.query_explore_variants", "2")),
        ),
        monitor_defaults=DiscoveryMonitorDefaults(
            author_per_refresh=int(kv.get("monitor_defaults.author_per_refresh", "20")),
            search_limit=int(kv.get("monitor_defaults.search_limit", "15")),
            search_temperature=float(kv.get("monitor_defaults.search_temperature", "0.22")),
            recency_years=int(kv.get("monitor_defaults.recency_years", "2")),
            include_preprints=kv.get("monitor_defaults.include_preprints", "true").lower() == "true",
            semantic_scholar_bulk=kv.get("monitor_defaults.semantic_scholar_bulk", "true").lower() == "true",
        ),
        embedding_model=kv.get("embedding_model", DISCOVERY_SETTINGS_DEFAULTS["embedding_model"]),
        recommendation_mode=(
            kv.get("recommendation_mode", "balanced").strip().lower()
            if kv.get("recommendation_mode", "balanced").strip().lower() in {"explore", "balanced", "exploit"}
            else "balanced"
        ),
    )


def _parse_breakdown(raw: str | None) -> dict | None:
    """Parse a JSON score_breakdown string into a dict, returning None on failure."""
    if not raw:
        return None
    try:
        return json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        return None


def _build_explain_breakdown(raw: str | None) -> dict[str, Any] | None:
    """Parse the stored JSON score breakdown and return it verbatim.

    The breakdown is self-describing: ``explanation.families`` carries each
    family's label and description straight from ``ranker.FAMILY_SPECS``, so
    this route no longer keeps a parallel copy of the vocabulary that could
    drift from the scorer. Everything else in the payload (raw atoms, mode
    strings, retrieval provenance) is diagnostic and passed through untouched.
    """

    return _parse_breakdown(raw)


# ===================================================================
# Discovery Settings
# ===================================================================

@router.get(
    "/settings",
    response_model=DiscoverySettingsResponse,
    summary="Get discovery settings",
)
def get_discovery_settings(
    db: sqlite3.Connection = Depends(get_db),
):
    """Return the current discovery engine settings."""
    try:
        return _read_settings(db)
    except Exception as e:
        raise_internal("Failed to read discovery settings", e)


@router.get(
    "/outcome-evaluation",
    summary="Does the ranker's order predict what you kept? (stored result)",
)
def get_outcome_evaluation(
    db: sqlite3.Connection = Depends(get_db),
):
    """Pure read of the stored evaluation summary; never computes."""
    try:
        return load_outcome_summary(db)
    except Exception as e:
        raise_internal("Failed to read the ranker outcome evaluation", e)


@router.post(
    "/outcome-evaluation/refresh",
    status_code=202,
    summary="Re-run the ranker outcome evaluation in the background",
)
def refresh_outcome_evaluation(
    force: bool = Query(default=False),
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Queue a re-evaluation when its inputs moved (always, with ``force``)."""
    try:
        return {"job_id": request_outcome_eval_refresh(db, force=force)}
    except Exception as e:
        raise_internal("Failed to queue the ranker outcome evaluation", e)


@router.put(
    "/settings",
    response_model=DiscoverySettingsResponse,
    summary="Update discovery settings",
)
def update_discovery_settings(
    body: DiscoverySettingsUpdate,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Partially update discovery settings (only supplied fields are changed)."""
    runner = OperationRunner(db)

    def _apply_settings() -> None:
        if body.weights is not None:
            w = body.weights
            for name in DEFAULT_SIGNAL_WEIGHTS:
                upsert_discovery_setting(db, f"weights.{name}", str(getattr(w, name)))
        if body.limits is not None:
            lim = body.limits
            upsert_discovery_setting(db, "limits.min_score", str(lim.min_score))
            upsert_discovery_setting(
                db, "limits.max_candidates_per_strategy", str(lim.max_candidates_per_strategy)
            )
            upsert_discovery_setting(
                db, "limits.recency_window_years", str(lim.recency_window_years)
            )
        if body.schedule is not None:
            upsert_discovery_setting(
                db, "schedule.refresh_enabled", str(body.schedule.refresh_enabled).lower()
            )
            upsert_discovery_setting(
                db, "schedule.refresh_interval_hours", str(body.schedule.refresh_interval_hours)
            )
            upsert_discovery_setting(
                db,
                "schedule.graph_maintenance_interval_hours",
                str(body.schedule.graph_maintenance_interval_hours),
            )
        if body.cache is not None:
            upsert_discovery_setting(
                db, "cache.similarity_ttl_hours", str(body.cache.similarity_ttl_hours)
            )
        if body.sources is not None:
            sources = body.sources
            upsert_discovery_setting(
                db, "sources.openalex.enabled", str(sources.openalex.enabled).lower()
            )
            upsert_discovery_setting(
                db,
                "sources.semantic_scholar.enabled",
                str(sources.semantic_scholar.enabled).lower(),
            )
            upsert_discovery_setting(
                db, "sources.crossref.enabled", str(sources.crossref.enabled).lower()
            )
            upsert_discovery_setting(
                db, "sources.arxiv.enabled", str(sources.arxiv.enabled).lower()
            )
            upsert_discovery_setting(
                db, "sources.biorxiv.enabled", str(sources.biorxiv.enabled).lower()
            )
            upsert_discovery_setting(
                db, "sources.europe_pmc.enabled", str(sources.europe_pmc.enabled).lower()
            )
        if body.branches is not None:
            branches = body.branches
            upsert_discovery_setting(db, "branches.temperature", str(branches.temperature))
            upsert_discovery_setting(db, "branches.max_clusters", str(branches.max_clusters))
            upsert_discovery_setting(
                db, "branches.max_active_for_retrieval", str(branches.max_active_for_retrieval)
            )
            upsert_discovery_setting(
                db, "branches.query_core_variants", str(branches.query_core_variants)
            )
            upsert_discovery_setting(
                db, "branches.query_explore_variants", str(branches.query_explore_variants)
            )
        if body.monitor_defaults is not None:
            monitor_defaults = body.monitor_defaults
            upsert_discovery_setting(
                db, "monitor_defaults.author_per_refresh", str(monitor_defaults.author_per_refresh)
            )
            upsert_discovery_setting(
                db, "monitor_defaults.search_limit", str(monitor_defaults.search_limit)
            )
            upsert_discovery_setting(
                db, "monitor_defaults.search_temperature", str(monitor_defaults.search_temperature)
            )
            upsert_discovery_setting(
                db, "monitor_defaults.recency_years", str(monitor_defaults.recency_years)
            )
            upsert_discovery_setting(
                db,
                "monitor_defaults.include_preprints",
                str(monitor_defaults.include_preprints).lower(),
            )
            upsert_discovery_setting(
                db,
                "monitor_defaults.semantic_scholar_bulk",
                str(monitor_defaults.semantic_scholar_bulk).lower(),
            )
        if body.embedding_model is not None:
            upsert_discovery_setting(db, "embedding_model", body.embedding_model)
        if body.recommendation_mode is not None:
            mode = str(body.recommendation_mode or "balanced").strip().lower()
            if mode not in {"explore", "balanced", "exploit"}:
                mode = "balanced"
            upsert_discovery_setting(db, "recommendation_mode", mode)

    def _handler(_ctx):
        # Apply every setting upsert in one gated, atomic write unit.
        run_write_unit(db, _apply_settings, label="discovery_settings_update")
        return OperationOutcome(status="completed", message="Discovery settings updated", result={"updated": True})

    try:
        runner.run(
            operation_key="discovery.settings.update",
            handler=_handler,
            trigger_source="user",
            actor=str(user.get("username") or "api_user"),
        )
        try:
            from alma.api.scheduler import (
                reschedule_citation_graph_maintenance,
                reschedule_discovery_refresh,
            )
            enabled_row = db.execute(
                "SELECT value FROM discovery_settings WHERE key = 'schedule.refresh_enabled'"
            ).fetchone()
            interval_row = db.execute(
                "SELECT value FROM discovery_settings WHERE key = 'schedule.refresh_interval_hours'"
            ).fetchone()
            if interval_row:
                refresh_enabled = bool(enabled_row) and str(enabled_row["value"]).strip().lower() == "true"
                reschedule_discovery_refresh(refresh_enabled, int(interval_row["value"]))
            graph_interval_row = db.execute(
                "SELECT value FROM discovery_settings WHERE key = 'schedule.graph_maintenance_interval_hours'"
            ).fetchone()
            if graph_interval_row:
                reschedule_citation_graph_maintenance(int(graph_interval_row["value"]))
        except Exception as e:
            logger.debug("Could not reschedule discovery maintenance jobs: %s", e)
        if body.weights is not None:
            _reevaluate_after_weights_change(db)
        return _read_settings(db)
    except Exception as e:
        raise_internal("Failed to update discovery settings", e)


@router.post(
    "/settings/reset",
    response_model=DiscoverySettingsResponse,
    summary="Reset discovery settings to defaults",
)
def reset_discovery_settings(
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Reset all discovery settings to their default values."""
    runner = OperationRunner(db)

    def _handler(_ctx):
        # Gated, atomic restore of every default setting.
        run_write_unit(
            db,
            lambda: discovery_app.reset_settings_to_defaults(db),
            label="discovery_settings_reset",
        )
        return OperationOutcome(status="completed", message="Discovery settings reset to defaults")

    try:
        runner.run(
            operation_key="discovery.settings.reset",
            handler=_handler,
            trigger_source="user",
            actor=str(user.get("username") or "api_user"),
        )
        _reevaluate_after_weights_change(db)
        return _read_settings(db)
    except Exception as e:
        raise_internal("Failed to reset discovery settings", e)


# ===================================================================
# Discover Similar (with cache)
# ===================================================================

def _similarity_result_items_from_raw(raw_results: list[dict]) -> list[SimilarityResultItem]:
    """Shape raw discovery-engine rows into SimilarityResultItem models.

    The engine emits candidates in the canonical merge shape —
    `{id, source_type, source_key, title, authors, url, doi, score,
    score_breakdown, year, ...}` (see `engine.py::merge_candidate`).
    Historically this helper looked up `recommended_title` / `recommended_*`
    keys that never existed on the merge shape, so every `title` /
    `authors` / `url` / `doi` came back empty. Fixed 2026-04-24 alongside
    T2.
    """
    items: list[SimilarityResultItem] = []
    for r in raw_results:
        breakdown = r.get("score_breakdown")
        if isinstance(breakdown, str):
            try:
                breakdown = json.loads(breakdown)
            except (json.JSONDecodeError, TypeError):
                breakdown = None
        # Prefer the candidate's explicit `paper_id` (corpus-neighbour path
        # sets this to the real `papers.id` so `<PaperCard>` can open the
        # detail panel). For network-sourced rows, fall back to the
        # transient merge key which at least keeps React list keys stable.
        paper_id = str(r.get("paper_id") or r.get("id") or "").strip() or None
        items.append(SimilarityResultItem(
            paper_id=paper_id,
            source_type=str(r.get("source_type") or ""),
            source_key=str(r.get("source_key") or ""),
            title=str(r.get("title") or ""),
            authors=(r.get("authors") or None),
            url=(r.get("url") or None),
            doi=(r.get("doi") or None),
            score=float(r.get("score") or 0),
            score_breakdown=breakdown,
            year=r.get("year"),
        ))
    return items


def _write_similarity_cache(
    db: sqlite3.Connection,
    cache_key: str,
    sorted_ids: list[str],
    items: list[SimilarityResultItem],
) -> None:
    """Persist similarity results into the cache with settings-driven TTL."""
    try:
        from datetime import timedelta
        ttl_row = db.execute(
            "SELECT value FROM discovery_settings WHERE key = 'cache.similarity_ttl_hours'"
        ).fetchone()
        ttl_hours = int(ttl_row["value"]) if ttl_row else 24
        now = utcnow()
        expires_at = now + timedelta(hours=ttl_hours)
        cache_data = [item.model_dump() for item in items]
        # Gated write-behind cache store (best-effort; lock escapes are
        # swallowed since the caller already has the live results).
        run_write_unit(
            db,
            lambda: db.execute(
                """INSERT OR REPLACE INTO similarity_cache
                   (cache_key, paper_ids, results, created_at, expires_at)
                   VALUES (?, ?, ?, ?, ?)""",
                (cache_key, json.dumps(sorted_ids), json.dumps(cache_data),
                 now.isoformat(), expires_at.isoformat()),
            ),
            label="discovery_similarity_cache_store",
        )
    except Exception as exc:
        logger.debug("Cache store failed: %s", redact_sensitive_text(str(exc)))


@router.post(
    "/similar",
    summary="Discover papers similar to selected publications",
)
def discover_similar(
    req: SimilarityRequest,
    db: sqlite3.Connection = Depends(get_db),
):
    """Return cached similar papers inline, or queue a discovery Activity job.

    A fresh cache entry is served synchronously (fast read, no job). A cache
    miss or forced refresh queues the discovery engine on the APS scheduler
    pool and returns an ``activity_envelope``; the frontend polls
    ``GET /activity/{job_id}`` for the ``result.similarity`` payload.
    """
    from alma.api.scheduler import activity_envelope, set_job_status
    from alma.core.job_envelope import start_or_join

    if not req.paper_ids:
        raise HTTPException(status_code=400, detail="No paper IDs provided")

    sorted_ids = sorted(req.paper_ids)
    cache_key = hashlib.sha256(json.dumps(sorted_ids).encode()).hexdigest()[:16]

    if not req.force:
        try:
            row = db.execute(
                "SELECT results, expires_at FROM similarity_cache WHERE cache_key = ?",
                (cache_key,),
            ).fetchone()
            if row:
                from datetime import datetime as _dt
                expires_at = _dt.fromisoformat(row["expires_at"])
                if utcnow() < expires_at:
                    cached_results = json.loads(row["results"])
                    return SimilarityResponse(
                        results=[SimilarityResultItem(**r) for r in cached_results],
                        cached=True,
                        cache_key=cache_key,
                        seed_count=len(req.paper_ids),
                    )
                # Stale entry — evict it in a gated write (best-effort).
                run_write_unit(
                    db,
                    lambda: db.execute(
                        "DELETE FROM similarity_cache WHERE cache_key = ?", (cache_key,)
                    ),
                    label="discovery_similarity_cache_evict",
                )
        except Exception as exc:
            logger.debug("Cache lookup failed: %s", redact_sensitive_text(str(exc)))

    operation_key = f"discovery.similar:{cache_key}"
    paper_ids = list(req.paper_ids)
    limit = req.limit

    def _runner(job_id: str) -> None:
        try:
            from alma.api.models import SimilarityChannelStat
            from alma.discovery.engine import (
                discover_similar_with_meta as discover_similar_candidates_with_meta,
            )

            db_path = str(get_db_path())
            raw_results, meta = discover_similar_candidates_with_meta(
                db_path, paper_ids, limit=limit
            )
            if meta.get("error"):
                raise RuntimeError(meta["error"])
            items = _similarity_result_items_from_raw(raw_results)
            channels = [
                SimilarityChannelStat(**channel)
                for channel in (meta.get("channels") or [])
            ]
            corpus_neighbours = int(meta["corpus_neighbours"])
            unanswered = [channel.name for channel in channels if channel.error]

            # A search a source did not answer is not cached: the next request
            # asks again instead of serving the outage for the cache's lifetime.
            if not unanswered:
                cache_conn = open_db_connection()
                try:
                    _write_similarity_cache(cache_conn, cache_key, sorted_ids, items)
                finally:
                    cache_conn.close()

            payload = SimilarityResponse(
                results=items,
                cached=False,
                cache_key=cache_key,
                seed_count=len(paper_ids),
                channels=channels,
                corpus_neighbours=corpus_neighbours,
            ).model_dump()
            set_job_status(
                job_id,
                status="completed",
                finished_at=utcnow().isoformat(),
                processed=len(items),
                total=len(items),
                message=(
                    f"Similarity ready ({len(items)} results"
                    + (f", {corpus_neighbours} from the corpus" if corpus_neighbours else "")
                    + (f"; did not answer: {', '.join(unanswered)}" if unanswered else "")
                    + ")"
                ),
                result={"similarity": payload},
            )
        except Exception as exc:  # pragma: no cover - runner crash path
            logger.error("Discover similar runner failed: %s", exc)
            set_job_status(
                job_id,
                status="failed",
                finished_at=utcnow().isoformat(),
                message="Discover similar failed",
                error=str(exc),
            )

    # Find the search running for these seeds and publish a new one in one
    # step, so two requests at once start one job.
    job_id, joined = start_or_join(
        operation_key=operation_key,
        job_id_prefix="similar",
        trigger_source="user",
        queued_message=f"Discovering similar papers for {len(paper_ids)} seed(s)",
        runner_factory=lambda jid: lambda: _runner(jid),
        log_message="Queued similarity discovery",
        extra_status_fields={"started_at": utcnow().isoformat()},
    )
    if job_id is None:
        raise HTTPException(
            status_code=500,
            detail="Could not queue the similarity search: the scheduler is not available",
        )
    if joined:
        return activity_envelope(
            job_id,
            status="already_running",
            operation_key=operation_key,
            message="Similarity search already running for these seeds",
            cache_key=cache_key,
        )
    return activity_envelope(
        job_id,
        status="queued",
        operation_key=operation_key,
        message="Queued similarity discovery",
        cache_key=cache_key,
    )


@router.post(
    "/similarity-cache/clear",
    summary="Clear cached similarity-search results",
)
def clear_similarity_cache(
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    runner = OperationRunner(db)

    def _handler(_ctx):
        try:
            count = int(
                (
                    db.execute("SELECT COUNT(*) AS c FROM similarity_cache").fetchone()["c"]
                )
                or 0
            )
        except sqlite3.OperationalError:
            count = 0
        try:
            run_write_unit(
                db,
                lambda: db.execute("DELETE FROM similarity_cache"),
                label="discovery_similarity_cache_clear",
            )
        except sqlite3.OperationalError:
            count = 0
        return OperationOutcome(
            status="completed",
            message=f"Cleared {count} similarity-cache entries",
            result={"deleted": count},
        )

    try:
        op = runner.run(
            operation_key="discovery.similarity_cache.clear",
            handler=_handler,
            trigger_source="user",
            actor=str(user.get("username") or "api_user"),
            queued=False,
        )
        return {"success": True, "operation": op, "deleted": int((op.get("result") or {}).get("deleted") or 0)}
    except Exception as exc:
        raise_internal("Failed to clear similarity cache", exc)


# ===================================================================
# Recommendations
# ===================================================================

@router.post(
    "/impressions",
    response_model=DiscoveryImpressionBatchResponse,
    summary="Record visible Discovery recommendations",
)
def record_discovery_impressions(
    body: DiscoveryImpressionBatch,
    db: sqlite3.Connection = Depends(get_db),
):
    """Persist actual item visibility; unrendered recommendations stay unlabeled."""

    try:
        result = run_write_unit(
            db,
            lambda: discovery_app.record_impressions(
                db,
                [item.model_dump() for item in body.items],
            ),
            label="discovery_impressions",
        )
        return DiscoveryImpressionBatchResponse(**result)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise_internal("Failed to record Discovery impressions", exc)


@router.get(
    "/recommendations/{rec_id}/explain",
    response_model=RecommendationExplainResponse,
    summary="Explain a recommendation's score",
)
def explain_recommendation(
    rec_id: str,
    db: sqlite3.Connection = Depends(get_db),
):
    """Return a detailed breakdown of how a recommendation's score was computed.

    Shows each scoring signal's raw value, weight, and weighted contribution,
    along with human-readable descriptions of what each signal measures.
    """
    row = db.execute(
        f"""
        SELECT
            r.*,
            r.id,
            p.title,
            p.id AS paper_id,
            r.score,
            r.score_breakdown
        FROM recommendations r
        JOIN papers p ON p.id = r.paper_id
        WHERE r.id = ?
          AND {standalone_paper_sql('p')}
        """,
        (rec_id,),
    ).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Recommendation not found")
    row_data = dict(row)

    breakdown_response = _build_explain_breakdown(row_data.get("score_breakdown"))

    return RecommendationExplainResponse(
        id=str(row_data.get("id") or rec_id),
        title=str(row_data.get("title") or row_data.get("paper_id") or row_data.get("id") or rec_id),
        score=float(row_data.get("score") or 0.0),
        source_type=str(row_data.get("source_type") or "lens_retrieval"),
        source_key=str(row_data.get("source_key") or row_data.get("lens_id") or ""),
        breakdown=breakdown_response,
        explanation=None,
    )
