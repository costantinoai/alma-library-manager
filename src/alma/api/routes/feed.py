"""Feed inbox routes (transport-only wrappers over application use-cases)."""

from __future__ import annotations

import logging
import sqlite3
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel

from alma.api.deps import get_current_user, get_db, open_db_connection
from alma.api.helpers import raise_internal
from alma.api.models import (
    DiscoveryImpressionBatchResponse,
    FeedImpressionBatch,
    FeedItemResponse,
    FeedMonitorCreateRequest,
    FeedMonitorResponse,
    FeedMonitorUpdateRequest,
    ReorderRequest,
    discovery_setting_field,
)
from alma.application import feed as feed_app
from alma.application import feed_monitors as monitor_app
from alma.application.discovery.observations import record_impressions
from alma.application.feed_rows import FEED_INBOX_DAYS, FEED_SOURCES, WEAK_KEYWORD_SCORE
from alma.core.db_write import run_write_unit
from alma.core.operations.activity import record_foreground_action
from alma.core.operations.models import ActivityJobContext
from alma.core.settings_helpers import upsert_discovery_setting
from alma.core.time import utcnow
from alma.discovery.defaults import DISCOVERY_SETTINGS_DEFAULTS, read_discovery_settings

logger = logging.getLogger(__name__)

router = APIRouter(
    dependencies=[Depends(get_current_user)],
    responses={401: {"description": "Unauthorized"}},
)


class FeedBulkActionRequest(BaseModel):
    feed_item_ids: list[str]
    action: str


class FeedSettings(BaseModel):
    """Opt-in auto-refresh settings for the feed inbox.

    Persisted in the shared ``discovery_settings`` KV store under the
    ``schedule.feed_refresh_*`` keys. The switch and the interval beside it
    live in the Feed page header. Default OFF — the periodic job registers only
    when enabled AND interval > 0.
    """

    auto_refresh_enabled: bool = (
        DISCOVERY_SETTINGS_DEFAULTS["schedule.feed_refresh_enabled"] == "true"
    )
    refresh_interval_hours: int = discovery_setting_field(
        "schedule.feed_refresh_interval_hours", int
    )


class FeedSettingsUpdateResponse(FeedSettings):
    """The stored settings, and why the live schedule could not follow them (else None)."""

    reschedule_error: str | None = None


@router.get("/settings", response_model=FeedSettings, summary="Get feed auto-refresh settings")
def get_feed_settings(db: sqlite3.Connection = Depends(get_db)):
    """Return the feed inbox auto-refresh opt-in + interval."""
    kv = read_discovery_settings(db)
    return FeedSettings(
        auto_refresh_enabled=kv["schedule.feed_refresh_enabled"].lower() == "true",
        refresh_interval_hours=int(kv["schedule.feed_refresh_interval_hours"]),
    )


@router.put(
    "/settings",
    response_model=FeedSettingsUpdateResponse,
    summary="Update feed auto-refresh settings",
)
def update_feed_settings(
    body: FeedSettings,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Persist the feed auto-refresh settings and (re)register the periodic job.

    The two KV upserts run in one gated write unit (SQLite write discipline);
    rescheduling happens after the commit so the live scheduler matches the new
    setting without a restart. A reschedule that fails leaves the settings
    stored and says so in ``reschedule_error`` (and a WARNING): the scheduler
    still runs the old interval until the next restart or save.
    """
    def _apply() -> None:
        upsert_discovery_setting(db, "schedule.feed_refresh_enabled", str(body.auto_refresh_enabled).lower())
        upsert_discovery_setting(db, "schedule.feed_refresh_interval_hours", str(body.refresh_interval_hours))

    run_write_unit(db, _apply, label="feed_settings_update")

    reschedule_error: str | None = None
    try:
        from alma.api.scheduler import reschedule_feed_refresh

        reschedule_feed_refresh(body.auto_refresh_enabled, body.refresh_interval_hours)
    except Exception as exc:
        logger.warning("Could not reschedule the feed refresh job: %s", exc)
        reschedule_error = str(exc)

    return FeedSettingsUpdateResponse(**body.model_dump(), reschedule_error=reschedule_error)


def _queue_feed_refresh(
    *,
    operation_key: str,
    job_id_prefix: str,
    queued_message: str,
    running_message: str,
    total: int,
    refresh,
) -> dict:
    """Queue one Feed refresh as an Activity job, or join the one already running.

    A refresh asks OpenAlex once per monitor, so it never runs inside the
    request (golden rule 3). ``refresh(conn, ctx)`` is the application call the
    job makes; it returns the refresh summary, or None when the monitor is gone.
    Finding a running job and publishing a new one is one step
    (``job_envelope.start_or_join``), so a double click joins the first job.
    """
    from alma.api.scheduler import activity_envelope, set_job_status
    from alma.core.job_envelope import start_or_join

    def _runner_factory(job_id: str):
        def _run() -> dict:
            conn = open_db_connection()
            try:
                result = refresh(conn, ActivityJobContext(job_id))
            finally:
                conn.close()
            if result is None:
                # The monitor was deleted between the request and the run.
                return {"found": False, "message": "Feed monitor not found"}
            final_status, final_message = feed_app.feed_refresh_outcome(result)
            if final_status == "failed":
                # Every monitor failed: a terminal failed row, kept by the scheduler.
                set_job_status(
                    job_id,
                    status="failed",
                    finished_at=utcnow().isoformat(),
                    processed=total,
                    total=total,
                    message=final_message,
                    error=final_message,
                    result=result,
                )
                return result
            # The scheduler ends the row as completed with this message and result.
            set_job_status(job_id, processed=total, total=total)
            return {**result, "message": final_message}

        return _run

    job_id, joined = start_or_join(
        operation_key=operation_key,
        job_id_prefix=job_id_prefix,
        trigger_source="user",
        queued_message=queued_message,
        runner_factory=_runner_factory,
        log_message=queued_message,
        extra_status_fields={"started_at": utcnow().isoformat(), "processed": 0, "total": total},
    )
    if not job_id:
        raise HTTPException(
            status_code=500, detail="Could not queue the feed refresh: no scheduler"
        )
    if joined:
        return activity_envelope(
            job_id,
            status="already_running",
            operation_key=operation_key,
            message=running_message,
            total=total,
        )
    return activity_envelope(
        job_id,
        status="queued",
        operation_key=operation_key,
        message=queued_message,
        total=total,
        processed=0,
    )


@router.get(
    "",
    summary="List feed inbox items",
)
def list_feed_items(
    status: str | None = Query(
        default=None,
        description="Optional status filter: all | new | add | like | love | dislike",
    ),
    sort: str = Query(
        default="chronological",
        description="Sort order: chronological (default) or relevance",
    ),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    since_days: int = Query(
        default=FEED_INBOX_DAYS,
        ge=1,
        le=3650,
        description=(
            "Restrict to items published (or fetched) within the last N days. "
            f"Defaults to {FEED_INBOX_DAYS}."
        ),
    ),
    hide_library: bool = Query(
        False,
        description="Hide papers already saved to the Library or on the reading list.",
    ),
    sources: list[Literal[tuple(FEED_SOURCES)]] | None = Query(  # type: ignore[valid-type]
        default=None,
        description=(
            "Only papers brought by these sources; repeat the parameter for more than one. "
            "authors: followed authors. keywords: keyword, topic, preprint and branch monitors. "
            "journals: followed journals. Omit for all."
        ),
    ),
    hide_weak: bool = Query(
        False,
        description=(
            "Leave out papers that only a keyword rule brought and that score below "
            f"{WEAK_KEYWORD_SCORE}."
        ),
    ),
    db: sqlite3.Connection = Depends(get_db),
):
    """Return feed inbox items from feed_items table."""
    try:
        items, total = feed_app.list_feed_items(
            db,
            status=status,
            sort=sort,
            limit=limit,
            offset=offset,
            since_days=since_days,
            sources=sources,
            hide_weak=hide_weak,
            hide_library=hide_library,
        )
        return {"items": [FeedItemResponse(**item).model_dump() for item in items], "total": total}
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise_internal("Failed to list feed items", exc)


@router.get(
    "/status",
    summary="Feed refresh status",
)
def get_feed_status(
    db: sqlite3.Connection = Depends(get_db),
):
    """Return lightweight feed status, including the last successful refresh.

    ``last_refresh_at`` is the latest ``finished_at`` across completed full
    inbox or per-monitor feed refreshes in ``operation_status``. ``new_count``
    counts the distinct visible papers whose card has not been on screen yet.
    """
    try:
        _, last = feed_app.latest_feed_fetch_window(db)
        return {
            "last_refresh_at": last,
            "new_count": feed_app.count_new_feed_items(db),
            "last_seen_at": feed_app.get_feed_last_seen(db),
        }
    except Exception as exc:
        raise_internal("Failed to read feed status", exc)


@router.post(
    "/seen",
    summary="Start a Feed visit",
    description=(
        "Stamps the visit and decides the skips of papers seen during earlier visits. "
        "Feed New is cleared only by a card being seen (POST /feed/impressions)."
    ),
)
def post_feed_seen(
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Start a Feed visit: decide earlier visits' skips, then stamp this one.

    Separate from the GET on purpose: reading the Feed remains a pure read.
    It does not change Feed New, which only a seen card clears.
    """
    try:
        stamp = run_write_unit(db, lambda: feed_app.mark_feed_seen(db))
    except Exception as exc:
        raise_internal("Failed to mark the feed as seen", exc)
    return {"last_seen_at": stamp}


@router.post(
    "/impressions",
    response_model=DiscoveryImpressionBatchResponse,
    summary="Record visible Feed cards",
)
def record_feed_impressions(
    body: FeedImpressionBatch,
    db: sqlite3.Connection = Depends(get_db),
):
    """Mark the papers of the Feed cards actually seen (read by the Feed's skip check)."""
    try:
        result = run_write_unit(
            db,
            lambda: record_impressions(db, [item.model_dump() for item in body.items]),
            label="feed_impressions",
        )
        return DiscoveryImpressionBatchResponse(**result)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise_internal("Failed to record Feed impressions", exc)


@router.get(
    "/monitors",
    summary="List feed monitors",
)
def list_feed_monitors(
    db: sqlite3.Connection = Depends(get_db),
):
    try:
        items = monitor_app.list_feed_monitors(db)
        return [FeedMonitorResponse(**item).model_dump() for item in items]
    except Exception as exc:
        raise_internal("Failed to list feed monitors", exc)


@router.get(
    "/monitors/venue-search",
    summary="Autocomplete OpenAlex journals/venues for a journal monitor",
)
def venue_search(q: str):
    """Search OpenAlex sources (journals) by name for the journal-follow UI.

    Pure read — no DB access. Defined BEFORE the dynamic ``/monitors/{id}``
    routes so the literal path is not captured as a monitor id. ``?search=``
    is the paid OpenAlex cost class, so this is only ever called interactively
    from the follow UI, never by a background job.
    """
    query = (q or "").strip()
    if not query:
        return {"results": []}
    try:
        from alma.discovery import openalex_related

        return {"results": openalex_related.search_sources(query, limit=10)}
    except Exception as exc:
        raise_internal("Failed to search journals", exc)


@router.post(
    "/monitors",
    summary="Create a non-author feed monitor",
)
def create_feed_monitor(
    payload: FeedMonitorCreateRequest,
    db: sqlite3.Connection = Depends(get_db),
):
    try:
        created = monitor_app.create_feed_monitor(
            db,
            monitor_type=payload.monitor_type,
            query=payload.query,
            label=payload.label,
            config=payload.config,
            source_id=payload.source_id,
            filter_keywords=payload.filter_keywords,
        )
        # One Activity row through the request's own gated connection.
        record_foreground_action(
            db,
            operation_key="feed.monitor_create",
            message=f"Created {created.get('monitor_type')} monitor '{created.get('label')}'",
            result={"monitor_id": created.get("id")},
        )
        return FeedMonitorResponse(**created).model_dump()
    except sqlite3.IntegrityError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise_internal("Failed to create feed monitor", exc)


@router.put(
    "/monitors/order",
    summary="Reorder feed monitors (drag-to-reorder)",
)
def reorder_feed_monitors(
    payload: ReorderRequest,
    db: sqlite3.Connection = Depends(get_db),
):
    """Persist a new display order. Defined BEFORE /monitors/{id} so the literal
    'order' path is not captured as a monitor id."""
    try:
        monitor_app.reorder_feed_monitors(db, payload.ordered_ids)
        return {"success": True, "count": len(payload.ordered_ids)}
    except Exception as exc:
        raise_internal("Failed to reorder feed monitors", exc)


@router.delete(
    "/monitors/{monitor_id}",
    summary="Delete a non-author feed monitor",
)
def delete_feed_monitor(
    monitor_id: str,
    db: sqlite3.Connection = Depends(get_db),
):
    try:
        deleted = monitor_app.delete_feed_monitor(db, monitor_id)
        if not deleted:
            raise HTTPException(status_code=404, detail="Feed monitor not found")
        record_foreground_action(
            db,
            operation_key="feed.monitor_delete",
            message=f"Deleted feed monitor {monitor_id}",
            result={"monitor_id": monitor_id},
        )
        return {"success": True, "monitor_id": monitor_id}
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except HTTPException:
        raise
    except Exception as exc:
        raise_internal("Failed to delete feed monitor", exc)


@router.put(
    "/monitors/{monitor_id}",
    summary="Update a feed monitor",
)
def update_feed_monitor(
    monitor_id: str,
    payload: FeedMonitorUpdateRequest,
    db: sqlite3.Connection = Depends(get_db),
):
    if payload.query is None and payload.label is None and payload.enabled is None and payload.config is None:
        raise HTTPException(status_code=400, detail="No monitor changes were provided")
    try:
        updated = monitor_app.update_feed_monitor(
            db,
            monitor_id,
            query=payload.query,
            label=payload.label,
            enabled=payload.enabled,
            config=payload.config,
        )
        if updated is None:
            raise HTTPException(status_code=404, detail="Feed monitor not found")
        record_foreground_action(
            db,
            operation_key="feed.monitor_update",
            message=f"Updated feed monitor '{updated.get('label')}'",
            result={"monitor_id": monitor_id, "changed": payload.model_dump(exclude_none=True)},
        )
        return FeedMonitorResponse(**updated).model_dump()
    except sqlite3.IntegrityError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except HTTPException:
        raise
    except Exception as exc:
        raise_internal("Failed to update feed monitor", exc)


@router.post(
    "/refresh",
    summary="Refresh feed inbox from active monitors",
)
def refresh_feed_inbox(db: sqlite3.Connection = Depends(get_db)):
    """Queue a fetch of recent works from every active monitor (an Activity job)."""
    try:
        # A helper whose caller owns the write unit: this route is that caller.
        run_write_unit(db, lambda: monitor_app.sync_author_monitors(db), label="sync_author_monitors")
        active_total = sum(
            1 for monitor in monitor_app.list_feed_monitors(db) if monitor.get("enabled", True)
        )
        return _queue_feed_refresh(
            operation_key="feed.refresh_inbox",
            job_id_prefix="feed_refresh",
            queued_message=f"Queued feed refresh for {active_total} active monitors",
            running_message="Feed refresh already running",
            total=active_total,
            refresh=lambda conn, ctx: feed_app.refresh_feed_inbox(conn, ctx=ctx),
        )
    except HTTPException:
        raise
    except Exception as exc:
        raise_internal("Failed to refresh feed inbox", exc)


@router.post(
    "/monitors/{monitor_id}/refresh",
    summary="Refresh one feed monitor",
)
def refresh_feed_monitor(
    monitor_id: str,
    db: sqlite3.Connection = Depends(get_db),
):
    """Queue a refresh of one monitor (an Activity job); 404 for an unknown monitor."""
    try:
        # A helper whose caller owns the write unit: this route is that caller.
        run_write_unit(db, lambda: monitor_app.sync_author_monitors(db), label="sync_author_monitors")
        monitor = next(
            (
                item
                for item in monitor_app.list_feed_monitors(db)
                if str(item.get("id") or "") == str(monitor_id or "")
            ),
            None,
        )
        if monitor is None:
            raise HTTPException(status_code=404, detail="Feed monitor not found")
        monitor_label = str(monitor.get("label") or monitor_id)
        return _queue_feed_refresh(
            operation_key=f"feed.monitor.refresh:{monitor_id}",
            job_id_prefix="feed_monitor_refresh",
            queued_message=f"Queued feed monitor refresh for {monitor_label}",
            running_message=f"Feed monitor refresh already running for {monitor_label}",
            total=1,
            refresh=lambda conn, ctx: feed_app.refresh_feed_monitor(conn, monitor_id, ctx=ctx),
        )
    except HTTPException:
        raise
    except Exception as exc:
        raise_internal("Failed to refresh feed monitor", exc)


@router.post("/bulk-action", summary="Apply one action to multiple feed items")
def bulk_feed_action(
    body: FeedBulkActionRequest,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Apply one action item by item; the response names every item that failed and why."""
    if body.action not in feed_app.VALID_FEED_ACTIONS:
        raise HTTPException(status_code=400, detail=f"Invalid feed action: {body.action}")
    results: list[dict] = []
    failed: list[dict] = []
    for feed_item_id in body.feed_item_ids:
        fid = str(feed_item_id or "").strip()
        try:
            # One unit per item, not one around the loop: a bulk action must
            # not hold the writer across ten items, and one bad id must not roll
            # the other nine back.
            result = run_write_unit(
                db,
                lambda fid=fid: feed_app.apply_feed_action(db, fid, body.action),
                label="feed_action_bulk",
            )
        except Exception as exc:
            logger.warning("Bulk feed action %s failed for %s: %s", body.action, fid, exc)
            failed.append({"feed_item_id": fid, "error": str(exc)})
            continue
        if result is None:
            failed.append({"feed_item_id": fid, "error": "Feed item not found"})
            continue
        results.append(result)
    return {
        "affected": len(results),
        "action": body.action,
        "results": results,
        "failed": failed,
    }
