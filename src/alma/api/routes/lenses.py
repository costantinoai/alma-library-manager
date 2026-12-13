"""Discovery lens routes (transport-only wrappers over application layer)."""

from __future__ import annotations

import logging
import sqlite3
from functools import partial

from fastapi import APIRouter, Depends, HTTPException, Query, status

from alma.api.deps import get_current_user, get_db
from alma.api.helpers import ActivityJobContext, raise_internal
from alma.api.models import (
    LensBranchPreviewResponse,
    LensCreate,
    LensResponse,
    LensUpdate,
    RecommendationResponse,
    ReorderRequest,
)
from alma.application import discovery as discovery_app
from alma.core.db_write import run_write_unit
from alma.core.operations import OperationOutcome, OperationRunner
from alma.core.time import utcnow, utcnow_aware

logger = logging.getLogger(__name__)

router = APIRouter(
    dependencies=[Depends(get_current_user)],
    responses={401: {"description": "Unauthorized"}},
)


@router.get("", response_model=list[LensResponse], summary="List discovery lenses")
def list_lenses(
    is_active: bool | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    db: sqlite3.Connection = Depends(get_db),
):
    try:
        return discovery_app.list_lenses(db, is_active=is_active, limit=limit, offset=offset)
    except Exception as exc:
        raise_internal("Failed to list discovery lenses", exc)


@router.post("", response_model=LensResponse, status_code=status.HTTP_201_CREATED, summary="Create a discovery lens")
def create_lens(
    body: LensCreate,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    runner = OperationRunner(db)

    def _handler(_ctx):
        lens = discovery_app.create_lens(
            db,
            name=body.name,
            context_type=body.context_type,
            context_config=body.context_config,
            weights=body.weights,
        )
        return OperationOutcome(
            status="completed",
            message=(
                f"Discovery lens '{lens['name']}' already exists"
                if lens.get("already_existed")
                else f"Created discovery lens '{body.name}'"
            ),
            result={"lens_id": lens["id"], "already_existed": bool(lens.get("already_existed"))},
        )

    try:
        op = runner.run(
            operation_key=f"discovery.lens.create:{body.context_type}",
            handler=_handler,
            trigger_source="user",
            actor=str(user.get("username") or "api_user"),
            queued=False,
            write_unit=True,
        )
        lens_id = str((op.get("result") or {}).get("lens_id") or "")
        lens = discovery_app.get_lens(db, lens_id)
        if lens is None:
            raise HTTPException(status_code=500, detail="Lens created but could not be reloaded")
        return {**lens, "already_existed": bool((op.get("result") or {}).get("already_existed"))}
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except HTTPException:
        raise
    except Exception as exc:
        raise_internal("Failed to create discovery lens", exc)


@router.put("/order", summary="Reorder discovery lenses (drag-to-reorder)")
def reorder_lenses(
    body: ReorderRequest,
    db: sqlite3.Connection = Depends(get_db),
):
    """Persist a new lens display order. Defined BEFORE /{lens_id} so the
    literal 'order' path is not captured as a lens id."""
    try:
        discovery_app.reorder_lenses(db, body.ordered_ids)
        return {"success": True, "count": len(body.ordered_ids)}
    except Exception as exc:
        raise_internal("Failed to reorder discovery lenses", exc)


@router.post(
    "/{lens_id}/seen",
    summary="Mark one Discovery lens as reviewed",
    description=(
        "Stamps the lens only after its recommendation deck renders. Home reads "
        "this owner state but never changes it."
    ),
)
def mark_lens_seen(
    lens_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    if discovery_app.get_lens(db, lens_id) is None:
        raise HTTPException(status_code=404, detail="Lens not found")
    try:
        stamp = run_write_unit(
            db,
            lambda: discovery_app.mark_lens_seen(db, lens_id),
            label="discovery_lens_seen",
        )
    except Exception as exc:
        raise_internal("Failed to mark Discovery lens as reviewed", exc)
    return {"lens_id": lens_id, "last_seen_at": stamp}


@router.put("/{lens_id}", response_model=LensResponse, summary="Update discovery lens")
def update_lens(
    lens_id: str,
    body: LensUpdate,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    runner = OperationRunner(db)

    def _handler(_ctx):
        lens = discovery_app.update_lens(
            db,
            lens_id,
            name=body.name,
            context_config=body.context_config,
            weights=body.weights,
            branch_controls=body.branch_controls,
            is_active=body.is_active,
        )
        if lens is None:
            return OperationOutcome(status="noop", message="Lens not found", result={"lens_id": lens_id})
        return OperationOutcome(status="completed", message="Lens updated", result={"lens_id": lens_id})

    try:
        op = runner.run(
            operation_key=f"discovery.lens.update:{lens_id}",
            handler=_handler,
            trigger_source="user",
            actor=str(user.get("username") or "api_user"),
            queued=False,
            write_unit=True,
        )
        if op["status"] == "noop":
            raise HTTPException(status_code=404, detail="Lens not found")
        lens = discovery_app.get_lens(db, lens_id)
        if lens is None:
            raise HTTPException(status_code=404, detail="Lens not found")
        return lens
    except HTTPException:
        raise
    except Exception as exc:
        raise_internal("Failed to update discovery lens", exc)


@router.delete("/{lens_id}", summary="Delete discovery lens")
def delete_lens(
    lens_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    runner = OperationRunner(db)

    def _handler(_ctx):
        deleted = discovery_app.delete_lens(db, lens_id)
        if not deleted:
            return OperationOutcome(status="noop", message="Lens not found", result={"deleted": False})
        return OperationOutcome(status="completed", message="Lens deleted", result={"deleted": True})

    try:
        op = runner.run(
            operation_key=f"discovery.lens.delete:{lens_id}",
            handler=_handler,
            trigger_source="user",
            actor=str(user.get("username") or "api_user"),
            queued=False,
            write_unit=True,
        )
        if op["status"] == "noop":
            raise HTTPException(status_code=404, detail="Lens not found")
        return {"success": True, "operation": op}
    except HTTPException:
        raise
    except Exception as exc:
        raise_internal("Failed to delete discovery lens", exc)


@router.get("/{lens_id}/recommendations", response_model=list[RecommendationResponse], summary="List recommendations for a lens")
def list_lens_recommendations(
    lens_id: str,
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    hide_library: bool = Query(
        default=False,
        description="Hide papers already saved to the Library or on the reading list.",
    ),
    db: sqlite3.Connection = Depends(get_db),
):
    try:
        lens = discovery_app.get_lens(db, lens_id)
        if lens is None:
            raise HTTPException(status_code=404, detail="Lens not found")
        rows = discovery_app.list_lens_recommendations(
            db, lens_id, limit=limit, offset=offset, hide_library=hide_library
        )
        return [RecommendationResponse(**r) for r in rows]
    except HTTPException:
        raise
    except Exception as exc:
        raise_internal("Failed to list lens recommendations", exc)


@router.get(
    "/{lens_id}/branches",
    response_model=LensBranchPreviewResponse | None,
    summary="Read the stored branch preview for a lens",
)
def preview_lens_branches(
    lens_id: str,
    max_branches: int = Query(default=6, ge=2, le=12),
    resolution: float | None = Query(default=None, ge=0.5, le=3.0),
    db: sqlite3.Connection = Depends(get_db),
):
    try:
        from alma.application.discovery.branch_preview import read_preview

        return read_preview(db, lens_id, dict(
            max_branches=max_branches, resolution=resolution,
        ))
    except KeyError as exc:
        raise HTTPException(status_code=404, detail="Lens not found") from exc
    except HTTPException:
        raise
    except Exception as exc:
        raise_internal("Failed to read lens branch preview", exc)


@router.get("/{lens_id}/adaptation", summary="Which units of a lens rank with learned weights")
def read_lens_adaptation(lens_id: str, db: sqlite3.Connection = Depends(get_db)):
    """The lens note: every branch whose ranking weights moved with its verdicts. Pure read."""
    from alma.application.discovery.adaptive_weights import lens_adaptation
    from alma.discovery.defaults import read_discovery_settings

    if discovery_app.get_lens(db, lens_id) is None:
        raise HTTPException(status_code=404, detail="Lens not found")
    return lens_adaptation(db, lens_id, read_discovery_settings(db))


@router.post(
    "/{lens_id}/adaptation/reset", summary="Return a lens's ranking weights to the baseline"
)
def reset_lens_adaptation(lens_id: str, db: sqlite3.Connection = Depends(get_db)):
    """Reset: every unit back to the configured weights; earlier verdicts are not read again."""
    from alma.application.discovery.adaptive_weights import reset_lens_weights
    from alma.core.operations.activity import record_foreground_action

    lens = discovery_app.get_lens(db, lens_id)
    if lens is None:
        raise HTTPException(status_code=404, detail="Lens not found")
    count = run_write_unit(
        db,
        lambda: reset_lens_weights(db, lens_id, now=utcnow_aware()),
        label=f"adaptive weights reset: {lens_id}",
    )
    record_foreground_action(
        db,
        operation_key="discovery.adaptive_weights.reset",
        message=f"Ranking weights of lens '{lens['name']}' reset: {count} unit(s) back to the baseline",
        result={"lens_id": lens_id, "reset_units": count},
    )
    return {"lens_id": lens_id, "reset_units": count}


@router.post("/{lens_id}/branches/refresh", status_code=202)
def refresh_lens_branches(
    lens_id: str,
    max_branches: int = Query(default=6, ge=2, le=12),
    resolution: float | None = Query(default=None, ge=0.5, le=3.0),
    force: bool = False,
    db: sqlite3.Connection = Depends(get_db),
):
    from alma.application.discovery.branch_preview import request_preview

    try:
        return request_preview(db, lens_id, dict(
            max_branches=max_branches, resolution=resolution,
        ), force=force)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail="Lens not found") from exc
    except Exception as exc:
        raise_internal("Failed to queue lens branch preview", exc)


@router.post("/{lens_id}/refresh", summary="Refresh recommendations for a lens")
def refresh_lens(
    lens_id: str,
    limit: int = Query(default=50, ge=1, le=200),
    rebuild_branches: bool = Query(
        default=False,
        description="Recluster this lens's branches in this refresh, instead of keeping them.",
    ),
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Queue a lens refresh on the APS scheduler pool.

    Per the Activity-envelope migration pattern (see `tasks/lessons.md`): the
    request thread validates synchronously (404 on missing lens, dedup via
    `find_active_job`), seeds `operation_status`, schedules the runner, and
    returns the queued envelope in ~100 ms. The runner opens its own SQLite
    connection (don't reuse the request-scoped `db` inside the scheduler
    thread) and writes the final `result=` payload via `set_job_status`.

    Frontends poll `GET /activity/{job_id}` for status; `useOperationToasts`
    auto-invalidates `lens-recommendations` on `discovery.*` completion, so
    no per-call cache wiring is needed.
    """

    from alma.api.deps import open_db_connection
    from alma.api.scheduler import activity_envelope, find_active_job, set_job_status
    from alma.core.job_envelope import start_or_join

    lens_row = discovery_app.get_lens(db, lens_id)
    if lens_row is None:
        raise HTTPException(status_code=404, detail="Lens not found")
    lens_label = f"'{lens_row['name']}'"

    # A rebuild has its own key: a plain refresh in flight cannot do its work, so
    # it queues behind that one (`refresh_lens_recommendations` runs one at a
    # time). A plain refresh does join a rebuild, which refreshes the lens anyway.
    refresh_key = f"discovery.lens.refresh:{lens_id}"
    rebuild_key = f"{refresh_key}:rebuild"
    operation_key = rebuild_key if rebuild_branches else refresh_key
    operation_label = "Branch rebuild" if rebuild_branches else "Lens refresh"
    actor = str(user.get("username") or "api_user")

    def _runner(job_id: str) -> None:
        # Scheduler thread owns its own connection — never reuse the
        # request-scoped `db` here (see lessons → "Activity envelope migration
        # pattern" point 4).
        runner_conn = open_db_connection()
        try:
            # The shared scheduler-backed context: `job_id` lets the lanes nest
            # under this job, and every step keeps its `data` in Activity (a
            # local shim here dropped it: lane channels, graph cache, external
            # lanes and the lexical source never reached the log; ledger 113).
            ctx = ActivityJobContext(job_id)
            ctx.log_step(
                "load_lens",
                f"Lens refresh ({lens_label}): loading lens and seed papers",
            )
            result = discovery_app.refresh_lens_recommendations(
                runner_conn,
                lens_id,
                trigger_source="user",
                limit=limit,
                ctx=ctx,
                rebuild_branches=rebuild_branches,
            )
            # No commit here: the refresh writes its materialization and its
            # deck swap in its own gated write sections and leaves no
            # transaction open on this connection.

            if result is None:
                # Race: lens deleted between the pre-check and the runner.
                set_job_status(
                    job_id,
                    status="failed",
                    finished_at=utcnow().isoformat(),
                    message=f"Lens {lens_label} not found",
                    error="lens_not_found",
                    result={"lens_id": lens_id, "reason": "lens_not_found"},
                )
                return

            inserted = int(result.get("inserted") or 0)
            terminal_message = (
                f"Lens {lens_label}: {inserted} recommendations generated"
                if inserted
                else f"Lens {lens_label}: no new recommendations"
            )
            structure = result.get("branch_structure") or {}
            if structure.get("reason"):
                terminal_message += f"; {structure['message']}"
            lost_lanes = result.get("lost_lanes") or []
            if lost_lanes:
                terminal_message += "; built without " + ", ".join(
                    str(lane["label"]) for lane in lost_lanes
                )
            set_job_status(
                job_id,
                status="completed",
                finished_at=utcnow().isoformat(),
                processed=inserted,
                total=int(limit),
                message=terminal_message,
                result=result,
            )
        except Exception as exc:
            logger.exception("Lens refresh runner failed for %s", lens_id)
            set_job_status(
                job_id,
                status="failed",
                finished_at=utcnow().isoformat(),
                message=f"Lens refresh ({lens_label}) failed",
                error=str(exc),
            )
        finally:
            try:
                runner_conn.close()
            except sqlite3.Error as exc:
                # The run's outcome is already stored; a failed close must not
                # replace it, so it is logged instead of raised.
                logger.warning("Lens refresh %s: closing its connection failed: %s", job_id, exc)

    # A plain refresh joins a rebuild in flight. Its own key is then found and
    # published in one step (`start_or_join`): of two asks at once, one starts
    # the job and the other joins it.
    rebuilding = None if rebuild_branches else find_active_job(rebuild_key)
    if rebuilding:
        job_id, joined = str(rebuilding.get("job_id") or ""), True
    else:
        try:
            job_id, joined = start_or_join(
                operation_key=operation_key,
                job_id_prefix="lens_refresh",
                trigger_source="user",
                queued_message=f"{operation_label} ({lens_label}): queued",
                runner_factory=lambda jid: partial(_runner, jid),
                extra_status_fields={
                    "started_at": utcnow().isoformat(),
                    "processed": 0,
                    "total": int(limit),
                },
            )
        except Exception as exc:
            raise_internal("Failed to schedule lens refresh", exc)
        if job_id is None:
            raise HTTPException(
                status_code=503, detail="Scheduler unavailable; nothing was queued."
            )
    if joined:
        return activity_envelope(
            job_id,
            status="already_running",
            operation_key=operation_key,
            message=f"{operation_label} ({lens_label}) already running",
            lens_id=lens_id,
        )

    return activity_envelope(
        job_id,
        status="queued",
        operation_key=operation_key,
        message=f"{operation_label} ({lens_label}) queued",
        lens_id=lens_id,
        actor=actor,
    )
