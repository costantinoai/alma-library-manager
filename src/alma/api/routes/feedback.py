"""Feedback-learning API routes used by the public ALMa surface.

The public product no longer exposes the experimental preference
workbench on `main`, but ALMa still needs two small feedback endpoints:

- `/track` for engagement with a paper (opens, link clicks, abstract dwell)
- `/reset` for wiping learned feedback state from Settings
"""

from __future__ import annotations

import logging
import sqlite3

from fastapi import APIRouter, Depends, HTTPException, Response, status
from pydantic import BaseModel, ConfigDict, Field

from alma.api.deps import get_current_user, get_db
from alma.application.paper_actions import VALID_SURFACES
from alma.core.db_write import run_write_unit
from alma.core.operations.activity import record_foreground_action
from alma.services.feedback_substrate import TRACKED_ENGAGEMENT_TYPES, record_paper_engagement

logger = logging.getLogger(__name__)

router = APIRouter(
    dependencies=[Depends(get_current_user)],
    responses={401: {"description": "Unauthorized"}},
)


class TrackRequest(BaseModel):
    """One engagement with a paper. Nothing else is accepted, so nothing else
    can be stored."""

    model_config = ConfigDict(extra="forbid")

    event_type: str = Field(..., description=f"One of {', '.join(TRACKED_ENGAGEMENT_TYPES)}")
    paper_id: str = Field(..., description="The paper engaged with")
    surface: str | None = Field(None, description="Where it happened (a paper-action surface)")
    duration_ms: int | None = Field(None, ge=0, description="Abstract dwell only: time spent")


@router.post(
    "/track",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Track engagement with a paper",
)
def track_interaction(
    body: TrackRequest,
    conn: sqlite3.Connection = Depends(get_db),
):
    """Record a paper open, link click or abstract dwell as a valence-free event.

    Written by ``feedback_substrate.record_paper_engagement`` through the one
    event writer; a repeat inside its window is accepted and not stored. No
    scoring input reads these events.
    """
    if body.surface is not None and body.surface not in VALID_SURFACES:
        raise HTTPException(
            status_code=422,
            detail=f"Invalid surface {body.surface!r}; expected one of {sorted(VALID_SURFACES)}",
        )
    try:
        run_write_unit(
            conn,
            lambda: record_paper_engagement(
                conn,
                body.event_type,
                body.paper_id,
                surface=body.surface,
                duration_ms=body.duration_ms,
            ),
            label="feedback_track",
        )
    except ValueError as exc:  # an event type the owner does not record
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return Response(status_code=status.HTTP_204_NO_CONTENT)


_FEEDBACK_RESET_TABLES = (
    "feedback_events",
    "missing_author_feedback",
    "author_centroids",
    "author_suggestion_cache",
)


@router.post(
    "/reset",
    summary="Reset learned feedback state",
    description=(
        "Wipes every table that encodes user-derived feedback signal — raw "
        "feedback events, author dismissals, author "
        "centroids, and cached author suggestion buckets — and clears "
        "`recommendations.user_action` so past actions no longer count as "
        "evidence. Saved Library papers, followed authors, lenses, and the "
        "corpus itself are preserved."
    ),
)
def reset_feedback_learning(conn: sqlite3.Connection = Depends(get_db)):
    existing = {
        row[0]
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        ).fetchall()
    }

    def _persist() -> dict[str, int]:
        # One gated unit clears every feedback-encoding table + the
        # recommendation actions, so a reset is all-or-nothing. Per-table
        # OperationalError stays best-effort (a missing/odd table is skipped).
        cleared: dict[str, int] = {}
        for table in _FEEDBACK_RESET_TABLES:
            if table not in existing:
                continue
            try:
                count_row = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
                count = int(count_row[0] if count_row else 0)
                conn.execute(f"DELETE FROM {table}")  # noqa: S608 — hardcoded allowlist
                cleared[table] = count
            except sqlite3.OperationalError as exc:
                logger.warning("Could not clear feedback-learning table %s: %s", table, exc)

        if "recommendations" in existing:
            try:
                row = conn.execute(
                    "SELECT COUNT(*) FROM recommendations WHERE user_action IS NOT NULL"
                ).fetchone()
                count = int(row[0] if row else 0)
                conn.execute(
                    "UPDATE recommendations SET user_action = NULL, action_at = NULL "
                    "WHERE user_action IS NOT NULL"
                )
                cleared["recommendations.user_action"] = count
            except sqlite3.OperationalError as exc:
                logger.warning("Could not clear recommendations.user_action: %s", exc)
        return cleared

    cleared = run_write_unit(conn, _persist, label="feedback_reset")
    total = sum(cleared.values())
    # One Activity row records the reset, written after its own unit.
    record_foreground_action(
        conn,
        operation_key="discovery.feedback.reset",
        message=f"Reset learned feedback: {total} rows cleared",
        result={"cleared": cleared, "total_rows_cleared": total},
    )

    return {
        "success": True,
        "cleared": cleared,
        "total_rows_cleared": total,
    }
