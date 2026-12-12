"""Tag suggestion routes: generate, read, accept, dismiss.

Mounted at ``/api/v1/tags/suggestions`` behind the add-on gate. Merging tags stays
in core; a merge or a delete reaches ``tag_suggestions`` through ``on_tag_merged``
and ``on_tag_deleted``.
"""

import logging
import sqlite3
from functools import partial

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, Field

from alma.api.deps import get_current_user, get_db, open_db_connection
from alma.api.helpers import raise_internal
from alma.application import library as library_app
from alma.core.db_write import run_write_unit
from alma.core.operations.activity import record_foreground_action
from alma.core.time import utcnow

logger = logging.getLogger(__name__)

router = APIRouter(
    dependencies=[Depends(get_current_user)],
    responses={401: {"description": "Unauthorized"}},
)


# ---------------------------------------------------------------------------
# Request / Response models
# ---------------------------------------------------------------------------


class TagSuggestionResponse(BaseModel):
    """A single tag suggestion for a publication."""

    paper_id: str = Field(..., description="Paper UUID")
    tag: str = Field(..., description="Suggested tag name")
    tag_id: str | None = Field(None, description="Tag UUID (if tag already exists)")
    confidence: float = Field(..., description="Confidence score (0-1)")
    source: str = Field(..., description="Suggestion source: embedding, tfidf, topic, or rule")
    accepted: bool = Field(False, description="Whether the suggestion has been accepted")
    created_at: str | None = Field(None, description="When the suggestion was created")


class TagSuggestionsResponse(BaseModel):
    """Wrapped response for publication tag suggestions."""

    suggestions: list[TagSuggestionResponse] = Field(
        default_factory=list,
        description="Tag suggestions for the requested publication",
    )
    paper_title: str | None = Field(
        None,
        description="Publication title when available",
    )


class AcceptTagRequest(BaseModel):
    """Request body for accepting a tag suggestion."""

    tag: str = Field(..., description="Tag name to accept")


class BulkSuggestResponse(BaseModel):
    """Response for bulk tag suggestion generation."""

    job_id: str = Field(..., description="Background job identifier")
    operation_id: str | None = Field(None, description="Canonical operation identifier")
    status: str | None = Field(None, description="Operation enqueue status")
    activity_url: str | None = Field(None, description="Activity log URL")
    operation_key: str | None = Field(None, description="Operation dedupe key")
    message: str = Field(..., description="Status message")


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------


@router.get(
    "/{paper_id}",
    response_model=TagSuggestionsResponse,
    summary="Get tag suggestions for a publication",
    description="Returns AI-generated tag suggestions for the specified publication.",
)
def get_tag_suggestions(
    paper_id: str,
    max_tags: int = 5,
    db: sqlite3.Connection = Depends(get_db),
    _user: dict = Depends(get_current_user),
) -> TagSuggestionsResponse:
    """Get cached tag suggestions for a single publication.

    Args:
        paper_id: Paper UUID identifier.
        max_tags: Maximum number of suggestions to return.

    Returns:
        List of tag suggestion objects.
    """
    try:
        title_row = db.execute(
            "SELECT title FROM papers WHERE id = ? LIMIT 1",
            (paper_id,),
        ).fetchone()
        paper_title = title_row["title"] if title_row else None

        cached = db.execute(
            """
            SELECT paper_id, tag, tag_id, confidence, source, accepted, created_at
            FROM tag_suggestions
            WHERE paper_id = ?
            ORDER BY confidence DESC
            LIMIT ?
            """,
            (paper_id, max_tags),
        ).fetchall()

        return TagSuggestionsResponse(
            suggestions=[
                TagSuggestionResponse(
                    paper_id=paper_id,
                    tag=row["tag"],
                    tag_id=row["tag_id"],
                    confidence=row["confidence"],
                    source=row["source"],
                    accepted=bool(row["accepted"]),
                    created_at=row["created_at"],
                )
                for row in cached
            ],
            paper_title=paper_title,
        )

    except Exception as exc:
        raise_internal(
            f"Failed to generate tag suggestions for {paper_id}",
            exc,
        )


@router.post(
    "/generate",
    response_model=BulkSuggestResponse,
    summary="Bulk generate tag suggestions",
    description="Generate tag suggestions for all publications that don't have them yet. Runs as a background job.",
)
def bulk_generate_suggestions(
    db: sqlite3.Connection = Depends(get_db),
    _user: dict = Depends(get_current_user),
) -> BulkSuggestResponse:
    """Trigger bulk tag suggestion generation as a background job.

    Generates suggestions for all publications that don't have any
    suggestions in the tag_suggestions table yet.

    Returns:
        Job ID and status message.
    """
    from alma.api.scheduler import activity_envelope
    from alma.core.job_envelope import start_or_join

    operation_key = "tags.bulk_generate_suggestions"
    # Find and publish are one step: of two asks at once, one starts the job
    # and the other joins it.
    job_id, joined = start_or_join(
        operation_key=operation_key,
        job_id_prefix="bulk_tag_suggest",
        trigger_source="user",
        queued_message="Bulk tag suggestion generation queued",
        runner_factory=lambda jid: partial(_run_bulk_tag_suggestions, jid),
        extra_status_fields={"started_at": utcnow().isoformat()},
    )
    if job_id is None:
        raise HTTPException(status_code=503, detail="Scheduler unavailable; nothing was queued.")
    if joined:
        env = activity_envelope(
            job_id,
            status="already_running",
            operation_key=operation_key,
            message="Bulk tag suggestion job already running",
        )
        return BulkSuggestResponse(
            job_id=env["job_id"],
            operation_id=env.get("operation_id"),
            status=env.get("status"),
            activity_url=env.get("activity_url"),
            operation_key=env.get("operation_key"),
            message=env.get("message") or "Already running",
        )

    env = activity_envelope(
        job_id,
        status="queued",
        operation_key=operation_key,
        message="Bulk tag suggestion generation started",
    )
    return BulkSuggestResponse(
        job_id=env["job_id"],
        operation_id=env.get("operation_id"),
        status=env.get("status"),
        activity_url=env.get("activity_url"),
        operation_key=env.get("operation_key"),
        message=env.get("message") or "Bulk tag suggestion generation started",
        )


@router.post(
    "/{paper_id}/accept",
    summary="Accept a tag suggestion",
    description="Accept a tag suggestion, creating a real tag assignment for the publication.",
)
def accept_tag_suggestion(
    paper_id: str,
    body: AcceptTagRequest,
    db: sqlite3.Connection = Depends(get_db),
    _user: dict = Depends(get_current_user),
) -> dict:
    """Accept a tag suggestion.

    Tags organise saved Library papers only (D5), so the paper must be one,
    exactly as for the Library's own tag picker. The tag is found or created
    and assigned through the core tag owner (``application.library``), and the
    suggestion is marked accepted, in one write unit. One Activity row records
    the action.

    Args:
        paper_id: Paper UUID identifier.
        body: Request body containing the tag name to accept.

    Returns:
        Success status with the created assignment details.
    """
    tag_name = body.tag

    suggestion = db.execute(
        "SELECT tag_id FROM tag_suggestions WHERE paper_id = ? AND tag = ?",
        (paper_id, tag_name),
    ).fetchone()
    if suggestion is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"No suggestion found for tag '{tag_name}'",
        )

    try:
        root_id = library_app.require_library_paper(db, paper_id)
    except LookupError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc

    def _persist() -> str:
        # One atomic unit: find or create the tag, assign it, mark the
        # suggestion accepted. A refusal (the five-tag limit) leaves nothing.
        tag_id = suggestion["tag_id"]
        if not tag_id or db.execute("SELECT 1 FROM tags WHERE id = ?", (tag_id,)).fetchone() is None:
            tag_id = library_app.find_or_create_tag(db, tag_name)
        library_app.assign_tag(db, root_id, tag_id)
        db.execute(
            "UPDATE tag_suggestions SET accepted = 1 WHERE paper_id = ? AND tag = ?",
            (paper_id, tag_name),
        )
        return tag_id

    try:
        tag_id = run_write_unit(db, _persist, label="tag_accept_suggestion")
    except library_app.TagLimitError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc

    record_foreground_action(
        db,
        operation_key="tags.suggestion.accept",
        message=f"Accepted the suggested tag '{tag_name}'",
        result={"paper_id": root_id, "tag": tag_name, "tag_id": tag_id},
    )
    return {
        "success": True,
        "paper_id": root_id,
        "tag": tag_name,
        "tag_id": tag_id,
    }


@router.delete(
    "/{paper_id}/{tag}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Dismiss a tag suggestion",
    description="Remove a tag suggestion for a publication.",
)
def dismiss_tag_suggestion(
    paper_id: str,
    tag: str,
    db: sqlite3.Connection = Depends(get_db),
    _user: dict = Depends(get_current_user),
) -> None:
    """Dismiss (delete) a tag suggestion.

    Args:
        paper_id: Paper UUID identifier.
        tag: Tag name to dismiss.
    """
    def _persist() -> int:
        result = db.execute(
            "DELETE FROM tag_suggestions WHERE paper_id = ? AND tag = ?",
            (paper_id, tag),
        )
        return result.rowcount

    if run_write_unit(db, _persist, label="tag_dismiss_suggestion") == 0:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"No suggestion found for tag '{tag}'",
        )
    record_foreground_action(
        db,
        operation_key="tags.suggestion.dismiss",
        message=f"Dismissed the suggested tag '{tag}'",
        result={"paper_id": paper_id, "tag": tag},
    )


# ---------------------------------------------------------------------------
# Background task
# ---------------------------------------------------------------------------


def _run_bulk_tag_suggestions(job_id: str) -> None:
    """Background function that generates tag suggestions for all publications.

    Opens its own database connection (since this runs in a scheduler
    thread, not a FastAPI request context).
    """
    from alma.api.scheduler import (
        JobCancelled,
        add_job_log,
        is_cancellation_requested,
        set_job_status,
    )
    from alma.core.operations.batch_outcome import batch_outcome

    try:
        from alma.config import get_db_path

        get_db_path()
    except Exception as exc:
        set_job_status(
            job_id,
            status="failed",
            message=f"Could not resolve publications DB path: {exc}",
            finished_at=utcnow().isoformat(),
        )
        return

    conn = open_db_connection()

    try:
        set_job_status(
            job_id,
            status="running",
            message="Generating tag suggestions for publications",
        )
        if is_cancellation_requested(job_id):
            set_job_status(
                job_id,
                status="cancelled",
                message="Bulk tag suggestion cancelled before execution",
                finished_at=utcnow().isoformat(),
            )
            return

        from alma.addons.auto_tagger.tagger import bulk_suggest_tags

        def _progress(processed: int, total: int, generated: int, errors: int, paper_id: str) -> None:
            message = f"AI tag suggestions {processed}/{total} (generated={generated}, errors={errors})"
            set_job_status(
                job_id,
                status="running",
                message=message,
                processed=processed,
                total=total,
                generated=generated,
                errors=errors,
            )
            add_job_log(
                job_id,
                message,
                step="tag_suggestion_progress",
                data={"paper_id": paper_id, "processed": processed, "total": total},
            )

        add_job_log(job_id, "Starting AI tag suggestion generation", step="tag_suggestion_start")
        result = bulk_suggest_tags(conn, progress_callback=_progress)

        # A batch outcome: papers whose suggestions failed make the run
        # partial, and a run where every paper failed ends failed.
        set_job_status(
            job_id,
            status="completed",
            message=(
                f"{result['generated']} papers got suggestions out of "
                f"{result['total']} ({result['errors']} errors)"
            ),
            total=result["total"],
            generated=result["generated"],
            errors=result["errors"],
            finished_at=utcnow().isoformat(),
            result={
                **result,
                "batch": batch_outcome(
                    attempted=result["total"], failed=result["errors"], noun="papers"
                ),
            },
        )

    except JobCancelled:
        # `schedule_immediate` ends the row as cancelled.
        raise
    except Exception as exc:
        logger.exception("Bulk tag suggestion job %s failed: %s", job_id, exc)
        set_job_status(
            job_id,
            status="failed",
            message=f"Bulk tag suggestion failed: {exc}",
            finished_at=utcnow().isoformat(),
        )
    finally:
        conn.close()
