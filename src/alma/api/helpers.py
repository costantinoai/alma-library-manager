"""Shared helpers for API route handlers.

Consolidates common utilities previously duplicated across route files.
"""

import itertools
import json
import logging
import sqlite3
from collections.abc import Callable, Iterator
from typing import Any, BinaryIO

from fastapi import HTTPException, status

from alma.api.models import PaperResponse
from alma.core.keywords import format_keywords_for_display
from alma.core.redaction import redact_sensitive_text

logger = logging.getLogger(__name__)


def raise_internal(message: str, exc: Exception) -> None:
    """Log an internal error (with full traceback) and raise HTTP 500.

    ``exc_info=exc`` makes the logger emit the complete stack trace, not just
    the exception's ``str()`` — otherwise a 500 leaves nothing in the server
    log to debug from. The client still receives only ``message`` (the
    redacted summary), so we don't leak internals over HTTP.

    Two conditions are NOT internal errors and pass through unchanged to the
    app's own handlers (`api/app.py`): a transient SQLite lock (→ 503 +
    Retry-After, SQLite write discipline rule 4) and an `ExternalAccessError`
    — the network switch is off or a provider quota is spent, so nothing was
    sent (→ 409 with the actionable message) — and a `SourceRequestError`, a
    provider that failed to answer (→ 502 naming the provider). Every route's catch-all ends
    here, so converting them to a bare 500 made a retryable lock and a
    user-fixable setting look like crashes on all ~100 routes at once.

    An `HTTPException` passes through too: a route (or a helper it calls)
    that raises 404 or 400 inside its own ``try`` has already chosen the
    answer, and the catch-all must not turn "Author not found" into a 500.
    """
    from alma.core.db_retry import is_transient_lock_error
    from alma.core.fetch_outcome import SourceRequestError
    from alma.core.network_policy import ExternalAccessError

    if isinstance(exc, (HTTPException, ExternalAccessError, SourceRequestError)) or (
        isinstance(exc, sqlite3.OperationalError) and is_transient_lock_error(exc)
    ):
        raise exc
    logger.error("%s: %s", message, redact_sensitive_text(str(exc)), exc_info=exc)
    raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail=message,
    )


def row_to_paper_response(row: sqlite3.Row) -> PaperResponse:
    """Convert a database row to PaperResponse, parsing JSON fields."""
    data = dict(row)
    for field in ("keywords", "sdgs", "counts_by_year"):
        if field in data and data[field] and isinstance(data[field], str):
            try:
                data[field] = json.loads(data[field])
            except (json.JSONDecodeError, TypeError):
                data[field] = None
    if "keywords" in data:
        display_keywords = format_keywords_for_display(data.get("keywords"))
        data["keywords"] = display_keywords or None
    return PaperResponse(**data)


def normalize_topic_term(term: str) -> str:
    """Normalize a topic term by collapsing whitespace."""
    return " ".join((term or "").strip().split())


async def stage_pdf_upload(request: Any):
    """Stream a raw ``application/pdf`` request body into the PDF store's staging.

    The one upload intake for every PDF route (attach to a paper, PDF-first
    import). The body is the file itself — not multipart, whose parser spools
    anything over 1 MB into ``/tmp`` (a 128 MB tmpfs in the Docker image).
    Chunks go straight to ``pdfs/.incoming`` under the size cap; no database is
    touched. Answers 413 past the cap and 415 when the bytes are not a PDF.
    Returns the staged file; the caller hands it to a queued job.
    """
    from alma.application.pdfs import store
    from alma.application.pdfs.verify import BodyKind, classify_head

    writer = store.StagingWriter()
    try:
        async for chunk in request.stream():
            writer.write(chunk)
    except store.PdfTooLargeError as exc:
        raise HTTPException(status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE, detail=str(exc)) from exc
    except BaseException:
        writer.abort()
        raise
    staged = writer.finish()
    if staged.bytes == 0 or classify_head(store.read_head(staged.path)) is not BodyKind.PDF:
        store.release_staged(staged)
        raise HTTPException(
            status_code=status.HTTP_415_UNSUPPORTED_MEDIA_TYPE,
            detail="That file is not a PDF",
        )
    return staged


def read_chunks(stream: BinaryIO, size: int = 1 << 20) -> Iterator[bytes]:
    """Yield an open file ``size`` bytes at a time, and close it afterwards.

    The body of a streamed download. The file closes when the last chunk is
    read or when the client drops the connection.
    """
    with stream:
        while chunk := stream.read(size):
            yield chunk


def phase_progress(job_id: str, total: int) -> Callable[..., None]:
    """A progress reporter for a job that runs ``total`` numbered phases.

    Each call marks the next phase done: the job's status row shows
    ``processed=phase`` of ``total`` with the message, and Activity gets one
    log line with the step name and its data.

    Parameters
    ----------
    job_id : str
        The background job to report on.
    total : int
        How many phases the job runs.

    Returns
    -------
    callable
        ``report(step, message, data=None)``.
    """
    from alma.api.scheduler import add_job_log, set_job_status

    phases = itertools.count(1)

    def report(step: str, message: str, data: dict[str, Any] | None = None) -> None:
        phase = next(phases)
        set_job_status(job_id, status="running", processed=phase, total=total, message=message)
        add_job_log(job_id, message, step=step, data=data)

    return report
