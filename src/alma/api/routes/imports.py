"""Library import API endpoints: BibTeX file/text and Zotero integration.

All four user-triggered import endpoints run as a background Activity job, so
an import never runs inside the request (and the Zotero import never asks the
network from it). There is no synchronous branch: a failure to queue the job is
an error. The response shape matches Feed and Authors (``{status, job_id,
operation_key, activity_url, ...}``).
"""

import hashlib
import logging
import sqlite3
from functools import partial

from fastapi import APIRouter, Depends, File, Form, HTTPException, Query, Request, UploadFile
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from alma.api.deps import get_current_user, get_db, open_db_connection
from alma.api.helpers import stage_pdf_upload
from alma.api.models import (
    BibtexTextImportRequest,
    ZoteroCollectionResponse,
    ZoteroCollectionsRequest,
    ZoteroImportRequest,
)
from alma.application import import_preflight
from alma.application import imports as imports_app
from alma.application import library as library_app
from alma.application.pdfs import jobs as pdf_jobs
from alma.application.pdfs import store as pdf_store
from alma.core.db_write import run_write_unit
from alma.core.redaction import redact_sensitive_text
from alma.core.secrets import (
    SECRET_ZOTERO_API_KEY,
    get_secret,
    set_secret,
)
from alma.core.time import utcnow
from alma.library.importer import (
    import_bibtex,
    import_zotero,
    import_zotero_rdf,
    list_zotero_collections,
)

logger = logging.getLogger(__name__)

router = APIRouter(
    dependencies=[Depends(get_current_user)],
    responses={401: {"description": "Unauthorized"}},
)


class PublicationRef(BaseModel):
    paper_id: str


class ResolveImportedRequest(BaseModel):
    items: list[PublicationRef] = Field(default_factory=list)
    unresolved_only: bool = True
    limit: int = 1000


class ImportPreflightResponse(BaseModel):
    source: str
    total_entries: int
    valid_entries: int
    parse_errors: int
    errors: list[str] = Field(default_factory=list)
    identifiers: dict
    metadata: dict
    dedup: dict
    likely_source_calls: dict
    eta: dict
    quota: dict


class ConfirmStagedImportResponse(BaseModel):
    status: str
    paper_id: str


# Phase C — online source search import.
class OnlineSearchRequest(BaseModel):
    query: str = Field(
        ...,
        min_length=1,
        max_length=500,
        description=(
            "Free-form search: paper title, DOI, OpenAlex URL/ID, "
            "`author:<name>`, or `title:<fragment>`."
        ),
    )
    limit: int = Field(default=20, ge=1, le=50)
    year_min: int | None = Field(default=None, ge=1800, le=2100)
    year_max: int | None = Field(default=None, ge=1800, le=2100)


class OnlineAuthorSearchResult(BaseModel):
    """One author candidate from `/library/import/search/authors`."""
    openalex_id: str
    name: str
    orcid: str | None = None
    institution: str | None = None
    works_count: int = 0
    cited_by_count: int = 0
    h_index: int = 0
    i10_index: int = 0
    top_topics: list[str] = []
    already_followed: bool = False
    # Local-library integration (dedup / identity resolution). Resolved
    # against the same followed-identity union the suggestion rail uses
    # (direct OpenAlex id / merged alt ids / ORCID). `existing_author_id`
    # is the canonical local `authors.id` when this human already has a row
    # (followed OR background) — it lets the search card open the full
    # author detail popup instead of the OpenAlex-only fallback.
    existing_author_id: str | None = None
    existing_author_type: str | None = None
    # Titles of the author's two most-cited works (from OpenAlex), shown on
    # the search card so the user can recognise the right person at a glance.
    top_cited_titles: list[str] = []


class OnlineSearchSaveRequest(BaseModel):
    action: str = Field(
        ...,
        description=(
            "One of add | like | love | dislike (shared 3/4/5/1 contract), or track: "
            "bring the paper in with no verdict and no membership change."
        ),
    )
    openalex_id: str | None = None
    doi: str | None = None
    link: str | None = None
    title: str | None = None
    query: str | None = None
    candidate: dict | None = Field(
        default=None,
        description=(
            "Full multi-source search candidate (fields as returned by "
            "`/library/import/search/stream`). Used as a fallback when OpenAlex "
            "cannot resolve the paper but another source (Semantic Scholar, "
            "Crossref, arXiv, bioRxiv) already provided full metadata."
        ),
    )
    collection_name: str | None = Field(
        default=None,
        description=(
            "Optional local collection name. When set and the paper lands in "
            "Library (add/like/love), the collection is created/found and the "
            "paper is added to it. Ignored for dislike."
        ),
    )
    collection_ids: list[str] = Field(
        default_factory=list,
        description="Existing collection ids selected by the paper-card chooser.",
    )
    reading_status: str | None = Field(
        default=None,
        description=(
            "Put the paper on the reading list with this state (reading | done | excluded) "
            "when it has none yet. Not for dislike."
        ),
    )
    added_at: str | None = Field(
        default=None,
        description=(
            "Restore: the ISO date-time of an earlier save (rebuild from an older database). "
            "Used only when this add moves the paper into the Library."
        ),
    )
    added_from: str | None = Field(
        default=None,
        pattern=r"^[a-z][a-z0-9_]{0,39}$",
        description=(
            "Restore: the provenance of an earlier save (import, discovery, feed, ...). "
            "Default online_search. When set it wins over the row's own provenance."
        ),
    )


def _redact_exception_message(exc: Exception, secrets: list[str]) -> str:
    msg = redact_sensitive_text(str(exc))
    for secret in secrets:
        token = (secret or "").strip()
        if token and len(token) >= 4:
            msg = msg.replace(token, "***")
    return msg


def _fetch_zotero_collections_safe(
    library_id: str,
    api_key: str,
    library_type: str,
) -> list[ZoteroCollectionResponse]:
    try:
        collections = list_zotero_collections(library_id, api_key, library_type)
    except Exception as exc:
        safe_msg = _redact_exception_message(exc, [api_key])
        logger.error(
            "Zotero collections fetch failed for library_id=%s type=%s: %s",
            library_id,
            library_type,
            safe_msg,
        )
        raise HTTPException(
            status_code=502,
            detail="Failed to connect to Zotero",
        )
    return [ZoteroCollectionResponse(**c) for c in collections]


def _resolve_zotero_api_key(raw_key: str | None) -> str:
    provided = (raw_key or "").strip()
    if provided:
        set_secret(SECRET_ZOTERO_API_KEY, provided)
        return provided
    stored = get_secret(SECRET_ZOTERO_API_KEY)
    if stored:
        return stored
    raise HTTPException(status_code=400, detail="Zotero API key is required")


# ===================================================================
# Shared background runner (every import is an Activity job)
# ===================================================================

def _import_operation_key(
    base: str,
    *,
    source: dict[str, str | None],
    collection_name: str | None,
    collection_ids: list[str] | None = None,
    scope: str = "import",
) -> str:
    """The one dedup key for every import endpoint: source plus destination.

    A second request joins a running import only when both WHAT is imported
    (``source``: content hash, library ids, paper identifiers) and WHERE it is
    filed (``collection_name`` / ``collection_ids``) match. The same file sent
    to another collection is its own job, so that collection gets its papers.
    Each part is labelled with its field because the key owner sorts the parts
    and a value moved to another field must not read as the same request.
    """
    from alma.core.job_envelope import target_scoped_operation_key

    parts = {
        **source,
        "collection_name": collection_name,
        "collection_ids": ",".join(sorted(str(c or "").strip() for c in (collection_ids or []))),
    }
    return target_scoped_operation_key(
        base,
        [f"{name}={str(value or '').strip()}" for name, value in parts.items()],
        scope=scope,
    )


def _content_sha1(content: str) -> str:
    return hashlib.sha1(content.encode("utf-8", errors="replace")).hexdigest()


def _import_outcome(result) -> tuple[str, str, int, dict]:
    """Terminal status, message, entry count and result of a finished import (an ``ImportResult``)."""
    payload = result.to_dict()
    total = int(payload.get("total") or 0)
    imported = int(payload.get("imported") or 0)
    staged = int(payload.get("staged") or 0)
    skipped = int(payload.get("skipped") or 0)
    failed = int(payload.get("failed") or 0)
    errors = list(payload.get("errors") or [])
    summary = {
        "total": total,
        "imported": imported,
        "staged": staged,
        "skipped": skipped,
        "failed": failed,
        "errors": errors[:20],
        "error_count": len(errors),
    }
    final_status = (
        "noop" if (imported == 0 and staged == 0 and failed == 0 and total == 0) else "completed"
    )
    final_message = (
        f"Import finished: imported {imported}, staged {staged}, skipped {skipped}, "
        f"failed {failed} of {total} entries"
    )
    return final_status, final_message, total, summary


def _preflight_outcome(preview: dict) -> tuple[str, str, int, dict]:
    """Terminal status, message, entry count and result of a finished import preview.

    The result is the whole preview (``summarize_records``): the dialog reads
    it from the job as it read it from the old synchronous answer.
    """
    message = (
        f"Preview finished: {preview['valid_entries']} of {preview['total_entries']} "
        f"entries ready, {preview['dedup']['existing_matches']} already in the database"
    )
    return "completed", message, int(preview["total_entries"]), preview


def _queue_import_background(
    *,
    operation_key: str,
    queued_message: str,
    running_message: str,
    import_callable,
    outcome=_import_outcome,
    label: str = "Import",
    secrets: list[str] | None = None,
) -> dict:
    """Enqueue an importer (or an import preview) as a background Activity job.

    ``import_callable`` takes a single ``sqlite3.Connection`` argument (opened
    fresh on the worker thread); ``outcome`` turns what it returns into the
    job's terminal status, message, entry count and result (``_import_outcome`` for an
    ``ImportResult``, ``_preflight_outcome`` for a preview). ``label`` names
    the work in the failure message. The response is an Activity envelope the
    frontend can poll via ``activity_url``.
    """
    from alma.api.scheduler import activity_envelope, add_job_log, set_job_status
    from alma.core.job_envelope import start_or_join

    safe_secrets = [s for s in (secrets or []) if s]

    def _runner(job_id: str) -> None:
        conn = open_db_connection()
        try:
            set_job_status(
                job_id,
                status="running",
                message=running_message,
                operation_key=operation_key,
                trigger_source="user",
            )
            final_status, final_message, total, summary = outcome(import_callable(conn))
            add_job_log(job_id, final_message, step="summary", data=summary)
            set_job_status(
                job_id,
                status=final_status,
                finished_at=utcnow().isoformat(),
                processed=total,
                total=total,
                message=final_message,
                result=summary,
                operation_key=operation_key,
                trigger_source="user",
            )
        except Exception as exc:
            safe_msg = _redact_exception_message(exc, safe_secrets)
            add_job_log(
                job_id,
                f"{label} failed: {safe_msg}",
                level="ERROR",
                step="failed",
            )
            set_job_status(
                job_id,
                status="failed",
                finished_at=utcnow().isoformat(),
                message=f"{label} failed: {safe_msg}",
                error=safe_msg,
                operation_key=operation_key,
                trigger_source="user",
            )
        finally:
            conn.close()

    # Find and publish are one step: of two asks at once, one starts the job
    # and the other joins it.
    job_id, joined = start_or_join(
        operation_key=operation_key,
        job_id_prefix="import",
        trigger_source="user",
        queued_message=queued_message,
        runner_factory=lambda jid: partial(_runner, jid),
        log_message=queued_message,
        extra_status_fields={"started_at": utcnow().isoformat(), "processed": 0, "total": 0},
    )
    if job_id is None:
        raise HTTPException(status_code=503, detail="Scheduler unavailable; nothing was queued.")
    if joined:
        return activity_envelope(
            job_id,
            status="already_running",
            operation_key=operation_key,
            message=f"{queued_message} — already running",
        )
    return activity_envelope(
        job_id,
        status="queued",
        operation_key=operation_key,
        message=queued_message,
    )


# ===================================================================
# Import Preflight
# ===================================================================

@router.post(
    "/import/preflight/bibtex",
    response_model=ImportPreflightResponse,
    summary="Preview enrichment cost for a BibTeX file upload",
)
async def preflight_bibtex_file_endpoint(
    file: UploadFile = File(..., description="A .bib file to preview"),
    db: sqlite3.Connection = Depends(get_db),
):
    """Parse a BibTeX file without writing rows and forecast enrichment cost."""
    try:
        raw = await file.read()
        content = raw.decode("utf-8", errors="replace")
    except Exception as exc:
        logger.warning("Failed reading uploaded BibTeX file for preflight: %s", redact_sensitive_text(str(exc)))
        raise HTTPException(status_code=400, detail="Cannot read uploaded file")
    parsed = import_preflight.parse_bibtex_records(content)
    return import_preflight.summarize_records(
        db,
        parsed.records,
        source="bibtex",
        errors=parsed.errors,
    )


@router.post(
    "/import/preflight/bibtex/text",
    response_model=ImportPreflightResponse,
    summary="Preview enrichment cost for pasted BibTeX text",
)
def preflight_bibtex_text_endpoint(
    req: BibtexTextImportRequest,
    db: sqlite3.Connection = Depends(get_db),
):
    """Parse pasted BibTeX without writing rows and forecast enrichment cost."""
    if not req.content or not req.content.strip():
        raise HTTPException(status_code=400, detail="BibTeX content is empty")
    parsed = import_preflight.parse_bibtex_records(req.content)
    return import_preflight.summarize_records(
        db,
        parsed.records,
        source="bibtex",
        errors=parsed.errors,
    )


@router.post(
    "/import/preflight/zotero/rdf",
    response_model=ImportPreflightResponse,
    summary="Preview enrichment cost for a Zotero RDF export",
)
async def preflight_zotero_rdf_file_endpoint(
    file: UploadFile = File(..., description="A Zotero RDF (.rdf) export file to preview"),
    db: sqlite3.Connection = Depends(get_db),
):
    """Parse Zotero RDF without writing rows and forecast enrichment cost."""
    try:
        raw = await file.read()
        content = raw.decode("utf-8", errors="replace")
    except Exception as exc:
        logger.warning("Failed reading uploaded Zotero RDF file for preflight: %s", redact_sensitive_text(str(exc)))
        raise HTTPException(status_code=400, detail="Cannot read uploaded file")
    parsed = import_preflight.parse_zotero_rdf_records(content)
    return import_preflight.summarize_records(
        db,
        parsed.records,
        source="zotero_rdf",
        errors=parsed.errors,
        parse_duplicates=parsed.parse_duplicates,
    )


@router.post(
    "/import/preflight/zotero",
    response_model=None,
    summary="Preview enrichment cost for a Zotero library import",
)
def preflight_zotero_endpoint(req: ZoteroImportRequest):
    """Fetch Zotero metadata without writing rows and forecast enrichment cost.

    Paging through a whole Zotero library is network work, so it runs as a
    background Activity job. The response is its queued envelope; the job's
    result is the preview (``ImportPreflightResponse``), and a library that
    did not answer fails the job with an error naming Zotero.
    """
    api_key = _resolve_zotero_api_key(req.api_key)
    operation_key = _import_operation_key(
        f"imports.zotero.preflight:{req.library_type}",
        source={
            "library_id": req.library_id,
            "library_type": req.library_type,
            "collection_key": req.collection_key,
        },
        collection_name=None,
    )

    def _preview(conn: sqlite3.Connection) -> dict:
        parsed = import_preflight.fetch_zotero_records(
            req.library_id,
            api_key,
            library_type=req.library_type,
            collection_key=req.collection_key,
        )
        return import_preflight.summarize_records(
            conn, parsed.records, source="zotero", errors=parsed.errors
        )

    queued_message = (
        f"Queued Zotero import preview (library={req.library_id}, type={req.library_type}"
        + (f", collection={req.collection_key}" if req.collection_key else "")
        + ")"
    )
    return _queue_import_background(
        operation_key=operation_key,
        queued_message=queued_message,
        running_message="Fetching items from Zotero for the preview",
        import_callable=_preview,
        outcome=_preflight_outcome,
        label="Import preview",
        secrets=[api_key],
    )


# ===================================================================
# BibTeX Import
# ===================================================================

@router.post(
    "/import/bibtex",
    response_model=None,
    summary="Import from a BibTeX file upload",
)
async def import_bibtex_file_endpoint(
    file: UploadFile = File(..., description="A .bib file to import"),
    collection_name: str = Form(None, description="Optional target collection name"),
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Upload a .bib file and import every entry into Saved Library.

    The file contents are read from the request before any work starts so the
    background worker does not depend on request-scoped state. Duplicates that
    already have a canonical `papers` row are promoted into Library instead of
    silently skipped. Tags on each BibTeX entry become local tags.

    The import runs as a background Activity job; the response is a queued
    envelope with `job_id` and `activity_url`, and the job's result carries
    the import counts.
    """
    try:
        raw = await file.read()
        content = raw.decode("utf-8", errors="replace")
    except Exception as exc:
        logger.warning("Failed reading uploaded BibTeX file: %s", redact_sensitive_text(str(exc)))
        raise HTTPException(status_code=400, detail="Cannot read uploaded file")

    operation_key = _import_operation_key(
        "imports.bibtex.file",
        source={"content_sha1": _content_sha1(content)},
        collection_name=collection_name,
    )

    byte_len = len(raw)
    return _queue_import_background(
        operation_key=operation_key,
        queued_message=f"Queued BibTeX import ({byte_len} bytes)",
        running_message="Importing BibTeX entries",
        import_callable=lambda conn: import_bibtex(content, conn, collection_name=collection_name),
    )


@router.post(
    "/import/bibtex/text",
    response_model=None,
    summary="Import from pasted BibTeX text",
)
def import_bibtex_text_endpoint(
    req: BibtexTextImportRequest,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Import papers from a BibTeX string pasted into the UI.

    Same contract as the file-upload variant (always a background job). Empty
    strings are rejected up front.
    """
    if not req.content or not req.content.strip():
        raise HTTPException(status_code=400, detail="BibTeX content is empty")

    operation_key = _import_operation_key(
        "imports.bibtex.text",
        source={"content_sha1": _content_sha1(req.content)},
        collection_name=req.collection_name,
    )

    return _queue_import_background(
        operation_key=operation_key,
        queued_message=f"Queued BibTeX text import ({len(req.content)} chars)",
        running_message="Importing BibTeX entries",
        import_callable=lambda conn: import_bibtex(req.content, conn, collection_name=req.collection_name),
    )


# ===================================================================
# Zotero Import
# ===================================================================

@router.post(
    "/import/zotero",
    response_model=None,
    summary="Import from a Zotero library",
)
def import_zotero_endpoint(
    req: ZoteroImportRequest,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Import from a Zotero personal or group library.

    Requires `library_id` and either a provided `api_key` or a previously stored
    Zotero key. Optional `collection_key` filters to a single Zotero collection.
    Optional `collection_name` groups the result into a local collection.

    Zotero tags are imported as local tags; Zotero collections are mirrored as
    local collections. The API key is resolved in-request (before enqueueing)
    so the background worker never touches `_resolve_zotero_api_key`.
    """
    api_key = _resolve_zotero_api_key(req.api_key)
    operation_key = _import_operation_key(
        f"imports.zotero:{req.library_type}",
        source={
            "library_id": req.library_id,
            "library_type": req.library_type,
            "collection_key": req.collection_key,
        },
        collection_name=req.collection_name,
    )

    queued_message = (
        f"Queued Zotero import (library={req.library_id}, type={req.library_type}"
        + (f", collection={req.collection_key}" if req.collection_key else "")
        + ")"
    )
    return _queue_import_background(
        operation_key=operation_key,
        queued_message=queued_message,
        running_message="Fetching items from Zotero",
        secrets=[api_key],
        import_callable=lambda conn: import_zotero(
            library_id=req.library_id,
            api_key=api_key,
            conn=conn,
            library_type=req.library_type,
            collection_key=req.collection_key,
            collection_name=req.collection_name,
        ),
    )


@router.post(
    "/import/zotero/collections",
    response_model=list[ZoteroCollectionResponse],
    summary="List Zotero collections",
)
def list_zotero_collections_post_endpoint(
    req: ZoteroCollectionsRequest,
):
    """Fetch Zotero collections via POST to avoid API key in query strings.

    POST-only by design (43.3): the deleted GET wrapper took the API key as a
    query parameter and PERSISTED it via `_resolve_zotero_api_key` → `set_secret`
    — a secret written from a URL on a read verb. The frontend only ever called
    this POST; persisting the key belongs to the request body, not a query
    string.
    """
    api_key = _resolve_zotero_api_key(req.api_key)
    return _fetch_zotero_collections_safe(
        req.library_id,
        api_key,
        req.library_type,
    )


@router.post(
    "/import/zotero/rdf",
    response_model=None,
    summary="Import from a Zotero RDF export file",
)
async def import_zotero_rdf_file_endpoint(
    file: UploadFile = File(..., description="A Zotero RDF (.rdf) export file"),
    collection_name: str = Form(None, description="Optional target collection name"),
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Upload a Zotero RDF export and import every item into Saved Library."""
    try:
        raw = await file.read()
        content = raw.decode("utf-8", errors="replace")
    except Exception as exc:
        logger.warning("Failed reading uploaded Zotero RDF file: %s", redact_sensitive_text(str(exc)))
        raise HTTPException(status_code=400, detail="Cannot read uploaded file")

    operation_key = _import_operation_key(
        "imports.zotero.rdf",
        source={"content_sha1": _content_sha1(content)},
        collection_name=collection_name,
    )

    byte_len = len(raw)
    return _queue_import_background(
        operation_key=operation_key,
        queued_message=f"Queued Zotero RDF import ({byte_len} bytes)",
        running_message="Parsing Zotero RDF entries",
        import_callable=lambda conn: import_zotero_rdf(content, conn, collection_name=collection_name),
    )


# ===================================================================
# Post-Import Enrichment
# ===================================================================

@router.post(
    "/import/enrich",
    summary="Enrich imported publications",
    description="Resolve imported publications via OpenAlex to populate topics, institutions, and citations.",
)
def enrich_imports(
    user: dict = Depends(get_current_user),
):
    """Queue enrichment of every unenriched publication as one Activity job.

    Publications imported from BibTeX or Zotero often lack topics,
    institutions and accurate citation counts. The job resolves each one via
    OpenAlex (by DOI or title search) and fills the gaps. Always a background
    job: there is no synchronous branch, and a scheduling failure is an error,
    never a fallback that runs the whole enrichment inside the request.
    """
    from alma.api.scheduler import activity_envelope
    from alma.core.job_envelope import schedule_with_envelope
    from alma.library.enrichment import enrich_all_unenriched

    operation_key = "imports.enrich_all"

    def _runner_factory(job_id: str):
        def _run_enrichment():
            conn = open_db_connection()
            try:
                return enrich_all_unenriched(conn, job_id=job_id)
            finally:
                conn.close()

        return _run_enrichment

    # The envelope owner dedups on the key: a second click joins the running job.
    job_id = schedule_with_envelope(
        operation_key=operation_key,
        job_id_prefix="enrich",
        trigger_source="user",
        queued_message="Enrichment queued",
        runner_factory=_runner_factory,
        log_message="Queued enrichment for imported publications",
        extra_status_fields={"started_at": utcnow().isoformat()},
    )
    if not job_id:
        raise HTTPException(status_code=500, detail="Could not queue the enrichment job")
    return activity_envelope(
        job_id,
        status="queued",
        operation_key=operation_key,
        message="Enrichment started in background",
    )


@router.get(
    "/import/unresolved",
    summary="List publications not resolved via OpenAlex",
)
def list_unresolved_imported_publications(
    limit: int = Query(200, ge=1, le=5000),
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    rows = imports_app.list_resolution_queue(db, unresolved_only=True, limit=limit)
    return {"total": len(rows), "items": rows}


@router.post(
    "/import/staged/{paper_id}/confirm",
    response_model=ConfirmStagedImportResponse,
    summary="Save a staged low-confidence import to Library",
)
def confirm_staged_import(
    paper_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Promote a reviewed low-confidence import through the Library write path."""
    target_id = (paper_id or "").strip()
    if not target_id:
        raise HTTPException(status_code=400, detail="paper_id is required")

    def _persist() -> str:
        row = db.execute(
            """
            SELECT id, status, COALESCE(added_from, '') AS added_from, COALESCE(notes, '') AS notes
            FROM papers
            WHERE id = ?
            """,
            (target_id,),
        ).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Imported paper not found")

        imported = row["added_from"] == "import" or str(row["notes"] or "").startswith("Imported from ")
        if not imported:
            raise HTTPException(status_code=400, detail="Only imported papers can be confirmed")

        if str(row["status"] or "").strip().lower() == library_app.LIBRARY_STATUS:
            return "already_saved"

        save_id, duplicate_ignored = library_app.resolve_library_save_target(db, target_id)
        if duplicate_ignored:
            library_app.sync_surface_resolution(
                db,
                target_id,
                action="save",
                source_surface="import",
            )
            library_app.sync_surface_resolution(
                db,
                save_id,
                action="save",
                source_surface="import",
            )
            return "duplicate_ignored"

        ok = library_app.add_to_library(
            db,
            save_id,
            rating=library_app.DEFAULT_LIBRARY_RATING,
            notes=None,
            added_from="import",
            override_added_from=True,
        )
        if not ok:
            raise HTTPException(status_code=404, detail="Imported paper not found")

        library_app.sync_surface_resolution(
            db,
            save_id,
            action="save",
            source_surface="import",
        )
        return "saved"

    status_value = run_write_unit(db, _persist, label="import_confirm_staged")
    paper_id_value = (
        library_app.find_library_duplicate_for_paper(db, target_id)
        if status_value == "duplicate_ignored"
        else target_id
    )
    return {"status": status_value, "paper_id": paper_id_value or target_id}


@router.post(
    "/import/resolve-openalex",
    summary="Resolve selected or unresolved publications via OpenAlex",
)
def resolve_imported_publications_openalex(
    req: ResolveImportedRequest,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    from alma.api.scheduler import (
        activity_envelope,
        add_job_log,
        is_cancellation_requested,
        set_job_status,
    )
    from alma.core.job_envelope import start_or_join
    from alma.library.enrichment import enrich_publication

    def _collect_targets(conn: sqlite3.Connection) -> list[str]:
        if req.items:
            out: list[str] = []
            seen: set[str] = set()
            for item in req.items:
                paper_id = (item.paper_id or "").strip()
                if not paper_id or paper_id in seen:
                    continue
                seen.add(paper_id)
                out.append(paper_id)
            return out

        if req.unresolved_only:
            # 40.6: source ids from the ONE resolution-queue predicate instead of
            # a hand-rolled copy that omitted the canonical-merged filter (which
            # made resolve-all waste OpenAlex calls re-resolving deduped twins).
            lim = max(1, min(int(req.limit or 1000), 10000))
            return imports_app.resolution_queue_ids(conn, unresolved_only=True, limit=lim)

        lim = max(1, min(int(req.limit or 1000), 10000))
        rows = conn.execute(
            "SELECT id FROM papers ORDER BY COALESCE(fetched_at, '') DESC LIMIT ?",
            (lim,),
        ).fetchall()
        return [r["id"] for r in rows]

    targets = _collect_targets(db)
    total = len(targets)
    if total == 0:
        return {"status": "noop", "message": "No target publications found", "total": 0}
    target_fingerprint = hashlib.sha1(
        "|".join(targets[:500]).encode("utf-8")
    ).hexdigest()[:12]
    operation_key = f"imports.resolve_openalex:{target_fingerprint}:{total}"

    def _run(conn: sqlite3.Connection, job_id: str) -> dict:
        enriched = 0
        skipped = 0
        failed = 0
        reasons: dict[str, int] = {}
        for idx, paper_id in enumerate(targets, start=1):
            if is_cancellation_requested(job_id):
                summary = {
                    "total": total,
                    "enriched": enriched,
                    "skipped": skipped,
                    "failed": failed,
                    "reasons": reasons,
                    "cancelled": True,
                    "processed": idx - 1,
                }
                add_job_log(job_id, "Resolve cancelled by user", step="cancelled", data=summary)
                set_job_status(
                    job_id,
                    status="cancelled",
                    finished_at=utcnow().isoformat(),
                    processed=idx - 1,
                    total=total,
                    message="Publication resolution cancelled",
                    result=summary,
                )
                return summary

            try:
                out = enrich_publication(paper_id, conn)
                if out.get("enriched"):
                    enriched += 1
                else:
                    skipped += 1
                    reason = str(out.get("reason", "unknown"))
                    reasons[reason] = reasons.get(reason, 0) + 1
            except Exception as exc:
                failed += 1
                reasons["error"] = reasons.get("error", 0) + 1
                if idx <= 5:
                    add_job_log(job_id, f"Resolve error for {paper_id}: {exc}", level="ERROR", step="resolve_item_error")
            if idx % 25 == 0 or idx == total:
                add_job_log(
                    job_id,
                    f"Resolve progress {idx}/{total} (enriched={enriched}, skipped={skipped}, failed={failed})",
                    step="resolve_progress",
                    data={"reasons": dict(reasons)},
                )
                set_job_status(job_id, status="running", processed=idx, total=total)
        summary = {"total": total, "enriched": enriched, "skipped": skipped, "failed": failed, "reasons": reasons}
        add_job_log(job_id, "Resolve completed", step="resolve_done", data=summary)
        return summary

    def _bg(job_id: str) -> None:
        conn = open_db_connection()
        try:
            set_job_status(job_id, status="running", message="Resolving publications via OpenAlex")
            summary = _run(conn, job_id=job_id)
            if not summary.get("cancelled"):
                set_job_status(
                    job_id,
                    status="completed",
                    processed=total,
                    total=total,
                    message="Publication resolution completed",
                    result=summary,
                )
        except Exception as exc:
            add_job_log(job_id, f"Resolve job failed: {exc}", level="ERROR", step="failed")
            set_job_status(job_id, status="failed", message=f"Publication resolution failed: {exc}")
        finally:
            conn.close()

    # Always a background job: the request never asks OpenAlex (golden rule 3).
    # Find and publish are one step: of two asks for the same workset at once,
    # one starts the job and the other joins it.
    job_id, joined = start_or_join(
        operation_key=operation_key,
        job_id_prefix="resolve_openalex",
        trigger_source="user",
        queued_message="Queued OpenAlex resolution for publications",
        runner_factory=lambda jid: partial(_bg, jid),
        log_message=f"Queued OpenAlex resolution for {total} publications",
        extra_status_fields={"started_at": utcnow().isoformat(), "processed": 0, "total": total},
    )
    if job_id is None:
        raise HTTPException(status_code=503, detail="Scheduler unavailable; nothing was queued.")
    if joined:
        return activity_envelope(
            job_id,
            status="already_running",
            operation_key=operation_key,
            message="OpenAlex resolve already running for same workset",
            total=total,
        )
    return activity_envelope(
        job_id,
        status="queued",
        operation_key=operation_key,
        message="Queued OpenAlex resolution for imported publications",
        total=total,
    )


# ===================================================================
# Phase C — Online source search import
# ===================================================================

@router.post(
    "/import/search/authors",
    response_model=list[OnlineAuthorSearchResult],
    summary="Search OpenAlex /authors for the Find & Add author scope",
    description=(
        "Returns up to `limit` author candidates matching the query. The "
        "frontend uses this when the user prefixes the query with `author:` "
        "(scope=author) so the result list shows actionable author cards "
        "with a Follow button instead of paper cards. Pure read."
    ),
)
def online_author_search(
    req: OnlineSearchRequest,
    db: sqlite3.Connection = Depends(get_db),
    _user: dict = Depends(get_current_user),
):
    from alma.application.openalex_manual import search_authors_online

    # No local catch-all: the app's handlers answer a failed OpenAlex search
    # with 502 naming OpenAlex, a network-off refusal with 409, and anything
    # else as the bug it is (ledger 106 step 6b).
    return search_authors_online(db, req.query, limit=req.limit)


class AuthorTopWorksRequest(BaseModel):
    """Resolve the two most-cited papers for a set of OpenAlex author ids."""
    openalex_ids: list[str] = Field(default_factory=list, max_length=25)
    per_author: int = Field(default=2, ge=1, le=5)


@router.post(
    "/import/search/authors/top-works",
    summary="Top-cited paper titles for a set of OpenAlex authors",
    description=(
        "Returns `{openalex_id: [titles]}` — the N most-cited works per "
        "author (one small OpenAlex /works call each, run concurrently). "
        "Split from the author-search endpoint so it can be fetched "
        "non-blocking: the search cards render immediately and the titles "
        "fill in after. Pure read."
    ),
)
def author_top_cited_works(
    req: AuthorTopWorksRequest,
    _user: dict = Depends(get_current_user),
):
    from alma.application.openalex_manual import fetch_top_cited_titles_by_author

    if not req.openalex_ids:
        return {}
    # Interactive exception: stays in the
    # request. No local catch-all: a provider failure reaches the app's
    # handlers (SourceRequestError -> 502 naming OpenAlex, a network-off
    # refusal -> 409) instead of answering an empty map. The UI already treats
    # this fetch as optional, so a 502 only leaves the titles out.
    return fetch_top_cited_titles_by_author(req.openalex_ids, per_author=req.per_author)


@router.post(
    "/import/search/stream",
    summary="Search online sources (OpenAlex + S2 + Crossref + arXiv + bioRxiv), streamed as NDJSON",
    description=(
        "The one online paper search (Find & Add). Fans out across every "
        "enabled discovery source and yields per-source events as each lane "
        "returns, so the UI renders skeletons → partial results → the final "
        "query-relevance-ranked list (cross-source RRF + query-text match) "
        "incrementally. Results are cross-source deduplicated and decorated "
        "with `in_library`, `paper_id` and `sources`. Each newline-delimited "
        "JSON object carries a `type` field — `source_pending`, "
        "`source_partial`, `source_timeout`, `source_error`, `final`, then "
        "`personal_fit` (the same items with `like_score` for the why-chips) "
        "or `personal_fit_error`. No writes."
    ),
)
def online_source_search_stream(
    req: OnlineSearchRequest,
    _user: dict = Depends(get_current_user),
):
    import json as _json

    def _generate():
        # Each request gets its own short-lived connection. We can't use
        # the request-scoped `Depends(get_db)` connection because the
        # generator runs after the request handler returns.
        from alma.application.openalex_manual import stream_online_sources

        conn = open_db_connection()
        try:
            for event in stream_online_sources(
                conn,
                req.query,
                limit=req.limit,
                from_year=req.year_min,
            ):
                if req.year_min is not None or req.year_max is not None:
                    if event.get("type") in ("source_partial", "final"):
                        items = event.get("items") or []
                        if req.year_min is not None:
                            items = [it for it in items if (it.get("year") or 0) >= req.year_min]
                        if req.year_max is not None:
                            items = [it for it in items if (it.get("year") or 0) <= req.year_max]
                        event = {**event, "items": items}
                yield _json.dumps(event, default=str) + "\n"
        except Exception as exc:
            logger.warning("Streaming online source search failed for query=%r: %s", req.query, exc)
            yield _json.dumps({"type": "error", "error": str(exc)}) + "\n"
        finally:
            conn.close()

    return StreamingResponse(_generate(), media_type="application/x-ndjson")


# ---------------------------------------------------------------------------
# PDF-first import (task 81): the body IS the PDF. The job identifies the
# paper (an existing one first — never a duplicate), saves it to the Library
# (D4, added_from='import') and attaches the file.
# ---------------------------------------------------------------------------


@router.post(
    "/import/pdf",
    summary="Import a PDF: find its paper, save it to the Library, attach the file",
    description=(
        "Send the PDF itself as the body (`Content-Type: application/pdf`, "
        "`?filename=`). A queued `pdf.import` job reads the file's DOI / arXiv "
        "id / title, matches an EXISTING paper first (never creating a "
        "duplicate), otherwise resolves it online, saves it to the Library and "
        "stores the PDF. When the paper cannot be identified the job result "
        "carries an `upload_id` for `/import/pdf/uploads/{upload_id}`."
    ),
    status_code=202,
)
async def import_pdf_endpoint(
    request: Request,
    filename: str = Query("", max_length=300, description="Original file name"),
):
    staged = await stage_pdf_upload(request)
    return pdf_jobs.request_import(staged=staged, filename=filename)


class PdfPendingUpload(BaseModel):
    """One kept upload still waiting for a DOI or title."""

    upload_id: str
    filename: str
    sha256: str
    bytes: int
    staged_at: str


class PdfPendingUploads(BaseModel):
    uploads: list[PdfPendingUpload]


@router.get(
    "/import/pdf/uploads",
    summary="PDFs ALMa could not identify, still waiting for a DOI or title",
    description=(
        "The staged uploads a `pdf.import` job left unresolved, newest first. "
        "They outlive the page that dropped them (an upload is kept a day), so "
        "the Import dialog can show them again after a tab switch, a close or "
        "a reload. Pure read of the staging directory — no job, no write."
    ),
    response_model=PdfPendingUploads,
)
def pending_pdf_uploads_endpoint():
    return PdfPendingUploads(uploads=[PdfPendingUpload(**u.to_wire()) for u in pdf_store.list_staged()])


@router.delete(
    "/import/pdf/uploads/{upload_id}",
    summary="Give up on a PDF ALMa could not identify",
    description=(
        "Removes the kept upload and its sidecar. 404 once it is gone "
        "(given up already, or expired after a day)."
    ),
)
def discard_pdf_upload_endpoint(upload_id: str):
    if not pdf_store.discard_staged(upload_id):
        raise HTTPException(status_code=404, detail="That upload is already gone")
    return {"status": "discarded", "upload_id": upload_id}


class PdfImportHint(BaseModel):
    """What the user knows about a PDF ALMa could not identify."""

    doi: str | None = Field(None, max_length=300, description="DOI, doi.org link or arXiv id")
    title: str | None = Field(None, max_length=500)


@router.post(
    "/import/pdf/uploads/{upload_id}",
    summary="Retry a PDF import with a DOI or title you provide",
    description=(
        "Re-runs the import job for a kept upload, trying your DOI/arXiv id "
        "or title before anything read from the file. 404 once the upload "
        "has expired (a day)."
    ),
    status_code=202,
)
def retry_pdf_import_endpoint(upload_id: str, body: PdfImportHint):
    from alma.application.inbound_capture import identifiers_in_text
    from alma.application.pdfs.identify import IdentityHint

    loaded = pdf_store.load_staged(upload_id)
    if loaded is None:
        raise HTTPException(status_code=404, detail="That upload has expired — drop the PDF again")
    staged, filename = loaded
    typed = identifiers_in_text(body.doi or "") if (body.doi or "").strip() else None
    title = (body.title or "").strip() or None
    if not (typed and (typed.doi or typed.openalex_id)) and not title:
        raise HTTPException(status_code=422, detail="Give a DOI, arXiv id or title")
    hint = IdentityHint(
        source="user",
        doi=typed.doi if typed else None,
        arxiv_id=typed.arxiv_id if typed else None,
        openalex_id=typed.openalex_id if typed else None,
        title=title if not (typed and (typed.doi or typed.openalex_id)) else None,
    )
    return pdf_jobs.request_import(staged=staged, filename=filename, user_hint=hint)


_ONLINE_SAVE_OPERATION_KEY = "imports.online_save"


@router.post(
    "/import/search/save",
    summary="Save an online search result with the add/like/love/dislike contract",
    description=(
        "Queues one background Activity job that resolves the work (OpenAlex, "
        "else the supplied multi-source `candidate`) and applies the shared "
        "`3/4/5/1` rating contract. add lands in Library with "
        "`added_from='online_search'`; like/love rate only; track brings the work in "
        "with no verdict (a tracked row, optionally on the reading list); dislike writes a "
        "negative feedback event and marks the paper dismissed (unless it is "
        "already in Library). Returns the job envelope; the saved row "
        "(`paper_id, action, rating, status, match_source, added_from, title`) "
        "is the job's `result`. No provider is asked inside the request."
    ),
)
def online_source_search_save(
    req: OnlineSearchSaveRequest,
    _user: dict = Depends(get_current_user),
):
    from alma.application.openalex_manual import TRACK_ACTION
    from alma.application.paper_actions import ACTION_RATINGS
    from alma.core.job_envelope import schedule_with_envelope

    # Request-side validation only: both checks are local and answer 400 at
    # once. Everything that needs a provider runs in the job.
    identifiers = (req.openalex_id, req.doi, req.link, req.title, req.query)
    if not any(str(v or "").strip() for v in identifiers):
        raise HTTPException(
            status_code=400,
            detail="One of openalex_id / doi / link / title / query is required",
        )
    action = (req.action or "").strip().lower()
    if action not in ACTION_RATINGS and action != TRACK_ACTION:
        raise HTTPException(status_code=400, detail=f"Invalid action: {req.action!r}")
    if req.added_at:
        from alma.application.library import restored_save_time

        try:
            restored_save_time(req.added_at)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
    if req.reading_status is not None and action == "dislike":
        raise HTTPException(status_code=400, detail="A dislike does not go on the reading list")

    # One job per request: a double click joins the running save, while the
    # same paper saved into other collections is its own job.
    operation_key = _import_operation_key(
        _ONLINE_SAVE_OPERATION_KEY,
        source={
            "action": action,
            "openalex_id": req.openalex_id,
            "doi": req.doi,
            "link": req.link,
            "title": req.title,
            "query": req.query,
        },
        collection_name=req.collection_name,
        collection_ids=req.collection_ids,
        scope="paper",
    )
    label = str(req.title or req.doi or req.openalex_id or req.link or req.query or "").strip()[:120]
    queued_message = f"Saving from search ({action}): {label}"
    job_id = schedule_with_envelope(
        operation_key=operation_key,
        job_id_prefix="online_save",
        trigger_source="user",
        queued_message=queued_message,
        runner_factory=lambda jid: (lambda: _run_online_save_job(jid, req, action)),
        log_message=f"Queued save from search: {label}",
        extra_status_fields={"started_at": utcnow().isoformat()},
    )
    if not job_id:
        # No scheduler means no save: say so instead of running it in the request.
        raise HTTPException(status_code=500, detail="Could not queue the save job")
    from alma.api.scheduler import activity_envelope

    return activity_envelope(job_id, status="queued", operation_key=operation_key, message=queued_message)


def _run_online_save_job(job_id: str, req: OnlineSearchSaveRequest, action: str) -> dict:
    """The save job: resolve (network) then one write unit, both inside the owner.

    `save_online_search_result` resolves before it opens its write unit, so the
    lock is never held across the provider call. A failure (nothing resolved,
    unknown collection, provider error) raises and the scheduler marks the job
    failed with the reason; the UI shows it.
    """
    from alma.api.scheduler import add_job_log
    from alma.application.openalex_manual import save_online_search_result

    conn = open_db_connection()
    try:
        row = save_online_search_result(
            conn,
            openalex_id=req.openalex_id,
            doi=req.doi,
            link=req.link,
            title=req.title,
            query=req.query,
            candidate=req.candidate,
            action=action,
            collection_name=req.collection_name,
            collection_ids=req.collection_ids,
            parent_job_id=job_id,
            default_reading_status=req.reading_status,
            added_at=req.added_at,
            **({"added_from": req.added_from, "override_added_from": True} if req.added_from else {}),
        )
    finally:
        conn.close()
    result = {
        "paper_id": row.get("id"),
        "action": row.get("action"),
        "rating": row.get("rating"),
        "status": row.get("status"),
        "match_source": row.get("match_source"),
        "openalex_error": row.get("openalex_error"),
        "added_from": row.get("added_from"),
        "title": row.get("title"),
    }
    if result["openalex_error"]:
        add_job_log(
            job_id,
            f"OpenAlex failed; saved from the result's own metadata: {result['openalex_error']}",
            level="WARNING",
            step="openalex_failed",
        )
    add_job_log(
        job_id,
        f"Saved from search ({action}, matched via {result['match_source']}): {result['title']}",
        step="saved",
        data={"paper_id": result["paper_id"], "status": result["status"], "rating": result["rating"]},
    )
    result["message"] = f"Saved from search: {result['title'] or result['paper_id']}"
    return result


# ── Batch import by identifier ──────────────────────────────────────────────

_IDENTIFIER_IMPORT_OPERATION_KEY = "imports.identifiers"
#: The actions an identifier import offers: the online-save contract without dislike.
_IDENTIFIER_IMPORT_ACTIONS = ("add", "like", "love", "track")


class IdentifierImportOptions(BaseModel):
    """What to do with every identifier: the options of `/import/search/save`."""

    action: str = Field(
        "add",
        description=(
            "add | like | love (shared 3/4/5 contract; only add lands in Library) or track: "
            "bring the paper in with no verdict and no membership change."
        ),
    )
    collection_name: str | None = Field(
        default=None,
        description="Local collection to create/find and file every saved paper in (add/like/love).",
    )
    collection_ids: list[str] = Field(
        default_factory=list, description="Existing collection ids to file every saved paper in."
    )
    reading_status: str | None = Field(
        default=None,
        description="Put each paper on the reading list with this state (reading | done | excluded) when it has none.",
    )


class IdentifierListImportRequest(IdentifierImportOptions):
    identifiers: list[str] = Field(
        ...,
        min_length=1,
        max_length=5000,
        description="DOIs (bare, doi:, doi.org links), arXiv ids or OpenAlex work ids; one per entry.",
    )


class IdentifierTextImportRequest(IdentifierImportOptions):
    content: str = Field(
        ...,
        max_length=500_000,
        description="Pasted text or a .txt file's content: one identifier per line, # comments allowed.",
    )


@router.post(
    "/import/identifiers",
    summary="Import a list of DOIs, arXiv ids or OpenAlex ids as one background job",
    description=(
        "Reads the identifiers in the request (DOI prefixes stripped, DOIs lower-cased, "
        "duplicates dropped; every unreadable entry is returned in `rejected` with its reason), "
        "then queues ONE Activity job that saves each through the `/import/search/save` owner "
        "with the same options. A second request for the same identifier set and destination "
        "joins the running job. The job's `result` has `counts` and one outcome per identifier: "
        "imported | already_in_library | not_resolved | failed, with a reason. 400 when no "
        "entry is an identifier."
    ),
)
def import_identifier_list(
    req: IdentifierListImportRequest,
    db: sqlite3.Connection = Depends(get_db),
):
    from alma.application.import_identifiers import parse_identifier_lines

    return _queue_identifier_import(db, parse_identifier_lines(req.identifiers), req)


@router.post(
    "/import/identifiers/text",
    summary="Import pasted text or a .txt file of identifiers, one per line",
    description=(
        "Same as `/import/identifiers` for a block of text: blank lines and lines starting "
        "with `#` are skipped; `rejected` names every other line that is not an identifier "
        "(line number, text, reason)."
    ),
)
def import_identifier_text(
    req: IdentifierTextImportRequest,
    db: sqlite3.Connection = Depends(get_db),
):
    from alma.application.import_identifiers import parse_identifier_text

    return _queue_identifier_import(db, parse_identifier_text(req.content), req)


def _queue_identifier_import(db: sqlite3.Connection, parsed, req: IdentifierImportOptions) -> dict:
    """Validate the options, queue the batch job (start or join) and return its envelope."""
    from dataclasses import asdict

    from alma.application.paper_actions import READING_STATUSES
    from alma.core.job_envelope import schedule_with_envelope

    rejected = [asdict(line) for line in parsed.rejected]
    # Request-side checks are local reads and answer 400 at once; no provider is asked here.
    if not parsed.identifiers:
        examples = "; ".join(f"line {r['line']}: {r['reason']}" for r in rejected[:3])
        message = "No DOI, arXiv id or OpenAlex work id found" + (f" ({examples})" if examples else "")
        raise HTTPException(status_code=400, detail={"message": message, "rejected": rejected})
    action = (req.action or "").strip().lower()
    if action not in _IDENTIFIER_IMPORT_ACTIONS:
        raise HTTPException(status_code=400, detail=f"Invalid action: {req.action!r}")
    if req.reading_status and req.reading_status not in READING_STATUSES:
        raise HTTPException(status_code=400, detail=f"Invalid reading status: {req.reading_status!r}")
    collection_ids = [c for c in dict.fromkeys(str(c or "").strip() for c in req.collection_ids) if c]
    if collection_ids:
        placeholders = ",".join("?" for _ in collection_ids)
        found = {
            str(row["id"])
            for row in db.execute(f"SELECT id FROM collections WHERE id IN ({placeholders})", collection_ids)
        }
        missing = [c for c in collection_ids if c not in found]
        if missing:
            raise HTTPException(status_code=400, detail=f"Collection not found: {', '.join(missing)}")

    identifiers = list(parsed.identifiers)
    # One job per identifier set and destination, whatever the order or spelling.
    operation_key = _import_operation_key(
        _IDENTIFIER_IMPORT_OPERATION_KEY,
        source={
            "action": action,
            "reading_status": req.reading_status,
            "identifiers": _content_sha1("\n".join(sorted(item.value for item in identifiers))),
        },
        collection_name=req.collection_name,
        collection_ids=collection_ids,
    )
    queued_message = f"Importing {len(identifiers)} identifiers ({action})"
    job_id = schedule_with_envelope(
        operation_key=operation_key,
        job_id_prefix="import_identifiers",
        trigger_source="user",
        queued_message=queued_message,
        runner_factory=lambda jid: partial(
            _run_identifier_import_job,
            jid,
            identifiers,
            action=action,
            collection_name=(req.collection_name or "").strip() or None,
            collection_ids=collection_ids,
            reading_status=req.reading_status,
            rejected=rejected,
            duplicates=parsed.duplicates,
        ),
        log_message=f"Queued identifier import: {len(identifiers)} identifiers, {len(rejected)} lines rejected",
        log_data={"total": len(identifiers), "rejected": len(rejected), "duplicates": parsed.duplicates},
        extra_status_fields={"started_at": utcnow().isoformat(), "processed": 0, "total": len(identifiers)},
    )
    if not job_id:
        raise HTTPException(status_code=500, detail="Could not queue the identifier import job")
    from alma.api.scheduler import activity_envelope

    return activity_envelope(
        job_id,
        status="queued",
        operation_key=operation_key,
        message=queued_message,
        total=len(identifiers),
        duplicates=parsed.duplicates,
        rejected=rejected,
    )


def _run_identifier_import_job(
    job_id: str,
    identifiers: list,
    *,
    action: str,
    collection_name: str | None,
    collection_ids: list[str],
    reading_status: str | None,
    rejected: list[dict],
    duplicates: int,
) -> dict:
    """The batch job: each identifier resolves (network) then saves in its own write unit."""
    from alma.application.import_identifiers import import_identifiers

    conn = open_db_connection()
    try:
        result = import_identifiers(
            conn,
            identifiers,
            job_id=job_id,
            action=action,
            collection_name=collection_name,
            collection_ids=collection_ids,
            reading_status=reading_status,
        )
    finally:
        conn.close()
    # The lines the request could not read travel with the result, so Activity shows them too.
    return {**result, "rejected": rejected, "duplicates": duplicates}
