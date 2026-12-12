"""Paper query API endpoints."""

import json
import logging
import os
import sqlite3
import uuid
from datetime import datetime, timedelta
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response, status
from fastapi.responses import FileResponse
from pydantic import BaseModel

from alma.api.deps import get_current_user, get_db, get_plugin_registry
from alma.api.helpers import raise_internal, row_to_paper_response, stage_pdf_upload
from alma.api.models import ErrorResponse, PaperResponse
from alma.application import authors as authors_app
from alma.application import library as library_app
from alma.application.paper_actions import VALID_SURFACES
from alma.application.pdfs import jobs as pdf_jobs
from alma.application.pdfs import service as pdf_service
from alma.application.pdfs import store as pdf_store
from alma.core.db_write import run_write_unit
from alma.core.operations.activity import record_foreground_action
from alma.core.paper_groups import (
    PaperGroupIntegrityError,
    is_meeting_abstract_row,
    is_preprint_row,
    is_repository_row,
    remove_paper_split,
    resolve_action_paper_id,
)
from alma.core.sql_helpers import paper_date_sort_expr, standalone_paper_sql
from alma.core.time import utcnow
from alma.core.utils import normalize_doi

logger = logging.getLogger(__name__)

router = APIRouter(
    prefix="/papers",
    tags=["papers"],
    responses={
        401: {"model": ErrorResponse, "description": "Unauthorized"},
        500: {"model": ErrorResponse, "description": "Internal Server Error"},
    }
)


class PaperActionRequest(BaseModel):
    """One user action on one paper, from whichever surface raised it.

    `save` is accepted as Discovery's spelling of `add`. `defer` is the Inbox
    ✕ — leaves the Inbox for `tracked` writing no rating and no feedback event,
    deliberately NOT `dismiss` (the global hide). See docs/concepts/inbox.md.
    """

    action: Literal[
        "add", "save", "like", "love", "dislike",
        "dismiss", "defer", "read", "seen", "undo",
    ]
    # The allowed surfaces have ONE owner, `paper_actions.VALID_SURFACES`; the
    # wire enum is built from it so the route and the use-case cannot disagree.
    surface: Literal[tuple(sorted(VALID_SURFACES))] = "papers"  # type: ignore[valid-type]
    #: The surface's OWN row id — feed item / recommendation. Required for
    #: `feed` and `discovery`, which settle that row rather than the paper
    #: globally; ignored elsewhere.
    scope_ref: str | None = None
    collection_ids: list[str] | None = None
    #: Which dimension `undo` reverses (membership / rating / reading / all), or
    #: `last` (the newest action, the toast's Undo) / `inbox` (undo of `defer`).
    undo_aspect: Literal["membership", "rating", "reading", "all", "last", "inbox"] = "all"


class PaperActionResponse(BaseModel):
    paper_id: str | None = None
    action: str
    surface: str
    status: str | None = None
    rating: int | None = None
    #: Whatever the surface adapter reported (settled feed row, recommendation
    #: stamp, undo detail). Opaque to the generic contract.
    surface_result: dict | None = None


@router.get(
    "",
    response_model=list[PaperResponse],
    summary="Query papers",
    description="Search and filter papers across all authors.",
)
def query_publications(
    scope: str | None = Query(None, description="Paper scope: all | library | background | followed_corpus"),
    status_filter: str | None = Query(None, alias="status", description="Membership status: tracked | library | dismissed | removed"),
    added_from: str | None = Query(None, description="Filter by acquisition/provenance value"),
    openalex_resolution_status: str | None = Query(None, description="Filter by OpenAlex resolution status"),
    has_topics: bool | None = Query(None, description="Filter by presence of publication_topics rows"),
    has_tags: bool | None = Query(None, description="Filter by presence of publication_tags rows"),
    author_id: str | None = Query(None, description="Optional author ID to constrain results to one author corpus"),
    year: int | None = Query(None, description="Filter by specific year"),
    min_year: int | None = Query(None, description="Minimum year (inclusive)"),
    max_year: int | None = Query(None, description="Maximum year (inclusive)"),
    min_citations: int | None = Query(None, description="Minimum citations"),
    search: str | None = Query(None, description="Search in title and abstract"),
    order: str | None = Query(
        None,
        description="Sort order: citations | recent | title | rating | authors | journal | status | added_at",
    ),
    order_dir: str | None = Query(
        None,
        description="Sort direction: asc | desc",
    ),
    limit: int = Query(100, ge=1, le=1000, description="Maximum results"),
    offset: int = Query(0, ge=0, description="Results to skip"),
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Query papers with various filters.

    This endpoint supports multiple filter criteria that can be combined:
    - Filter by year (exact, range)
    - Filter by minimum citations
    - Full-text search in title and abstract
    - Pagination with limit/offset

    Returns:
        List[PaperResponse]: Matching papers ordered by citations

    Example:
        ```bash
        # Get recent highly-cited papers
        curl "http://localhost:8000/api/v1/papers?min_year=2023&min_citations=50&limit=20"

        # Search for specific topics
        curl "http://localhost:8000/api/v1/papers?search=neural+networks"
        ```
    """
    try:
        # Build dynamic query. Exclude preprint rows that merged into a
        # published journal twin (see `alma.application.preprint_dedup`)
        # — they keep their UUID for FK integrity but shouldn't appear as
        # duplicate cards in the /papers listing.
        query_parts = [
            "SELECT p.* FROM papers p "
            f"WHERE {standalone_paper_sql('p')}"
        ]
        params = []

        scope_value = str(scope or "all").strip().lower()
        if scope_value == "library":
            query_parts.append("AND p.status = 'library'")
        elif scope_value in {"background", "non_library"}:
            query_parts.append("AND p.status <> 'library'")
        elif scope_value in {"followed_corpus", "followed_author_corpus"}:
            query_parts.append(
                """
                AND EXISTS (
                    SELECT 1
                    FROM publication_authors pa
                    JOIN authors a ON lower(a.openalex_id) = lower(pa.openalex_id)
                    JOIN followed_authors fa ON fa.author_id = a.id
                    WHERE pa.paper_id = p.id
                )
                """
            )

        status_value = str(status_filter or "").strip().lower()
        if status_value:
            if status_value not in {
                library_app.TRACKED_STATUS,
                library_app.LIBRARY_STATUS,
                library_app.DISMISSED_STATUS,
                library_app.REMOVED_STATUS,
            }:
                raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid paper status filter")
            query_parts.append("AND p.status = ?")
            params.append(status_value)

        added_from_value = str(added_from or "").strip()
        if added_from_value:
            query_parts.append("AND COALESCE(p.added_from, '') = ?")
            params.append(added_from_value)

        resolution_value = str(openalex_resolution_status or "").strip()
        if resolution_value:
            query_parts.append("AND COALESCE(p.openalex_resolution_status, '') = ?")
            params.append(resolution_value)

        if has_topics is not None:
            query_parts.append(
                f"""AND {'EXISTS' if has_topics else 'NOT EXISTS'} (
                    SELECT 1 FROM publication_topics pt WHERE pt.paper_id = p.id
                )"""
            )

        if has_tags is not None:
            query_parts.append(
                f"""AND {'EXISTS' if has_tags else 'NOT EXISTS'} (
                    SELECT 1 FROM publication_tags tag_rel WHERE tag_rel.paper_id = p.id
                )"""
            )

        if author_id:
            author = authors_app.get_author(db, author_id)
            if author is None:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Author not found")
            author_name = str(author.get("name") or "").strip()
            openalex_id = str(author.get("openalex_id") or "").strip()
            clause, clause_params = authors_app._author_paper_clause(  # type: ignore[attr-defined]
                db,
                author_id=author_id,
                author_name=author_name,
                openalex_id=openalex_id,
            )
            if not clause:
                return []
            query_parts.append(f"AND {clause}")
            params.extend(clause_params)

        if year:
            query_parts.append("AND p.year = ?")
            params.append(year)

        if min_year:
            query_parts.append("AND p.year >= ?")
            params.append(min_year)

        if max_year:
            query_parts.append("AND p.year <= ?")
            params.append(max_year)

        if min_citations is not None:
            query_parts.append("AND p.cited_by_count >= ?")
            params.append(min_citations)

        if search:
            query_parts.append("AND (p.title LIKE ? OR p.abstract LIKE ? OR p.authors LIKE ? OR p.journal LIKE ?)")
            search_pattern = f"%{search}%"
            params.extend([search_pattern, search_pattern, search_pattern, search_pattern])

        # Add ordering and pagination
        ord_clause = "COALESCE(p.cited_by_count, 0) DESC, COALESCE(p.publication_date, '') DESC, COALESCE(p.year, 0) DESC"
        if order:
            o = (order or "").lower().strip()
            requested_dir = (order_dir or "").lower().strip()
            desc_default = {"citations", "recent", "rating", "added_at"}
            dir_sql = "ASC" if requested_dir == "asc" else "DESC"
            if requested_dir not in {"asc", "desc"}:
                dir_sql = "DESC" if o in desc_default else "ASC"
            if o == "recent":
                ord_clause = (
                    f"{paper_date_sort_expr('p', added_at_fallback=True)} {dir_sql}, "
                    "COALESCE(p.cited_by_count, 0) DESC"
                )
            elif o == "title":
                ord_clause = f"p.title COLLATE NOCASE {dir_sql}"
            elif o == "rating":
                ord_clause = f"COALESCE(p.rating, 0) {dir_sql}, COALESCE(p.added_at, p.created_at, '') DESC"
            elif o == "authors":
                ord_clause = f"COALESCE(p.authors, '') COLLATE NOCASE {dir_sql}, p.title COLLATE NOCASE ASC"
            elif o == "journal":
                ord_clause = f"COALESCE(p.journal, '') COLLATE NOCASE {dir_sql}, p.title COLLATE NOCASE ASC"
            elif o == "status":
                ord_clause = f"p.status COLLATE NOCASE {dir_sql}, p.title COLLATE NOCASE ASC"
            elif o == "added_at":
                ord_clause = f"COALESCE(p.added_at, p.created_at, '') {dir_sql}, p.title COLLATE NOCASE ASC"
            else:
                ord_clause = f"COALESCE(p.cited_by_count, 0) {dir_sql}, COALESCE(p.publication_date, '') DESC, COALESCE(p.year, 0) DESC"
        query_parts.append(f"ORDER BY {ord_clause} LIMIT ? OFFSET ?")
        params.extend([limit, offset])

        # Execute query
        query = " ".join(query_parts)
        cursor = db.execute(query, params)
        papers = cursor.fetchall()

        result = []
        for paper in papers:
            result.append(row_to_paper_response(paper))

        logger.info(f"Retrieved {len(result)} papers (limit={limit}, offset={offset})")
        return result

    except Exception as e:
        raise_internal("Failed to query papers", e)


@router.post(
    "/{paper_id}/action",
    response_model=PaperActionResponse,
    summary="Apply a user action to a paper (the canonical triage route)",
    description=(
        "THE route for every paper action, from every surface. Feed, Discovery, "
        "Inbox, Map, Library and onboarding all come through here, so 'what "
        "does Like mean' has exactly one answer.\n\n"
        "Pass `surface` so feedback provenance reflects where the user acted. "
        "`feed` and `discovery` additionally require `scope_ref` — their own "
        "row id — because they settle that row rather than the paper globally: "
        "dismissing in one lens must not mute the paper in another."
    ),
)
def apply_paper_action_route(
    paper_id: str,
    payload: PaperActionRequest,
    pub_db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    from alma.application import paper_actions

    try:
        result = run_write_unit(
            pub_db,
            lambda: paper_actions.apply_paper_action(
                pub_db,
                paper_id,
                payload.action,
                surface=payload.surface,
                scope_ref=payload.scope_ref,
                collection_ids=payload.collection_ids,
                undo_aspect=payload.undo_aspect,
            ),
            label=f"{payload.surface}_paper_action",
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return PaperActionResponse(**result)


@router.post(
    "/{paper_id}/undo-feedback",
    summary="Undo one dimension of a paper's user feedback",
    description=(
        "Per-aspect toggle-off: each action button undoes only its own effect. "
        "`aspect=membership` removes from library; `rating` clears the "
        "like/love/dislike rating; `reading` clears the reading-list state; "
        "`all` is a full neutral reset. Each deletes the matching signal events."
    ),
)
def undo_paper_feedback_endpoint(
    paper_id: str,
    aspect: str = Query("all", description="membership | rating | reading | all"),
    pub_db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    root_id = resolve_action_paper_id(pub_db, paper_id)
    target = pub_db.execute("SELECT id FROM papers WHERE id = ?", (root_id,)).fetchone()
    if target is None:
        raise HTTPException(status_code=404, detail="Paper not found")
    result = run_write_unit(
        pub_db,
        lambda: library_app.undo_paper_feedback(pub_db, str(root_id), aspect),
        label="paper_undo_feedback",
    )
    return result


@router.get(
    "/{paper_id}/details",
    summary="Get full paper details",
    description="Return a single paper row plus the semantic topics attached to it.",
)
def get_paper_details(
    paper_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Full paper details for the PaperDetailPanel popup.

    Returns the standard PaperResponse fields plus a `topics` list of
    ``{term, score, domain, field, subfield, topic_id}`` from
    ``publication_topics`` so the popup can show the semantic labels that
    OpenAlex attached to the work.
    """
    root_id = resolve_action_paper_id(db, paper_id)
    row = db.execute("SELECT * FROM papers WHERE id = ?", (root_id,)).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Paper not found")
    paper = row_to_paper_response(row).model_dump()

    topic_rows = db.execute(
        """
        SELECT term, score, domain, field, subfield, topic_id
        FROM publication_topics
        WHERE paper_id = ?
        ORDER BY COALESCE(score, 0) DESC, term ASC
        """,
        (root_id,),
    ).fetchall()
    paper["topics"] = [dict(r) for r in topic_rows]

    # Components (figures / supporting-info / datasets / author responses) that
    # belong to this paper. They're hidden from the Feed inbox + Discovery and
    # shown here, inside the parent's popup. See alma.core.components.
    component_rows = db.execute(
        """
        SELECT id, title, doi, url, component_type, work_type
        FROM papers
        WHERE parent_paper_id = ?
        ORDER BY component_type ASC, doi ASC
        """,
        (root_id,),
    ).fetchall()
    paper["components"] = [dict(r) for r in component_rows]

    # Preprint version(s) of this paper: the preprint↔journal dedup twin merged
    # upward into this row (alma.application.preprint_dedup stamps the preprint
    # with canonical_paper_id = this paper). It's hidden everywhere else (the
    # standalone gate), but surfaced HERE so the user can see + open the
    # preprint that was absorbed into the published version. Distinct from
    # `components` (part-of) — a preprint is the SAME work at an earlier stage.
    version_rows = db.execute(
        """
        SELECT id, title, doi, url, year, preprint_source, journal, work_type
        FROM papers
        WHERE canonical_paper_id = ?
        ORDER BY COALESCE(year, 0) DESC, doi ASC
        """,
        (root_id,),
    ).fetchall()
    paper["preprint_versions"] = [
        {**dict(row), "kind": _version_kind(row)} for row in version_rows
    ]
    paper["kept_separate"] = library_app.list_paper_splits(db, root_id)

    # The kept PDF (task 81): file meta + per-source attempts, a pure read.
    paper["pdf"] = pdf_service.pdf_status(db, root_id)
    return paper


# ---------------------------------------------------------------------------
# Paper PDFs (task 81). Thin handlers: bytes are staged, rows are read, files
# are served here; every PDF operation itself runs as an Activity job in
# `alma.application.pdfs` and the route returns its envelope.
# ---------------------------------------------------------------------------


def _pdf_root_or_404(db: sqlite3.Connection, paper_id: str) -> tuple[str, str]:
    """The paper's root id and title, or 404 (a PDF belongs to the root)."""
    root_id = resolve_action_paper_id(db, paper_id)
    row = db.execute("SELECT title FROM papers WHERE id = ?", (root_id,)).fetchone() if root_id else None
    if row is None:
        raise HTTPException(status_code=404, detail="Paper not found")
    return str(root_id), str(row["title"] or "")


@router.get(
    "/pdfs/held",
    summary="Papers with a PDF on file",
    description=(
        "Ids of every paper whose kept PDF is on disk, so a page of cards can mark "
        "them with one read. A pure read, independent of any PDF source plugin."
    ),
)
def list_held_pdfs(
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    return {"paper_ids": pdf_store.held_paper_ids(db)}


@router.get(
    "/{paper_id}/pdf",
    summary="Serve the paper's stored PDF",
    description=(
        "Streams the kept PDF inline (the browser's own viewer opens it). "
        "Supports Range requests and conditional GETs (ETag = the file's sha256). "
        "404 when no PDF is stored or its file is missing."
    ),
    response_class=FileResponse,
)
def get_paper_pdf(
    paper_id: str,
    request: Request,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    root_id, _title = _pdf_root_or_404(db, paper_id)
    record = pdf_store.read_pdf(db, root_id)
    if record is None:
        raise HTTPException(status_code=404, detail="No PDF stored for this paper")
    try:
        path = pdf_store.absolute_path(record.rel_path)
        stat_result = os.stat(path)
    except (OSError, pdf_store.UnsafeStorePathError) as exc:
        raise HTTPException(
            status_code=404,
            detail="The stored PDF file is missing — fetch or attach it again",
        ) from exc
    etag = f'"{record.sha256}"'
    headers = {
        "ETag": etag,
        "Cache-Control": "private, no-cache",
        # The body is a PDF and nothing else (no content sniffing), a link
        # tapped inside it does not leak this address or the paper id, and no
        # other origin may embed it.
        "X-Content-Type-Options": "nosniff",
        "Referrer-Policy": "no-referrer",
        "Cross-Origin-Resource-Policy": "same-origin",
    }
    if request.headers.get("if-none-match") == etag:
        return Response(status_code=304, headers=headers)
    return FileResponse(
        path,
        media_type="application/pdf",
        filename=record.filename,
        content_disposition_type="inline",
        stat_result=stat_result,
        headers=headers,
    )


@router.post(
    "/{paper_id}/pdf",
    summary="Attach a PDF to this paper (queued Activity job)",
    description=(
        "The request body IS the PDF (`Content-Type: application/pdf`). It is "
        "staged, then a `pdf.attach` job verifies it against the paper and "
        "stores it (replacing any previous file). Returns the Activity envelope."
    ),
    status_code=202,
)
async def upload_paper_pdf(
    paper_id: str,
    request: Request,
    filename: str = Query("", max_length=300, description="Original file name"),
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    root_id, title = _pdf_root_or_404(db, paper_id)
    staged = await stage_pdf_upload(request)
    return pdf_jobs.request_attach(paper_id=root_id, title=title, staged=staged, filename=filename)


@router.post(
    "/{paper_id}/pdf/fetch",
    summary="Find this paper's PDF through the enabled sources (queued Activity job)",
    description=(
        "Queues a `pdf.fetch` job that tries every enabled PDF-source plugin in "
        "run order (open-access first, shadow libraries last) and stores the "
        "first file that verifies as this paper. 409 when no source is on."
    ),
    status_code=202,
)
def fetch_paper_pdf(
    paper_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
    registry=Depends(get_plugin_registry),
):
    root_id, title = _pdf_root_or_404(db, paper_id)
    if not registry.pdf_fetch_enabled():
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Switch on a PDF source in Settings → Plugins",
        )
    return pdf_jobs.request_fetch(paper_id=root_id, title=title)


@router.delete(
    "/{paper_id}/pdf",
    summary="Remove the paper's stored PDF",
    description=(
        "`reject=true` also remembers this exact file as wrong for the paper, "
        "so a later fetch never stores it again."
    ),
)
def delete_paper_pdf(
    paper_id: str,
    reject: bool = Query(False),
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    root_id, title = _pdf_root_or_404(db, paper_id)

    def _unit():
        record = pdf_store.delete_pdf(db, root_id)
        if record is not None and reject:
            pdf_store.reject_pdf(db, record)
        return record

    record = run_write_unit(db, _unit, label="pdf.remove")
    if record is None:
        raise HTTPException(status_code=404, detail="No PDF stored for this paper")
    if not pdf_store.is_referenced(db, record.rel_path):
        pdf_store.unlink_quietly(record.rel_path)
    verb = "Marked the PDF as wrong and removed it" if reject else "Removed the PDF"
    job_id = record_foreground_action(
        db,
        operation_key=f"pdf.remove:{root_id}",
        message=f"{verb} for “{title}”",
        result={"paper_id": root_id, "rejected": reject, "filename": record.filename},
    )
    return {"status": "removed", "paper_id": root_id, "rejected": reject, "job_id": job_id}


class SameWorkRequest(BaseModel):
    other_id: str


@router.post(
    "/{paper_id}/same-as",
    summary="Join two rows the user knows are one work",
    description=(
        "Merges the two groups through the paper-group owner, so a journal row wins "
        "over a preprint either way, and takes back any verdict against the pair."
    ),
)
def join_papers_route(
    paper_id: str,
    body: SameWorkRequest,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    try:
        result = run_write_unit(
            db,
            lambda: library_app.join_papers(db, paper_id, body.other_id),
            label="join_papers",
        )
    except PaperGroupIntegrityError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    if result is None:
        raise HTTPException(status_code=404, detail="Paper not found")
    if result["joined"]:
        _log_paper_action(db, "join", "Joined two papers as one work", result)
    return result


@router.delete(
    "/{paper_id}/kept-separate/{other_id}",
    summary="Take back a split, so a repair may join the two again",
)
def remove_kept_separate(
    paper_id: str,
    other_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    removed = run_write_unit(
        db, lambda: remove_paper_split(db, paper_id, other_id), label="remove_paper_split"
    )
    if not removed:
        raise HTTPException(status_code=404, detail="No split between these papers")
    _log_paper_action(db, "split_removed", "Allowed two papers to merge again", {"paper_id": paper_id})
    return {"removed": True}


@router.post(
    "/{paper_id}/detach",
    summary="Promote a merged duplicate / component back to a standalone paper",
    description=(
        "Clears the structural links (canonical_paper_id for a dedup/import "
        "duplicate twin; parent_paper_id + component_type for a part-of "
        "component) so the row becomes a first-class paper again. Backs the "
        "\"Not a duplicate\" / \"Not a child\" actions in the paper detail popup."
    ),
)
def detach_paper(
    paper_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    # Single gated write unit — the detach is one idempotent UPDATE. 404 is
    # control flow (missing row) and propagates without retry.
    result = run_write_unit(
        db,
        lambda: library_app.detach_paper_from_parent(db, paper_id),
        label="detach_paper",
    )
    if result is None:
        raise HTTPException(status_code=404, detail="Paper not found")
    if result["detached"]:
        _log_paper_action(db, "split", "Split a paper out of its group", {"paper_id": paper_id, **result})
    return result


def _log_paper_action(db: sqlite3.Connection, action: str, message: str, data: dict) -> None:
    """One Activity row for a change to a paper group, after its own write unit."""
    record_foreground_action(
        db,
        operation_key=f"papers.action.{action}",
        message=message,
        result=data,
        job_id=f"paper_action_{uuid.uuid4().hex[:10]}",
    )


def _version_kind(row: sqlite3.Row) -> str:
    """What this row is to its root, in the words the popup uses."""
    if is_preprint_row(row):
        return "preprint"
    if is_repository_row(row):
        return "deposit"
    if is_meeting_abstract_row(row):
        return "abstract"
    return "duplicate"


_NETWORK_CACHE_TTL_HOURS = 24
#: The refresh job fetches the most the read can ask for (`limit` <= 100), so one
#: cached payload serves every page size.
_NETWORK_FETCH_LIMIT = 100
_NETWORK_KINDS = ("prior", "derivative")


def _network_cache_read(
    db: sqlite3.Connection, paper_id: str, direction: str
) -> tuple[str, dict | None, str | None]:
    """Read the stored T6b payload: ``(state, payload, fetched_at)``. Pure read.

    ``state`` is ``fresh`` (within the 24 h TTL), ``stale`` (expired, payload
    still served so the tab shows what it knew) or ``missing`` (never fetched,
    or a row that cannot be read). The table is created by bootstrap, so a
    missing table is a real error.

    A row whose payload is not a JSON object or whose expiry is not a date is
    logged at error level and read as ``missing``: the tab asks for a fetch,
    and the refresh job's ``INSERT OR REPLACE`` overwrites the bad row.
    """
    row = db.execute(
        "SELECT payload_json, fetched_at, expires_at FROM paper_network_cache "
        "WHERE paper_id = ? AND direction = ?",
        (paper_id, direction),
    ).fetchone()
    if not row:
        return "missing", None, None
    try:
        payload = json.loads(row["payload_json"] or "null")
        expires = datetime.fromisoformat(str(row["expires_at"]))
        if not isinstance(payload, dict):
            raise ValueError(f"payload is {type(payload).__name__}, not an object")
    except ValueError as exc:  # JSONDecodeError is a ValueError
        logger.error(
            "paper_network_cache row %s/%s is unreadable, treated as missing: %s",
            paper_id,
            direction,
            exc,
        )
        return "missing", None, None
    state = "fresh" if expires >= utcnow() else "stale"
    return state, payload, row["fetched_at"]


def _network_cache_write(
    db: sqlite3.Connection, paper_id: str, direction: str, payload: dict
) -> None:
    """Store one fetched payload in its own short write unit (job side only)."""
    now = utcnow()
    params = (
        paper_id,
        direction,
        now.isoformat(),
        (now + timedelta(hours=_NETWORK_CACHE_TTL_HOURS)).isoformat(),
        json.dumps(payload),
    )
    run_write_unit(
        db,
        lambda: db.execute(
            """
            INSERT OR REPLACE INTO paper_network_cache
                (paper_id, direction, fetched_at, expires_at, payload_json)
            VALUES (?, ?, ?, ?, ?)
            """,
            params,
        ),
        label="paper_network_cache_write",
    )


def _decode_openalex_abstract(inv_index: dict | None) -> str | None:
    """Reconstruct an abstract from an OpenAlex inverted index.

    OpenAlex returns abstracts as ``{token: [position, ...]}`` rather
    than plain text. This walks the index back into a string. Returns
    ``None`` for missing or malformed input.
    """
    if not isinstance(inv_index, dict) or not inv_index:
        return None
    positions: list[tuple[int, str]] = []
    for token, idx_list in inv_index.items():
        if not isinstance(idx_list, list):
            continue
        for idx in idx_list:
            try:
                positions.append((int(idx), str(token)))
            except (TypeError, ValueError):
                continue
    if not positions:
        return None
    positions.sort(key=lambda kv: kv[0])
    return " ".join(token for _idx, token in positions)


def _openalex_work_to_related_work(
    work: dict,
    *,
    local_index: dict[str, sqlite3.Row],
) -> dict:
    """Shape a raw OpenAlex work dict into the ``RelatedWork`` envelope.

    Looks up ``local_index`` (keyed by bare W-id) to fill in ``paper_id``,
    ``status`` and ``rating`` for in-library matches. Non-matches keep
    ``paper_id=None`` so the frontend's "Pivot" button gracefully
    degrades to a no-op for papers we don't yet hold.
    """
    raw_id = (work.get("id") or "").rstrip("/").split("/")[-1]
    bare_w = raw_id if raw_id.startswith("W") else None
    title = (work.get("display_name") or "").strip() or "Untitled"
    year = work.get("publication_year")
    primary_location = work.get("primary_location") or {}
    src_obj = primary_location.get("source") if isinstance(primary_location, dict) else {}
    journal = (src_obj or {}).get("display_name") if isinstance(src_obj, dict) else None
    url = (
        primary_location.get("landing_page_url")
        if isinstance(primary_location, dict)
        else None
    ) or (work.get("doi") and f"https://doi.org/{normalize_doi(work['doi']) or ''}") or work.get("id")
    doi_raw = normalize_doi(work.get("doi"))

    authorships = work.get("authorships") or []
    authors_str = ", ".join(
        (a.get("author") or {}).get("display_name", "")
        for a in authorships
        if isinstance(a, dict)
    ) or None

    abstract = _decode_openalex_abstract(work.get("abstract_inverted_index"))
    cited_by = int(work.get("cited_by_count") or 0)

    local: sqlite3.Row | None = local_index.get(bare_w) if bare_w else None
    if local is None and doi_raw:
        local = local_index.get(f"doi:{doi_raw.lower()}")
    in_library = local is not None
    return {
        "paper_id": str(local["id"]) if local is not None else None,
        "title": title,
        "authors": authors_str,
        "year": year,
        "doi": doi_raw,
        "url": url,
        "journal": journal,
        "abstract": abstract,
        "tldr": None,
        "cited_by_count": cited_by,
        "influential_citation_count": 0,
        "openalex_id": bare_w,
        "semantic_scholar_id": None,
        "status": (local["status"] if (local is not None and "status" in local.keys()) else None),
        "rating": (local["rating"] if (local is not None and "rating" in local.keys()) else None),
        "is_influential": False,
        "in_library": in_library,
        "source": "openalex",
    }


def _build_local_index(
    db: sqlite3.Connection,
    *,
    openalex_ids: list[str],
    dois: list[str],
) -> dict[str, sqlite3.Row]:
    """Bulk-look-up local papers for an OpenAlex result set.

    Indexes by bare W-id and (lowercased) DOI so
    ``_openalex_work_to_related_work`` can flag in-library hits in O(1).
    """
    out: dict[str, sqlite3.Row] = {}
    if openalex_ids:
        placeholders = ",".join("?" for _ in openalex_ids)
        try:
            rows = db.execute(
                f"SELECT * FROM papers WHERE openalex_id IN ({placeholders}) "
                f"AND COALESCE(status, '') != 'removed' AND {standalone_paper_sql('papers')}",
                openalex_ids,
            ).fetchall()
            for row in rows:
                oa = str(row["openalex_id"] or "").strip()
                if oa:
                    out[oa] = row
        except sqlite3.OperationalError as exc:
            logger.debug("local_index W-id lookup failed: %s", exc)
    if dois:
        normalized = [d.lower() for d in dois if d]
        placeholders = ",".join("?" for _ in normalized)
        try:
            rows = db.execute(
                f"SELECT * FROM papers WHERE LOWER(doi) IN ({placeholders}) "
                f"AND COALESCE(status, '') != 'removed' AND {standalone_paper_sql('papers')}",
                normalized,
            ).fetchall()
            for row in rows:
                d = str(row["doi"] or "").strip().lower()
                if d:
                    out.setdefault(f"doi:{d}", row)
        except sqlite3.OperationalError as exc:
            logger.debug("local_index DOI lookup failed: %s", exc)
    return out


def _anchor_openalex_id(anchor: sqlite3.Row) -> str | None:
    """Return the bare ``Wxxx`` OpenAlex id of an anchor row, or None."""
    raw = str(anchor["openalex_id"] or "").strip() if "openalex_id" in anchor.keys() else ""
    if not raw:
        return None
    bare = raw.rstrip("/").split("/")[-1]
    return bare if bare and bare[0] in ("W", "w") else None


def _network_anchor(db: sqlite3.Connection, paper_id: str) -> tuple[str, str | None]:
    """The standalone root of ``paper_id`` and its bare OpenAlex W-id (404 if unknown)."""
    root_id = resolve_action_paper_id(db, paper_id)
    anchor = db.execute(
        "SELECT id, openalex_id, doi FROM papers WHERE id = ?",
        (root_id,),
    ).fetchone()
    if anchor is None:
        raise HTTPException(status_code=404, detail="Paper not found")
    return str(root_id), _anchor_openalex_id(anchor)


def _network_works_response(
    db: sqlite3.Connection, paper_id: str, direction: str, limit: int
) -> dict:
    """THE read behind both network tabs: the stored OpenAlex list, decorated.

    Pure read of ``paper_network_cache`` — no provider call, no write. The
    ``status`` field says what the tab is looking at: ``fresh``, ``stale``
    (served, a refresh is due), ``missing`` (nothing fetched yet) or
    ``no_openalex_id`` (no remote graph to fetch). The tab asks
    ``POST /papers/{id}/network-refresh`` for the fetch and waits on that job.
    """
    bounded = max(1, min(int(limit or 30), _NETWORK_FETCH_LIMIT))
    root_id, seed_oa = _network_anchor(db, paper_id)
    envelope = {
        "direction": direction,
        "source_paper_id": root_id,
        "works": [],
        "remote_count": 0,
        "in_library_count": 0,
        "fetched_at": None,
    }
    if not seed_oa:
        return {**envelope, "status": "no_openalex_id"}

    state, payload, fetched_at = _network_cache_read(db, root_id, direction)
    oa_works = list((payload or {}).get("oa_works") or [])
    oa_ids = [
        (w.get("id") or "").rstrip("/").split("/")[-1]
        for w in oa_works
        if w.get("id")
    ]
    oa_ids = [oid for oid in oa_ids if oid.startswith("W")]
    dois = [d for d in (normalize_doi(w.get("doi")) for w in oa_works) if d]
    local_index = _build_local_index(db, openalex_ids=oa_ids, dois=dois)
    works = [
        _openalex_work_to_related_work(w, local_index=local_index)
        for w in oa_works
    ]
    return {
        **envelope,
        "status": state,
        "fetched_at": fetched_at,
        "works": works[:bounded],
        "remote_count": len(oa_works),
        "in_library_count": sum(1 for w in works if w.get("in_library")),
    }


@router.get(
    "/{paper_id}/prior-works",
    summary="Papers referenced by this paper (stored OpenAlex graph, pure read)",
)
def list_prior_works(
    paper_id: str,
    limit: int = 30,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Every paper this paper references, as last fetched from OpenAlex.

    Pure read of ``paper_network_cache`` (key ``paper_id + 'prior'``); see
    :func:`_network_works_response` for the ``status`` contract. In-library
    matches carry ``in_library=true`` and their ``paper_id``.
    """
    return _network_works_response(db, paper_id, "prior", limit)


@router.get(
    "/{paper_id}/derivative-works",
    summary="Papers that cite this paper (stored OpenAlex graph, pure read)",
)
def list_derivative_works(
    paper_id: str,
    limit: int = 30,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Every paper that cites this paper (most-cited first), as last fetched.

    Pure read of ``paper_network_cache`` (key ``paper_id + 'derivative'``).
    """
    return _network_works_response(db, paper_id, "derivative", limit)


@router.post(
    "/{paper_id}/network-refresh",
    summary="Fetch a paper's references or citers from OpenAlex (background job)",
    description=(
        "One route for both network tabs. `kind=prior` fetches the papers this "
        "one references, `kind=derivative` the papers that cite it. Answers "
        "`{job_id: null, status: 'fresh'}` when the stored list is within its "
        "24 h TTL (pass `force=true` to fetch anyway); otherwise queues one "
        "Activity job that fetches outside any write transaction and stores "
        "the list in a short write unit, and returns its envelope. 409 when "
        "the paper has no OpenAlex id (nothing to fetch)."
    ),
)
def refresh_paper_network(
    paper_id: str,
    kind: Literal["prior", "derivative"] = Query(...),
    force: bool = Query(False),
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    from alma.api.scheduler import activity_envelope
    from alma.core.job_envelope import schedule_with_envelope

    root_id, seed_oa = _network_anchor(db, paper_id)
    if not seed_oa:
        raise HTTPException(status_code=409, detail="This paper has no OpenAlex id, so there is no graph to fetch.")
    state, _payload, _fetched = _network_cache_read(db, root_id, kind)
    if state == "fresh" and not force:
        return {"job_id": None, "status": "fresh"}

    operation_key = f"papers.network_refresh:{kind}:{root_id}"
    what = "references" if kind == "prior" else "citing papers"
    queued_message = f"Fetching {what} from OpenAlex"
    job_id = schedule_with_envelope(
        operation_key=operation_key,
        job_id_prefix="paper_network",
        trigger_source="user",
        queued_message=queued_message,
        runner_factory=lambda jid: (lambda: _run_network_refresh(jid, root_id, seed_oa, kind)),
        log_message=f"Queued: {queued_message} for {seed_oa}",
    )
    if not job_id:
        raise HTTPException(status_code=500, detail="Could not queue the OpenAlex fetch")
    return activity_envelope(job_id, status="queued", operation_key=operation_key, message=queued_message)


def _run_network_refresh(job_id: str, root_id: str, seed_oa: str, kind: str) -> dict:
    """The network-tab job: fetch from OpenAlex, then one short cache write."""
    from alma.api.deps import open_db_connection
    from alma.api.scheduler import add_job_log
    from alma.openalex.client import (
        fetch_citing_works_for_openalex_id,
        fetch_referenced_works_for_openalex_id,
    )

    fetch = fetch_referenced_works_for_openalex_id if kind == "prior" else fetch_citing_works_for_openalex_id
    oa_works = fetch(seed_oa, limit=_NETWORK_FETCH_LIMIT)
    conn = open_db_connection()
    try:
        _network_cache_write(conn, root_id, kind, {"oa_works": oa_works})
    finally:
        conn.close()
    what = "references" if kind == "prior" else "citing papers"
    # A provider failure raises SourceRequestError from the fetch above, so the
    # job fails in Activity and the cache keeps its last answer; [] here means
    # OpenAlex answered that the paper has no such edges.
    add_job_log(job_id, f"Stored {len(oa_works)} {what} for {seed_oa}", step="stored",
                data={"kind": kind, "works": len(oa_works)})
    return {"paper_id": root_id, "kind": kind, "works": len(oa_works),
            "message": f"Fetched {len(oa_works)} {what} from OpenAlex"}


@router.delete(
    "/{paper_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Remove a paper",
    description=(
        "Soft-remove a paper (D3): status becomes `removed` and a negative signal is "
        "recorded. The row stays, and the action can be undone."
    ),
)
def delete_publication(
    paper_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Soft-remove a paper: the row stays with `status='removed'` (D3).

    Args:
        paper_id: UUID of the paper

    Raises:
        HTTPException: If paper is not found

    Example:
        ```bash
        curl -X DELETE "http://localhost:8000/api/v1/papers/550e8400-e29b-41d4-a716-446655440000"
        ```
    """
    try:
        root_id = resolve_action_paper_id(db, paper_id)
        if not root_id:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Paper not found",
            )
        # Check if paper exists
        cursor = db.execute(
            "SELECT id, title FROM papers WHERE id = ?",
            (root_id,)
        )
        paper = cursor.fetchone()

        if not paper:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Paper not found"
            )

        run_write_unit(
            db,
            lambda: library_app.soft_remove_from_library(db, str(root_id)),
            label="paper_delete",
        )
        _log_paper_action(
            db,
            "remove",
            f"Removed “{paper['title']}” from the Library",
            {"paper_id": root_id, "title": paper["title"]},
        )

        logger.info("Soft-removed paper: %s (ID: %s)", paper["title"], root_id)

    except HTTPException:
        raise
    except Exception as e:
        raise_internal("Failed to delete paper", e)


# -- Preprint ↔ journal dedup -------------------------------------------------
