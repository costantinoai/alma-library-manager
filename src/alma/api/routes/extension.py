"""Browser-extension connector endpoints.

A Firefox/Chrome connector (see the repo's ``extension/`` directory) lets
the user save the paper open in their browser straight into ALMa,
mirroring the Zotero connector. The connector scrapes citation metadata
from the page — DOI plus Highwire (``citation_*``), Dublin Core
(``dc.*`` / ``DC.*``), PRISM (``prism.*``) and Open Graph (``og:*``)
meta tags — and POSTs it here.

Design intent: this surface is a **thin** connector entry point. All
save / dedup / rating logic is delegated to the canonical
``alma.application.openalex_manual.save_online_search_result`` — the same
helper the Find-&-Add surface uses — stamped with
``added_from='browser_extension'``. DOI → OpenAlex resolution is the
primary path (best metadata); the scraped ``candidate`` metadata is the
fallback the helper uses when the page has no DOI (e.g. some preprints).

The only connector-specific choices layered on top of the shared helper
are:

* **action** ∈ ``{add, like, love}`` → the shared ``3/4/5`` star ratings.
  ``dislike`` is intentionally not offered — you don't open a paper in
  your browser in order to dislike it.
* **destination** ∈ ``{library, reading_list}`` → maps to the D2 reading
  axis. ``reading_list`` lands the paper on the reading list
  (``reading_status='reading'`` — note D2 has no separate ``queued``
  step); ``library`` leaves it untriaged in the library.

The routes: ``GET /ping`` and ``GET /collections`` only read; ``POST
/lookup`` reads the local corpus and may ask OpenAlex for a title;
``POST /save`` and ``POST /undo`` are the two that write.
"""

import hashlib
import logging
import os
import sqlite3

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from alma.api.deps import get_current_user, get_db
from alma.api.helpers import raise_internal
from alma.config import get_db_path, get_env_profile
from alma.core.db_write import run_write_unit
from alma.core.fetch_outcome import SourceRequestError
from alma.core.network_policy import ExternalAccessError
from alma.core.operations.activity import record_foreground_action
from alma.core.paper_groups import resolve_paper_root_id
from alma.core.time import utcnow
from alma.core.utils import resolve_existing_paper_id

logger = logging.getLogger(__name__)

router = APIRouter()

# Bumped when the request/response contract changes in a way that an
# already-installed connector would need to know about. The connector
# reads this from /ping to detect an ALMa build it can't talk to.
# 2: Like and Love rate only; the popup says so and sends `contract`.
CONNECTOR_API_VERSION = 2

_VALID_ACTIONS = {"add", "like", "love"}
_VALID_DESTINATIONS = {"library", "reading_list"}

# destination → D2 reading-axis value forwarded to add_to_library.
# 'reading' = on the reading list; None = untriaged library row.
_DESTINATION_READING_STATUS = {
    "library": None,
    "reading_list": "reading",
}


class ExtensionSaveRequest(BaseModel):
    """A single paper scraped from the page the user has open.

    At least one resolvable identifier is required (``doi`` /
    ``openalex_id`` / ``title``). The remaining scraped fields are passed
    through as the ``candidate`` fallback so a DOI-less page (some
    preprints, working papers) still saves with the metadata we could
    read off the page.
    """

    action: str = Field(
        "add", description="add saves at 3 stars | like, love rate 4/5 stars and save nothing"
    )
    contract: int = Field(
        1, description="The connector's save contract. A build older than 2 sends none."
    )
    destination: str = Field(
        "library",
        description="library (untriaged) | reading_list (reading_status='reading')",
    )
    # Identifiers / resolution inputs (DOI preferred — OpenAlex enriches it).
    doi: str | None = None
    openalex_id: str | None = None
    title: str | None = None
    # Scraped metadata — used to build the candidate fallback + as the
    # page link when there's no DOI.
    url: str | None = None
    authors: str | None = None
    year: int | None = None
    journal: str | None = None
    abstract: str | None = None
    # Optional collection filing (additive, contract-compatible): an existing
    # collection's id, OR a name to find-or-create. Membership is written
    # inside the same atomic write unit as the save.
    collection_id: str | None = None
    collection_name: str | None = None


@router.get(
    "/ping",
    summary="Connector handshake / health check",
    description=(
        "Lets the browser connector confirm it is talking to an ALMa "
        "build that exposes this endpoint and that the save contract is "
        "compatible. Pure read."
    ),
)
def ping(_user: dict = Depends(get_current_user)):
    # Lazy import to avoid a circular import at module load (app.py
    # imports this router while it is still initializing).
    from alma.api import app as app_module

    api_version = app_module.API_VERSION
    return {
        "ok": True,
        "service": "alma",
        "alma_version": api_version,
        "connector_version": CONNECTOR_API_VERSION,
        # Stable identity of THIS ALMa instance so the connector can be sure
        # an offline-queued capture is delivered to the database it was meant
        # for (dev / bare-metal / docker may each be reachable at different
        # times on the same localhost port). Deterministic + read-only — no
        # write on this GET.
        "instance": _instance_identity(),
    }


def _instance_identity() -> dict:
    """`{profile, db_fingerprint}` — which ALMa DB is behind this server.

    ``profile`` is ``prod``/``dev`` (the ``ALMA_ENV`` namespace);
    ``db_fingerprint`` is a short hash of the resolved DB path. Together they
    distinguish dev (``alma-dev`` profile), bare-metal prod, and docker
    (different container path) with no persisted state and no DB write — so
    it's safe to compute on a pure-read ``/ping``.
    """
    profile = get_env_profile()
    real = os.path.realpath(str(get_db_path()))
    fingerprint = hashlib.sha256(real.encode("utf-8")).hexdigest()[:12]
    return {"profile": profile, "db_fingerprint": fingerprint}


@router.get(
    "/collections",
    summary="List collections for the connector's picker (read-only)",
    description=(
        "Compact collection list (id / name / saved-paper count) so the "
        "popup can offer 'Add to collection' at save time. Pure read. "
        "Connectors detect an older ALMa without this endpoint by the 404 "
        "and say that this ALMa cannot file papers yet."
    ),
)
def list_collections_for_extension(
    db: sqlite3.Connection = Depends(get_db),
    _user: dict = Depends(get_current_user),
):
    from alma.application import library as library_app

    rows = library_app.list_collections(db)
    return {
        "collections": [
            {
                "id": str(r["id"]),
                "name": r["name"],
                "item_count": int(r.get("item_count") or 0),
            }
            for r in rows
        ]
    }


def _requested_action(req: ExtensionSaveRequest) -> str:
    """Return the request's action, or refuse one this ALMa cannot honour.

    Refused with 400: an action other than add, like or love, and a Like or
    Love from a connector built before the current save contract. Such a
    connector can only report "Saved to Library", so its Like is refused with
    the truth rather than done and misreported.
    """
    action = (req.action or "add").strip().lower()
    if action not in _VALID_ACTIONS:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid action {action!r}. Must be one of: {sorted(_VALID_ACTIONS)}",
        )
    if action != "add" and req.contract < CONNECTOR_API_VERSION:
        raise HTTPException(
            status_code=400,
            detail=(
                "Nothing was changed. This connector is out of date: in ALMa, Like and Love "
                "no longer save. Choose Add to save, or update the connector."
            ),
        )
    return action


def _requested_destination(req: ExtensionSaveRequest) -> str:
    """Return the request's destination (library or reading_list), or refuse it with 400."""
    destination = (req.destination or "library").strip().lower()
    if destination not in _VALID_DESTINATIONS:
        raise HTTPException(
            status_code=400,
            detail=(
                f"Invalid destination {destination!r}. "
                f"Must be one of: {sorted(_VALID_DESTINATIONS)}"
            ),
        )
    return destination


def _requested_collection(db: sqlite3.Connection, req: ExtensionSaveRequest) -> tuple[str, str]:
    """Return ``(collection_id, collection_name)`` of the optional filing.

    At most one of the two is set; each is ``""`` when not given. An id must
    point at an existing collection: a stale picker fails loudly with 400
    instead of saving the paper while silently dropping the filing. A name is
    found or created by the save itself.
    """
    collection_id = (req.collection_id or "").strip()
    collection_name = (req.collection_name or "").strip()
    if collection_id and collection_name:
        raise HTTPException(
            status_code=400,
            detail="Pass collection_id OR collection_name, not both",
        )
    if (
        collection_id
        and not db.execute("SELECT id FROM collections WHERE id = ?", (collection_id,)).fetchone()
    ):
        raise HTTPException(
            status_code=400,
            detail="Collection not found — refresh the popup and pick again",
        )
    return collection_id, collection_name


def _collection_id_named(db: sqlite3.Connection, name: str) -> str | None:
    """Return the id of the collection with this exact name, or None (names are unique)."""
    row = db.execute("SELECT id FROM collections WHERE name = ?", (name,)).fetchone()
    return str(row["id"]) if row else None


def _state_before_save(
    db: sqlite3.Connection, req: ExtensionSaveRequest
) -> tuple[str | None, dict | None]:
    """Return ``(paper_id, prior)`` for the paper a save is about to touch.

    ``paper_id`` is the paper ALMa already holds for the request's identifiers
    (a merged preprint answers for the paper it became), or None for a paper
    it has never seen. ``prior`` is that paper's status, rating, reading status
    and provenance as they are now: Undo writes them back. Reads only. A
    failed read raises: read as "new paper", Undo would strip an existing
    paper of its place in the Library.
    """
    existing_id = resolve_existing_paper_id(
        db,
        openalex_id=req.openalex_id,
        doi=req.doi,
        title=req.title,
        year=req.year,
    )
    if not existing_id:
        return None, None
    existing_id = resolve_paper_root_id(db, existing_id, strict=False)
    row = db.execute(
        "SELECT status, rating, reading_status, added_from, added_at FROM papers WHERE id = ?",
        (existing_id,),
    ).fetchone()
    return existing_id, (dict(row) if row else None)


def _is_filed_in(db: sqlite3.Connection, paper_id: str, collection_id: str) -> bool:
    """Return whether the paper is a member of the collection."""
    return bool(
        db.execute(
            "SELECT 1 FROM collection_items WHERE collection_id = ? AND paper_id = ?",
            (collection_id, paper_id),
        ).fetchone()
    )


def _page_candidate(req: ExtensionSaveRequest) -> dict:
    """Return what the page said about the paper, in the feed-candidate shape.

    The save helper falls back on it (title, authors, year, journal, abstract,
    url, doi) only when OpenAlex cannot resolve the paper.
    """
    return {
        "title": req.title,
        "authors": req.authors,
        "year": req.year,
        "journal": req.journal,
        "abstract": req.abstract,
        "url": req.url,
        "doi": req.doi,
        "openalex_id": req.openalex_id,
        "source_api": "browser_extension",
    }


@router.post(
    "/save",
    status_code=201,
    summary="Save the paper open in the browser into ALMa",
    description=(
        "Resolves the scraped paper (DOI → OpenAlex preferred, scraped "
        "metadata as fallback) and applies the shared add/like/love → "
        "3/4/5 contract via the canonical save helper, stamped "
        "`added_from='browser_extension'`. `destination='reading_list'` "
        "additionally lands the paper on the reading list."
    ),
)
def save_from_extension(
    req: ExtensionSaveRequest,
    db: sqlite3.Connection = Depends(get_db),
    _user: dict = Depends(get_current_user),
):
    from alma.application.openalex_manual import save_online_search_result

    # Refuse what cannot be honoured before anything is read or written. The
    # order decides which problem a request with several of them is told.
    action = _requested_action(req)
    destination = _requested_destination(req)
    # Require at least one resolvable identifier so we don't create an
    # empty row from a non-article page.
    if not any(str(v or "").strip() for v in (req.doi, req.openalex_id, req.title)):
        raise HTTPException(
            status_code=400,
            detail="One of doi / openalex_id / title is required",
        )
    collection_id, collection_name = _requested_collection(db, req)

    # What Undo needs, read before the save changes it: the paper's state, and
    # whether it was already in the target collection (Undo removes only the
    # membership THIS save creates). A collection that a name will create
    # does not exist yet, so the paper cannot be in it.
    existing_id, prior = _state_before_save(db, req)
    target_collection = collection_id or (
        _collection_id_named(db, collection_name) if collection_name else None
    )
    was_filed = bool(
        existing_id and target_collection and _is_filed_in(db, existing_id, target_collection)
    )

    try:
        row = save_online_search_result(
            db,
            openalex_id=req.openalex_id,
            doi=req.doi,
            link=req.url,
            title=req.title,
            candidate=_page_candidate(req),
            action=action,
            added_from="browser_extension",
            default_reading_status=_DESTINATION_READING_STATUS[destination],
            # An explicit connector save is a strong user signal — its
            # provenance should win even over a row first seen via feed
            # (and over the 'feed' stamp the candidate-fallback upsert
            # applies to brand-new rows). Same rationale as D4 imports.
            override_added_from=True,
            collection_ids=[collection_id] if collection_id else None,
            collection_name=collection_name or None,
        )
    except ValueError as exc:
        # Could not resolve the paper from any input.
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except Exception as exc:
        # A provider that failed, the network switch, a busy database and a
        # refusal the helper already chose each keep their own answer; only a
        # real fault becomes a logged 500.
        raise_internal("The browser save failed inside ALMa", exc)

    # The membership this save created, for the undo token. Only Add files a
    # paper, and a membership that existed before must survive an Undo.
    collections_added: list[str] = []
    if action == "add" and (collection_id or collection_name) and not was_filed:
        filed_in = collection_id or _collection_id_named(db, collection_name)
        if filed_in:
            collections_added = [filed_in]

    # One Activity row records the action, written after the save's own units.
    # Add saves; Like and Love only rate, so the row does not call them a save.
    verb = "Saved" if action == "add" else "Rated"
    record_foreground_action(
        db,
        operation_key="library.extension.save",
        message=f"{verb} “{row.get('title') or row.get('id')}” from the browser ({action})",
        result={
            "paper_id": row.get("id"),
            "action": action,
            "destination": destination,
            "rating": row.get("rating"),
            "collections_added": collections_added,
        },
    )
    return {
        "paper_id": row.get("id"),
        "action": row.get("action"),
        "rating": row.get("rating"),
        "status": row.get("status"),
        "reading_status": row.get("reading_status"),
        "destination": destination,
        "match_source": row.get("match_source"),
        # The OpenAlex failure the page's own metadata covered, or None.
        "openalex_error": row.get("openalex_error"),
        "added_from": row.get("added_from"),
        "title": row.get("title"),
        # Token the connector echoes back to /undo to reverse this save.
        "undo": {
            "paper_id": row.get("id"),
            "action": action,
            "prior": prior,
            "collections_added": collections_added,
        },
    }


class ExtensionLookupRequest(BaseModel):
    """Identify a paper to check membership + (optionally) resolve metadata."""

    doi: str | None = None
    openalex_id: str | None = None
    title: str | None = None
    year: int | None = None
    # When True and the paper isn't in the local corpus (or has no title),
    # resolve display metadata from OpenAlex so the popup can show the real
    # title before the user saves. Off by default to keep the call local
    # and fast when the page already gave us a title.
    resolve: bool = False


def _resolve_preview(req: ExtensionLookupRequest) -> dict | None:
    """Upstream metadata resolve for the popup preview (None = no such work).

    Interactive exception: it stays in the
    request. No catch-all here: a provider failure reaches the app's handlers
    (SourceRequestError -> 502 naming the provider, network off -> 409), so the
    popup is not told "not found" when the answer was "OpenAlex is down". The
    popup already treats a non-200 lookup as "no preview". For a paper that is
    already local, `/lookup` catches the failure itself and returns the local
    answer with `preview_error`.
    """
    from alma.application.openalex_manual import resolve_work_metadata

    return resolve_work_metadata(openalex_id=req.openalex_id, doi=req.doi, title=req.title)


def _collections_holding(db: sqlite3.Connection, paper_id: str) -> list[dict]:
    """Return the collections a paper is filed in, as ``{id, name}`` sorted by name."""
    rows = db.execute(
        "SELECT c.id AS id, c.name AS name FROM collection_items ci "
        "JOIN collections c ON c.id = ci.collection_id "
        "WHERE ci.paper_id = ? ORDER BY c.name",
        (paper_id,),
    ).fetchall()
    return [{"id": str(c["id"]), "name": c["name"]} for c in rows]


def _local_answer(db: sqlite3.Connection, paper_id: str) -> dict | None:
    """Return what ALMa holds about a paper, in the shape the popup reads.

    Membership (``in_library``, ``reading_status``), the rating, the display
    metadata and the collections the paper is already filed in, which the
    popup marks in its picker. None when the row no longer exists.
    """
    row = db.execute(
        "SELECT status, rating, reading_status, title, authors, year, journal "
        "FROM papers WHERE id = ?",
        (paper_id,),
    ).fetchone()
    if not row:
        return None
    status = str(row["status"] or "").strip().lower()
    return {
        "found": True,
        "paper_id": paper_id,
        "status": status,
        "in_library": status == "library",
        "reading_status": row["reading_status"],
        "rating": row["rating"],
        "title": row["title"] or "",
        "authors": row["authors"] or "",
        "year": row["year"],
        "journal": row["journal"] or "",
        "collections": _collections_holding(db, paper_id),
    }


@router.post(
    "/lookup",
    summary="Check membership + resolve a paper's metadata (read-only)",
    description=(
        "Resolves the scraped identifiers against the local corpus and "
        "reports membership ('already in Library / Reading list'). Returns "
        "the title/authors/year/journal from the local row when present; "
        "with `resolve=true` it also fetches them from OpenAlex when the "
        "paper isn't local yet (so a PDF's title can be shown before "
        "saving). Pure read — never writes."
    ),
)
def lookup_from_extension(
    req: ExtensionLookupRequest,
    db: sqlite3.Connection = Depends(get_db),
    _user: dict = Depends(get_current_user),
):
    if not any(str(v or "").strip() for v in (req.doi, req.openalex_id, req.title)):
        return {"found": False}

    paper_id = resolve_existing_paper_id(
        db,
        openalex_id=req.openalex_id,
        doi=req.doi,
        title=req.title,
        year=req.year,
    )
    if paper_id:
        # A merged preprint answers for the paper it became.
        paper_id = resolve_paper_root_id(db, paper_id, strict=False)
        out = _local_answer(db, paper_id)
        if out:
            # Local row exists but has no title yet — try upstream if asked.
            # The local answer (membership, rating, collections) stands on its
            # own: a provider failure only costs the title preview, so it is
            # reported in `preview_error` and logged, not turned into a 502.
            if req.resolve and not str(out["title"]).strip():
                try:
                    meta = _resolve_preview(req)
                except (SourceRequestError, ExternalAccessError) as exc:
                    logger.warning(
                        "Extension lookup: title preview for local paper %s failed: %s",
                        paper_id,
                        exc,
                    )
                    out["preview_error"] = str(exc)
                    meta = None
                if meta:
                    for k in ("title", "authors", "year", "journal"):
                        if meta.get(k):
                            out[k] = meta[k]
            return out

    # Not in the local corpus. Resolve a preview from OpenAlex if asked.
    if req.resolve:
        meta = _resolve_preview(req)
        if meta:
            return {
                "found": False,
                "in_library": False,
                "title": meta.get("title") or "",
                "authors": meta.get("authors") or "",
                "year": meta.get("year"),
                "journal": meta.get("journal") or "",
                "doi": meta.get("doi") or "",
                "openalex_id": meta.get("openalex_id") or "",
            }

    return {"found": False}


class ExtensionUndoRequest(BaseModel):
    """Reverse a connector save using the token returned by /save."""

    paper_id: str
    # What is being undone: add saved the paper, like and love only rated it.
    action: str = "add"
    # The paper's column values before the save, or null if the save created
    # the row (then Undo reverts it to a bare tracked row, out of Library).
    prior: dict | None = None
    # Collection memberships the save created (and only those) — Undo removes
    # them; memberships that predate the save are left alone.
    collections_added: list[str] | None = None


def _remove_memberships(db: sqlite3.Connection, paper_id: str, collection_ids: list[str]) -> int:
    """Take the paper out of the given collections; return how many it was in.

    These are the memberships the undone save created, and only those:
    memberships that predate the save are not in the list, and the collection
    rows themselves are never deleted.
    """
    removed = 0
    for collection_id in collection_ids:
        collection_id = str(collection_id or "").strip()
        if collection_id:
            removed += db.execute(
                "DELETE FROM collection_items WHERE collection_id = ? AND paper_id = ?",
                (collection_id, paper_id),
            ).rowcount
    return removed


def _forget_browser_signal(db: sqlite3.Connection, paper_id: str) -> None:
    """Delete the feedback event the undone save wrote for this paper.

    It is the most recent ``paper_action`` event from the browser extension
    (the surface is stored in ``context_json``). Without this an undone save
    would keep teaching the recommender.
    """
    db.execute(
        """
        DELETE FROM feedback_events
        WHERE id = (
            SELECT id FROM feedback_events
            WHERE entity_type = 'publication' AND entity_id = ?
              AND event_type = 'paper_action'
              AND context_json LIKE '%browser_extension%'
            ORDER BY created_at DESC, rowid DESC
            LIMIT 1
        )
        """,
        (paper_id,),
    )


def _restore_paper_state(
    db: sqlite3.Connection, paper_id: str, prior: dict | None, now: str
) -> None:
    """Put the paper's lifecycle columns back to what they were before the save.

    ``prior`` is the state the save captured. None means the save created the
    row: it becomes a bare tracked row, out of the Library, and is never
    hard-deleted (D3).
    """
    if prior:
        db.execute(
            """
            UPDATE papers
            SET status = ?, rating = ?, reading_status = ?,
                added_from = ?, added_at = ?, updated_at = ?
            WHERE id = ?
            """,
            (
                prior.get("status"),
                prior.get("rating"),
                prior.get("reading_status"),
                prior.get("added_from"),
                prior.get("added_at"),
                now,
                paper_id,
            ),
        )
    else:
        db.execute(
            """
            UPDATE papers
            SET status = 'tracked', rating = 0, reading_status = NULL,
                added_from = NULL, added_at = NULL, updated_at = ?
            WHERE id = ?
            """,
            (now, paper_id),
        )


@router.post(
    "/undo",
    summary="Reverse a connector save",
    description=(
        "Restores the paper to the state captured before the save (or, for "
        "a row the save created, reverts it to a tracked, non-Library row) "
        "and removes the positive feedback signal the save recorded. Never "
        "hard-deletes (D3)."
    ),
)
def undo_from_extension(
    req: ExtensionUndoRequest,
    db: sqlite3.Connection = Depends(get_db),
    _user: dict = Depends(get_current_user),
):
    paper_id = (req.paper_id or "").strip()
    if not paper_id:
        raise HTTPException(status_code=400, detail="paper_id is required")
    if not db.execute("SELECT id FROM papers WHERE id = ?", (paper_id,)).fetchone():
        raise HTTPException(status_code=404, detail="Paper not found")

    now = utcnow().isoformat()
    prior = req.prior or None
    # What the undo amounts to, for the answer and the Activity row. A paper
    # that existed goes back to its earlier state. A row the action created
    # becomes a bare tracked row: it leaves the Library after an Add, and only
    # loses its stars after a Like or Love, which never put it there.
    rated_only = req.action in ("like", "love")
    if prior:
        result = "restored"
        outcome = "restored the paper's earlier state"
    elif rated_only:
        result = "rating_removed"
        outcome = "the paper is unrated again"
    else:
        result = "removed_from_library"
        outcome = "the paper left the Library"

    def _persist() -> int:
        # The three effects of the save are reversed in one write unit: its
        # collection memberships, its feedback signal and the paper's state.
        # Returns the number of memberships removed, for the Activity row.
        removed = _remove_memberships(db, paper_id, req.collections_added or [])
        _forget_browser_signal(db, paper_id)
        _restore_paper_state(db, paper_id, prior, now)
        return removed

    collections_removed = run_write_unit(db, _persist, label="extension_undo_save")
    # One Activity row records the undo, written after its own unit.
    record_foreground_action(
        db,
        operation_key="library.extension.undo",
        message=f"Undid a browser {'rating' if rated_only else 'save'}: {outcome}",
        result={"paper_id": paper_id, "result": result, "collections_removed": collections_removed},
    )
    return {"ok": True, "paper_id": paper_id, "result": result}
