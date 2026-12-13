"""Onboarding routes — thin orchestrators over existing use-cases.

The first-run flow is almost entirely a guided UI over machinery that already
exists (follow + backfill, author suggestions, keyword monitors, library lens,
lens refresh, paper triage). This router owns only the small pieces with no
home elsewhere:

- onboarding *state*: `user.name`, and the routes over walkthrough state, whose
  one owner is `alma.application.walkthroughs` (first-run wizard, page tours and
  new-feature walkthroughs, all stored in `discovery_settings`);
- the "you at the centre" owner-ingest (resolve identity → follow → mark owner
  → schedule the historical backfill → promote the owner's papers to Library).

Paper triage during onboarding is NOT here: the "react to the papers we just
fetched" and "triage your first batch" steps post to the one canonical route,
``POST /papers/{paper_id}/action`` with ``surface='onboarding'`` (or
``'discovery'`` for lens recommendations, which must settle their own row). The
old ``/onboarding/paper-feedback`` duplicate was deleted with the rest of the
per-surface action routes — see ``alma.application.paper_actions``.

Everything else (keys, follows, monitors, lenses, recommendations) is driven by
the frontend against the existing endpoints — see ``tasks/02_ONBOARDING.md``.
"""

import logging
import sqlite3
from dataclasses import asdict
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from alma.api.deps import get_current_user, get_db
from alma.api.helpers import raise_internal
from alma.application import library as library_app
from alma.application import walkthroughs
from alma.application.followed_authors import (
    apply_follow_state,
    queue_follow_ons,
    resolve_canonical_author_id,
)
from alma.core.db_write import run_write_unit
from alma.core.operations.activity import record_foreground_action
from alma.core.settings_helpers import delete_discovery_settings, upsert_discovery_setting
from alma.core.sql_helpers import is_missing_table, standalone_paper_sql
from alma.core.utils import normalize_openalex_id, normalize_orcid
from alma.openalex.client import fetch_author_record

logger = logging.getLogger(__name__)

router = APIRouter(
    prefix="/onboarding",
    tags=["onboarding"],
    dependencies=[Depends(get_current_user)],
    responses={401: {"description": "Unauthorized"}},
)

_USER_NAME_KEY = "user.name"


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def _get_kv(db: sqlite3.Connection, key: str) -> str | None:
    """Read one raw ``discovery_settings`` value (no default-merge).

    ``read_discovery_settings`` merges discovery defaults over the row set, so
    it is the wrong reader for ``onboarding.*`` / ``user.*`` keys. A direct
    SELECT is the contract here.
    """
    try:
        row = db.execute(
            "SELECT value FROM discovery_settings WHERE key = ?", (key,)
        ).fetchone()
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
        return None
    if not row:
        return None
    value = row["value"] if isinstance(row, sqlite3.Row) else row[0]
    return None if value is None else str(value)


def _count(db: sqlite3.Connection, sql: str) -> int:
    """One COUNT query; a table not created yet counts 0, any other error raises."""
    try:
        return int(db.execute(sql).fetchone()[0])
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
        return 0


# --------------------------------------------------------------------------- #
# Models
# --------------------------------------------------------------------------- #
class OnboardingStatusResponse(BaseModel):
    completed: bool
    has_owner: bool
    library_count: int
    followed_count: int
    user_name: str | None = None


class WalkthroughStateResponse(BaseModel):
    """One walkthrough. `pending` is the only field the UI decides on."""

    id: str
    current_version: int
    pending: bool
    outcome: str | None = None
    recorded_version: int | None = None
    at: str | None = None
    source: str | None = None


class WalkthroughListResponse(BaseModel):
    walkthroughs: list[WalkthroughStateResponse]


class WalkthroughOutcomeRequest(BaseModel):
    outcome: Literal["done", "skipped"]


class WalkthroughImportRequest(BaseModel):
    ids: list[str] = Field(max_length=100)


class WalkthroughImportResponse(BaseModel):
    imported: list[str]
    ignored: list[str]


class ProfileRequest(BaseModel):
    name: str = Field(max_length=120)


class OwnerIdentity(BaseModel):
    author_id: str
    name: str | None = None
    openalex_id: str | None = None
    orcid: str | None = None


class UserProfileResponse(BaseModel):
    """Who ALMa thinks you are — the greeting name, and the author row you
    claimed as yourself. Read by Settings so the identity set during onboarding
    stops being write-once."""

    name: str | None = None
    owner: OwnerIdentity | None = None


class ResolveOwnerRequest(BaseModel):
    orcid: str | None = None
    openalex_id: str | None = None


class OwnerProfileResponse(BaseModel):
    openalex_id: str
    name: str | None = None
    institution: str | None = None
    works_count: int = 0
    cited_by_count: int = 0
    orcid: str | None = None


class IngestOwnerRequest(BaseModel):
    openalex_id: str = Field(min_length=1)
    name: str | None = None


class IngestOwnerResponse(BaseModel):
    author_id: str
    openalex_id: str
    job_id: str | None = None


class PromoteOwnerResponse(BaseModel):
    promoted: int


# --------------------------------------------------------------------------- #
# State
# --------------------------------------------------------------------------- #
@router.get("/status", response_model=OnboardingStatusResponse)
def get_onboarding_status(
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """First-run state + the counts the gate and step copy read."""
    return OnboardingStatusResponse(
        completed=not walkthroughs.get_walkthrough(db, walkthroughs.WELCOME_ID).pending,
        has_owner=_count(db, "SELECT COUNT(*) FROM followed_authors WHERE is_owner = 1") > 0,
        library_count=_count(
            db,
            f"SELECT COUNT(*) FROM papers WHERE status = 'library' AND {standalone_paper_sql('papers')}",
        ),
        followed_count=_count(db, "SELECT COUNT(*) FROM followed_authors"),
        user_name=_get_kv(db, _USER_NAME_KEY),
    )


@router.post("/profile", status_code=204)
def set_onboarding_profile(
    payload: ProfileRequest,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Store the user's display name; a blank name clears it (local, no external call)."""
    name = payload.name.strip()

    def _persist() -> None:
        if name:
            upsert_discovery_setting(db, _USER_NAME_KEY, name)
        else:
            delete_discovery_settings(db, _USER_NAME_KEY)

    run_write_unit(db, _persist, label="onboarding_profile")


@router.get("/user-profile", response_model=UserProfileResponse)
def get_user_profile(
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """The greeting name plus the claimed owner identity, for Settings.

    `/status` reports `has_owner` as a boolean because onboarding only needs to
    know whether to ask. Settings has to SHOW who you claimed and let you change
    it, which needs the row itself.
    """
    owner: OwnerIdentity | None = None
    try:
        row = db.execute(
            """
            SELECT fa.author_id AS author_id,
                   COALESCE(NULLIF(a.name, ''), fa.author_id) AS name,
                   a.openalex_id AS openalex_id,
                   a.orcid AS orcid
            FROM followed_authors fa
            LEFT JOIN authors a ON a.id = fa.author_id
            WHERE fa.is_owner = 1
            LIMIT 1
            """
        ).fetchone()
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
        row = None
    if row is not None:
        owner = OwnerIdentity(
            author_id=str(row["author_id"]),
            name=row["name"],
            openalex_id=row["openalex_id"],
            orcid=row["orcid"],
        )
    return UserProfileResponse(name=_get_kv(db, _USER_NAME_KEY), owner=owner)


@router.post("/clear-owner", status_code=204)
def clear_owner(
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Un-claim the "this is me" author WITHOUT unfollowing them.

    Two different statements: "I am not this person" and "I do not want their
    papers". Clearing the owner flag leaves the follow — and therefore the Feed
    monitor and everything already in the Library — exactly as it was. Use the
    Authors page to stop following.
    """
    run_write_unit(
        db,
        lambda: db.execute("UPDATE followed_authors SET is_owner = 0 WHERE is_owner = 1"),
        label="onboarding_clear_owner",
    )
    record_foreground_action(
        db,
        operation_key="onboarding.clear_owner",
        message="Cleared the owner author (the follow is kept)",
    )


@router.post("/complete", status_code=204)
def complete_onboarding(
    payload: WalkthroughOutcomeRequest | None = None,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Mark onboarding done so the gate stops showing, then start the
    MANDATORY convergence chain (audit 39 finding #4): the coordinator walks
    the maintenance registry's dependency order — identity → metadata →
    vectors → local embeddings → centroids → reference graph → cluster
    labels → topic normalization — until nothing actionable remains, so the
    fresh library ends healthy, not "queued". Its `auto:onboarding_complete`
    trigger is user-facing (never yields to the idle gate) and survives
    restarts via the orphan-resume path.

    `outcome` tells a finished wizard from a dismissed one; both close it and
    both start the chain, so the wizard has this one closing route."""
    outcome = payload.outcome if payload else "done"
    run_write_unit(
        db,
        lambda: walkthroughs.record_outcome(db, walkthroughs.WELCOME_ID, outcome),
        label="onboarding_complete",
    )

    # Post-commit: scheduling in-transaction self-deadlocks against the
    # scheduler's own connection (see ingest_owner).
    try:
        from alma.services.maintenance import schedule_onboarding_convergence

        job_id = schedule_onboarding_convergence()
        if job_id:
            logger.info("onboarding complete: convergence chain queued (job %s)", job_id)
    except Exception:
        # Completion itself must never fail on the kick — the durable
        # pending ledger + idle drain still converge the library later.
        logger.warning("onboarding-complete convergence kick failed", exc_info=True)


@router.post("/reset", status_code=204)
def reset_onboarding(
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Settings → Restart: ask for the wizard and every walkthrough again."""
    run_write_unit(
        db,
        lambda: walkthroughs.request_replay(db, list(walkthroughs.WALKTHROUGH_VERSIONS)),
        label="onboarding_reset",
    )


@router.get("/walkthroughs", response_model=WalkthroughListResponse)
def list_walkthrough_state(
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Every walkthrough's stored state. The UI shows an overlay only from this."""
    return WalkthroughListResponse(
        walkthroughs=[
            _state_response(db, walkthrough_id)
            for walkthrough_id in walkthroughs.WALKTHROUGH_VERSIONS
        ]
    )


@router.post("/walkthroughs/import", response_model=WalkthroughImportResponse)
def import_walkthrough_state(
    payload: WalkthroughImportRequest,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Take a browser's old page-tour flags, one way. Repeating it changes nothing."""
    imported, ignored = run_write_unit(
        db,
        lambda: walkthroughs.import_browser_verdicts(db, payload.ids),
        label="walkthrough_import",
    )
    return WalkthroughImportResponse(imported=imported, ignored=ignored)


def _state_response(db: sqlite3.Connection, walkthrough_id: str) -> WalkthroughStateResponse:
    return WalkthroughStateResponse(**asdict(walkthroughs.get_walkthrough(db, walkthrough_id)))


def _require_walkthrough(walkthrough_id: str) -> None:
    if not walkthroughs.is_known(walkthrough_id):
        raise HTTPException(status_code=404, detail=f"Unknown walkthrough: {walkthrough_id}")


@router.post("/walkthroughs/{walkthrough_id}/outcome", response_model=WalkthroughStateResponse)
def record_walkthrough_outcome(
    walkthrough_id: str,
    payload: WalkthroughOutcomeRequest,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Record that a walkthrough was finished or dismissed."""
    _require_walkthrough(walkthrough_id)
    if walkthrough_id == walkthroughs.WELCOME_ID:
        # Closing the wizard also starts the convergence chain.
        raise HTTPException(status_code=409, detail="Close the wizard with /onboarding/complete.")
    run_write_unit(
        db,
        lambda: walkthroughs.record_outcome(db, walkthrough_id, payload.outcome),
        label="walkthrough_outcome",
    )
    return _state_response(db, walkthrough_id)


@router.post("/walkthroughs/{walkthrough_id}/replay", response_model=WalkthroughStateResponse)
def replay_walkthrough(
    walkthrough_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Ask for one walkthrough again. It stays pending until it is closed."""
    _require_walkthrough(walkthrough_id)
    run_write_unit(
        db,
        lambda: walkthroughs.request_replay(db, [walkthrough_id]),
        label="walkthrough_replay",
    )
    return _state_response(db, walkthrough_id)


# --------------------------------------------------------------------------- #
# Owner identity (you, at the centre)
# --------------------------------------------------------------------------- #
@router.post("/resolve-owner", response_model=OwnerProfileResponse)
def resolve_owner_identity(
    payload: ResolveOwnerRequest,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Resolve an ORCID or OpenAlex id to a profile for the confirm card.

    Read-only — no follow, no write. The frontend shows the resolved name +
    affiliation + works count, then calls ``/ingest-owner`` on confirm.
    """
    raw_openalex = (payload.openalex_id or "").strip()
    raw_orcid = (payload.orcid or "").strip()

    # One lookup through the one author route: by OpenAlex id, or by ORCID
    # (which answers with the whole profile, so no second call). A failed
    # request raises and the app answers 502 naming OpenAlex.
    if raw_openalex:
        openalex_id = normalize_openalex_id(raw_openalex)
        if not openalex_id:
            raise HTTPException(status_code=404, detail="Could not resolve an author.")
        record = fetch_author_record(openalex_id)
        if record is None:
            raise HTTPException(status_code=404, detail=f"OpenAlex has no author {openalex_id}.")
    elif raw_orcid:
        record = fetch_author_record(raw_orcid, by="orcid")
        if record is None or not record.ids.get("openalex"):
            raise HTTPException(status_code=404, detail="No OpenAlex author found for that ORCID.")
        openalex_id = record.ids["openalex"]
    else:
        raise HTTPException(
            status_code=400, detail="Provide an ORCID or an OpenAlex id."
        )

    return OwnerProfileResponse(
        openalex_id=openalex_id,
        name=record.value("name"),
        institution=record.affiliation or None,
        works_count=int(record.value("works_count") or 0),
        cited_by_count=int(record.value("cited_by") or 0),
        orcid=record.ids.get("orcid") or normalize_orcid(raw_orcid) or None,
    )


@router.post("/ingest-owner", response_model=IngestOwnerResponse)
def ingest_owner(
    payload: IngestOwnerRequest,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Follow the user's own author profile + schedule the full backfill.

    Reuses the canonical follow path (``apply_follow_state`` +
    ``queue_follow_ons``) so all three follow
    tables and the deep-refresh job behave exactly as a normal follow — then
    marks the row as the single owner. The owner's papers are promoted to the
    Library by ``/promote-owner-papers`` once the backfill has landed them.
    """
    openalex_id = normalize_openalex_id(payload.openalex_id.strip())
    if not openalex_id:
        raise HTTPException(status_code=400, detail="Invalid OpenAlex id.")

    def _persist() -> tuple[str, bool]:
        # One atomic follow unit (writer gate + BEGIN IMMEDIATE + retry),
        # mirroring follow_author: resolve/create the author, apply follow
        # state, and stamp the single-owner flag. The hydration SWEEP is
        # scheduled only AFTER commit — scheduling in-transaction
        # self-deadlocks against the scheduler's own connection.
        cid = resolve_canonical_author_id(
            db,
            openalex_id,
            create_if_missing=True,
            fallback_name=(payload.name or "").strip() or openalex_id,
        )
        if not cid:
            raise HTTPException(status_code=400, detail="Could not create author row.")
        needs_sweep = apply_follow_state(db, cid, followed=True)
        # Single owner: clear any prior owner before setting this one so the
        # partial unique index (is_owner = 1) never collides.
        db.execute("UPDATE followed_authors SET is_owner = 0 WHERE is_owner = 1")
        db.execute(
            "UPDATE followed_authors SET is_owner = 1 WHERE author_id = ?",
            (cid,),
        )
        return cid, needs_sweep

    canonical_id, needs_hydration_sweep = run_write_unit(
        db, _persist, label="onboarding_ingest_owner"
    )

    # Post-commit: scheduler-connection writes can't contend with us now
    # (see apply_follow_state on the in-transaction self-deadlock).
    envelope = queue_follow_ons(
        db,
        canonical_id,
        needs_hydration_sweep=needs_hydration_sweep,
        trigger="onboarding_owner",
    )
    job_id = str((envelope or {}).get("job_id") or "") or None
    return IngestOwnerResponse(
        author_id=canonical_id, openalex_id=openalex_id, job_id=job_id
    )


@router.post("/promote-owner-papers", response_model=PromoteOwnerResponse)
def promote_owner_papers(
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Save the owner's backfilled papers into the Library (idempotent).

    Called by the frontend once the owner backfill job completes. Selects every
    paper attributed to the owner via ``publication_authors`` and routes it
    through ``add_to_library`` (monotonic rating, provenance preserved).

    All or nothing: every paper is saved in ONE write unit, so a paper that
    fails rolls the whole promotion back and the request fails; a failed read
    of the owner's papers fails it too, never "promoted 0".
    """
    rows = db.execute("""
        SELECT DISTINCT pa.paper_id AS paper_id
        FROM publication_authors pa
        JOIN authors a ON lower(a.openalex_id) = lower(pa.openalex_id)
        JOIN followed_authors fa ON fa.author_id = a.id
        WHERE fa.is_owner = 1
        """).fetchall()

    def _persist() -> int:
        promoted = 0
        for row in rows:
            paper_id = str(row["paper_id"] if isinstance(row, sqlite3.Row) else row[0])
            if not paper_id:
                continue
            if library_app.add_to_library(db, paper_id, rating=3, added_from="onboarding"):
                promoted += 1
        return promoted

    try:
        promoted = run_write_unit(db, _persist, label="onboarding_promote_owner_papers")
    except Exception as exc:
        raise_internal("Failed to save the owner's papers", exc)
    record_foreground_action(
        db,
        operation_key="onboarding.promote_owner_papers",
        message=f"Saved {promoted} of the owner's papers to the Library",
        result={"promoted": promoted, "candidates": len(rows)},
    )
    return PromoteOwnerResponse(promoted=promoted)


# --------------------------------------------------------------------------- #
# Paper triage (react to the papers we just fetched)
# --------------------------------------------------------------------------- #
