"""Author management API endpoints."""

import json
import logging
import os
import re
import sqlite3
import threading
import uuid
from concurrent.futures import as_completed
from datetime import datetime
from types import SimpleNamespace
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import BaseModel, Field

from alma.api.deps import (  # internal helpers for path resolution
    _data_dir,
    get_current_user,
    get_db,
    normalize_author_id,
    open_db_connection,
)
from alma.api.helpers import raise_internal
from alma.api.models import (
    AuthorCreate,
    AuthorCreateResponse,
    AuthorFollowFromPaperRequest,
    AuthorFollowFromPaperResponse,
    AuthorResponse,
    AuthorSuggestionResponse,
    ErrorResponse,
)
from alma.application import authors as authors_app
from alma.application.author_identity import (
    persist_identity_result,
    resolve_author_identity,
    sticky_resolution_status,
)
from alma.application.author_merge import MergeRefused
from alma.application.followed_authors import (
    apply_follow_state,
    schedule_followed_author_historical_backfill,
)
from alma.config import get_all_settings, get_fetch_year
from alma.core.author_record import AuthorRecord
from alma.core.backend import fetch_publications_by_id
from alma.core.concurrency import bounded_thread_pool
from alma.core.db_retry import commit_with_retry
from alma.core.db_write import run_write_unit, write_section
from alma.core.fetch_outcome import SourceRequestError
from alma.core.identifier_resolution import (
    scholar_url_for_id,
)
from alma.core.operations import OperationOutcome, OperationRunner
from alma.core.operations.batch_outcome import batch_outcome
from alma.core.resolution import _author_name_alignment, resolve_paper_openalex_work
from alma.core.resolution import (
    get_author_sample_titles as _shared_get_author_sample_titles,
)
from alma.core.scholar_access import ScholarIntent, scholarly_client
from alma.core.sql_helpers import standalone_paper_sql
from alma.core.time import utcnow
from alma.core.utils import (
    canonical_lookup_doi,
    normalize_openalex_id,
    normalize_orcid,
    repair_display_text,
)
from alma.openalex.client import _normalize_openalex_author_id as _norm_oaid
from alma.openalex.client import (
    fetch_author_record,
    fetch_authors_outcome,
)
from alma.openalex.client import resolve_openalex_candidates_from_scholar as _resolve_oa
from alma.services.retry_policy import source_error_retry

logger = logging.getLogger(__name__)

# Backward-compatible patch target retained for identifier-resolution tests.
_resolve_oa_meta = _resolve_oa


def _log_author_action(
    db: sqlite3.Connection,
    action: str,
    message: str,
    *,
    author_id: str | None = None,
    data: dict | None = None,
    job_id: str | None = None,
) -> None:
    """Record ONE Activity entry for a foreground author "…"-menu action.

    The secondary author operations (confirm OpenAlex / identifiers, set
    identifiers / type, soft-remove, empty cache, resolve conflict, follow-
    from-paper, merge) run synchronously with no background-job envelope, yet
    the user needs them visible and auditable in Activity. This writes a
    single *completed* ``operation_status`` row, keyed under
    ``authors.action.<action>`` so it groups with the background author jobs;
    `list_all_job_statuses` merges the `operation_status` table into the
    Activity list, so the row (its `message` + structured `result`) shows up.

    Written through the request's OWN ``db`` connection inside a short
    ``run_write_unit`` — NOT via the scheduler's separate connection. That
    matters: the scheduler's `set_job_status` opens a plain (SQLite
    ``BEGIN DEFERRED``) transaction on a second connection, which acquires the
    write lock lazily and so loses the read→write upgrade race under a burst of
    near-simultaneous actions (silently dropping the row). Routing the write
    through the gated `db` instead means it is serialized behind the writer
    gate (``BEGIN IMMEDIATE`` + lock retry, both free from `run_write_unit`)
    and can never hit that hazard.

    Call this AFTER the action's own write unit has returned: it commits as its
    own independent unit, so a logging hiccup never touches the user's write
    (the whole thing is best-effort — failures are swallowed). ``job_id`` lets
    a caller that already owns a job id (the merge route, whose per-alt audit
    lines the application layer logs under that id) reuse it so the status row
    and those logs form ONE Activity entry.

    The write itself is the shared foreground-action writer
    (:func:`alma.core.operations.activity.record_foreground_action`); this
    adapter only fixes the author key namespace and result shape.
    """
    from alma.core.operations.activity import record_foreground_action

    record_foreground_action(
        db,
        operation_key=f"authors.action.{action}",
        message=message,
        result={"author_id": author_id, **(data or {})},
        job_id=job_id or f"author_action_{uuid.uuid4().hex[:10]}",
    )

def _deep_refresh_max_workers_default() -> int:
    """Resolve the deep-refresh concurrency cap from the env, with a
    safe default.

    Default is 4 — sweet spot between OpenAlex politeness (≈10 req/s
    recommended for the polite pool) and SQLite WAL contention. Every
    worker holds its own connection and
    `refresh_author_works_and_vectors` already commits between phases,
    so 4 parallel writers don't stall on the busy_timeout.

    Override via `ALMA_DEEP_REFRESH_WORKERS=N`. Clamped to [1, 16].
    """
    raw = os.environ.get("ALMA_DEEP_REFRESH_WORKERS", "").strip()
    if not raw:
        return 4
    try:
        n = int(raw)
    except ValueError:
        return 4
    return max(1, min(16, n))


_DEEP_REFRESH_MAX_WORKERS = _deep_refresh_max_workers_default()

# Explicit budget for the admin "process every eligible row in one run" sweep
# endpoints (refresh-all / dedup-all / gc-all / rehydrate-all). The bounded
# maintenance runners now take a REQUIRED limit (no hidden unbounded mode); these
# routes intentionally process the whole eligible set, so they pass this explicit,
# greppable full-sweep budget rather than relying on a None default. It matches
# the runners' internal 100k clamp ceiling, i.e. "all" for a single-user corpus.
_FULL_SWEEP_BUDGET = 100_000


_RESOLUTION_STATUSES = {
    "unresolved",
    "resolved_auto",
    "resolved_manual",
    "needs_manual_review",
    "no_match",
    "error",
    # User-acknowledged terminal: "this author can't be identified — stop
    # flagging it." Excluded from needs-attention + author-health counts.
    "dismissed",
}



def _immediate_job_response(
    job_id: str,
    *,
    operation_key: str,
    queued_message: str,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Return queued activity payload, or completed result when already available."""
    from alma.api.scheduler import activity_envelope, get_job_status

    status = get_job_status(job_id) or {}
    job_status = str(status.get("status") or "queued")
    payload = activity_envelope(
        job_id,
        status=job_status if job_status in {"completed", "failed"} else "queued",
        operation_key=operation_key,
        message=str(status.get("message") or queued_message),
    )
    if extra:
        payload.update(extra)
    for field in ("started_at", "finished_at", "updated_at", "processed", "total", "current_author", "error"):
        if status.get(field) is not None:
            payload[field] = status.get(field)
    result = status.get("result")
    if isinstance(result, dict):
        payload.update(result)
    elif result is not None:
        payload["result"] = result
    return payload


def _sync_follow_state(db: sqlite3.Connection, author_id: str, *, followed: bool) -> bool:
    """Keep followed_authors, authors.author_type, and feed_monitors in sync.

    Thin wrapper around the canonical ``apply_follow_state`` helper so every
    follow/unfollow flow funnels through one place and no surface sees
    drift between the three tables. Returns True when a hydration row was
    enqueued — the caller must schedule the hydration sweep AFTER its
    transaction commits (in-transaction scheduling self-deadlocks against
    the scheduler's own connection; see ``apply_follow_state``).
    """
    return apply_follow_state(db, author_id, followed=followed)


def _id_resolution_settings() -> dict[str, bool]:
    """Identifier resolution toggles from settings.json (with safe defaults)."""
    cfg = get_all_settings()
    return {
        "semantic_scholar_enabled": bool(cfg.get("id_resolution_semantic_scholar_enabled", True)),
        "scholar_scrape_auto_enabled": bool(cfg.get("id_resolution_scholar_scrape_auto_enabled", False)),
        "scholar_scrape_manual_enabled": bool(cfg.get("id_resolution_scholar_scrape_manual_enabled", False)),
    }


router = APIRouter(
    prefix="/authors",
    tags=["authors"],
    responses={
        401: {"model": ErrorResponse, "description": "Unauthorized"},
        500: {"model": ErrorResponse, "description": "Internal Server Error"},
    }
)


def _get_author_sample_titles(db: sqlite3.Connection, author_id: str, limit: int = 3) -> list[str]:
    """Return representative titles for an author from the shared resolver layer."""
    return _shared_get_author_sample_titles(db, author_id, limit=limit)


def _load_author_refresh_target(
    db: sqlite3.Connection,
    requested_author_id: str,
) -> tuple[str, sqlite3.Row]:
    """Load the exact local author row used by refresh jobs."""
    requested = str(requested_author_id or "").strip()
    cursor = db.execute(
        "SELECT name, openalex_id, scholar_id, orcid, last_fetched_at FROM authors WHERE id=?",
        (requested,),
    )
    row = cursor.fetchone()
    if row:
        return requested, row

    raise HTTPException(status_code=404, detail="Author not found")


def _resolve_and_persist_author_identity(
    db: sqlite3.Connection,
    author_id: str,
    row: sqlite3.Row,
    *,
    job_id: str | None = None,
    use_semantic_scholar_evidence: bool | None = None,
):
    """Resolve the author through THE identity ladder once and persist the answer.

    The ladder's one OpenAlex lookup also says whether a stored id still exists
    (the separate existence probe is gone) and brings the profile record, which
    the caller reuses instead of fetching it again (``record``).
    """
    from alma.api.scheduler import add_job_log

    before_openalex = _norm_oaid(str(row["openalex_id"] or "").strip()) or None
    before_scholar = str(row["scholar_id"] or "").strip() or None
    before_orcid = normalize_orcid(str(row["orcid"] or "")) or None

    _id_settings = _id_resolution_settings()
    semantic_scholar_enabled = (
        _id_settings["semantic_scholar_enabled"]
        if use_semantic_scholar_evidence is None
        else bool(use_semantic_scholar_evidence)
    )
    if job_id and not semantic_scholar_enabled:
        add_job_log(
            job_id,
            "Semantic Scholar identity evidence skipped: existing OpenAlex/ORCID identity is sufficient for this intent",
            step="identity_scope",
            data={"use_semantic_scholar": False},
        )
    identity = resolve_author_identity(
        db,
        author_id=author_id,
        author_name=str(row["name"] or "").strip() or None,
        openalex_id=before_openalex,
        scholar_id=before_scholar,
        orcid=before_orcid,
        use_semantic_scholar=semantic_scholar_enabled,
    )
    # Nothing found while a source could not be asked (outage, 429): the
    # resolver says `error`, never `no_match` (ledger 106 step 6a). The job fails
    # loudly and the row keeps its state (the writer would keep it too); a later
    # refresh asks again. A stored id OpenAlex answered "no such author" for is
    # an answer, persisted below.
    if identity.outage:
        failed = ", ".join(sorted({str(e.source) for e in identity.source_errors})) or "a source"
        raise RuntimeError(f"Could not ask {failed}. Nothing was changed, try again later.")

    # Network is done above; ONE gated unit writes ids, status, reason, evidence
    # and the lookup's profile (THE identity writer).
    with write_section(db, label="resolve_and_persist_author_identity"):
        written = persist_identity_result(db, author_id, identity)

    # What the row now holds, not what the resolver named: persistence keeps a stored
    # id, so a different one here would send the refresh to an identity no author
    # row owns, and the works outcome, which keys on the row, would match nothing.
    after_openalex = before_openalex or _norm_oaid(str(identity.openalex_id or "").strip()) or None
    after_scholar = str(identity.scholar_id or before_scholar or "").strip() or None
    after_orcid = normalize_orcid(str(identity.orcid or before_orcid or "")) or None
    identity_changed = (
        before_openalex != after_openalex
        or before_scholar != after_scholar
        or before_orcid != after_orcid
    )

    if job_id:
        add_job_log(
            job_id,
            f"Identity resolution: method={identity.method}, confidence={round(identity.confidence, 3)}, status={identity.status}",
            step="identity_resolution",
            data={**identity.to_dict(), "written": written},
        )

    return {
        "identity": identity,
        "openalex_id": after_openalex,
        "identity_changed": identity_changed,
        # The writer's profile summary when the lookup's record was the row's own
        # author; None means the caller still has to refresh the profile.
        "profile": written["profile"],
        "written_status": written["status"],
    }


def _apply_author_profile_from_openalex(
    db: sqlite3.Connection,
    author_id: str,
    *,
    openalex_id: str | None,
    author_name: str,
    job_id: str | None = None,
    profile_cache: dict[str, AuthorRecord] | None = None,
    preloaded_profile: AuthorRecord | None = None,
) -> dict[str, Any]:
    """Fetch or reuse one OpenAlex author record and persist it through the canonical writer.

    A failed fetch is logged and writes nothing (it used to stamp
    ``last_fetched_at`` as if the profile had been refreshed).
    """
    from alma.api.scheduler import add_job_log
    from alma.application.author_profile import apply_author_profile_update

    profile = None
    if preloaded_profile is not None:
        profile = preloaded_profile
    elif isinstance(profile_cache, dict) and profile_cache and openalex_id:
        profile = profile_cache.get(_norm_oaid(openalex_id))
    elif openalex_id:
        try:
            profile = fetch_author_record(openalex_id)
        except SourceRequestError as exc:
            if job_id:
                add_job_log(
                    job_id,
                    f"Profile refresh for {author_name} skipped: {exc}",
                    level="WARNING",
                    step="profile_refresh",
                    data={"reason": source_error_retry(exc)[0]},
                )
            return {"updated": [], "error": str(exc)}

    # Persist through the canonical writer in ONE gated section (BEGIN IMMEDIATE),
    # with the network fetch above already done — the writer lock is never held
    # across OpenAlex I/O, and concurrent author refreshes serialize through the
    # gate instead of racing to "database is locked". Both callers (cache refresh
    # + identity/profile refresh) are ungated, so self-gating here is the one DRY
    # place this write obeys the SQLite write discipline.
    with write_section(db, label="author profile: apply"):
        profile_summary = apply_author_profile_update(db, author_id, profile)
    if job_id:
        add_job_log(
            job_id,
            f"Profile refresh for {author_name}: updated {', '.join(profile_summary.get('updated') or ['nothing'])}",
            step="profile_refresh",
            data=profile_summary,
        )
    return profile_summary


def _normalize_text(s: str) -> str:
    return " ".join((s or "").strip().lower().split())


def _parse_interests(raw: Any) -> list[str] | None:
    """Parse interests from JSON or legacy comma-separated storage."""
    if raw is None:
        return None
    if isinstance(raw, list):
        items = [str(x).strip() for x in raw if str(x).strip()]
        return items or None

    text = str(raw).strip()
    if not text:
        return None

    try:
        parsed = json.loads(text)
    except (json.JSONDecodeError, TypeError):
        parsed = None

    if isinstance(parsed, list):
        items = [str(x).strip() for x in parsed if str(x).strip()]
        return items or None
    if isinstance(parsed, str):
        text = parsed.strip()
        if not text:
            return None
        return [text]
    if parsed is None:
        # Legacy rows may store interests as "topic a, topic b".
        parts = [part.strip() for part in text.split(",") if part.strip()]
        return parts or None
    return None


def _author_response_from_data(d: dict) -> AuthorResponse:
    return AuthorResponse(
        id=d["id"],
        name=d["name"],
        added_at=d.get("added_at"),
        publication_count=int(d.get("publication_count") or 0),
        affiliation=d.get("affiliation"),
        email_domain=d.get("email_domain"),
        citedby=d.get("citedby"),
        h_index=d.get("h_index"),
        interests=_parse_interests(d.get("interests")),
        url_picture=d.get("url_picture"),
        works_count=d.get("works_count"),
        last_fetched_at=d.get("last_fetched_at"),
        orcid=d.get("orcid"),
        openalex_id=d.get("openalex_id"),
        scholar_id=d.get("scholar_id"),
        author_type=d.get("author_type"),
        id_resolution_status=d.get("id_resolution_status"),
        id_resolution_reason=d.get("id_resolution_reason"),
        id_resolution_updated_at=d.get("id_resolution_updated_at"),
        id_resolution_method=d.get("id_resolution_method"),
        id_resolution_confidence=(
            float(d["id_resolution_confidence"])
            if d.get("id_resolution_confidence") is not None
            else None
        ),
        monitor_health=d.get("monitor_health"),
        monitor_health_reason=d.get("monitor_health_reason"),
        monitor_last_checked_at=d.get("monitor_last_checked_at"),
        monitor_last_success_at=d.get("monitor_last_success_at"),
        monitor_last_status=d.get("monitor_last_status"),
        monitor_last_error=d.get("monitor_last_error"),
        monitor_last_result=d.get("monitor_last_result"),
        monitor_papers_found=d.get("monitor_papers_found"),
        monitor_items_created=d.get("monitor_items_created"),
    )


def _best_publication_author_match(
    db: sqlite3.Connection,
    *,
    paper_id: str,
    author_name: str,
) -> sqlite3.Row | None:
    try:
        rows = db.execute(
            """
            SELECT openalex_id, display_name, orcid
            FROM publication_authors
            WHERE paper_id = ?
            """,
            (paper_id,),
        ).fetchall()
    except sqlite3.OperationalError:
        return None
    if not rows:
        return None

    if not str(author_name or "").strip():
        return None

    # THE name rule (`core.resolution._author_name_alignment`); this module had
    # its own near-copy with other numbers and a weaker normalisation.
    best_row: sqlite3.Row | None = None
    best_score = 0.0
    for row in rows:
        score = _author_name_alignment(author_name, str(row["display_name"] or ""))
        if score >= 1.0:
            return row
        if score > best_score:
            best_score = score
            best_row = row
    return best_row if best_score >= 0.82 else None


def _find_existing_author_row(
    db: sqlite3.Connection,
    *,
    author_id: str | None = None,
    openalex_id: str | None = None,
    scholar_id: str | None = None,
    orcid: str | None = None,
) -> sqlite3.Row | None:
    candidates: list[tuple[str, object]] = []
    if author_id:
        candidates.append(("SELECT * FROM authors WHERE id = ? LIMIT 1", author_id))
    if openalex_id:
        candidates.append(("SELECT * FROM authors WHERE lower(openalex_id) = lower(?) LIMIT 1", _norm_oaid(openalex_id)))
    if scholar_id:
        candidates.append(("SELECT * FROM authors WHERE scholar_id = ? LIMIT 1", scholar_id))
    if orcid:
        candidates.append(("SELECT * FROM authors WHERE lower(orcid) = lower(?) LIMIT 1", orcid))
    for query, value in candidates:
        row = db.execute(query, (value,)).fetchone()
        if row:
            return row
    return None


def _scrape_scholar_candidates(
    author_name: str,
    sample_titles: list[str],
    *,
    intent: ScholarIntent,
) -> list[dict]:
    """Google Scholar profiles for a name, scraped (only when the setting allows ``intent``).

    Scored with THE name rule (`_author_name_alignment`) and the papers' title
    rule (`_accept_match`) for the sample titles a profile lists; a failed
    scrape raises (the job that runs this says so), it is not "nobody". So does
    contact that is not allowed right now (setting or network switch off): the
    search did not happen, which is not the same as finding no profile.
    """
    from alma.services.title_resolution import _accept_match

    name = (author_name or "").strip()
    if not name:
        return []
    _sch = scholarly_client(intent)
    if _sch is None:
        raise RuntimeError(
            "Google Scholar was not contacted: Scholar search is off in Settings, outbound network is off, "
            "or the scholarly package is missing"
        )
    out: list[dict] = []
    for idx, cand in enumerate(_sch.search_author(name)):
        if idx >= 8:
            break
        c_name = (cand.get("name") or "").strip()
        c_id = (cand.get("scholar_id") or "").strip()
        if not c_id or not c_name:
            continue
        pub_titles = [
            ((p or {}).get("bib") or {}).get("title") or "" for p in (cand.get("publications") or [])[:10]
        ]
        overlap = sum(
            1 for t in sample_titles if any(_accept_match(t, None, pt, None)[0] for pt in pub_titles if pt.strip())
        )
        out.append(
            {
                "scholar_id": c_id,
                "display_name": c_name,
                "affiliation": (cand.get("affiliation") or "").strip(),
                "score": round(_author_name_alignment(name, c_name) * 6.0 + overlap * 2.0, 3),
                "title_overlap": overlap,
                "source": "scholarly",
                "scholar_url": scholar_url_for_id(c_id),
            }
        )
    out.sort(key=lambda x: float(x.get("score") or 0.0), reverse=True)
    return out[:5]


def _set_resolution_status(
    db: sqlite3.Connection,
    author_id: str,
    status_value: str,
    reason: str,
) -> None:
    """Write a status where no resolution exists (the resolver raised), through the one sticky rule.

    A crash found no contradiction, so a person's verdict (`resolved_manual`,
    `dismissed`) stays. Everywhere a resolution exists, THE identity writer
    (`persist_identity_result`) writes the status, nothing else.
    """
    status_norm = (status_value or "unresolved").strip().lower()
    if status_norm not in _RESOLUTION_STATUSES:
        status_norm = "unresolved"
    status_norm = sticky_resolution_status(db, author_id, status_norm, contradiction=False)
    db.execute(
        """
        UPDATE authors
        SET id_resolution_status = ?, id_resolution_reason = ?, id_resolution_updated_at = ?
        WHERE id = ?
        """,
        (status_norm, reason[:1000], utcnow().isoformat(), author_id),
    )


def _refresh_author_cache_impl(
    db: sqlite3.Connection,
    author_id: str,
    *,
    mode: str,
    job_id: str | None = None,
    profile_cache: dict[str, AuthorRecord] | None = None,
    is_batch_member: bool = False,
    identity_checked: bool = False,
) -> dict:
    """Run incremental/deep refresh for one author.

    ``identity_checked``: the identity job that scheduled this refresh just ran
    the ladder and wrote the profile (`_schedule_identity_lookup` with
    ``then_backfill``), so the refresh does not run it a second time.

    `profile_cache` is an optional mapping from normalized OpenAlex
    author ID → `AuthorRecord`. Bulk callers pre-fetch it through the one
    author lookup (`openalex.client.fetch_authors_outcome`) and pass it down
    so every per-author profile call collapses into one list call per ~50
    authors.

    `is_batch_member=True` flags that this call is one of N parallel
    workers under `_deep_refresh_all_impl`. In that mode the inner
    progress-forwarding ctx becomes a no-op for `set_job_status` —
    otherwise 4 workers all stomp on the same job row's
    processed/total/current_author/message fields, clobbering the
    aggregator's authoritative `X/Y · Z done · S skipped · F err`
    progress line. Add-only `add_job_log` entries (refresh_start,
    identity_resolution, refresh_route_openalex…) still fire so each
    author leaves an audit trail in `operation_logs`.
    """
    from alma.api.scheduler import add_job_log, is_cancellation_requested, set_job_status

    if job_id and is_cancellation_requested(job_id):
        set_job_status(
            job_id,
            status="cancelled",
            finished_at=utcnow().isoformat(),
            message="Author refresh cancelled before execution",
        )
        add_job_log(job_id, "Cancelled before fetch start", step="cancelled")
        return {"success": False, "author_id": author_id, "mode": mode, "cancelled": True}

    author_id, row = _load_author_refresh_target(db, str(author_id or "").strip())
    author_name = row["name"]
    last_fetched = row["last_fetched_at"]

    if identity_checked:
        identity_result = {
            "openalex_id": _norm_oaid(str(row["openalex_id"] or "").strip()) or None,
            "profile": {"updated": [], "skipped_reason": "identity_job"},
        }
        if job_id:
            add_job_log(job_id, "Identity checked by the parent lookup job: not asked again", step="identity_scope")
    else:
        identity_result = _resolve_and_persist_author_identity(db, author_id, row, job_id=job_id)
    openalex_id = identity_result["openalex_id"] or (str(row["openalex_id"] or "").strip() or None)
    followed_row = db.execute(
        "SELECT 1 FROM followed_authors WHERE author_id = ? LIMIT 1",
        (author_id,),
    ).fetchone()
    is_followed_author = followed_row is not None

    from_year = get_fetch_year()
    if mode == "deep" and is_followed_author:
        from_year = None
    elif mode == "incremental" and last_fetched:
        try:
            from_year = datetime.fromisoformat(last_fetched).year
        except Exception:
            pass

    if job_id:
        add_job_log(
            job_id,
            f"{mode} refresh started for {author_name} ({author_id}), from_year={from_year}",
            step="refresh_start",
        )

    # Phase C (2026-04-24): prefer the modern OpenAlex-backed backfill when
    # we have an openalex_id. It's collision-safe (canonical-triple dedup +
    # INSERT OR IGNORE + per-batch commits), fetches S2 SPECTER2 vectors, and
    # refreshes the author centroid as a side-effect. Google Scholar remains
    # the fallback for scholar-only authors without an openalex_id.
    pubs: list = []
    used_modern_backfill = False
    # Profile fetched inside `refresh_author_works_and_vectors` (Phase 1)
    # — reused below to avoid a second profile round-trip per author on bulk
    # deep refresh. None when modern backfill didn't run or its profile fetch
    # errored.
    backfill_profile: AuthorRecord | None = None
    openalex_failure: Exception | None = None
    if openalex_id:
        try:
            from alma.api.deps import _db_path
            from alma.application.author_backfill import refresh_author_works_and_vectors

            class _DeepRefreshCtx:
                """Forwards backfill progress to operation_status via set_job_status.

                In batch mode (parallel deep_refresh_all), this becomes a
                no-op so concurrent workers don't clobber the aggregator's
                authoritative progress line.
                """

                def log_step(self, step, *, message=None, processed=None, total=None, **_):
                    if not job_id or is_batch_member:
                        return
                    try:
                        set_job_status(
                            job_id,
                            status="running",
                            message=message,
                            processed=processed,
                            total=total,
                        )
                    except Exception:
                        pass

            if job_id:
                add_job_log(
                    job_id,
                    f"Routing deep refresh for {author_name} through OpenAlex backfill",
                    step="refresh_route_openalex",
                    data={"openalex_id": openalex_id},
                )
            backfill_summary = refresh_author_works_and_vectors(
                db_path=_db_path(),
                author_openalex_id=openalex_id,
                ctx=_DeepRefreshCtx(),
                full_refetch=(mode == "deep"),
                profile_cache=profile_cache,
            )
            used_modern_backfill = True
            backfill_profile = backfill_summary.get("profile") if isinstance(backfill_summary, dict) else None
            if job_id:
                add_job_log(
                    job_id,
                    (
                        f"OpenAlex backfill complete for {author_name}: "
                        f"{backfill_summary.get('works_fetched', 0)} works fetched, "
                        f"{backfill_summary.get('papers_new', 0)} new / "
                        f"{backfill_summary.get('papers_updated', 0)} updated, "
                        f"{backfill_summary.get('vectors_fetched', 0)} vectors"
                    ),
                    step="refresh_openalex_done",
                    data=backfill_summary,
                )
        except Exception as exc:
            openalex_failure = exc
            logger.warning(
                "OpenAlex backfill failed for %s (%s): %s — falling back to Scholar",
                author_name,
                openalex_id,
                exc,
            )
            if job_id:
                add_job_log(
                    job_id,
                    f"OpenAlex backfill failed for {author_name}: {exc} — falling back to Scholar",
                    level="WARNING",
                    step="refresh_openalex_fallback",
                )

    if not used_modern_backfill:
        scholar_lookup_id = str(row["scholar_id"] or "").strip()
        if scholar_lookup_id:
            try:
                pubs = fetch_publications_by_id(
                    scholar_lookup_id,
                    output_folder=_data_dir(),
                    args=SimpleNamespace(update_cache=True, test_fetching=False),
                    from_year=from_year,
                )
            except Exception as exc:
                logger.warning(
                    "Scholar fallback failed for %s (%s): %s",
                    author_name,
                    scholar_lookup_id,
                    exc,
                )
                if job_id:
                    add_job_log(
                        job_id,
                        f"Scholar fallback warning for {author_name}: {exc}",
                        level="WARNING",
                        step="refresh_scholar_fallback",
                    )
                pubs = []
        else:
            if job_id:
                add_job_log(
                    job_id,
                    f"Skipped Scholar fallback for {author_name}: no Scholar ID on author row",
                    level="WARNING",
                    step="refresh_scholar_fallback",
                )
            pubs = []

    # No source delivered, so this is a failed refresh: the caller's job must end
    # failed, and `last_fetched_at` must not claim a fetch that never happened.
    if openalex_failure is not None and not pubs:
        raise openalex_failure

    now = utcnow().isoformat()
    with write_section(db, label="author refresh: last_fetched_at"):
        db.execute("UPDATE authors SET last_fetched_at = ? WHERE id = ?", (now, author_id))

    # Consolidated author-profile refresh (2026-04-24): writes every
    # field OpenAlex returns — canonical display_name, affiliation,
    # citations, h-index, works_count, interests/topics,
    # institution history, ORCID, cited-by-year, thumbnail — via the
    # single `apply_author_profile_update` helper so string and numeric
    # fields get consistent overwrite semantics (COALESCE for strings,
    # MAX for monotonic counters). Also refreshes the author's SPECTER2
    # centroid unconditionally, so Scholar-only authors benefit from any
    # embeddings we have while modern-backfill authors get a second-pass
    # update after their works landed.
    from alma.application.author_profile import refresh_author_centroid_safe

    if openalex_id and identity_result["profile"] is None:  # the identity writer did not write it already
        try:
            _apply_author_profile_from_openalex(
                db,
                author_id,
                openalex_id=openalex_id,
                author_name=str(author_name or "").strip() or author_id,
                job_id=job_id,
                profile_cache=profile_cache,
                preloaded_profile=backfill_profile,
            )
        except Exception as e:
            logger.warning("Failed to refresh author profile for %s: %s", author_id, e)
            if job_id:
                add_job_log(
                    job_id,
                    f"Profile refresh warning for {author_name}: {e}",
                    level="WARNING",
                    step="profile_refresh",
                )

    with write_section(db, label="author refresh: centroid"):
        centroid_refreshed = refresh_author_centroid_safe(db, openalex_id)
    if job_id:
        add_job_log(
            job_id,
            (
                f"Centroid recompute for {author_name}: "
                f"{'updated' if centroid_refreshed else 'no embeddings yet / skipped'}"
            ),
            step="centroid_refresh",
            data={"openalex_id": openalex_id, "updated": bool(centroid_refreshed)},
        )

    total_count = authors_app.get_author_publication_count(
        db,
        author_id=author_id,
        author_name=str(author_name or "").strip(),
        openalex_id=str(openalex_id or "").strip(),
    )
    new_count = len(pubs or [])
    if job_id:
        add_job_log(
            job_id,
            f"{mode} refresh done for {author_name}: new={new_count}, total={total_count}",
            step="refresh_done",
        )

    return {
        "success": True,
        "author_id": author_id,
        "count": total_count,
        "new_count": new_count,
        "mode": mode,
        # Terminal Activity-row message — the scheduler wrapper falls
        # back to a bland default if absent; explicit summary keeps the
        # row legible after completion (lesson § "Terminal-state message
        # must not leak from in-progress logs").
        "message": (
            f"Deep refresh done for {author_name}: "
            f"{new_count} new / {total_count} total"
            if mode == "deep"
            else f"Refreshed {author_name}: {new_count} new / {total_count} total"
        ),
    }


def _refresh_author_identity_profile_impl(
    db: sqlite3.Connection,
    author_id: str,
    *,
    job_id: str | None = None,
) -> dict:
    """Refresh author identity/profile only; no works, vectors, or broad rebuild."""
    from alma.api.scheduler import add_job_log, is_cancellation_requested, set_job_status
    from alma.application.author_profile import refresh_author_centroid_safe

    if job_id and is_cancellation_requested(job_id):
        set_job_status(
            job_id,
            status="cancelled",
            finished_at=utcnow().isoformat(),
            message="Author identity/profile refresh cancelled before execution",
        )
        add_job_log(job_id, "Cancelled before identity/profile refresh start", step="cancelled")
        return {"success": False, "author_id": author_id, "mode": "identity_profile", "cancelled": True}

    author_id, row = _load_author_refresh_target(db, str(author_id or "").strip())
    author_name = str(row["name"] or "").strip() or author_id

    if job_id:
        add_job_log(
            job_id,
            (
                f"Identity/profile refresh started for {author_name} ({author_id}); "
                "works, S2 vector fetch, and full centroid rebuild are skipped"
            ),
            step="identity_profile_start",
            data={"intent": "identity_profile", "skips": ["works", "s2_vectors", "centroid_full_rebuild"]},
        )

    has_stable_identity = bool(
        _norm_oaid(str(row["openalex_id"] or "").strip())
        and normalize_orcid(str(row["orcid"] or ""))
    )
    identity_result = _resolve_and_persist_author_identity(
        db,
        author_id,
        row,
        job_id=job_id,
        use_semantic_scholar_evidence=not has_stable_identity,
    )
    openalex_id = identity_result["openalex_id"] or (str(row["openalex_id"] or "").strip() or None)

    if openalex_id and identity_result["profile"] is None:  # the identity writer did not write it already
        try:
            _apply_author_profile_from_openalex(
                db,
                author_id,
                openalex_id=openalex_id,
                author_name=author_name,
                job_id=job_id,
            )
        except Exception as exc:
            logger.warning("Identity/profile OpenAlex profile update failed for %s: %s", author_id, exc)
            if job_id:
                add_job_log(
                    job_id,
                    f"Profile refresh warning for {author_name}: {exc}",
                    level="WARNING",
                    step="profile_refresh",
                )
    elif job_id and not openalex_id:
        add_job_log(
            job_id,
            f"Skipped profile refresh for {author_name}: no OpenAlex ID after identity resolution",
            level="WARNING",
            step="profile_refresh",
        )

    centroid_refreshed = False
    if identity_result["identity_changed"] and openalex_id:
        with write_section(db, label="author identity refresh: centroid"):
            centroid_refreshed = refresh_author_centroid_safe(db, openalex_id)
        if job_id:
            add_job_log(
                job_id,
                (
                    f"Centroid recompute for {author_name}: "
                    f"{'updated' if centroid_refreshed else 'no embeddings yet / skipped'}"
                ),
                step="centroid_refresh",
                data={"openalex_id": openalex_id, "updated": bool(centroid_refreshed), "reason": "identity_changed"},
            )
    elif job_id:
        add_job_log(
            job_id,
            f"Centroid recompute skipped for {author_name}: identity unchanged",
            step="centroid_refresh_skipped",
            data={"openalex_id": openalex_id, "reason": "identity_unchanged"},
        )

    # No commit needed: the identity persist (_resolve_and_persist_author_identity)
    # and the centroid refresh above each run in their own write_section.

    total_count = authors_app.get_author_publication_count(
        db,
        author_id=author_id,
        author_name=author_name,
        openalex_id=str(openalex_id or "").strip(),
    )
    # The name as stored now: the writer may have replaced a placeholder (an ORCID
    # typed into Add author) with the person's real name.
    stored = db.execute("SELECT name FROM authors WHERE id = ?", (author_id,)).fetchone()
    author_name = str((stored["name"] if stored else "") or "").strip() or author_name
    if job_id:
        add_job_log(
            job_id,
            f"Identity/profile refresh done for {author_name}: total={total_count}",
            step="identity_profile_done",
        )

    identity = identity_result["identity"]
    return {
        "success": True,
        "author_id": author_id,
        "count": total_count,
        "new_count": 0,
        "mode": "identity_profile",
        "centroid_refreshed": bool(centroid_refreshed),
        "message": f"Identity/profile refresh done for {author_name}: {total_count} total",
        # What the lookup concluded, as stored, for the dialog that waits on it.
        "identity": {
            "name": author_name,
            "status": identity_result["written_status"],
            "method": identity.method,
            "confidence": round(float(identity.confidence or 0.0), 3),
            "reason": identity.reason,
            "openalex_id": identity_result["openalex_id"],
            "orcid": identity.orcid,
            "semantic_scholar_id": identity.semantic_scholar_id,
        },
    }


def _deep_refresh_all_impl(
    db: sqlite3.Connection,
    *,
    job_id: str | None = None,
    scope: str = "corpus",
    limit: int,
) -> dict:
    """Run full deep refresh for all refreshable authors.

    DRY contract (2026-04-24): the per-author iteration funnels through
    `_refresh_author_cache_impl` — the **exact** pipeline the popup's
    "Refresh author" button uses. That runs (1) hierarchical identity
    resolution + persistence of method/confidence/evidence, (2) works +
    SPECTER2 vectors backfill via `refresh_author_works_and_vectors`
    (modern path) with Scholar fallback, (3) profile refresh via
    `apply_author_profile_update` (name, affiliation, institutions,
    citedby, h_index, works_count, interests, cited_by_year, orcid),
    (4) author centroid recompute.

    Scope (`library` / `followed` / `corpus`) narrows the author pool so
    the user can keep heavy full-corpus runs separate from fast
    library-only sweeps.

    Concurrency (2026-04-25): authors are processed in parallel via a
    `ThreadPoolExecutor` with `_DEEP_REFRESH_MAX_WORKERS` workers. Each
    worker opens its own SQLite connection (WAL-friendly) and the
    OpenAlex `requests.Session` is thread-safe, so the wall-clock win
    is roughly Nx workers minus rate-limit / centroid-recompute
    serialisation. The caller's `db` connection is only used for the
    initial author roll-up read.

    Per-unit contract (lesson "Bulk background jobs must commit per unit
    of work"): every worker opens/closes its own transactions, the
    aggregator emits `set_job_status(processed, total, current_author)`
    under a lock + a digest `add_job_log` every 25 completions, and
    per-author failures are absorbed so a single bad OpenAlex fetch
    doesn't abort the batch.
    """
    from alma.api.scheduler import add_job_log, is_cancellation_requested, set_job_status

    # Author-pool selection lives in author_lifecycle so the Health maintenance
    # ``refresh_authors`` count/ETA shares exactly this definition (DRY — one
    # source of truth for "which authors does scope X touch").
    from alma.application.author_lifecycle import select_authors_for_scope

    scope = (scope or "followed").strip().lower()
    rows = select_authors_for_scope(db, scope)
    eligible = len(rows)
    # One total budget (REQUIRED, explicit): bound the author pool to the run's
    # cap — the unit is one author. The maintenance tick passes the registry cap;
    # the admin route passes its full-sweep budget. Scope picks the pool, the cap
    # bounds how many of it this run touches. There is no unbounded mode.
    cap = max(1, int(limit))
    if len(rows) > cap:
        rows = rows[:cap]
    total = len(rows)
    if total == 0:
        if job_id:
            add_job_log(job_id, f"No authors found for deep refresh (scope={scope})", step="preflight")
        return {"success": True, "total": 0, "refreshed": 0, "skipped": 0, "failed": 0, "failures": [], "scope": scope, "eligible": eligible}

    refreshed = 0
    skipped = 0
    failed = 0
    failures: list[dict] = []
    processed = 0

    if job_id:
        bounded = f" (capped from {eligible} eligible)" if eligible > total else ""
        add_job_log(
            job_id,
            f"Deep refresh all started for {total} authors (scope={scope}){bounded}",
            step="preflight",
        )
        set_job_status(
            job_id,
            status="running",
            processed=0,
            total=total,
            message=f"Deep refreshing {total} authors ({scope})",
        )

    # Release any pending writes on the caller's connection before we
    # spawn workers — each worker opens its own connection, but if the
    # caller is mid-transaction here we'd hold a writer lock that
    # serialises every worker behind us. commit_with_retry flushes with
    # transient-lock retry instead of a raw, un-retried commit.
    commit_with_retry(db, label="deep_refresh_all preflight flush")

    # Pre-classify rows. Only truly malformed rows (empty id) are
    # skipped up-front; import-only placeholders without upstream IDs
    # are *kept* so the inner identity-resolution cascade gets a
    # chance to find their OpenAlex ID through the identity ladder's name
    # rung (`application/author_identity.resolve_author_identity`): the
    # corpus's own authorships under this name first, then validated
    # title samples (same paper, author named on it).
    work_items: list[tuple[str, str, str | None]] = []
    for row in rows:
        author_id = (row["id"] or "").strip()
        author_name = row["name"] or author_id
        author_oid = (row["openalex_id"] or "").strip() or None
        if not author_id:
            skipped += 1
            processed += 1
            if job_id:
                add_job_log(job_id, "Skipped author row with empty id", level="WARNING", step="skip")
            continue
        work_items.append((author_id, author_name, author_oid))

    # Workers that started without an upstream ID are tracked here so
    # we can report how many got resolved this run. Set comprehension
    # is fine — `author_id` is unique per row.
    needs_upstream = {aid for aid, _, oid in work_items if not oid}
    resolved_upstream = 0

    # Pre-flight: pipe-filter every refreshable author's profile into
    # one cache so each worker skips its own per-author profile fetch.
    # Cuts 1 OpenAlex roundtrip per author down to ~1 batched call per
    # 50 authors. Failure is non-fatal — workers fall back to per-author
    # fetches via the existing path.
    profile_cache: dict[str, AuthorRecord] = {}
    cache_oids = [oid for _, _, oid in work_items if oid]
    if cache_oids:
        try:
            t_pre = utcnow()
            prefetched = fetch_authors_outcome(cache_oids, batch_size=50, max_workers=4)
            profile_cache = {_norm_oaid(k): rec for k, rec in prefetched.rows_by_requested_id.items()}
            if job_id:
                add_job_log(
                    job_id,
                    (
                        f"Pre-fetched {len(profile_cache)}/{len(cache_oids)} author profiles "
                        f"({len(prefetched.not_found_ids)} unknown to OpenAlex, "
                        f"{len(prefetched.retryable_ids)} left for a per-author retry) "
                        f"in {prefetched.request_count} calls ({(utcnow() - t_pre).total_seconds():.1f}s)"
                    ),
                    step="profile_prefetch",
                )
        except Exception as exc:
            logger.warning("Profile pre-fetch failed (workers will fall back per-author): %s", exc)
            if job_id:
                add_job_log(
                    job_id,
                    f"Profile pre-fetch failed: {exc} — workers will fetch per-author",
                    level="WARNING",
                    step="profile_prefetch",
                )
            profile_cache = {}

    progress_lock = threading.Lock()
    cancelled = False

    def _run_one_author(author_id: str, author_name: str) -> tuple[str, str, str, Exception | None, bool]:
        """Worker body: open a private DB connection and refresh one author.

        Each worker thread holds its own SQLite connection so the per-author
        commits inside `_refresh_author_cache_impl` don't stall behind the
        caller's connection. Returns a (status, author_id, author_name,
        exception?, gained_upstream) tuple for the aggregator on the main
        thread. `gained_upstream` is True when the author started without
        an OpenAlex ID and identity resolution found one.
        """
        nonlocal cancelled
        # Cheap pre-flight cancel check — once a cancel is requested we
        # let already-queued workers no-op out so the pool drains fast.
        if cancelled or (job_id and is_cancellation_requested(job_id)):
            cancelled = True
            return ("cancelled", author_id, author_name, None, False)
        worker_db = open_db_connection()
        try:
            # DRY: same pipeline as the popup "Refresh author" button —
            # hierarchical identity resolve → works backfill (OpenAlex or
            # Scholar fallback) → profile update → centroid recompute.
            # Runs on the worker's own connection;
            # `profile_cache` lets backfill skip its own profile fetch.
            # `is_batch_member=True` mutes the inner ctx so workers
            # don't clobber the aggregator's job-row progress fields.
            _refresh_author_cache_impl(
                worker_db,
                author_id,
                mode="deep",
                job_id=job_id,
                profile_cache=profile_cache,
                is_batch_member=True,
            )
            # Did identity resolution land an OpenAlex ID where there
            # was none before? Re-read the row on the worker's
            # connection — `_refresh_author_cache_impl` commits the
            # resolved ID before backfill runs, so this read is post-
            # commit and never holds a writer lock.
            gained = False
            if author_id in needs_upstream:
                row = worker_db.execute(
                    "SELECT openalex_id FROM authors WHERE id = ?", (author_id,),
                ).fetchone()
                gained = bool(row and (row["openalex_id"] or "").strip())
            return ("ok", author_id, author_name, None, gained)
        except Exception as exc:
            try:
                if worker_db.in_transaction:
                    worker_db.rollback()
            except Exception:
                pass
            return ("fail", author_id, author_name, exc, False)
        finally:
            try:
                worker_db.close()
            except Exception:
                pass

    with bounded_thread_pool(
        _DEEP_REFRESH_MAX_WORKERS,
        thread_name_prefix="deep-refresh",
    ) as executor:
        futures = {
            executor.submit(_run_one_author, aid, an): (aid, an)
            for aid, an, _ in work_items
        }
        for fut in as_completed(futures):
            aid, an = futures[fut]
            if fut.cancelled():
                status, exc, gained = "cancelled", None, False
            else:
                status, aid, an, exc, gained = fut.result()
            with progress_lock:
                cancel_requested = bool(job_id and is_cancellation_requested(job_id))
                if cancel_requested:
                    cancelled = True
                    for pending in futures:
                        if not pending.done():
                            pending.cancel()
                processed += 1
                if status == "ok":
                    refreshed += 1
                    if gained:
                        resolved_upstream += 1
                        if job_id:
                            add_job_log(
                                job_id,
                                f"Resolved upstream OpenAlex ID for {an} via paper authorships",
                                step="upstream_resolved",
                                data={"author_id": aid, "name": an},
                            )
                elif status == "fail":
                    failed += 1
                    failure = {"author_id": aid, "name": an, "error": str(exc)}
                    failures.append(failure)
                    logger.warning("Deep refresh failed for %s (%s): %s", an, aid, exc)
                    if job_id:
                        add_job_log(
                            job_id,
                            f"Failed author {an} ({aid}): {exc}",
                            level="ERROR",
                            step="author_error",
                            data=failure,
                        )
                elif status == "cancelled":
                    # Worker bailed because cancellation was requested.
                    # We still tick `processed` so the progress bar
                    # finishes counting — and surface a cancelled-summary
                    # below.
                    pass

                if job_id and status != "cancelled" and not cancelled:
                    set_job_status(
                        job_id,
                        status="running",
                        processed=processed,
                        total=total,
                        current_author=an,
                        message=(
                            f"{processed}/{total} · {refreshed} done · "
                            f"{resolved_upstream} resolved · "
                            f"{skipped} skipped · {failed} err"
                        ),
                    )
                if job_id and (processed % 25 == 0 or processed == total):
                    add_job_log(
                        job_id,
                        (
                            f"Progress {processed}/{total} · "
                            f"{refreshed} refreshed · "
                            f"{resolved_upstream} upstream IDs resolved · "
                            f"{skipped} skipped · {failed} failed"
                        ),
                        step="progress",
                    )

    if cancelled:
        cancel_summary = {
            "success": False,
            "total": total,
            "refreshed": refreshed,
            "resolved_upstream": resolved_upstream,
            "skipped": skipped,
            "failed": failed,
            "cancelled": True,
            "processed": processed,
            "failures": failures[:25],
            "scope": scope,
        }
        if job_id:
            set_job_status(
                job_id,
                status="cancelled",
                finished_at=utcnow().isoformat(),
                processed=processed,
                total=total,
                message="Deep refresh all cancelled by user",
                result=cancel_summary,
            )
            add_job_log(
                job_id,
                "Cancellation requested; pool drained",
                step="cancelled",
                data=cancel_summary,
            )
        return cancel_summary

    # Final flush of the orchestrator connection (workers committed on their own).
    commit_with_retry(db, label="deep_refresh_all final flush")
    summary = {
        "success": failed == 0,
        "total": total,
        "refreshed": refreshed,
        "resolved_upstream": resolved_upstream,
        "skipped": skipped,
        "failed": failed,
        "failures": failures[:25],
        "scope": scope,
        # Terminal-state message — see scheduler `_wrapped` contract.
        "message": (
            f"Deep refresh all ({scope}): "
            f"{refreshed} refreshed · "
            f"{resolved_upstream} upstream IDs resolved · "
            f"{skipped} skipped · {failed} failed "
            f"({total} total)"
        ),
        "batch": batch_outcome(attempted=refreshed + failed, failed=failed, noun="authors"),
    }
    if job_id:
        add_job_log(
            job_id,
            (
                f"Deep refresh all finished (refreshed={refreshed}, "
                f"resolved_upstream={resolved_upstream}, skipped={skipped}, "
                f"failed={failed}, scope={scope})"
            ),
            step="done",
            data=summary,
        )
    return summary

@router.get(
    "",
    response_model=list[AuthorResponse],
    summary="List all authors",
    description="Retrieve a list of all monitored authors with their metadata.",
)
def list_authors(
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """List all monitored authors.

    Returns:
        List[AuthorResponse]: List of all authors with publication counts

    Example:
        ```bash
        curl http://localhost:8000/api/v1/authors
        ```
    """
    try:
        # ALMa is single-user; the Authors page renders the full corpus
        # (Suggested rail + Followed grid + Corpus table). A default 100-row
        # cap silently truncated the list and in particular dropped followed
        # authors past the first 100 alphabetically — the symptom the user
        # saw as "only 3 followed authors". Fetch the whole table.
        rows, _total = authors_app.list_authors(db, limit=1_000_000)
        result = []
        for d in rows:
            result.append(_author_response_from_data(d))
        logger.info("Retrieved %d authors", len(result))
        return result

    except Exception as e:
        raise_internal("Failed to retrieve authors", e)


@router.get(
    "/lookup",
    response_model=AuthorResponse,
    summary="Look up an author by display name",
    description=(
        "Return a compact author record matched by normalized display "
        "name. Intended for lightweight UI previews (hover cards on paper "
        "bylines). Returns 404 when no corpus row matches the name."
    ),
)
def lookup_author(
    name: str = Query(..., min_length=1, description="Author display name"),
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    try:
        data = authors_app.lookup_author_by_name(db, name)
        if not data:
            raise HTTPException(status_code=404, detail="Author not found")
        return _author_response_from_data(data)
    except HTTPException:
        raise
    except Exception as e:
        raise_internal("Failed to look up author", e)


@router.get(
    "/suggestions",
    response_model=list[AuthorSuggestionResponse],
    summary="List collaborator and adjacent author suggestions",
)
def list_author_suggestions(
    limit: int = Query(default=5, ge=1, le=30),
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    try:
        suggestions = authors_app.list_author_suggestions(db, limit=limit)
        return [AuthorSuggestionResponse(**item) for item in suggestions]
    except Exception as e:
        raise_internal("Failed to build author suggestions", e)


class RejectSuggestionRequest(BaseModel):
    openalex_id: str = Field(..., min_length=1, description="OpenAlex author ID of the suggestion to reject")
    suggestion_bucket: str | None = Field(
        default=None,
        description=(
            "Originating rail bucket (library_core / cited_by_high_signal / "
            "adjacent / semantic_similar / openalex_related / s2_related). "
            "Optional — used by outcome calibration to reweight per-bucket "
            "scoring; NULL is fine for non-rail rejections."
        ),
    )


class MergeSuggestionRequest(BaseModel):
    openalex_id: str
    primary_author_id: str


@router.post(
    "/suggestions/merge-into",
    summary="Import a duplicate suggestion into the followed author it matches",
    description=(
        "For a suggestion flagged `duplicate_of` an existing followed author: fold "
        "the suggested external OpenAlex profile into that author (reassign its "
        "papers, record its id as an alias) instead of following it as a new "
        "person. Foreground write via run_write_unit."
    ),
)
def merge_suggestion_into_endpoint(
    req: MergeSuggestionRequest,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    from alma.application.author_merge import import_suggested_author
    from alma.core.db_write import run_write_unit

    result = run_write_unit(
        db,
        lambda: import_suggested_author(db, req.primary_author_id, req.openalex_id),
        label="import_suggested_author",
    )
    if not result.get("success"):
        raise HTTPException(status_code=404, detail=f"Merge failed: {result.get('reason')}")
    return result


class NotDuplicateRequest(BaseModel):
    openalex_id: str


@router.post(
    "/suggestions/not-duplicate",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Mark a flagged duplicate suggestion as NOT a duplicate",
    description=(
        "The user says a suggestion flagged `duplicate_of` is actually a different "
        "person. Records the OpenAlex id so it's no longer flagged — it returns to "
        "the normal 'follow a new author' rail instead of being suppressed. "
        "Foreground write via run_write_unit."
    ),
)
def mark_suggestion_not_duplicate_endpoint(
    req: NotDuplicateRequest,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    from alma.core.db_write import run_write_unit

    oid = (req.openalex_id or "").strip().lower()
    if not oid:
        raise HTTPException(status_code=400, detail="openalex_id required")

    def _persist() -> None:
        db.execute(
            "INSERT OR IGNORE INTO author_suggestion_not_duplicate (openalex_id, created_at) "
            "VALUES (?, datetime('now'))",
            (oid,),
        )

    run_write_unit(db, _persist, label="suggestion_not_duplicate")


@router.post(
    "/suggestions/reject",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Reject an author suggestion",
    description="Records a negative signal for this OpenAlex author so they are suppressed from future /authors/suggestions responses.",
)
def reject_author_suggestion(
    req: RejectSuggestionRequest,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    from alma.application.gap_radar import record_missing_author_remove
    from alma.core.db_write import run_write_unit

    def _persist() -> None:
        # Serialized write unit (writer gate + BEGIN IMMEDIATE + lock retry);
        # a retry re-issues the INSERT on a clean transaction (no dup row).
        record_missing_author_remove(
            db, req.openalex_id, suggestion_bucket=req.suggestion_bucket
        )

    try:
        run_write_unit(db, _persist, label="reject_author_suggestion")
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as e:
        raise_internal("Failed to reject author suggestion", e)


class TrackFollowSuggestionRequest(BaseModel):
    openalex_id: str = Field(..., min_length=1, description="OpenAlex author ID of the followed suggestion")
    suggestion_bucket: str | None = Field(
        default=None,
        description="Originating rail bucket label (see RejectSuggestionRequest).",
    )


@router.post(
    "/suggestions/track-follow",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Log a rail-originated author follow for outcome calibration",
    description=(
        "Fire-and-forget call from the Suggested Authors rail after a "
        "follow succeeds, so per-bucket outcome calibration can attribute "
        "the positive event to the bucket that surfaced the author. The "
        "actual follow write goes through the existing follow / author-create "
        "routes — this is the calibration log only."
    ),
)
def track_followed_suggestion(
    req: TrackFollowSuggestionRequest,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    from alma.application.gap_radar import record_followed_from_suggestion
    from alma.core.db_write import run_write_unit

    def _persist() -> None:
        record_followed_from_suggestion(db, req.openalex_id, req.suggestion_bucket)

    try:
        run_write_unit(db, _persist, label="track_followed_suggestion")
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as e:
        raise_internal("Failed to log followed suggestion", e)


# ----------------------------------------------------------------------
# D12 Phase C — refresh the two network-backed suggestion buckets
# ----------------------------------------------------------------------

@router.post(
    "/follow-from-paper",
    response_model=AuthorFollowFromPaperResponse,
    summary="Follow an author directly from a paper card",
)
def follow_author_from_paper(
    payload: AuthorFollowFromPaperRequest,
    db: sqlite3.Connection = Depends(get_db),
    _user: dict = Depends(get_current_user),
):
    """Follow an author named on a paper card; no network in the request.

    Fast path (the common case): the paper's own authorship gives the author's
    OpenAlex id, so the follow is written at once and the identity enrichment
    runs later in the background. Otherwise the follow runs as ONE background
    job (`_follow_author_from_paper_lookup`): it resolves the paper and the
    author first, then writes the follow; the answer carries the job
    (``lookup``) and no author yet (ledger 106 step 6d).
    """
    try:
        paper_row = db.execute("SELECT id, title FROM papers WHERE id = ?", (payload.paper_id,)).fetchone()
        if not paper_row:
            raise HTTPException(status_code=404, detail="Paper not found")
        requested_author_name = str(payload.author_name or "").strip()
        if not requested_author_name:
            raise HTTPException(status_code=422, detail="author_name cannot be empty")

        authorship = _best_publication_author_match(db, paper_id=payload.paper_id, author_name=requested_author_name)
        if authorship is not None and str(authorship["openalex_id"] or "").strip():
            return _persist_paper_author_follow(
                db,
                paper_id=payload.paper_id,
                requested_name=requested_author_name,
                authorship=authorship,
                resolution=None,
                matched_via="paper_authorship",
            )
        return AuthorFollowFromPaperResponse(
            author=None,
            matched_via=None,
            lookup=_schedule_follow_from_paper_lookup(payload.paper_id, requested_author_name),
        )
    except HTTPException:
        raise
    except Exception as e:
        raise_internal("Failed to follow author from paper", e)


def _schedule_follow_from_paper_lookup(paper_id: str, author_name: str) -> dict[str, Any]:
    """Run the follow whose author the paper does not identify yet as one background job in Activity."""
    from alma.api.scheduler import (
        activity_envelope,
        add_job_log,
        find_active_job,
        schedule_immediate,
        set_job_status,
    )

    operation_key = f"authors.follow_from_paper:{paper_id}:{_normalize_text(author_name)}"
    existing = find_active_job(operation_key)
    if existing:
        return activity_envelope(
            str(existing.get("job_id") or ""),
            status="already_running",
            operation_key=operation_key,
            message=f"Already following {author_name}",
        )
    job_id = f"author_follow_{uuid.uuid4().hex[:10]}"
    set_job_status(
        job_id,
        status="queued",
        operation_key=operation_key,
        trigger_source="user",
        started_at=utcnow().isoformat(),
        message=f"Following {author_name}: finding them first",
    )
    add_job_log(job_id, f"Queued follow of {author_name} from paper {paper_id}", step="queued")

    def _runner() -> dict:
        conn = open_db_connection()
        try:
            return _follow_author_from_paper_lookup(conn, paper_id, author_name, job_id=job_id)
        finally:
            conn.close()

    schedule_immediate(job_id, _runner)
    return _immediate_job_response(job_id, operation_key=operation_key, queued_message=f"Following {author_name}")


def _follow_author_from_paper_lookup(
    db: sqlite3.Connection, paper_id: str, author_name: str, *, job_id: str
) -> dict[str, Any]:
    """The follow's network part, in its job: resolve the paper, then the author, then follow.

    1. the paper through the paper resolver (its authorships may name the author
       with an OpenAlex id: then it is the fast path's follow);
    2. otherwise the author through THE identity ladder, with the paper's title
       as the sample; the one writer stores what it found;
    3. no stable id at all fails the job loudly with the reason.
    """
    from alma.api.scheduler import add_job_log
    from alma.openalex.client import upsert_work_sidecars

    paper_row = db.execute(
        "SELECT id, title, authors, abstract, doi, openalex_id, year, publication_date, journal, url FROM papers WHERE id = ?",
        (paper_id,),
    ).fetchone()
    if not paper_row:
        raise RuntimeError(f"Paper {paper_id} no longer exists")
    paper_resolution = resolve_paper_openalex_work(
        {
            **{
                key: str(paper_row[key] or "").strip()
                for key in ("id", "title", "authors", "abstract", "doi", "openalex_id", "publication_date", "journal", "url")
            },
            "year": paper_row["year"],
        }
    )
    resolved_work = paper_resolution.work or {}
    if resolved_work:
        def _persist_paper() -> None:
            db.execute(
                """
                UPDATE papers
                SET openalex_id = COALESCE(NULLIF(openalex_id, ''), ?),
                    doi = COALESCE(NULLIF(doi, ''), ?),
                    abstract = COALESCE(NULLIF(abstract, ''), ?),
                    year = COALESCE(year, ?),
                    publication_date = COALESCE(NULLIF(publication_date, ''), ?),
                    journal = COALESCE(NULLIF(journal, ''), ?),
                    authors = COALESCE(NULLIF(authors, ''), ?)
                WHERE id = ?
                """,
                (
                    str(resolved_work.get("openalex_id") or "").strip() or None,
                    str(resolved_work.get("doi") or "").strip() or None,
                    str(resolved_work.get("abstract") or "").strip() or None,
                    resolved_work.get("year"),
                    str(resolved_work.get("publication_date") or "").strip() or None,
                    str(resolved_work.get("journal") or "").strip() or None,
                    str(resolved_work.get("authors") or "").strip() or None,
                    paper_id,
                ),
            )
            upsert_work_sidecars(
                db,
                paper_id,
                work_id=str(resolved_work.get("openalex_id") or "") or None,
                topics=resolved_work.get("topics"),
                institutions=resolved_work.get("institutions"),
                authorships=resolved_work.get("authorships"),
                referenced_works=resolved_work.get("referenced_works"),
            )

        run_write_unit(db, _persist_paper, label="follow_from_paper:paper_enrich")
    add_job_log(
        job_id,
        f"Paper resolved: {'found' if resolved_work else 'not found'} ({paper_resolution.reason or 'no reason'})",
        step="paper_resolution",
        data={"openalex_id": resolved_work.get("openalex_id"), "source": paper_resolution.source},
    )

    authorship = _best_publication_author_match(db, paper_id=paper_id, author_name=author_name)
    if authorship is not None and str(authorship["openalex_id"] or "").strip():
        out = _persist_paper_author_follow(
            db, paper_id=paper_id, requested_name=author_name, authorship=authorship,
            resolution=None, matched_via="paper_openalex_work", job_id=job_id,
        )
        return out.model_dump()

    settings = _id_resolution_settings()
    resolution = resolve_author_identity(
        db,
        author_name=author_name,
        orcid=str((authorship["orcid"] if authorship else "") or "").strip() or None,
        sample_titles=[str(paper_row["title"] or "").strip()],
        use_semantic_scholar=settings["semantic_scholar_enabled"],
    )
    add_job_log(job_id, f"Author identity: {resolution.status} ({resolution.method})", step="identity_resolution",
                data=resolution.to_dict())
    if not (resolution.openalex_id or resolution.scholar_id or resolution.orcid):
        raise RuntimeError(f"Could not find a stable identity for {author_name} on this paper: {resolution.reason}")
    out = _persist_paper_author_follow(
        db, paper_id=paper_id, requested_name=author_name, authorship=authorship,
        resolution=resolution, matched_via="resolution", job_id=job_id,
    )
    return out.model_dump()


def _persist_paper_author_follow(
    db: sqlite3.Connection,
    *,
    paper_id: str,
    requested_name: str,
    authorship: Any,
    resolution: Any,
    matched_via: str,
    job_id: str | None = None,
) -> AuthorFollowFromPaperResponse:
    """Write the follow of a paper's author: one gated unit, then the post-commit work.

    ``resolution`` is None on the fast path (the paper's authorship gave the
    OpenAlex id); otherwise THE identity writer stores it on the row.
    ``job_id`` (the background follow) parents the works backfill in Activity.
    """
    matched_name = str((authorship["display_name"] if authorship else "") or requested_name).strip()
    if resolution is None:
        openalex_id = _norm_oaid(str(authorship["openalex_id"]))
        orcid = normalize_orcid(str(authorship["orcid"] or "")) if authorship["orcid"] else None
        scholar_id = None
    else:
        openalex_id = resolution.openalex_id
        orcid = resolution.orcid
        scholar_id = resolution.scholar_id
    primary_id = scholar_id or openalex_id or orcid
    now_iso = utcnow().isoformat()
    existing = _find_existing_author_row(
        db, author_id=primary_id, openalex_id=openalex_id, scholar_id=scholar_id, orcid=orcid
    )
    created = existing is None
    author_id = str(existing["id"] or "").strip() if existing else primary_id

    def _persist_follow() -> tuple[bool, bool]:
        if existing:
            db.execute(
                "UPDATE authors SET name = COALESCE(NULLIF(name, ''), ?), author_type = 'followed' WHERE id = ?",
                (matched_name, author_id),
            )
        else:
            db.execute(
                """
                INSERT INTO authors (
                    name, id, openalex_id, scholar_id, orcid,
                    id_resolution_status, id_resolution_reason, id_resolution_updated_at,
                    author_type, added_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'followed', ?)
                """,
                (
                    repair_display_text(matched_name or primary_id),
                    primary_id,
                    openalex_id,
                    scholar_id,
                    orcid,
                    "resolved_manual" if resolution is None else "unresolved",
                    "Followed from a paper: the paper's authorship names this OpenAlex author"
                    if resolution is None
                    else "Followed from a paper",
                    now_iso,
                    now_iso,
                ),
            )
        if resolution is not None:
            persist_identity_result(db, author_id, resolution)  # THE identity writer
        was_followed = db.execute(
            "SELECT 1 FROM followed_authors WHERE author_id = ? LIMIT 1", (author_id,)
        ).fetchone() is not None
        needs_sweep = _sync_follow_state(db, author_id, followed=True)
        # Clear any "missing author" negative signal (same connection and unit).
        try:
            feedback_author_id = _norm_oaid(openalex_id) if openalex_id else author_id
            if feedback_author_id:
                from alma.application.gap_radar import clear_missing_author_feedback

                clear_missing_author_feedback(db, feedback_author_id)
        except Exception:
            logger.debug("clear_missing_author_feedback skipped for %s", author_id, exc_info=True)
        return was_followed, needs_sweep

    already_followed, needs_hydration_sweep = run_write_unit(db, _persist_follow, label="follow_author_from_paper")

    # Post-commit (gate + write lock released).
    if needs_hydration_sweep or resolution is None:
        from alma.services.author_hydrate import schedule_pending_author_hydration_sweep

        schedule_pending_author_hydration_sweep(reason="author_follow", target_author_ids=[author_id])
    if not already_followed:
        schedule_followed_author_historical_backfill(
            author_id,
            trigger="paper_author_follow",
            parent_job_id=job_id,
            identity_checked=resolution is not None,
        )
    # One Activity entry per follow: the fast path records the action row; the
    # background follow IS its job row, so the line goes into that job's log.
    followed_message = f"Followed {matched_name} from paper {paper_id}"
    if job_id:
        from alma.api.scheduler import add_job_log

        add_job_log(
            job_id,
            followed_message,
            step="followed",
            data={"author_id": author_id, "created": created, "matched_via": matched_via},
        )
    else:
        _log_author_action(
            db,
            "follow_from_paper",
            followed_message,
            author_id=author_id,
            data={"created": created, "matched_via": matched_via},
        )
    author_data = authors_app.get_author(db, author_id)
    if author_data is None:
        raise RuntimeError(f"Author {author_id} could not be loaded after the follow")
    return AuthorFollowFromPaperResponse(
        author=_author_response_from_data(author_data),
        created=created,
        already_followed=already_followed,
        matched_via=matched_via,
    )


@router.post(
    "",
    response_model=AuthorCreateResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Add a new author",
    description=(
        "Follow an author by Google Scholar id, OpenAlex id or ORCID. The row is written at once; "
        "the identity lookup and the works backfill run in the background (`lookup`)."
    ),
)
def create_author(
    author: AuthorCreate,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Add (follow) an author from the ids a person typed; no network in the request.

    The row is written at once with the typed ids, followed, and logged in
    Activity; THE identity job then checks the ids, fills the rest and the
    profile, and starts the works backfill as its child (ledger 106 step 6d).
    An author who already has a row (any of the ids) is promoted to followed;
    only "already followed" is a 409, and it names the author.

    Example:
        ```bash
        curl -X POST http://localhost:8000/api/v1/authors \\
             -H "Content-Type: application/json" \\
             -d '{"orcid": "0000-0002-1825-0097"}'
        ```
    """
    try:
        clean = _normalized_identifiers(
            orcid=getattr(author, "orcid", None), openalex_id=author.openalex_id, scholar_id=author.scholar_id
        )
        if not clean:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Provide one of: scholar_id, openalex_id, or orcid")
        provided_name = (getattr(author, "name", None) or "").strip() or None
        primary_id = clean.get("scholar_id") or clean.get("openalex_id") or clean["orcid"]
        now_iso = utcnow().isoformat()

        def _persist_create() -> tuple[str, bool, bool]:
            """Insert or promote; returns (author_id, was_promoted, needs_sweep)."""
            existing_row = _find_existing_author_row(
                db,
                author_id=primary_id,
                openalex_id=clean.get("openalex_id"),
                scholar_id=clean.get("scholar_id"),
                orcid=clean.get("orcid"),
            )
            if existing_row is not None:
                existing_id = str(existing_row["id"])
                already_followed = db.execute(
                    "SELECT 1 FROM followed_authors WHERE author_id = ? LIMIT 1", (existing_id,)
                ).fetchone() is not None
                if already_followed:
                    raise HTTPException(
                        status_code=status.HTTP_409_CONFLICT,
                        detail=f"You already follow {existing_row['name'] or existing_id}",
                    )
                return existing_id, True, _sync_follow_state(db, existing_id, followed=True)
            db.execute(
                """
                INSERT INTO authors (
                    name, id, openalex_id, scholar_id, orcid,
                    id_resolution_status, id_resolution_reason, id_resolution_updated_at,
                    author_type, added_at
                )
                VALUES (?, ?, ?, ?, ?, 'unresolved', ?, ?, 'followed', ?)
                """,
                (
                    provided_name or primary_id,  # a placeholder the identity writer replaces
                    primary_id,
                    clean.get("openalex_id"),
                    clean.get("scholar_id"),
                    clean.get("orcid"),
                    "Added; looking the author up in the background",
                    now_iso,
                    now_iso,
                ),
            )
            return primary_id, False, _sync_follow_state(db, primary_id, followed=True)

        author_id, was_promoted, needs_hydration_sweep = run_write_unit(db, _persist_create, label="create_author")
        if needs_hydration_sweep:
            from alma.services.author_hydrate import schedule_pending_author_hydration_sweep

            schedule_pending_author_hydration_sweep(reason="author_follow", target_author_ids=[author_id])

        row = db.execute("SELECT * FROM authors WHERE id = ?", (author_id,)).fetchone()
        name = str(row["name"] or author_id)
        action_job_id = f"author_action_{uuid.uuid4().hex[:10]}"
        _log_author_action(
            db,
            "create",
            f"{'Author promoted to followed' if was_promoted else 'Author added'}: {name}",
            author_id=author_id,
            job_id=action_job_id,
            data={"promoted": was_promoted, **clean},
        )
        # THE identity job: checks the typed ids, fills the rest, then the works backfill (its child).
        lookup = _schedule_identity_lookup(
            author_id, author_name=name, parent_job_id=action_job_id, then_backfill=True
        )
        return AuthorCreateResponse(
            id=author_id,
            name=name,
            added_at=row["added_at"],
            publication_count=0,
            author_type="followed",
            openalex_id=row["openalex_id"],
            scholar_id=row["scholar_id"],
            orcid=row["orcid"],
            id_resolution_status=row["id_resolution_status"],
            id_resolution_reason=row["id_resolution_reason"],
            lookup=lookup,
        )
    except HTTPException:
        raise
    except Exception as e:
        label = (
            (getattr(author, "name", None) or "").strip()
            or (author.openalex_id or "").strip()
            or (getattr(author, "orcid", None) or "").strip()
            or (author.scholar_id or "").strip()
            or "author"
        )
        raise_internal(f"Failed to add author '{label}'", e)


@router.get(
    "/needs-attention",
    summary="Authors whose identity / refresh needs manual attention",
    description=(
        "Surface authors that the automatic resolver couldn't finish: "
        "ambiguous name-based matches, OpenAlex 404s, last-refresh errors. "
        "Each row carries a human-readable reason + suggested next action "
        "so the UI can render a direct fix button."
    ),
)
def list_authors_needs_attention(
    limit: int = Query(50, ge=1, le=500),
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Return the rows the user should look at manually.

    Shape per row: ``{author_id, author_name, reason_code, reason_text,
    suggested_action, confidence, updated_at, openalex_id}``. The UI
    consumes `reason_code` to pick an icon/tone and `suggested_action`
    to label the fix button. Keep it sorted by severity (error first,
    then no_match, then needs_manual_review, then missing-openalex-on-
    followed), within each bucket by most-recently-seen.
    """
    from alma.services import author_attention

    total, rows = author_attention.needs_attention_page(db, limit=limit)
    return {"total": total, "items": rows}


def _normalized_identifiers(
    *, orcid: str | None, openalex_id: str | None, scholar_id: str | None
) -> dict[str, str]:
    """The identifiers a person typed, normalized; blank ones absent; malformed ones a 422.

    No network: whether OpenAlex knows the id is the identity job's answer
    (a dead id becomes "OpenAlex has no author …" on the author), not the
    request's (ledger 106 step 6d).
    """
    clean: dict[str, str] = {}
    if (orcid or "").strip():
        normalized = normalize_orcid(orcid)
        if not normalized:
            raise HTTPException(
                status_code=422,
                detail=f"'{orcid.strip()}' is not an ORCID iD (0000-0000-0000-0000).",
            )
        clean["orcid"] = normalized
    if (openalex_id or "").strip():
        normalized = normalize_openalex_id(openalex_id)
        if not re.fullmatch(r"A\d+", normalized):
            raise HTTPException(
                status_code=422,
                detail=f"'{openalex_id.strip()}' is not an OpenAlex author ID (A1234567890).",
            )
        clean["openalex_id"] = normalized
    if (scholar_id or "").strip():
        clean["scholar_id"] = scholar_id.strip()
    return clean


def _validated_manual_identifiers(
    db: sqlite3.Connection,
    author_id: str,
    *,
    orcid: str | None,
    openalex_id: str | None,
    scholar_id: str | None,
) -> dict[str, str]:
    """The identifiers a person typed, normalized and safe to write (no network).

    Blank fields are absent. Anything malformed is a 422, because storing it
    would mark the author resolved with no identity behind it (a bad ORCID
    normalizes to NULL). An ORCID or OpenAlex id another author already holds
    is a 409 that names them: the way out is a merge, not a second owner. A
    removed row holds nothing the user can see, so its claim is released by
    `_release_from_removed` in the write, unless a merge made the id an alias.
    """
    from alma.application.author_merge import ensure_alt_identifiers_table

    clean = _normalized_identifiers(orcid=orcid, openalex_id=openalex_id, scholar_id=scholar_id)
    for column, label in (("orcid", "ORCID"), ("openalex_id", "OpenAlex ID")):
        value = clean.get(column)
        if not value:
            continue
        owner = db.execute(
            f"""
            SELECT name FROM authors
            WHERE lower(trim({column})) = lower(?)
              AND id != ?
              AND COALESCE(status, 'active') != 'removed'
            LIMIT 1
            """,  # noqa: S608 — column comes from the literal tuple above
            (value, author_id),
        ).fetchone()
        if owner:
            raise HTTPException(
                status_code=409,
                detail=f"{label} {value} already belongs to {owner['name']}. Merge the two authors instead.",
            )
    openalex_value = clean.get("openalex_id")
    if openalex_value:
        ensure_alt_identifiers_table(db)
        alias_owner = db.execute(
            """
            SELECT a.name FROM author_alt_identifiers alt
            JOIN authors a ON a.id = alt.primary_author_id
            WHERE lower(alt.alt_openalex_id) = lower(?) AND a.id != ?
            LIMIT 1
            """,
            (openalex_value, author_id),
        ).fetchone()
        if alias_owner:
            raise HTTPException(
                status_code=409,
                detail=f"OpenAlex ID {openalex_value} was merged into {alias_owner['name']}.",
            )
    return clean


def _release_from_removed(db: sqlite3.Connection, author_id: str, clean: dict[str, str]) -> None:
    """Clear a soft-removed row's claim on identifiers now going to `author_id`.

    The unique indexes cover removed rows, and the validator lets their claim
    through. RAW: runs inside the caller's write unit, before the write.
    """
    for column in ("orcid", "openalex_id"):
        value = clean.get(column)
        if value:
            db.execute(
                f"""
                UPDATE authors SET {column} = NULL
                WHERE lower(trim({column})) = lower(?) AND id != ? AND status = 'removed'
                """,  # noqa: S608 — column comes from the literal tuple above
                (value, author_id),
            )


class SetIdentifiersRequest(BaseModel):
    """Manual paste of authoritative identifiers for an author who
    failed automatic resolution. Any subset is accepted; absent fields
    are left unchanged. ORCID + OpenAlex + Scholar IDs are normalized
    server-side (URL prefix stripped, lowercased)."""

    orcid: str | None = Field(default=None, description="ORCID iD (with or without https prefix)")
    openalex_id: str | None = Field(default=None, description="OpenAlex author ID (A1234… or full URL)")
    scholar_id: str | None = Field(default=None, description="Google Scholar user id")


@router.post(
    "/{author_id}/identifiers",
    summary="Manually set authoritative identifiers for an author",
    description=(
        "Used by the Authors Needs-Attention 'Add identifier' action. "
        "Updates ORCID / OpenAlex / Scholar id on the row, sets "
        "id_resolution_status='resolved_manual', and clears any "
        "previous needs-attention reason. Subsequent refreshes use the "
        "provided OpenAlex id directly without re-running the resolver."
    ),
)
def set_author_identifiers(
    author_id: str,
    body: SetIdentifiersRequest,
    db: sqlite3.Connection = Depends(get_db),
    _user: dict = Depends(get_current_user),
):
    from alma.services.author_hydrate import (
        enqueue_pending_author_hydration,
        schedule_pending_author_hydration_sweep,
    )

    row = db.execute("SELECT id, openalex_id FROM authors WHERE id = ?", (author_id,)).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Author not found")

    clean = _validated_manual_identifiers(
        db,
        author_id,
        orcid=body.orcid,
        openalex_id=body.openalex_id,
        scholar_id=body.scholar_id,
    )
    if not clean:
        raise HTTPException(status_code=400, detail="No identifiers supplied")
    updates = [f"{column} = ?" for column in clean]  # keys are this function's literals
    params: list[object] = list(clean.values())

    now = utcnow().isoformat()
    updates.extend([
        "id_resolution_status = ?",
        "id_resolution_method = ?",
        "id_resolution_confidence = ?",
        "id_resolution_reason = ?",
        "id_resolution_updated_at = ?",
    ])
    params.extend([
        "resolved_manual",
        "manual_paste",
        1.0,
        "User-supplied identifiers",
        now,
    ])
    params.append(author_id)

    # One atomic, serialized write unit for the single identifier UPDATE.
    # `params` is fully built above (once), so re-running the unit on a lock
    # retry simply re-issues the same statement — idempotent.
    def _persist() -> None:
        _release_from_removed(db, author_id, clean)
        db.execute(
            f"UPDATE authors SET {', '.join(updates)} WHERE id = ?",
            params,
        )
        # A new identifier is the author equivalent of a paper insert: it joins
        # the hydration lane now, the same as a follow or a merge.
        enqueue_pending_author_hydration(
            db, author_id, priority="high", reason="manual_identifiers"
        )

    run_write_unit(db, _persist, label="set_author_identifiers")
    schedule_pending_author_hydration_sweep(
        reason="manual_identifiers", target_author_ids=[author_id]
    )
    action_job_id = f"author_action_{uuid.uuid4().hex[:10]}"
    _log_author_action(
        db,
        "set_identifiers",
        f"Set manual identifiers for author {author_id}",
        author_id=author_id,
        job_id=action_job_id,
        data={
            "orcid": body.orcid,
            "openalex_id": body.openalex_id,
            "scholar_id": body.scholar_id,
        },
    )

    # Read-back for the response — OUTSIDE the unit (reads need no gate).
    refreshed = db.execute(
        "SELECT id, name, openalex_id, orcid, scholar_id, id_resolution_status FROM authors WHERE id = ?",
        (author_id,),
    ).fetchone()
    return {
        "author_id": author_id,
        "openalex_id": refreshed["openalex_id"],
        "orcid": refreshed["orcid"],
        "scholar_id": refreshed["scholar_id"],
        "id_resolution_status": refreshed["id_resolution_status"],
        # The identity job checks what was typed (a dead id is flagged on the
        # author) and fills the rest; the dialog waits for it.
        "lookup": _schedule_identity_lookup(
            author_id, author_name=refreshed["name"] or author_id, parent_job_id=action_job_id
        ),
    }


class MergeProfilesRequest(BaseModel):
    """Body for `POST /authors/{primary_id}/merge-profiles`. Each
    `alt_author_ids` entry is an `authors.id` value (NOT an OpenAlex
    ID) so the frontend can pass through `alt_profiles[].author_id`
    from the needs-attention payload directly. `alt_openalex_ids`
    absorbs identities with NO local row (suggestion-rail duplicates):
    papers reattach + the id is recorded as an alias of the primary.
    At least one of the two lists must be non-empty."""

    alt_author_ids: list[str] = Field(default_factory=list)
    alt_openalex_ids: list[str] = Field(default_factory=list)
    field_choices: dict[str, dict[str, str]] = Field(default_factory=dict)


@router.post(
    "/{author_id}/merge-profiles",
    summary="Merge alt OpenAlex profiles into a primary author",
    description=(
        "Used by the Authors Needs-Attention 'Review profiles' dialog "
        "to collapse multiple OpenAlex IDs that represent the same "
        "human into one canonical row. For each alt: papers reattach "
        "to the primary's openalex_id, the alt's followed_authors / "
        "feed_monitors entries are dropped, the alt row is soft-removed "
        "(D3 lifecycle), and an `author_alt_identifiers` row records the "
        "alias so suggestion-rail dedup never resurfaces it."
    ),
)
def merge_author_profiles_route(
    author_id: str,
    body: MergeProfilesRequest,
    db: sqlite3.Connection = Depends(get_db),
    _user: dict = Depends(get_current_user),
):
    from alma.application.author_merge import merge_author_profiles

    if not body.alt_author_ids and not body.alt_openalex_ids:
        raise HTTPException(
            status_code=400,
            detail="Provide at least one of alt_author_ids or alt_openalex_ids",
        )

    # One job id ties the application-layer per-alt audit logs (emitted by
    # merge_author_profiles post-commit) and the user-facing Activity status
    # row below into a SINGLE Activity entry.
    job_id = f"author_merge_{uuid.uuid4().hex[:10]}"

    def _do_merge() -> dict:
        # The merge is one atomic transaction, serialized behind the writer
        # gate (run_write_unit: BEGIN IMMEDIATE + lock retry), so a retry
        # safely re-runs the whole thing. ValueError (validation) is
        # non-lock and propagates at once.
        return merge_author_profiles(
            db,
            author_id,
            body.alt_author_ids,
            alt_openalex_ids=body.alt_openalex_ids,
            field_choices=body.field_choices,
            job_id=job_id,
        )

    try:
        summary = run_write_unit(db, _do_merge, label="merge_author_profiles")
    except MergeRefused as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise_internal(f"Failed to merge profiles into {author_id}", exc)

    # Surface the merge in the Activity list. The rich per-alt audit lines
    # are already logged by the application layer under this same job_id;
    # here we add the completed status row (its headline status line) so the
    # merge appears as one coherent Activity entry.
    _log_author_action(
        db,
        "merge",
        (
            f"Merged {summary['alts_processed']} profile(s) into {author_id}: "
            f"{summary['papers_reassigned']} papers reassigned, "
            f"{len(summary['conflicts'])} conflict(s) to review"
        ),
        author_id=author_id,
        data={
            "alts_processed": summary["alts_processed"],
            "papers_reassigned": summary["papers_reassigned"],
            "conflicts": summary["conflicts"],
        },
        job_id=job_id,
    )
    return summary


@router.get(
    "/{author_id}/merges",
    summary="Profiles merged into this author, newest first",
)
def list_author_merges_endpoint(
    author_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    from alma.application.author_merge_ledger import list_author_merges

    return {"merges": list_author_merges(db, author_id)}


@router.post(
    "/merges/{merge_id}/undo",
    summary="Take one author merge back",
    description=(
        "Returns the papers, Feed rows, follow and evidence the merge moved, removes "
        "the alias, and records 'not the same person', which can be removed later. "
        "409 when the survivor was itself merged or removed since. Merges made before "
        "the ledger have no row here."
    ),
)
def undo_author_merge_endpoint(
    merge_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    from alma.application.author_merge import MergeRefused
    from alma.application.author_merge_ledger import undo_author_merge

    try:
        result = run_write_unit(db, lambda: undo_author_merge(db, merge_id), label="undo_author_merge")
    except MergeRefused as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    _log_author_action(
        db,
        "merge_undo",
        f"Undid a merge: {result['papers_returned']} papers returned to {result['alt_openalex_id']}",
        author_id=result["primary_author_id"],
        data=result,
    )
    return result


class ResolveConflictRequest(BaseModel):
    """Body for `POST /authors/conflicts/{conflict_id}/resolve`.
    `choice` = which side wins ('primary' or 'alt'). When 'alt' wins,
    the primary author row's column gets overwritten with the alt's
    value before the conflict is marked resolved. `dismiss` skips
    both — the conflict goes away without changing the row."""

    choice: str = Field(..., pattern="^(primary|alt|dismiss)$")


@router.post(
    "/conflicts/{conflict_id}/resolve",
    summary="Resolve a merge conflict by picking one side or dismissing",
)
def resolve_merge_conflict(
    conflict_id: str,
    body: ResolveConflictRequest,
    db: sqlite3.Connection = Depends(get_db),
    _user: dict = Depends(get_current_user),
):
    from alma.application.author_merge import ensure_alt_identifiers_table

    ensure_alt_identifiers_table(db)
    row = db.execute(
        "SELECT id, primary_author_id, field, primary_value, alt_value, status "
        "FROM author_merge_conflicts WHERE id = ?",
        (conflict_id,),
    ).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Conflict not found")
    if row["status"] != "unresolved":
        raise HTTPException(status_code=400, detail=f"Conflict already {row['status']}")

    # Decide the outcome up front (pure compute on the already-read row);
    # the field allowlist + 400 are control-flow, kept OUTSIDE the unit.
    now = utcnow().isoformat()
    target_field: str | None = None
    new_value: object = None
    if body.choice == "primary":
        new_status = "resolved_keep_primary"
    elif body.choice == "alt":
        # When 'alt' wins, overwrite the primary author's column with the
        # alt's value. Field is allowlisted — only hard-identifier columns
        # get into author_merge_conflicts in the first place.
        field = str(row["field"])
        if field not in {"orcid", "scholar_id", "semantic_scholar_id"}:
            raise HTTPException(status_code=400, detail=f"Unknown conflict field: {field}")
        target_field = field
        new_value = row["alt_value"]
        if field == "orcid":
            # Same refusal as a typed ORCID: another author may hold this one.
            new_value = _validated_manual_identifiers(
                db,
                str(row["primary_author_id"]),
                orcid=row["alt_value"],
                openalex_id=None,
                scholar_id=None,
            )["orcid"]
        new_status = "resolved_use_alt"
    else:
        new_status = "dismissed"

    # One atomic write unit: apply the chosen value to the primary (only when
    # 'alt' won) AND mark the conflict resolved together, serialized behind
    # the writer gate.
    def _persist() -> None:
        if target_field == "orcid":
            _release_from_removed(db, str(row["primary_author_id"]), {"orcid": new_value})
        if target_field is not None:
            db.execute(
                f"UPDATE authors SET {target_field} = ? WHERE id = ?",  # noqa: S608 — allowlist above
                (new_value, row["primary_author_id"]),
            )
        db.execute(
            "UPDATE author_merge_conflicts SET status = ?, resolved_at = ? WHERE id = ?",
            (new_status, now, conflict_id),
        )

    run_write_unit(db, _persist, label="resolve_merge_conflict")
    _log_author_action(
        db,
        "resolve_conflict",
        f"Resolved merge conflict {conflict_id}: {new_status}",
        author_id=str(row["primary_author_id"]),
        data={"conflict_id": conflict_id, "choice": body.choice, "status": new_status},
    )
    return {
        "conflict_id": conflict_id,
        "status": new_status,
        "primary_author_id": row["primary_author_id"],
    }


class NotSamePersonRequest(BaseModel):
    """Body for `POST /authors/{id}/not-same-person`: the `authors.id` values
    the user says are different people from the path author."""

    alt_author_ids: list[str] = Field(..., min_length=1)


@router.post(
    "/{author_id}/not-same-person",
    summary="Record that authors sharing a name are different people",
    description=(
        "The other answer to a split-profile warning, next to merge. Stores the "
        "unordered pair in `author_merge_rejections` (D17: permanent), so neither "
        "the warning nor any dedup detector proposes it again."
    ),
)
def not_same_person(
    author_id: str,
    body: NotSamePersonRequest,
    db: sqlite3.Connection = Depends(get_db),
    _user: dict = Depends(get_current_user),
):
    from alma.application.author_merge import reject_author_pair

    alt_ids = [alt for alt in dict.fromkeys(body.alt_author_ids) if alt != author_id]
    if not alt_ids:
        raise HTTPException(status_code=400, detail="An author cannot be rejected against itself")
    placeholders = ",".join("?" for _ in [author_id, *alt_ids])
    known = {
        row["id"]
        for row in db.execute(
            f"SELECT id FROM authors WHERE id IN ({placeholders})",  # noqa: S608 — placeholders only
            (author_id, *alt_ids),
        ).fetchall()
    }
    if len(known) != len(alt_ids) + 1:
        raise HTTPException(status_code=404, detail="Author not found")

    def _persist() -> None:
        for alt_id in alt_ids:
            reject_author_pair(db, author_id, alt_id)

    run_write_unit(db, _persist, label="not_same_person")
    _log_author_action(
        db,
        "not_same_person",
        f"Marked {author_id} as a different person from {len(alt_ids)} author(s)",
        author_id=author_id,
        data={"alt_author_ids": alt_ids},
    )
    return {"author_id": author_id, "rejected": alt_ids}


@router.get(
    "/{author_id}/not-same-person",
    summary="The authors this one was marked as a different person from",
)
def list_not_same_person(
    author_id: str,
    db: sqlite3.Connection = Depends(get_db),
    _user: dict = Depends(get_current_user),
):
    from alma.application.author_merge import rejected_partners

    return {"author_id": author_id, "rejected": rejected_partners(db, author_id)}


@router.delete(
    "/{author_id}/not-same-person/{alt_author_id}",
    summary="Undo a not-the-same-person verdict",
    description="The pair can be merged again, and split-profile warnings may ask about it again.",
)
def undo_not_same_person(
    author_id: str,
    alt_author_id: str,
    db: sqlite3.Connection = Depends(get_db),
    _user: dict = Depends(get_current_user),
):
    from alma.application.author_merge import undo_merge_rejection

    undone = run_write_unit(
        db, lambda: undo_merge_rejection(db, author_id, alt_author_id), label="undo_not_same_person"
    )
    if not undone:
        raise HTTPException(status_code=404, detail="That pair is not marked as different people")
    _log_author_action(
        db,
        "undo_not_same_person",
        f"Undid not-the-same-person for {author_id} and {alt_author_id}",
        author_id=author_id,
        data={"alt_author_id": alt_author_id},
    )
    return {"author_id": author_id, "alt_author_id": alt_author_id}


@router.post(
    "/{author_id}/discover-aliases",
    summary="Discover OpenAlex split profiles via ORCID",
    description=(
        "Looks up the author's ORCID on OpenAlex and queries every "
        "OpenAlex author profile sharing that ORCID. ORCID is "
        "person-level and verified, so co-occurrence is high-"
        "confidence evidence of a split profile. Runs as a background "
        "job in Activity (one per author); its result carries the alias "
        "list for the user to merge via /merge-profiles. Read-only — "
        "does not modify any rows."
    ),
)
def discover_author_aliases(
    author_id: str,
    db: sqlite3.Connection = Depends(get_db),
    _user: dict = Depends(get_current_user),
):
    """Find this author's split OpenAlex profiles, as a background job (no provider call in the request).

    The request checks the author and its OpenAlex id; the job asks OpenAlex
    and annotates each alias (merge by row or by id, or refused). A failed
    OpenAlex lookup fails the job with the reason: nothing was checked.
    """
    from alma.api.scheduler import (
        activity_envelope,
        add_job_log,
        find_active_job,
        schedule_immediate,
        set_job_status,
    )
    from alma.application.author_merge import (
        annotate_discovered_aliases,
        discover_aliases_via_orcid,
    )

    row = db.execute(
        "SELECT id, name, openalex_id FROM authors WHERE id = ?", (author_id,),
    ).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Author not found")
    primary_oid = str(row["openalex_id"] or "").strip()
    if not primary_oid:
        raise HTTPException(
            status_code=400,
            detail="Author has no OpenAlex ID — set one first via /identifiers",
        )
    name = str(row["name"] or author_id)
    operation_key = f"authors.discover_aliases:{normalize_author_id(author_id)}"
    existing = find_active_job(operation_key)
    if existing:
        return activity_envelope(
            str(existing.get("job_id") or ""), status="already_running", operation_key=operation_key,
            message=f"Already looking for other profiles of {name}",
        )
    job_id = f"author_discover_aliases_{uuid.uuid4().hex[:10]}"
    set_job_status(job_id, status="queued", operation_key=operation_key, trigger_source="user",
                   started_at=utcnow().isoformat(), message=f"Looking for other profiles of {name}")

    def _runner() -> dict:
        summary = discover_aliases_via_orcid(primary_oid)  # network first, no connection held
        if summary.get("lookup_error"):
            raise RuntimeError(f"Could not ask OpenAlex: {summary['lookup_error']}. Nothing was checked, try again.")
        conn = open_db_connection()
        try:
            summary["aliases"] = annotate_discovered_aliases(conn, author_id, summary["aliases"])
        finally:
            conn.close()
        summary["primary_author_id"] = author_id
        summary["primary_display_name"] = name
        add_job_log(job_id, f"ORCID aliases for {name}: {len(summary['aliases'])}", step="discover_aliases",
                    data={"orcid": summary.get("orcid"), "count": len(summary["aliases"])})
        return summary

    schedule_immediate(job_id, _runner)
    return _immediate_job_response(
        job_id, operation_key=operation_key, queued_message=f"Looking for other profiles of {name}"
    )


@router.get(
    "/merge-candidates",
    summary="List pending author merge candidates (the review queue)",
    description=(
        "The duplicate author pairs the scan recorded and that haven't been merged "
        "yet — each with both names, its `source` ('orcid'/'name') + `confidence`, "
        "and the number of papers the merge would reassign. Drives the Merge card's "
        "review dialog. Defined before /{author_id} so the static path isn't shadowed."
    ),
)
def list_merge_candidates_endpoint(
    limit: int = Query(200, ge=1, le=1000),
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    from alma.application.author_merge import list_merge_candidates

    return {"candidates": list_merge_candidates(db, limit=limit)}


@router.post(
    "/merge-candidates/{candidate_id}/reject",
    summary="Reject one merge suggestion (permanent — never resurfaced)",
    description=(
        "The user says 'these two are NOT the same person'. Records a permanent "
        "rejection of the unordered author pair and drops the candidate, so every "
        "future scan skips it. Foreground write through the request's gated "
        "connection (run_write_unit)."
    ),
)
def reject_merge_candidate_endpoint(
    candidate_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    from alma.application.author_merge import reject_merge_candidate
    from alma.core.db_write import run_write_unit

    result = run_write_unit(
        db, lambda: reject_merge_candidate(db, candidate_id), label="reject_merge_candidate"
    )
    if not result.get("success"):
        raise HTTPException(status_code=404, detail="Merge candidate not found")
    return result


@router.post(
    "/merge-candidates/{candidate_id}/merge",
    summary="Apply one merge suggestion (the per-row ✓ Merge)",
    description=(
        "Merge this candidate's alt → primary (richer/followed profile wins, the "
        "other's papers reassigned) and consume the candidate. Destructive, not "
        "reversed automatically. Foreground write through the request's gated "
        "connection (run_write_unit)."
    ),
)
def merge_one_candidate_endpoint(
    candidate_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    from alma.application.author_merge import merge_one_candidate
    from alma.core.db_write import run_write_unit

    result = run_write_unit(
        db, lambda: merge_one_candidate(db, candidate_id), label="merge_one_candidate"
    )
    if not result.get("success"):
        raise HTTPException(status_code=404, detail="Merge candidate not found")
    return result


@router.delete(
    "/{author_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Delete an author",
    description=(
        "Permanently delete an author, keeping every paper in the Library or "
        "touched by the user. Only plain tracked papers no other author covers "
        "go with them."
    ),
)
def delete_author(
    author_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Delete an author and the corpus papers nobody else has a claim on.

    Args:
        author_id: ID of the author to delete

    Raises:
        HTTPException: If author is not found

    Example:
        ```bash
        curl -X DELETE http://localhost:8000/api/v1/authors/abc123xyz
        ```
    """
    runner = OperationRunner(db)
    try:
        def _handler(_ctx):
            deleted = authors_app.delete_author(db, author_id)
            if deleted is None:
                return OperationOutcome(status="noop", message=f"Author {author_id} not found", result={"author_id": author_id})
            return OperationOutcome(
                status="completed",
                message=f"Deleted author {author_id}",
                result={"author_id": author_id, "name": deleted["name"]},
            )

        op = runner.run(
            operation_key=f"authors.delete:{author_id}",
            handler=_handler,
            trigger_source="user",
            actor=str(user.get("username") or "api_user"),
            write_unit=True,
        )
        if op["status"] == "noop":
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Author with ID {author_id} not found",
            )
    except HTTPException:
        raise
    except Exception as e:
        raise_internal(f"Failed to delete author {author_id}", e)


@router.post(
    "/{author_id}/remove",
    summary="Soft-remove an author",
    description=(
        "Soft-remove an author (status='removed', D3): the row + provenance stay "
        "for the Corpus explorer and Discovery's negative signal, and it drops out "
        "of active author views. Reversible. This is the normal-flow removal (e.g. "
        "the suggestion-detail Delete, alongside the suggestion dismiss); the hard "
        "DELETE is reserved for explicit purges."
    ),
)
def remove_author(
    author_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    from alma.application.author_lifecycle import soft_remove_author

    followed = db.execute(
        "SELECT 1 FROM followed_authors WHERE author_id = ? LIMIT 1", (author_id,)
    ).fetchone()
    if followed is not None:
        raise HTTPException(status_code=409, detail="This author is followed. Unfollow them first.")

    try:
        # soft_remove_author is caller-owns-transaction; wrap it in one
        # serialized, atomic unit (D3 soft-remove: status='removed'). It is
        # idempotent, so a lock retry re-runs it cleanly.
        changed = run_write_unit(
            db,
            lambda: soft_remove_author(db, author_id, reason="manual remove (author detail)"),
            label="remove_author",
        )
        if changed:
            _log_author_action(
                db,
                "remove",
                f"Soft-removed author {author_id}",
                author_id=author_id,
            )
        return {"author_id": author_id, "status": "removed" if changed else "noop"}
    except Exception as e:
        raise_internal(f"Failed to remove author {author_id}", e)


class ResolveIdentifiersRequest(BaseModel):
    limit: int = 200
    only_unresolved: bool = True
    background: bool = True
    scope: str = Field(
        "corpus",
        description=(
            "Which authors to run resolution on: "
            "`library` (authors linked to Library papers), "
            "`followed` (followed authors only), "
            "`corpus` (every author row)."
        ),
    )


def _resolve_identifiers_bulk_optimized(
    db: sqlite3.Connection,
    authors: list[tuple[str, str]],
    job_id: str,
    max_workers: int = 10,
) -> dict:
    """Robust bulk identifier resolution using the shared author resolver.

    Per-unit contract (see `tasks/lessons.md` "Activity progress must push
    to operation_status"): every author iteration commits its own writes
    and pushes `set_job_status(processed=idx, total=total, current_author=...)`
    so the UI's progress bar advances live instead of waiting for the
    whole batch. Per-row try/except absorbs one bad author (OpenAlex 404,
    malformed name, …) without killing the batch.
    """
    import time

    from alma.api.scheduler import add_job_log, set_job_status

    total = len(authors)
    if total == 0:
        return {"total": 0, "resolved_auto": 0, "needs_manual_review": 0, "no_match": 0, "duplicate": 0, "error": 0}

    t0 = time.monotonic()
    summary = {
        "total": total,
        "resolved_auto": 0,
        "needs_manual_review": 0,
        "no_match": 0,
        "duplicate": 0,
        "error": 0,
        "enriched": 0,
        "elapsed_seconds": 0.0,
    }

    add_job_log(job_id, f"Resolving identifiers for {total} authors via shared resolver", step="id_resolution_start")
    set_job_status(job_id, status="running", processed=0, total=total)

    for idx, (author_id, author_name) in enumerate(authors, 1):
        try:
            # Network OUTSIDE the writer gate: identity resolution (OpenAlex /
            # Semantic Scholar / ORCID) + the sample-title read.
            resolution = resolve_author_identity(
                db,
                author_id=author_id,
                author_name=author_name,
                sample_titles=_get_author_sample_titles(db, author_id, limit=4),
                use_semantic_scholar=_id_resolution_settings()["semantic_scholar_enabled"],
            )

            # Gate this author's write window (BEGIN IMMEDIATE + writer gate);
            # THE identity writer refuses an OpenAlex id another author holds
            # and sends this one to review (it used to be checked here, again).
            with write_section(db, label="bulk id resolution"):
                written = persist_identity_result(db, author_id, resolution)
            if "openalex_id" in written["refused"]:
                summary["duplicate"] += 1
            else:
                if written["profile"] is not None:
                    summary["enriched"] += 1
                if written["status"] in ("resolved_auto", "needs_manual_review", "no_match", "error"):
                    summary[written["status"]] += 1  # error: a source could not be asked, retried later
        except Exception as exc:
            summary["error"] += 1
            try:
                # The failed unit already rolled back; record the error status
                # in its own gated write window.
                with write_section(db, label="bulk id resolution error"):
                    _set_resolution_status(db, author_id, "error", f"resolver error: {type(exc).__name__}: {exc}")
            except Exception:
                logger.debug("Failed to persist resolver error status", exc_info=True)
            if summary["error"] <= 10:
                add_job_log(
                    job_id,
                    f"Identifier resolution error for '{author_name}' ({author_id}): {type(exc).__name__}: {exc}",
                    level="ERROR",
                    step="id_resolution_error",
                )

        # Per-unit progress — let the Activity UI tick live.
        set_job_status(
            job_id,
            status="running",
            processed=idx,
            total=total,
            current_author=author_name,
            message=(
                f"{idx}/{total} · {summary['resolved_auto']} resolved · "
                f"{summary['needs_manual_review']} review · {summary['no_match']} no_match · "
                f"{summary['duplicate']} dup · {summary['error']} err"
            ),
        )
        # Keep the structured log digest for Activity timeline — every 25
        # rows gives a readable history without spamming the log table.
        if idx % 25 == 0 or idx == total:
            add_job_log(
                job_id,
                (
                    f"Resolution progress {idx}/{total}: "
                    f"{summary['resolved_auto']} resolved, {summary['needs_manual_review']} review, "
                    f"{summary['no_match']} no_match, {summary['duplicate']} duplicate, {summary['error']} error"
                ),
                step="id_resolution_progress",
            )

    # No final flush: each author committed inside its own write_section.
    summary["elapsed_seconds"] = round(time.monotonic() - t0, 1)
    if summary["resolved_auto"] or summary["enriched"]:
        try:
            from alma.services.author_hydrate import schedule_pending_author_hydration_sweep

            schedule_pending_author_hydration_sweep(reason="identity_resolution")
        except Exception as exc:
            logger.debug("Resolved-author hydration sweep skipped: %s", exc)
    add_job_log(
        job_id,
        (
            f"Resolution complete in {summary['elapsed_seconds']:.1f}s: "
            f"{summary['resolved_auto']} resolved, {summary['needs_manual_review']} review, "
            f"{summary['no_match']} no_match, {summary['duplicate']} duplicate, {summary['error']} error"
        ),
        step="id_resolution_summary",
        data=summary,
    )
    return summary


@router.get(
    "/{author_id}/id-candidates",
    summary="Get identifier candidates for an author",
)
def author_id_candidates(
    author_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """What the last identity lookup found for this author: a pure read, no network.

    The candidates come from the evidence the identity job stored
    (``AuthorResolutionResult.to_dict``). ``looked_up_at`` is None when no
    lookup has stored candidates yet: the tab then offers "Look up", which
    starts the one identity job (POST identity-profile-refresh) and reads this
    again when it ends. ``lookup_job_id`` names a lookup still running.
    Before (ledger 106 step 6d): the request ran the resolver twice on a
    module executor with a 25 s deadline, left timed-out workers running and
    probed OpenAlex reachability.
    """
    from alma.api.scheduler import find_active_job

    row = db.execute(
        "SELECT id, name, openalex_id, scholar_id, orcid, id_resolution_status, id_resolution_confidence, "
        "id_resolution_reason, id_resolution_updated_at, id_resolution_evidence FROM authors WHERE id = ?",
        (author_id,),
    ).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Author not found")
    try:
        evidence = json.loads(row["id_resolution_evidence"] or "{}")
    except (TypeError, ValueError):
        evidence = {}
    stored = isinstance(evidence, dict) and "openalex_candidates" in evidence
    running = find_active_job(f"authors.identity_profile_refresh:{normalize_author_id(author_id)}")
    settings = _id_resolution_settings()
    return {
        "author_id": author_id,
        "name": row["name"],
        "titles": _get_author_sample_titles(db, author_id, limit=5),
        "openalex": evidence.get("openalex_candidates", []) if stored else [],
        "resolved": {
            "openalex_id": row["openalex_id"],
            "scholar_id": row["scholar_id"],
            "orcid": row["orcid"],
            "status": row["id_resolution_status"],
            "confidence": row["id_resolution_confidence"],
            "reason": row["id_resolution_reason"],
        },
        "source_errors": evidence.get("source_errors", []) if stored else [],
        "looked_up_at": row["id_resolution_updated_at"] if stored else None,
        "lookup_job_id": str(running.get("job_id") or "") if running else None,
        "scholar_manual_search_enabled": settings["scholar_scrape_manual_enabled"],
        "scholar_auto_scrape_enabled": settings["scholar_scrape_auto_enabled"],
    }


@router.post(
    "/{author_id}/search-scholar",
    summary="Manually search Google Scholar candidates for an author",
)
def author_search_scholar_manual(
    author_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Scrape Google Scholar for this author's profile, as a background job in Activity (opt-in setting).

    The request only checks the setting and the author; the scrape runs in the
    job and its result carries the candidates (the tab waits for it).
    """
    from alma.api.scheduler import (
        activity_envelope,
        add_job_log,
        find_active_job,
        schedule_immediate,
        set_job_status,
    )

    if not _id_resolution_settings()["scholar_scrape_manual_enabled"]:
        raise HTTPException(status_code=403, detail="Manual Google Scholar scraping is disabled in settings")
    row = db.execute("SELECT id, name FROM authors WHERE id = ?", (author_id,)).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Author not found")
    name = str(row["name"] or author_id)
    operation_key = f"authors.scholar_search:{normalize_author_id(author_id)}"
    existing = find_active_job(operation_key)
    if existing:
        return activity_envelope(
            str(existing.get("job_id") or ""), status="already_running", operation_key=operation_key,
            message=f"Already searching Google Scholar for {name}",
        )
    job_id = f"author_scholar_search_{uuid.uuid4().hex[:10]}"
    set_job_status(job_id, status="queued", operation_key=operation_key, trigger_source="user",
                   started_at=utcnow().isoformat(), message=f"Searching Google Scholar for {name}")

    def _runner() -> dict:
        conn = open_db_connection()
        try:
            titles = _get_author_sample_titles(conn, author_id, limit=5)
        finally:
            conn.close()
        candidates = _scrape_scholar_candidates(name, titles, intent="manual")
        add_job_log(job_id, f"Google Scholar: {len(candidates)} candidate(s) for {name}", step="scholar_search",
                    data={"count": len(candidates)})
        return {"author_id": author_id, "name": name, "titles": titles, "candidates": candidates, "mode": "manual"}

    schedule_immediate(job_id, _runner)
    return _immediate_job_response(job_id, operation_key=operation_key, queued_message=f"Searching Google Scholar for {name}")


@router.post(
    "/resolve-identifiers",
    summary="Resolve OpenAlex/Scholar IDs for authors",
)
def resolve_identifiers_bulk(
    req: ResolveIdentifiersRequest,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    limit = max(1, min(int(req.limit or 200), 5000))

    scope = (req.scope or "corpus").strip().lower()
    if scope not in {"library", "followed", "corpus"}:
        scope = "corpus"

    scope_join_clauses: dict[str, str] = {
        "library": (
            "INNER JOIN publication_authors pa ON lower(pa.openalex_id) = lower(a.openalex_id) "
            f"INNER JOIN papers p ON p.id = pa.paper_id AND p.status = 'library' AND {standalone_paper_sql('p')}"
        ),
        "followed": "INNER JOIN followed_authors fa ON fa.author_id = a.id",
        "corpus": "",
    }
    scope_join = scope_join_clauses[scope]

    unresolved_filter = (
        "AND COALESCE(a.id_resolution_status, '') IN ('', 'unresolved', 'needs_manual_review', 'no_match', 'error')"
        if req.only_unresolved
        else ""
    )

    sql = f"""
        SELECT DISTINCT a.id AS id, a.name AS name
        FROM authors a
        {scope_join}
        WHERE 1=1
        {unresolved_filter}
        ORDER BY a.name
        LIMIT ?
    """
    rows = db.execute(sql, (limit,)).fetchall()

    authors_list = [(r["id"], r["name"]) for r in rows]
    total = len(authors_list)

    if total == 0:
        return {"status": "noop", "message": "No authors to resolve", "summary": {"total": 0}}

    # ── Synchronous mode ──
    if not req.background:
        job_id = f"resolve_ids_sync_{uuid.uuid4().hex[:8]}"
        summary = _resolve_identifiers_bulk_optimized(db, authors_list, job_id)
        return {"status": "completed", "summary": summary}

    # ── Background mode (Activity Panel) ──
    from alma.api.scheduler import (
        activity_envelope,
        add_job_log,
        find_active_job,
        schedule_immediate,
        set_job_status,
    )

    operation_key = "authors.resolve_identifiers"
    existing = find_active_job(operation_key)
    if existing:
        return activity_envelope(
            str(existing.get("job_id") or ""),
            status="already_running",
            operation_key=operation_key,
            message="Author identifier resolution already running",
            total=total,
        )

    job_id = f"resolve_ids_{uuid.uuid4().hex[:10]}"
    set_job_status(
        job_id,
        status="queued",
        operation_key=operation_key,
        trigger_source="user",
        started_at=utcnow().isoformat(),
        processed=0,
        total=total,
        message=f"Queued identifier resolution for {total} authors",
    )
    add_job_log(job_id, f"Queued identifier resolution for {total} authors", step="queued")

    def _bg():
        conn = open_db_connection()
        try:
            set_job_status(job_id, status="running", message="Resolving author identifiers")
            summary = _resolve_identifiers_bulk_optimized(conn, authors_list, job_id)
            set_job_status(
                job_id,
                status="completed",
                processed=total,
                total=total,
                message="Author identifier resolution completed",
                result=summary,
            )
        except Exception as exc:
            add_job_log(job_id, f"Resolve job failed: {exc}", level="ERROR", step="failed")
            set_job_status(job_id, status="failed", message=f"Author identifier resolution failed: {exc}")
        finally:
            conn.close()

    schedule_immediate(job_id, _bg)
    return _immediate_job_response(
        job_id,
        operation_key=operation_key,
        queued_message=f"Queued identifier resolution for {total} authors",
        extra={"total": total},
    )


@router.get(
    "/{author_id}/publications",
    response_model=list[dict],
    summary="Get author's publications",
    description="Retrieve all cached publications for a specific author.",
)
def get_author_publications(
    author_id: str,
    scope: str = Query(default="all", description="Publication scope: all | library | background"),
    order: str = Query(default="citations", description="Sort order: citations | recent"),
    limit: int = 100,
    offset: int = 0,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Get all publications for a specific author.

    Args:
        author_id: Google Scholar ID of the author
        limit: Maximum number of results (default: 100)
        offset: Number of results to skip (default: 0)

    Returns:
        List[dict]: List of publications

    Raises:
        HTTPException: If author is not found

    Example:
        ```bash
        curl http://localhost:8000/api/v1/authors/abc123xyz/publications?limit=10
        ```
    """
    try:
        publications = authors_app.list_author_publications(
            db,
            author_id,
            scope=scope,
            order=order,
            limit=limit,
            offset=offset,
        )
        if publications is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Author with ID {author_id} not found"
            )
        result = publications
        logger.info(f"Retrieved {len(result)} publications for author {author_id}")

        return result

    except HTTPException:
        raise
    except Exception as e:
        raise_internal(f"Failed to retrieve publications for author {author_id}", e)


@router.get(
    "/{author_id}/openalex-works",
    summary="Fetch a page of the author's full OpenAlex bibliography",
    description=(
        "Lazy cursor-paginated window onto the author's complete OpenAlex works "
        "list. Does NOT touch the local DB — use /publications for the "
        "already-saved view and /library/import/search/save to pull a work "
        "into Library. Accepts either a local author UUID (resolved to its "
        "openalex_id) or a bare OpenAlex author id (A…)."
    ),
)
def list_author_openalex_works(
    author_id: str,
    cursor: str = Query(default="*", description="OpenAlex cursor ('*' for the first page)."),
    per_page: int = Query(default=50, ge=1, le=100),
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    from alma.openalex.client import (
        _normalize_openalex_author_id,
        fetch_works_page_for_author,
    )

    openalex_id = ""
    # Try the local authors table first; fall back to treating the raw
    # identifier as an OpenAlex id for suggestion-opened dialogs where no
    # local row exists yet.
    author = authors_app.get_author(db, author_id)
    if author is not None:
        openalex_id = str(author.get("openalex_id") or "").strip()
    if not openalex_id:
        candidate = _normalize_openalex_author_id(author_id or "").strip()
        if candidate.upper().startswith("A"):
            openalex_id = candidate

    if not openalex_id:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Author has no OpenAlex ID on record.",
        )

    try:
        page = fetch_works_page_for_author(
            openalex_id,
            cursor=cursor,
            per_page=per_page,
        )
    except Exception as e:
        raise_internal("Failed to fetch OpenAlex works for author", e)

    # Annotate each result with whether we already have it locally. This
    # keeps the UI's Save button honest — papers already in the DB get a
    # "saved" pill instead of a Save action.
    already: dict[str, dict] = {}
    results = page.get("results") or []
    work_ids = [
        _normalize_openalex_author_id(str((r or {}).get("openalex_id") or (r or {}).get("id") or ""))
        for r in results
    ]
    # `canonical_lookup_doi` lowercases, URL-decodes and strips publisher
    # fragments — same form the SQL REPLACE below targets.
    dois = [d for d in (canonical_lookup_doi((r or {}).get("doi")) for r in results) if d]

    if work_ids or dois:
        try:
            params: list[object] = []
            clauses: list[str] = []
            if work_ids:
                placeholders = ",".join("?" * len([w for w in work_ids if w]))
                if placeholders:
                    clauses.append(f"lower(trim(openalex_id)) IN ({placeholders})")
                    params.extend([w.lower() for w in work_ids if w])
            if dois:
                placeholders = ",".join("?" * len(dois))
                clauses.append(f"lower(trim(REPLACE(REPLACE(doi, 'https://doi.org/', ''), 'http://doi.org/', ''))) IN ({placeholders})")
                params.extend(dois)
            if clauses:
                rows = db.execute(
                    f"SELECT id, openalex_id, doi, status, rating FROM papers WHERE {' OR '.join(clauses)}",
                    params,
                ).fetchall()
                for row in rows:
                    row_oaid = str(row["openalex_id"] or "").strip().lower()
                    row_doi = canonical_lookup_doi(row["doi"]) or ""
                    payload = {
                        "local_paper_id": row["id"],
                        "local_status": row["status"],
                        "local_rating": int(row["rating"] or 0),
                    }
                    if row_oaid:
                        already[row_oaid] = payload
                    if row_doi:
                        already[f"doi:{row_doi}"] = payload
        except Exception:
            already = {}

    # Inline the already-in-db lookup onto each result row.
    annotated = []
    for r, wid, doi in zip(
        results,
        work_ids,
        [canonical_lookup_doi((x or {}).get("doi")) or "" for x in results],
    ):
        hit = already.get((wid or "").lower()) or (already.get(f"doi:{doi}") if doi else None)
        r = dict(r)
        if hit:
            r["already_in_db"] = True
            r["local_paper_id"] = hit["local_paper_id"]
            r["local_status"] = hit["local_status"]
            r["local_rating"] = hit["local_rating"]
        else:
            r["already_in_db"] = False
        annotated.append(r)

    return {
        "results": annotated,
        "next_cursor": page.get("next_cursor"),
        "total": page.get("total"),
        "openalex_id": openalex_id,
    }


@router.get(
    "/{author_id}/detail",
    summary="Get lightweight author detail for the popup view",
    description="Profile + signal/score + top topics + monitor/backfill state. Excludes the heavier dossier lists (publications, collaborators, history).",
)
def get_author_detail(
    author_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    try:
        detail = authors_app.get_author_detail(db, author_id)
        if detail is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Author with ID {author_id} not found",
            )
        # The author payload already flows through the AuthorResponse projection
        # via get_author → dict; wrap it for the response envelope.
        detail["author"] = _author_response_from_data(detail["author"]).model_dump()
        return detail
    except HTTPException:
        raise
    except Exception as e:
        raise_internal(f"Failed to retrieve detail for author {author_id}", e)


@router.post(
    "/{author_id}/history-backfill",
    summary="Queue followed-author historical corpus backfill",
)
def history_backfill_author(
    author_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    try:
        row = db.execute(
            "SELECT id, name, author_type FROM authors WHERE id = ?",
            (author_id,),
        ).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Author not found")
        if str(row["author_type"] or "").strip().lower() != "followed":
            raise HTTPException(status_code=400, detail="Historical backfill is only available for followed authors")
        payload = schedule_followed_author_historical_backfill(author_id, trigger="user")
        if not payload:
            raise HTTPException(status_code=400, detail="Could not queue historical backfill")
        return payload
    except HTTPException:
        raise
    except Exception as e:
        raise_internal(f"Failed to queue historical backfill for author {author_id}", e)


@router.post(
    "/{author_id}/repair",
    summary="Repair author identifiers and refreshability",
)
def repair_author(
    author_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Repair one author's identifiers and refreshability, always as a background job in Activity."""

    def _run_repair(conn: sqlite3.Connection) -> dict[str, Any]:
        db = conn
        row = db.execute(
            """
            SELECT id, name, openalex_id, scholar_id, orcid, author_type
            FROM authors
            WHERE id = ?
            """,
            (author_id,),
        ).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Author not found")

        current_openalex = _norm_oaid(str(row["openalex_id"] or ""))
        current_scholar = str(row["scholar_id"] or "").strip() or None
        current_orcid = str(row["orcid"] or "").strip() or None
        current_name = str(row["name"] or "").strip() or None
        repaired_fields: list[str] = []
        resolution_notes: list[str] = []

        before_state = {
            "openalex_id": current_openalex,
            "scholar_id": current_scholar,
            "orcid": current_orcid,
            "name": current_name,
        }
        settings = _id_resolution_settings()
        resolution = resolve_author_identity(
            db,
            author_id=author_id,
            author_name=current_name,
            openalex_id=current_openalex,
            scholar_id=current_scholar,
            orcid=current_orcid,
            sample_titles=_get_author_sample_titles(db, author_id, limit=6),
            use_semantic_scholar=settings["semantic_scholar_enabled"],
            )

        # Persist the resolution in its own gated unit BEFORE the refresh:
        # _refresh_author_cache_impl self-gates and rolls back any uncommitted
        # state on entry, so the resolution must already be committed (network
        # for the resolution happened above, outside this section). THE identity
        # writer refuses an OpenAlex id another author holds (review, owner named).
        with write_section(db, label="repair_author apply resolution"):
            written = persist_identity_result(db, author_id, resolution)
        if "openalex_id" in written["refused"]:
            return {
                "author_id": author_id,
                "repaired_fields": [],
                "openalex_id": current_openalex,
                "scholar_id": current_scholar,
                "refreshed": False,
                "refresh_result": None,
                "status": "needs_manual_review",
                "resolution": {
                    "status": resolution.status,
                    "reason": resolution.reason,
                    "confidence": resolution.confidence,
                },
            }
        stored = db.execute("SELECT openalex_id, scholar_id, orcid, name FROM authors WHERE id = ?", (author_id,)).fetchone()
        after_state = {
            "openalex_id": _norm_oaid(str(stored["openalex_id"] or "")) or None,
            "scholar_id": str(stored["scholar_id"] or "").strip() or None,
            "orcid": str(stored["orcid"] or "").strip() or None,
            "name": str(stored["name"] or "").strip() or None,
        }
        for field_name in ("openalex_id", "scholar_id", "orcid", "name"):
            if (before_state.get(field_name) or None) != (after_state.get(field_name) or None):
                repaired_fields.append(field_name)

        current_openalex = after_state["openalex_id"]
        current_scholar = after_state["scholar_id"]
        if resolution.reason:
            resolution_notes.append(resolution.reason)

        refreshed = False
        refresh_result: dict | None = None
        if current_openalex and str(row["author_type"] or "") == "followed":
            try:
                refresh_result = _refresh_author_cache_impl(db, author_id, mode="incremental")
                refreshed = True
            except Exception as exc:
                resolution_notes.append(f"refresh_failed:{type(exc).__name__}")

        # No second status write: THE identity writer above stored the status
        # through the one sticky rule, and it stands (release audit F3).

        return {
            "author_id": author_id,
            "repaired_fields": repaired_fields,
            "openalex_id": current_openalex,
            "scholar_id": current_scholar,
            "refreshed": refreshed,
            "refresh_result": refresh_result,
            "status": "completed" if repaired_fields or refreshed else ("needs_manual_review" if not current_openalex else "noop"),
            "notes": resolution_notes,
            "resolution": {
                "status": resolution.status,
                "written": written["status"],  # what the row holds now (`kept_outage`: untouched)
                "reason": resolution.reason,
                "confidence": resolution.confidence,
            },
        }

    try:
        row = db.execute("SELECT name FROM authors WHERE id = ?", (author_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Author not found")

        from alma.api.scheduler import (
            activity_envelope,
            add_job_log,
            find_active_job,
            schedule_immediate,
            set_job_status,
        )

        author_name = str(row["name"] or author_id)
        operation_key = f"authors.repair:{normalize_author_id(author_id) or author_id}"
        existing = find_active_job(operation_key)
        if existing:
            return activity_envelope(
                str(existing.get("job_id") or ""),
                status="already_running",
                operation_key=operation_key,
                message=f"Author repair already running for {author_name}",
            )

        job_id = f"author_repair_{uuid.uuid4().hex[:10]}"
        queued_message = f"Queued author repair for {author_name}"
        set_job_status(
            job_id,
            status="queued",
            operation_key=operation_key,
            trigger_source="user",
            started_at=utcnow().isoformat(),
            message=queued_message,
        )
        add_job_log(job_id, queued_message, step="queued", data={"author_id": author_id})

        def _runner() -> None:
            conn = open_db_connection()
            try:
                result = _run_repair(conn)
                raw_status = str(result.get("status") or "").strip().lower()
                final_status = raw_status if raw_status in {"completed", "noop", "failed", "cancelled"} else (
                    "completed" if result.get("repaired_fields") or result.get("refreshed") else "noop"
                )
                final_message = (
                    "Author repair completed"
                    if final_status == "completed"
                    else "Author repair finished with no changes"
                )
                set_job_status(
                    job_id,
                    status=final_status,
                    finished_at=utcnow().isoformat(),
                    message=final_message,
                    result=result,
                    operation_key=operation_key,
                    trigger_source="user",
                )
            except HTTPException as exc:
                detail = str(exc.detail or "Author repair failed")
                add_job_log(job_id, detail, level="ERROR", step="failed")
                set_job_status(
                    job_id,
                    status="failed",
                    finished_at=utcnow().isoformat(),
                    message=detail,
                    error=detail,
                    operation_key=operation_key,
                    trigger_source="user",
                )
            except Exception as exc:
                add_job_log(job_id, f"Author repair failed: {exc}", level="ERROR", step="failed")
                set_job_status(
                    job_id,
                    status="failed",
                    finished_at=utcnow().isoformat(),
                    message=f"Author repair failed: {exc}",
                    error=str(exc),
                    operation_key=operation_key,
                    trigger_source="user",
                )
            finally:
                conn.close()

        schedule_immediate(job_id, _runner)
        return activity_envelope(
            job_id,
            status="queued",
            operation_key=operation_key,
            message=queued_message,
        )
    except HTTPException:
        raise
    except Exception as e:
        raise_internal(f"Failed to repair author {author_id}", e)


@router.post(
    "/deep-refresh-all",
    summary="Deep refresh all refreshable authors",
    description=(
        "Full refresh pipeline for every selected author: hierarchical "
        "identity resolution → OpenAlex profile update (name, affiliation, "
        "institutions, citations, h-index, works_count, topics, "
        "cited_by_year, ORCID) → works + SPECTER2 vectors backfill → "
        "SPECTER2 centroid recompute. Same code the popup 'Refresh "
        "author' button runs — just iterated over the author pool. "
        "Imported-only placeholder authors without any upstream ID are "
        "skipped automatically."
    ),
)
def deep_refresh_all_authors(
    scope: str = Query(
        "followed",
        description="followed | needs_metadata | followed_plus_library | library | corpus",
    ),
    background: bool = Query(True, description="Run as background job and track in Activity"),
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Deep refresh every author matching ``scope``.

    Scope:
    - ``followed`` (default) — rows in ``followed_authors``.
    - ``needs_metadata`` — active authors with identity-resolution
      issues, followed authors missing OpenAlex, or OpenAlex-backed
      profiles missing ORCID/profile fields.
    - ``followed_plus_library`` — followed authors PLUS every co-author
      of any paper currently in the library. Surfaces the
      adjacent-author signal Discovery uses, without sweeping the long
      tail of orphaned placeholder rows.
    - ``library`` — every co-author of any saved library paper (drops
      followed-only authors who have no library paper).
    - ``corpus`` — every active author row. Available via API for
      power use; not exposed in the Settings UI.
    """
    from alma.api.scheduler import (
        activity_envelope,
        add_job_log,
        find_active_job,
        schedule_immediate,
        set_job_status,
    )

    scope_value = (scope or "followed").strip().lower()
    if scope_value not in {"library", "followed", "needs_metadata", "followed_plus_library", "corpus"}:
        scope_value = "followed"

    if not background:
        try:
            return _deep_refresh_all_impl(db, scope=scope_value, limit=_FULL_SWEEP_BUDGET)
        except Exception as e:
            raise_internal("Deep refresh all failed", e)

    # One active job per (operation, scope) — a fast library-only sweep
    # shouldn't block a concurrent corpus-wide run (or vice versa).
    operation_key = f"authors.deep_refresh_all:{scope_value}"
    existing = find_active_job(operation_key)
    if existing:
        return activity_envelope(
            str(existing.get("job_id") or ""),
            status="already_running",
            operation_key=operation_key,
            message=f"Deep refresh-all already running (scope={scope_value})",
        )

    job_id = f"authors_deep_refresh_all_{uuid.uuid4().hex[:10]}"
    set_job_status(
        job_id,
        status="queued",
        operation_key=operation_key,
        trigger_source="user",
        started_at=utcnow().isoformat(),
        message=f"Queued deep refresh for all authors (scope={scope_value})",
    )
    add_job_log(
        job_id,
        f"Queued deep refresh for all authors (scope={scope_value})",
        step="queued",
    )

    def _runner() -> dict:
        conn = open_db_connection()
        try:
            return _deep_refresh_all_impl(conn, job_id=job_id, scope=scope_value, limit=_FULL_SWEEP_BUDGET)
        finally:
            conn.close()

    schedule_immediate(job_id, _runner)
    return _immediate_job_response(
        job_id,
        operation_key=operation_key,
        queued_message=f"Queued deep refresh for all authors (scope={scope_value})",
    )


@router.get(
    "/{author_id}/affiliations",
    summary="List affiliation evidence for one author",
    description="Read-only evidence rows used to pick an author's display affiliation.",
)
def get_author_affiliations(
    author_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    from alma.services.author_hydrate import list_author_affiliations

    payload = list_author_affiliations(db, author_id)
    if not payload.get("found", True):
        raise HTTPException(status_code=404, detail="Author not found")
    return payload


class PickAffiliationRequest(BaseModel):
    institution_name: str = Field(..., description="Institution to display for this author")
    institution_openalex_id: str | None = None
    institution_ror: str | None = None


@router.post(
    "/{author_id}/affiliation",
    summary="Lock an author's display affiliation to a chosen institution",
    description=(
        "Terminal resolution for the 'affiliation evidence disagrees across "
        "sources' needs-attention flag (the `pick_affiliation` action). Records "
        "the choice as an authoritative manual evidence row that outranks every "
        "auto source and survives future refreshes, so the display affiliation "
        "sticks and the conflict clears for good. Gated write + Activity row."
    ),
)
def pick_author_affiliation(
    author_id: str,
    req: PickAffiliationRequest,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    from alma.application.author_affiliation import record_manual_affiliation

    name = (req.institution_name or "").strip()
    if not name:
        raise HTTPException(status_code=400, detail="institution_name is required")
    if not db.execute("SELECT 1 FROM authors WHERE id = ?", (author_id,)).fetchone():
        raise HTTPException(status_code=404, detail="Author not found")

    # Network-free, single write unit (gate + BEGIN IMMEDIATE + lock retry).
    decision = run_write_unit(
        db,
        lambda: record_manual_affiliation(
            db,
            author_id,
            institution_name=name,
            institution_openalex_id=(req.institution_openalex_id or None),
            institution_ror=(req.institution_ror or None),
        ),
        label="pick_affiliation",
    )
    _log_author_action(
        db,
        "pick_affiliation",
        f"Set display affiliation to {name}",
        author_id=author_id,
        data={"institution_name": name, "conflict": decision.conflict},
    )
    return {
        "author_id": author_id,
        "affiliation": decision.selected_affiliation,
        "conflict": decision.conflict,
    }


@router.post(
    "/{author_id}/accept-unidentified",
    summary="Accept an author as unidentifiable (terminal — stops needs-attention flagging)",
    description=(
        "Terminal acknowledgment for an identity gap the resolver genuinely "
        "can't close (no_match / needs_manual_review / error / followed-without-"
        "id). Sets id_resolution_status='dismissed' so the author stops "
        "surfacing in needs-attention and the author-health counts — WITHOUT "
        "inventing an identifier. The user can still resolve it later by pasting "
        "an id (which flips it to resolved_manual). Gated write + Activity row."
    ),
)
def accept_author_unidentified(
    author_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    row = db.execute(
        "SELECT name, id_resolution_status FROM authors WHERE id = ?", (author_id,)
    ).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Author not found")
    if row["id_resolution_status"] in {"resolved_auto", "resolved_manual"} and db.execute(
        "SELECT 1 FROM authors WHERE id = ? AND COALESCE(openalex_id, '') <> ''", (author_id,)
    ).fetchone():
        # Another tab or a finished job got here first: a verdict would hide an
        # identity that is fine.
        raise HTTPException(status_code=409, detail=f"{row['name']} was resolved in the meantime.")
    now = utcnow().isoformat()

    def _persist():
        db.execute(
            "UPDATE authors SET id_resolution_status = 'dismissed', "
            "id_resolution_updated_at = ? WHERE id = ?",
            (now, author_id),
        )

    run_write_unit(db, _persist, label="accept_unidentified")
    _log_author_action(
        db,
        "accept_unidentified",
        f"Accepted {row['name'] or author_id} as unidentifiable",
        author_id=author_id,
    )
    return {"author_id": author_id, "id_resolution_status": "dismissed"}


@router.delete(
    "/{author_id}/accept-unidentified",
    summary="Undo accepting an author as unidentifiable",
    description="Reopens the identity gap: the author is `unresolved` and back on Needs attention.",
)
def reopen_author_identity(
    author_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    row = db.execute("SELECT name FROM authors WHERE id = ?", (author_id,)).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Author not found")
    now = utcnow().isoformat()

    def _persist():
        db.execute(
            "UPDATE authors SET id_resolution_status = 'unresolved', "
            "id_resolution_updated_at = ? WHERE id = ? AND id_resolution_status = 'dismissed'",
            (now, author_id),
        )

    run_write_unit(db, _persist, label="reopen_author_identity")
    _log_author_action(
        db,
        "reopen_identity",
        f"Reopened identity of {row['name'] or author_id}",
        author_id=author_id,
    )
    return {"author_id": author_id, "id_resolution_status": "unresolved"}


@router.post(
    "/{author_id}/identity-profile-refresh",
    summary="Refresh author identity/profile",
    description=(
        "Refreshes identity and profile metadata only. Does not paginate works, "
        "fetch S2 vectors, or recompute the centroid unless the resolved identity changes."
    ),
)
def identity_profile_refresh_author(
    author_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Look the author up again (identity + profile), always as a background job in Activity.

    A followed author whose works were never fetched (Add author's lookup failed,
    so its backfill never ran) gets the works backfill after this lookup too.
    """
    from alma.services.author_hydrate import has_author_works_outcome

    row = db.execute("SELECT name, author_type FROM authors WHERE id = ?", (author_id,)).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Author not found")
    then_backfill = str(row["author_type"] or "") == "followed" and not has_author_works_outcome(db, author_id)
    return _schedule_identity_lookup(author_id, author_name=row["name"] or author_id, then_backfill=then_backfill)


#: Identity lookups that can still be told to start the works backfill when they
#: end: job id -> wanted. An entry lives from scheduling until the runner decides
#: (`_finish_identity_lookup`); a joining ask that wants the backfill sets it.
_LOOKUP_WANTS_BACKFILL: dict[str, bool] = {}
_LOOKUP_BACKFILL_LOCK = threading.Lock()


def _finish_identity_lookup(job_id: str, author_id: str, result: dict | None) -> dict | None:
    """The end of THE identity job: close it to joins, then queue the works backfill if one was asked for.

    ``result`` is None when the lookup failed: nothing is queued (the failure is
    the job's). The backfill needs an OpenAlex id and runs as this job's child,
    without asking the ladder again. Returns the backfill envelope or None.
    """
    with _LOOKUP_BACKFILL_LOCK:
        wanted = _LOOKUP_WANTS_BACKFILL.pop(job_id, False)
    if not (wanted and result and (result.get("identity") or {}).get("openalex_id")):
        return None
    return schedule_followed_author_historical_backfill(
        author_id, trigger="identity_lookup", parent_job_id=job_id, identity_checked=True
    )


def _ask_running_lookup_for_backfill(job_id: str, author_id: str, *, parent_job_id: str | None) -> None:
    """A second ask that wants the works backfill joins the running lookup without losing it.

    The running job is told, and queues the backfill when it ends. A job that can
    no longer be told (past its decision point, or not started by this process)
    gets the backfill queued now; that backfill checks the identity itself.
    """
    with _LOOKUP_BACKFILL_LOCK:
        told = job_id in _LOOKUP_WANTS_BACKFILL
        if told:
            _LOOKUP_WANTS_BACKFILL[job_id] = True
    if not told:
        schedule_followed_author_historical_backfill(author_id, trigger="identity_lookup", parent_job_id=parent_job_id)


def _schedule_identity_lookup(
    author_id: str,
    *,
    author_name: str,
    parent_job_id: str | None = None,
    trigger_source: str = "user",
    then_backfill: bool = False,
) -> dict[str, Any]:
    """THE background identity job for one author: resolve, persist, profile (ledger 106 step 6d).

    ``then_backfill``: a newly followed author's works backfill runs next, as
    this job's child in Activity and without asking the ladder again, once the
    author has an OpenAlex id (Add author by ORCID only gets it here). A second
    ask that wants it while this job runs joins and still gets it
    (`_ask_running_lookup_for_backfill`).

    Every route that needs a provider lookup for an author (Retry, Add author,
    follow from a paper without an author id, the identifier saves, the
    candidates tab's "Look again") writes what it knows at once and hands the
    lookup to this one job, so no request waits on OpenAlex, S2 or ORCID. One
    job per author at a time: a second ask joins the running one. ``parent_job_id``
    nests it under the action that asked for it in Activity.
    """
    from alma.api.scheduler import (
        activity_envelope,
        add_job_log,
        find_active_job,
        schedule_immediate,
        set_job_status,
    )

    operation_key = f"authors.identity_profile_refresh:{normalize_author_id(author_id)}"
    existing = find_active_job(operation_key)
    if existing:
        running_id = str(existing.get("job_id") or "")
        if then_backfill:
            _ask_running_lookup_for_backfill(running_id, author_id, parent_job_id=parent_job_id)
        return activity_envelope(
            running_id,
            status="already_running",
            operation_key=operation_key,
            message=f"Already looking up {author_name}",
        )

    job_id = f"author_identity_profile_{uuid.uuid4().hex[:10]}"
    # Registered before the job is visible, so any join that finds it can tell it.
    with _LOOKUP_BACKFILL_LOCK:
        _LOOKUP_WANTS_BACKFILL[job_id] = then_backfill
    set_job_status(
        job_id,
        status="queued",
        operation_key=operation_key,
        trigger_source=trigger_source,
        parent_job_id=parent_job_id,
        started_at=utcnow().isoformat(),
        message=f"Looking up {author_name}",
    )
    add_job_log(job_id, f"Queued identity/profile lookup for {author_name}", step="queued")

    def _runner() -> dict:
        result: dict | None = None
        try:
            conn = open_db_connection()
            try:
                result = _refresh_author_identity_profile_impl(conn, author_id, job_id=job_id)
            finally:
                conn.close()
        finally:
            # Closes the job to joins even when the lookup failed (then nothing is queued).
            backfill = _finish_identity_lookup(job_id, author_id, result)
        if backfill:
            result["backfill"] = backfill
        return result

    schedule_immediate(job_id, _runner)
    return _immediate_job_response(
        job_id,
        operation_key=operation_key,
        queued_message=f"Looking up {author_name}",
        extra={"success": True, "author_id": author_id, "mode": "identity_profile"},
    )


@router.post(
    "/{author_id}/deep-refresh",
    summary="Deep refresh author (full re-fetch)",
    description="Full re-fetch of all publications ignoring last_fetched_at. Use sparingly.",
)
def deep_refresh_author(
    author_id: str,
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Deep refresh: full re-fetch of all publications ignoring ``last_fetched_at``, always a background job.

    This always uses the configured ``from_year`` from settings (not the
    last-fetched timestamp), ensuring a complete re-fetch of the author's publication history.
    """
    from alma.api.scheduler import (
        activity_envelope,
        add_job_log,
        find_active_job,
        schedule_immediate,
        set_job_status,
    )

    row = db.execute("SELECT name FROM authors WHERE id = ?", (author_id,)).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Author not found")
    author_name = row["name"] or author_id
    operation_key = f"authors.deep_refresh:{normalize_author_id(author_id)}"
    existing = find_active_job(operation_key)
    if existing:
        return activity_envelope(
            str(existing.get("job_id") or ""),
            status="already_running",
            operation_key=operation_key,
            message=f"Deep refresh already running for {author_name}",
        )

    job_id = f"author_deep_refresh_{uuid.uuid4().hex[:10]}"
    set_job_status(
        job_id,
        status="queued",
        operation_key=operation_key,
        trigger_source="user",
        started_at=utcnow().isoformat(),
        message=f"Deep refreshing author: {author_name}",
    )
    add_job_log(job_id, f"Queued deep refresh for {author_name}", step="queued")

    def _runner() -> dict:
        conn = open_db_connection()
        try:
            return _refresh_author_cache_impl(conn, author_id, mode="deep", job_id=job_id)
        finally:
            conn.close()

    schedule_immediate(job_id, _runner)
    return _immediate_job_response(
        job_id,
        operation_key=operation_key,
        queued_message=f"Queued deep refresh for {author_name}",
    )

