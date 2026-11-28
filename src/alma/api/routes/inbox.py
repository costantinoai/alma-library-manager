"""Inbox capture endpoint — a manual sweep.

The Inbox (D13) normally fills itself: a scheduler job polls the configured
delivery channels every few minutes. This endpoint exists so the loop is
**forceable** rather than a black box you have to trust:

* ``POST /inbox/sweep`` — check the channels NOW instead of waiting for the
  next tick. It queues an Activity job (the response is its envelope), so a
  manual capture runs in the background and shows up in the operations log
  like the scheduled one.

See `docs/concepts/inbox.md`.
"""

from __future__ import annotations

import logging
import sqlite3
from typing import Literal
from urllib.parse import urlparse

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel

from alma.api.deps import get_current_user, get_db
from alma.core.db_write import run_write_unit
from alma.core.operations.activity import record_foreground_action

logger = logging.getLogger(__name__)

router = APIRouter()


class CaptureMessageAction(BaseModel):
    """One explicit decision on a failed capture record."""

    action: Literal["archive", "retry"]
    replacement_link: str | None = None


@router.get(
    "/messages",
    summary="List capture messages that need attention (pure read)",
    description=(
        "Returns the durable failed-capture ledger for review. By default, "
        "archived records are omitted. Never writes."
    ),
)
def list_capture_messages(
    include_archived: bool = Query(False),
    limit: int = Query(100, ge=1, le=500),
    db: sqlite3.Connection = Depends(get_db),
    _user: dict = Depends(get_current_user),
):
    from alma.application.inbound_capture import list_attention_messages

    return list_attention_messages(
        db,
        include_archived=include_archived,
        limit=limit,
    )


@router.post(
    "/messages/{message_id}/action",
    summary="Archive or retry a failed capture",
    description=(
        "The single mutation route for capture review. Archive keeps the audit "
        "record but removes it from attention (synchronous, local). Retry "
        "queues one Activity job that resolves the replacement link upstream, "
        "then updates the same ledger record in a short write unit; the "
        "response is the job envelope and the outcome is the job's result. A "
        "link that still resolves to no paper fails the job with the reason."
    ),
)
def apply_capture_message_action(
    message_id: str,
    payload: CaptureMessageAction,
    db: sqlite3.Connection = Depends(get_db),
    _user: dict = Depends(get_current_user),
):
    from alma.application.inbound_capture import (
        archive_attention_message,
        message_for_retry,
    )

    try:
        if payload.action == "archive":
            result = run_write_unit(
                db,
                lambda: archive_attention_message(db, message_id),
                label="inbox_message_archive",
            )
            record_foreground_action(
                db,
                operation_key="inbox.capture.archive",
                message="Archived a capture that could not be identified",
                result=result,
            )
            return {"action": "archive", **result}

        replacement_link = str(payload.replacement_link or "").strip()
        parsed = urlparse(replacement_link)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ValueError("Provide a complete http:// or https:// link to the paper")

        # Pure read in the request (404 for a record that no longer needs
        # attention); the resolve (network) and the short write unit run in
        # the job, so no request waits on OpenAlex.
        message_for_retry(db, message_id, replacement_link)
        return _schedule_capture_retry(message_id, replacement_link)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


def _schedule_capture_retry(message_id: str, replacement_link: str) -> dict:
    """Queue the retry of one failed capture as an Activity job; return its envelope.

    One job per message at a time: a second click joins the running one.
    """
    from alma.api.scheduler import activity_envelope
    from alma.core.job_envelope import schedule_with_envelope

    operation_key = f"inbox.capture.retry:{message_id}"
    queued_message = f"Retrying a capture with {replacement_link}"
    job_id = schedule_with_envelope(
        operation_key=operation_key,
        job_id_prefix="inbox_capture_retry",
        trigger_source="user",
        queued_message=queued_message,
        runner_factory=lambda jid: (lambda: _run_capture_retry(jid, message_id, replacement_link)),
        log_message=queued_message,
    )
    if not job_id:
        raise HTTPException(status_code=500, detail="Could not queue the capture retry")
    return activity_envelope(job_id, status="queued", operation_key=operation_key, message=queued_message)


def _run_capture_retry(job_id: str, message_id: str, replacement_link: str) -> dict:
    """The retry job: resolve (network, no DB), then one short write unit.

    The ledger row records the attempt whatever the outcome. A link that still
    resolves to no paper then fails the job with the reason, so Activity and
    the review dialog both say so instead of reporting a quiet "completed".
    """
    from alma.api.deps import open_db_connection
    from alma.api.scheduler import add_job_log
    from alma.application.inbound_capture import (
        message_for_retry,
        persist_attention_retry,
        resolve_message,
    )

    conn = open_db_connection()
    try:
        message = message_for_retry(conn, message_id, replacement_link)
        # Network half, outside any write transaction (write discipline rule 2).
        resolved = resolve_message(message)
        capture = run_write_unit(
            conn,
            lambda: persist_attention_retry(
                conn,
                message_id=message_id,
                message=message,
                replacement_link=replacement_link,
                resolved=resolved,
            ),
            label="inbox_message_retry",
        )
    finally:
        conn.close()
    result = {
        "id": message_id,
        "action": "retry",
        "outcome": capture.outcome,
        "paper_id": capture.paper_id,
        "title": capture.title,
        "error": capture.error,
    }
    add_job_log(
        job_id,
        f"Capture retry: {capture.outcome}" + (f" ({capture.title})" if capture.title else ""),
        step="retry",
        data={"outcome": capture.outcome, "paper_id": capture.paper_id, "error": capture.error},
    )
    if capture.outcome not in {"resolved", "duplicate"}:
        reason = f": {capture.error}" if capture.error else ""
        raise RuntimeError(f"That link still could not be identified ({capture.outcome}{reason})")
    result["message"] = f"Retried a capture: {capture.title or capture.outcome}"
    return result


@router.post(
    "/sweep",
    summary="Check capture channels now",
    description=(
        "Queues one Activity job that polls every configured delivery channel "
        "immediately instead of waiting for the next scheduled tick; the "
        "response is the job envelope and the sweep's counts are the job's "
        "result. A channel that cannot be read fails the job with the one "
        "action that fixes it. Idempotent: messages already captured are "
        "skipped on their `(channel, external_id)` key, so pressing this twice "
        "cannot duplicate a paper, and a second press while a sweep runs joins "
        "it. 400 when no channel is configured."
    ),
)
def sweep_inbox_now(user: dict = Depends(get_current_user)):
    from alma.services.inbox_channels import available_channels

    # A pure read in the request; the Slack round-trips and the OpenAlex
    # lookups run in the job (golden rule 3), never while the request waits.
    if not available_channels():
        raise HTTPException(
            status_code=400,
            detail=(
                "No capture channel is configured. Set a Slack capture channel "
                "in Settings → Plugins first."
            ),
        )
    return _schedule_manual_sweep(actor=str(user.get("username") or "api_user"))


#: Activity key of a sweep someone asked for (the clock's own is `inbox.capture_sweep`).
MANUAL_SWEEP_OPERATION_KEY = "inbox.capture_sweep_manual"


def _schedule_manual_sweep(*, actor: str) -> dict:
    """Queue the manual capture sweep as an Activity job; return its envelope."""
    from alma.api.scheduler import activity_envelope
    from alma.core.job_envelope import schedule_with_envelope

    queued_message = "Checking your capture channels"
    job_id = schedule_with_envelope(
        operation_key=MANUAL_SWEEP_OPERATION_KEY,
        job_id_prefix="inbox_capture_sweep",
        trigger_source="user",
        queued_message=queued_message,
        runner_factory=lambda jid: (lambda: _run_manual_sweep(jid)),
        log_message=queued_message,
        log_data={"actor": actor},
    )
    if not job_id:
        raise HTTPException(status_code=500, detail="Could not queue the capture sweep")
    return activity_envelope(job_id, status="queued", operation_key=MANUAL_SWEEP_OPERATION_KEY, message=queued_message)


def _run_manual_sweep(job_id: str) -> dict:
    """The manual sweep job: the sweep on its own connection, then its verdict.

    The sweep resolves each message outside any transaction and lands it in a
    short write section (`services.inbox_sweep`). A channel that could not be
    READ fails the job with the action that fixes it: "nothing new" would dress
    a hard error as success.
    """
    from alma.api.deps import open_db_connection
    from alma.api.scheduler import add_job_log
    from alma.services.inbox_sweep import run_inbox_sweep

    conn = open_db_connection()
    try:
        result = run_inbox_sweep(conn)
    finally:
        conn.close()
    captured = int(result.get("captured") or 0)
    add_job_log(
        job_id,
        f"Capture sweep: {captured} captured",
        step="sweep",
        data={
            "captured": captured,
            "channels": result.get("channels") or [],
            "errors": result.get("errors") or [],
        },
    )
    errors = result.get("errors") or []
    if errors:
        raise SlackChannelError(_explain_channel_error(errors[0]["error"]))
    # A sweep that captured nothing still PROVED the connection: token, scopes,
    # channel and bot membership all worked. Say so: "nothing new" alone reads
    # like a failure the user has to go and diagnose.
    reached = [
        str(entry.get("target") or entry.get("channel"))
        for entry in (result.get("channels") or [])
        if entry.get("reachable")
    ]
    where = ", ".join(f"#{name.lstrip('#')}" for name in reached) or "your channels"
    if captured:
        message = f"Captured {captured} paper(s) from {where} — waiting in your Inbox"
    else:
        message = f"Connected to {where}. No new links to capture."
    return {**result, "message": message}


class SlackChannelError(RuntimeError):
    """A capture channel could not be read. Carries user-facing guidance."""


#: Slack's error codes are precise but opaque. Each maps to exactly one thing
#: the user has to go and do, so say that instead of echoing the code.
_CHANNEL_ERROR_HELP: dict[str, str] = {
    "missing_scope": (
        "The Slack app is missing a permission. ALMa needs BOTH `channels:read` "
        "and `groups:read` to look a channel up by name, plus `groups:history` "
        "(private) or `channels:history` (public), and `reactions:write`. Add "
        "them under OAuth & Permissions, then click Reinstall to Workspace — "
        "scopes do nothing until the app is reinstalled."
    ),
    "not_in_channel": (
        "The bot is not a member of that channel. Open it in Slack and send "
        "`/invite @ALMa` (use your bot's name). Installing the app does not "
        "join any channel by itself."
    ),
    "slack_unreachable": (
        "ALMa could not reach Slack at all: no connection, or DNS is not "
        "resolving from where ALMa runs. Nothing is wrong with the channel "
        "or token. The scheduled sweep retries every few minutes; if this "
        "persists while the machine itself is online, the server or "
        "container has no working DNS — restart it."
    ),
    "channel_not_found": (
        "No channel by that name is visible to the bot. Check the spelling in "
        "Settings (use the bare name, no `#`), and make sure the bot has been "
        "invited to it — a private channel the bot has not joined is invisible "
        "to it. You can also paste the channel ID (starts with `C`) instead."
    ),
    "invalid_auth": (
        "Slack rejected the bot token. Re-copy the Bot User OAuth Token from "
        "OAuth & Permissions into Settings → Plugins."
    ),
    "account_inactive": (
        "The Slack app was uninstalled or disabled. Reinstall it to your "
        "workspace, then re-copy the token."
    ),
    "ratelimited": (
        "Slack is rate-limiting ALMa. Wait a minute and try again; the "
        "scheduled sweep will catch up on its own."
    ),
}


def _explain_channel_error(raw: str) -> str:
    """Turn a Slack error into the one action that fixes it."""
    text = str(raw or "").strip()
    lowered = text.lower()
    for code, help_text in _CHANNEL_ERROR_HELP.items():
        if code in lowered:
            return f"{help_text} (Slack said: {code})"
    return f"Could not read your capture channel. Slack said: {text}"
