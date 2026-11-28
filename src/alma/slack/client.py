"""Slack notification client using slack_sdk and Block Kit formatting.

This module is responsible for actually delivering messages to Slack.
It is separate from the plugin system (alma.plugins.slack) so that
the alert evaluation engine can use it directly without going through
the legacy plain-text formatting pipeline.

Configuration is resolved via:
1. Explicit constructor arguments (token, default_channel)
2. Environment variables: SLACK_TOKEN / SLACK_CHANNEL
3. Unified secret store (token) + settings.json (channel)
4. Plugin config: config/slack.json or config/slack.config (api_token, default_channel)
"""

import json
import logging
import os
import re
import threading
import time
from datetime import datetime, timezone
from functools import lru_cache
from types import SimpleNamespace
from typing import Any

from alma.core.author_names import parse_author_names
from alma.core.url_safety import web_link

logger = logging.getLogger(__name__)

# Maximum papers per Slack message (Block Kit has a 50-block limit)
_MAX_PAPERS_PER_MESSAGE = 15
_URL_DELIMITERS = str.maketrans({"|": "%7C", "<": "%3C", ">": "%3E", " ": "%20"})
# Slack refuses a whole message when one section passes 3000 characters, so one
# hostile title must not cost the other papers their alert. These bound ESCAPED
# text, because `&` grows fivefold, and together they stay under that limit.
_TITLE_CHARS = 500
_AUTHORS_CHARS = 400
_DETAIL_CHARS = 300
_ABSTRACT_CHARS = 560
_URL_CHARS = 900
_CUT_ENTITY = re.compile(r"&[a-z]{0,3}$")


def _mrkdwn_text(value: object, limit: int | None = None) -> str:
    """Show ``value`` as literal text inside a ``mrkdwn`` block.

    Everything in a paper comes from an external source. Slack reads ``<...>``
    as markup, so without this a title holding ``<!channel>`` pings the channel
    and one holding ``<https://evil|Open paper>`` shows a false link. These are
    the three characters Slack's formatting reference says to escape. ``limit``
    bounds the escaped result and never leaves half an entity.
    """
    text = str(value).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    if limit is None or len(text) <= limit:
        return text
    return _CUT_ENTITY.sub("", text[: limit - 3]) + "..."


def _mrkdwn_link(url: str, label: object) -> str:
    """Our own ``<url|label>`` markup, with neither part able to break out of it.

    The label is ordinary text. In the URL the delimiters and a space are
    percent-encoded, which is what they mean in a URL anyway; ``&`` is escaped
    for Slack, which turns it back before opening the link. An oversized URL
    loses the link, because cutting one would point somewhere else.
    """
    target = url.translate(_URL_DELIMITERS).replace("&", "&amp;")
    if len(target) > _URL_CHARS:
        return _mrkdwn_text(label, _TITLE_CHARS)
    return f"<{target}|{_mrkdwn_text(label, _TITLE_CHARS)}>"


def _mrkdwn_section(lines: list[str]) -> dict:
    """One paper's section. ``verbatim`` stops Slack from turning a bare `@here`,
    `#channel` or URL in escaped metadata into a live mention or link; our own
    ``<url|label>`` still renders."""
    return {
        "type": "section",
        "text": {"type": "mrkdwn", "text": "\n".join(lines), "verbatim": True},
    }


class SlackResolveError(RuntimeError):
    """Raised when a Slack channel/user name cannot be resolved to an ID."""


def _describe_lookup_failure(method: str, exc: Exception) -> str:
    """Name why one Slack lookup call failed, keeping Slack's own error code.

    Two different failures look identical to the caller if both are flattened
    into "not found": Slack answering with an error (``missing_scope``,
    ``invalid_auth`` … — kept verbatim so the inbox route's per-code guidance
    still matches) and Slack never being reached at all (DNS, no connection,
    timeout), which is reported as ``slack_unreachable``.
    """
    from slack_sdk.errors import SlackApiError

    if isinstance(exc, SlackApiError):
        code = exc.response.get("error") if exc.response is not None else None
        return f"{method}: {code or exc}"
    return f"{method}: slack_unreachable ({exc})"


def _is_slack_refusal(exc: Exception) -> bool:
    """True when Slack answered with an error, rather than never being reached."""
    from slack_sdk.errors import SlackApiError

    return isinstance(exc, SlackApiError)


# ----------------------------------------------------------------------
# The one Slack client
# ----------------------------------------------------------------------
#
# One ``slack_sdk`` WebClient per token for the whole process (alerts, the
# Inbox capture sweep, the plugin's checks), so Slack's per-workspace limits are
# met by one client instead of a new one per notifier. Every attempt it sends is
# a row in the outgoing-call ledger (``core.call_log``, source ``slack``), and a
# 429 is waited out for Slack's Retry-After up to the transport's ceiling
# (``http_sources.MAX_RETRY_AFTER_SECONDS``); a longer pause ends the call with
# its 429 (``SlackApiError``, error ``ratelimited``), never a silent skip.

SLACK_SOURCE = "slack"
#: How many times one Slack call waits out a 429 before it fails.
SLACK_RATE_LIMIT_RETRIES = 2
# Slack answers most errors as HTTP 200 with ``ok: false``; these say the token
# itself was refused (the ledger then records the key as not accepted).
_TOKEN_REFUSALS = frozenset(
    {"invalid_auth", "not_authed", "account_inactive", "token_revoked", "token_expired"}
)

_WEB_CLIENTS: dict[str, Any] = {}
_WEB_CLIENTS_LOCK = threading.Lock()


def slack_web_client(token: str) -> Any:
    """The process's one ``slack_sdk`` WebClient for ``token`` (built on first use)."""
    from alma.core.provider_pacing import key_fingerprint

    key = key_fingerprint([token])
    with _WEB_CLIENTS_LOCK:
        client = _WEB_CLIENTS.get(key)
        if client is None:
            from slack_sdk.http_retry import default_retry_handlers

            client = _logged_web_client_class()(
                token=token,
                retry_handlers=[*default_retry_handlers(), _rate_limit_handler()],
            )
            _WEB_CLIENTS[key] = client
        return client


def _retry_after_seconds(headers: Any) -> float:
    """Slack's Retry-After in seconds (1 s when it sent none)."""
    for name, value in dict(headers or {}).items():
        if str(name).lower() == "retry-after":
            raw = value[0] if isinstance(value, (list, tuple)) and value else value
            try:
                return max(0.0, float(raw))
            except (TypeError, ValueError):
                return 1.0
    return 1.0


def _rate_limit_handler() -> Any:
    """A 429 handler: wait Slack's Retry-After, at most the transport's ceiling."""
    from slack_sdk.http_retry import RetryHandler

    from alma.core import http_deadline
    from alma.core.http_sources import MAX_RETRY_AFTER_SECONDS

    class _SlackRateLimitHandler(RetryHandler):
        def _can_retry(self, *, state, request, response=None, error=None) -> bool:  # noqa: ANN001
            if response is None or response.status_code != 429:
                return False
            wait = _retry_after_seconds(response.headers)
            if wait > MAX_RETRY_AFTER_SECONDS:
                logger.warning(
                    "Slack asked for a %.0f s pause (HTTP 429); not waiting, the call fails", wait
                )
                return False
            return True

        def prepare_for_next_attempt(self, *, state, request, response=None, error=None) -> None:  # noqa: ANN001
            state.next_attempt_requested = True
            wait = _retry_after_seconds(response.headers if response is not None else None)
            logger.info("Slack rate limit (HTTP 429): waiting %.1f s before retrying", wait)
            http_deadline.deadline_sleep(wait)
            state.increment_current_attempt()

    return _SlackRateLimitHandler(max_retry_count=SLACK_RATE_LIMIT_RETRIES)


@lru_cache(maxsize=1)
def _logged_web_client_class() -> type:
    """``WebClient`` whose every HTTP attempt is a row in the outgoing-call ledger.

    ``_perform_urllib_http_request_internal`` is where ``slack_sdk`` sends one
    attempt (its retry loop calls it again), so each attempt is one row.
    """
    from urllib.error import HTTPError

    from slack_sdk import WebClient

    from alma.core.http_sources import record_sdk_call

    class _LoggedWebClient(WebClient):
        def _perform_urllib_http_request_internal(self, url, req):  # noqa: ANN001, ANN202
            started = time.monotonic()
            headers = dict(req.header_items())
            method = req.get_method()
            try:
                resp = super()._perform_urllib_http_request_internal(url, req)
            except HTTPError as exc:
                # The body stays unread for slack_sdk, which reads it next.
                answered = SimpleNamespace(
                    status_code=exc.code, headers=_lower_keys(exc.headers.items() if exc.headers else ()), content=None,
                )
                record_sdk_call(SLACK_SOURCE, method=method, url=url, headers=headers, started=started,
                                response=answered)
                raise
            except Exception as exc:
                record_sdk_call(SLACK_SOURCE, method=method, url=url, headers=headers, started=started, error=exc)
                raise
            body = resp.get("body")
            answer_error = _answer_error(body)
            answered = SimpleNamespace(
                status_code=resp.get("status"), headers=_lower_keys((resp.get("headers") or {}).items()), content=body,
            )
            record_sdk_call(SLACK_SOURCE, method=method, url=url, headers=headers, started=started,
                            response=answered, answer_error=answer_error,
                            key_rejected=answer_error in _TOKEN_REFUSALS)
            return resp

    return _LoggedWebClient


def _lower_keys(items: Any) -> dict[str, Any]:
    """Response headers keyed in lower case, as the ledger reads them."""
    return {str(name).lower(): value for name, value in items}


def _answer_error(body: Any) -> str | None:
    """Slack's ``error`` code from an ``ok: false`` body, else None."""
    if not isinstance(body, str) or not body.startswith("{"):
        return None
    try:
        payload = json.loads(body)
    except ValueError:
        return None
    if isinstance(payload, dict) and payload.get("ok") is False:
        return str(payload.get("error") or "ok_false")
    return None


class SlackNotifier:
    """Send rich Block Kit messages to Slack channels.

    Args:
        token: Slack Bot User OAuth Token.
        default_channel: Fallback channel name or ID when none is specified.

    If *token* is ``None`` the notifier operates in **dry-run mode**: all
    public methods log the intended action but never call the Slack API.
    This allows callers to construct a notifier unconditionally and degrade
    gracefully when Slack is not configured.
    """

    def __init__(
        self,
        token: str | None = None,
        default_channel: str | None = None,
    ) -> None:
        self._token = token
        self._default_channel = default_channel
        # Cache: user-supplied name (channel name OR display name) → Slack channel ID.
        # Avoids re-listing on every send within a single process lifetime.
        self._resolved_channel_cache: dict[str, str] = {}

        if self._token:
            logger.info(
                "SlackNotifier initialized (channel=%s)",
                self._default_channel or "<not set>",
            )
        else:
            logger.warning(
                "SlackNotifier initialized without a token; "
                "messages will not be sent"
            )

    # ------------------------------------------------------------------
    # Lazy WebClient initialization
    # ------------------------------------------------------------------

    def _get_client(self):
        """Return the process's one ``slack_sdk`` WebClient for this token.

        Raises:
            RuntimeError: If no token was provided.
        """
        from alma.core.network_policy import require_network_access

        require_network_access("slack")
        if not self._token:
            raise RuntimeError(
                "Slack token is not configured. Set SLACK_TOKEN env var "
                "or configure slack_token in Settings."
            )
        return slack_web_client(self._token)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    @property
    def is_configured(self) -> bool:
        """Return ``True`` when a Slack token is available."""
        return bool(self._token)

    @property
    def default_channel(self) -> str | None:
        """The configured outbound channel, or None. Never raises.

        :meth:`resolve_channel` raises when nothing is configured because a SEND
        with no target is an error. Reporting status is not a send, so it needs
        the question answered rather than raised.
        """
        return (self._default_channel or "").strip() or None

    # ------------------------------------------------------------------
    # Public accessors for READ paths (Inbox capture)
    # ------------------------------------------------------------------
    # This class is the outbound notifier, but it already owns the token, the
    # WebClient lifecycle and the name→ID cache. The Inbox's Slack channel
    # adapter reads through these rather than re-resolving a second client, so
    # there stays exactly one place that knows how to reach the workspace.

    def get_client(self):
        """The authenticated ``slack_sdk`` WebClient.

        Raises RuntimeError when no token is configured — callers should gate on
        :meth:`is_configured` first.
        """
        return self._get_client()

    def resolve_channel_id(self, target: str) -> str:
        """Resolve a channel name / ``#name`` / display name to a Slack ID.

        Results are cached on the instance, so a polling loop resolves
        ``#alma-inbox`` once rather than listing the workspace every sweep.
        """
        return self._resolve_target(target)

    def auth_status(self) -> dict:
        """Ask Slack about this token, keeping the answer. ``auth.test`` posts nothing.

        ``ok`` is True or False when Slack answered, None when it did not
        (unreachable, or rate limited, which says nothing about the token).
        ``scopes`` is None when Slack sent no scope header.
        """
        from slack_sdk.errors import SlackApiError

        from alma.core.network_policy import NetworkAccessDisabledError

        try:
            response = self._get_client().auth_test()
        except SlackApiError as exc:
            code = (exc.response.get("error") if exc.response is not None else None) or "unknown"
            if code in ("ratelimited", "rate_limited"):
                return {
                    "ok": None,
                    "error": code,
                    "message": "Slack is rate limiting, so it said nothing about the token.",
                    "action": "Try again in a minute.",
                }
            return {
                "ok": False,
                "error": code,
                "message": f"Slack refused the token ({code}).",
                "action": "Paste a current Bot User OAuth Token from the Slack app.",
            }
        except NetworkAccessDisabledError:
            raise
        except Exception as exc:  # noqa: BLE001 - never reached is not a refusal
            return {
                "ok": None,
                "error": "slack_unreachable",
                "message": f"Slack could not be reached ({exc.__class__.__name__}).",
            }
        headers = {str(k).lower(): v for k, v in (response.headers or {}).items()}
        header = headers.get("x-oauth-scopes")
        return {
            "ok": True,
            "team": response.get("team"),
            "scopes": None if header is None else {s.strip() for s in header.split(",")},
        }

    def post_text(self, channel: str | None, text: str) -> bool:
        """Post a plain-text message. The generic outbound send.

        Block Kit renders ALMa's own digests (:meth:`send_paper_alert`,
        :meth:`send_recommendation`); this is the escape hatch for a caller that
        already has a finished string — today, the messaging-plugin interface.
        Same resolution, same client, same cache as every other send, so there
        is exactly ONE object in the process that talks to the workspace.
        """
        if not self.is_configured:
            logger.warning("Slack not configured; skipping text message")
            return False

        try:
            target = self.resolve_channel(channel)
            resolved = self._resolve_target(target)
        except (ValueError, SlackResolveError) as exc:
            # ValueError = nothing to send TO; SlackResolveError = that name is
            # not in this workspace. Both are "not delivered", reported the same
            # way as every other send failure rather than raised at the caller.
            logger.error("Failed to resolve Slack target %r: %s", channel, exc)
            return False

        try:
            response = self._get_client().chat_postMessage(channel=resolved, text=text)
        except RuntimeError:
            raise
        except Exception as exc:  # pragma: no cover - network failures
            logger.error("Failed to send Slack text to %s: %s", resolved, exc)
            return False

        if not response.get("ok"):
            logger.error(
                "Slack API returned ok=False for %s: %s",
                resolved,
                response.get("error", "unknown"),
            )
            return False
        return True

    def resolve_channel(self, channel: str | None = None) -> str:
        """Return the effective channel string, falling back to *default_channel*.

        This returns the user-supplied label (which may be a channel name like
        ``general``, a Slack ID like ``C0123…``, or a display name like
        ``Andrea Costantino``). Resolution to a concrete Slack ID happens at
        send time via :meth:`_resolve_target`.

        Raises:
            ValueError: If no channel can be determined.
        """
        ch = channel or self._default_channel
        if not ch:
            raise ValueError(
                "No Slack channel specified and no default_channel configured"
            )
        return ch

    # ------------------------------------------------------------------
    # Channel-name / display-name resolution
    # ------------------------------------------------------------------

    def _resolve_target(self, target: str) -> str:
        """Resolve a Slack channel name or user display name to a channel ID.

        Mirrors ``scholar-slack-bot``'s ``send_to_slack`` semantics: try the
        input as a channel name first; if that misses, try it as a user
        display name and open a DM. Already-formed Slack IDs (``C…`` /
        ``D…`` / ``G…``) and explicitly prefixed names (``#general``) pass
        straight through.

        Resolved IDs are cached on the notifier instance so a long-lived
        process doesn't re-list workspace members on every send.

        Raises:
            SlackResolveError: When the target cannot be resolved. The message
                starts with ``channel_not_found`` only when both lookups
                completed and matched nothing, or the channel lookup completed
                and Slack only refused the DM fallback; a lookup that could not
                complete is reported as what it was (see :func:`_describe_lookup_failure`)
                so a network outage never reads as a misspelled channel.
        """
        if not target:
            raise SlackResolveError("empty Slack target")

        # Cache hit — fastest path.
        if target in self._resolved_channel_cache:
            return self._resolved_channel_cache[target]

        # Already a Slack ID (channel C…, group G…, DM D…). Use directly.
        if len(target) >= 9 and target[0] in {"C", "D", "G"} and target[1:].isalnum():
            self._resolved_channel_cache[target] = target
            return target

        # Pre-prefixed channel names (#general): chat.postMessage accepts them
        # but `conversations_open` won't, so still pass-through.
        if target.startswith("#"):
            self._resolved_channel_cache[target] = target
            return target

        bare = target.lstrip("@").strip()
        if not bare:
            raise SlackResolveError(f"empty Slack target after strip: {target!r}")

        client = self._get_client()
        # Lookups that raised instead of answering. A miss is only a real
        # "not found" when every lookup actually completed.
        lookup_failures: list[str] = []

        # Try as channel name first.
        try:
            resp = client.conversations_list(
                types="public_channel,private_channel",
                limit=1000,
            )
            for ch in resp.get("channels", []) or []:
                name = str(ch.get("name") or "").strip().lower()
                if name and name == bare.lower():
                    resolved = str(ch.get("id"))
                    self._resolved_channel_cache[target] = resolved
                    logger.info(
                        "Resolved %r via conversations.list -> %s", target, resolved
                    )
                    return resolved
        except Exception as exc:
            logger.warning(
                "conversations.list lookup for %r failed: %s", target, exc
            )
            lookup_failures.append(_describe_lookup_failure("conversations.list", exc))

        # Fall back to user display name -> open DM.
        try:
            resp = client.users_list(limit=1000)
            for user in resp.get("members", []) or []:
                if user.get("deleted") or user.get("is_bot"):
                    continue
                profile = user.get("profile") or {}
                candidates = {
                    str(user.get("name") or "").strip(),
                    str(user.get("real_name") or "").strip(),
                    str(profile.get("display_name") or "").strip(),
                    str(profile.get("real_name") or "").strip(),
                }
                if any(c and c.lower() == bare.lower() for c in candidates):
                    user_id = str(user.get("id") or "")
                    if not user_id:
                        continue
                    dm = client.conversations_open(users=user_id)
                    if dm.get("ok"):
                        channel_obj = dm.get("channel") or {}
                        resolved = str(channel_obj.get("id") or "")
                        if resolved:
                            self._resolved_channel_cache[target] = resolved
                            logger.info(
                                "Resolved %r via users.list -> DM %s",
                                target,
                                resolved,
                            )
                            return resolved
        except Exception as exc:
            logger.warning("users.list lookup for %r failed: %s", target, exc)
            # Slack refusing the DM fallback says nothing about the channel: a
            # capture bot legitimately has no `users:read`. Once the channel
            # lookup has completed, only a failure to reach Slack can change
            # the verdict, so a misspelled channel stays channel_not_found.
            if lookup_failures or not _is_slack_refusal(exc):
                lookup_failures.append(_describe_lookup_failure("users.list", exc))

        if lookup_failures:
            raise SlackResolveError(
                f"could not look up {target!r}: " + "; ".join(lookup_failures)
            )
        raise SlackResolveError(f"channel_not_found: {target!r}")

    # ---- Paper alert -------------------------------------------------

    async def send_paper_alert(
        self,
        channel: str | None,
        papers: list[dict],
        alert_name: str,
    ) -> bool:
        """Format *papers* as a Block Kit message and post to *channel*.

        Args:
            channel: Target Slack channel (name or ID). Falls back to default.
            papers: List of publication dicts. Expected keys:
                title, authors, year, journal, url, citations.
            alert_name: Human-readable alert name shown in the header.

        Returns:
            ``True`` on success, ``False`` on failure.
        """
        if not self.is_configured:
            logger.warning("Slack not configured; skipping paper alert")
            return False

        if not papers:
            logger.info("No papers to send for alert '%s'", alert_name)
            return True

        target = self.resolve_channel(channel)

        # Chunk into runs of _MAX_PAPERS_PER_MESSAGE so a 16+ paper fire
        # produces multiple Slack messages instead of silently truncating.
        # All-or-nothing semantics: return True only when every chunk
        # delivers; the alert evaluator commits `alerted_publications`
        # only on True, so a partial failure leaves the un-acked papers
        # eligible for retry next fire.
        total = len(papers)
        chunk_size = _MAX_PAPERS_PER_MESSAGE
        chunks = [papers[i : i + chunk_size] for i in range(0, total, chunk_size)]
        for index, chunk in enumerate(chunks, start=1):
            start = (index - 1) * chunk_size + 1
            end = start + len(chunk) - 1
            header = (
                f"Alert: {alert_name} -- papers {start}-{end} of {total}"
                if len(chunks) > 1
                else f"Alert: {alert_name} -- {total} new paper(s) found"
            )
            blocks = self._build_paper_alert_blocks(chunk, header)
            fallback_text = header
            ok = await self._post_message(target, blocks, fallback_text)
            if not ok:
                logger.error(
                    "Slack chunk %d/%d failed for alert '%s'; aborting "
                    "remaining sends",
                    index,
                    len(chunks),
                    alert_name,
                )
                return False
        return True

    # ---- Recommendations ---------------------------------------------

    async def send_recommendation(
        self,
        channel: str | None,
        recommendations: list[dict],
    ) -> bool:
        """Send a recommendation digest to Slack.

        Args:
            channel: Target channel (name or ID). Falls back to default.
            recommendations: List of recommendation dicts. Expected keys:
                title, authors, score, source_type, url.

        Returns:
            ``True`` on success, ``False`` on failure.
        """
        if not self.is_configured:
            logger.warning("Slack not configured; skipping recommendations")
            return False

        if not recommendations:
            return True

        target = self.resolve_channel(channel)
        blocks = self._build_recommendation_blocks(recommendations)
        fallback_text = (
            f"New Recommendations -- {len(recommendations)} paper(s) you might like"
        )
        return await self._post_message(target, blocks, fallback_text)

    # ---- Test message -------------------------------------------------

    async def send_test_message(self, channel: str | None = None) -> bool:
        """Send a brief test message to verify connectivity.

        Returns:
            ``True`` on success, ``False`` on failure.
        """
        if not self.is_configured:
            logger.warning("Slack not configured; cannot send test message")
            return False

        target = self.resolve_channel(channel)
        now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        blocks = [
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": "ALMa -- Connection Test",
                    "emoji": True,
                },
            },
            {"type": "divider"},
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": (
                        "If you can see this message, the ALMa Slack "
                        "integration is working correctly.\n\n"
                        f"*Timestamp:* {now}\n"
                        f"*Target:* {target}"
                    ),
                },
            },
        ]
        return await self._post_message(target, blocks, "ALMa connectivity test")

    # ------------------------------------------------------------------
    # Block Kit builders
    # ------------------------------------------------------------------

    def _build_paper_alert_blocks(
        self, papers: list[dict], header_text: str
    ) -> list[dict]:
        """Build Block Kit blocks for a paper alert message.

        ``header_text`` is the exact string rendered as the message header.
        Chunking semantics live in :meth:`send_paper_alert`; this builder
        renders whatever subset of papers it is handed, no slicing or
        overflow note.
        """
        blocks: list[dict] = [
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": header_text,
                    "emoji": True,
                },
            },
            {"type": "divider"},
        ]

        for paper in papers:
            blocks.append(self._format_paper_block(paper))
            blocks.append({"type": "divider"})

        # Footer with timestamp
        now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        blocks.append(
            {
                "type": "context",
                "elements": [
                    {
                        "type": "mrkdwn",
                        "text": f"Sent by ALMa | {now}",
                    }
                ],
            }
        )

        return blocks

    def _format_paper_block(self, paper: dict) -> dict:
        """Create a Block Kit section for a single paper.

        Expected paper dict keys (all optional except title):
            title, authors, year, journal, url, citations, doi, abstract,
            publication_date.
        """
        title = paper.get("title") or "Untitled"
        url = paper.get("url") or paper.get("pub_url") or paper.get("doi") or ""
        if url and url.startswith("10."):
            # Bare DOI -> resolvable link
            url = f"https://doi.org/{url}"
        url = web_link(url)
        authors = paper.get("authors", "")
        year = paper.get("year") or ""
        # Prefer a YYYY-MM-DD when we have one; fall back to bare year.
        pub_date = str(paper.get("publication_date") or "").strip()
        journal = paper.get("journal") or paper.get("venue") or ""
        abstract = str(paper.get("abstract") or "").strip()
        # Match: the entities inside the monitor(s) that triggered this
        # paper (e.g., author names, keywords, topic). Set by
        # _evaluate_rule. _deduplicate_papers joins multiple sources with
        # ", " when the same paper matches more than one rule in the alert.
        # Citations are intentionally NOT rendered: these are new papers
        # by construction (publication_date >= now - 30d), so the count is
        # always 0 / near-0 and adds noise.
        alert_source = str(paper.get("alert_source") or "").strip()

        # Title as clickable link if URL is available
        title_line = f"*{_mrkdwn_link(url, title) if url else _mrkdwn_text(title, _TITLE_CHARS)}*"

        # Build detail lines
        lines: list[str] = [title_line]
        if authors:
            # Abbreviate long author lists, mirroring scholar-slack-bot's
            # "First, [+N], Last" shape.
            author_list = parse_author_names(str(authors))
            if len(author_list) > 4:
                authors_text = (
                    f"{author_list[0]}, [+{len(author_list) - 2}], "
                    f"{author_list[-1]}"
                )
            else:
                authors_text = ", ".join(author_list)
            lines.append(f"Authors: {_mrkdwn_text(authors_text, _AUTHORS_CHARS)}")

        meta_parts: list[str] = []
        if pub_date:
            meta_parts.append(pub_date)
        elif year:
            meta_parts.append(str(year))
        if journal:
            meta_parts.append(str(journal))
        if meta_parts:
            lines.append(_mrkdwn_text(" | ".join(meta_parts), _DETAIL_CHARS))

        if alert_source:
            lines.append(f"Match: {_mrkdwn_text(alert_source, _DETAIL_CHARS)}")

        if abstract:
            # Slack section text caps at 3000 chars; keep abstracts tight so
            # 15 papers in one message stay well under the limit, and so
            # the inbox doesn't read like a full-text dump.
            snippet = abstract.replace("\n", " ").strip()
            if len(snippet) > 280:
                snippet = snippet[:280].rstrip() + "..."
            lines.append(_mrkdwn_text(snippet, _ABSTRACT_CHARS))

        return _mrkdwn_section(lines)

    def _build_recommendation_blocks(
        self, recommendations: list[dict]
    ) -> list[dict]:
        """Build Block Kit blocks for a recommendation digest."""
        count = len(recommendations)
        blocks: list[dict] = [
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": f"New Recommendations -- {count} paper(s) you might like",
                    "emoji": True,
                },
            },
            {"type": "divider"},
        ]

        for rec in recommendations[:_MAX_PAPERS_PER_MESSAGE]:
            blocks.append(self._format_recommendation_block(rec))
            blocks.append({"type": "divider"})

        if count > _MAX_PAPERS_PER_MESSAGE:
            blocks.append(
                {
                    "type": "context",
                    "elements": [
                        {
                            "type": "mrkdwn",
                            "text": (
                                f"_...and {count - _MAX_PAPERS_PER_MESSAGE} "
                                f"more recommendation(s) not shown._"
                            ),
                        }
                    ],
                }
            )

        now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        blocks.append(
            {
                "type": "context",
                "elements": [
                    {
                        "type": "mrkdwn",
                        "text": f"Sent by ALMa | {now}",
                    }
                ],
            }
        )

        return blocks

    def _format_recommendation_block(self, rec: dict) -> dict:
        """Create a Block Kit section for one recommendation."""
        title = rec.get("recommended_title") or rec.get("title", "Untitled")
        url = web_link(rec.get("recommended_url") or rec.get("url"))
        authors = rec.get("recommended_authors") or rec.get("authors", "")
        score = rec.get("score")
        source_type = rec.get("source_type", "")

        title_line = f"*{_mrkdwn_link(url, title) if url else _mrkdwn_text(title, _TITLE_CHARS)}*"

        lines = [title_line]
        if authors:
            lines.append(f"Authors: {_mrkdwn_text(authors, _AUTHORS_CHARS)}")
        meta = []
        if score is not None:
            meta.append(f"Score: {score:.2f}")
        if source_type:
            meta.append(f"Source: {_mrkdwn_text(source_type, _DETAIL_CHARS)}")
        if meta:
            lines.append(" | ".join(meta))

        return _mrkdwn_section(lines)

    # ------------------------------------------------------------------
    # Low-level send
    # ------------------------------------------------------------------

    async def _post_message(
        self,
        channel: str,
        blocks: list[dict],
        fallback_text: str,
    ) -> bool:
        """Post a Block Kit message to Slack.

        This method catches all Slack API errors and returns ``False``
        rather than propagating exceptions, so callers can handle
        failures through the return value.
        """
        try:
            target = self._resolve_target(channel)
        except SlackResolveError as exc:
            logger.error("Failed to resolve Slack target %r: %s", channel, exc)
            return False
        try:
            client = self._get_client()
            response = client.chat_postMessage(
                channel=target,
                blocks=blocks,
                text=fallback_text,
            )
            if response.get("ok"):
                logger.info(
                    "Slack message sent to %s (ts=%s)",
                    target,
                    response.get("ts"),
                )
                return True
            else:
                logger.error(
                    "Slack API returned ok=False: %s",
                    response.get("error", "unknown"),
                )
                return False
        except RuntimeError:
            # Token not configured
            raise
        except Exception as e:
            logger.error("Failed to send Slack message to %s: %s", target, e)
            return False


# ======================================================================
# Factory helper
# ======================================================================


def get_slack_notifier() -> SlackNotifier:
    """Create a :class:`SlackNotifier` from the current configuration.

    Resolution order for the token:
    1. ``SLACK_TOKEN`` environment variable
    2. Unified secret store

    Resolution order for the default channel:
    1. ``SLACK_CHANNEL`` environment variable
    2. ``slack_channel`` key in settings.json

    There is no third source. The token used to be readable from
    ``config/slack.json`` as well, which meant the credential lived in two
    places at once and every Settings save mirrored it back out in plaintext.
    The secret store is now the single owner; a legacy file is imported ONCE by
    ``core.secrets.bootstrap_secret_store`` and never read again.

    Returns:
        A configured :class:`SlackNotifier`. If no token is found the
        notifier is returned in dry-run mode (``is_configured == False``).
    """
    token = None
    channel = None
    try:
        from alma.config import get_slack_channel, get_slack_token
        token = get_slack_token()
        channel = get_slack_channel()
    except Exception:
        token = os.getenv("SLACK_TOKEN")
        channel = os.getenv("SLACK_CHANNEL")

    return SlackNotifier(token=token, default_channel=channel)


def slack_status() -> dict:
    """The ONE answer to "is Slack set up, and for what?".

    Surfaces used to answer this different ways: ``/plugins`` keyed on whether a
    mirrored config FILE was non-empty, ``/settings/test/slack`` on the
    notifier's token. They could disagree — and did, because the file and the
    secret store were separate stores.

    Capability is per DIRECTION, because that is how Slack actually fails: a
    token with a posting channel and no capture channel can send and not
    receive, and the UI has to be able to say so.

    Returns keys:
        ``configured``       — a token is present (the shared prerequisite)
        ``outbound_channel`` — where alerts are POSTED, or None
        ``inbound_channel``  — where captures are READ from, or None
        ``can_send`` / ``can_receive`` — token AND the matching channel
    """
    notifier = get_slack_notifier()
    outbound = notifier.default_channel

    inbound = None
    try:
        from alma.config import get_setting
        from alma.services.inbox_channels.slack import SETTING_INBOX_CHANNEL

        inbound = str(get_setting(SETTING_INBOX_CHANNEL) or "").strip() or None
    except Exception as exc:  # pragma: no cover - defensive
        logger.debug("Could not read the Slack capture channel: %s", exc)

    configured = bool(notifier.is_configured)
    return {
        "configured": configured,
        "outbound_channel": outbound,
        "inbound_channel": inbound,
        "can_send": configured and bool(outbound),
        "can_receive": configured and bool(inbound),
    }
