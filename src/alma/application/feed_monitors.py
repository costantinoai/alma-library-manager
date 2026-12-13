"""Feed monitor management and diagnostics helpers."""

from __future__ import annotations

import json
import logging
import sqlite3
import uuid
from typing import Any

from alma.application.feed_query_language import normalize_keyword_expression
from alma.core.db_write import commit_unless_gated, run_write_unit
from alma.core.redaction import redact_sensitive_data, redact_sensitive_text
from alma.core.sql_helpers import table_exists
from alma.core.time import utcnow

logger = logging.getLogger(__name__)

NON_AUTHOR_MONITOR_TYPES = {"query", "topic", "venue", "preprint", "branch"}
AUTHOR_MONITOR_PREFIX = "author:"
ZERO_YIELD_WARNING_RUNS = 3
#: `candidate_outcomes` keys for a candidate the run accounted for: it became a
#: Feed row, a Feed row already holds it (`existing_feed_<status>`), or it lives
#: in the corpus as a part of another paper. Every other key is a drop.
KNOWN_CANDIDATE_OUTCOMES = frozenset({"created", "non_standalone"})
EXISTING_FEED_OUTCOME_PREFIX = "existing_feed_"


def _json_loads(raw: str | None) -> dict[str, Any]:
    if not raw:
        return {}
    try:
        value = json.loads(raw)
    except ValueError:
        # A stored monitor field that is not JSON reads as empty.
        logger.warning("Feed monitor JSON field unreadable, read as empty: %.80s", raw)
        return {}
    return value if isinstance(value, dict) else {}


def _json_dumps(value: dict[str, Any] | None) -> str | None:
    if not value:
        return None
    return json.dumps(value, ensure_ascii=False, default=str)


def _clear_monitor_feed_items(db: sqlite3.Connection, monitor_id: str) -> int:
    from . import feed as feed_app

    return int(feed_app.clear_feed_items_for_monitor(db, monitor_id) or 0)


def _canonical_monitor_key(monitor_type: str, query: str) -> str:
    raw = " ".join((query or "").strip().split())
    if monitor_type == "query":
        return raw.lower()
    if monitor_type in {"topic", "venue", "preprint", "branch"}:
        return raw.lower()
    return raw


def canonical_source_id(source_id: str) -> str:
    """Normalize an OpenAlex source id to bare ``S<digits>`` form.

    Accepts a bare id or a URL (``https://openalex.org/S12345``); returns the
    upper-cased bare id. A venue monitor's key derives from this (unique per
    source, rename-proof), so it must be canonical.
    """
    sid = (source_id or "").strip()
    if not sid:
        return ""
    if "openalex.org/" in sid:
        sid = sid.rstrip("/").split("/")[-1]
    return sid.upper()


def _clean_filter_keywords(raw: Any) -> list[str]:
    """Normalize a venue monitor's optional keyword filter to a clean list.

    Accepts a list or a comma-separated string; trims, drops blanks, and
    de-duplicates case-insensitively while preserving first-seen order.
    """
    if not raw:
        return []
    if isinstance(raw, str):
        parts = raw.split(",")
    elif isinstance(raw, (list, tuple)):
        parts = [str(p) for p in raw]
    else:
        return []
    out: list[str] = []
    seen: set[str] = set()
    for part in parts:
        token = " ".join(str(part or "").strip().split())
        if not token:
            continue
        key = token.lower()
        if key in seen:
            continue
        seen.add(key)
        out.append(token)
    return out


def dropped_candidates(outcomes: dict[str, int] | None) -> int:
    """Count candidates a run neither stored nor already knew.

    An unknown outcome counts as a drop, so a new way to lose a candidate warns
    until someone decides it is harmless.
    """
    return sum(
        int(count or 0)
        for reason, count in (outcomes or {}).items()
        if reason not in KNOWN_CANDIDATE_OUTCOMES
        and not reason.startswith(EXISTING_FEED_OUTCOME_PREFIX)
    )


def _fetch_monitor_row(db: sqlite3.Connection, monitor_id: str) -> sqlite3.Row | None:
    return db.execute(
        """
        SELECT
            fm.*,
            a.name AS author_name,
            a.openalex_id,
            a.scholar_id,
            a.orcid
        FROM feed_monitors fm
        LEFT JOIN authors a ON a.id = fm.author_id
        WHERE fm.id = ?
        """,
        (monitor_id,),
    ).fetchone()


def _serialize_monitor_row(row: sqlite3.Row) -> dict[str, Any]:
    health, health_reason = _monitor_health(row)
    return {
        "id": row["id"],
        "monitor_type": row["monitor_type"],
        "monitor_key": row["monitor_key"],
        "label": row["label"],
        "enabled": bool(int(row["enabled"] or 0)),
        "author_id": row["author_id"],
        "author_name": row["author_name"],
        "openalex_id": row["openalex_id"],
        "scholar_id": row["scholar_id"],
        "orcid": row["orcid"],
        "config": _json_loads(row["config_json"]),
        "position": int(row["position"] or 0),
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
        "last_checked_at": row["last_checked_at"],
        "last_success_at": row["last_success_at"],
        "last_status": row["last_status"],
        "last_error": row["last_error"],
        "last_result": _json_loads(row["last_result_json"]),
        "health": health,
        "health_reason": health_reason,
    }


def sync_author_monitors(db: sqlite3.Connection) -> None:
    """Mirror followed authors into the unified feed_monitors table."""
    if not table_exists(db, "feed_monitors"):
        return

    # Contract canonicalization already ran on the mutation entry point
    # (apply_follow_state ensures it before mirroring here). Re-running it
    # inside this mirror added a redundant write on every sync (43.1).
    rows = db.execute(
        """
        SELECT fa.author_id, fa.followed_at, a.name
        FROM followed_authors fa
        LEFT JOIN authors a ON a.id = fa.author_id
        """
    ).fetchall()

    now = utcnow().isoformat()
    active_ids: set[str] = set()
    for row in rows:
        author_id = str(row["author_id"] or "").strip()
        if not author_id:
            continue
        monitor_id = f"{AUTHOR_MONITOR_PREFIX}{author_id}"
        active_ids.add(monitor_id)
        label = str(row["name"] or author_id).strip() or author_id
        created_at = str(row["followed_at"] or now)
        db.execute(
            """
            INSERT INTO feed_monitors (
                id, monitor_type, monitor_key, label, author_id,
                config_json, enabled, created_at, updated_at
            )
            VALUES (?, 'author', ?, ?, ?, NULL, 1, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
                monitor_key = excluded.monitor_key,
                label = excluded.label,
                author_id = excluded.author_id,
                updated_at = excluded.updated_at
            """,
            (monitor_id, author_id, label, author_id, created_at, now),
        )

    stale_rows = db.execute(
        "SELECT id FROM feed_monitors WHERE monitor_type = 'author'"
    ).fetchall()
    for row in stale_rows:
        monitor_id = str(row["id"] or "").strip()
        if monitor_id and monitor_id not in active_ids:
            _clear_monitor_feed_items(db, monitor_id)
            db.execute("DELETE FROM feed_monitors WHERE id = ?", (monitor_id,))

    # Caller-owns-transaction: inside a writer-gated unit (author merge, or
    # follow/unfollow via apply_follow_state) the caller commits the whole unit;
    # background refresh callers invoke this standalone and persist immediately.
    commit_unless_gated(db, label="sync_author_monitors")


def _monitor_health(row: sqlite3.Row) -> tuple[str, str | None]:
    enabled = bool(int(row["enabled"] or 0))
    if not enabled:
        return "disabled", "monitor_disabled"

    monitor_type = str(row["monitor_type"] or "").strip()
    if monitor_type == "author":
        author_id = str(row["author_id"] or "").strip()
        if not author_id:
            return "degraded", "missing_author_id"
        if not str(row["openalex_id"] or "").strip():
            if str(row["scholar_id"] or "").strip():
                return "degraded", "missing_openalex_id_for_scholar_monitor"
            return "degraded", "missing_openalex_id"

    last_status = str(row["last_status"] or "").strip().lower()
    if last_status == "failed":
        return "degraded", str(row["last_error"] or "operation_failed").strip() or "operation_failed"
    runs = int(_json_loads(row["last_result_json"]).get("drop_runs") or 0)
    if runs >= ZERO_YIELD_WARNING_RUNS:
        return "degraded", f"Candidates dropped and no new items in {runs} consecutive checks; see monitor diagnostics"
    return "ready", None


def author_monitor_can_fetch(monitor: dict[str, Any]) -> bool:
    """Whether a refresh should ask OpenAlex for this author monitor's works.

    Not the same as ``health == "ready"``: health also reads ``degraded`` after
    any failed refresh. Skipping those re-wrote the same ``failed`` status every
    run, so one DNS outage parked every author monitor for good. A past failure
    is a reason to try again; only a missing author or OpenAlex id makes the
    fetch impossible.
    """
    return bool(
        str(monitor.get("author_id") or "").strip()
        and str(monitor.get("openalex_id") or "").strip()
    )


def list_feed_monitors(db: sqlite3.Connection) -> list[dict[str, Any]]:
    # NOTE: this is a pure read. Do NOT call sync_author_monitors from here —
    # every follow/unfollow mutation and every refresh already syncs the mirror
    # table, and running a write inside a frequently-polled GET was the source
    # of 500s under SQLite lock contention and of slow Feed-page loads.
    if not table_exists(db, "feed_monitors"):
        return []

    rows = db.execute(
        """
        SELECT
            fm.*,
            a.name AS author_name,
            a.openalex_id,
            a.scholar_id,
            a.orcid
        FROM feed_monitors fm
        LEFT JOIN authors a ON a.id = fm.author_id
        ORDER BY
            CASE fm.monitor_type WHEN 'author' THEN 0 WHEN 'topic' THEN 1 ELSE 2 END,
            lower(fm.label),
            fm.created_at DESC
        """
    ).fetchall()

    out: list[dict[str, Any]] = []
    for row in rows:
        out.append(_serialize_monitor_row(row))
    return out


def create_feed_monitor(
    db: sqlite3.Connection,
    *,
    monitor_type: str,
    query: str,
    label: str | None = None,
    config: dict[str, Any] | None = None,
    source_id: str | None = None,
    filter_keywords: list[str] | None = None,
) -> dict[str, Any]:
    monitor_type = str(monitor_type or "").strip().lower()
    if monitor_type not in NON_AUTHOR_MONITOR_TYPES:
        raise ValueError(f"Unsupported monitor type: {monitor_type}")

    normalized_query = " ".join((query or "").strip().split())
    if monitor_type == "query":
        normalized_query = normalize_keyword_expression(normalized_query)
    if not normalized_query:
        raise ValueError("Monitor query cannot be empty")

    extra_config = dict(config or {})
    if monitor_type == "venue":
        # Venue monitors match by OpenAlex source id, never by name-phrase
        # search — so a resolved source id is mandatory. `normalized_query`
        # carries the human-readable journal name for display only.
        resolved_source_id = canonical_source_id(
            source_id or extra_config.get("source_id") or ""
        )
        if not resolved_source_id:
            raise ValueError(
                "A journal monitor needs a resolved OpenAlex source id — "
                "pick a journal via /feed/monitors/venue-search first"
            )
        keywords = _clean_filter_keywords(
            filter_keywords if filter_keywords is not None
            else extra_config.get("filter_keywords")
        )
        extra_config["source_id"] = resolved_source_id
        extra_config["filter_keywords"] = keywords
        # Key on the source id (unique, rename-proof) — not the display name.
        monitor_key = resolved_source_id.lower()
    else:
        monitor_key = _canonical_monitor_key(monitor_type, normalized_query)

    monitor_label = " ".join((label or normalized_query).strip().split()) or normalized_query

    existing = db.execute(
        "SELECT id FROM feed_monitors WHERE monitor_type = ? AND lower(monitor_key) = lower(?)",
        (monitor_type, monitor_key),
    ).fetchone()
    if existing:
        raise sqlite3.IntegrityError("Feed monitor already exists")

    now = utcnow().isoformat()
    monitor_id = uuid.uuid4().hex
    payload = {"query": normalized_query, **extra_config}
    # Single gated INSERT. The duplicate guard above raised IntegrityError
    # before opening the unit, so the route's 409 mapping still fires.
    run_write_unit(
        db,
        lambda: db.execute(
            """
            INSERT INTO feed_monitors (
                id, monitor_type, monitor_key, label, config_json,
                enabled, created_at, updated_at
            )
            VALUES (?, ?, ?, ?, ?, 1, ?, ?)
            """,
            (monitor_id, monitor_type, monitor_key, monitor_label, _json_dumps(payload), now, now),
        ),
        label="feed_monitor_create",
    )
    created = _fetch_monitor_row(db, monitor_id)
    assert created is not None
    return _serialize_monitor_row(created)


def update_feed_monitor(
    db: sqlite3.Connection,
    monitor_id: str,
    *,
    query: str | None = None,
    label: str | None = None,
    config: dict[str, Any] | None = None,
    enabled: bool | None = None,
) -> dict[str, Any] | None:
    row = _fetch_monitor_row(db, monitor_id)
    if row is None:
        return None

    monitor_type = str(row["monitor_type"] or "").strip().lower()
    definition_changed = query is not None or label is not None or config is not None
    current_enabled = int(row["enabled"] or 0)
    next_enabled = int(enabled) if enabled is not None else int(row["enabled"] or 0)

    if monitor_type == "author":
        if definition_changed:
            raise ValueError("Author monitors can only be enabled or disabled from Feed settings")
        now = utcnow().isoformat()

        def _persist_author() -> None:
            # One gated unit: an enable/disable toggle (author monitors can't
            # change their definition) plus the feed-item clear on disable.
            if current_enabled != next_enabled and not next_enabled:
                _clear_monitor_feed_items(db, monitor_id)
            if current_enabled != next_enabled and next_enabled:
                # Re-enable also clears the prior failure status so the row
                # doesn't show a stale error after being turned back on.
                db.execute(
                    """
                    UPDATE feed_monitors
                    SET enabled = ?,
                        last_status = NULL,
                        last_error = NULL,
                        updated_at = ?
                    WHERE id = ?
                    """,
                    (next_enabled, now, monitor_id),
                )
            else:
                db.execute(
                    """
                    UPDATE feed_monitors
                    SET enabled = ?,
                        updated_at = ?
                    WHERE id = ?
                    """,
                    (next_enabled, now, monitor_id),
                )

        run_write_unit(db, _persist_author, label="feed_monitor_update")
        updated = _fetch_monitor_row(db, monitor_id)
        assert updated is not None
        return _serialize_monitor_row(updated)

    current_config = _json_loads(row["config_json"])
    next_config = dict(current_config)
    if config:
        next_config.update(config)

    current_query = str(next_config.get("query") or row["monitor_key"] or "").strip()
    next_query = current_query if query is None else " ".join(str(query or "").strip().split())
    if not next_query:
        raise ValueError("Monitor query cannot be empty")
    if monitor_type == "query":
        next_query = normalize_keyword_expression(next_query)

    next_label = str(label if label is not None else row["label"] or "").strip()
    next_label = " ".join(next_label.split()) or next_query
    next_config["query"] = next_query
    if monitor_type == "venue":
        # A venue's key is its source id, never the display name. A re-link
        # passes a new source_id in `config`; on a valid id we clear the
        # needs_resolution flag so the row re-enables cleanly. Keyword edits
        # flow through config too.
        resolved_source_id = canonical_source_id(str(next_config.get("source_id") or ""))
        if resolved_source_id:
            next_config["source_id"] = resolved_source_id
            next_config.pop("needs_resolution", None)
            next_monitor_key = resolved_source_id.lower()
        else:
            next_monitor_key = str(row["monitor_key"] or "").strip()
        if "filter_keywords" in next_config:
            next_config["filter_keywords"] = _clean_filter_keywords(next_config.get("filter_keywords"))
    else:
        next_monitor_key = _canonical_monitor_key(monitor_type, next_query)

    duplicate = db.execute(
        """
        SELECT id
        FROM feed_monitors
        WHERE monitor_type = ? AND lower(monitor_key) = lower(?) AND id <> ?
        """,
        (monitor_type, next_monitor_key, monitor_id),
    ).fetchone()
    if duplicate:
        raise sqlite3.IntegrityError("Feed monitor already exists")

    now = utcnow().isoformat()
    source_definition_changed = (
        query is not None
        or config is not None
        or next_monitor_key != str(row["monitor_key"] or "").strip()
        or str(next_config.get("query") or "").strip() != str(current_config.get("query") or row["monitor_key"] or "").strip()
    )

    def _persist() -> None:
        # One gated unit: clear stale feed rows when the definition changed (or
        # the monitor was disabled), then apply the update. The duplicate guard
        # above already raised IntegrityError outside the unit (→ route 409).
        if source_definition_changed or (current_enabled != next_enabled and not next_enabled):
            _clear_monitor_feed_items(db, monitor_id)
        if definition_changed:
            # A definition edit invalidates all prior fetch/result state.
            db.execute(
                """
                UPDATE feed_monitors
                SET monitor_key = ?,
                    label = ?,
                    config_json = ?,
                    enabled = ?,
                    last_checked_at = NULL,
                    last_success_at = NULL,
                    last_status = NULL,
                    last_error = NULL,
                    last_result_json = NULL,
                    updated_at = ?
                WHERE id = ?
                """,
                (next_monitor_key, next_label, _json_dumps(next_config), next_enabled, now, monitor_id),
            )
        else:
            if current_enabled != next_enabled and next_enabled:
                db.execute(
                    """
                    UPDATE feed_monitors
                    SET enabled = ?,
                        last_status = NULL,
                        last_error = NULL,
                        updated_at = ?
                    WHERE id = ?
                    """,
                    (next_enabled, now, monitor_id),
                )
            else:
                db.execute(
                    """
                    UPDATE feed_monitors
                    SET enabled = ?,
                        updated_at = ?
                    WHERE id = ?
                    """,
                    (next_enabled, now, monitor_id),
                )

    run_write_unit(db, _persist, label="feed_monitor_update")

    updated = _fetch_monitor_row(db, monitor_id)
    assert updated is not None
    return _serialize_monitor_row(updated)


def reorder_feed_monitors(db: sqlite3.Connection, ordered_ids: list[str]) -> None:
    """Persist a new display order for monitors (used by journal drag-reorder).

    ``ordered_ids`` is the ids in their new order; each row's ``position``
    becomes its index. Ids not present are left untouched (the caller reorders
    one group — e.g. venues — at a time). One gated write unit.
    """
    clean = [str(mid).strip() for mid in (ordered_ids or []) if str(mid).strip()]
    if not clean:
        return

    def _persist() -> None:
        now = utcnow().isoformat()
        for index, monitor_id in enumerate(clean):
            db.execute(
                "UPDATE feed_monitors SET position = ?, updated_at = ? WHERE id = ?",
                (index, now, monitor_id),
            )

    run_write_unit(db, _persist, label="feed_monitor_reorder")


def delete_feed_monitor(db: sqlite3.Connection, monitor_id: str) -> bool:
    row = db.execute(
        "SELECT monitor_type FROM feed_monitors WHERE id = ?",
        (monitor_id,),
    ).fetchone()
    if not row:
        return False
    if str(row["monitor_type"] or "") == "author":
        raise ValueError("Author monitors are owned by the Authors page")

    def _persist() -> None:
        # One gated unit: drop the monitor's feed rows, then the monitor row.
        _clear_monitor_feed_items(db, monitor_id)
        db.execute("DELETE FROM feed_monitors WHERE id = ?", (monitor_id,))

    run_write_unit(db, _persist, label="feed_monitor_delete")
    return True


def lost_yield(result: dict[str, Any]) -> bool:
    """A run counts towards the health warning only if it created nothing AND
    lost candidates. A quiet source whose candidates are all known is healthy.
    The one rule, for a single monitor and for a whole refresh."""
    return (
        dropped_candidates(result.get("candidate_outcomes")) > 0
        and int(result.get("items_created") or 0) == 0
    )


def update_feed_monitor_result(
    db: sqlite3.Connection,
    monitor_id: str,
    *,
    status: str,
    result: dict[str, Any] | None = None,
    error: str | None = None,
) -> None:
    now = utcnow().isoformat()
    if result is not None:
        previous = db.execute(
            "SELECT last_result_json FROM feed_monitors WHERE id = ?", (monitor_id,)
        ).fetchone()
        previous_result = _json_loads(previous["last_result_json"]) if previous else {}
        # The key is `drop_runs`, not the older `zero_yield_runs`: those stored
        # counts also counted quiet runs, so they must not feed this rule.
        counts = status in {"completed", "noop"} and lost_yield(result)
        result["drop_runs"] = int(previous_result.get("drop_runs") or 0) + 1 if counts else 0
    # Errors carry request URLs, and OpenAlex URLs carry `api_key=`; this row is
    # served back by GET /feed/monitors.
    if error:
        error = redact_sensitive_text(error)
    if result:
        result = redact_sensitive_data(result)
    db.execute(
        """
        UPDATE feed_monitors
        SET last_checked_at = ?,
            last_success_at = CASE WHEN ? IN ('completed', 'noop') THEN ? ELSE last_success_at END,
            last_status = ?,
            last_error = ?,
            last_result_json = ?,
            updated_at = ?
        WHERE id = ?
        """,
        (
            now,
            status,
            now,
            status,
            error,
            _json_dumps(result),
            now,
            monitor_id,
        ),
    )


def get_monitor_query(monitor: dict[str, Any]) -> str:
    config = monitor.get("config") if isinstance(monitor.get("config"), dict) else {}
    monitor_type = str(monitor.get("monitor_type") or "").strip().lower()
    raw_query = str((config or {}).get("query") or monitor.get("monitor_key") or "").strip()
    if not raw_query:
        return ""
    if monitor_type == "venue":
        # Venue matching is by OpenAlex source id (see feed._run_monitor_source_search),
        # not a name-phrase search — so return the display name unquoted. It is
        # used for logging / the diagnostic `monitor_query` only.
        return raw_query
    if monitor_type == "preprint":
        return raw_query
    if monitor_type == "branch":
        branch_hint = str((config or {}).get("branch_label") or "").strip()
        return f"{raw_query} {branch_hint}".strip()
    return raw_query
