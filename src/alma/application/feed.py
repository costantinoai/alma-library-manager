"""Feed use-cases backed by v3 feed_items table."""

from __future__ import annotations

import json
import logging
import re
import sqlite3
import uuid
from collections import Counter
from collections.abc import Callable
from concurrent.futures import as_completed
from datetime import datetime, timedelta

from alma.application.feed_query_language import (
    FeedQuerySyntaxError,
    keyword_expression_matches,
    keyword_retrieval_query,
)
from alma.application.ingest import job_id_of
from alma.core.concurrency import bounded_thread_pool
from alma.core.db_write import commit_unless_gated, write_in_timed_sections, write_section
from alma.core.derived_cache import DERIVED
from alma.core.http_sources import (
    openalex_usage_delta,
    openalex_usage_snapshot,
    source_diagnostics_scope,
)
from alma.core.operations.activity import last_completed_result
from alma.core.paper_tiers import promote_to_full
from alma.core.redaction import redact_sensitive_data, redact_sensitive_text
from alma.core.settings_helpers import (
    setting_bool as _setting_bool,
)
from alma.core.settings_helpers import (
    setting_float as _setting_float,
)
from alma.core.settings_helpers import (
    setting_int as _setting_int,
)
from alma.core.settings_helpers import upsert_discovery_setting
from alma.core.sql_helpers import standalone_paper_sql, table_exists
from alma.core.time import utcnow
from alma.discovery.defaults import DISCOVERY_SETTINGS_DEFAULTS
from alma.openalex.work_types import proposed_work_type_sql

from . import feed_monitors as monitor_app
from . import library as library_app
from . import paper_actions

logger = logging.getLogger(__name__)

_MONITOR_QUERY_STOPWORDS = {
    "the",
    "and",
    "for",
    "with",
    "from",
    "into",
    "this",
    "that",
    "using",
    "based",
    "study",
    "analysis",
    "approach",
    "approaches",
    "method",
    "methods",
}

VALID_FEED_ACTIONS = {
    "add",
    "like",
    "love",
    "dislike",
    "dismiss",
}
# Resting `feed_items.status` values. Note that `dismiss` is an *action* that
# settles to the `dismissed` status (hidden from the inbox forever); every
# other action settles to a status that matches its own name.
VALID_FEED_STATUSES = {"new", "dismissed", *(VALID_FEED_ACTIONS - {"dismiss"})}

#: How far back the Feed shows a paper, in days: by its publication date, else
#: by when a monitor first fetched it. The list route, Home and the stale-score
#: rescore read this one number.
FEED_INBOX_DAYS = 60

#: Activity operation key of the background rescore of stale Feed scores.
FEED_RESCORE_OPERATION_KEY = "feed.rescore_stale"

#: Feed items scored and written per batch; a stop asked in Activity takes
#: effect between batches.
FEED_SCORE_BATCH = 50

# What a stored Feed score was computed with, read from its own breakdown
# (`ranker.apply_repaired_prior` stamps both). NULL for an unscored row or one
# whose breakdown is not JSON.
_SCORED_RANKER_SQL = (
    "(CASE WHEN json_valid(fi.score_breakdown) "
    "THEN json_extract(fi.score_breakdown, '$.ranker_version') END)"
)
_SCORED_CALIBRATION_SQL = (
    "(CASE WHEN json_valid(fi.score_breakdown) "
    "THEN json_extract(fi.score_breakdown, '$.explanation.calibration.version') END)"
)
# A stored score measured without the paper's own vector: the scoring pass ran
# before the vector was stored, or none exists (`measure_candidate` writes
# `candidate_embedding_ready`). False only for a JSON breakdown that says so.
_SCORED_WITHOUT_VECTOR_SQL = (
    "(CASE WHEN json_valid(fi.score_breakdown) "
    "THEN json_extract(fi.score_breakdown, '$.candidate_embedding_ready') END) = 0"
)


def _vector_arrived_sql() -> str:
    """A Feed row scored without its paper's vector, whose vector of the active
    model is stored now. One ``?``: the active embedding model."""
    return (
        f"({_SCORED_WITHOUT_VECTOR_SQL} AND EXISTS (SELECT 1 FROM publication_embeddings pe "
        "WHERE pe.paper_id = fi.paper_id AND pe.model = ?))"
    )


def feed_view_cutoff(days: int = FEED_INBOX_DAYS) -> str:
    """The oldest timestamp still in the Feed's view (see :func:`_in_view_sql`)."""
    return (utcnow() - timedelta(days=int(days))).isoformat()


def _in_view_sql(paper_alias: str = "p", item_alias: str = "fi") -> str:
    """The Feed's time window as SQL, one ``?`` for :func:`feed_view_cutoff`.

    By publication date when known, else by when the monitor first saw the
    paper. Deliberately no year-only fallback: stamping papers with YYYY-01-01
    corrupts chronological filters for every paper without a full date.
    """
    return f"COALESCE(NULLIF({paper_alias}.publication_date, ''), {item_alias}.fetched_at) >= ?"


def clear_feed_items_for_monitor(db: sqlite3.Connection, monitor_id: str) -> int:
    """Delete the unjudged feed rows owned by one monitor definition.

    A row the user judged is their record, not the monitor's: it stays when the
    monitor, or the author behind it, goes away.
    """
    if not table_exists(db, "feed_items"):
        return 0
    cursor = db.execute(
        "DELETE FROM feed_items WHERE COALESCE(monitor_id, '') = ? AND status = 'new'",
        (str(monitor_id or "").strip(),),
    )
    return int(cursor.rowcount or 0)


def prune_feed_items_for_missing_monitors(db: sqlite3.Connection) -> int:
    """Remove unjudged feed rows whose monitor definition no longer exists."""
    if not table_exists(db, "feed_items") or not table_exists(db, "feed_monitors"):
        return 0
    cursor = db.execute(
        """
        DELETE FROM feed_items
        WHERE COALESCE(monitor_id, '') <> ''
          AND status = 'new'
          AND NOT EXISTS (
              SELECT 1
              FROM feed_monitors fm
              WHERE fm.id = feed_items.monitor_id
          )
        """
    )
    return int(cursor.rowcount or 0)


def _parse_json_dict(raw: object) -> dict:
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str) and raw.strip():
        try:
            value = json.loads(raw)
            return value if isinstance(value, dict) else {}
        except Exception:
            return {}
    return {}


def _candidate_publication_date(candidate: dict) -> str | None:
    """Return a real YYYY-MM-DD publication date, or None.

    We deliberately do NOT fall back to ``{year}-01-01`` when only a
    publication_year is known. Storing a fabricated Jan-1 date makes every
    downstream date filter (the Feed's chronological window, "recent" sort)
    silently wrong. Consumers should fall back to ``feed_items.fetched_at``
    or ``papers.fetched_at`` when ``publication_date`` is empty — that is
    the historical fetch log the system already maintains.

    The ONE date owner (``core.time``) reads it: ``2024-06`` or ``2024`` is a
    month or a year, not 1 June or 1 January (release audit 2026-11-28).
    """
    for partial in _candidate_partial_dates(candidate):
        day = partial.iso_day()
        if day:
            return day
    return None


def _candidate_partial_dates(candidate: dict) -> list:
    from alma.core.time import partial_date_from_text

    out = []
    for key in ("publication_date", "published_date", "date"):
        partial = partial_date_from_text(candidate.get(key))
        if partial is not None:
            out.append(partial)
    return out


def _candidate_year(candidate: dict) -> int | None:
    raw_year = candidate.get("year")
    try:
        if raw_year is not None and str(raw_year).strip():
            return int(raw_year)
    except (TypeError, ValueError):
        pass
    partials = _candidate_partial_dates(candidate)
    return partials[0].year if partials else None


def _query_terms(query: str) -> list[str]:
    terms = re.findall(r"[a-z0-9]+", str(query or "").lower())
    ordered: list[str] = []
    seen: set[str] = set()
    for term in terms:
        if len(term) < 3 or term in _MONITOR_QUERY_STOPWORDS or term in seen:
            continue
        seen.add(term)
        ordered.append(term)
    return ordered


def _text_tokens(value: object) -> list[str]:
    return re.findall(r"[a-z0-9]+", str(value or "").lower())


def _term_matches_tokens(term: str, tokens: list[str]) -> bool:
    if not term or not tokens:
        return False
    return term in set(tokens)


def _terms_within_window(terms: list[str], tokens: list[str], *, window: int) -> bool:
    if not terms or not tokens:
        return False
    if len(terms) == 1:
        return _term_matches_tokens(terms[0], tokens)
    span = max(window, len(terms))
    for start in range(0, max(0, len(tokens) - span + 1)):
        segment = tokens[start:start + span]
        if all(term in segment for term in terms):
            return True
    return False


def _phrase_matches_tokens(terms: list[str], tokens: list[str]) -> bool:
    if not terms or not tokens:
        return False
    phrase_len = len(terms)
    for start in range(0, max(0, len(tokens) - phrase_len + 1)):
        if tokens[start:start + phrase_len] == terms:
            return True
    return False


def _candidate_topic_texts(candidate: dict) -> list[str]:
    texts: list[str] = []
    for topic in candidate.get("topics") or []:
        if isinstance(topic, dict):
            for key in ("term", "display_name", "field", "subfield", "domain"):
                value = str(topic.get(key) or "").strip()
                if value:
                    texts.append(value)
        else:
            value = str(topic or "").strip()
            if value:
                texts.append(value)
    for keyword in candidate.get("keywords") or []:
        if isinstance(keyword, dict):
            value = str(keyword.get("keyword") or keyword.get("display_name") or "").strip()
        else:
            value = str(keyword or "").strip()
        if value:
            texts.append(value)
    category = str(candidate.get("category") or "").strip()
    if category:
        texts.append(category)
    seen: set[str] = set()
    ordered: list[str] = []
    for value in texts:
        key = value.lower()
        if key in seen:
            continue
        seen.add(key)
        ordered.append(value)
    return ordered


def _monitor_match_details(query: str, candidate: dict) -> dict[str, float | int]:
    terms = _query_terms(query)
    if not terms:
        return {
            "score": 1.0,
            "coverage": 1.0,
            "title_matches": 0,
            "abstract_matches": 0,
            "topic_matches": 0,
            "journal_matches": 0,
            "phrase_hit": 0,
            "topic_phrase_hit": 0,
            "title_window_hit": 0,
            "abstract_window_hit": 0,
            "topic_window_hit": 0,
        }

    title_tokens = _text_tokens(candidate.get("title"))
    abstract_tokens = _text_tokens(candidate.get("abstract"))
    topic_texts = _candidate_topic_texts(candidate)
    topic_tokens = _text_tokens(" ".join(topic_texts))
    context_tokens = title_tokens + abstract_tokens + topic_tokens

    coverage = sum(1 for term in terms if _term_matches_tokens(term, context_tokens)) / len(terms)
    title_coverage = sum(1 for term in terms if _term_matches_tokens(term, title_tokens)) / len(terms)
    title_matches = sum(1 for term in terms if _term_matches_tokens(term, title_tokens))
    abstract_coverage = sum(1 for term in terms if _term_matches_tokens(term, abstract_tokens)) / len(terms)
    abstract_matches = sum(1 for term in terms if _term_matches_tokens(term, abstract_tokens))
    topic_coverage = sum(1 for term in terms if _term_matches_tokens(term, topic_tokens)) / len(terms)
    topic_matches = sum(1 for term in terms if _term_matches_tokens(term, topic_tokens))
    proximity_window = max(len(terms) + 2, 5)
    phrase_hit = int(
        _phrase_matches_tokens(terms, title_tokens)
        or _phrase_matches_tokens(terms, abstract_tokens)
    )
    topic_phrase_hit = int(
        any(_phrase_matches_tokens(terms, _text_tokens(text)) for text in topic_texts)
    )
    title_window_hit = int(_terms_within_window(terms, title_tokens, window=proximity_window))
    abstract_window_hit = int(_terms_within_window(terms, abstract_tokens, window=proximity_window))
    topic_window_hit = int(_terms_within_window(terms, topic_tokens, window=proximity_window))
    score = (
        (title_coverage * 0.38)
        + (abstract_coverage * 0.32)
        + (topic_coverage * 0.18)
        + (coverage * 0.12)
        + (0.12 if phrase_hit else 0.0)
        + (0.08 if topic_phrase_hit else 0.0)
    )
    return {
        "score": round(min(1.0, score), 4),
        "coverage": round(coverage, 4),
        "title_matches": title_matches,
        "abstract_matches": abstract_matches,
        "topic_matches": topic_matches,
        "journal_matches": 0,
        "phrase_hit": phrase_hit,
        "topic_phrase_hit": topic_phrase_hit,
        "title_window_hit": title_window_hit,
        "abstract_window_hit": abstract_window_hit,
        "topic_window_hit": topic_window_hit,
    }


def _monitor_has_explicit_support(
    monitor_type: str,
    query: str,
    candidate: dict,
    match_details: dict[str, float | int],
) -> bool:
    terms = _query_terms(query)
    if not terms:
        return True

    normalized_monitor_type = str(monitor_type or "").strip().lower()
    title_matches = int(match_details.get("title_matches") or 0)
    abstract_matches = int(match_details.get("abstract_matches") or 0)
    topic_matches = int(match_details.get("topic_matches") or 0)
    phrase_hit = bool(match_details.get("phrase_hit"))
    topic_phrase_hit = bool(match_details.get("topic_phrase_hit"))
    title_window_hit = bool(match_details.get("title_window_hit"))
    abstract_window_hit = bool(match_details.get("abstract_window_hit"))
    topic_window_hit = bool(match_details.get("topic_window_hit"))
    source_api = str(candidate.get("source_api") or "").strip().lower()
    if len(terms) == 1:
        return (title_matches + abstract_matches + topic_matches) >= 1
    if normalized_monitor_type == "topic":
        return phrase_hit or (source_api == "openalex" and topic_phrase_hit)
    if phrase_hit:
        return True
    if title_matches >= len(terms) and title_window_hit:
        return True
    if abstract_matches >= len(terms) and abstract_window_hit:
        return True
    if source_api == "openalex" and (topic_phrase_hit or (topic_matches >= len(terms) and topic_window_hit)):
        return True
    return False


def _monitor_search_limit(monitor: dict, base_limit: int) -> int:
    monitor_type = str(monitor.get("monitor_type") or "").strip().lower()
    if monitor_type == "topic":
        return min(50, max(base_limit, base_limit * 2))
    return base_limit


def _filter_monitor_candidates(
    *,
    monitor: dict,
    query: str,
    candidates: list[dict],
    from_year: int | None,
) -> tuple[list[dict], dict[str, int]]:
    monitor_type = str(monitor.get("monitor_type") or "").strip().lower()
    filtered: list[dict] = []
    rejected_recency = 0
    rejected_match = 0

    for candidate in candidates:
        next_candidate = dict(candidate)
        candidate_year = _candidate_year(next_candidate)
        if from_year is not None and candidate_year is not None and candidate_year < from_year:
            rejected_recency += 1
            continue

        if monitor_type == "query":
            title = str(next_candidate.get("title") or "").strip()
            abstract = str(next_candidate.get("abstract") or "").strip()
            matches = keyword_expression_matches(expression=query, title=title, abstract=abstract)
            next_candidate["monitor_match_score"] = 1.0 if matches else 0.0
            next_candidate["monitor_match_coverage"] = 1.0 if matches else 0.0
            next_candidate["monitor_title_matches"] = 0
            next_candidate["monitor_journal_matches"] = 0
            if not matches:
                rejected_match += 1
                continue
        elif monitor_type == "topic":
            match_details = _monitor_match_details(query, next_candidate)
            match_score = float(match_details["score"])
            next_candidate["monitor_match_score"] = match_score
            next_candidate["monitor_match_coverage"] = float(match_details["coverage"])
            next_candidate["monitor_title_matches"] = int(match_details["title_matches"])
            next_candidate["monitor_journal_matches"] = int(match_details["journal_matches"])
            has_explicit_support = _monitor_has_explicit_support(monitor_type, query, next_candidate, match_details)
            if match_score < 0.45 or not has_explicit_support:
                rejected_match += 1
                continue
        elif monitor_type == "venue":
            # Membership is already guaranteed by the source-id fetch. The
            # optional keyword filter narrows a high-volume journal: admit a
            # paper iff ANY keyword matches (case-insensitive) in title OR
            # abstract. Empty list => whole venue admitted.
            config = monitor.get("config") if isinstance(monitor.get("config"), dict) else {}
            keywords = [str(k).strip().lower() for k in ((config or {}).get("filter_keywords") or []) if str(k).strip()]
            next_candidate["monitor_match_score"] = 1.0
            next_candidate["monitor_match_coverage"] = 1.0
            next_candidate["monitor_title_matches"] = 0
            next_candidate["monitor_journal_matches"] = 0
            if keywords:
                haystack = (
                    f"{next_candidate.get('title') or ''} "
                    f"{next_candidate.get('abstract') or ''}"
                ).lower()
                if not any(kw in haystack for kw in keywords):
                    rejected_match += 1
                    continue

        filtered.append(next_candidate)

    return filtered, {
        "raw_candidates": len(candidates),
        "accepted_candidates": len(filtered),
        "rejected_recency": rejected_recency,
        "rejected_match": rejected_match,
    }


def _resolve_feed_from_year(settings: dict[str, str]) -> int:
    from alma.config import get_fetch_year

    current_year = utcnow().year
    recency_years = _setting_int(
        settings,
        "monitor_defaults.recency_years",
        int(DISCOVERY_SETTINGS_DEFAULTS["monitor_defaults.recency_years"]),
        0,
        10,
    )
    recent_floor = current_year - recency_years
    global_fetch_year = get_fetch_year()
    if global_fetch_year is None:
        return recent_floor
    try:
        return max(recent_floor, int(global_fetch_year))
    except (TypeError, ValueError):
        return recent_floor


def _fetch_monitor_works(
    db: sqlite3.Connection,
    openalex_ids: list[str],
    *,
    from_year: int | None,
    per_author_limit: int,
) -> dict[str, list[dict]]:
    """Recent works per monitored author, profiles merged into them included.

    OpenAlex keeps delivering new works under a merged-away id, so a monitor
    that asks only for the survivor misses them. Results come back under the
    monitored id, one entry per work.
    """
    from alma.core.author_identity import merged_ids_of
    from alma.openalex.client import batch_fetch_recent_works_for_authors

    merged = {oid: merged_ids_of(db, oid) for oid in openalex_ids}
    fetched = batch_fetch_recent_works_for_authors(
        [*openalex_ids, *(alt for alts in merged.values() for alt in alts)],
        from_year=from_year,
        per_author_limit=per_author_limit,
    )
    for oid, alts in merged.items():
        works = list(fetched.get(oid) or [])
        seen = {str(work.get("id") or work.get("openalex_id") or "") for work in works}
        for alt in alts:
            for work in fetched.pop(alt, None) or []:
                key = str(work.get("id") or work.get("openalex_id") or "")
                if not key or key not in seen:
                    seen.add(key)
                    works.append(work)
        fetched[oid] = works
    return fetched


def store_candidate_papers(
    db: sqlite3.Connection,
    candidates: list[dict],
    *,
    now: str,
    path: str = "feed",
    pending_hydration_ids: set[str] | None = None,
    candidate_outcomes: dict[str, int] | None = None,
) -> list[str | None]:
    """Store gathered candidates through THE paper writer; the row id per candidate (None: not stored).

    A candidate is the normalised-work vocabulary (`application.ingest`), as
    every monitor source builds it. A new row is FULL, ``tracked``, from
    ``feed``, stamped ``added_at`` (when Feed first saw it). Runs inside the
    caller's write section. The hydration sweep is the caller's ONE sweep after
    its loops (``pending_hydration_ids``), so ``sweep=False`` here.
    """
    from alma.application.ingest import IngestItem, persist

    outcome = persist(
        db,
        [
            IngestItem(
                work=candidate,
                key=str(index),
                source=str(candidate.get("source_api") or "").strip(),
                new_row={"added_at": now},
            )
            for index, candidate in enumerate(candidates)
        ],
        tier="full",
        origin="feed",
        path=path,
        sweep=False,
    )
    if pending_hydration_ids is not None:
        pending_hydration_ids.update(outcome.hydration_ids)
    out: list[str | None] = []
    for result in outcome.results:
        if result.action == "skipped" and candidate_outcomes is not None:
            reason = "invalid_candidate" if result.reason == "no_title" else result.reason
            candidate_outcomes[reason] = candidate_outcomes.get(reason, 0) + 1
        out.append(result.paper_id)
    return out


def _insert_feed_item(
    db: sqlite3.Connection,
    *,
    paper_id: str,
    author_id: str,
    fetched_at: str,
    monitor_id: str | None,
    monitor_type: str | None,
    monitor_label: str | None,
    candidate_outcomes: dict[str, int] | None = None,
) -> bool:
    # Components (figures / SI / datasets / author responses) live in the
    # corpus but never enter the Feed inbox — they're shown inside their parent
    # paper's popup. ONE gate here keeps every monitor loop DRY and also
    # protects retroactively (a paper re-classified as a component by the
    # backfill stops producing new feed items).
    # A work type the Feed never proposes (a book chapter) is stored in the
    # corpus but gets no feed item either.
    row = db.execute(
        f"SELECT {standalone_paper_sql('p')} AS standalone, "
        f"{proposed_work_type_sql('p')} AS proposed FROM papers p WHERE p.id = ?",
        (paper_id,),
    ).fetchone()
    if row is None or not row["standalone"] or not row["proposed"]:
        if candidate_outcomes is not None:
            # A missing row is a lost candidate; a subordinate or unproposed one is stored.
            if row is None:
                reason = "paper_not_stored"
            elif not row["standalone"]:
                reason = "non_standalone"
            else:
                reason = "not_proposed_work_type"
            candidate_outcomes[reason] = candidate_outcomes.get(reason, 0) + 1
        return False

    feed_id = uuid.uuid4().hex
    db.execute(
        """INSERT OR IGNORE INTO feed_items
           (id, paper_id, author_id, monitor_id, monitor_type, monitor_label, fetched_at, status, signal_value)
           VALUES (?, ?, ?, ?, ?, ?, ?, 'new', 0)""",
        (feed_id, paper_id, author_id, monitor_id, monitor_type, monitor_label, fetched_at),
    )
    created = db.execute("SELECT changes()").fetchone()[0] > 0
    if created:  # shown: a LIGHT paper turns FULL (ledger 106 1b); the hydration drain sweeps it
        promote_to_full(db, [paper_id], reason="feed", auto_schedule=False)
    if candidate_outcomes is not None:
        if created:
            reason = "created"
        else:
            existing = db.execute(
                "SELECT status FROM feed_items WHERE paper_id = ? AND author_id = ?",
                (paper_id, author_id),
            ).fetchone()
            reason = f"existing_feed_{existing['status']}" if existing else "insert_conflict"
        candidate_outcomes[reason] = candidate_outcomes.get(reason, 0) + 1
    return created


def _source_counts(candidates: list[dict]) -> dict[str, int]:
    """How many gathered candidates each source API returned (local, no DB)."""
    counts: dict[str, int] = {}
    for candidate in candidates:
        source_name = str(candidate.get("source_api") or "").strip()
        if source_name:
            counts[source_name] = int(counts.get(source_name) or 0) + 1
    return counts


def _write_monitor_candidates(
    db: sqlite3.Connection,
    monitor: dict,
    candidates: list[dict],
    *,
    feed_author_id: str,
    now: str,
    pending_hydration_ids: set[str],
    candidate_outcomes: dict[str, int],
) -> int:
    """Write one monitor's gathered candidates; return the feed items created.

    THE write path for every Feed monitor refresh (golden rule 1): the
    candidates were fetched before this call, so the writes run in writer-gated
    ``BEGIN IMMEDIATE`` sections cut by time (``write_in_timed_sections``). One
    section per monitor held the gate 14.7 s for a prolific author under load.
    The caller must be the outermost writer (no gate held), as Feed refresh
    jobs and routes are; a nested call raises ``NestedWriteUnitError``.
    """
    monitor_id = str(monitor.get("id") or "")
    monitor_type = str(monitor.get("monitor_type") or "")
    monitor_label = str(monitor.get("label") or "")
    created = 0

    def _write_one(candidate: dict) -> None:
        nonlocal created
        paper_id = store_candidate_papers(
            db, [candidate], now=now, pending_hydration_ids=pending_hydration_ids, candidate_outcomes=candidate_outcomes
        )[0]
        if paper_id and _insert_feed_item(
            db,
            paper_id=paper_id,
            author_id=feed_author_id,
            fetched_at=now,
            monitor_id=monitor_id,
            monitor_type=monitor_type,
            monitor_label=monitor_label,
            candidate_outcomes=candidate_outcomes,
        ):
            created += 1

    write_in_timed_sections(db, candidates, _write_one, label=f"feed {monitor_type or 'monitor'} candidates")
    return created


def _record_monitor_results(
    db: sqlite3.Connection,
    results: list[tuple[str, str, dict, str | None]],
) -> None:
    """Store ``(monitor_id, status, result, error)`` rows on their monitors.

    THE write path for a Feed monitor's last result: writer-gated sections cut
    by time, so a batch of failed monitors never holds the gate for long.
    """
    def _write_one(row: tuple[str, str, dict, str | None]) -> None:
        monitor_id, status, result, error = row
        monitor_app.update_feed_monitor_result(db, str(monitor_id), status=status, result=result, error=error)

    write_in_timed_sections(db, results, _write_one, label="feed monitor result")


def _record_monitor_result(
    db: sqlite3.Connection,
    monitor_id: str,
    *,
    status: str,
    result: dict,
    error: str | None,
) -> None:
    """One monitor's last result through :func:`_record_monitor_results`."""
    _record_monitor_results(db, [(str(monitor_id), status, result, error)])


def latest_feed_fetch_window(db: sqlite3.Connection) -> tuple[str | None, str | None]:
    """Return window for latest successful Feed fetch, including no-op runs.

    Every way a Feed refresh runs counts: the Refresh button, one monitor, and
    the scheduled run. ``started_at`` bounds Feed's New list, so each run must
    own its row (see `refresh_feed_inbox_periodic`).
    """
    try:
        row = db.execute(
            """
            SELECT started_at, finished_at
            FROM operation_status
            WHERE status IN ('completed', 'noop')
              AND (
                operation_key IN ('feed.refresh_inbox', 'feed.refresh_periodic')
                OR operation_key LIKE 'feed.monitor.refresh:%'
              )
              AND COALESCE(started_at, '') <> ''
              AND COALESCE(finished_at, '') <> ''
            ORDER BY finished_at DESC
            LIMIT 1
            """
        ).fetchone()
    except sqlite3.OperationalError:
        return None, None
    if not row:
        return None, None
    return str(row["started_at"] or "").strip() or None, str(row["finished_at"] or "").strip() or None


FEED_NEW_LOOKBACK_HOURS = 24


def feed_new_window(
    db: sqlite3.Connection,
    *,
    now: datetime | None = None,
) -> tuple[str, str, str]:
    """Return the two windows whose union defines Feed ``New``.

    A paper is new when any of its Feed rows was fetched either:

    * during the latest completed/no-op Feed refresh; or
    * within the rolling last 24 hours.

    The latest refresh may be older than 24 hours, so it remains a separate
    bounded interval rather than being folded into one overly broad cutoff.
    """
    recent_cutoff = (
        (now or utcnow())
        - timedelta(hours=FEED_NEW_LOOKBACK_HOURS)
    ).isoformat()
    latest_start, latest_finish = latest_feed_fetch_window(db)
    return recent_cutoff, latest_start or "", latest_finish or ""


def _new_feed_time_predicate(alias: str) -> str:
    """SQL predicate shared by the New list, card pills, and nav count."""
    return f"""(
        {alias}.fetched_at >= ?
        OR (
            ? <> ''
            AND {alias}.fetched_at >= ?
            AND {alias}.fetched_at <= ?
        )
    )"""


def _new_feed_window_params(
    db: sqlite3.Connection,
    *,
    now: datetime | None = None,
) -> tuple[str, str, str, str]:
    recent_cutoff, latest_start, latest_finish = feed_new_window(db, now=now)
    return recent_cutoff, latest_start, latest_start, latest_finish


def _new_feed_paper_ids(
    db: sqlite3.Connection,
    *,
    now: datetime | None = None,
) -> set[str]:
    """Distinct paper ids matching the canonical New time predicate."""
    rows = db.execute(
        f"""
        SELECT DISTINCT fi.paper_id
        FROM feed_items fi
        WHERE {_new_feed_time_predicate("fi")}
        """,
        _new_feed_window_params(db, now=now),
    ).fetchall()
    return {str(row["paper_id"]) for row in rows if row["paper_id"]}


#: KV key holding the ISO timestamp of the last time the user actually LOOKED
#: at the Feed. Lives in the same `discovery_settings` store as every other
#: durable app setting.
FEED_LAST_SEEN_KEY = "feed.last_seen_at"


def get_feed_last_seen(db: sqlite3.Connection) -> str | None:
    """When the user last opened the Feed, or None if they never have."""
    try:
        row = db.execute(
            "SELECT value FROM discovery_settings WHERE key = ?", (FEED_LAST_SEEN_KEY,)
        ).fetchone()
    except sqlite3.OperationalError:
        return None
    value = str((row["value"] if row else "") or "").strip()
    return value or None


def count_new_feed_items(
    db: sqlite3.Connection,
    *,
    since_days: int = FEED_INBOX_DAYS,
    now: datetime | None = None,
) -> int:
    """Count distinct visible papers in the canonical New time windows.

    Action state does not change recency: saving, liking, or queueing a paper
    leaves it New until it ages out of both windows. Dismiss remains the sole
    action that hides a Feed paper.
    """
    inbox_cutoff = (
        (now or utcnow())
        - timedelta(days=int(since_days))
    ).isoformat()
    try:
        row = db.execute(
            f"""
            WITH per_paper AS (
                SELECT
                    fi.paper_id,
                    MIN(fi.fetched_at) AS earliest,
                    MAX(
                        CASE WHEN {_new_feed_time_predicate("fi")}
                        THEN 1 ELSE 0 END
                    ) AS is_new,
                    MAX(
                        CASE WHEN COALESCE(fi.status, 'new') <> 'dismissed'
                        THEN 1 ELSE 0 END
                    ) AS is_visible
                FROM feed_items fi
                GROUP BY fi.paper_id
            )
            SELECT COUNT(*) AS c
            FROM per_paper pp
            LEFT JOIN papers p ON p.id = pp.paper_id
            WHERE pp.is_new = 1
              AND pp.is_visible = 1
              AND COALESCE(NULLIF(p.publication_date, ''), pp.earliest) >= ?
              AND {standalone_paper_sql("p")}
            """,
            (*_new_feed_window_params(db, now=now), inbox_cutoff),
        ).fetchone()
    except sqlite3.OperationalError:
        return 0
    return int((row["c"] if row else 0) or 0)


def mark_feed_seen(db: sqlite3.Connection, *, when: str | None = None) -> str:
    """Stamp "the user has now looked at the Feed". Caller owns the write unit."""
    stamp = when or utcnow().isoformat()
    upsert_discovery_setting(db, FEED_LAST_SEEN_KEY, stamp)
    return stamp


def home_feed_snapshot(
    db: sqlite3.Connection,
    *,
    day_start: str,
    recent_start: str,
    inbox_cutoff: str,
) -> dict:
    """Return Home's compact Feed projection without changing review state.

    ``today`` is historical activity: one count per standalone paper keyed on
    the paper's *first* Feed surfacing, so a second monitor cannot inflate it.
    ``carryover`` is different from Feed's time-based New marker on purpose:
    it represents still-untriaged papers first seen after the Feed owner's
    review stamp and before today. Home only reads that stamp;
    :func:`mark_feed_seen` remains the sole owner of clearing the carryover.
    """
    last_seen = get_feed_last_seen(db) or recent_start
    carryover_start = max(last_seen, recent_start)

    stats = db.execute(
        f"""
        WITH per_paper AS (
            SELECT
                fi.paper_id,
                MIN(fi.fetched_at) AS first_seen,
                MAX(CASE WHEN fi.status = 'new' THEN 1 ELSE 0 END) AS has_new,
                MAX(CASE WHEN COALESCE(fi.monitor_type, fm.monitor_type) = 'author' THEN 1 ELSE 0 END) AS via_author,
                MAX(CASE WHEN COALESCE(fi.monitor_type, fm.monitor_type) = 'venue' THEN 1 ELSE 0 END) AS via_venue
            FROM feed_items fi
            LEFT JOIN feed_monitors fm ON fm.id = fi.monitor_id
            GROUP BY fi.paper_id
        )
        SELECT
            COUNT(DISTINCT CASE WHEN pp.first_seen >= ? THEN pp.paper_id END) AS today,
            COUNT(DISTINCT CASE WHEN pp.first_seen >= ? AND pp.via_author = 1 THEN pp.paper_id END) AS authors,
            COUNT(DISTINCT CASE WHEN pp.first_seen >= ? AND pp.via_author = 0 AND pp.via_venue = 1 THEN pp.paper_id END) AS journals,
            COUNT(DISTINCT CASE WHEN pp.first_seen >= ? AND pp.via_author = 0 AND pp.via_venue = 0 THEN pp.paper_id END) AS other,
            COUNT(DISTINCT CASE
                WHEN pp.first_seen > ? AND pp.first_seen < ? AND pp.has_new = 1
                THEN pp.paper_id
            END) AS carryover
        FROM per_paper pp
        JOIN papers p ON p.id = pp.paper_id
        WHERE COALESCE(NULLIF(p.publication_date, ''), pp.first_seen) >= ?
          AND {standalone_paper_sql('p')}
        """,
        (
            day_start,
            day_start,
            day_start,
            day_start,
            carryover_start,
            day_start,
            inbox_cutoff,
        ),
    ).fetchone()

    return {
        "today": int((stats["today"] if stats else 0) or 0),
        "by_monitor_type": {
            "authors": int((stats["authors"] if stats else 0) or 0),
            "journals": int((stats["journals"] if stats else 0) or 0),
            "other": int((stats["other"] if stats else 0) or 0),
        },
        "carryover": int((stats["carryover"] if stats else 0) or 0),
    }


def list_feed_items(
    db: sqlite3.Connection,
    *,
    status: str | None = None,
    sort: str = "chronological",
    limit: int = 50,
    offset: int = 0,
    since_days: int | None = None,
    monitor_scope: str | None = None,
    hide_library: bool = False,
) -> tuple[list[dict], int]:
    """List feed inbox items with joined paper/author data.

    Args:
        sort: ``"chronological"`` (default) or ``"relevance"`` (by signal_value desc).
        since_days: If set, only include items whose effective publication or
            fetch timestamp is within the last ``since_days`` days. Keeps the
            chronological feed bounded and avoids scanning unbounded history.
        hide_library: drop papers already saved to the Library or sitting on
            the reading list. Feed is a chronological inbox and shows them by
            default — you asked for them, and hiding what you kept would make
            the record dishonest. This is the opt-in "only what I haven't dealt
            with" view.
        monitor_scope: split the inbox by monitor type so noisy journal
            (venue) monitors get their own surface. ``"inbox"`` excludes venue
            items; ``"journals"`` returns ONLY venue items; ``None`` / ``"all"``
            applies no filter. Filtering is row-level (before per-paper
            aggregation), so a paper matched by BOTH an author AND a journal
            still shows in the inbox via its author row and in Journals via its
            venue row.
    """
    # NOTE: pure read. Writes previously done here (sync_author_monitors /
    # prune_feed_items_for_missing_monitors) were the source of SQLite lock
    # contention during page loads; they now run only during refresh paths and
    # other mutation flows that already write.
    where = ["1=1"]
    params: list[object] = []
    # Dismissed items are hidden from the inbox forever — the user said "not
    # interested, get it out of my Feed". Only the durable negative signal in
    # the corpus survives. Excluded across every status filter (including
    # "all"), so a dismissed paper never reappears on refresh.
    where.append("COALESCE(fi.status, 'new') <> 'dismissed'")
    # Components (figures / SI / datasets / author responses) never appear in the
    # inbox — they're shown inside their parent paper's popup. Defense in depth
    # alongside the `_insert_feed_item` gate: this also hides any historical
    # component row the backfill re-classified, with no feed_items deletion.
    where.append(standalone_paper_sql("p"))
    # Book chapters are never proposed: this hides feed items written before the rule.
    where.append(proposed_work_type_sql("p"))
    # Journal (venue) monitors are high-volume; they live on a dedicated Feed
    # surface so they never drown the author/topic/keyword inbox. Filter on the
    # row's effective monitor type BEFORE aggregation.
    scope = str(monitor_scope or "").strip().lower()
    if scope == "journals":
        where.append("COALESCE(fm.monitor_type, fi.monitor_type, '') = 'venue'")
    elif scope == "inbox":
        where.append("COALESCE(fm.monitor_type, fi.monitor_type, '') <> 'venue'")
    if hide_library:
        # "Only what I haven't dealt with." Reading-list papers count as dealt
        # with too — you've committed to them, so they're not awaiting a
        # decision. Applied row-level, before the per-paper aggregation, so the
        # count and the list agree.
        where.append("COALESCE(p.status, '') <> 'library'")
        where.append("COALESCE(TRIM(p.reading_status), '') <> 'reading'")
    requested_status = str(status or "").strip().lower()
    if requested_status and requested_status != "all":
        if requested_status not in VALID_FEED_STATUSES:
            raise ValueError(f"Invalid feed status: {requested_status}")
        if requested_status == "new":
            # New is the union of the latest refresh and the rolling last 24h.
            # The subquery is deliberately paper-global: if any monitor fetched
            # the paper in either window, every Feed view renders the same New
            # state. Save / Like / Queue do not alter recency; only Dismiss is
            # hidden by the global filter above.
            where.append(
                "fi.paper_id IN (SELECT paper_id FROM feed_items "
                f"WHERE {_new_feed_time_predicate('feed_items')})"
            )
            params.extend(_new_feed_window_params(db))
        else:
            where.append("fi.status = ?")
            params.append(requested_status)

    if since_days is not None and since_days > 0:
        where.append(_in_view_sql())
        params.append(feed_view_cutoff(since_days))

    if sort == "relevance":
        order = "fi.signal_value DESC, fi.fetched_at DESC"
    else:
        order = """COALESCE(
            NULLIF(p.publication_date, ''),
            fi.fetched_at
        ) DESC, fi.fetched_at DESC"""

    query = f"""
        SELECT
            fi.id,
            fi.paper_id,
            fi.author_id,
            a.name AS author_name,
            fi.monitor_id,
            COALESCE(fm.monitor_type, fi.monitor_type) AS monitor_type,
            COALESCE(fm.label, fi.monitor_label) AS monitor_label,
            fi.fetched_at,
            fi.status,
            fi.signal_value,
            fi.score_breakdown,
            p.id AS p_id,
            p.title AS p_title,
            p.authors AS p_authors,
            p.year AS p_year,
            p.journal AS p_journal,
            p.abstract AS p_abstract,
            p.url AS p_url,
            p.doi AS p_doi,
            p.publication_date AS p_publication_date,
            p.status AS p_status,
            p.rating AS p_rating,
            p.notes AS p_notes,
            p.added_at AS p_added_at,
            p.added_from AS p_added_from,
            p.reading_status AS p_reading_status,
            p.openalex_id AS p_openalex_id,
            p.cited_by_count AS p_cited_by_count,
            p.tldr AS p_tldr,
            p.influential_citation_count AS p_influential_citation_count
        FROM feed_items fi
        LEFT JOIN papers p ON p.id = fi.paper_id
        LEFT JOIN authors a ON a.id = fi.author_id
        LEFT JOIN feed_monitors fm ON fm.id = fi.monitor_id
        WHERE {" AND ".join(where)}
        ORDER BY {order}
    """
    rows = db.execute(query, params).fetchall()
    aggregated = _aggregate_feed_rows(rows, new_paper_ids=_new_feed_paper_ids(db))
    total = len(aggregated)
    return aggregated[offset:offset + limit], total


def get_feed_item(db: sqlite3.Connection, feed_item_id: str) -> dict | None:
    """Get one feed item by ID with joined paper details."""
    items, _ = list_feed_items_for_ids(db, [feed_item_id])
    return items[0] if items else None


def list_feed_items_for_ids(db: sqlite3.Connection, feed_item_ids: list[str]) -> tuple[list[dict], int]:
    """Bulk read feed items by ID list."""
    if not feed_item_ids:
        return [], 0

    placeholders = ", ".join("?" for _ in feed_item_ids)
    rows = db.execute(
        f"""
        SELECT
            fi.id,
            fi.paper_id,
            fi.author_id,
            a.name AS author_name,
            fi.monitor_id,
            COALESCE(fm.monitor_type, fi.monitor_type) AS monitor_type,
            COALESCE(fm.label, fi.monitor_label) AS monitor_label,
            fi.fetched_at,
            fi.status,
            fi.signal_value,
            fi.score_breakdown,
            p.id AS p_id,
            p.title AS p_title,
            p.authors AS p_authors,
            p.year AS p_year,
            p.journal AS p_journal,
            p.abstract AS p_abstract,
            p.url AS p_url,
            p.doi AS p_doi,
            p.publication_date AS p_publication_date,
            p.status AS p_status,
            p.rating AS p_rating,
            p.notes AS p_notes,
            p.added_at AS p_added_at,
            p.added_from AS p_added_from,
            p.reading_status AS p_reading_status,
            p.openalex_id AS p_openalex_id,
            p.cited_by_count AS p_cited_by_count,
            p.tldr AS p_tldr,
            p.influential_citation_count AS p_influential_citation_count
        FROM feed_items fi
        LEFT JOIN papers p ON p.id = fi.paper_id
        LEFT JOIN authors a ON a.id = fi.author_id
        LEFT JOIN feed_monitors fm ON fm.id = fi.monitor_id
        WHERE fi.id IN ({placeholders})
        """,
        feed_item_ids,
    ).fetchall()
    new_paper_ids = _new_feed_paper_ids(db)
    mapped = [
        _map_feed_row(r, is_new=str(r["paper_id"]) in new_paper_ids)
        for r in rows
    ]
    return mapped, len(mapped)


def apply_feed_action(
    db: sqlite3.Connection,
    feed_item_id: str,
    action: str,
    *,
    collection_ids: list[str] | None = None,
) -> dict | None:
    """Apply a feed action and mutate both feed item and paper status."""
    if action not in VALID_FEED_ACTIONS:
        raise ValueError(f"Invalid feed action: {action}")

    row = db.execute(
        "SELECT id, paper_id, status FROM feed_items WHERE id = ?",
        (feed_item_id,),
    ).fetchone()
    if not row:
        return None

    paper_id = row["paper_id"]
    feed_item = get_feed_item(db, feed_item_id) or {}
    now = utcnow().isoformat()

    def _persist() -> None:
        # One atomic feed-action unit (writer gate + BEGIN IMMEDIATE + retry):
        # membership change → cross-surface reconcile → signal event → settle
        # the feed rows, all committed together. Replaces the former two-commit
        # path (record_feedback used to commit, then this function committed
        # again). `add_to_library` defers its enrichment scheduling past the
        # gate, and `record_feedback` (the shared engine) no longer commits.
        applied = None
        if action in {"add", "like", "love", "dislike"}:
            # Membership + rating go through the ONE owner of the rating
            # contract, so a Feed like and a Discovery like cannot drift apart.
            # Feed keeps its own event recording below — the monitor provenance
            # it carries is genuinely Feed-specific.
            applied = paper_actions.apply_valence(
                db,
                paper_id,
                action,
                added_from="feed",
                collection_ids=collection_ids if action == "add" else None,
            )
        elif action == "dismiss":
            # Dismiss is Feed-local visibility only. Unlike `dislike`, it
            # carries no preference signal and changes no paper state.
            pass

        library_app.sync_surface_resolution(
            db,
            paper_id,
            action=action,
            source_surface="feed",
        )

        # Preference actions go through the shared engine. Dismiss deliberately
        # writes no event: it is visibility, not an opinion about the paper.
        if action != "dismiss":
            try:
                from alma.services.feedback_substrate import record_feedback

                score_breakdown = feed_item.get("score_breakdown") or {}
                if not isinstance(score_breakdown, dict):
                    score_breakdown = {}
                record_feedback(
                    db,
                    event_type="feed_action",
                    entity_type="publication",
                    entity_id=paper_id,
                    value={
                        "action": action,
                        "rating": paper_actions.ACTION_RATINGS.get(action),
                        "signal_value": paper_actions.ACTION_SIGNAL_VALUES.get(action, 0),
                        **library_app.undo_fields(applied["previous"] if applied else None),
                    },
                    context={
                        "mode": "feed",
                        "surface": "feed",
                        "feed_item_id": feed_item_id,
                        "paper_id": paper_id,
                        "monitor_id": feed_item.get("monitor_id"),
                        "monitor_type": feed_item.get("monitor_type"),
                        "source_type": score_breakdown.get("source_type") or feed_item.get("monitor_type"),
                        "source_key": score_breakdown.get("source_key") or feed_item.get("monitor_label") or feed_item.get("author_id"),
                        "acted_at": now,
                    },
                )
            except Exception as exc:
                logger.debug("Feed action feedback recording failed for %s: %s", feed_item_id, exc)

        # `dismiss` settles every feed row for this paper to the `dismissed`
        # resting status so `list_feed_items` drops it from the inbox for good;
        # every other action settles to a status matching its own name.
        resting_status = "dismissed" if action == "dismiss" else action
        db.execute(
            """
            UPDATE feed_items
            SET status = ?
            WHERE paper_id = ?
            """,
            (resting_status, paper_id),
        )

    # Shared write helper: reachable standalone (its own route) AND nested inside
    # the canonical paper-action unit (`POST /papers/{id}/action` wraps
    # `apply_paper_action` in one `run_write_unit`). It therefore must NOT open a
    # unit of its own — the outermost caller owns the gate, the BEGIN IMMEDIATE
    # and the retry, and this commits only when it is the standalone one.
    _persist()
    commit_unless_gated(db, label="feed_action")

    return {
        "feed_item_id": feed_item_id,
        "paper_id": paper_id,
        "action": action,
    }


def undo_feed_dismiss(db: sqlite3.Connection, feed_item_id: str) -> dict | None:
    """Reverse a Feed ``dismiss`` and restore the paper to the inbox.

    Dismiss writes no preference event, so undo changes visibility only. Every
    dismissed feed row for the paper is restored to ``new`` so the card
    reappears in the chronological inbox.

    Returns ``None`` when the feed item no longer exists.
    """
    row = db.execute(
        "SELECT id, paper_id FROM feed_items WHERE id = ?",
        (feed_item_id,),
    ).fetchone()
    if not row:
        return None

    paper_id = row["paper_id"]

    def _persist() -> None:
        # Restore visibility: every `dismissed` row for this paper goes back to
        # `new` (dismiss had overwritten all of them, so the prior per-row
        # status is unrecoverable — `new` is the honest untriaged default).
        db.execute(
            """
            UPDATE feed_items
            SET status = 'new'
            WHERE paper_id = ?
              AND COALESCE(status, 'new') = 'dismissed'
            """,
            (paper_id,),
        )

    # Shared write helper: reachable standalone (its own route) AND nested inside
    # the canonical paper-action unit (`POST /papers/{id}/action` wraps
    # `apply_paper_action` in one `run_write_unit`). It therefore must NOT open a
    # unit of its own — the outermost caller owns the gate, the BEGIN IMMEDIATE
    # and the retry, and this commits only when it is the standalone one.
    _persist()
    commit_unless_gated(db, label="feed_undo_dismiss")
    return {
        "feed_item_id": feed_item_id,
        "paper_id": paper_id,
        "action": "undo_dismiss",
    }


#: The rows the Feed scoring pass owns: new Feed rows of a known paper.
_SCORABLE_SQL = "fi.status = 'new' AND p.title IS NOT NULL"


def feed_score_versions(db: sqlite3.Connection) -> dict[str, str | None]:
    """The ranker and calibration versions a Feed score computed now would carry,
    and the embedding model whose vectors it would read.

    Pure read. The calibration is the STORED one (`load_calibration`), which is
    what a scoring pass reads: comparing against the code's
    `CALIBRATION_VERSION` while its rebuild is still running would select every
    item on every pass and stamp the old version again each time.
    """
    from alma.application.discovery.calibration import load_calibration
    from alma.application.discovery.ranker import RANKER_VERSION
    from alma.discovery.similarity import get_active_embedding_model

    generation = load_calibration(db).generation or {}
    return {
        "ranker_version": RANKER_VERSION,
        "calibration_version": generation.get("version"),
        "embedding_model": get_active_embedding_model(db),
    }


def _stale_score_sql() -> str:
    """A Feed row in view whose stored score names another ranker or calibration
    version, or was measured without the paper's vector that is stored now.
    Four ``?`` (:func:`_stale_score_params`); ``IS NOT`` is NULL-safe, so an
    uncalibrated score is current while the install is uncalibrated."""
    return (
        f"({_in_view_sql()} AND ({_SCORED_RANKER_SQL} IS NOT ? "
        f"OR {_SCORED_CALIBRATION_SQL} IS NOT ? OR {_vector_arrived_sql()}))"
    )


def _stale_score_params(
    versions: dict[str, str | None],
) -> tuple[str, str | None, str | None, str | None]:
    return (
        feed_view_cutoff(),
        versions["ranker_version"],
        versions["calibration_version"],
        versions["embedding_model"],
    )


def _stale_reason(versions: dict[str, str | None], origins: list[dict]) -> str:
    """What moved, for Activity: ``ranker A (95), B (2) → C; calibration X (97) → Y;
    vector arrived (12)``."""
    parts: list[str] = []
    for key, label in (("ranker_version", "ranker"), ("calibration_version", "calibration")):
        counts: Counter[str] = Counter()
        for origin in origins:
            if origin[key] != versions[key]:
                counts[origin[key] or "none"] += int(origin["items"])
        if counts:
            old = ", ".join(f"{version} ({items})" for version, items in counts.most_common())
            parts.append(f"{label} {old} → {versions[key] or 'none'}")
    # Scored before the paper's vector was stored: the vector is there now.
    arrived = sum(int(origin["items"]) for origin in origins if origin.get("vector_arrived"))
    if arrived:
        parts.append(f"vector arrived ({arrived})")
    return "; ".join(parts)


def _vector_arrived_in_view(db: sqlite3.Connection, embedding_model: str | None) -> bool:
    """Pure read: is any scored new Feed item in view scored without its vector,
    which is stored now? Stops at the first such row."""
    row = db.execute(
        f"""SELECT 1 FROM feed_items fi
            JOIN papers p ON p.id = fi.paper_id
            WHERE {_SCORABLE_SQL} AND fi.signal_value <> 0
              AND {_in_view_sql()} AND {_vector_arrived_sql()}
            LIMIT 1""",
        (feed_view_cutoff(), embedding_model),
    ).fetchone()
    return row is not None


def stale_feed_scores(db: sqlite3.Connection) -> dict:
    """Pure read: the new Feed items in view whose score came from another ranker
    or calibration version, or was measured before the paper's vector was
    stored, grouped by the versions they carry and whether a vector arrived.

    Returns ``ranker_version`` / ``calibration_version`` / ``embedding_model``
    (current), ``items``, ``from`` (one row per old version pair and
    ``vector_arrived``) and ``reason`` (Activity text). Unscored rows are not
    counted: the scoring pass takes them in any case. A row measured without a
    vector that is still missing is not stale: its score says so
    (``candidate_embedding_ready`` false) and stays until the vector comes.
    """
    versions = feed_score_versions(db)
    rows = db.execute(
        f"""SELECT {_SCORED_RANKER_SQL} AS ranker_version,
                   {_SCORED_CALIBRATION_SQL} AS calibration_version,
                   {_vector_arrived_sql()} AS vector_arrived,
                   COUNT(*) AS items
            FROM feed_items fi
            JOIN papers p ON p.id = fi.paper_id
            WHERE {_SCORABLE_SQL} AND fi.signal_value <> 0 AND {_stale_score_sql()}
            GROUP BY 1, 2, 3
            ORDER BY items DESC""",
        (versions["embedding_model"], *_stale_score_params(versions)),
    ).fetchall()
    origins = [dict(row) for row in rows]
    return {
        **versions,
        "items": sum(int(origin["items"]) for origin in origins),
        "from": origins,
        "reason": _stale_reason(versions, origins),
    }


def _stale_set_key(versions: dict, origins: list[dict]) -> tuple:
    """What identifies a stale set: the current versions and, per old version
    pair and vector arrival, how many items carry it. Equal keys mean a rescore
    would meet the same rows under the same tables."""
    return (
        versions.get("ranker_version"),
        versions.get("calibration_version"),
        sorted(
            (
                o["ranker_version"] or "",
                o["calibration_version"] or "",
                int(o.get("vector_arrived") or 0),
                int(o["items"]),
            )
            for o in origins
        ),
    )


def request_stale_feed_rescore(
    db: sqlite3.Connection, *, trigger_source: str, parent_job_id: str | None = None
) -> dict | None:
    """Queue ONE background rescore of the stale Feed scores in view, if any.

    The one owner of stale Feed scores. Called by the calibration freshness
    tick once the calibration is settled
    (`scheduler.scoring_calibration_refresh_periodic`), so a ranker or
    calibration version change rescores the Feed once, with the final tables,
    and by both Feed refreshes after they scored their new items
    (:func:`score_refreshed_feed`), so a version change reaches the Feed on the
    next refresh without making the refresh wait for it.
    Idempotent: nothing stale queues nothing (``None``), and a rescore already
    running is returned instead of a second one (`schedule_with_envelope`).
    Queued from inside the tick, the row is the tick's child in Activity; a
    refresh names itself as ``parent_job_id``.

    Capped: when the last completed rescore left exactly this stale set (same
    versions, same counts per old version), scoring those items failed under
    the same tables, and a new pass would fail the same way on every call.
    Nothing is queued until the set changes (a version moves, an item is
    rescored or leaves the view).

    A vector's arrival is a change too: an item scored before its paper's
    vector was stored is stale once the vector is (:func:`_vector_arrived_sql`),
    so the next refresh or tick rescores it with the vector.

    Cheap when nothing moved: when the last completed rescore left no stale
    item, no version changed since and no awaited vector arrived
    (:func:`_vector_arrived_in_view`), every score in view is current, so the
    scan of every row's JSON breakdown (:func:`stale_feed_scores`) is skipped.

    Returns the :func:`stale_feed_scores` summary plus ``job_id``.
    """
    # Nothing can be stale if the last rescore left the Feed current under the
    # versions a score computed now would carry, and no vector an item was
    # scored without has arrived since: skip the JSON scan.
    last = last_completed_result(db, FEED_RESCORE_OPERATION_KEY)
    versions = feed_score_versions(db)
    if (
        last is not None
        and not last.get("still_stale")
        and all(last.get(key) == value for key, value in versions.items())
        and not _vector_arrived_in_view(db, versions["embedding_model"])
    ):
        return None
    stale = stale_feed_scores(db)
    if not stale["items"]:
        return None
    # Capped: the last rescore already met this exact set and could not score it.
    if last is not None and _stale_set_key(last, last.get("still_from") or []) == _stale_set_key(
        stale, stale["from"]
    ):
        logger.info(
            "Feed rescore not queued: the last rescore left these %d items as they are (%s)",
            stale["items"],
            stale["reason"],
        )
        return None
    from alma.core.job_envelope import schedule_with_envelope

    def _runner_factory(job_id: str):
        def _runner() -> dict:
            from alma.api.deps import open_db_connection
            from alma.api.helpers import ActivityJobContext
            from alma.api.scheduler import is_cancellation_requested

            conn = open_db_connection()
            try:
                return rescore_stale_feed_items(
                    conn,
                    ctx=ActivityJobContext(job_id),
                    is_cancelled=lambda: is_cancellation_requested(job_id),
                )
            finally:
                conn.close()

        return _runner

    job_id = schedule_with_envelope(
        operation_key=FEED_RESCORE_OPERATION_KEY,
        job_id_prefix="feed_rescore",
        trigger_source=trigger_source,
        parent_job_id=parent_job_id,
        queued_message=f"Rescoring {stale['items']} Feed items: {stale['reason']}",
        runner_factory=_runner_factory,
        log_message=f"Queued: {stale['items']} Feed items in view carry an older score ({stale['reason']})",
        log_data={key: stale[key] for key in ("items", "from", "ranker_version", "calibration_version")},
        extra_status_fields={"started_at": utcnow().isoformat(), "processed": 0, "total": stale["items"]},
    )
    if job_id is None:
        logger.warning("Feed rescore not queued: the scheduler is unavailable (%s)", stale["reason"])
        return None
    return {**stale, "job_id": job_id}


def rescore_stale_feed_items(
    db: sqlite3.Connection, *, ctx=None, is_cancelled: Callable[[], bool] | None = None
) -> dict:
    """The rescore operation's body: one Feed scoring pass, measured before and after.

    The rescoring itself is :func:`score_feed_items` over the stale rows, the
    one Feed scoring path. This only counts what the
    pass changed, so Activity says how many were rescored, why, and how many a
    failed measurement, or a stop asked in Activity (``is_cancelled``), left on
    their old version.
    """
    before = stale_feed_scores(db)
    scored = score_feed_items(db, ctx=ctx, stale=True, is_cancelled=is_cancelled)
    after = stale_feed_scores(db)
    rescored = max(0, before["items"] - after["items"])
    message = f"Rescored {rescored} Feed items: {before['reason']}" if before["items"] else "Feed scores are current"
    if after["items"] and is_cancelled is not None and is_cancelled():
        message += f"; stopped on request, {after['items']} keep their older score until the next rescore"
    elif after["items"]:
        message += f"; {after['items']} still carry an older score (scoring failed, see the server log)"
        if ctx is not None:
            ctx.log_step(
                "rescore_incomplete",
                f"{after['items']} Feed items could not be rescored ({after['reason']})",
                data={"from": after["from"]},
                level="WARNING",
            )
    return {
        "message": message,
        "rescored": rescored,
        "scored": scored,
        "still_stale": after["items"],
        "still_from": after["from"],
        "reason": before["reason"],
        "from": before["from"],
        "ranker_version": before["ranker_version"],
        "calibration_version": before["calibration_version"],
        "embedding_model": before["embedding_model"],
    }


def score_refreshed_feed(db: sqlite3.Connection, *, ctx=None) -> int:
    """A Feed refresh's scoring step, shared by both refreshes: score the new
    items, then hand stale scores to the rescore operation, a background child
    of the refresh, so the refresh never waits on a whole-Feed rescore.

    A failure of either step is logged, also as a step of the refresh in
    Activity, and leaves the refresh's own result alone: the new items stay
    unscored for the next pass and the stale ones for the next request.
    Returns the number of new items scored.
    """

    def _failed(step: str, message: str, exc: Exception) -> None:
        logger.warning("%s: %s", message, exc, exc_info=True)
        if ctx is not None:
            ctx.log_step(step, f"{message}: {type(exc).__name__}: {exc}", level="WARNING")

    # Score the items this refresh brought in (and any left unscored before).
    scored = 0
    try:
        scored = score_feed_items(db, ctx=ctx)
    except Exception as exc:
        _failed("score_failed", "Feed scoring after refresh failed; new items stay unscored", exc)
    # Stale scores go to their one owner, queued in the background.
    try:
        request_stale_feed_rescore(db, trigger_source="auto:feed_refresh", parent_job_id=job_id_of(ctx))
    except Exception as exc:
        _failed("rescore_request_failed", "Feed rescore request after refresh failed", exc)
    return scored


#: Source relevance and source type of a Feed item by the kind of monitor that
#: found it (author monitors are set apart in `_feed_candidate`). A kind not
#: listed reads as a query monitor.
_MONITOR_SOURCE: dict[str, tuple[float, str]] = {
    "topic": (0.7, "topic_monitor"),
    "venue": (0.72, "venue_monitor"),
    "preprint": (0.69, "preprint_monitor"),
    "branch": (0.74, "branch_monitor"),
    "query": (0.65, "query_monitor"),
}


def _feed_candidate(fr: dict, followed_ids: set[str]) -> dict:
    """A Feed row as a ranker candidate: its source relevance by monitor kind,
    and the cross-monitor agreement as retrieval evidence. Pure."""
    candidate = dict(fr)
    author_id = fr["author_id"] or ""
    monitor_type = str(fr["monitor_type"] or "").strip().lower()
    if monitor_type == "author":
        # An author monitor counts more when you follow the author.
        candidate["source_relevance"] = 0.8 if author_id in followed_ids else 0.5
        candidate["source_type"] = "followed_author"
        candidate["source_key"] = author_id
    else:
        # Every other monitor: a fixed relevance by kind, keyed by its label.
        relevance, source_type = _MONITOR_SOURCE.get(monitor_type, _MONITOR_SOURCE["query"])
        candidate["source_relevance"] = relevance
        candidate["source_type"] = source_type
        candidate["source_key"] = str(fr["monitor_label"] or fr["monitor_id"] or author_id)

    # Agreement across monitors is real evidence, so hand it to the
    # ranker's retrieval family under the same key Discovery uses.
    monitor_matches = int(fr["monitor_match_count"] or 1)
    candidate["cross_family_evidence_count"] = monitor_matches
    candidate["retrieval_hit_count"] = monitor_matches
    return candidate


# Feed scores are stored: they read the taste values fresh, so your own last
# action counts in them (a page read is served the last value instead).
@DERIVED.fresh()
def score_feed_items(
    db: sqlite3.Connection,
    *,
    ctx=None,
    stale: bool = False,
    is_cancelled: Callable[[], bool] | None = None,
) -> int:
    """Score Feed items through the one ranker: the unscored new ones, or with
    ``stale`` the scored new ones in view whose score came from another ranker
    or calibration version, or was measured before the paper's vector was stored.

    Measures with ``measure_candidate()`` and ranks with
    ``ranker.rank_candidate()`` — the same two steps Discovery runs, which is
    what makes a feed score and a discovery score the same quantity rather
    than two numbers that merely share a scale.

    The stale rows make a version change reach the Feed: without them an item
    kept the score of the ranker that first saw it until it aged out of view
    (ledger 109 live check: 95 v8 and 2 v4 scores beside one v9). A rescored
    row carries the current versions, so the next pass leaves it alone. Only
    the rescore operation (:func:`rescore_stale_feed_items`) passes ``stale``:
    a Feed refresh scores its new items and leaves the stale ones to it.

    When ``ctx`` is provided, emits periodic progress updates so the
    Activity row surfaces "Scoring N of M items" while the loop runs
    instead of appearing frozen on the "scoring" phase message.

    ``is_cancelled`` is the running operation's stop check: it is asked after
    each batch of :data:`FEED_SCORE_BATCH` items is written, and a True ends
    the pass there.

    Returns the number of feed items scored.
    """
    import json as _json

    try:
        from alma.application.discovery.ranker import rank_candidate
        from alma.discovery.scoring import (
            compute_centroid_from_ids,
            compute_preference_profile,
            measure_candidate,
        )
        from alma.discovery.scoring import (
            load_settings as load_scoring_settings,
        )
    except Exception:
        logger.debug("Could not import scoring module; skipping feed scoring")
        return 0

    # Every caller (the two Feed refreshes, the stale rescore) writes only inside
    # writer-gated sections, so normally no implicit transaction is open here; a
    # future caller that left one open is settled through the shared helper
    # instead of holding SQLite's lock across the read-heavy preamble below.
    if db.in_transaction:
        commit_unless_gated(db, label="feed scoring pre-read")

    # ── Fetch the items to score FIRST: no work, no preamble ──
    # Unscored new rows, or with `stale` the scored new rows in view scored
    # under another ranker or calibration version (`_stale_score_sql`). The
    # `scored_*` columns only name what a stale row carried, for the Activity
    # line below.
    try:
        versions = feed_score_versions(db)
        feed_rows = db.execute(
            f"""SELECT fi.id AS feed_item_id, fi.author_id, fi.monitor_type, fi.monitor_id, fi.monitor_label,
                      p.id, p.title, p.authors, p.year, p.journal,
                      p.abstract, p.doi, p.url, p.publication_date,
                      p.cited_by_count, p.influential_citation_count,
                      -- How many DISTINCT monitors surfaced this paper. Feed's
                      -- analogue of Discovery's cross-channel agreement: two
                      -- monitors independently matching one paper is the same
                      -- kind of evidence as two retrieval channels doing so.
                      (SELECT COUNT(DISTINCT sib.author_id) FROM feed_items sib
                        WHERE sib.paper_id = fi.paper_id) AS monitor_match_count,
                      fi.signal_value AS scored_signal,
                      {_vector_arrived_sql()} AS scored_vector_arrived,
                      {_SCORED_RANKER_SQL} AS scored_ranker_version,
                      {_SCORED_CALIBRATION_SQL} AS scored_calibration_version
               FROM feed_items fi
               LEFT JOIN papers p ON p.id = fi.paper_id
               WHERE {_SCORABLE_SQL}
                 AND {f"fi.signal_value <> 0 AND {_stale_score_sql()}" if stale else "fi.signal_value = 0"}""",
            (versions["embedding_model"], *(_stale_score_params(versions) if stale else ())),
        ).fetchall()
    except Exception:
        logger.warning("Feed scoring could not read the items to score; nothing scored", exc_info=True)
        return 0

    if not feed_rows:
        # Nothing new or stale: skip the whole preamble (preference profile,
        # calibration, centroids, similarity texts). A refresh with 0 new items
        # used to pay all of it (~124 s CPU on a prod copy, session 9a py-spy,
        # 2026-11-07).
        return 0

    # Say which stale scores this pass replaces, and why, before it starts.
    stale_origins: Counter[tuple[str | None, str | None, int]] = Counter()
    feed_rows = [dict(row) for row in feed_rows]
    for row in feed_rows:
        carried = (
            row.pop("scored_ranker_version"),
            row.pop("scored_calibration_version"),
            int(row.pop("scored_vector_arrived") or 0),
        )
        if row.pop("scored_signal"):
            stale_origins[carried] += 1
    if stale_origins:
        origins = [
            {
                "ranker_version": ranker,
                "calibration_version": calibration,
                "vector_arrived": arrived,
                "items": items,
            }
            for (ranker, calibration, arrived), items in stale_origins.most_common()
        ]
        reason = _stale_reason(versions, origins)
        logger.info(
            "Feed scoring: rescoring %d items with an out-of-date score (%s)",
            stale_origins.total(),
            reason,
        )
        if ctx is not None:
            ctx.log_step(
                "rescore_stale",
                f"Feed scoring: rescoring {stale_origins.total()} items "
                f"with an out-of-date score ({reason})",
                data={"from": origins, **versions},
            )

    settings = load_scoring_settings(db)

    # ── Gather positive / negative library papers ──
    # The one Library taste rule: a paper is an endorsement unless rated down.
    # Reading only rating >= 4 left every plain Save out of Feed's taste.
    from alma.application.discovery.seed_profile import load_library_preference_inputs

    _, positive_pubs, negative_pubs = load_library_preference_inputs(db)

    if not positive_pubs:
        logger.debug("No Library papers to learn from; skipping feed scoring")
        return 0

    # ── Build preference profile (topics, author/journal affinity, feedback) ──
    preference_profile = compute_preference_profile(db, positive_pubs, negative_pubs, settings)

    from alma.application.discovery.calibration import ensure_calibration

    calibration = ensure_calibration(db)

    # ── Embedding centroids ──
    from alma.discovery import similarity as sim_module

    pos_ids = [p["id"] for p in positive_pubs if p.get("id")]
    neg_ids = [p["id"] for p in negative_pubs if p.get("id")]
    try:
        positive_centroid = compute_centroid_from_ids(db, pos_ids)
    except Exception:
        positive_centroid = None
    try:
        # Each negative counts by its weight (`seed_profile.load_negative_documents`).
        negative_centroid = (
            compute_centroid_from_ids(
                db, neg_ids, weights={p["id"]: sim_module.document_weight(p) for p in negative_pubs}
            )
            if neg_ids
            else None
        )
    except Exception:
        negative_centroid = None

    # ── Texts for lexical fallback, and their profile built once ──
    positive_texts = [sim_module.build_similarity_text(p, conn=db) for p in positive_pubs]
    positive_texts = [text for text in positive_texts if text] or None
    negative_texts, negative_text_weights = sim_module.taste_texts(negative_pubs, db)
    lexical_profile = (
        sim_module.build_lexical_profile(positive_texts, negative_texts, negative_text_weights)
        if positive_texts
        else None
    )
    negative_texts = negative_texts or None

    # ── Pre-load followed author IDs for source_relevance ──
    # Pure read of the followed set for source_relevance. Legacy-row
    # canonicalization is a mutation/maintenance concern, not a scoring-path
    # one (43.1) — never write here.
    # An error here propagates: read as "nobody followed", it scored every
    # Feed paper without its source relevance (release audit 7d, n5 guard).
    followed_ids: set[str] = {r["author_id"] for r in db.execute("SELECT author_id FROM followed_authors").fetchall()}

    # ── Candidate embeddings ──
    # Scoring needs the candidate's OWN vector, not just the library centroids:
    # `measure_candidate` reports `candidate_embedding_ready=False` without it,
    # which made the whole semantic family unmeasurable for every Feed paper.
    # One batched read, same source Discovery uses. A paper whose vector is not
    # stored yet is scored without it, and its score says so
    # (`candidate_embedding_ready` false): once the vector is stored, the item
    # is stale and the rescore operation measures it again (`_vector_arrived_sql`).
    candidate_embeddings: dict = {}
    try:
        from alma.core.vector_blob import decode_vector

        active_model = versions["embedding_model"]
        paper_ids = [str(fr["id"]) for fr in feed_rows if fr["id"]]
        for start in range(0, len(paper_ids), 400):
            chunk = paper_ids[start:start + 400]
            placeholders = ",".join("?" * len(chunk))
            for row in db.execute(
                f"SELECT paper_id, embedding FROM publication_embeddings "
                f"WHERE model = ? AND paper_id IN ({placeholders})",
                [active_model, *chunk],
            ):
                vector = decode_vector(row["embedding"])
                if vector is not None:
                    candidate_embeddings[str(row["paper_id"])] = vector
    except Exception:
        logger.warning(
            "Feed candidate-embedding preload failed; items are scored without their vector",
            exc_info=True,
        )

    # ── Score and persist, one batch at a time ──
    # Each batch is scored first (CPU-bound: measure_candidate uses the
    # centroids/texts built above, no network and no DB write per item, gate
    # NOT held), then its UPDATEs are written in short writer-gated sections
    # (`write_in_timed_sections`). Between batches the run stops if Activity
    # asked it to: what is written stays written, the rest keeps its old score.
    # One timestamp for the whole pass: the ranker stamps its feature snapshot
    # with it, and a batch scored together should carry one observation time.
    scored_at = utcnow().isoformat()
    total_rows = len(feed_rows)
    scored = 0
    without_vector = 0
    # Items whose scoring raised: they keep their old score, and the run says
    # how many with the first error, in Activity as well as in the log.
    failed = 0
    first_error = ""

    def _write_score(update: tuple[int, str, str]) -> None:
        """Store one item's score: ``(signal_value, breakdown_json, feed_item_id)``."""
        db.execute("UPDATE feed_items SET signal_value = ?, score_breakdown = ? WHERE id = ?", update)

    for start in range(0, total_rows, FEED_SCORE_BATCH):
        batch_updates: list[tuple[int, str, str]] = []
        for fr in feed_rows[start:start + FEED_SCORE_BATCH]:
            try:
                candidate = _feed_candidate(fr, followed_ids)
                candidate["score_breakdown"] = measure_candidate(
                    candidate,
                    preference_profile,
                    positive_centroid,
                    negative_centroid,
                    positive_texts,
                    negative_texts,
                    conn=db,
                    settings=settings,
                    candidate_embedding=candidate_embeddings.get(str(fr["id"])),
                    calibration=calibration,
                    lexical_profile=lexical_profile,
                )
                score, breakdown = rank_candidate(
                    candidate,
                    timestamp=scored_at,
                    scoring_settings=settings,
                    calibration=calibration,
                )
                signal_value = max(0, min(100, int(round(score))))
                without_vector += not breakdown.get("candidate_embedding_ready")
                batch_updates.append((signal_value, _json.dumps(breakdown, default=str), fr["feed_item_id"]))
            except Exception as exc:
                logger.warning("Failed to score feed item %s: %s", fr["feed_item_id"], exc)
                failed += 1
                first_error = first_error or f"{fr['feed_item_id']}: {type(exc).__name__}: {exc}"
                continue

        scored += write_in_timed_sections(db, batch_updates, _write_score, label="feed score batch")
        if ctx is not None:
            # Item counts live in the message text (not processed/total) so the
            # caller's "monitors complete" progress bar stays on one scale.
            ctx.log_step(
                "score_progress",
                f"Feed scoring: scored {scored}/{total_rows} items",
                data={"scored": scored, "total": total_rows},
            )
        # Cancel checkpoint: a stop asked in Activity ends the run here, with
        # this batch already written.
        if is_cancelled is not None and is_cancelled() and start + FEED_SCORE_BATCH < total_rows:
            logger.info("Feed scoring stopped on request after %d of %d items", scored, total_rows)
            if ctx is not None:
                ctx.log_step(
                    "score_stopped",
                    f"Feed scoring: stopped on request after {scored} of {total_rows} items",
                    data={"scored": scored, "total": total_rows},
                )
            break

    logger.info("Scored %d feed items via the family ranker", scored)
    if failed:
        message = (
            f"Feed scoring: {failed} of {total_rows} items could not be scored and keep "
            f"their old score; first error: {first_error}"
        )
        logger.warning(message)
        if ctx is not None:
            ctx.log_step(
                "score_failed_items",
                message,
                data={"items": failed, "total": total_rows, "first_error": first_error},
            )
    # The explicit outcome of a missing vector: how many scores were measured
    # without the paper's own vector, so Activity says it.
    if without_vector:
        message = (
            f"Feed scoring: {without_vector} of {total_rows} items scored without their vector; "
            "each is rescored when its vector is stored"
        )
        logger.info(message)
        if ctx is not None:
            ctx.log_step(
                "scored_without_vector",
                message,
                data={"items": without_vector, "total": total_rows},
            )
    return scored


def _monitor_search_plan(
    monitor: dict,
    *,
    base_settings: dict[str, str],
    search_temperature: float,
) -> tuple[str, str, dict[str, str], float]:
    monitor_type = str(monitor.get("monitor_type") or "").strip().lower()
    config = monitor.get("config") if isinstance(monitor.get("config"), dict) else {}
    monitor_query = monitor_app.get_monitor_query(monitor)
    search_query = monitor_query
    settings = dict(base_settings)
    temperature = search_temperature

    if monitor_type == "venue":
        # Venue monitors do NOT fan out across free-text sources; they fetch by
        # OpenAlex source id in `_run_monitor_source_search`. `search_query` is
        # the display name — kept non-empty only so the missing_query guard
        # passes; the source-id fetch ignores it.
        search_query = str((config or {}).get("query") or monitor.get("label") or monitor_query).strip()
    elif monitor_type == "query":
        search_query = keyword_retrieval_query(monitor_query)
        temperature = min(search_temperature, 0.12)
    elif monitor_type == "preprint":
        settings["sources.openalex.enabled"] = "false"
        settings["sources.crossref.enabled"] = "false"
        settings["sources.semantic_scholar.enabled"] = str((config or {}).get("semantic_scholar_enabled") or "false").lower()
        settings["sources.arxiv.enabled"] = "true"
        settings["sources.biorxiv.enabled"] = "true"
        temperature = max(search_temperature, 0.32)
    elif monitor_type == "branch":
        branch_query = str((config or {}).get("query") or monitor_query).strip()
        branch_label = str((config or {}).get("branch_label") or monitor.get("label") or "").strip()
        search_query = f"{branch_query} {branch_label}".strip()
        temperature = max(search_temperature, float((config or {}).get("temperature") or 0.34))

    return monitor_query, search_query, settings, temperature


def _run_monitor_source_search(
    monitor: dict,
    search_query: str,
    *,
    from_year: int | None,
    settings: dict[str, str],
    temperature: float,
    search_limit: int,
    semantic_scholar_bulk: bool,
    diagnostics: dict | None = None,
) -> list[dict]:
    """Fetch raw candidates for one monitor.

    Venue (journal) monitors resolve by OpenAlex source id — an exact,
    rename-proof membership match — instead of the free-text cross-source
    fan-out every other monitor type uses. This is the single seam both feed
    refresh call sites (full-inbox worker + single-monitor refresh) share, so
    the venue special-case can never drift between them.

    Failures (ledger 106 item 3c): when every search source failed, the
    fan-out raises `SourceRequestError` and both call sites mark the monitor
    ``failed`` with that reason, never "noop". A partial outage returns the
    hits that did arrive and lists the failed sources in
    ``diagnostics["failed_sources"]`` (when ``diagnostics`` is given), which
    the call sites copy into the monitor's result.
    """
    from alma.discovery import openalex_related, source_search

    monitor_type = str(monitor.get("monitor_type") or "").strip().lower()
    if monitor_type == "venue":
        config = monitor.get("config") if isinstance(monitor.get("config"), dict) else {}
        source_id = str((config or {}).get("source_id") or "").strip()
        if not source_id:
            # Legacy name-only venue row awaiting re-linking (Phase 1.5 migrator
            # disables these); fetch nothing rather than fall back to a phrase
            # search that surfaces noise.
            return []
        candidates = openalex_related.fetch_recent_works_for_source(
            source_id, from_year=from_year, limit=search_limit
        )
        for candidate in candidates:
            candidate.setdefault("source_api", "openalex")
        return candidates

    return source_search.search_across_sources(
        search_query,
        limit=search_limit,
        from_year=from_year,
        settings=settings,
        mode="core",
        temperature=temperature,
        semantic_scholar_mode="bulk" if semantic_scholar_bulk else "interactive",
        diagnostics=diagnostics,
    )


def _redacted_failed_sources(search_diagnostics: dict) -> list[dict[str, str]]:
    """The sources a monitor search could not ask, as stored on the monitor.

    Reads ``failed_sources`` from `search_across_sources` diagnostics; reasons
    are redacted because they can carry request URLs (API keys).
    """
    return [
        {"source": str(row.get("source") or ""), "reason": redact_sensitive_text(str(row.get("reason") or ""))}
        for row in search_diagnostics.get("failed_sources") or []
    ]


def _read_monitor_refresh_settings(discovery_settings: dict):
    """Resolve the monitor-defaults config shared by the full-inbox and
    single-monitor feed refresh paths (was copy-pasted verbatim). Returns a
    6-tuple unpacked into the legacy local names."""
    # An unset key takes its default from the one Discovery defaults table.
    defaults = DISCOVERY_SETTINGS_DEFAULTS
    author_per_refresh = _setting_int(
        discovery_settings,
        "monitor_defaults.author_per_refresh",
        int(defaults["monitor_defaults.author_per_refresh"]),
        1,
        100,
    )
    search_limit = _setting_int(
        discovery_settings,
        "monitor_defaults.search_limit",
        int(defaults["monitor_defaults.search_limit"]),
        1,
        50,
    )
    search_temperature = _setting_float(
        discovery_settings,
        "monitor_defaults.search_temperature",
        float(defaults["monitor_defaults.search_temperature"]),
        0.0,
        1.0,
    )
    include_preprints = _setting_bool(
        discovery_settings,
        "monitor_defaults.include_preprints",
        defaults["monitor_defaults.include_preprints"] == "true",
    )
    semantic_scholar_bulk = _setting_bool(
        discovery_settings,
        "monitor_defaults.semantic_scholar_bulk",
        defaults["monitor_defaults.semantic_scholar_bulk"] == "true",
    )
    monitor_search_settings = dict(discovery_settings)
    if not include_preprints:
        monitor_search_settings["sources.arxiv.enabled"] = "false"
        monitor_search_settings["sources.biorxiv.enabled"] = "false"
    return (
        author_per_refresh,
        search_limit,
        search_temperature,
        include_preprints,
        semantic_scholar_bulk,
        monitor_search_settings,
    )


def _normalize_author_work_to_candidate(work: dict) -> dict:
    """Map a normalized OpenAlex work to a feed candidate dict (shared by the
    author-monitor loops in refresh_feed_inbox + refresh_feed_monitor).

    The whole work rides along (``**work``): THE paper writer stores every
    field of the OpenAlex projection (`openalex/works_field_map.py`), not only
    the ones the Feed card reads.
    """
    return {
        **work,
        "title": work.get("title"),
        "authors": work.get("authors"),
        "authorships": work.get("authorships") or [],
        "year": work.get("year"),
        "publication_date": work.get("publication_date"),
        "journal": work.get("journal"),
        "abstract": work.get("abstract"),
        "url": work.get("pub_url"),
        "doi": work.get("doi"),
        "openalex_id": work.get("openalex_id"),
        "cited_by_count": work.get("num_citations", 0),
        # The OpenAlex `type` (article / preprint / dataset / peer-review /
        # other …). Carried forward so the component classifier can tell a
        # dataset / author-response apart from a paper at ingest time, before
        # any later hydration runs (see alma.core.components).
        "work_type": work.get("type"),
        "topics": work.get("topics") or [],
        "keywords": work.get("keywords") or [],
        "institutions": work.get("institutions") or [],
        "referenced_works": work.get("referenced_works"),
        # `_normalize_work`'s flag: True = OpenAlex cut the author list at 100,
        # False = complete (clears an earlier incomplete mark), None = unknown.
        "authorships_incomplete": work.get("authorships_incomplete"),
        "source_api": "openalex",
    }


def refresh_feed_inbox(db: sqlite3.Connection, *, ctx=None) -> dict:
    """Refresh the monitoring inbox from author and non-author monitors.

    Progress is surfaced to the Activity panel on two channels:

    * ``ctx.log_step`` appends one row to ``operation_logs`` per phase /
      per monitor, so the expanded Activity view can tail the job.
    * Every ``ctx.log_step`` call also pushes ``message`` + ``processed`` +
      ``total`` into ``operation_status``, so the collapsed row shows the
      current phase and "N of M monitors" instead of sitting on the
      initial queued message until the job finishes.

    Every write runs in a writer-gated section (``_write_monitor_candidates``,
    ``_record_monitor_results``, ``write_section``) after its data was
    gathered, so no network call or phase runs with the SQLite write lock
    held. This is an outermost writer: it must not run inside a write unit.
    """
    from alma.application.discovery import read_settings as read_discovery_settings
    from alma.openalex.client import _normalize_work
    from alma.openalex.http import get_client as get_openalex_client

    monitors_total = 0
    monitor_idx = 0

    def _log(
        step: str,
        message: str,
        *,
        data: dict | None = None,
        processed: int | None = None,
        total: int | None = None,
    ) -> None:
        if ctx is None:
            return
        # Default to the running monitor counter so every log entry
        # advances the progress bar on the Activity row.
        effective_processed = processed if processed is not None else monitor_idx
        effective_total = total if total is not None else monitors_total
        ctx.log_step(
            step,
            message,
            data=data,
            processed=effective_processed,
            total=effective_total,
        )

    with write_section(db, label="feed refresh setup"):
        monitor_app.sync_author_monitors(db)
        prune_feed_items_for_missing_monitors(db)
    monitors = [monitor for monitor in monitor_app.list_feed_monitors(db) if monitor.get("enabled", True)]
    monitors_total = len(monitors)
    if not monitors:
        _log("no_monitors", "Feed refresh: no active monitors configured")
        return {
            "authors": 0,
            "non_author_monitors": 0,
            "monitors_total": 0,
            "monitors_ready": 0,
            "monitors_degraded": 0,
            "papers_found": 0,
            "items_created": 0,
            "scored": 0,
            "monitor_diagnostics": [],
            "source_diagnostics": {"openalex": {}, "http": {}},
        }

    author_monitors = [m for m in monitors if m.get("monitor_type") == "author"]
    non_author_monitors = [m for m in monitors if m.get("monitor_type") != "author"]
    ready_monitors = [m for m in monitors if m.get("health") == "ready"]
    degraded_monitors = [m for m in monitors if m.get("health") != "ready"]
    discovery_settings = read_discovery_settings(db)
    (
        author_per_refresh,
        search_limit,
        search_temperature,
        include_preprints,
        semantic_scholar_bulk,
        monitor_search_settings,
    ) = _read_monitor_refresh_settings(discovery_settings)
    from_year = _resolve_feed_from_year(discovery_settings)
    now = utcnow().isoformat()

    _log(
        "query_monitors",
        f"Feed refresh: {len(monitors)} monitors loaded ({len(author_monitors)} author, {len(non_author_monitors)} non-author)",
        data={
            "monitors_total": len(monitors),
            "authors": len(author_monitors),
            "non_author_monitors": len(non_author_monitors),
        },
        processed=0,
        total=monitors_total,
    )

    monitor_diagnostics: list[dict] = []
    papers_found = 0
    items_created = 0
    usage_before = openalex_usage_snapshot()
    # S-4: collect papers needing hydration across BOTH monitor phases and fire
    # ONE background sweep after the loops, instead of auto-scheduling a job per
    # candidate (N+1 schedule_with_envelope + operation_status scans).
    pending_hydration_ids: set[str] = set()

    # Operation-scoped OpenAlex cache: duplicate work/author fetches within
    # this one sweep (incl. negative 404s) are served from the in-run cache
    # instead of re-hitting the network. Read-path only — the interleaved DB
    # writes below are unaffected. The cache lives on the client instance, so
    # the Phase A pool threads share it too.
    with get_openalex_client().operation_cache("feed_refresh"), source_diagnostics_scope() as source_diag:
        author_ready = [m for m in author_monitors if monitor_app.author_monitor_can_fetch(m)]
        author_by_openalex = {
            str(m.get("openalex_id") or "").strip(): m for m in author_ready
        }
        if author_by_openalex:
            openalex_ids = list(author_by_openalex.keys())
            preview = ", ".join(
                str(author_by_openalex[oa_id].get("label") or oa_id)
                for oa_id in openalex_ids[:5]
            )
            if len(openalex_ids) > 5:
                preview += f" (+{len(openalex_ids) - 5} more)"
            _log(
                "fetch_author_works",
                f"Feed refresh: fetching recent works for {len(openalex_ids)} author monitors ({preview})",
                data={"authors": len(openalex_ids)},
            )
            # Every write above ran in a gated section, so no implicit
            # transaction holds the lock across this network call.
            try:
                author_works = _fetch_monitor_works(
                    db,
                    openalex_ids,
                    from_year=from_year,
                    per_author_limit=author_per_refresh,
                )
            except Exception as exc:
                logger.error("Feed author batch fetch failed: %s", redact_sensitive_text(str(exc)))
                author_works = {}
                failed_results: list[tuple[str, str, dict, str | None]] = []
                for monitor in author_ready:
                    error_text = redact_sensitive_text(str(exc))
                    diag = {
                        "monitor_id": monitor["id"],
                        "monitor_type": "author",
                        "label": monitor["label"],
                        "status": "failed",
                        "reason": error_text,
                        "papers_found": 0,
                        "items_created": 0,
                    }
                    monitor_diagnostics.append(diag)
                    failed_results.append((str(monitor["id"]), "failed", diag, error_text))
                _record_monitor_results(db, failed_results)
                _log("author_fetch_error", f"Feed refresh: author monitor batch fetch failed: {redact_sensitive_text(str(exc))}")
            else:
                for oa_author_id, monitor in author_by_openalex.items():
                    # Gather first, then write (golden rule 1, 117 item 5e). The works were
                    # fetched before the loop; normalising them is CPU only, so it runs with
                    # the gate free.
                    works = author_works.get(oa_author_id) or []
                    candidate_outcomes: dict[str, int] = {}
                    candidates: list[dict] = []
                    for raw_work in works:
                        try:
                            work = _normalize_work(raw_work)
                        except Exception:
                            candidate_outcomes["unparseable_work"] = candidate_outcomes.get("unparseable_work", 0) + 1
                            continue
                        candidates.append(_normalize_author_work_to_candidate(work))
                    found = len(candidates)
                    papers_found += found
                    author_items = _write_monitor_candidates(
                        db,
                        monitor,
                        candidates,
                        feed_author_id=str(monitor.get("author_id") or monitor.get("id") or oa_author_id),
                        now=now,
                        pending_hydration_ids=pending_hydration_ids,
                        candidate_outcomes=candidate_outcomes,
                    )
                    items_created += author_items
                    status_value = "completed" if author_items > 0 or found > 0 else "noop"
                    diag = {
                        "monitor_id": monitor["id"],
                        "monitor_type": "author",
                        "label": monitor["label"],
                        "status": status_value,
                        "reason": None,
                        "papers_found": found,
                        "items_created": author_items,
                        "candidate_outcomes": candidate_outcomes,
                        "openalex_id": oa_author_id,
                    }
                    monitor_diagnostics.append(diag)
                    _record_monitor_result(db, str(monitor["id"]), status=status_value, result=diag, error=None)
                    monitor_idx += 1
                    _log(
                        "author_monitor_done",
                        f"Feed refresh: {monitor['label']} produced {author_items} new items",
                        data=diag,
                    )

        degraded_results: list[tuple[str, str, dict, str | None]] = []
        for monitor in author_monitors:
            if monitor_app.author_monitor_can_fetch(monitor):
                continue
            diag = {
                "monitor_id": monitor["id"],
                "monitor_type": "author",
                "label": monitor["label"],
                "status": "degraded",
                "reason": monitor.get("health_reason"),
                "papers_found": 0,
                "items_created": 0,
            }
            monitor_diagnostics.append(diag)
            degraded_results.append(
                (str(monitor["id"]), "failed", diag, str(monitor.get("health_reason") or "author_monitor_degraded"))
            )
            monitor_idx += 1
        _record_monitor_results(db, degraded_results)

        # S-3: split the non-author monitors into a PARALLEL network phase
        # (Phase A, db-free) + a SEQUENTIAL db-write phase (Phase B), instead of
        # a strictly serial loop where each monitor blocked the next on its full
        # ~8s cross-source search (N monitors ≈ N×8s wall-clock). Phase A
        # overlaps the FAST sources across monitors (OpenAlex 100 req/s,
        # Crossref); S2 (1 rps) and arXiv (1 req/3s) stay globally serialized by
        # their per-source SourceHttpClient gates, so concurrency never exceeds
        # any documented rate limit — the win is wall-clock, not call volume.
        # Phase B keeps every write on the single SQLite writer, original order.
        feed_monitor_concurrency = 3

        def _plan_and_search(monitor: dict) -> dict:
            """DB-FREE worker: resolve the search plan, run the remote
            multi-source search, filter locally. Runs on a pool thread, so it
            must touch neither ``db`` nor shared mutable state. Returns a result
            dict (or ``{'error_reason': ...}``) drained sequentially below."""
            try:
                monitor_query, search_query, search_settings, monitor_temperature = _monitor_search_plan(
                    monitor,
                    base_settings=monitor_search_settings,
                    search_temperature=search_temperature,
                )
            except FeedQuerySyntaxError as exc:
                return {"error_reason": redact_sensitive_text(str(exc))}
            if not monitor_query or not search_query:
                return {"error_reason": "missing_query"}
            search_diagnostics: dict = {}
            try:
                search_limit_for_monitor = _monitor_search_limit(monitor, search_limit)
                candidates = _run_monitor_source_search(
                    monitor,
                    search_query,
                    from_year=from_year,
                    settings=search_settings,
                    temperature=monitor_temperature,
                    search_limit=search_limit_for_monitor,
                    semantic_scholar_bulk=semantic_scholar_bulk,
                    diagnostics=search_diagnostics,
                )
            except Exception as exc:
                # Every source failed (SourceRequestError), network off, or a
                # bug: the monitor is marked failed with this reason below.
                logger.debug("Non-author monitor refresh failed for %s: %s", monitor["label"], redact_sensitive_text(str(exc)))
                return {"error_reason": redact_sensitive_text(str(exc))}
            candidates, filter_stats = _filter_monitor_candidates(
                monitor=monitor,
                query=monitor_query,
                candidates=candidates,
                from_year=from_year,
            )
            return {
                "monitor_query": monitor_query,
                "search_query": search_query,
                "search_limit": search_limit_for_monitor,
                "candidates": candidates,
                "filter_stats": filter_stats,
                "failed_sources": _redacted_failed_sources(search_diagnostics),
            }

        # Phase A — concurrent network search. NB: the per-source HTTP
        # diagnostics (source_diag) are collected via a context that does not
        # propagate to pool threads, so http_source_diagnostics may under-count
        # parallel searches — an observability-only trade-off, not correctness.
        plan_by_monitor: dict[str, dict] = {}
        if non_author_monitors:
            with bounded_thread_pool(
                max(1, min(feed_monitor_concurrency, len(non_author_monitors))),
                thread_name_prefix="feed-monitor",
            ) as monitor_pool:
                future_map = {
                    monitor_pool.submit(_plan_and_search, monitor): str(monitor.get("id") or "")
                    for monitor in non_author_monitors
                }
                for future in as_completed(future_map):
                    mid = future_map[future]
                    try:
                        plan_by_monitor[mid] = future.result()
                    except Exception as exc:  # defensive; _plan_and_search already guards
                        plan_by_monitor[mid] = {"error_reason": redact_sensitive_text(str(exc))}

        # Phase B — sequential DB writes, original monitor order preserved so
        # Activity progress + monitor_idx stay deterministic.
        for monitor in non_author_monitors:
            plan = plan_by_monitor.get(str(monitor.get("id") or "")) or {"error_reason": "no_result"}
            error_reason = plan.get("error_reason")
            if error_reason:
                diag = {
                    "monitor_id": monitor["id"],
                    "monitor_type": monitor["monitor_type"],
                    "label": monitor["label"],
                    "status": "failed",
                    "reason": error_reason,
                    "papers_found": 0,
                    "items_created": 0,
                }
                monitor_diagnostics.append(diag)
                _record_monitor_result(db, str(monitor["id"]), status="failed", result=diag, error=error_reason)
                monitor_idx += 1
                continue

            monitor_query = plan["monitor_query"]
            search_query = plan["search_query"]
            search_limit_for_monitor = plan["search_limit"]
            candidates = plan["candidates"]
            filter_stats = plan["filter_stats"]
            _log(
                "refresh_monitor",
                f"Feed refresh: searched {monitor['monitor_type']} monitor '{monitor['label']}'",
                data={
                    "monitor_id": monitor["id"],
                    "monitor_type": monitor["monitor_type"],
                    "query": monitor_query,
                    "search_query": search_query,
                },
            )
            found = len(candidates)
            papers_found += found
            candidate_outcomes = {}
            source_counts = _source_counts(candidates)
            monitor_items = _write_monitor_candidates(
                db,
                monitor,
                candidates,
                feed_author_id=str(monitor.get("id") or ""),
                now=now,
                pending_hydration_ids=pending_hydration_ids,
                candidate_outcomes=candidate_outcomes,
            )
            items_created += monitor_items

            status_value = "completed" if monitor_items > 0 or found > 0 else "noop"
            diag = {
                "monitor_id": monitor["id"],
                "monitor_type": monitor["monitor_type"],
                "label": monitor["label"],
                "status": status_value,
                "reason": None,
                "papers_found": found,
                "items_created": monitor_items,
                "candidate_outcomes": candidate_outcomes,
                "query": monitor_query,
                "search_query": search_query,
                "search_limit": search_limit_for_monitor,
                "source_counts": source_counts,
                "failed_sources": plan["failed_sources"],
                **filter_stats,
            }
            monitor_diagnostics.append(diag)
            _record_monitor_result(db, str(monitor["id"]), status=status_value, result=diag, error=None)
            monitor_idx += 1
            _log(
                "monitor_done",
                f"Feed refresh: monitor '{monitor['label']}' produced {monitor_items} new items",
                data=diag,
            )

        http_source_diagnostics = source_diag.summary()

    # End of monitor-fetch phase: every write above committed in its own gated
    # section, so the scoring pass starts with no transaction open.

    # S-4: one bounded, target-scoped hydration sweep for everything this
    # refresh discovered, instead of one auto-scheduled job per candidate.
    # Idempotent against an already-running sweep; no-op when nothing is new.
    if pending_hydration_ids:
        try:
            from alma.services.corpus_rehydrate import schedule_pending_hydration_sweep

            schedule_pending_hydration_sweep(
                reason="feed_refresh",
                target_paper_ids=list(pending_hydration_ids),
                parent_job_id=job_id_of(ctx),
            )
        except Exception as exc:
            logger.debug("Feed refresh hydration sweep skipped: %s", exc)

    _log(
        "scoring",
        f"Feed refresh: scoring {items_created} new feed items",
        data={"items_created": items_created, "papers_found": papers_found},
        processed=monitors_total,
        total=monitors_total,
    )

    scored = score_refreshed_feed(db, ctx=ctx)

    usage_after = openalex_usage_snapshot()
    openalex_diag = openalex_usage_delta(usage_before, usage_after)
    summary = {
        "authors": len(author_monitors),
        "non_author_monitors": len(non_author_monitors),
        "monitors_total": len(monitors),
        "monitors_ready": len(ready_monitors),
        "monitors_degraded": len(degraded_monitors),
        "from_year": from_year,
        "papers_found": papers_found,
        "items_created": items_created,
        "scored": scored,
        "monitor_diagnostics": monitor_diagnostics[:100],
        "source_diagnostics": {
            "openalex": openalex_diag,
            "http": http_source_diagnostics,
        },
    }
    outcomes: dict[str, int] = {}
    for diagnostic in monitor_diagnostics:
        for reason, count in diagnostic.get("candidate_outcomes", {}).items():
            outcomes[reason] = outcomes.get(reason, 0) + count
    summary["candidate_outcomes"] = outcomes
    failures = sum(d.get("status") in {"failed", "degraded"} for d in monitor_diagnostics)
    summary["monitors_failed"] = failures
    previous_runs = int(discovery_settings.get("feed.drop_runs") or 0)
    runs = previous_runs + 1 if failures == 0 and monitor_app.lost_yield(summary) else 0
    with write_section(db, label="feed refresh health"):
        upsert_discovery_setting(db, "feed.drop_runs", str(runs))
    summary["drop_runs"] = runs
    _, message = feed_refresh_outcome(summary)
    _log("refresh_outcome", message, data=redact_sensitive_data(summary))
    logger.info(
        "Feed refresh: monitors=%d papers=%d items=%d scored=%d",
        len(monitors),
        papers_found,
        items_created,
        scored,
    )
    return summary


def feed_refresh_outcome(result: dict) -> tuple[str, str]:
    """Keep Activity honest when retrieval failed or repeatedly yields duplicates."""
    if result.get("monitor_type") and result.get("status") in {"failed", "degraded"}:
        reason = redact_sensitive_text(str(result.get("reason") or "source unavailable"))
        return "failed", f"Feed monitor refresh failed: {reason}"
    failures = int(result.get("monitors_failed") or 0)
    total = int(result.get("monitors_total") or 0)
    created = int(result.get("items_created") or 0)
    if failures and failures == total:
        return "failed", f"All {failures} feed monitors failed; retry after checking source errors"
    status = "completed" if created else "noop"
    message = f"Added {created} new papers to feed inbox" if created else "No new papers found from active monitors"
    if failures:
        message += f"; {failures} monitors failed (see diagnostics)"
    if int(result.get("drop_runs") or 0) >= monitor_app.ZERO_YIELD_WARNING_RUNS:
        message += "; Warning: candidates were repeatedly dropped with no new items; see monitor diagnostics"
    return status, message


def refresh_feed_monitor(
    db: sqlite3.Connection,
    monitor_id: str,
    *,
    ctx=None,
) -> dict | None:
    """Refresh one feed monitor and return a monitor-scoped summary."""
    from alma.application.discovery import read_settings as read_discovery_settings
    from alma.openalex.client import _normalize_work

    def _log(step: str, message: str, **kwargs) -> None:
        if ctx is not None:
            ctx.log_step(step, message, **kwargs)

    # S-11: a single non-author monitor (query/venue/preprint/branch) already
    # exists in feed_monitors without the author-mirror sync, and the corpus-wide
    # orphan prune is pure waste for it. Only sync+prune when the target is an
    # author monitor (the sync materializes it) or isn't found yet (maybe a
    # freshly-followed author not yet mirrored).
    monitors = monitor_app.list_feed_monitors(db)
    monitor = next((item for item in monitors if str(item.get("id") or "") == str(monitor_id or "")), None)
    if monitor is None or str(monitor.get("monitor_type") or "") == "author":
        with write_section(db, label="feed refresh monitor setup"):
            monitor_app.sync_author_monitors(db)
            prune_feed_items_for_missing_monitors(db)
        monitors = monitor_app.list_feed_monitors(db)
        monitor = next((item for item in monitors if str(item.get("id") or "") == str(monitor_id or "")), None)
    if monitor is None:
        return None

    # The sync + prune above committed in their own gated section, so no
    # write transaction is open across the source I/O below.

    # S-4: collect hydration targets for one post-refresh sweep (see refresh_feed_inbox).
    pending_hydration_ids: set[str] = set()
    discovery_settings = read_discovery_settings(db)
    (
        author_per_refresh,
        search_limit,
        search_temperature,
        include_preprints,
        semantic_scholar_bulk,
        monitor_search_settings,
    ) = _read_monitor_refresh_settings(discovery_settings)

    if not monitor.get("enabled", True):
        diag = {
            "monitor_id": monitor["id"],
            "monitor_type": monitor["monitor_type"],
            "label": monitor["label"],
            "status": "disabled",
            "reason": "monitor_disabled",
            "papers_found": 0,
            "items_created": 0,
        }
        _record_monitor_result(
            db,
            str(monitor["id"]),
            status="failed",
            result=diag,
            error="monitor_disabled",
        )
        return diag

    from_year = _resolve_feed_from_year(discovery_settings)
    now = utcnow().isoformat()
    usage_before = openalex_usage_snapshot()
    with source_diagnostics_scope() as source_diag:
        if monitor.get("monitor_type") == "author":
            if not monitor_app.author_monitor_can_fetch(monitor):
                diag = {
                    "monitor_id": monitor["id"],
                    "monitor_type": "author",
                    "label": monitor["label"],
                    "status": "degraded",
                    "reason": monitor.get("health_reason"),
                    "papers_found": 0,
                    "items_created": 0,
                }
                _record_monitor_result(
                    db,
                    str(monitor["id"]),
                    status="failed",
                    result=diag,
                    error=str(monitor.get("health_reason") or "author_monitor_degraded"),
                )
                return diag

            openalex_id = str(monitor.get("openalex_id") or "").strip()
            _log("refresh_author_monitor", f"Refreshing author monitor '{monitor['label']}'", data={"monitor_id": monitor["id"]})
            try:
                works = _fetch_monitor_works(
                    db,
                    [openalex_id],
                    from_year=from_year,
                    per_author_limit=author_per_refresh,
                ).get(openalex_id) or []
            except Exception as exc:
                # The fetcher raises now (task 85), so record the monitor as
                # FAILED — the same shape a bad query gets above. Letting it
                # escape would surface the error on the operation but leave this
                # monitor wearing its previous status, and Health counts broken
                # monitors from that column.
                error_text = redact_sensitive_text(str(exc))
                logger.error("Author monitor %s fetch failed: %s", monitor["id"], error_text)
                diag = {
                    "monitor_id": monitor["id"],
                    "monitor_type": monitor["monitor_type"],
                    "label": monitor["label"],
                    "status": "failed",
                    "reason": error_text,
                    "papers_found": 0,
                    "items_created": 0,
                }
                _record_monitor_result(
                    db,
                    str(monitor["id"]),
                    status="failed",
                    result=diag,
                    error=error_text,
                )
                return diag
            # Gather first (normalising is CPU only), then write in gated sections.
            candidate_outcomes = {}
            candidates = []
            for raw_work in works:
                try:
                    work = _normalize_work(raw_work)
                except Exception:
                    candidate_outcomes["unparseable_work"] = candidate_outcomes.get("unparseable_work", 0) + 1
                    continue
                candidates.append(_normalize_author_work_to_candidate(work))
            found = len(candidates)
            items_created = _write_monitor_candidates(
                db,
                monitor,
                candidates,
                feed_author_id=str(monitor.get("author_id") or monitor.get("id") or openalex_id),
                now=now,
                pending_hydration_ids=pending_hydration_ids,
                candidate_outcomes=candidate_outcomes,
            )

            diag = {
                "monitor_id": monitor["id"],
                "monitor_type": "author",
                "label": monitor["label"],
                "status": "completed" if items_created > 0 or found > 0 else "noop",
                "reason": None,
                "papers_found": found,
                "items_created": items_created,
                "candidate_outcomes": candidate_outcomes,
                "openalex_id": openalex_id,
            }
        else:
            try:
                monitor_query, search_query, search_settings, monitor_temperature = _monitor_search_plan(
                    monitor,
                    base_settings=monitor_search_settings,
                    search_temperature=search_temperature,
                )
            except FeedQuerySyntaxError as exc:
                error_text = redact_sensitive_text(str(exc))
                diag = {
                    "monitor_id": monitor["id"],
                    "monitor_type": monitor["monitor_type"],
                    "label": monitor["label"],
                    "status": "failed",
                    "reason": error_text,
                    "papers_found": 0,
                    "items_created": 0,
                }
                _record_monitor_result(
                    db,
                    str(monitor["id"]),
                    status="failed",
                    result=diag,
                    error=error_text,
                )
                return diag

            if not monitor_query or not search_query:
                diag = {
                    "monitor_id": monitor["id"],
                    "monitor_type": monitor["monitor_type"],
                    "label": monitor["label"],
                    "status": "failed",
                    "reason": "missing_query",
                    "papers_found": 0,
                    "items_created": 0,
                }
                _record_monitor_result(
                    db,
                    str(monitor["id"]),
                    status="failed",
                    result=diag,
                    error="missing_query",
                )
                return diag

            _log(
                "refresh_monitor",
                f"Refreshing {monitor['monitor_type']} monitor '{monitor['label']}'",
                data={"monitor_id": monitor["id"], "query": monitor_query, "search_query": search_query},
            )
            search_limit_for_monitor = _monitor_search_limit(monitor, search_limit)
            search_diagnostics: dict = {}
            try:
                candidates = _run_monitor_source_search(
                    monitor,
                    search_query,
                    from_year=from_year,
                    settings=search_settings,
                    temperature=monitor_temperature,
                    search_limit=search_limit_for_monitor,
                    semantic_scholar_bulk=semantic_scholar_bulk,
                    diagnostics=search_diagnostics,
                )
            except Exception as exc:
                # Same outcome as the full refresh: every source failed
                # (SourceRequestError), network off, or a bug marks THIS
                # monitor failed with the reason, never "noop" (ledger 106 3c).
                error_text = redact_sensitive_text(str(exc))
                logger.warning("Monitor %s search failed: %s", monitor["id"], error_text)
                diag = {
                    "monitor_id": monitor["id"],
                    "monitor_type": monitor["monitor_type"],
                    "label": monitor["label"],
                    "status": "failed",
                    "reason": error_text,
                    "papers_found": 0,
                    "items_created": 0,
                }
                _record_monitor_result(
                    db,
                    str(monitor["id"]),
                    status="failed",
                    result=diag,
                    error=error_text,
                )
                return diag
            candidates, filter_stats = _filter_monitor_candidates(
                monitor=monitor,
                query=monitor_query,
                candidates=candidates,
                from_year=from_year,
            )
            found = len(candidates)
            candidate_outcomes = {}
            source_counts = _source_counts(candidates)
            items_created = _write_monitor_candidates(
                db,
                monitor,
                candidates,
                feed_author_id=str(monitor.get("id") or ""),
                now=now,
                pending_hydration_ids=pending_hydration_ids,
                candidate_outcomes=candidate_outcomes,
            )

            diag = {
                "monitor_id": monitor["id"],
                "monitor_type": monitor["monitor_type"],
                "label": monitor["label"],
                "status": "completed" if items_created > 0 or found > 0 else "noop",
                "reason": None,
                "papers_found": found,
                "items_created": items_created,
                "candidate_outcomes": candidate_outcomes,
                "query": monitor_query,
                "search_query": search_query,
                "search_limit": search_limit_for_monitor,
                "source_counts": source_counts,
                "failed_sources": _redacted_failed_sources(search_diagnostics),
                **filter_stats,
            }

        _record_monitor_result(
            db,
            str(monitor["id"]),
            status=str(diag.get("status") or "completed"),
            result=diag,
            error=None if not diag.get("reason") else str(diag.get("reason")),
        )
        http_source_diagnostics = source_diag.summary()

    # S-4: one bounded hydration sweep for this monitor's new papers.
    if pending_hydration_ids:
        try:
            from alma.services.corpus_rehydrate import schedule_pending_hydration_sweep

            schedule_pending_hydration_sweep(
                reason="feed_refresh",
                target_paper_ids=list(pending_hydration_ids),
                parent_job_id=job_id_of(ctx),
            )
        except Exception as exc:
            logger.debug("Feed monitor refresh hydration sweep skipped: %s", exc)

    scored = score_refreshed_feed(db, ctx=ctx)
    openalex_diag = openalex_usage_delta(usage_before, openalex_usage_snapshot())
    diag["scored"] = int(scored or 0)
    diag["from_year"] = from_year
    diag["source_diagnostics"] = {"openalex": openalex_diag, "http": http_source_diagnostics}
    return diag


def _map_feed_row(
    row: sqlite3.Row,
    *,
    is_new: bool,
) -> dict:
    monitor_type = str(row["monitor_type"] or "").strip().lower() or None
    author_id = str(row["author_id"] or "").strip()
    author_name = str(row["author_name"] or "").strip() or None
    monitor_id = str(row["monitor_id"] or "").strip() or None
    monitor_label = str(row["monitor_label"] or "").strip() or None
    is_author_monitor = monitor_type == "author"
    matched_author_ids = [author_id] if is_author_monitor and author_id else []
    matched_authors = [author_name] if is_author_monitor and author_name else []
    matched_monitors = (
        [
            {
                "monitor_id": monitor_id,
                "monitor_type": monitor_type,
                "monitor_label": monitor_label,
            }
        ]
        if monitor_type and not is_author_monitor
        else []
    )
    return {
        "id": row["id"],
        "paper_id": row["paper_id"],
        "author_id": author_id,
        "author_name": author_name,
        "matched_author_ids": matched_author_ids,
        "matched_authors": matched_authors,
        "matched_monitors": matched_monitors,
        "monitor_id": monitor_id,
        "monitor_type": monitor_type,
        "monitor_label": monitor_label,
        "fetched_at": row["fetched_at"],
        "status": row["status"],
        "signal_value": int(row["signal_value"] or 0),
        "is_new": is_new,
        "score_breakdown": _parse_json_dict(row["score_breakdown"]),
        "paper": {
            "id": row["p_id"],
            "title": row["p_title"] or "",
            "authors": row["p_authors"],
            "year": row["p_year"],
            "journal": row["p_journal"],
            "abstract": row["p_abstract"],
            "url": row["p_url"],
            "doi": row["p_doi"],
            "publication_date": row["p_publication_date"],
            "status": row["p_status"] or "tracked",
            "rating": int(row["p_rating"] or 0),
            "notes": row["p_notes"],
            "added_at": row["p_added_at"],
            "added_from": row["p_added_from"],
            "reading_status": row["p_reading_status"],
            "openalex_id": row["p_openalex_id"],
            "cited_by_count": int(row["p_cited_by_count"] or 0),
            # U-5: surface the S2 TLDR + influential-citation count the feed card
            # already renders (FeedPage passes paper.tldr / .influential_citation_count
            # to PaperCard). The query previously omitted them, so they were always
            # null/0 even when the paper row had them.
            "tldr": row["p_tldr"],
            "influential_citation_count": int(row["p_influential_citation_count"] or 0),
        }
        if row["p_id"]
        else None,
    }


def _aggregate_feed_rows(
    rows: list[sqlite3.Row],
    *,
    new_paper_ids: set[str],
) -> list[dict]:
    """Collapse duplicate papers into one inbox card while preserving author provenance.

    ``is_new`` is paper-global and comes from the same canonical time predicate
    as the New filter and nav badge.
    """
    aggregated: dict[str, dict] = {}
    ordered_ids: list[str] = []

    for row in rows:
        mapped = _map_feed_row(
            row,
            is_new=str(row["paper_id"]) in new_paper_ids,
        )
        group_key = str(mapped.get("paper_id") or mapped.get("id") or "").strip()
        if not group_key:
            continue
        existing = aggregated.get(group_key)
        if existing is None:
            aggregated[group_key] = mapped
            ordered_ids.append(group_key)
            continue

        _absorb_feed_card(existing, mapped)

    # Second pass — logical-duplicate safety net. Pass 1 collapsed feed_items
    # that share a paper_id; this folds cards that are the SAME logical paper
    # under two DIFFERENT paper_ids (the v0.19.0 duplicate-identity regression:
    # two canonical rows, one normalized title+year), so the inbox never shows
    # the same title twice even before the background collapse merges the rows.
    return _consolidate_logical_duplicates(
        [aggregated[group_key] for group_key in ordered_ids]
    )


def _absorb_feed_card(existing: dict, other: dict) -> None:
    """Merge ``other``'s author / monitor provenance + signal into ``existing``.

    Shared by both aggregation passes: pass 1 (same paper_id, different author
    monitors) and pass 2 (same logical paper, different paper_id). Author /
    monitor lists dedupe; ``signal_value`` and ``is_new`` take the stronger."""
    for matched_author_id in other.get("matched_author_ids") or []:
        author_id = str(matched_author_id or "").strip()
        if author_id and author_id not in existing["matched_author_ids"]:
            existing["matched_author_ids"].append(author_id)
    for author_name in other.get("matched_authors") or []:
        normalized = str(author_name or "").strip()
        if normalized and normalized not in existing["matched_authors"]:
            existing["matched_authors"].append(normalized)
    for monitor in other.get("matched_monitors") or []:
        monitor_id = str((monitor or {}).get("monitor_id") or "").strip()
        monitor_type = str((monitor or {}).get("monitor_type") or "").strip().lower()
        monitor_label = str((monitor or {}).get("monitor_label") or "").strip()
        duplicate = any(
            str((item or {}).get("monitor_id") or "").strip() == monitor_id
            and str((item or {}).get("monitor_type") or "").strip().lower() == monitor_type
            and str((item or {}).get("monitor_label") or "").strip() == monitor_label
            for item in existing["matched_monitors"]
        )
        if not duplicate and (monitor_id or monitor_label or monitor_type):
            existing["matched_monitors"].append(
                {
                    "monitor_id": monitor_id or None,
                    "monitor_type": monitor_type or None,
                    "monitor_label": monitor_label or None,
                }
            )
    if not existing.get("author_name") and other.get("author_name"):
        existing["author_name"] = other["author_name"]
    if other.get("monitor_type") == "author" and other.get("author_id"):
        existing["author_id"] = other["author_id"]
    existing["signal_value"] = max(
        int(existing.get("signal_value") or 0), int(other.get("signal_value") or 0)
    )
    existing["is_new"] = bool(existing.get("is_new")) or bool(other.get("is_new"))


def _consolidate_logical_duplicates(cards: list[dict]) -> list[dict]:
    """Fold cards that are the SAME logical paper (year + normalized title) into
    one, preserving order and provenance. Strong-identifier conflicts (different
    non-empty DOIs / openalex_ids — provably distinct works) are NEVER folded."""
    from alma.core.utils import logical_dup_signature, strong_identifiers_conflict

    survivors: list[dict] = []
    by_sig: dict[str, dict] = {}
    for card in cards:
        paper = card.get("paper") or {}
        sig = logical_dup_signature(paper.get("title"), paper.get("year"))
        keeper = by_sig.get(sig) if sig is not None else None
        if keeper is not None and not strong_identifiers_conflict(
            incoming_doi=paper.get("doi"),
            incoming_openalex_id=paper.get("openalex_id"),
            candidate_doi=(keeper.get("paper") or {}).get("doi"),
            candidate_openalex_id=(keeper.get("paper") or {}).get("openalex_id"),
        ):
            _absorb_feed_card(keeper, card)
            continue
        if sig is not None:
            by_sig[sig] = card
        survivors.append(card)
    return survivors
