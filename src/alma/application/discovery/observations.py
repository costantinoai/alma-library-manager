"""Immutable ranking-candidate and actual-visibility observation writes."""

from __future__ import annotations

import json
import re
import sqlite3
import uuid
from dataclasses import dataclass
from typing import Any

from alma.application.signal_projection import (
    load_last_save_rowids,
    load_paper_verdict_sources,
    normalize_feedback_event_value,
)
from alma.core.paper_groups import resolve_action_paper_id
from alma.core.time import utcnow
from alma.services.feedback_substrate import SKIP_EVENT, record_feedback

from .exploration import POLICY_VERSION, SELECTION_LOG_FIELDS
from .features import FEATURE_SCHEMA_VERSION
from .ranker import RANKER_VERSION


@dataclass(frozen=True)
class LTRObservation:
    """One impressed candidate with an explicitly linked binary outcome."""

    ranking_candidate_id: str
    recommendation_id: str
    suggestion_set_id: str
    paper_id: str
    reward_features: dict
    label: int
    inclusion_probability: float
    position_probability: float
    position: int
    feature_timestamp: str
    outcome_timestamp: str


def is_selected(candidate: dict) -> bool:
    """Whether a ranked candidate made it onto the slate (it has a final position)."""
    return (candidate.get("_selection") or {}).get("final_position") is not None


def ranking_candidate_rows(
    *,
    suggestion_set_id: str,
    lens_id: str,
    candidates: list[dict],
    created_at: str,
) -> list[tuple]:
    """Serialize the full ranked pool once; caller performs the batch write."""

    rows: list[tuple] = []
    for fused_rank, candidate in enumerate(candidates, start=1):
        selection = candidate.get("_selection") or {}
        exposure = dict(candidate.get("exposure_features") or {})
        # The slate's own record of how the card was chosen (`build_slate`), with
        # the same keys on every row; a card dropped before the slate has nulls.
        exposure["selection"] = {
            "selected": is_selected(candidate),
            "exploration": bool(selection.get("exploration")),
            "branch_floor": bool(selection.get("branch_floor")),
            "first_screen_lift": bool(selection.get("first_screen_lift")),
            **{field: selection.get(field) for field in SELECTION_LOG_FIELDS},
            "policy_version": POLICY_VERSION,
        }
        rows.append(
            (
                uuid.uuid4().hex,
                suggestion_set_id,
                lens_id,
                str(candidate.get("candidate_key") or ""),
                candidate.get("paper_id"),
                fused_rank,
                float(candidate.get("prior_score") or candidate.get("score") or 0.0),
                json.dumps(candidate.get("reward_features") or {}, separators=(",", ":")),
                json.dumps(exposure, separators=(",", ":")),
                json.dumps(candidate.get("retrieval_hits") or [], separators=(",", ":")),
                FEATURE_SCHEMA_VERSION,
                str(
                    (candidate.get("exposure_features") or {}).get("feature_timestamp")
                    or created_at
                ),
                1 if is_selected(candidate) else 0,
                1 if selection.get("exploration") else 0,
                selection.get("inclusion_probability"),
                selection.get("position_probability"),
                selection.get("final_position"),
                POLICY_VERSION,
                RANKER_VERSION,
                created_at,
            )
        )
    return rows


def insert_ranking_candidates(db: sqlite3.Connection, rows: list[tuple]) -> None:
    if not rows:
        return
    db.executemany(
        """
        INSERT INTO discovery_ranking_candidates (
            id, suggestion_set_id, lens_id, candidate_key, paper_id,
            fused_rank, prior_score, reward_features,
            exposure_features, retrieval_hits, feature_schema_version,
            feature_timestamp, selected, exploration,
            inclusion_probability, position_probability, final_position,
            policy_version, ranker_version, created_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        rows,
    )


#: The Feed card surface: its impressions mark the card's paper seen.
FEED_SURFACE = "feed_card"


def record_impressions(
    db: sqlite3.Connection,
    items: list[dict[str, Any]],
    *,
    seen_at: str | None = None,
) -> dict[str, int]:
    """Record the first actual visibility of each card, idempotently.

    The one owner of "a card was seen" (at least half visible for 500 ms, the
    frontend's ``useImpressions``), for both surfaces. A Discovery item names
    its ``recommendation_id`` and is logged against its ranking row
    (``discovery_impressions``). A Feed item (``surface`` ``feed_card``) names
    its ``feed_item_id``: the card is one paper, so every row of that paper is
    marked seen, which takes it out of Feed New (``feed.new_feed_paper_sql``).
    Inside the caller's write unit.

    Parameters
    ----------
    db : sqlite3.Connection
        The database, inside the caller's write unit.
    items : list of dict
        The impressions; an unknown id or a malformed item raises ValueError.
    seen_at : str, optional
        The time to record; now by default.

    Returns
    -------
    dict of str to int
        ``received`` items and ``inserted`` first sightings (Feed: papers).
    """
    stamp = seen_at or utcnow().isoformat()
    feed_items: list[dict[str, Any]] = []
    discovery_items: list[dict[str, Any]] = []
    for item in items:
        is_feed = str(item.get("surface") or "").strip().lower() == FEED_SURFACE
        (feed_items if is_feed else discovery_items).append(item)
    feed = _record_feed_impressions(db, feed_items, stamp)
    discovery = _record_discovery_impressions(db, discovery_items, stamp)
    return {key: feed[key] + discovery[key] for key in ("received", "inserted")}


def _record_feed_impressions(
    db: sqlite3.Connection, items: list[dict[str, Any]], stamp: str
) -> dict[str, int]:
    """Mark the papers of the seen Feed cards seen (every row of each paper)."""
    item_ids = sorted({str(item.get("feed_item_id") or "").strip() for item in items})
    if not item_ids:
        return {"received": 0, "inserted": 0}
    if "" in item_ids:
        raise ValueError("Every Feed impression requires feed_item_id")
    placeholders = ",".join("?" for _ in item_ids)
    papers = {
        str(row[0]): str(row[1])
        for row in db.execute(
            f"SELECT id, paper_id FROM feed_items WHERE id IN ({placeholders})", item_ids
        ).fetchall()
    }
    missing = sorted(set(item_ids) - set(papers))
    if missing:
        raise ValueError(f"Unknown feed item id(s): {', '.join(missing[:5])}")
    paper_ids = sorted(set(papers.values()))
    marks = ",".join("?" for _ in paper_ids)
    # A paper seen before stays seen at its first time.
    already = {
        str(row[0])
        for row in db.execute(
            f"SELECT DISTINCT paper_id FROM feed_items WHERE paper_id IN ({marks}) AND seen_at IS NOT NULL",
            paper_ids,
        ).fetchall()
    }
    fresh = [pid for pid in paper_ids if pid not in already]
    if fresh:
        db.execute(
            f"UPDATE feed_items SET seen_at = ? WHERE paper_id IN ({','.join('?' for _ in fresh)})",
            (stamp, *fresh),
        )
    return {"received": len(item_ids), "inserted": len(fresh)}


def _record_discovery_impressions(
    db: sqlite3.Connection, items: list[dict[str, Any]], stamp: str
) -> dict[str, int]:
    """Log each seen Discovery card against its ranking row, once per surface."""
    normalized: dict[tuple[str, str], tuple[int, str]] = {}
    for item in items:
        recommendation_id = str(item.get("recommendation_id") or "").strip()
        surface = str(item.get("surface") or "").strip().lower()
        sort_mode = str(item.get("sort_mode") or "").strip().lower()
        try:
            position = int(item.get("position"))
        except (TypeError, ValueError) as exc:
            raise ValueError("Every impression requires a positive position") from exc
        if (
            not recommendation_id
            or surface not in {"discovery_card", "discovery_compact"}
            or sort_mode not in {"relevance", "recent", "custom"}
            or position < 1
        ):
            raise ValueError(
                "Every impression requires recommendation_id, surface, sort_mode, and positive position"
            )
        normalized[(recommendation_id, surface)] = (position, sort_mode)
    if not normalized:
        return {"received": 0, "inserted": 0}

    rec_ids = sorted({key[0] for key in normalized})
    rows_by_id: dict[str, sqlite3.Row] = {}
    for start in range(0, len(rec_ids), 200):
        chunk = rec_ids[start : start + 200]
        placeholders = ",".join("?" for _ in chunk)
        rows = db.execute(
            f"""
            SELECT r.id, r.suggestion_set_id, r.lens_id, r.paper_id,
                   rc.id AS ranking_candidate_id
            FROM recommendations r
            LEFT JOIN discovery_ranking_candidates rc
              ON rc.suggestion_set_id = r.suggestion_set_id
             AND rc.final_position = r.rank
             AND rc.selected = 1
            WHERE r.id IN ({placeholders})
            """,
            chunk,
        ).fetchall()
        rows_by_id.update({str(row["id"]): row for row in rows})
    missing = sorted(set(rec_ids) - set(rows_by_id))
    if missing:
        raise ValueError(f"Unknown recommendation id(s): {', '.join(missing[:5])}")
    unlinked = sorted(
        rec_id
        for rec_id, row in rows_by_id.items()
        if row["ranking_candidate_id"] is None
    )
    if unlinked:
        raise ValueError(
            "Recommendation(s) lack immutable ranking observations: "
            + ", ".join(unlinked[:5])
        )

    before = db.total_changes
    db.executemany(
        """
        INSERT INTO discovery_impressions (
            id, ranking_candidate_id, recommendation_id, suggestion_set_id,
            lens_id, paper_id, position, surface, sort_mode, seen_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(recommendation_id, surface) DO NOTHING
        """,
        [
            (
                uuid.uuid4().hex,
                rows_by_id[rec_id]["ranking_candidate_id"],
                rec_id,
                rows_by_id[rec_id]["suggestion_set_id"],
                rows_by_id[rec_id]["lens_id"],
                rows_by_id[rec_id]["paper_id"],
                position,
                surface,
                sort_mode,
                stamp,
            )
            for (rec_id, surface), (position, sort_mode) in normalized.items()
        ],
    )
    return {
        "received": len(normalized),
        "inserted": db.total_changes - before,
    }


def _acted_since(db: sqlite3.Connection, paper_ids: tuple[str, ...], since: Any) -> bool:
    """Whether the paper has any event since ``since`` other than a skip.

    The one rule for "the user acted on it" shared by Discovery and Feed skips:
    a verdict, a rating, a reading-list change or an opened paper all count.
    """
    marks = ",".join("?" for _ in paper_ids)
    return (
        db.execute(
            f"""
            SELECT 1 FROM feedback_events
            WHERE entity_type IN ('publication', 'paper') AND entity_id IN ({marks})
              AND event_type <> ?
              AND substr(replace(created_at, ' ', 'T'), 1, 19) >= ?
            LIMIT 1
            """,
            (*paper_ids, SKIP_EVENT, _second(since)),
        ).fetchone()
        is not None
    )


def record_feed_skips(db: sqlite3.Connection, *, before: str) -> int:
    """Decide the skips of the Feed papers seen before this visit, once each.

    Called when a Feed visit starts (``feed.mark_feed_seen``), so a paper seen
    during a visit is decided at the next one and the user can still act in the
    same look (Andrea, 2026-12-13). A seen paper is skipped when none of its
    Feed rows left ``new`` (Save, Like, Dislike, Dismiss) and it has no event
    since it reached the Feed other than a skip (:func:`_acted_since`). The
    skip is one ``SKIP_EVENT`` on the paper's group root with the card's Feed
    context. Every decided row gets ``skip_checked_at``, skipped or not.

    Parameters
    ----------
    db : sqlite3.Connection
        The database, inside the caller's write unit.
    before : str
        The visit's start; only papers seen before it are decided.

    Returns
    -------
    int
        The number of skips recorded.
    """
    rows = db.execute(
        """
        SELECT fi.id, fi.paper_id, fi.monitor_id, fi.fetched_at, fi.status, fi.seen_at
        FROM feed_items fi
        WHERE fi.paper_id IN (
            SELECT paper_id FROM feed_items
            WHERE seen_at IS NOT NULL AND seen_at < ? AND skip_checked_at IS NULL
        )
        ORDER BY fi.paper_id, fi.fetched_at, fi.id
        """,
        (before,),
    ).fetchall()
    by_paper: dict[str, list[Any]] = {}
    for row in rows:
        by_paper.setdefault(str(row[1]), []).append(row)
    recorded = 0
    for paper_id, paper_rows in by_paper.items():
        root_id = resolve_action_paper_id(db, paper_id)
        acted = any(str(row[4] or "new") != "new" for row in paper_rows)
        # The card is the paper's earliest seen row.
        card = next(row for row in paper_rows if row[5] is not None)
        reached = min(str(row[3] or "") for row in paper_rows)
        if root_id is None or acted or _acted_since(db, (root_id, paper_id), reached):
            continue
        record_feedback(
            db,
            SKIP_EVENT,
            "publication",
            root_id,
            context={
                "paper_id": root_id,
                "feed_item_id": str(card[0]),
                "monitor_id": str(card[2] or ""),
                "seen_at": card[5],
                "surface": "feed",
            },
        )
        recorded += 1
    if by_paper:
        marks = ",".join("?" for _ in by_paper)
        db.execute(
            f"""
            UPDATE feed_items SET skip_checked_at = ?
            WHERE paper_id IN ({marks}) AND seen_at IS NOT NULL AND seen_at < ?
              AND skip_checked_at IS NULL
            """,
            (before, *by_paper, before),
        )
    return recorded


def record_deck_skips(db: sqlite3.Connection, lens_id: str) -> int:
    """Record a skip for every seen card of the lens's deck that got no action.

    Called by the refresh's swap, inside its write unit, just before it deletes
    the deck's unresolved recommendation rows (Andrea, 2026-12-13). A card
    counts when it has an impression (it was seen), its row is unresolved (no
    Save, Read or Dismiss stamp) and its paper has no feedback event since the
    deck was built other than an earlier skip: a Like, a rating or an opened
    paper is an action. The skip is one ``SKIP_EVENT`` on the paper's group
    root, with the card's context as a Discovery action stamps it, so the one
    resolver reads it as its lowest rung after the row is gone.

    Parameters
    ----------
    db : sqlite3.Connection
        The database, inside the caller's write unit.
    lens_id : str
        The lens whose deck is being replaced.

    Returns
    -------
    int
        The number of skips recorded.
    """
    cards = db.execute(
        """
        SELECT r.id, r.paper_id, r.suggestion_set_id, r.branch_id, r.created_at,
               MIN(di.seen_at), MIN(di.ranking_candidate_id)
        FROM recommendations r
        JOIN discovery_impressions di ON di.recommendation_id = r.id
        WHERE r.lens_id = ? AND r.user_action IS NULL
        GROUP BY r.id
        ORDER BY r.rank
        """,
        (lens_id,),
    ).fetchall()
    recorded = 0
    for rec_id, paper_id, set_id, branch_id, deck_at, seen_at, candidate_id in cards:
        root_id = resolve_action_paper_id(db, str(paper_id))
        if root_id is None:
            # A paper that is gone or an orphan component takes no verdict,
            # as it takes no action (`resolve_action_paper_id`).
            continue
        if _acted_since(db, (root_id, str(paper_id)), deck_at):
            continue
        record_feedback(
            db,
            SKIP_EVENT,
            "publication",
            root_id,
            context={
                "paper_id": root_id,
                "recommendation_id": rec_id,
                "lens_id": lens_id,
                "suggestion_set_id": set_id,
                "branch_id": branch_id or "",
                "ranking_candidate_id": candidate_id or "",
                "seen_at": seen_at,
                "surface": "discovery",
            },
        )
        recorded += 1
    return recorded


def load_ltr_observations(
    db: sqlite3.Connection,
    *,
    randomized_only: bool = True,
) -> list[LTRObservation]:
    """Load only impressed v3 rows with recommendation-linked outcomes.

    Historical ranks never receive invented propensities.  Feedback is joined
    through the recommendation id stamped by the canonical Discovery action
    path, preventing a later reaction to the same paper from labeling every
    earlier exposure. That id alone identifies the paper: an event moves to the
    group root on a merge while the snapshot keeps the id it was scored under.

    Order is compared at second precision on one spelling:
    ``feedback_events.created_at`` is SQLite's ``YYYY-MM-DD HH:MM:SS`` while
    ``seen_at`` and ``feature_timestamp`` are ISO with a ``T`` and microseconds.
    Compared raw, a space sorts before ``T``, so every reaction on the day of
    its own impression read as happening before it.
    """

    sql = """
        SELECT
            rc.id AS ranking_candidate_id,
            di.recommendation_id,
            rc.suggestion_set_id,
            rc.paper_id,
            rc.reward_features,
            rc.inclusion_probability,
            rc.position_probability,
            di.position,
            rc.feature_timestamp,
            fe.rowid AS event_rowid,
            fe.value,
            fe.created_at AS outcome_timestamp
        FROM discovery_ranking_candidates rc
        JOIN discovery_impressions di
          ON di.ranking_candidate_id = rc.id
        JOIN feedback_events fe
          ON json_extract(fe.context_json, '$.recommendation_id')
             = di.recommendation_id
         AND fe.entity_type IN ('publication', 'paper')
         AND substr(replace(fe.created_at, ' ', 'T'), 1, 19) >= substr(di.seen_at, 1, 19)
         AND substr(replace(fe.created_at, ' ', 'T'), 1, 19) >= substr(rc.feature_timestamp, 1, 19)
        WHERE rc.selected = 1
          AND rc.feature_schema_version = ?
          AND rc.inclusion_probability > 0
          AND rc.position_probability > 0
          AND di.sort_mode = 'relevance'
    """
    params: list[Any] = [FEATURE_SCHEMA_VERSION]
    if randomized_only:
        sql += " AND rc.exploration = 1"
    sql += " ORDER BY fe.created_at ASC, rc.id ASC"

    # One explicit outcome per recommendation. Repeated actions keep the first
    # causal response; later preference edits remain useful to taste projection
    # but do not rewrite the original ranking label. The exception is a negative
    # that a later Save replaced: it is not a label at all, so the next response
    # on the recommendation, if any, is the one that counts.
    last_saves = load_last_save_rowids(db)
    seen_recommendations: set[str] = set()
    observations: list[LTRObservation] = []
    for row in db.execute(sql, params).fetchall():
        recommendation_id = str(row["recommendation_id"])
        if recommendation_id in seen_recommendations:
            continue
        try:
            value = json.loads(row["value"] or "{}")
        except (TypeError, ValueError):
            continue
        # The one normaliser, so a legacy Dismiss payload (rating 1,
        # signal_value -1) reads as the visibility action it was (D6).
        signal = normalize_feedback_event_value("paper_action", value)
        action = str(value.get("action") or "").strip().lower()
        if signal > 0 or action in {"save", "like", "love"}:
            label = 1
        elif signal < 0 or action in {"dislike", "remove"}:
            if int(row["event_rowid"]) < last_saves.get(str(row["paper_id"]), 0):
                continue
            label = 0
        else:
            # read/dismiss/seen are resolution or visibility, not preference.
            continue
        try:
            reward_features = json.loads(row["reward_features"] or "{}")
        except (TypeError, ValueError):
            continue
        seen_recommendations.add(recommendation_id)
        observations.append(
            LTRObservation(
                ranking_candidate_id=str(row["ranking_candidate_id"]),
                recommendation_id=recommendation_id,
                suggestion_set_id=str(row["suggestion_set_id"]),
                paper_id=str(row["paper_id"]),
                reward_features=reward_features,
                label=label,
                inclusion_probability=float(row["inclusion_probability"]),
                position_probability=float(row["position_probability"]),
                position=int(row["position"]),
                feature_timestamp=str(row["feature_timestamp"]),
                outcome_timestamp=str(row["outcome_timestamp"]),
            )
        )
    return observations


#: The first ranker generation that scored a card on its own branch's taste (C5,
#: D26). An older card's snapshot mixes the lens's taste into it, so it cannot
#: teach one branch.
MIN_LEARNING_RANKER = 15
_RANKER_GENERATION = re.compile(r"discovery-v(\d+)")


@dataclass(frozen=True)
class JudgedCard:
    """One shown card that holds its paper's current winning verdict."""

    ranking_candidate_id: str
    recommendation_id: str
    suggestion_set_id: str
    paper_id: str
    #: When the deck was built (the ranking row's ``created_at``).
    deck_at: str
    branch_id: str | None
    branch_attribution: str | None
    #: The slate band the card was chosen in (``selection.band``).
    band: str | None
    reward_features: dict
    #: The calibration record the card was scored through (None = uncalibrated).
    calibration: dict | None
    #: The resolver's signed verdict, already aged from its own timestamp.
    verdict: float
    event_id: str | None
    verdict_at: str


def _second(stamp: Any) -> str:
    """A stored time on one spelling at second precision (``YYYY-MM-DDTHH:MM:SS``)."""
    return str(stamp or "").replace(" ", "T")[:19]


def _ranker_generation(version: Any) -> int:
    match = _RANKER_GENERATION.match(str(version or ""))
    return int(match.group(1)) if match else 0


def load_judged_cards(db: sqlite3.Connection, lens_id: str) -> list[JudgedCard]:
    """Every shown card of a lens that won its paper's current verdict.

    The evidence the weight learner reads (``adaptive_weights``, ledger 132).
    A card counts only when all hold:

    * it was on the slate, its snapshot has the current feature schema and a
      ranker of :data:`MIN_LEARNING_RANKER` or later;
    * it was seen in the relevance view (the order the ranker made);
    * the paper's winning statement in the one resolver
      (``signal_projection.load_paper_verdict_sources``) was given on THIS card:
      a later action on another card, in Feed or in the Library wins elsewhere,
      so this card loses its label instead of being relabelled, and an undone
      event is gone, so whatever wins after it decides;
    * that statement has a valence and a provenance (a stored rating alone has
      none), and it was given after the card was seen and scored;
    * it is explicit: a skip (a card seen and left, the resolver's lowest rung)
      is no label, because the learner pairs explicit verdicts only
      (``tasks/132/learner_spec.md`` section 2, rule 4).

    Parameters
    ----------
    db : sqlite3.Connection
        The database to read.
    lens_id : str
        The lens.

    Returns
    -------
    list of JudgedCard
        One entry per qualifying card, in deck then position order.
    """
    rows = db.execute(
        """
        SELECT rc.id, rc.suggestion_set_id, rc.paper_id, rc.created_at,
               rc.feature_timestamp, rc.reward_features, rc.exposure_features,
               rc.ranker_version, di.recommendation_id, MIN(di.seen_at) AS seen_at
        FROM discovery_ranking_candidates rc
        JOIN discovery_impressions di ON di.ranking_candidate_id = rc.id
        WHERE rc.lens_id = ?
          AND rc.selected = 1
          AND rc.feature_schema_version = ?
          AND di.sort_mode = 'relevance'
        GROUP BY rc.id, di.recommendation_id
        ORDER BY rc.created_at, rc.final_position
        """,
        (lens_id, FEATURE_SCHEMA_VERSION),
    ).fetchall()
    rows = [row for row in rows if _ranker_generation(row[7]) >= MIN_LEARNING_RANKER]
    if not rows:
        return []
    sources = load_paper_verdict_sources(db, paper_ids=sorted({str(row[2]) for row in rows}))
    cards: list[JudgedCard] = []
    for row in rows:
        paper_id, recommendation_id = str(row[2]), str(row[8])
        source = sources.get(paper_id)
        # Only the winning statement, given on this card, with a valence and a time.
        if (
            source is None
            or source.recommendation_id != recommendation_id
            or source.value == 0.0
            or source.kind == "skip"
            or not source.created_at
        ):
            continue
        verdict_at = _second(source.created_at)
        if verdict_at < _second(row[9]) or verdict_at < _second(row[4]):
            continue
        exposure = json.loads(row[6] or "{}")
        cards.append(
            JudgedCard(
                ranking_candidate_id=str(row[0]),
                recommendation_id=recommendation_id,
                suggestion_set_id=str(row[1]),
                paper_id=paper_id,
                deck_at=_second(row[3]),
                branch_id=exposure.get("branch_id"),
                branch_attribution=exposure.get("branch_attribution"),
                band=(exposure.get("selection") or {}).get("band"),
                reward_features=json.loads(row[5] or "{}"),
                calibration=(exposure.get("ranking_weights") or {}).get("calibration"),
                verdict=float(source.value),
                event_id=source.event_id,
                verdict_at=verdict_at,
            )
        )
    return cards


def load_latest_deck(db: sqlite3.Connection, lens_id: str) -> list[dict]:
    """The shown cards of a lens's newest logged deck, in slate order.

    Each entry has the card's ``branch_id``, ``branch_attribution``,
    ``reward_features`` and ``calibration``: what a weight change is replayed on.
    """
    rows = db.execute(
        """
        SELECT reward_features, exposure_features
        FROM discovery_ranking_candidates
        WHERE lens_id = ? AND selected = 1
          AND suggestion_set_id = (
              SELECT suggestion_set_id FROM discovery_ranking_candidates
              WHERE lens_id = ? ORDER BY created_at DESC LIMIT 1
          )
        ORDER BY final_position
        """,
        (lens_id, lens_id),
    ).fetchall()
    deck = []
    for reward, exposure_raw in rows:
        exposure = json.loads(exposure_raw or "{}")
        deck.append(
            {
                "branch_id": exposure.get("branch_id"),
                "branch_attribution": exposure.get("branch_attribution"),
                "reward_features": json.loads(reward or "{}"),
                "calibration": (exposure.get("ranking_weights") or {}).get("calibration"),
            }
        )
    return deck
