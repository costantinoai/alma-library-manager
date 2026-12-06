"""Project paper feedback into reusable discovery signals.

Paper actions are the most concrete preference events we have. This
module turns them into a small graph of related signals so one liked,
disliked, or removed paper can influence papers, authors, topics, venues,
semantic neighbors, keywords, and tags through the same calibrated value.
"""

from __future__ import annotations

import json
import math
import sqlite3
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, field
from dataclasses import replace as replace_fields
from datetime import datetime, timezone
from typing import Any

from alma.core.keywords import parse_keywords
from alma.core.scoring_math import age_decay
from alma.core.scoring_math import clamp as _clamp
from alma.core.scoring_math import days_since as _days_since
from alma.core.sql_helpers import (
    author_feedback_fingerprint,
    cached_taste_value,
    not_rejected_sql,
    standalone_paper_sql_for_db,
)
from alma.core.topics import DEFAULT_TOPIC_SCORE, topic_relevance

_POSITIVE_ACTIONS = {
    "add",
    "add_to_library",
    "keep",
    "like",
    "liked",
    "love",
    "save",
    "saved",
    "swipe_right",
    "triage_pick",
}
_NEGATIVE_ACTIONS = {
    "dislike",
    "disliked",
    "remove",
    "removed",
    "swipe_left",
}
_VISIBILITY_ACTIONS = {"dismiss", "dismissed"}
#: A Save replaces an earlier negative verdict; the event stays, its effect ends.
SAVE_ACTIONS = ("add", "add_to_library", "save", "saved")
_POSITION_WEIGHTS = {
    "first": 1.25,
    "last": 1.25,
    "corresponding": 1.35,
}
_EVENT_HALF_LIFE_DAYS = 180.0
_EVENT_MAX_AGE_DAYS = 730.0
# Bound temporary similarity scores independently of corpus size.
_NEIGHBOR_SCORE_BLOCK_SIZE = 1_000_000
_NEIGHBOR_SEED_BLOCK = 256


@dataclass
class ProjectedPaperSignals:
    """Feedback projected from papers to related discovery dimensions.

    Values are normalized to roughly [-1, 1]. Positive values mean
    "more like this"; negative values mean "less like this".
    """

    paper: dict[str, float] = field(default_factory=dict)
    author: dict[str, float] = field(default_factory=dict)
    author_name: dict[str, float] = field(default_factory=dict)
    topic: dict[str, float] = field(default_factory=dict)
    venue: dict[str, float] = field(default_factory=dict)
    keyword: dict[str, float] = field(default_factory=dict)
    tag: dict[str, float] = field(default_factory=dict)
    semantic_neighbor: dict[str, float] = field(default_factory=dict)
    citation_neighbor: dict[str, float] = field(default_factory=dict)


def normalize_feedback_event_value(event_type: str, raw_value: Any = None) -> float:
    """Return a signed preference value in [-1, 1] for one feedback event."""

    event = str(event_type or "").strip().lower()
    value = _coerce_value(raw_value)

    if isinstance(value, dict):
        action = str(value.get("action") or "").strip().lower()
        # D6: visibility is not preference. Check this before legacy
        # `signal_value=-1` payloads so historical dismiss events stop
        # affecting ranking and map terrain too.
        if action in _VISIBILITY_ACTIONS:
            return 0.0

        signal_value = _float_or_none(value.get("signal_value"))
        if signal_value is not None and signal_value != 0:
            # `record_paper_feedback` stores -1, 0, +1, +2. Divide by 2
            # so a 5-star paper is the strongest positive and 4-star is
            # a moderate positive.
            return _clamp(signal_value / 2.0, -1.0, 1.0)

        rating = _float_or_none(value.get("rating"))
        if rating is not None:
            return _rating_to_signal(rating)

        if action:
            mapped = _action_to_signal(action)
            if mapped != 0.0:
                return mapped

    if event in _VISIBILITY_ACTIONS:
        return 0.0
    mapped = _action_to_signal(event)
    if mapped != 0.0:
        return mapped
    return 0.0


def _is_rating_event(raw_value: Any) -> bool:
    """True for a stars-only event, the one kind that can state "no opinion"."""
    value = _coerce_value(raw_value)
    return isinstance(value, dict) and str(value.get("action") or "").strip().lower() == "rate"


def _is_save_event(raw_value: Any) -> bool:
    value = _coerce_value(raw_value)
    return isinstance(value, dict) and str(value.get("action") or "").strip().lower() in SAVE_ACTIONS


def load_last_save_rowids(db: sqlite3.Connection) -> dict[str, int]:
    """Each paper's newest Save event, by rowid.

    A negative event with a lower rowid was replaced by that Save. Readers of
    raw events use this; ``load_paper_verdicts`` applies the same rule itself.
    """
    placeholders = ",".join("?" for _ in SAVE_ACTIONS)
    try:
        rows = db.execute(
            f"""
            SELECT entity_id, MAX(rowid)
            FROM feedback_events
            WHERE entity_type IN ('publication', 'paper')
              AND lower(COALESCE(json_extract(value, '$.action'), '')) IN ({placeholders})
            GROUP BY entity_id
            """,
            SAVE_ACTIONS,
        ).fetchall()
    except sqlite3.OperationalError:
        return {}
    return {str(row[0]): int(row[1]) for row in rows}


def load_paper_verdicts(
    db: sqlite3.Connection,
    *,
    paper_ids: list[str] | None = None,
    half_life_days: float = _EVENT_HALF_LIFE_DAYS,
    max_age_days: float = _EVENT_MAX_AGE_DAYS,
) -> dict[str, float]:
    """One time-decayed verdict per paper: the newest event that states one.

    The single owner of the rule. Rows are read newest first, so a repeated
    Like is one label and a changed mind replaces the old opinion; summing them
    counted one paper's repeats as independent evidence (D92-17, D92-21). An
    event with no valence (Dismiss, a link click) is skipped, so it neither
    counts nor hides an earlier verdict. So is a Save at 3 stars: saving is a
    membership decision (D6), and Feed records 3 even when the paper keeps its 5.
    An explicit rating of 3 or 0 stars is different: the user said this paper
    has no opinion now, so it is the newest statement and gives no verdict.
    A Save does end a negative verdict older than it: Dislike then Save means
    the paper stands, with no verdict. It leaves a positive verdict alone. A
    verdict past ``max_age_days`` still stands as the newest, it has simply
    expired, so an older event cannot replace it.

    ``paper_ids`` scopes the read to a batch; without it the read covers every
    event, so an old verdict outlives a busy log.
    """
    query = """
        SELECT entity_id, event_type, value, created_at
        FROM feedback_events
        WHERE entity_type IN ('publication', 'paper'){scope}
        ORDER BY created_at DESC, rowid DESC
    """
    rows: list[Any] = []
    try:
        if paper_ids is None:
            rows = db.execute(query.format(scope="")).fetchall()
        else:
            for chunk in _chunks(paper_ids, 500):
                placeholders = ",".join("?" for _ in chunk)
                scope = f" AND entity_id IN ({placeholders})"
                rows.extend(db.execute(query.format(scope=scope), chunk).fetchall())
    except sqlite3.OperationalError:
        rows = []

    now = datetime.now(timezone.utc)
    verdicts: dict[str, float] = {}
    judged: set[str] = set()
    saved_since: set[str] = set()
    for row in rows:
        paper_id = str(row[0] or "").strip()
        if not paper_id or paper_id in judged:
            continue
        signal = normalize_feedback_event_value(row[1], row[2])
        if signal == 0.0 and not _is_rating_event(row[2]):
            if _is_save_event(row[2]):
                saved_since.add(paper_id)
            continue
        judged.add(paper_id)
        if signal == 0.0 or (signal < 0.0 and paper_id in saved_since):
            continue
        age_days = _days_since(row[3], now)
        if age_days is not None and age_days > max_age_days:
            continue
        verdicts[paper_id] = signal * age_decay(age_days, half_life_days=half_life_days)
    return verdicts


def compute_paper_signal_map(
    db: sqlite3.Connection,
    *,
    half_life_days: float = _EVENT_HALF_LIFE_DAYS,
    max_age_days: float = _EVENT_MAX_AGE_DAYS,
) -> dict[str, float]:
    """Per-paper NET preference signal (roughly [-1, 1] before squashing).

    The single source of truth for "how did the user feel about this paper":
    time-decayed feedback_events (via :func:`normalize_feedback_event_value`),
    Library ratings, and the reliably-stamped recommendation actions
    (save/read/remove/seen). Both the discovery signal fan-out
    (:func:`load_projected_paper_signals`) and the Insights outcome projection
    (:mod:`alma.application.recommendation_outcomes`) consume THIS map, so
    "positive"/"negative" means the same thing everywhere.

    Crucially this respects D6: like/love/dislike land in ``feedback_events``,
    NOT in ``recommendations.user_action`` — so the positive signal comes from
    the events/ratings, never from a ``user_action='like'`` read that is always
    empty.
    """
    now = datetime.now(timezone.utc)
    paper_events: dict[str, float] = defaultdict(float)
    paper_events.update(
        load_paper_verdicts(db, half_life_days=half_life_days, max_age_days=max_age_days)
    )

    _add_rating_signals(db, paper_events)
    _add_recommendation_signals(
        db,
        paper_events,
        now=now,
        half_life_days=half_life_days,
        max_age_days=max_age_days,
    )

    # Preference belongs to first-class papers only. A subordinate row (a dedup
    # twin whose feedback was migrated to its canonical paper on merge, or a
    # part-of component that's never a paper to prefer) must contribute ZERO
    # signal. One gate over the accumulated ids covers all three sources above —
    # defense in depth against an event/rating/rec that lingered on a row which
    # was later classified/merged.
    if paper_events:
        ids = list(paper_events.keys())
        placeholders = ",".join("?" * len(ids))
        try:
            standalone_ids = {
                str(row[0])
                for row in db.execute(
                    f"SELECT id FROM papers p WHERE id IN ({placeholders}) "
                    f"AND {standalone_paper_sql_for_db(db, 'p')}",
                    ids,
                ).fetchall()
            }
            paper_events = defaultdict(
                float, {k: v for k, v in paper_events.items() if k in standalone_ids}
            )
        except sqlite3.OperationalError:
            pass

    return paper_events


def load_projected_paper_signals(
    db: sqlite3.Connection,
    *,
    half_life_days: float = _EVENT_HALF_LIFE_DAYS,
    max_age_days: float = _EVENT_MAX_AGE_DAYS,
    author_only: bool = False,
) -> ProjectedPaperSignals:
    """Load paper feedback and project it onto adjacent ranking signals.

    Feedback events are the canonical source. Library ratings
    (`papers.rating`) and legacy recommendation actions
    (`recommendations.user_action`) are also folded in at reduced
    weight so the projection layer reflects every per-paper preference
    statement the user has made — not just events emitted after the
    canonical write path landed. The downstream per-paper projections
    (authors / topics / venues / keywords / tags / semantic / citation
    neighbours) fan out automatically; no per-source duplication.

    ``author_only`` skips the paper/topic/venue/tag/semantic/citation
    projections and computes ONLY the author + author-name maps. The
    semantic-neighbour pass is an O(seeds × embedded-papers) numpy loop
    (~0.7s on a few-thousand-paper corpus), so a caller that consumes
    only ``.author`` / ``.author_name`` (the author signal) should not pay
    for the paper-level fan-out it then throws away.
    """

    paper_events = compute_paper_signal_map(
        db, half_life_days=half_life_days, max_age_days=max_age_days
    )
    profile = _project_feedback_profile(db, paper_events, author_only=author_only)
    return profile if author_only else _with_paper_neighbors(db, paper_events, profile)


def _project_feedback_profile(
    db: sqlite3.Connection,
    paper_events: dict[str, float],
    *,
    author_only: bool = False,
    author_feedback: ProjectedPaperSignals | None = None,
) -> ProjectedPaperSignals:
    out = ProjectedPaperSignals()
    paper_ids = list(paper_events.keys())
    paper_strength = dict(paper_events)

    for paper_id, signal in paper_strength.items():
        _add(out.paper, paper_id, signal)

    if paper_strength:
        _project_authors(db, paper_ids, paper_strength, out)
        if not author_only:
            _project_topics(db, paper_ids, paper_strength, out)
            _project_venues_keywords(db, paper_ids, paper_strength, out)
            _project_tags(db, paper_ids, paper_strength, out)

    if author_feedback is None:
        _project_author_feedback(db, out, author_only=author_only)
    else:
        dimensions = ("author", "author_name")
        if not author_only:
            dimensions += ("topic", "venue", "keyword", "tag")
        for dimension in dimensions:
            target = getattr(out, dimension)
            for key, value in getattr(author_feedback, dimension).items():
                _add(target, key, value)

    out.paper = _squash_map(out.paper, saturation=1.5)
    out.author = _squash_map(out.author, saturation=1.5)
    out.author_name = _squash_map(out.author_name, saturation=1.5)
    out.topic = _squash_map(out.topic, saturation=1.5)
    out.venue = _squash_map(out.venue, saturation=1.5)
    out.keyword = _squash_map(out.keyword, saturation=1.5)
    out.tag = _squash_map(out.tag, saturation=1.5)
    return out


def _with_paper_neighbors(
    db: sqlite3.Connection, paper_events: dict[str, float], profile: ProjectedPaperSignals,
) -> ProjectedPaperSignals:
    neighbors = ProjectedPaperSignals()
    if paper_events:
        paper_ids = list(paper_events)
        _project_semantic_neighbors(db, paper_ids, paper_events, neighbors)
        _project_citation_neighbors(db, paper_ids, paper_events, neighbors)
    return replace_fields(
        profile,
        semantic_neighbor=_squash_map(neighbors.semantic_neighbor, saturation=1.5),
        citation_neighbor=_squash_map(neighbors.citation_neighbor, saturation=1.5),
    )


_RATING_SIGNAL_WEIGHT = 0.6
_RECOMMENDATION_SIGNAL_WEIGHT = 0.5


def cached_projected_paper_signals(db: sqlite3.Connection) -> ProjectedPaperSignals:
    """The full projection, built once per taste state and shared.

    Every preference profile (search, feed scoring, lens refresh) and the
    author signal read the same projection; each used to rebuild it per call
    (task 100). It follows ``core.sql_helpers.cached_taste_value`` (taste change:
    rebuilt on the next read; corpus growth: rebuilt in the background).
    Callers must treat the result as read-only.
    """
    return cached_taste_value(db, "projected_paper_signals", _build_full_projection, heavy=True)


def cached_projected_feedback_profile(db: sqlite3.Connection) -> ProjectedPaperSignals:
    """Shared author, topic, venue, keyword and tag scores, without paper-neighbor work."""
    profile, _ = _cached_feedback_profile(db)
    return profile


def _cached_feedback_profile(db: sqlite3.Connection) -> tuple[ProjectedPaperSignals, dict[str, float]]:
    return cached_taste_value(db, "projected_feedback_profile", _build_feedback_profile)


def _build_full_projection(db: sqlite3.Connection) -> ProjectedPaperSignals:
    profile, paper_events = _cached_feedback_profile(db)
    return _with_paper_neighbors(db, paper_events, profile)


def _build_feedback_profile(db: sqlite3.Connection) -> tuple[ProjectedPaperSignals, dict[str, float]]:
    author_feedback = cached_taste_value(
        db,
        "author_feedback_projection",
        _load_author_feedback_projection,
        taste_stamp=author_feedback_fingerprint,
    )
    paper_events = compute_paper_signal_map(db)
    return _project_feedback_profile(db, paper_events, author_feedback=author_feedback), paper_events


def _load_author_feedback_projection(db: sqlite3.Connection) -> ProjectedPaperSignals:
    """Unscaled follow and author-judgment contributions, independent of paper actions."""
    out = ProjectedPaperSignals()
    _project_author_feedback(db, out)
    return out


def _add_rating_signals(
    db: sqlite3.Connection,
    paper_events: dict[str, float],
) -> None:
    """Fold per-paper Library ratings into ``paper_events``.

    Ratings are a continuous statement (a 5★ paper is *still* a 5★
    paper today), so no time decay is applied. Weight is held below
    1.0 to avoid double-counting when the same paper also has an
    explicit `paper_action` event with the same rating.
    """
    try:
        rows = db.execute(
            f"""
            SELECT id, rating
            FROM papers p
            WHERE rating IS NOT NULL AND rating > 0
              AND {standalone_paper_sql_for_db(db, 'p')}
            """
        ).fetchall()
    except sqlite3.OperationalError:
        return
    for row in rows:
        paper_id = str(row["id"] if isinstance(row, sqlite3.Row) else row[0] or "").strip()
        if not paper_id:
            continue
        rating = _float_or_none(row["rating"] if isinstance(row, sqlite3.Row) else row[1])
        if rating is None:
            continue
        signal = _rating_to_signal(rating)
        if signal == 0.0:
            continue
        paper_events[paper_id] += signal * _RATING_SIGNAL_WEIGHT


def _add_recommendation_signals(
    db: sqlite3.Connection,
    paper_events: dict[str, float],
    *,
    now: datetime,
    half_life_days: float,
    max_age_days: float,
) -> None:
    """Fold legacy ``recommendations.user_action`` history into ``paper_events``.

    Pre-`feedback_events` recommendation feedback lives in this
    table. It carries the same signed actions (`save`/`like`/`remove`)
    and an `action_at` timestamp, so we apply the same decay window
    used by `feedback_events`. Weight is the lowest of the three
    sources because some rows here have already been replayed into
    `feedback_events` by newer write paths. A paper you have since hidden or
    removed is skipped: its own rating carries the rejection (D3), and an old
    save must not soften it.
    """
    try:
        rows = db.execute(
            f"""
            SELECT r.paper_id, r.user_action, r.action_at
            FROM recommendations r
            JOIN papers p ON p.id = r.paper_id
            WHERE r.user_action IS NOT NULL AND TRIM(r.user_action) <> ''
              AND {not_rejected_sql('p')}
              AND {standalone_paper_sql_for_db(db, 'p')}
            """
        ).fetchall()
    except sqlite3.OperationalError:
        return
    for row in rows:
        paper_id = str(row["paper_id"] if isinstance(row, sqlite3.Row) else row[0] or "").strip()
        if not paper_id:
            continue
        action = row["user_action"] if isinstance(row, sqlite3.Row) else row[1]
        signal = _action_to_signal(str(action or ""))
        if signal == 0.0:
            continue
        action_at = row["action_at"] if isinstance(row, sqlite3.Row) else row[2]
        age_days = _days_since(action_at, now)
        if age_days is not None and age_days > max_age_days:
            continue
        decay = age_decay(age_days, half_life_days=half_life_days)
        paper_events[paper_id] += signal * decay * _RECOMMENDATION_SIGNAL_WEIGHT


def _project_authors(
    db: sqlite3.Connection,
    paper_ids: list[str],
    paper_strength: dict[str, float],
    out: ProjectedPaperSignals,
) -> None:
    try:
        for chunk in _chunks(paper_ids, 500):
            placeholders = ",".join("?" for _ in chunk)
            rows = db.execute(
                f"""
                SELECT
                    paper_id,
                    lower(trim(openalex_id)) AS openalex_id,
                    lower(trim(display_name)) AS display_name,
                    lower(trim(position)) AS position,
                    COALESCE(is_corresponding, 0) AS is_corresponding,
                    COUNT(*) OVER (PARTITION BY paper_id) AS author_count
                FROM publication_authors
                WHERE paper_id IN ({placeholders})
                  AND (
                    COALESCE(TRIM(openalex_id), '') <> ''
                    OR COALESCE(TRIM(display_name), '') <> ''
                  )
                """,
                chunk,
            ).fetchall()
            for row in rows:
                paper_id = str(row["paper_id"])
                signal = paper_strength.get(paper_id, 0.0)
                if signal == 0.0:
                    continue
                author_count = max(1, int(row["author_count"] or 1))
                position = str(row["position"] or "")
                pos_weight = _POSITION_WEIGHTS.get(position, 1.0)
                if int(row["is_corresponding"] or 0):
                    pos_weight = max(pos_weight, _POSITION_WEIGHTS["corresponding"])
                contribution = signal * 0.70 * pos_weight / math.sqrt(author_count)
                openalex_id = str(row["openalex_id"] or "").strip()
                display_name = str(row["display_name"] or "").strip()
                if openalex_id:
                    _add(out.author, openalex_id, contribution)
                if display_name:
                    _add(out.author_name, display_name, contribution)
    except sqlite3.OperationalError:
        return


def _project_topics(
    db: sqlite3.Connection,
    paper_ids: list[str],
    paper_strength: dict[str, float],
    out: ProjectedPaperSignals,
) -> None:
    try:
        for chunk in _chunks(paper_ids, 500):
            placeholders = ",".join("?" for _ in chunk)
            rows = db.execute(
                f"""
                SELECT paper_id, lower(trim(term)) AS term, COALESCE(score, 0.5) AS score
                FROM publication_topics
                WHERE paper_id IN ({placeholders}) AND COALESCE(TRIM(term), '') <> ''
                """,
                chunk,
            ).fetchall()
            for row in rows:
                term = str(row["term"] or "").strip()
                if not term:
                    continue
                # topic_relevance = clamp([0.1,1.0]) with a 0.5 default — the
                # centralized form of the old `_clamp(float(score or 0.5), …)`
                # (44.1). `or DEFAULT_TOPIC_SCORE` preserves the exact prior
                # semantics (a falsy 0.0 → 0.5, so the 0.1 floor never bites).
                score = topic_relevance(row["score"] or DEFAULT_TOPIC_SCORE)
                _add(out.topic, term, paper_strength.get(str(row["paper_id"]), 0.0) * 0.65 * score)
    except sqlite3.OperationalError:
        return


def _project_venues_keywords(
    db: sqlite3.Connection,
    paper_ids: list[str],
    paper_strength: dict[str, float],
    out: ProjectedPaperSignals,
) -> None:
    try:
        for chunk in _chunks(paper_ids, 500):
            placeholders = ",".join("?" for _ in chunk)
            rows = db.execute(
                f"""
                SELECT id, lower(trim(journal)) AS journal, keywords
                FROM papers
                WHERE id IN ({placeholders})
                """,
                chunk,
            ).fetchall()
            for row in rows:
                paper_id = str(row["id"])
                signal = paper_strength.get(paper_id, 0.0)
                if signal == 0.0:
                    continue
                journal = str(row["journal"] or "").strip()
                if journal:
                    _add(out.venue, journal, signal * 0.45)
                for keyword in _parse_keywords(row["keywords"]):
                    _add(out.keyword, keyword, signal * 0.45)
    except sqlite3.OperationalError:
        return


def _project_tags(
    db: sqlite3.Connection,
    paper_ids: list[str],
    paper_strength: dict[str, float],
    out: ProjectedPaperSignals,
) -> None:
    try:
        for chunk in _chunks(paper_ids, 500):
            placeholders = ",".join("?" for _ in chunk)
            rows = db.execute(
                f"""
                SELECT pt.paper_id, lower(trim(t.name)) AS name
                FROM publication_tags pt
                JOIN tags t ON t.id = pt.tag_id
                WHERE pt.paper_id IN ({placeholders})
                  AND COALESCE(TRIM(t.name), '') <> ''
                """,
                chunk,
            ).fetchall()
            for row in rows:
                tag = str(row["name"] or "").strip()
                if tag:
                    _add(out.tag, tag, paper_strength.get(str(row["paper_id"]), 0.0) * 0.75)
    except sqlite3.OperationalError:
        return


def _project_semantic_neighbors(
    db: sqlite3.Connection,
    paper_ids: list[str],
    paper_strength: dict[str, float],
    out: ProjectedPaperSignals,
    *,
    min_similarity: float = 0.68,
    top_k: int = 24,
) -> None:
    """Project paper feedback to close embedding neighbours only.

    Each seed (a paper with a non-zero feedback strength) passes a share of
    its strength to its ``top_k`` most similar standalone corpus papers whose
    cosine is at least ``min_similarity``. The corpus side reads the shared
    float16 buffer of the model's vectors (one per vector generation) instead
    of decoding every stored row on each build; the values are identical.

    Parameters
    ----------
    db : sqlite3.Connection
        Open connection.
    paper_ids : list of str
        Papers with feedback (the seed candidates).
    paper_strength : dict of str to float
        Signed feedback strength per paper.
    out : ProjectedPaperSignals
        Receives the ``semantic_neighbor`` contributions.
    min_similarity : float
        Smallest cosine that passes signal.
    top_k : int
        Neighbours per seed.
    """

    try:
        import numpy as np
    except ImportError:
        return
    try:
        from alma.core.vector_blob import corpus_vector_buffer, decode_vector
        from alma.discovery.similarity import get_active_embedding_model

        model = get_active_embedding_model(db)
        seed_placeholders = ",".join("?" for _ in paper_ids)
        seed_rows = db.execute(
            f"""
            SELECT paper_id, embedding
            FROM publication_embeddings
            WHERE model = ? AND paper_id IN ({seed_placeholders})
            """,
            (model, *paper_ids),
        ).fetchall()
        if not seed_rows:
            return
        # Standalone papers with a vector, by id only: the blobs come from the buffer.
        standalone = {
            str(row[0])
            for row in db.execute(
                f"""
                SELECT pe.paper_id
                FROM publication_embeddings pe
                JOIN papers p ON p.id = pe.paper_id
                WHERE pe.model = ? AND {standalone_paper_sql_for_db(db, 'p')}
                """,
                (model,),
            ).fetchall()
        }
    except (sqlite3.OperationalError, ValueError):
        return
    # Mixed vector lengths raise here, as the stacking reader did before.
    buffer = corpus_vector_buffer(db, model)

    # Seeds: each non-zero-strength paper's unit vector, decoded row by row (few).
    seed_ids: list[str] = []
    seed_vectors: list[Any] = []
    for row in seed_rows:
        paper_id = str(row["paper_id"] or "")
        if paper_strength.get(paper_id, 0.0) == 0.0:
            continue
        vec = decode_vector(row["embedding"])
        norm = float(np.linalg.norm(vec))
        if norm > 0.0:
            seed_ids.append(paper_id)
            seed_vectors.append(vec / norm)
    # Candidates: standalone buffer rows without feedback of their own.
    candidate_rows = np.asarray(
        [
            index
            for index, paper_id in enumerate(buffer.keys)
            if paper_id in standalone and paper_id not in paper_strength
        ],
        dtype=np.int64,
    )
    if not seed_vectors or not len(candidate_rows):
        return
    if len(seed_vectors[0]) != buffer.matrix.shape[1]:
        raise ValueError("Semantic projection embeddings have mixed dimensions")
    seed_matrix = np.vstack(seed_vectors)
    candidate_ids = [buffer.keys[index] for index in candidate_rows]
    candidate_matrix = buffer.unit_rows(candidate_rows)

    # Every eligible candidate is still scored for each seed. Size the block
    # to avoid allocating a large temporary score matrix on the Pi.
    block_size = max(1, min(_NEIGHBOR_SEED_BLOCK, _NEIGHBOR_SCORE_BLOCK_SIZE // len(candidate_ids)))
    for start in range(0, len(seed_ids), block_size):
        block = seed_matrix[start : start + block_size]
        for offset, row_sims in enumerate(block @ candidate_matrix.T):
            signal = paper_strength[seed_ids[start + offset]]
            close = np.flatnonzero(row_sims >= min_similarity)
            nearest = close[np.argsort(row_sims[close], kind="stable")[::-1][:top_k]]
            for index in nearest:
                # Square the [0,1] similarity so only genuinely close
                # neighbours inherit meaningful preference signal.
                normalized = _clamp((float(row_sims[index]) + 1.0) / 2.0, 0.0, 1.0)
                _add(
                    out.semantic_neighbor,
                    candidate_ids[index],
                    signal * 0.40 * normalized * normalized,
                )


def _project_citation_neighbors(
    db: sqlite3.Connection,
    paper_ids: list[str],
    paper_strength: dict[str, float],
    out: ProjectedPaperSignals,
) -> None:
    """Project paper feedback through local outgoing and incoming citations.

    Both joins MUST be index-friendly. The earlier shape used
    ``ON lower(trim(rp.openalex_id)) = lower('W' || ...) OR ...``
    which produced ``SCAN papers`` (full 5k-row scan per pr row, ~55s
    on the lens-refresh hot path). Two invariants make the simpler form
    correct on this DB:

    - Every ``papers.openalex_id`` is uppercase ``W``-prefixed (verified
      against live data: 5511/5511 rows GLOB ``W*``, 0 lower / 0
      unprefixed). The defensive ``lower(trim(...))`` was wasted work
      that defeated ``idx_papers_openalex_id``.
    - Every ``publication_references.referenced_work_id`` is the
      unprefixed numeric id (verified: 0/212526 W-prefixed). The
      ``OR`` branch matching the unprefixed form was dead code.

    With those folded in, both joins go from SCAN → SEARCH USING INDEX
    (``idx_papers_openalex_id`` for outgoing, ``idx_publication_
    references_ref`` for incoming).
    """

    try:
        for chunk in _chunks(paper_ids, 500):
            placeholders = ",".join("?" for _ in chunk)
            outgoing_rows = db.execute(
                f"""
                SELECT pr.paper_id AS seed_id, rp.id AS neighbour_id
                FROM publication_references pr
                JOIN papers rp ON rp.openalex_id = 'W' || pr.referenced_work_id
                WHERE pr.paper_id IN ({placeholders})
                  AND rp.id <> pr.paper_id
                  AND {standalone_paper_sql_for_db(db, 'rp')}
                """,
                chunk,
            ).fetchall()
            for row in outgoing_rows:
                _add(
                    out.citation_neighbor,
                    str(row["neighbour_id"]),
                    paper_strength.get(str(row["seed_id"]), 0.0) * 0.35,
                )

            incoming_rows = db.execute(
                f"""
                SELECT fp.id AS seed_id, cp.id AS neighbour_id
                FROM papers fp
                JOIN publication_references pr
                  ON pr.referenced_work_id = CAST(SUBSTR(fp.openalex_id, 2) AS INTEGER)
                JOIN papers cp ON cp.id = pr.paper_id
                WHERE fp.id IN ({placeholders})
                  AND cp.id <> fp.id
                  AND fp.openalex_id IS NOT NULL
                  AND fp.openalex_id LIKE 'W%'
                  AND {standalone_paper_sql_for_db(db, 'cp')}
                """,
                chunk,
            ).fetchall()
            for row in incoming_rows:
                _add(
                    out.citation_neighbor,
                    str(row["neighbour_id"]),
                    paper_strength.get(str(row["seed_id"]), 0.0) * 0.30,
                )
    except sqlite3.OperationalError:
        return


def _project_author_feedback(
    db: sqlite3.Connection, out: ProjectedPaperSignals, *, author_only: bool = False
) -> None:
    author_signals: dict[str, float] = defaultdict(float)

    try:
        rows = db.execute(
            """
            SELECT lower(trim(a.openalex_id)) AS openalex_id, lower(trim(a.name)) AS name
            FROM followed_authors fa
            JOIN authors a ON a.id = fa.author_id
            WHERE COALESCE(TRIM(a.openalex_id), '') <> ''
            """
        ).fetchall()
        for row in rows:
            oid = str(row["openalex_id"] or "").strip()
            if not oid:
                continue
            author_signals[oid] += 0.75
            _add(out.author, oid, 0.75)
            _add(out.author_name, str(row["name"] or ""), 0.45)
    except sqlite3.OperationalError:
        pass

    try:
        rows = db.execute(
            """
            SELECT lower(trim(openalex_id)) AS openalex_id, signal_value, created_at
            FROM missing_author_feedback
            WHERE COALESCE(TRIM(openalex_id), '') <> ''
            ORDER BY created_at DESC
            LIMIT 1000
            """
        ).fetchall()
    except sqlite3.OperationalError:
        rows = []

    now = datetime.now(timezone.utc)
    for row in rows:
        oid = str(row["openalex_id"] or "").strip()
        if not oid:
            continue
        signal = _float_or_none(row["signal_value"])
        if signal is None or signal == 0.0:
            continue
        age_days = _days_since(row["created_at"], now)
        decay = age_decay(age_days, half_life_days=120.0)
        contribution = _clamp(signal, -1.0, 1.0) * decay
        author_signals[oid] += contribution
        _add(out.author, oid, contribution)

    if author_signals:
        author_signal_map = dict(author_signals)
        # Profiles spill only to topic / venue / keyword / tag — the author
        # signal reads neither, so skip them for author-only callers. Coauthor
        # and institution spill DO feed ``out.author`` (collaborators /
        # lab-mates of a followed author are weak preference candidates), so
        # they always run.
        if not author_only:
            _project_author_profiles(db, author_signal_map, out)
        _project_author_coauthors(db, author_signal_map, out)
        _project_author_institutions(db, author_signal_map, out)


def _project_author_profiles(
    db: sqlite3.Connection,
    author_signals: dict[str, float],
    out: ProjectedPaperSignals,
) -> None:
    author_ids = [oid for oid, signal in author_signals.items() if oid and signal != 0.0]
    if not author_ids:
        return

    # Drop redundant `trim()` from `lower(trim(pa.openalex_id))`: the
    # index `idx_publication_authors_openalex_norm` is on
    # `lower(openalex_id)` only, so the trim defeated the lookup
    # (see lessons.md "Mirror expression indexes" + "OR in a JOIN").
    # Live data verified clean (0 whitespace in openalex_id columns).
    try:
        for chunk in _chunks(author_ids, 300):
            placeholders = ",".join("?" for _ in chunk)
            topic_rows = db.execute(
                f"""
                SELECT lower(pa.openalex_id) AS openalex_id,
                       lower(trim(pt.term)) AS term,
                       COALESCE(pt.score, 0.5) AS score
                FROM publication_authors pa
                JOIN publication_topics pt ON pt.paper_id = pa.paper_id
                JOIN papers p ON p.id = pa.paper_id
                WHERE lower(pa.openalex_id) IN ({placeholders})
                  AND COALESCE(TRIM(pt.term), '') <> ''
                  AND {standalone_paper_sql_for_db(db, 'p')}
                """,
                chunk,
            ).fetchall()
            for row in topic_rows:
                signal = author_signals.get(str(row["openalex_id"] or ""), 0.0)
                term = str(row["term"] or "").strip()
                if term:
                    # Centralized topic relevance (44.1); see the note above.
                    _add(out.topic, term, signal * 0.25 * topic_relevance(row["score"] or DEFAULT_TOPIC_SCORE))

            venue_rows = db.execute(
                f"""
                SELECT lower(pa.openalex_id) AS openalex_id,
                       lower(trim(p.journal)) AS venue,
                       p.keywords AS keywords
                FROM publication_authors pa
                JOIN papers p ON p.id = pa.paper_id
                WHERE lower(pa.openalex_id) IN ({placeholders})
                  AND {standalone_paper_sql_for_db(db, 'p')}
                """,
                chunk,
            ).fetchall()
            for row in venue_rows:
                signal = author_signals.get(str(row["openalex_id"] or ""), 0.0)
                venue = str(row["venue"] or "").strip()
                if venue:
                    _add(out.venue, venue, signal * 0.18)
                for keyword in _parse_keywords(row["keywords"]):
                    _add(out.keyword, keyword, signal * 0.16)

            tag_rows = db.execute(
                f"""
                SELECT lower(pa.openalex_id) AS openalex_id,
                       lower(trim(t.name)) AS tag_name
                FROM publication_authors pa
                JOIN publication_tags pt ON pt.paper_id = pa.paper_id
                JOIN tags t ON t.id = pt.tag_id
                JOIN papers p ON p.id = pa.paper_id
                WHERE lower(pa.openalex_id) IN ({placeholders})
                  AND COALESCE(TRIM(t.name), '') <> ''
                  AND {standalone_paper_sql_for_db(db, 'p')}
                """,
                chunk,
            ).fetchall()
            for row in tag_rows:
                signal = author_signals.get(str(row["openalex_id"] or ""), 0.0)
                _add(out.tag, str(row["tag_name"] or ""), signal * 0.22)
    except sqlite3.OperationalError:
        return


def _project_author_coauthors(
    db: sqlite3.Connection,
    author_signals: dict[str, float],
    out: ProjectedPaperSignals,
) -> None:
    """Spill author signal to direct coauthors of followed / rejected authors.

    A followed author's frequent collaborators are weak preference
    candidates; a rejected author's collaborators are weak negatives.
    Per-paper damping by ``1 / sqrt(author_count)`` mirrors the seed
    paper-event projection so a 50-author consortium paper can't flood
    the graph. The overall weight is intentionally below the direct
    follow / reject signal — coauthorship is correlation, not the
    same statement.
    """
    seed_ids = [oid for oid, signal in author_signals.items() if oid and signal != 0.0]
    if not seed_ids:
        return
    try:
        for chunk in _chunks(seed_ids, 300):
            placeholders = ",".join("?" for _ in chunk)
            rows = db.execute(
                f"""
                SELECT
                    lower(seed.openalex_id) AS seed_id,
                    lower(other.openalex_id) AS coauthor_id,
                    lower(trim(other.display_name)) AS coauthor_name,
                    COUNT(*) OVER (PARTITION BY seed.paper_id) AS author_count
                FROM publication_authors seed
                JOIN publication_authors other
                  ON other.paper_id = seed.paper_id
                 AND lower(other.openalex_id) <> lower(seed.openalex_id)
                JOIN papers p ON p.id = seed.paper_id
                WHERE lower(seed.openalex_id) IN ({placeholders})
                  AND COALESCE(TRIM(other.openalex_id), '') <> ''
                  AND {standalone_paper_sql_for_db(db, 'p')}
                """,
                chunk,
            ).fetchall()
            for row in rows:
                signal = author_signals.get(str(row["seed_id"] or ""), 0.0)
                if signal == 0.0:
                    continue
                author_count = max(1, int(row["author_count"] or 1))
                contribution = signal * 0.20 / math.sqrt(author_count)
                coauthor_id = str(row["coauthor_id"] or "").strip()
                if coauthor_id:
                    _add(out.author, coauthor_id, contribution)
                coauthor_name = str(row["coauthor_name"] or "").strip()
                if coauthor_name:
                    _add(out.author_name, coauthor_name, contribution * 0.8)
    except sqlite3.OperationalError:
        return


def _project_author_institutions(
    db: sqlite3.Connection,
    author_signals: dict[str, float],
    out: ProjectedPaperSignals,
    *,
    max_institution_size: int = 400,
) -> None:
    """Spill author signal to other authors at the same institutions.

    A followed author's home institution is a weak prior — researchers
    at the same lab are slightly more likely to be relevant. Cap by
    institution size so a "Harvard" or "MIT" affiliation doesn't flood
    the graph. Mega-institutions above ``max_institution_size`` are
    skipped because the signal-to-noise is too low.
    """
    seed_ids = [oid for oid, signal in author_signals.items() if oid and signal != 0.0]
    if not seed_ids:
        return
    try:
        institutions: dict[str, float] = defaultdict(float)
        for chunk in _chunks(seed_ids, 300):
            placeholders = ",".join("?" for _ in chunk)
            seed_rows = db.execute(
                f"""
                SELECT
                    lower(pa.openalex_id) AS seed_id,
                    lower(trim(pa.institution)) AS institution
                FROM publication_authors pa
                JOIN papers p ON p.id = pa.paper_id
                WHERE lower(pa.openalex_id) IN ({placeholders})
                  AND COALESCE(TRIM(pa.institution), '') <> ''
                  AND {standalone_paper_sql_for_db(db, 'p')}
                """,
                chunk,
            ).fetchall()
            for row in seed_rows:
                signal = author_signals.get(str(row["seed_id"] or ""), 0.0)
                if signal == 0.0:
                    continue
                inst = str(row["institution"] or "").strip()
                if inst:
                    # Strongest seed signal wins per institution to
                    # avoid one repeat-affiliated author dominating the
                    # institution prior.
                    if abs(signal) > abs(institutions.get(inst, 0.0)):
                        institutions[inst] = signal

        if not institutions:
            return

        inst_keys = list(institutions.keys())
        for chunk in _chunks(inst_keys, 200):
            placeholders = ",".join("?" for _ in chunk)
            rows = db.execute(
                f"""
                SELECT
                    lower(trim(pa.institution)) AS institution,
                    lower(trim(pa.openalex_id)) AS openalex_id,
                    COUNT(*) OVER (PARTITION BY lower(trim(pa.institution))) AS inst_size
                FROM publication_authors pa
                JOIN papers p ON p.id = pa.paper_id
                WHERE lower(trim(pa.institution)) IN ({placeholders})
                  AND COALESCE(TRIM(pa.openalex_id), '') <> ''
                  AND {standalone_paper_sql_for_db(db, 'p')}
                """,
                chunk,
            ).fetchall()
            for row in rows:
                inst = str(row["institution"] or "").strip()
                if not inst:
                    continue
                inst_size = max(1, int(row["inst_size"] or 1))
                if inst_size > max_institution_size:
                    continue
                signal = institutions.get(inst, 0.0)
                if signal == 0.0:
                    continue
                # 0.06 weight × 1/sqrt(inst_size) damping. A 1-person
                # institution becomes a strong locality prior; a 100-
                # person one becomes a faint nudge.
                contribution = signal * 0.06 / math.sqrt(inst_size)
                coauthor_id = str(row["openalex_id"] or "").strip()
                if coauthor_id:
                    _add(out.author, coauthor_id, contribution)
    except sqlite3.OperationalError:
        return


def _coerce_value(raw_value: Any) -> Any:
    if isinstance(raw_value, (dict, list)):
        return raw_value
    if raw_value is None:
        return None
    if isinstance(raw_value, bytes):
        raw_value = raw_value.decode("utf-8", errors="replace")
    if isinstance(raw_value, str):
        text = raw_value.strip()
        if not text:
            return None
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            return text
    return raw_value


def _rating_to_signal(rating: float) -> float:
    if rating >= 5:
        return 1.0
    if rating >= 4:
        return 0.5
    if rating <= 2 and rating > 0:
        return -0.5
    return 0.0


def _action_to_signal(action: str) -> float:
    normalized = str(action or "").strip().lower()
    if normalized in _POSITIVE_ACTIONS:
        return 0.7
    if normalized in _NEGATIVE_ACTIONS:
        return -0.7
    return 0.0


def _float_or_none(value: Any) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _parse_keywords(raw: Any) -> list[str]:
    # Thin shim over the shared, single-source-of-truth parser
    # (alma.core.keywords.parse_keywords). Kept as a local name so the two call
    # sites read unchanged; the parsing logic itself is no longer duplicated here.
    return parse_keywords(raw)


def _add(target: dict[str, float], key: str, value: float) -> None:
    normalized = str(key or "").strip().lower()
    if normalized and value != 0.0:
        target[normalized] = target.get(normalized, 0.0) + value


def _squash_map(values: dict[str, float], *, saturation: float) -> dict[str, float]:
    if not values:
        return {}
    return {key: math.tanh(value / saturation) for key, value in values.items()}


def _chunks(values: list[str], size: int) -> Iterable[list[str]]:
    for idx in range(0, len(values), size):
        yield values[idx : idx + size]
