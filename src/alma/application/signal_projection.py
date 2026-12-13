"""Project paper feedback into reusable discovery signals.

Paper actions are the most concrete preference events we have. This
module turns them into a small graph of related signals so one liked,
disliked, or removed paper can influence papers, authors, topics, venues,
semantic neighbors, keywords, and tags through the same calibrated value.
"""

from __future__ import annotations

import math
import sqlite3
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, field
from dataclasses import replace as replace_fields
from datetime import datetime
from typing import Any

from alma.application.paper_actions import LISTED_READING_STATUSES
from alma.core.keywords import coerce_stored_value, parse_keywords
from alma.core.scoring_math import age_decay
from alma.core.scoring_math import clamp as _clamp
from alma.core.scoring_math import days_since as _days_since
from alma.core.sql_helpers import (
    IN_ID_LIST,
    author_feedback_fingerprint,
    cached_taste_value,
    id_list,
    is_missing_table,
    not_rejected_sql,
    standalone_paper_sql_for_db,
)
from alma.core.time import utcnow_aware
from alma.core.topics import DEFAULT_TOPIC_SCORE, topic_relevance
from alma.core.utils import float_or_none
from alma.services.feedback_substrate import READING_STATUS_EVENT, SKIP_EVENT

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


@dataclass(frozen=True)
class VerdictSource:
    """A paper's current verdict and the statement that won it.

    ``kind`` names the resolver step that stated it: ``event`` (a feedback
    event), ``rating`` (the stored stars), ``legacy`` (a recommendation row's
    action), ``save`` (membership alone), ``reading_list`` (a recorded
    reading-list add) or ``skip`` (a Discovery card seen and left). The
    provenance fields name the
    winning record when it carries them: the event's or row's id and time, and
    the Discovery card it was given on (lens, branch, recommendation). A
    verdict given outside Discovery, or one from a rating or membership, has
    none.
    """

    value: float
    kind: str
    event_id: str | None = None
    created_at: str | None = None
    lens_id: str | None = None
    branch_id: str | None = None
    recommendation_id: str | None = None


def _event_source(
    value: float, kind: str, event_id: Any, created_at: Any, context: Any
) -> VerdictSource:
    """A source from a feedback event row, with the card its context names."""
    card = coerce_stored_value(context)
    card = card if isinstance(card, dict) else {}

    def text(key: str) -> str | None:
        return str(card.get(key) or "").strip() or None

    return VerdictSource(
        value=value,
        kind=kind,
        event_id=str(event_id) if event_id is not None else None,
        created_at=str(created_at) if created_at is not None else None,
        lens_id=text("lens_id"),
        branch_id=text("branch_id"),
        recommendation_id=text("recommendation_id"),
    )


def normalize_feedback_event_value(event_type: str, raw_value: Any = None) -> float:
    """Return a signed preference value in [-1, 1] for one feedback event."""

    event = str(event_type or "").strip().lower()
    value = coerce_stored_value(raw_value)

    if isinstance(value, dict):
        action = str(value.get("action") or "").strip().lower()
        # D6: visibility is not preference. Check this before legacy
        # `signal_value=-1` payloads so historical dismiss events stop
        # affecting ranking and map terrain too.
        if action in _VISIBILITY_ACTIONS:
            return 0.0

        signal_value = float_or_none(value.get("signal_value"))
        if signal_value is not None and signal_value != 0:
            # `record_paper_feedback` stores -1, 0, +1, +2. Divide by 2
            # so a 5-star paper is the strongest positive and 4-star is
            # a moderate positive.
            return _clamp(signal_value / 2.0, -1.0, 1.0)

        rating = float_or_none(value.get("rating"))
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
    value = coerce_stored_value(raw_value)
    return isinstance(value, dict) and str(value.get("action") or "").strip().lower() == "rate"


def _is_save_event(raw_value: Any) -> bool:
    value = coerce_stored_value(raw_value)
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
    except sqlite3.OperationalError as exc:
        # Only a store without the events table reads as "no saves yet".
        if not is_missing_table(exc):
            raise
        return {}
    return {str(row[0]): int(row[1]) for row in rows}


def load_paper_verdicts(
    db: sqlite3.Connection,
    *,
    paper_ids: list[str] | None = None,
    half_life_days: float = _EVENT_HALF_LIFE_DAYS,
    max_age_days: float = _EVENT_MAX_AGE_DAYS,
) -> dict[str, float]:
    """One current verdict per paper: the values of :func:`load_paper_verdict_sources`."""
    sources = load_paper_verdict_sources(
        db, paper_ids=paper_ids, half_life_days=half_life_days, max_age_days=max_age_days
    )
    return {paper_id: source.value for paper_id, source in sources.items()}


def load_paper_verdict_sources(
    db: sqlite3.Connection,
    *,
    paper_ids: list[str] | None = None,
    half_life_days: float = _EVENT_HALF_LIFE_DAYS,
    max_age_days: float = _EVENT_MAX_AGE_DAYS,
) -> dict[str, VerdictSource]:
    """One current verdict per paper, from the first source that states one.

    The single owner of "how does the user feel about this paper". Six
    sources are read in order and the first that states a verdict wins; a later
    source is never added, because one action is often stored in all three
    places (a Love writes an event, sets 5 stars and, from Discovery, may leave
    a recommendation row) and summing them counted it two or three times.

    1. Feedback events (:func:`_event_verdicts`), newest first.
    2. Else the stored rating (:func:`_rating_verdicts`), with no time decay.
    3. Else a legacy ``recommendations.user_action`` (:func:`_legacy_verdicts`).
    4. Else membership alone (:func:`_save_verdicts`): :data:`SAVE_VERDICT`.
    5. Else a recorded reading-list add (:func:`_reading_list_verdicts`):
       :data:`READING_LIST_VERDICT`.
    6. Else the newest skip (a Discovery card seen and left with no action
       when its deck was replaced): :data:`SKIP_VERDICT`, time-decayed.

    Parameters
    ----------
    db : sqlite3.Connection
        The database to read.
    paper_ids : list of str, optional
        Scope the read to these papers; every step applies the same rule, so
        the result equals the full read restricted to these ids. Without it the
        read covers every paper, so an old verdict outlives a busy log.
    half_life_days : float
        Half-life of the time decay applied to event and legacy verdicts.
    max_age_days : float
        Age past which an event or legacy verdict has expired.

    Returns
    -------
    dict of str to VerdictSource
        The signed verdict in [-1, 1] of every paper that has one, with the
        step and the record that won it, so a reader can tell which Discovery
        card (if any) supplied the winning statement. An undone event is
        deleted, so the winner is then whatever stood before it.
    """
    now = utcnow_aware()
    verdicts, settled, saved, listed, skipped = _event_verdicts(
        db, paper_ids, now=now, half_life_days=half_life_days, max_age_days=max_age_days
    )
    rated = _rating_verdicts(db, paper_ids, skip=settled)
    verdicts.update(rated)
    settled |= set(rated)
    verdicts.update(
        _legacy_verdicts(
            db,
            paper_ids,
            skip=settled,
            now=now,
            half_life_days=half_life_days,
            max_age_days=max_age_days,
        )
    )
    verdicts.update(_save_verdicts(db, paper_ids, saved=saved, skip=settled | set(verdicts)))
    verdicts.update(_reading_list_verdicts(db, listed=listed, skip=settled | set(verdicts)))
    # Step 6: a skip is negative, so a hidden or removed paper keeps it (D3 bars
    # only positives); every earlier step wins over it.
    verdicts.update({pid: source for pid, source in skipped.items() if pid not in verdicts})
    return verdicts


def _scoped_rows(
    db: sqlite3.Connection, query: str, id_column: str, paper_ids: list[str] | None
) -> list[Any]:
    """Run ``query`` over every paper, or over ``paper_ids`` only.

    ``query`` carries a ``{scope}`` slot that receives an ``AND id_column IN
    (...)`` clause for a scoped read and nothing for a full one. A database
    that lacks one of the tables reads as no rows; any other failure (a locked
    or busy database, a malformed query) raises, so a refresh fails loudly
    instead of ranking as if the user had no opinions.
    """
    try:
        if paper_ids is None:
            return db.execute(query.format(scope="")).fetchall()
        scope = f" AND {id_column} {IN_ID_LIST}"
        return db.execute(query.format(scope=scope), (id_list(paper_ids),)).fetchall()
    except sqlite3.OperationalError as exc:
        if is_missing_table(exc):
            return []
        raise


def _event_verdicts(
    db: sqlite3.Connection,
    paper_ids: list[str] | None,
    *,
    now: datetime,
    half_life_days: float,
    max_age_days: float,
) -> tuple[
    dict[str, VerdictSource],
    set[str],
    dict[str, VerdictSource],
    dict[str, VerdictSource],
    dict[str, VerdictSource],
]:
    """Step 1: the newest feedback event that states a verdict, time-decayed.

    Rows are read newest first, so a repeated Like is one label and a changed
    mind replaces the old opinion (D92-17, D92-21). An event with no valence
    (Dismiss, a link click) is skipped, so it neither counts nor hides an
    earlier verdict. So is a Save at 3 stars: saving is a membership decision
    (D6), and Feed records 3 even when the paper keeps its 5. An explicit rating
    of 3 or 0 stars is different: the user said this paper has no opinion now,
    so it is the newest statement and gives no verdict. A Save does end a
    negative verdict older than it: Dislike then Save means the paper stands,
    with no verdict. It leaves a positive verdict alone. A verdict past
    ``max_age_days`` still stands as the newest, it has simply expired. A
    reading-list change has no valence either; the newest one of each paper is
    kept for step 5. So does a skip: the newest one of each paper, decayed
    like an event and expired past ``max_age_days``, is kept for step 6, so
    repeated skips are one verdict, not a sum.

    Returns
    -------
    tuple of (dict of str to VerdictSource, set of str, dict of str to VerdictSource, \
dict of str to VerdictSource, dict of str to VerdictSource)
        The verdicts; every paper whose events settled the question (a
        verdict, a neutral rating, a negative ended by a Save, or an expired
        verdict), for which no later source may speak; every unsettled paper
        with a Save event, with its newest Save, whose membership step 4
        reads; and every unsettled paper whose newest reading-list change put
        it on the list, with that change, which step 5 reads; and every
        unsettled paper whose newest skip has not expired, with that skip
        at its decayed value, which step 6 reads.
    """
    rows = _scoped_rows(
        db,
        """
        SELECT entity_id, event_type, value, created_at, id, context_json
        FROM feedback_events
        WHERE entity_type IN ('publication', 'paper'){scope}
        ORDER BY created_at DESC, rowid DESC
        """,
        "entity_id",
        paper_ids,
    )
    verdicts: dict[str, VerdictSource] = {}
    settled: set[str] = set()
    saved_since: dict[str, VerdictSource] = {}
    # Each paper's newest reading-list change: on the list, or None when it left it.
    listed: dict[str, VerdictSource | None] = {}
    # Each paper's newest skip, or None when that skip has expired.
    skipped: dict[str, VerdictSource | None] = {}
    for row in rows:
        paper_id = str(row[0] or "").strip()
        if not paper_id or paper_id in settled:
            continue
        signal = normalize_feedback_event_value(row[1], row[2])
        # A no-valence event is skipped; a Save among them still ends an older negative.
        if signal == 0.0 and not _is_rating_event(row[2]):
            if _is_save_event(row[2]) and paper_id not in saved_since:
                saved_since[paper_id] = _event_source(SAVE_VERDICT, "save", row[4], row[3], row[5])
            if row[1] == READING_STATUS_EVENT and paper_id not in listed:
                state = (coerce_stored_value(row[2]) or {}).get("reading_status")
                listed[paper_id] = (
                    _event_source(READING_LIST_VERDICT, "reading_list", row[4], row[3], row[5])
                    if state in LISTED_READING_STATUSES
                    else None
                )
            if row[1] == SKIP_EVENT and paper_id not in skipped:
                skipped[paper_id] = _aged_source(
                    SKIP_VERDICT, "skip", row, now, half_life_days, max_age_days
                )
            continue
        settled.add(paper_id)
        if signal == 0.0 or (signal < 0.0 and paper_id in saved_since):
            continue
        source = _aged_source(signal, "event", row, now, half_life_days, max_age_days)
        if source is not None:
            verdicts[paper_id] = source
    return (
        verdicts,
        settled,
        {pid: save for pid, save in saved_since.items() if pid not in settled},
        {pid: add for pid, add in listed.items() if add is not None and pid not in settled},
        {pid: skip for pid, skip in skipped.items() if skip is not None and pid not in settled},
    )


def _aged_source(
    signal: float,
    kind: str,
    row: Any,
    now: datetime,
    half_life_days: float,
    max_age_days: float,
) -> VerdictSource | None:
    """An event row's verdict at its age, or None once past ``max_age_days``.

    ``row`` is a step-1 row (``entity_id, event_type, value, created_at, id,
    context_json``); the one age discount applies to every dated verdict.
    """
    age_days = _days_since(row[3], now)
    if age_days is not None and age_days > max_age_days:
        return None
    value = signal * age_decay(age_days, half_life_days=half_life_days)
    return _event_source(value, kind, row[4], row[3], row[5])


def _rating_verdicts(
    db: sqlite3.Connection, paper_ids: list[str] | None, *, skip: set[str]
) -> dict[str, VerdictSource]:
    """Step 2: the stored star rating of every paper no event settled.

    A rating is a standing statement (a 5-star paper is still a 5-star paper
    today), so it is not decayed: 5 stars give 1.0, 4 give 0.5, 1-2 give -0.5,
    and 3 or 0 state nothing. A paper you hid or removed teaches nothing
    positive (D3), so its rating gives no positive verdict.
    """
    rows = _scoped_rows(
        db,
        f"""
        SELECT p.id, p.rating, {not_rejected_sql('p')} AS kept
        FROM papers p
        WHERE COALESCE(p.rating, 0) > 0{{scope}}
        """,
        "p.id",
        paper_ids,
    )
    verdicts: dict[str, VerdictSource] = {}
    for paper_id, rating, kept in rows:
        paper_id = str(paper_id)
        if paper_id in skip:
            continue
        signal = _rating_to_signal(float(rating))
        if signal < 0.0 or (signal > 0.0 and kept):
            verdicts[paper_id] = VerdictSource(value=signal, kind="rating")
    return verdicts


def _legacy_verdicts(
    db: sqlite3.Connection,
    paper_ids: list[str] | None,
    *,
    skip: set[str],
    now: datetime,
    half_life_days: float,
    max_age_days: float,
) -> dict[str, VerdictSource]:
    """Step 3: the newest legacy recommendation action of a paper nothing else judged.

    Recommendation feedback from before feedback events lives in
    ``recommendations.user_action``, stamped by ``action_at``, so it decays like
    an event. A paper's newest action that states a valence is its verdict
    (several lenses may hold a row for one paper; they are one opinion, not a
    sum), and one past ``max_age_days`` has expired. A paper you have since hid
    or removed is skipped: its rejection stands (D3), and an old save must not
    soften it.
    """
    rows = _scoped_rows(
        db,
        f"""
        SELECT r.paper_id, r.user_action, r.action_at, r.id, r.lens_id, r.branch_id
        FROM recommendations r
        JOIN papers p ON p.id = r.paper_id
        WHERE COALESCE(TRIM(r.user_action), '') <> ''
          AND {not_rejected_sql('p')}{{scope}}
        ORDER BY r.action_at DESC
        """,
        "r.paper_id",
        paper_ids,
    )
    verdicts: dict[str, VerdictSource] = {}
    judged = set(skip)
    for paper_id, action, action_at, rec_id, lens_id, branch_id in rows:
        paper_id = str(paper_id)
        signal = _action_to_signal(action)
        if paper_id in judged or signal == 0.0:
            continue
        judged.add(paper_id)
        age_days = _days_since(action_at, now)
        if age_days is not None and age_days > max_age_days:
            continue
        # The row is the card itself: its lens and branch are where it was shown.
        verdicts[paper_id] = VerdictSource(
            value=signal * age_decay(age_days, half_life_days=half_life_days),
            kind="legacy",
            event_id=str(rec_id),
            created_at=str(action_at) if action_at is not None else None,
            lens_id=str(lens_id or "").strip() or None,
            branch_id=str(branch_id or "").strip() or None,
            recommendation_id=str(rec_id),
        )
    return verdicts


def _save_verdicts(
    db: sqlite3.Connection,
    paper_ids: list[str] | None,
    *,
    saved: dict[str, VerdictSource],
    skip: set[str],
) -> dict[str, VerdictSource]:
    """Step 4: :data:`SAVE_VERDICT` for a paper whose only statement is membership.

    That is a paper with a Save event and nothing that states an opinion, or a
    Library paper at the 3 stars a plain Save stamps. Every earlier step wins
    over it, and a paper you hid or removed teaches nothing positive (D3). The
    source is the paper's newest Save event when it has one.
    """
    # A Library paper at 3 stars is in the Library, so it is not rejected.
    members = _scoped_rows(
        db,
        "SELECT p.id FROM papers p WHERE p.status = 'library' AND COALESCE(p.rating, 0) = 3{scope}",
        "p.id",
        paper_ids,
    )
    # The Save events were already read within the scope; only rejection is checked.
    savers = _scoped_rows(
        db,
        f"SELECT p.id FROM papers p WHERE {not_rejected_sql('p')}{{scope}}",
        "p.id",
        sorted(saved),
    )
    return {
        str(row[0]): saved.get(str(row[0])) or VerdictSource(value=SAVE_VERDICT, kind="save")
        for row in (*members, *savers)
        if str(row[0]) not in skip
    }


def _reading_list_verdicts(
    db: sqlite3.Connection, *, listed: dict[str, VerdictSource], skip: set[str]
) -> dict[str, VerdictSource]:
    """Step 5: :data:`READING_LIST_VERDICT` for a paper put on the reading list.

    Only a paper whose newest recorded reading-list change put it on the list
    ('reading' or 'done'); the column alone, without an event, states nothing.
    Every earlier step wins over it, and a paper you hid
    or removed teaches nothing positive (D3). The source is that change.
    """
    # The events were already read within the scope; only rejection is checked.
    kept = _scoped_rows(
        db,
        f"SELECT p.id FROM papers p WHERE {not_rejected_sql('p')}{{scope}}",
        "p.id",
        sorted(listed),
    )
    return {str(row[0]): listed[str(row[0])] for row in kept if str(row[0]) not in skip}


def compute_paper_signal_map(
    db: sqlite3.Connection,
    *,
    half_life_days: float = _EVENT_HALF_LIFE_DAYS,
    max_age_days: float = _EVENT_MAX_AGE_DAYS,
) -> dict[str, float]:
    """Each standalone paper's current verdict (:func:`load_paper_verdicts`).

    Both the discovery signal fan-out (:func:`load_projected_paper_signals`),
    the feedback centroid, the negative taste documents and the Insights
    outcome projection (:mod:`alma.application.recommendation_outcomes`)
    consume THIS map, so "positive"/"negative" means the same thing everywhere.

    Preference belongs to first-class papers only. A subordinate row (a dedup
    twin whose feedback was migrated to its canonical paper on merge, or a
    part-of component that is never a paper to prefer) contributes nothing,
    whichever source its verdict came from.

    Parameters
    ----------
    db : sqlite3.Connection
        The database to read.
    half_life_days : float
        Half-life of the time decay of event and legacy verdicts.
    max_age_days : float
        Age past which an event or legacy verdict has expired.

    Returns
    -------
    dict of str to float
        The signed verdict in [-1, 1] of every standalone paper that has one.
    """
    sources = compute_paper_verdict_sources(
        db, half_life_days=half_life_days, max_age_days=max_age_days
    )
    return {paper_id: source.value for paper_id, source in sources.items()}


def compute_paper_verdict_sources(
    db: sqlite3.Connection,
    *,
    half_life_days: float = _EVENT_HALF_LIFE_DAYS,
    max_age_days: float = _EVENT_MAX_AGE_DAYS,
) -> dict[str, VerdictSource]:
    """Each standalone paper's current verdict with the statement that won it.

    :func:`compute_paper_signal_map` with :func:`load_paper_verdict_sources`'
    provenance: a Discovery branch reads it to learn only from the verdicts
    whose winning statement was given on its own cards (D26).

    One read per taste state: the result is cached through
    ``cached_taste_value``, so every reader in one refresh (the Library lens's
    preference inputs, the lens profile's feedback, the branch tastes and the
    signal map) shares one resolver run instead of repeating its full-table
    reads.

    Parameters
    ----------
    db : sqlite3.Connection
        The database to read.
    half_life_days : float
        Half-life of the time decay of event and legacy verdicts.
    max_age_days : float
        Age past which an event or legacy verdict has expired.

    Returns
    -------
    dict of str to VerdictSource
        Every standalone paper's verdict and its source (a copy; the cached
        value is shared).
    """
    sources = cached_taste_value(
        db,
        "paper_verdict_sources",
        _build_standalone_verdict_sources,
        key=(half_life_days, max_age_days),
    )
    return dict(sources)


def _build_standalone_verdict_sources(
    db: sqlite3.Connection, half_life_days: float, max_age_days: float
) -> dict[str, VerdictSource]:
    """Resolve every paper's verdict and keep the standalone papers' (D15)."""
    sources = load_paper_verdict_sources(
        db, half_life_days=half_life_days, max_age_days=max_age_days
    )
    if not sources:
        return sources
    standalone_ids = {
        str(row[0])
        for row in _scoped_rows(
            db,
            f"SELECT p.id FROM papers p WHERE {standalone_paper_sql_for_db(db, 'p')}{{scope}}",
            "p.id",
            list(sources),
        )
    }
    return {paper_id: source for paper_id, source in sources.items() if paper_id in standalone_ids}


def load_projected_paper_signals(
    db: sqlite3.Connection,
    *,
    half_life_days: float = _EVENT_HALF_LIFE_DAYS,
    max_age_days: float = _EVENT_MAX_AGE_DAYS,
    author_only: bool = False,
) -> ProjectedPaperSignals:
    """Load paper feedback and project it onto adjacent ranking signals.

    Each paper enters with its one current verdict
    (:func:`compute_paper_signal_map`: its events, else its rating, else a
    legacy recommendation action). The downstream per-paper projections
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


def cached_projected_paper_signals(db: sqlite3.Connection) -> ProjectedPaperSignals:
    """The full projection, built once per taste state and shared.

    Every preference profile (search, feed scoring, lens refresh) and the
    author signal read the same projection; each used to rebuild it per call
    (task 100). It follows ``core.sql_helpers.cached_taste_value`` (a value
    built before is served at once and rebuilt in the background).
    Callers must treat the result as read-only.
    """
    return cached_taste_value(db, "projected_paper_signals", _build_full_projection)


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
    paper_events = compute_paper_signal_map(db)
    return _project_feedback_profile(db, paper_events, author_feedback=_cached_author_feedback(db)), paper_events


def _cached_author_feedback(db: sqlite3.Connection) -> ProjectedPaperSignals:
    """The follow and author-judgment contributions, shared by every projection."""
    return cached_taste_value(
        db,
        "author_feedback_projection",
        _load_author_feedback_projection,
        taste_stamp=author_feedback_fingerprint,
    )


def project_verdicts(db: sqlite3.Connection, verdicts: dict[str, float]) -> ProjectedPaperSignals:
    """Project the given paper verdicts, and only those, onto every ranking dimension.

    The global projection (:func:`cached_projected_paper_signals`) projects every
    verdict in the database. A Discovery branch learns only from the verdicts
    attributed to it (D26), so it projects its own map through the same steps:
    the papers' authors, topics, venues, keywords and tags, then their semantic
    and citation neighbours. Explicit statements about authors (follows and
    author judgments) are not paper verdicts and are added as in the global
    projection.

    Parameters
    ----------
    db : sqlite3.Connection
        The database to read.
    verdicts : dict of str to float
        Paper id to its current verdict (:func:`compute_paper_signal_map`).

    Returns
    -------
    ProjectedPaperSignals
        The projection of ``verdicts``.
    """
    profile = _project_feedback_profile(db, verdicts, author_feedback=_cached_author_feedback(db))
    return _with_paper_neighbors(db, verdicts, profile)


def _load_author_feedback_projection(db: sqlite3.Connection) -> ProjectedPaperSignals:
    """Unscaled follow and author-judgment contributions, independent of paper actions."""
    out = ProjectedPaperSignals()
    _project_author_feedback(db, out)
    return out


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
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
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
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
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
                for keyword in parse_keywords(row["keywords"]):
                    _add(out.keyword, keyword, signal * 0.45)
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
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
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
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
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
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
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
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
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise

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
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
        rows = []

    now = utcnow_aware()
    for row in rows:
        oid = str(row["openalex_id"] or "").strip()
        if not oid:
            continue
        signal = float_or_none(row["signal_value"])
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
                for keyword in parse_keywords(row["keywords"]):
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
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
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
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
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
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
        return


#: The verdict of a paper whose only statement is membership (a Save, or a
#: Library paper at the 3 stars a plain Save stamps): below 4 stars' 0.5,
#: above nothing.
SAVE_VERDICT = 0.25
#: The verdict of a paper whose only statement is a recorded reading-list add
#: ('reading' or 'done'): the Save rung until it is measured (ledger 117 item 13).
READING_LIST_VERDICT = 0.25
#: The verdict of a paper whose only statement is a skip: a card seen and left
#: with no action (a Discovery deck replaced, or the next Feed visit). A tenth
#: of a Dislike and the lowest rung.
SKIP_VERDICT = -0.05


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
