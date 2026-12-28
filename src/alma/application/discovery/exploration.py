"""Deck composition: the ranked cards above the relevance floor, diversified by MMR.

A card measured as far from the lens's seeds is never shown (`SEMANTIC_FLOOR`).
The rest is picked by MMR under the safety caps; every active branch then keeps
its floor cards and one card in the first screen. No step is random.
"""

from __future__ import annotations

import math
import re
from collections import Counter
from collections.abc import Callable, Sequence
from typing import Any, NamedTuple

import numpy as np

from alma.core.scoring_math import clamp

from .retrieval._common import (
    _candidate_author_keys,
    _candidate_topic_keys,
    _candidate_venue_key,
    is_new_paper,
)

#: Bump when the composition or the relevance floor changes.
#: v4: the deck is the ranked cards above the relevance floor, no reserved slots.
#: v5: papers in their first year take at most `NEW_CARDS_SHARE` of it.
POLICY_VERSION = "ranked-floor-v5"
#: What every ranked candidate's `_selection` records, shown or not, in this
#: order (`observations.ranking_candidate_rows` logs exactly these).
SELECTION_LOG_FIELDS = (
    "allocation",
    "draw_rule",
    "stratum_size",
    "requested_slots",
    "filled_slots",
    "assigned_position",
    "final_position",
    "inclusion_probability",
    "position_probability",
)
#: The absolute relevance floor, a calibrated semantic closeness (corpus
#: percentile): a card measured below it is too far and never shown. Closer to
#: the lens's seeds than the median corpus paper.
SEMANTIC_FLOOR = 0.50
#: The semantic atom the floor reads, calibrated through its corpus table.
_SEMANTIC_ATOM = "semantic_similarity_nearest_raw"
#: Cards every active branch keeps in a deck. Two, not one: a single card is one
#: coin toss for a whole branch, and its verdict cannot start that branch's own
#: learning (D26). More would hand the ranked deck to branches the ranker doubts:
#: at ten branches two slots already reserve at most 20 of 46 ranked places.
BRANCH_FLOOR_SLOTS = 2
#: The most of a deck that papers in their first year may take.
NEW_CARDS_SHARE = 0.34
#: Cards the Discovery page shows before Show all: `DEFAULT_VISIBLE_RECS` in
#: `DiscoveryPage.tsx`, and a contract test pins the two together.
FIRST_SCREEN_CARDS = 20


def semantic_closeness(candidate: dict) -> float | None:
    """The card's calibrated closeness to the lens's seeds, or None when unknown.

    The reading the Semantic family already takes, closeness to the nearest
    saved papers: the card's percentile in this install's corpus, a fixed
    function of the cosine, so it does not depend on the candidate pool. A
    reading that cannot be trusted is unknown, never zero.
    """
    explanation = (candidate.get("score_breakdown") or {}).get("explanation") or {}
    semantic = next(
        (family for family in explanation.get("families") or [] if family.get("key") == "semantic"),
        {},
    )
    closeness = next(
        (
            float(atom.get("value") or 0.0)
            for atom in semantic.get("atoms") or []
            if atom.get("key") == _SEMANTIC_ATOM and atom.get("available")
        ),
        None,
    )
    if closeness is None:
        return None
    # A paper with neither abstract nor TLDR can only have a title vector, and a
    # title does not carry what the paper is about (D23).
    if not str(candidate.get("abstract") or candidate.get("tldr") or "").strip():
        return None
    # A reading counts only when the install's corpus table mapped it to a
    # percentile; a raw cosine has no absolute scale.
    tables = (
        ((candidate.get("exposure_features") or {}).get("ranking_weights") or {}).get("calibration")
        or {}
    ).get("cdf") or {}
    return closeness if tables.get(_SEMANTIC_ATOM) else None


def below_relevance_floor(candidate: dict) -> bool:
    """Whether the card was measured below `SEMANTIC_FLOOR`; an unknown card is not."""
    closeness = semantic_closeness(candidate)
    return closeness is not None and closeness < SEMANTIC_FLOOR


def _tokens(candidate: dict) -> set[str]:
    text = " ".join(
        [
            str(candidate.get("title") or ""),
            str(candidate.get("authors") or ""),
            str(candidate.get("journal") or ""),
            " ".join(
                (
                    str(topic.get("term") or topic.get("name") or "")
                    if isinstance(topic, dict)
                    else str(topic or "")
                )
                for topic in candidate.get("topics") or []
            ),
        ]
    ).lower()
    return {token for token in re.findall(r"[a-z0-9]{3,}", text)}


class _Embedding(NamedTuple):
    """A ranking vector and its length."""

    vector: np.ndarray
    norm: float


def _sum_in_order(values: np.ndarray) -> float:
    """The sum from left to right. numpy's own order changes the last bit, and that
    bit decides between two cards that tie."""
    return float(np.add.accumulate(values)[-1])


def _embedding(card: dict) -> _Embedding | None:
    """The card's ranking vector and its length; None without a usable one."""
    try:
        vector = np.asarray(card.get("_ranking_embedding"), dtype=float)
    except (TypeError, ValueError):
        return None
    if vector.ndim != 1 or not vector.size:
        return None
    norm = math.sqrt(_sum_in_order(vector * vector))
    return _Embedding(vector, norm) if norm > 0.0 else None


def _semantic_similarity(
    left: dict, right: dict, embedding: Callable[[dict], _Embedding | None] = _embedding
) -> float | None:
    left_model = str(left.get("_ranking_embedding_model") or "").strip()
    right_model = str(right.get("_ranking_embedding_model") or "").strip()
    if not left_model or left_model != right_model:
        return None
    a, b = embedding(left), embedding(right)
    if a is None or b is None or a.vector.shape != b.vector.shape:
        return None
    return clamp(_sum_in_order(a.vector * b.vector) / (a.norm * b.norm), 0.0, 1.0)


class _Closeness(NamedTuple):
    """How close two cards are, and whether their vectors said so."""

    value: float
    by_vector: bool


def _similarity(
    left: dict, right: dict, embedding: Callable[[dict], _Embedding | None] = _embedding
) -> _Closeness:
    """Cosine of the two vectors, else the overlap of the words of both titles and topics."""
    semantic = _semantic_similarity(left, right, embedding)
    if semantic is not None:
        return _Closeness(semantic, by_vector=True)
    a, b = _tokens(left), _tokens(right)
    return _Closeness(len(a & b) / len(a | b) if a and b else 0.0, by_vector=False)


def _remembered_similarity() -> Callable[[dict, dict], _Closeness]:
    """`_similarity` that computes each pair, and each card's vector, once: MMR asks on every pick."""
    known: dict[tuple[int, int], _Closeness] = {}
    embeddings: dict[int, _Embedding | None] = {}

    def embedding(card: dict) -> _Embedding | None:
        if id(card) not in embeddings:
            embeddings[id(card)] = _embedding(card)
        return embeddings[id(card)]

    def similarity(left: dict, right: dict) -> _Closeness:
        key = (id(left), id(right))
        if key not in known:
            known[key] = _similarity(left, right, embedding)
        return known[key]

    return similarity


def _safety_caps(target: int) -> dict[str, int]:
    """The most cards one author, venue or topic, and new papers together, may take."""
    return {
        "author": max(3, int(math.ceil(target * 0.16))),
        "venue": max(4, int(math.ceil(target * 0.22))),
        "topic": max(5, int(math.ceil(target * 0.30))),
        "new": int(math.ceil(target * NEW_CARDS_SHARE)),
    }


def _would_exceed_caps(
    candidate: dict,
    *,
    authors: Counter[str],
    venues: Counter[str],
    topics: Counter[str],
    caps: dict[str, int],
) -> bool:
    if any(authors[key] >= caps["author"] for key in _candidate_author_keys(candidate)):
        return True
    venue = _candidate_venue_key(candidate)
    if venue and venues[venue] >= caps["venue"]:
        return True
    return any(topics[key] >= caps["topic"] for key in _candidate_topic_keys(candidate)[:3])


def _add_to_counts(
    candidate: dict,
    *,
    authors: Counter[str],
    venues: Counter[str],
    topics: Counter[str],
) -> None:
    authors.update(_candidate_author_keys(candidate))
    venue = _candidate_venue_key(candidate)
    if venue:
        venues[venue] += 1
    topics.update(_candidate_topic_keys(candidate)[:3])


def _mmr(
    candidates: list[dict],
    count: int,
    *,
    caps: dict[str, int],
    fixed: Sequence[dict] = (),
    similarity: Callable[[dict, dict], _Closeness] = _similarity,
    diversity: float = 0.24,
) -> tuple[list[dict], Counter[str], Counter[str], Counter[str]]:
    """Greedy diversified pick. `fixed` cards are already in: they count against
    the caps and repel similar picks, and they are not returned.

    Each pick takes the open card with the best ``(1 - diversity) * score / max
    score - diversity * nearest``, where ``nearest`` is its highest similarity to
    a card already in (0 before any); ties go to the higher score, then the
    higher ``candidate_key``, then the earlier card. ``nearest`` is kept per card
    and raised by each new card, so every pair is compared once. A card the
    author, venue or topic cap shuts out stays out: the counts only grow. New
    papers over their cap wait: they come back when no older card is left to
    pick, so a deck is never short while cards remain.
    """
    fixed_ids = {id(card) for card in fixed}
    remaining = [item for item in candidates if id(item) not in fixed_ids]
    selected: list[dict] = []
    authors: Counter[str] = Counter()
    venues: Counter[str] = Counter()
    topics: Counter[str] = Counter()
    for card in fixed:
        _add_to_counts(card, authors=authors, venues=venues, topics=topics)
    is_new = np.array([is_new_paper(item) for item in remaining], dtype=bool)
    new_cards = sum(is_new_paper(card) for card in fixed)
    score_list = [float(item.get("score") or 0.0) for item in remaining]
    max_score = max(score_list, default=1.0) or 1.0
    scores = np.array(score_list, dtype=float)
    keys = [str(item.get("candidate_key") or "") for item in remaining]
    relevance = (1.0 - diversity) * scores / max_score
    # Highest similarity of each card to the cards already in; open = still pickable.
    nearest = np.zeros(len(remaining))
    has_prior = False
    open_ = np.ones(len(remaining), dtype=bool)

    def repel(card: dict) -> None:
        """Raise each open card's `nearest` by its similarity to ``card``.

        Word overlap runs near 0.1 where cosines run near 0.9, so a card without
        a vector would pass for the most different one. Unknown is no bonus: it
        counts as at least as close as the others are on average.
        """
        nonlocal has_prior
        index = np.flatnonzero(open_)
        pairs = [similarity(remaining[i], card) for i in index]
        values = np.array([pair.value for pair in pairs], dtype=float)
        by_vector = np.array([pair.by_vector for pair in pairs], dtype=bool)
        if by_vector.any():
            values[~by_vector] = np.maximum(values[~by_vector], values[by_vector].mean())
        nearest[index] = np.maximum(nearest[index], values) if has_prior else values
        has_prior = True

    for card in fixed:
        repel(card)
    while open_.any() and len(selected) < count:
        # The caps can only shut a card out: skip cards already shut.
        for i in np.flatnonzero(open_):
            if _would_exceed_caps(
                remaining[i],
                authors=authors,
                venues=venues,
                topics=topics,
                caps=caps,
            ):
                open_[i] = False
        within = open_ & ~is_new if new_cards >= caps["new"] else open_
        index = np.flatnonzero(within if within.any() else open_)
        if not len(index):
            break
        # Best objective, then best score, then highest key; the first such card wins.
        objective = relevance[index] - diversity * nearest[index]
        index = index[objective == objective.max()]
        index = index[scores[index] == scores[index].max()]
        top_key = max(keys[i] for i in index)
        pick = next(i for i in index if keys[i] == top_key)
        open_[pick] = False
        choice = remaining[pick]
        selected.append(choice)
        _add_to_counts(choice, authors=authors, venues=venues, topics=topics)
        new_cards += int(is_new[pick])
        if len(selected) < count:
            repel(choice)
    return selected, authors, venues, topics


def _floor_deficit(
    pool: list[dict],
    deck: list[dict],
    branch_ids: Sequence[str],
    *,
    room: int,
) -> list[dict]:
    """The best cards each branch still needs to hold its floor, first branch first."""
    shown = Counter(str(card.get("branch_id") or "") for card in deck)
    in_deck = {id(card) for card in deck}
    needed: list[dict] = []
    for branch_id in branch_ids:
        waiting = sorted(
            (
                item
                for item in pool
                if str(item.get("branch_id") or "") == branch_id and id(item) not in in_deck
            ),
            key=lambda item: -float(item.get("score") or 0.0),
        )
        needed.extend(waiting[: max(0, BRANCH_FLOOR_SLOTS - shown[branch_id])])
    return needed[: max(0, room)]


def _exploit_with_floor(
    pool: list[dict],
    count: int,
    *,
    caps: dict[str, int],
    floor_branch_ids: Sequence[str],
) -> tuple[list[dict], list[dict], Counter[str], Counter[str], Counter[str]]:
    """MMR picks from ``pool``, then each branch's floor cards in the last ranked places.

    Runs after ranking and moves no score. Giving a floor card its slot can push
    another branch's last card out, so the pick repeats until no branch is short;
    each pass adds a floor card, so it ends. A floor card ignores the safety caps
    on purpose: they stop one author or venue dominating a deck, and a branch's
    only way in is not that.
    """
    floor: list[dict] = []
    similarity = _remembered_similarity()
    while True:
        picked, authors, venues, topics = _mmr(
            pool, count - len(floor), caps=caps, fixed=floor, similarity=similarity
        )
        missing = _floor_deficit(pool, [*picked, *floor], floor_branch_ids, room=count - len(floor))
        if not missing:
            return (
                picked,
                sorted(floor, key=lambda item: -float(item.get("score") or 0.0)),
                authors,
                venues,
                topics,
            )
        floor.extend(missing)


def _lift_to_first_screen(
    exploit: list[dict],
    branch_ids: Sequence[str],
    *,
    places: int,
) -> tuple[list[dict], list[dict], list[str]]:
    """Give each named branch one card in the first `places` ranked cards.

    A branch missing from those places moves its best ranked card to their end,
    and the last card of a branch that has another one there steps down just
    past them. It moves no score and changes no card in the deck, only the order,
    and it reads no random step, so every moved card's position probability
    stays 1.0.

    Returns the new order, the moved cards, and the branches that found no room,
    best branch first as `branch_ids` runs.
    """
    head = list(exploit[:places])
    rest = list(exploit[places:])
    named = set(branch_ids)
    held = Counter(str(card.get("branch_id") or "") for card in head)
    lifted: list[dict] = []
    stepped_down: list[dict] = []
    short: list[str] = []
    for branch_id in branch_ids:
        waiting = [card for card in rest if str(card.get("branch_id") or "") == branch_id]
        if held[branch_id] or not waiting:
            continue
        spare = next(
            (
                card
                for card in reversed(head)
                if str(card.get("branch_id") or "") not in named
                or held[str(card.get("branch_id") or "")] > 1
            ),
            None,
        )
        if spare is None:
            short.append(branch_id)
            continue
        best = max(waiting, key=lambda card: float(card.get("score") or 0.0))
        head = [card for card in head if card is not spare]
        rest = [card for card in rest if card is not best]
        held[str(spare.get("branch_id") or "")] -= 1
        held[branch_id] += 1
        lifted.append(best)
        stepped_down.insert(0, spare)
    return [*head, *lifted, *stepped_down, *rest], lifted, short


def _stamp_unshown(pool: list[dict], deck_ids: set[int]) -> None:
    """Record every card left out: no chance to be in the deck."""
    for item in pool:
        if id(item) in deck_ids:
            continue
        item["_selection"] = {
            "allocation": None,
            "draw_rule": None,
            "stratum_size": None,
            "requested_slots": None,
            "filled_slots": None,
            "assigned_position": None,
            "final_position": None,
            "inclusion_probability": 0.0,
            "position_probability": None,
        }


def build_slate(
    candidates: list[dict],
    *,
    limit: int,
    floor_branch_ids: Sequence[str] = (),
) -> tuple[list[dict], dict[str, Any]]:
    """Compose the deck: the ranked cards above the relevance floor, by MMR.

    A card below the relevance floor (`below_relevance_floor`) is never shown.
    The rest are picked by MMR under the safety caps, every pick deterministic.

    ``floor_branch_ids``, best branch first, each keep `BRANCH_FLOOR_SLOTS` cards,
    chosen deterministically (probabilities 1.0). Each also
    keeps one card in the first `FIRST_SCREEN_CARDS` positions, because a card
    behind Show all is a branch the page does not show.
    """
    pool = list(candidates)
    for item in pool:
        item.pop("_selection", None)
    showable = [item for item in pool if not below_relevance_floor(item)]
    target = min(max(0, int(limit)), len(showable))
    caps = _safety_caps(target)
    ranked, floor, *_counts = _exploit_with_floor(
        showable,
        target,
        caps=caps,
        floor_branch_ids=floor_branch_ids,
    )
    order, lifted, first_screen_short = _lift_to_first_screen(
        [*ranked, *floor], floor_branch_ids, places=FIRST_SCREEN_CARDS
    )
    slate = _place(
        order,
        floor_ids={id(item) for item in floor},
        lifted_ids={id(item) for item in lifted},
        stratum_size=len(showable),
        requested=target,
    )
    _stamp_unshown(pool, {id(item) for item in slate})
    return slate, {
        "policy_version": POLICY_VERSION,
        "candidate_pool": len(pool),
        "below_floor_dropped": len(pool) - len(showable),
        "requested_slate_size": target,
        "ranked_filled": len(ranked),
        "branch_floor_count": len(floor),
        "first_screen_lifted": len(lifted),
        "first_screen_short": first_screen_short,
        "safety_caps": caps,
    }


def _place(
    order: list[dict],
    *,
    floor_ids: set[int],
    lifted_ids: set[int],
    stratum_size: int,
    requested: int,
) -> list[dict]:
    """Lay the deck out in ``order`` and stamp each card's `_selection`."""
    slate: list[dict] = []
    for position, item in enumerate(order, start=1):
        floor = id(item) in floor_ids
        item["_selection"] = {
            "allocation": "floor" if floor else "ranked",
            "draw_rule": "branch_floor" if floor else "deterministic_mmr",
            "stratum_size": stratum_size,
            "requested_slots": requested,
            "filled_slots": len(order),
            "inclusion_probability": 1.0,
            "position_probability": 1.0,
            "branch_floor": floor,
            "first_screen_lift": id(item) in lifted_ids,
            "assigned_position": position,
            "final_position": position,
        }
        slate.append(item)
    return slate
