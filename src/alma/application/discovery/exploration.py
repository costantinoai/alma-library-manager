"""Deck composition: a core reservation and the mode's edge share, with exact propensities.

The mode (`mode_policy`) fixes the edge share; the band of each card (`edge_band`)
says which cards are edge cards. Core slots go to core and unknown cards by MMR,
then the branch floor; edge slots go to edge cards, partly ranked and partly drawn
by a defined uniform law, at evenly spread positions. Spec:
`tasks/132/edge_share_spec.md`.
"""

from __future__ import annotations

import math
import random
import re
import secrets
from collections import Counter
from collections.abc import Callable, Sequence
from typing import Any

import numpy as np

from .mode_policy import ModePolicy
from .retrieval._common import (
    _candidate_author_keys,
    _candidate_topic_keys,
    _candidate_venue_key,
)

#: Bump when the composition or a band threshold (`edge_band`) changes.
POLICY_VERSION = "edge-share-fixed-v1"
#: Share of the edge slots drawn at random (rounded up), the rest ranked. The
#: draw keeps randomized evidence flowing, now only among edge cards: 1, 3 and 5
#: of the 2, 9 and 20 edge slots of a 50-card deck.
PROBE_SHARE_OF_EDGE = 0.25
#: What every ranked candidate's `_selection` records, shown or not, in this
#: order (`observations.ranking_candidate_rows` logs exactly these).
SELECTION_LOG_FIELDS = (
    "mode",
    "band",
    "band_reasons",
    "semantic",
    "graph",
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
#: Cards every active branch keeps in a deck. Two, not one: a single card is one
#: coin toss for a whole branch, and its verdict cannot start that branch's own
#: learning (D26). More would hand the ranked deck to branches the ranker doubts:
#: at ten branches two slots already reserve at most 20 of 46 ranked places.
BRANCH_FLOOR_SLOTS = 2
#: Cards the Discovery page shows before Show all: `DEFAULT_VISIBLE_RECS` in
#: `DiscoveryPage.tsx`, and a contract test pins the two together.
FIRST_SCREEN_CARDS = 20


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


def _semantic_similarity(left: dict, right: dict) -> float | None:
    left_model = str(left.get("_ranking_embedding_model") or "").strip()
    right_model = str(right.get("_ranking_embedding_model") or "").strip()
    left_vector = left.get("_ranking_embedding")
    right_vector = right.get("_ranking_embedding")
    if not left_model or left_model != right_model:
        return None
    try:
        if len(left_vector) != len(right_vector) or not len(left_vector):
            return None
        dot = sum(float(a) * float(b) for a, b in zip(left_vector, right_vector))
        left_norm = math.sqrt(sum(float(value) ** 2 for value in left_vector))
        right_norm = math.sqrt(sum(float(value) ** 2 for value in right_vector))
    except (TypeError, ValueError):
        return None
    if left_norm <= 0.0 or right_norm <= 0.0:
        return None
    return max(0.0, min(1.0, dot / (left_norm * right_norm)))


def _similarity(left: dict, right: dict) -> float:
    semantic = _semantic_similarity(left, right)
    if semantic is not None:
        return semantic
    a, b = _tokens(left), _tokens(right)
    if not a or not b:
        return 0.0
    return len(a & b) / len(a | b)


def _remembered_similarity() -> Callable[[dict, dict], float]:
    """`_similarity` that computes each pair once: MMR asks for it on every pick."""
    known: dict[tuple[int, int], float] = {}

    def similarity(left: dict, right: dict) -> float:
        key = (id(left), id(right))
        if key not in known:
            known[key] = _similarity(left, right)
        return known[key]

    return similarity


def _safety_caps(target: int) -> dict[str, int]:
    return {
        "author": max(3, int(math.ceil(target * 0.16))),
        "venue": max(4, int(math.ceil(target * 0.22))),
        "topic": max(5, int(math.ceil(target * 0.30))),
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
    similarity: Callable[[dict, dict], float] = _similarity,
    diversity: float = 0.24,
) -> tuple[list[dict], Counter[str], Counter[str], Counter[str]]:
    """Greedy diversified pick. `fixed` cards are already in: they count against
    the caps and repel similar picks, and they are not returned.

    Each pick takes the open card with the best ``(1 - diversity) * score / max
    score - diversity * nearest``, where ``nearest`` is its highest similarity to
    a card already in (0 before any); ties go to the higher score, then the
    higher ``candidate_key``, then the earlier card. ``nearest`` is kept per card
    and raised by each new card, so every pair is compared once. A card the caps
    shut out stays out: the counts only grow.
    """
    fixed_ids = {id(card) for card in fixed}
    remaining = [item for item in candidates if id(item) not in fixed_ids]
    selected: list[dict] = []
    authors: Counter[str] = Counter()
    venues: Counter[str] = Counter()
    topics: Counter[str] = Counter()
    for card in fixed:
        _add_to_counts(card, authors=authors, venues=venues, topics=topics)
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
        """Raise each open card's `nearest` by its similarity to ``card``."""
        nonlocal has_prior
        index = np.flatnonzero(open_)
        values = np.array([similarity(remaining[i], card) for i in index], dtype=float)
        nearest[index] = np.maximum(nearest[index], values) if has_prior else values
        has_prior = True

    for card in fixed:
        repel(card)
    while open_.any() and len(selected) < count:
        # The caps can only shut a card out: skip cards already shut.
        for i in np.flatnonzero(open_):
            if _would_exceed_caps(
                remaining[i], authors=authors, venues=venues, topics=topics, caps=caps
            ):
                open_[i] = False
        index = np.flatnonzero(open_)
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
    floor_pool: list[dict],
) -> tuple[list[dict], list[dict], Counter[str], Counter[str], Counter[str]]:
    """MMR picks from ``pool``, then each branch's floor cards in the last ranked places.

    Runs after ranking and moves no score. Giving a floor card its slot can push
    another branch's last card out, so the pick repeats until no branch is short;
    each pass adds a floor card, so it ends. A floor card ignores the safety caps
    on purpose: they stop one author or venue dominating a deck, and a branch's
    only way in is not that. It comes from ``floor_pool`` (every card that may be
    shown), so a branch whose only cards are edge cards still gets in.
    """
    floor: list[dict] = []
    similarity = _remembered_similarity()
    while True:
        picked, authors, venues, topics = _mmr(
            pool, count - len(floor), caps=caps, fixed=floor, similarity=similarity
        )
        missing = _floor_deficit(
            floor_pool, [*picked, *floor], floor_branch_ids, room=count - len(floor)
        )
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
    and it reads no random draw: edge cards keep their reserved positions, and
    the same cards get the same places whichever edge cards were drawn, so every
    moved card's position probability stays 1.0.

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


def _band(candidate: dict) -> str:
    """The card's band (`edge_band`); a card that was never banded abstains."""
    return str((candidate.get("edge_band") or {}).get("band") or "unknown")


def _spread_positions(count: int, total: int) -> list[int]:
    """``count`` positions spread evenly over a deck of ``total`` cards, 1-based."""
    if not count:
        return []
    reserved = sorted(
        {min(total, max(1, round((idx + 1) * total / (count + 1)))) for idx in range(count)}
    )
    while len(reserved) < count:
        reserved.append(total - (count - len(reserved)) + 1)
    return sorted(reserved[:count])


def _draw_probes(
    edge_left: list[dict],
    count: int,
    *,
    fixed: Sequence[dict],
    caps: dict[str, int],
    rng: random.Random,
) -> tuple[list[dict], list[dict]]:
    """Declare the probe universe and draw ``count`` cards from it uniformly.

    The universe is every edge card left that fits the caps with ``fixed`` and
    with all the universe members before it. Declared progressively, any subset
    of it fits the caps, so a uniform draw without replacement cannot break the
    deck contract and each member's inclusion probability is exactly
    ``drawn / len(universe)``.

    Returns ``(universe, drawn)``.
    """
    authors: Counter[str] = Counter()
    venues: Counter[str] = Counter()
    topics: Counter[str] = Counter()
    for card in fixed:
        _add_to_counts(card, authors=authors, venues=venues, topics=topics)
    universe: list[dict] = []
    for item in edge_left:
        if _would_exceed_caps(item, authors=authors, venues=venues, topics=topics, caps=caps):
            continue
        universe.append(item)
        _add_to_counts(item, authors=authors, venues=venues, topics=topics)
    drawn = min(count, len(universe))
    return universe, (rng.sample(universe, drawn) if drawn else [])


def _compose(
    showable: list[dict],
    *,
    target: int,
    edge_share: float,
    caps: dict[str, int],
    floor_branch_ids: Sequence[str],
    rng: random.Random,
) -> dict[str, Any]:
    """Choose the deck's cards: core reservation, ranked edge, probe draw, returns.

    Returns the chosen groups and the counts the summary and the log report.
    """
    core_pool = [item for item in showable if _band(item) != "edge"]
    edge_pool = [item for item in showable if _band(item) == "edge"]
    edge_requested = min(target, math.floor(edge_share * target + 0.5))
    probe_requested = math.ceil(edge_requested * PROBE_SHARE_OF_EDGE)
    core_requested = target - edge_requested

    # Core reservation first: core and unknown cards by MMR, then the floor.
    ranked, floor, *_counts = _exploit_with_floor(
        core_pool,
        core_requested,
        caps=caps,
        floor_branch_ids=floor_branch_ids,
        floor_pool=showable,
    )
    core = [*ranked, *floor]
    # Core slots the core pool could not fill displace no core card: offer them
    # to the ranked edge cards.
    core_shortfall = core_requested - len(core)
    chosen = {id(item) for item in core}
    edge_ranked, *_counts = _mmr(
        [item for item in edge_pool if id(item) not in chosen],
        edge_requested - probe_requested + core_shortfall,
        caps=caps,
        fixed=core,
    )
    chosen |= {id(item) for item in edge_ranked}
    # Ranked edge slots no edge card could fill return to core before the draw,
    # so every core card stays deterministic.
    returned, *_counts = _mmr(
        [item for item in core_pool if id(item) not in chosen],
        edge_requested - probe_requested + core_shortfall - len(edge_ranked),
        caps=caps,
        fixed=[*core, *edge_ranked],
    )
    chosen |= {id(item) for item in returned}
    universe, probes = _draw_probes(
        [item for item in edge_pool if id(item) not in chosen],
        probe_requested,
        fixed=[*core, *edge_ranked, *returned],
        caps=caps,
        rng=rng,
    )
    # Probe slots the universe could not fill also return to core. That only
    # happens when the whole universe was drawn, so the deck stays deterministic.
    more, *_counts = _mmr(
        [item for item in core_pool if id(item) not in chosen],
        probe_requested - len(probes),
        caps=caps,
        fixed=[*core, *edge_ranked, *returned, *probes],
    )
    returned = [*returned, *more]
    return {
        "ranked": ranked,
        "floor": floor,
        "returned": returned,
        "edge_ranked": edge_ranked,
        "probes": probes,
        "universe": universe,
        "showable": len(showable),
        "core_pool": len(core_pool),
        "edge_pool": len(edge_pool),
        "core_requested": core_requested,
        "core_shortfall": core_shortfall,
        "edge_requested": edge_requested,
        "edge_ranked_requested": edge_requested - probe_requested + core_shortfall,
        "probe_requested": probe_requested,
    }


def _band_fields(candidate: dict, mode: str) -> dict[str, Any]:
    """The band part of a card's `_selection`, the same for shown and unshown cards."""
    band = candidate.get("edge_band") or {}
    return {
        "mode": mode,
        "band": _band(candidate),
        "band_reasons": list(band.get("reasons") or []),
        "semantic": band.get("semantic"),
        "graph": band.get("graph"),
    }


def _stamp_unshown(
    pool: list[dict], deck_ids: set[int], universe: list[dict], *, mode: str, probability: float
) -> None:
    """Record for every card left out whether the probe law could have drawn it."""
    universe_ids = {id(item) for item in universe}
    for item in pool:
        if id(item) in deck_ids:
            continue
        in_universe = id(item) in universe_ids
        item["_selection"] = {
            **_band_fields(item, mode),
            "exploration": False,
            "allocation": None,
            "draw_rule": None,
            "stratum_size": len(universe) if in_universe else None,
            "requested_slots": None,
            "filled_slots": None,
            "assigned_position": None,
            "final_position": None,
            "inclusion_probability": probability if in_universe else 0.0,
            "position_probability": None,
        }


def build_slate(
    candidates: list[dict],
    *,
    limit: int,
    policy: ModePolicy,
    random_seed: int | None = None,
    floor_branch_ids: Sequence[str] = (),
) -> tuple[list[dict], dict[str, Any]]:
    """Compose the deck: a firm core reservation and the mode's edge share.

    Cards carry their band (`edge_band.assign_bands`); a too-far card is never
    shown. ``policy.edge_share`` of the deck is reserved for edge cards: most of
    them ranked by MMR, `PROBE_SHARE_OF_EDGE` of them drawn uniformly without
    replacement from a declared universe (the only randomized inclusion). The
    rest is the core reservation, filled by MMR from core and unknown cards and
    never given to an edge card; unfilled edge slots return to core, and core
    slots no core card can fill go to ranked edge cards. Edge cards take evenly
    spread positions in a uniform shuffle.

    ``floor_branch_ids``, best branch first, each keep `BRANCH_FLOOR_SLOTS` cards,
    chosen deterministically (probabilities 1.0, never `exploration`). Each also
    keeps one card in the first `FIRST_SCREEN_CARDS` positions, because a card
    behind Show all is a branch the page does not show.
    """
    pool = list(candidates)
    for item in pool:
        item.pop("_selection", None)
    showable = [item for item in pool if _band(item) != "too_far"]
    target = min(max(0, int(limit)), len(showable))
    caps = _safety_caps(target)
    seed = int(random_seed if random_seed is not None else secrets.randbits(63))
    rng = random.Random(seed)
    parts = _compose(
        showable,
        target=target,
        edge_share=policy.edge_share,
        caps=caps,
        floor_branch_ids=floor_branch_ids,
        rng=rng,
    )
    edge = [*parts["edge_ranked"], *parts["probes"]]
    rng.shuffle(edge)
    core_order = [*parts["ranked"], *parts["returned"], *parts["floor"]]
    actual_target = len(core_order) + len(edge)
    reserved = _spread_positions(len(edge), actual_target)
    core_order, lifted, first_screen_short = _lift_to_first_screen(
        core_order,
        floor_branch_ids,
        places=FIRST_SCREEN_CARDS - sum(position <= FIRST_SCREEN_CARDS for position in reserved),
    )
    probe_probability = len(parts["probes"]) / len(parts["universe"]) if parts["universe"] else 0.0
    slate = _place(
        core_order,
        dict(zip(reserved, edge)),
        parts=parts,
        lifted_ids={id(item) for item in lifted},
        mode=policy.mode,
        probe_probability=probe_probability,
    )
    _stamp_unshown(
        pool,
        {id(item) for item in slate},
        parts["universe"],
        mode=policy.mode,
        probability=probe_probability,
    )
    return slate, _summary(
        pool,
        slate,
        parts,
        policy=policy,
        seed=seed,
        caps=caps,
        reserved=reserved,
        lifted=lifted,
        first_screen_short=first_screen_short,
    )


def _place(
    core_order: list[dict],
    edge_by_position: dict[int, dict],
    *,
    parts: dict[str, Any],
    lifted_ids: set[int],
    mode: str,
    probe_probability: float,
) -> list[dict]:
    """Lay the deck out position by position and stamp each card's `_selection`."""
    floor_ids = {id(item) for item in parts["floor"]}
    probe_ids = {id(item) for item in parts["probes"]}
    core_filled = len(core_order)
    edge_count = len(edge_by_position)
    core_iter = iter(core_order)
    slate: list[dict] = []
    for position in range(1, core_filled + edge_count + 1):
        item = edge_by_position.get(position)
        if item is None:
            item = next(core_iter)
            floor = id(item) in floor_ids
            selection = {
                "exploration": False,
                "allocation": "floor" if floor else "core",
                "draw_rule": "branch_floor" if floor else "deterministic_mmr",
                # A floor card may come from any band that can be shown.
                "stratum_size": parts["showable"] if floor else parts["core_pool"],
                "requested_slots": parts["core_requested"],
                "filled_slots": core_filled,
                "inclusion_probability": 1.0,
                "position_probability": 1.0,
            }
        elif id(item) in probe_ids:
            selection = {
                "exploration": True,
                "allocation": "edge_probe",
                "draw_rule": "uniform_without_replacement",
                "stratum_size": len(parts["universe"]),
                "requested_slots": parts["probe_requested"],
                "filled_slots": len(parts["probes"]),
                "inclusion_probability": probe_probability,
                "position_probability": 1.0 / edge_count,
            }
        else:
            selection = {
                "exploration": False,
                "allocation": "edge_ranked",
                "draw_rule": "deterministic_mmr",
                "stratum_size": parts["edge_pool"],
                "requested_slots": parts["edge_ranked_requested"],
                "filled_slots": len(parts["edge_ranked"]),
                "inclusion_probability": 1.0,
                "position_probability": 1.0 / edge_count,
            }
        item["_selection"] = {
            **_band_fields(item, mode),
            **selection,
            "branch_floor": id(item) in floor_ids,
            "first_screen_lift": id(item) in lifted_ids,
            "assigned_position": position,
            "final_position": position,
        }
        slate.append(item)
    return slate


def _summary(
    pool: list[dict],
    slate: list[dict],
    parts: dict[str, Any],
    *,
    policy: ModePolicy,
    seed: int,
    caps: dict[str, int],
    reserved: list[int],
    lifted: list[dict],
    first_screen_short: list[str],
) -> dict[str, Any]:
    """What the refresh logs about the deck it composed (Activity, eval scripts)."""
    edge_filled = len(parts["edge_ranked"]) + len(parts["probes"])
    return {
        "policy_version": POLICY_VERSION,
        "mode": policy.mode,
        "edge_share": policy.edge_share,
        "rng_seed": seed,
        "candidate_pool": len(pool),
        "band_counts": dict(Counter(_band(item) for item in pool)),
        "too_far_dropped": sum(_band(item) == "too_far" for item in pool),
        "requested_slate_size": parts["core_requested"] + parts["edge_requested"],
        "core_requested": parts["core_requested"],
        "core_filled": len(parts["ranked"]) + len(parts["floor"]),
        "core_shortfall_to_edge": parts["core_shortfall"],
        "edge_requested": parts["edge_requested"],
        "edge_filled": edge_filled,
        "probe_requested": parts["probe_requested"],
        "probe_filled": len(parts["probes"]),
        "returned_to_core": len(parts["returned"]),
        "exploit_count": len(slate) - edge_filled,
        "branch_floor_count": len(parts["floor"]),
        "first_screen_lifted": len(lifted),
        "first_screen_short": first_screen_short,
        "exploration_count": len(parts["probes"]),
        "exploration_pool_size": len(parts["universe"]),
        "reserved_positions": reserved,
        "safety_caps": caps,
    }
