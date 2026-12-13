"""Each Discovery unit learns its family weights from its own verdicts (ledger 132).

The one owner of learned ranking weights. Spec: ``tasks/132/learner_spec.md``.

A **unit** is one durable branch of a lens, or the lens itself for its
explicitly lens-wide cards (D26: nothing is shared across branches; each unit
shrinks toward the configured baseline only). A unit's evidence is **pairs**:
one card the user judged positively and one judged negatively, shown in the
same deck, unit and band. A penalised point fit proposes log-offsets on four
predeclared family groups; the proposal is clipped to a bounded step, frozen,
and deployed only when a later, untouched batch of the unit's decks shows that
it predicts the user's verdicts better than both the deployed and the baseline
weights. Thin, noisy or stale evidence keeps or returns the unit at the
baseline. Every decision is one compare-and-set write, so a Reset or a newer
job always wins over a job that gathered before it.

Every constant is a judgement fixed by the step-7 simulation, never a setting.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import sqlite3
from collections import Counter
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from typing import Any

import numpy as np
from scipy.linalg import null_space
from scipy.optimize import minimize
from scipy.stats import t as student_t

from alma.core.time import utcnow, utcnow_aware

from .calibration import ScoringCalibration, growth_step
from .observations import JudgedCard, load_judged_cards, load_latest_deck
from .ranker import FAMILY_SPECS, replay_inputs, resolve_family_weights

logger = logging.getLogger(__name__)

#: The predeclared family contrasts: every family of a group moves together.
#: Fixed before any data (adopted plan: a small set first; more directions only
#: after a fresh-seed gain and measured within-branch variation).
GROUPS: dict[str, tuple[str, ...]] = {
    "content": ("semantic", "lexical", "topic"),
    "graph": ("citation", "retrieval"),
    "verdicts": ("feedback", "preference"),
    "context": ("recency", "venue", "author"),
}
_FAMILY_ORDER = tuple(spec.key for spec in FAMILY_SPECS)
if sorted(family for members in GROUPS.values() for family in members) != sorted(_FAMILY_ORDER):
    raise RuntimeError("adaptive_weights.GROUPS must cover every ranking family exactly once")

#: Score points that make one e-fold of pair odds in the pair loss.
PAIR_SCORE_SCALE = 5.0
#: Standard deviation of the Gaussian penalty on a group's log-offset.
PRIOR_SD = 0.5
#: Largest change of a group's offset in one accepted step.
STEP_BOX = 0.35
#: Largest offset of a group from the baseline.
MAX_OFFSET = 1.0
#: Largest total-variation move of the normalised weights in one step.
MAX_WEIGHT_MOVE = 0.08
#: A verdict younger than this may still be undone or changed; it waits.
MATURITY_HOURS = 24
#: A fit needs this many distinct judged works in pairs, both sides, and weeks.
FIT_MIN_WORKS = 10
FIT_MIN_SIDE = 3
FIT_MIN_BLOCKS = 3
#: The one fixed assessment batch of a frozen candidate (and of a deterioration check).
GATE_MIN_BLOCKS = 3
GATE_MIN_WORKS = 8
GATE_MIN_PAIRS = 8
#: One-sided confidence of the block-level bound, and the gain it must exceed.
GATE_CONFIDENCE = 0.95
MIN_GAIN = 0.0
#: A deployed fit older than this returns to the baseline.
FIT_MAX_AGE_DAYS = 180
#: A frozen candidate whose batch did not complete in this time is dropped.
CANDIDATE_MAX_AGE_DAYS = 90
#: Cards of the newest deck whose top-10 membership a move is replayed on.
REPLAY_TOP = 10

OPERATION_KEY = "discovery.adaptive_weights"
#: The decisions that change the weights a lens ranks with. A run with none of
#: them (every unit held or stale) ends ``noop``, which Activity folds away:
#: the learner is shown only when something moves, reverts or expires.
CHANGE_DECISIONS = ("moved", "reverted", "expired")


@dataclass(frozen=True)
class LearnCard:
    """One judged card of a unit, ready to replay under any weights."""

    paper_id: str
    suggestion_set_id: str
    band: str | None
    deck_at: datetime
    #: The resolver's signed verdict (its one age discount already applied).
    verdict: float
    verdict_at: datetime
    #: The winning record's id: an Undo or a replacement changes it.
    event_id: str | None
    #: Family values and retraction points (``ranker.replay_inputs``).
    values: dict[str, float]
    adjustment: float


@dataclass(frozen=True)
class Pair:
    """A positive and a negative card of one deck, unit and band."""

    pos: LearnCard
    neg: LearnCard
    weight: float
    #: The ISO week of the deck: the independent block for uncertainty.
    block: str


@dataclass(frozen=True)
class UnitState:
    """One unit's durable learner state (a ``discovery_weight_state`` row)."""

    lens_id: str
    unit: str
    #: None before the first write; moves on with every write.
    generation: int | None
    #: The baseline the offsets are relative to (:func:`baseline_key`).
    baseline_key: str
    #: Deployed log-offset per group; empty means the baseline.
    offsets: dict[str, float] = field(default_factory=dict)
    deployed_at: str | None = None
    #: ``[paper_id, event_id, sign]`` of every verdict the deployed fit read.
    fit_evidence: list = field(default_factory=list)
    #: The frozen, clipped candidate waiting for its batch.
    candidate: dict | None = None
    #: Reset watermark: only verdicts given after it are read.
    evidence_since: str | None = None
    #: Deterioration watermark: the next check reads evidence after it.
    checked_until: str | None = None
    #: Judged works in pairs at the last fit (the growth step compares it).
    fit_works: int = 0
    decision: dict | None = None


@dataclass(frozen=True)
class UnitDecision:
    """What one run decided for one unit, and the state it writes."""

    unit: str
    decision: str
    reason: str
    state: UnitState
    counts: dict = field(default_factory=dict)


class LearnedWeights:
    """A lens's deployed offsets, read once per refresh (``load_learned_weights``)."""

    def __init__(self, thetas: dict[str, tuple[int, dict[str, float]]]):
        self._thetas = thetas

    def for_candidate(
        self, candidate: dict
    ) -> tuple[str | None, int | None, dict[str, float] | None]:
        """The card's unit, that unit's generation and its per-family offsets.

        ``(None, None, None)`` for a card that belongs to no unit (ambiguous);
        the unit with ``(None, None)`` when it has no deployed offset.
        """
        unit = weight_unit(candidate.get("branch_attribution"), candidate.get("branch_id"))
        if unit is None or unit not in self._thetas:
            return (unit, None, None) if unit is not None else (None, None, None)
        generation, theta = self._thetas[unit]
        return unit, generation, theta


# ── units, cards, pairs ────────────────────────────────────────────────────


def weight_unit(attribution: Any, branch_id: Any) -> str | None:
    """The unit a card belongs to: its branch, ``""`` lens-wide, None ambiguous."""
    if attribution == "retrieval_evidence" and branch_id:
        return str(branch_id)
    if attribution == "lens_wide":
        return ""
    return None


def _at(stamp: str) -> datetime:
    """A stored second-precision UTC time as an aware datetime."""
    return datetime.fromisoformat(str(stamp).replace(" ", "T")[:19]).replace(tzinfo=timezone.utc)


def _stamp(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).replace(tzinfo=None, microsecond=0).isoformat()


def unit_cards(
    judged: list[JudgedCard], *, now: datetime, evidence_since: dict[str, str]
) -> dict[str, list[LearnCard]]:
    """Group the judged cards by unit, keeping mature ones given after Reset.

    An ambiguous card belongs to no unit and is dropped. A verdict younger than
    :data:`MATURITY_HOURS` waits; one given before the unit's Reset watermark is
    never read again.
    """
    mature_before = now - timedelta(hours=MATURITY_HOURS)
    grouped: dict[str, list[LearnCard]] = {}
    for card in judged:
        unit = weight_unit(card.branch_attribution, card.branch_id)
        if unit is None:
            continue
        verdict_at = _at(card.verdict_at)
        since = evidence_since.get(unit)
        if verdict_at > mature_before or (since and verdict_at <= _at(since)):
            continue
        values, adjustment = replay_inputs(
            card.reward_features, ScoringCalibration.from_dict(card.calibration)
        )
        grouped.setdefault(unit, []).append(
            LearnCard(
                paper_id=card.paper_id,
                suggestion_set_id=card.suggestion_set_id,
                band=card.band,
                deck_at=_at(card.deck_at),
                verdict=card.verdict,
                verdict_at=verdict_at,
                event_id=card.event_id,
                values=values,
                adjustment=adjustment,
            )
        )
    return grouped


def build_pairs(cards: list[LearnCard]) -> tuple[list[Pair], dict[str, int]]:
    """Every positive-versus-negative pair inside one deck and band.

    Unjudged cards are not cards here, so they give no direction. A group with
    one side only gives no pair and is counted. A verdict's total weight over
    all its pairs is at most its magnitude: a pair weighs
    ``min(|v_pos| / n_pos, |v_neg| / n_neg)``, ``n`` being the pairs a card is in.
    """
    groups: dict[tuple[str, str | None], list[LearnCard]] = {}
    for card in cards:
        groups.setdefault((card.suggestion_set_id, card.band), []).append(card)
    pairs: list[Pair] = []
    single_sided = 0
    for members in groups.values():
        positives = [card for card in members if card.verdict > 0]
        negatives = [card for card in members if card.verdict < 0]
        if not positives or not negatives:
            single_sided += 1
            continue
        for pos in positives:
            for neg in negatives:
                weight = min(abs(pos.verdict) / len(negatives), abs(neg.verdict) / len(positives))
                year, week, _ = pos.deck_at.isocalendar()
                pairs.append(Pair(pos=pos, neg=neg, weight=weight, block=f"{year}-W{week:02d}"))
    return pairs, {"pairs": len(pairs), "groups": len(groups), "single_sided_groups": single_sided}


def _evidence(pairs: list[Pair]) -> dict[str, Any]:
    """Distinct works, their sides, and the weekly blocks the pairs cover."""
    positives = {pair.pos.paper_id for pair in pairs}
    negatives = {pair.neg.paper_id for pair in pairs}
    return {
        "works": positives | negatives,
        "positives": len(positives),
        "negatives": len(negatives),
        "blocks": len({pair.block for pair in pairs}),
        "pairs": len(pairs),
    }


# ── weights and the pair loss ──────────────────────────────────────────────


def family_theta(offsets: dict[str, float]) -> dict[str, float]:
    """Each family's log-offset from its group's offset."""
    return {
        family: float(offsets.get(group, 0.0))
        for group, members in GROUPS.items()
        for family in members
    }


def baseline_key(baseline: dict[str, float]) -> str:
    """A short fingerprint of the configured baseline weights."""
    payload = json.dumps({key: round(value, 9) for key, value in sorted(baseline.items())})
    return hashlib.sha1(payload.encode("utf-8")).hexdigest()[:16]


def _active_groups(baseline: dict[str, float]) -> list[str]:
    """Groups holding baseline weight; an all-zero group cannot move."""
    return [group for group, members in GROUPS.items() if sum(baseline[f] for f in members) > 0.0]


def _weights(offsets: dict[str, float], baseline: dict[str, float]) -> np.ndarray:
    """Normalised weights in family order: ``b_f exp(theta_f)`` renormalised."""
    theta = family_theta(offsets)
    raw = np.array([baseline[f] * math.exp(theta[f]) for f in _FAMILY_ORDER])
    return raw / raw.sum()


def _pair_arrays(pairs: list[Pair]) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Value differences, adjustment differences and pair weights."""
    diffs = np.array(
        [[pair.pos.values[f] - pair.neg.values[f] for f in _FAMILY_ORDER] for pair in pairs]
    )
    adjust = np.array([pair.pos.adjustment - pair.neg.adjustment for pair in pairs])
    weights = np.array([pair.weight for pair in pairs])
    return diffs, adjust, weights


def _pair_losses(diffs: np.ndarray, adjust: np.ndarray, weights_vector: np.ndarray) -> np.ndarray:
    """Logistic loss of each pair at the fixed score scale (ties keep log 2)."""
    margin = (100.0 * diffs @ weights_vector + adjust) / PAIR_SCORE_SCALE
    return np.logaddexp(0.0, -margin)


# ── the fit and the bound ──────────────────────────────────────────────────


def fit_offsets(pairs: list[Pair], baseline: dict[str, float]) -> dict[str, float]:
    """Penalised point estimate of the group offsets.

    Minimises the weighted pair loss summed over pairs plus a Gaussian penalty
    ``sum(beta^2) / (2 PRIOR_SD^2)`` on the relative log-weights. Normalisation
    hides a shift shared by every group, so the fit runs in the zero-sum
    subspace of the active groups.
    """
    active = _active_groups(baseline)
    if len(active) < 2 or not pairs:
        return {}
    basis = null_space(np.ones((1, len(active))))
    diffs, adjust, weights = _pair_arrays(pairs)

    def objective(z: np.ndarray) -> float:
        beta = basis @ z
        offsets = dict(zip(active, beta, strict=True))
        losses = _pair_losses(diffs, adjust, _weights(offsets, baseline))
        return float(weights @ losses + beta @ beta / (2.0 * PRIOR_SD**2))

    result = minimize(objective, np.zeros(basis.shape[1]), method="L-BFGS-B")
    if not result.success:
        raise RuntimeError(f"adaptive weight fit did not converge: {result.message}")
    beta = basis @ result.x
    return {group: float(value) for group, value in zip(active, beta, strict=True)}


def _clean(offsets: dict[str, float]) -> dict[str, float]:
    """The baseline is spelt ``{}``."""
    return {} if all(abs(value) < 1e-12 for value in offsets.values()) else dict(offsets)


def _move(new: dict[str, float], old: dict[str, float], baseline: dict[str, float]) -> float:
    """Total-variation distance between the two normalised weight maps."""
    return 0.5 * float(np.abs(_weights(new, baseline) - _weights(old, baseline)).sum())


def clip_offsets(
    proposed: dict[str, float], deployed: dict[str, float], baseline: dict[str, float]
) -> dict[str, float]:
    """Shrink the step from ``deployed`` toward ``proposed`` until every bound holds.

    The step keeps its direction (so the offsets stay zero-sum) and is scaled by
    the largest ``alpha`` in [0, 1] that keeps each group within
    :data:`STEP_BOX` of the deployed offset and :data:`MAX_OFFSET` of the
    baseline, and the normalised weights within :data:`MAX_WEIGHT_MOVE`.
    """
    groups = _active_groups(baseline)
    start = {group: float(deployed.get(group, 0.0)) for group in groups}
    delta = {group: float(proposed.get(group, 0.0)) - start[group] for group in groups}
    alpha = 1.0
    for group in groups:
        step = delta[group]
        if step == 0.0:
            continue
        alpha = min(alpha, STEP_BOX / abs(step))
        limit = MAX_OFFSET if step > 0 else -MAX_OFFSET
        alpha = min(alpha, max(0.0, (limit - start[group]) / step))

    def at(scale: float) -> dict[str, float]:
        return {group: start[group] + scale * delta[group] for group in groups}

    if _move(at(alpha), start, baseline) > MAX_WEIGHT_MOVE:
        low, high = 0.0, alpha
        for _ in range(60):
            middle = 0.5 * (low + high)
            if _move(at(middle), start, baseline) > MAX_WEIGHT_MOVE:
                high = middle
            else:
                low = middle
        alpha = low
    return _clean(at(alpha))


# ── the gate and the deterioration check ──────────────────────────────────


def batch_complete(pairs: list[Pair]) -> bool:
    """Whether fresh pairs fill the one fixed assessment batch."""
    evidence = _evidence(pairs)
    return (
        evidence["blocks"] >= GATE_MIN_BLOCKS
        and len(evidence["works"]) >= GATE_MIN_WORKS
        and evidence["pairs"] >= GATE_MIN_PAIRS
    )


def _concordance(diffs: np.ndarray, adjust: np.ndarray, weights_vector: np.ndarray) -> np.ndarray:
    """1 when a pair is ordered as the user judged it, 0 when reversed, 0.5 on a tie."""
    margin = 100.0 * diffs @ weights_vector + adjust
    return 0.5 * (1.0 + np.sign(margin))


def _block_gains(
    pairs: list[Pair], better: dict[str, float], worse: dict[str, float], baseline: dict[str, float]
) -> np.ndarray:
    """Per block: weighted concordance under ``better`` minus under ``worse``.

    The gate measures ORDER, not the fit's loss: under random verdicts every
    weight vector orders half the pairs right, while a loss would reward a
    vector that merely flattens score gaps.
    """
    diffs, adjust, weights = _pair_arrays(pairs)
    gain = _concordance(diffs, adjust, _weights(better, baseline)) - _concordance(
        diffs, adjust, _weights(worse, baseline)
    )
    blocks: dict[str, list[int]] = {}
    for index, pair in enumerate(pairs):
        blocks.setdefault(pair.block, []).append(index)
    return np.array(
        [float(weights[idx] @ gain[idx] / weights[idx].sum()) for idx in blocks.values()]
    )


def _bound(gains: np.ndarray, *, lower: bool) -> float:
    """One-sided t bound of the mean block gain at :data:`GATE_CONFIDENCE`."""
    spread = float(gains.std(ddof=1)) / math.sqrt(len(gains))
    quantile = float(student_t.ppf(GATE_CONFIDENCE, len(gains) - 1))
    mean = float(gains.mean())
    return mean - quantile * spread if lower else mean + quantile * spread


def gate_passes(
    pairs: list[Pair],
    candidate: dict[str, float],
    comparators: list[dict[str, float]],
    baseline: dict[str, float],
) -> bool:
    """Whether the frozen candidate beats every comparator on a complete batch.

    For each comparator the per-block gain in weighted concordance must have a one-sided
    lower bound above :data:`MIN_GAIN`. Inconclusive means no.
    """
    if not batch_complete(pairs):
        return False
    return all(
        _bound(_block_gains(pairs, candidate, comparator, baseline), lower=True) > MIN_GAIN
        for comparator in comparators
    )


def deteriorated(pairs: list[Pair], deployed: dict[str, float], baseline: dict[str, float]) -> bool:
    """Whether a complete fresh batch shows the deployed vector clearly worse than the baseline."""
    if not batch_complete(pairs):
        return False
    return _bound(_block_gains(pairs, deployed, {}, baseline), lower=False) < 0.0


def _replay_changes(
    reference: list[tuple[dict[str, float], float]],
    old: dict[str, float],
    new: dict[str, float],
    baseline: dict[str, float],
) -> int:
    """How many cards leave the top :data:`REPLAY_TOP` of the reference deck."""
    if not reference:
        return 0
    values = np.array([[card[0][f] for f in _FAMILY_ORDER] for card in reference])
    adjust = np.array([card[1] for card in reference])

    def top(offsets: dict[str, float]) -> set[int]:
        scores = 100.0 * values @ _weights(offsets, baseline) + adjust
        return set(np.argsort(-scores, kind="stable")[:REPLAY_TOP].tolist())

    return len(top(old) - top(new))


# ── one unit's decision ────────────────────────────────────────────────────


def _evidence_rows(cards: list[LearnCard]) -> list[list]:
    return sorted([card.paper_id, card.event_id, 1 if card.verdict > 0 else -1] for card in cards)


def _to_baseline(state: UnitState) -> UnitState:
    return replace(state, offsets={}, deployed_at=None, fit_evidence=[], checked_until=None)


#: One run's outcome for a unit: the state to write, the decision, its reason, counts.
_Outcome = tuple[UnitState, str, str, dict]


def _expire(state: UnitState, current: dict, key: str, now: datetime) -> _Outcome | None:
    """A deployed fit or candidate under another baseline, changed evidence or age ends.

    Also moves a state onto the current baseline when it held nothing learned.
    """
    if state.baseline_key != key:
        learned = bool(state.offsets or state.candidate)
        moved = replace(_to_baseline(state), baseline_key=key, candidate=None, fit_works=0)
        return (moved, "expired", "baseline_changed", {}) if learned else (moved, "", "", {})
    if state.offsets and not _holds(state.fit_evidence, current):
        return _to_baseline(state), "expired", "evidence_changed", {}
    if state.offsets and now - _at(state.deployed_at) > timedelta(days=FIT_MAX_AGE_DAYS):
        return _to_baseline(state), "expired", "aged", {}
    return None


def _holds(evidence: list, current: dict) -> bool:
    """Whether every ``[paper, event, sign]`` still wins its paper's verdict."""
    return all(current.get(row[0]) == [row[1], row[2]] for row in evidence)


def _assess_candidate(
    state: UnitState,
    cards: list[LearnCard],
    current: dict,
    baseline: dict[str, float],
    now: datetime,
    reference: list[tuple[dict[str, float], float]],
) -> _Outcome:
    """The frozen candidate is dropped, waits for its batch, or meets it once."""
    candidate = state.candidate or {}
    frozen = _at(candidate["frozen_at"])
    if not _holds(candidate["fit_evidence"], current):
        return replace(state, candidate=None), "held", "evidence_changed", {}
    if now - frozen > timedelta(days=CANDIDATE_MAX_AGE_DAYS):
        return replace(state, candidate=None), "held", "candidate_expired", {}
    fit_papers = set(candidate["fit_papers"])
    # Feature-time and verdict-time cutoffs; works the fit read are purged.
    fresh = [
        card
        for card in cards
        if card.deck_at > frozen and card.verdict_at > frozen and card.paper_id not in fit_papers
    ]
    pairs, _ = build_pairs(fresh)
    counts = {name: value for name, value in _evidence(pairs).items() if name != "works"}
    if not batch_complete(pairs):
        return state, "held", "awaiting_batch", counts
    offsets = candidate["offsets"]
    if not gate_passes(pairs, offsets, [state.offsets, {}], baseline):
        return replace(state, candidate=None), "held", "no_gain", counts
    counts["top_changed"] = _replay_changes(reference, state.offsets, offsets, baseline)
    deployed = replace(
        state,
        offsets=offsets,
        deployed_at=_stamp(now),
        checked_until=_stamp(now),
        fit_evidence=candidate["fit_evidence"],
        candidate=None,
    )
    return deployed, "moved", "gain", counts


def _check_deployed(
    state: UnitState, cards: list[LearnCard], baseline: dict[str, float], now: datetime
) -> _Outcome | None:
    """A deployed fit meets each complete fresh batch: reverted on a clear loss."""
    since = _at(state.checked_until or state.deployed_at)
    pairs, _ = build_pairs([c for c in cards if c.deck_at > since and c.verdict_at > since])
    if not batch_complete(pairs):
        return None
    if deteriorated(pairs, state.offsets, baseline):
        return _to_baseline(state), "reverted", "deteriorated", {}
    return replace(state, checked_until=_stamp(now)), "", "", {}


def _freeze_candidate(
    state: UnitState, cards: list[LearnCard], baseline: dict[str, float], now: datetime
) -> _Outcome:
    """Fit, clip and freeze a candidate when the floor and the growth step allow."""
    pairs, stats = build_pairs(cards)
    evidence = _evidence(pairs)
    works = len(evidence["works"])
    counts = {"pairs": len(pairs), "works": works, "blocks": evidence["blocks"]}
    if (
        works < FIT_MIN_WORKS
        or evidence["positives"] < FIT_MIN_SIDE
        or evidence["negatives"] < FIT_MIN_SIDE
        or evidence["blocks"] < FIT_MIN_BLOCKS
    ):
        single = stats["single_sided_groups"]
        reason = "single_sided_decks" if single and not pairs else "thin_evidence"
        return state, "held", reason, {"single_sided": single, **counts}
    if growth_step(works) <= growth_step(state.fit_works):
        return state, "held", "no_growth", counts
    clipped = clip_offsets(fit_offsets(pairs, baseline), state.offsets, baseline)
    state = replace(state, fit_works=works)
    if clipped == state.offsets:
        return state, "held", "no_move", counts
    judged = {pair.pos.paper_id: pair.pos for pair in pairs}
    judged |= {pair.neg.paper_id: pair.neg for pair in pairs}
    frozen = {
        "offsets": clipped,
        "frozen_at": _stamp(now),
        "fit_papers": sorted(judged),
        "fit_evidence": _evidence_rows(list(judged.values())),
        **counts,
    }
    return replace(state, candidate=frozen), "held", "awaiting_batch", counts


def decide_unit(
    state: UnitState,
    cards: list[LearnCard],
    baseline: dict[str, float],
    *,
    now: datetime,
    reference: list[tuple[dict[str, float], float]] | None = None,
) -> UnitDecision:
    """One run of the learner for one unit: expire, assess, check, or fit.

    In order, and at most one change per run: the deployed fit expires (new
    baseline, changed evidence, age); a frozen candidate is dropped, waits, or
    meets its one batch (moved or held); a deployed fit meets its deterioration
    batch (reverted); otherwise a new candidate is fitted, clipped and frozen
    when the evidence floor and the growth step allow.
    """
    current = {card.paper_id: [card.event_id, 1 if card.verdict > 0 else -1] for card in cards}
    outcome = _expire(state, current, baseline_key(baseline), now)
    if outcome is not None:
        state = outcome[0]
    if outcome is None or not outcome[1]:
        if state.candidate:
            outcome = _assess_candidate(state, cards, current, baseline, now, reference or [])
        else:
            outcome = _check_deployed(state, cards, baseline, now) if state.offsets else None
            if outcome is not None:
                state = outcome[0]
            if outcome is None or not outcome[1]:
                outcome = _freeze_candidate(state, cards, baseline, now)
    new_state, decision, reason, counts = outcome
    record = {"decision": decision, "reason": reason, "at": _stamp(now), **counts}
    return UnitDecision(state.unit, decision, reason, replace(new_state, decision=record), counts)


# ── durable state ──────────────────────────────────────────────────────────

_COLUMNS = (
    "baseline_key",
    "offsets",
    "deployed_at",
    "fit_evidence",
    "candidate",
    "evidence_since",
    "checked_until",
    "fit_works",
    "decision",
)


def _row_values(state: UnitState) -> tuple:
    return (
        state.baseline_key,
        json.dumps(state.offsets, sort_keys=True),
        state.deployed_at,
        json.dumps(state.fit_evidence),
        json.dumps(state.candidate, sort_keys=True) if state.candidate is not None else None,
        state.evidence_since,
        state.checked_until,
        int(state.fit_works),
        json.dumps(state.decision, sort_keys=True) if state.decision is not None else None,
    )


def load_unit_states(db: sqlite3.Connection, lens_id: str) -> dict[str, UnitState]:
    """Every unit state row of a lens. Pure read."""
    rows = db.execute(
        f"SELECT unit, generation, {', '.join(_COLUMNS)} FROM discovery_weight_state WHERE lens_id = ?",
        (lens_id,),
    ).fetchall()
    states: dict[str, UnitState] = {}
    for row in rows:
        states[str(row[0])] = UnitState(
            lens_id=lens_id,
            unit=str(row[0]),
            generation=int(row[1]),
            baseline_key=str(row[2] or ""),
            offsets=json.loads(row[3] or "{}"),
            deployed_at=row[4],
            fit_evidence=json.loads(row[5] or "[]"),
            candidate=json.loads(row[6]) if row[6] else None,
            evidence_since=row[7],
            checked_until=row[8],
            fit_works=int(row[9] or 0),
            decision=json.loads(row[10]) if row[10] else None,
        )
    return states


def write_unit_state(
    conn: sqlite3.Connection, state: UnitState, *, expected_generation: int | None
) -> bool:
    """Compare-and-set one unit's state inside the caller's write unit.

    ``expected_generation`` is the generation the caller read (None: no row).
    The write lands only if the row is still at it, and moves the generation
    on; otherwise nothing changes and False says a newer decision (a Reset, a
    settings change, another job) won.
    """
    now = utcnow().isoformat()
    if expected_generation is None:
        cursor = conn.execute(
            f"INSERT INTO discovery_weight_state (lens_id, unit, generation, {', '.join(_COLUMNS)}, updated_at) "
            f"VALUES (?, ?, 1, {', '.join('?' for _ in _COLUMNS)}, ?) "
            "ON CONFLICT(lens_id, unit) DO NOTHING",
            (state.lens_id, state.unit, *_row_values(state), now),
        )
    else:
        cursor = conn.execute(
            f"UPDATE discovery_weight_state SET {', '.join(f'{c} = ?' for c in _COLUMNS)}, "
            "generation = generation + 1, updated_at = ? "
            "WHERE lens_id = ? AND unit = ? AND generation = ?",
            (*_row_values(state), now, state.lens_id, state.unit, expected_generation),
        )
    return cursor.rowcount == 1


def reset_lens_weights(conn: sqlite3.Connection, lens_id: str, *, now: datetime) -> int:
    """Return every unit of a lens to the baseline, inside the caller's write unit.

    Offsets and any candidate are dropped, the generation moves on (a job that
    gathered before cannot reapply its fit), and ``evidence_since`` = ``now``:
    later fits read only verdicts given after the Reset. Units that only have
    evidence so far get a row too, so their old verdicts are not read again.

    Returns
    -------
    int
        The units reset.
    """
    stamp = _stamp(now)
    record = json.dumps({"decision": "reset", "reason": "user_reset", "at": stamp}, sort_keys=True)
    existing = load_unit_states(conn, lens_id)
    units = set(existing) | {
        unit
        for card in load_judged_cards(conn, lens_id)
        if (unit := weight_unit(card.branch_attribution, card.branch_id)) is not None
    }
    for unit in sorted(units):
        state = existing.get(unit) or UnitState(
            lens_id=lens_id, unit=unit, generation=None, baseline_key=""
        )
        reset = replace(
            _to_baseline(state),
            candidate=None,
            fit_works=0,
            evidence_since=stamp,
            decision=json.loads(record),
        )
        if not write_unit_state(conn, reset, expected_generation=state.generation):
            raise RuntimeError(f"weight state of {lens_id}/{unit} changed inside the Reset unit")
    return len(units)


def load_learned_weights(
    db: sqlite3.Connection, lens_id: str, settings: dict[str, str] | None
) -> LearnedWeights:
    """The lens's deployed offsets under the CURRENT baseline. Pure row read.

    A row fitted under another baseline (an Advanced override since) is not
    used: the override is the new prior centre from the next refresh on.
    """
    key = baseline_key(resolve_family_weights(settings))
    thetas = {
        unit: (state.generation, family_theta(state.offsets))
        for unit, state in load_unit_states(db, lens_id).items()
        if state.offsets and state.baseline_key == key and state.generation is not None
    }
    return LearnedWeights(thetas)


# ── the run, the operation, the lens note ──────────────────────────────────


def _reference_by_unit(deck: list[dict]) -> dict[str, list[tuple[dict[str, float], float]]]:
    grouped: dict[str, list[tuple[dict[str, float], float]]] = {}
    for card in deck:
        unit = weight_unit(card["branch_attribution"], card["branch_id"])
        if unit is not None:
            grouped.setdefault(unit, []).append(
                replay_inputs(
                    card["reward_features"], ScoringCalibration.from_dict(card["calibration"])
                )
            )
    return grouped


def _gather_units(
    db: sqlite3.Connection, lens_id: str, *, now: datetime
) -> tuple[dict[str, UnitState], dict[str, list[LearnCard]]]:
    """What a learner run reads: each unit's state and its mature, post-Reset cards.

    The evidence is the persisted ranking log, impressions and verdict events
    (``load_judged_cards``), never the current deck, which a refresh replaces.
    """
    states = load_unit_states(db, lens_id)
    cards = unit_cards(
        load_judged_cards(db, lens_id),
        now=now,
        evidence_since={unit: s.evidence_since for unit, s in states.items() if s.evidence_since},
    )
    return states, cards


def update_lens_weights(
    db: sqlite3.Connection,
    lens_id: str,
    *,
    settings: dict[str, str] | None,
    now: datetime,
) -> list[UnitDecision]:
    """Gather, decide and write every unit of one lens. The simulator's entry point.

    Pure reads first (state, judged cards, the newest deck), decisions in
    memory, then one write section of compare-and-set writes. A unit whose row
    moved since the read is reported ``stale`` and left as it is.

    Parameters
    ----------
    db : sqlite3.Connection
        The database (not inside a write unit).
    lens_id : str
        The lens.
    settings : dict, optional
        The Discovery settings: the configured baseline.
    now : datetime
        The clock (aware, UTC) every cutoff and watermark reads.

    Returns
    -------
    list of UnitDecision
        One per unit that has state or evidence, by unit.
    """
    from alma.core.db_write import write_section

    baseline = resolve_family_weights(settings)
    states, cards = _gather_units(db, lens_id, now=now)
    reference = _reference_by_unit(load_latest_deck(db, lens_id))
    decisions = []
    for unit in sorted(set(states) | set(cards)):
        state = states.get(unit) or UnitState(
            lens_id=lens_id, unit=unit, generation=None, baseline_key=baseline_key(baseline)
        )
        decisions.append(
            decide_unit(
                state, cards.get(unit, []), baseline, now=now, reference=reference.get(unit)
            )
        )
    if not decisions:
        return []
    written = []
    with write_section(db, label=f"adaptive weights: {lens_id}"):
        for decision in decisions:
            expected = states[decision.unit].generation if decision.unit in states else None
            if write_unit_state(db, decision.state, expected_generation=expected):
                written.append(decision)
            else:
                written.append(replace(decision, decision="stale", reason="newer_state"))
    return written


def run_weight_update(
    db: sqlite3.Connection, lens_id: str, *, now: datetime | None = None, ctx: Any = None
) -> dict[str, Any]:
    """The operation body: one learner run for a lens, logged step by step.

    The result's ``status`` is ``completed`` when a unit's weights changed
    (:data:`CHANGE_DECISIONS`) and ``noop`` otherwise; both carry the counts
    and reasons. A failure raises, so its row ends ``failed``.
    """
    from alma.discovery.defaults import read_discovery_settings

    decisions = update_lens_weights(
        db, lens_id, settings=read_discovery_settings(db), now=now or utcnow_aware()
    )
    for item in decisions:
        if ctx is not None:
            ctx.log_step(
                f"unit.{item.decision}",
                f"{item.unit or 'lens-wide'}: {item.decision} ({item.reason})",
                data={"unit": item.unit, "reason": item.reason, **item.counts},
            )
    outcome = Counter(item.decision for item in decisions)
    reasons = Counter(item.reason for item in decisions)
    summary = ", ".join(f"{count} {name}" for name, count in sorted(outcome.items())) or "no unit"
    changed = any(item.decision in CHANGE_DECISIONS for item in decisions)
    return {
        "status": "completed" if changed else "noop",
        "message": f"Ranking weights: {summary}",
        "lens_id": lens_id,
        "decisions": dict(outcome),
        "reasons": dict(reasons),
        "units": [
            {"unit": item.unit, "decision": item.decision, "reason": item.reason, **item.counts}
            for item in decisions
        ],
    }


def lens_has_weight_evidence(
    db: sqlite3.Connection, lens_id: str, *, now: datetime | None = None
) -> bool:
    """Whether a learner run would decide anything: a unit with state or a readable verdict.

    Reads exactly what :func:`update_lens_weights` reads (:func:`_gather_units`).
    """
    states, cards = _gather_units(db, lens_id, now=now or utcnow_aware())
    return bool(states or cards)


def schedule_weight_update(
    db: sqlite3.Connection, lens_id: str, *, parent_job_id: str | None, trigger_source: str
) -> None:
    """Queue the learner as a child of the lens refresh, after its write lock.

    Nothing is queued for a lens nobody judged, so it makes no Activity row;
    a run that changes nothing ends ``noop`` (:func:`run_weight_update`).
    """
    if not lens_has_weight_evidence(db, lens_id):
        return
    from alma.core.db_write import run_after_gate_release
    from alma.core.job_envelope import schedule_with_envelope

    def runner_factory(job_id: str):
        def runner() -> dict:
            from alma.api.deps import open_db_connection
            from alma.api.helpers import ActivityJobContext

            conn = open_db_connection()
            try:
                return run_weight_update(conn, lens_id, ctx=ActivityJobContext(job_id))
            finally:
                conn.close()

        return runner

    def fire() -> None:
        schedule_with_envelope(
            operation_key=f"{OPERATION_KEY}:{lens_id}",
            job_id_prefix="adaptive_weights",
            trigger_source=trigger_source,
            parent_job_id=parent_job_id,
            queued_message="Ranking weights: checking this lens's verdicts",
            runner_factory=runner_factory,
        )

    run_after_gate_release(fire, conn=db, label=f"adaptive weights: {lens_id}")


def lens_adaptation(
    db: sqlite3.Connection, lens_id: str, settings: dict[str, str] | None
) -> dict[str, Any]:
    """What the lens note shows: every unit whose weights moved, under the current baseline."""
    baseline = resolve_family_weights(settings)
    key = baseline_key(baseline)
    labels = {
        str(row[0]): str(row[1] or "")
        for row in db.execute(
            "SELECT id, label FROM discovery_branches WHERE lens_id = ?", (lens_id,)
        )
    }
    units = []
    for unit, state in sorted(load_unit_states(db, lens_id).items()):
        if not state.offsets or state.baseline_key != key:
            continue
        units.append(
            {
                "unit": unit,
                "label": labels.get(unit) or ("Lens-wide" if unit == "" else unit),
                "weights": resolve_family_weights(settings, theta=family_theta(state.offsets)),
                "baseline": baseline,
                "deployed_at": state.deployed_at,
                "decision": state.decision,
            }
        )
    return {"lens_id": lens_id, "adapted_units": len(units), "units": units}
