#!/usr/bin/env python3
"""Simulate synthetic users on copies of one ALMa corpus to test ranking weight policies offline.

Each synthetic user lives on its own fresh copy of the source
database, reset to a new user (no Library, no verdict, no follow, no owner
frontier, the shipped weights; the corpus and its vectors stay), and has:

- a hidden **taste**: a few centroids, each the mean direction of one random
  anchor paper's nearest neighbours in the corpus vectors; a paper's taste is
  its best cosine to any centroid;
- a **Library** of S papers drawn at random from the taste's own region (the
  ``LIBRARY_REGION`` x S best-matching papers), saved as imported papers;
- a hidden **truth**: the ``TRUTH_SIZE`` admissible works outside the Library
  that match the taste best; a card is relevant when its taste reaches the
  truth's cutoff;
- an **interaction rate** (verdicts per month, drawn per round from a Poisson
  law), a **noise** rate (each verdict flipped with that probability; the
  ``random`` control user flips with probability 0.5, so its verdicts are
  independent of its taste and no policy may gain from them) and an optional
  **drift** (from the middle round, each centroid moves halfway towards a new
  one, and the truth is drawn again) and an optional **quiet** spell (no
  verdict in the middle third of the rounds).

A round is one real refresh of the Library lens (``refresh_lens_recommendations``,
offline, with one exploration seed per round shared by every user and policy),
scored with the family weights the **weight policy** returns for that round.
The branches are built in the first round and continue afterwards, as in
ALMa. The user then looks at the persisted deck with a position bias
(position i is picked with probability proportional to 1/i, without repeats);
each card it looks at is recorded as an impression (``record_impressions``)
and gets a like or a dislike through ALMa's own Discovery action owner
(``lens_crud.mark_recommendation_action``), which rates the paper and records
the event with its lens provenance.

Measured per round, on the deck ALMa persisted (which must equal the slate
replayed from the refresh's captured input, as ``eval_replay.py`` replays it):
recall@K of the truth works not judged yet, and the same recall for every
weight set of a small oracle grid
(the shipped defaults, each family x3 and x0), rescored from the stored atoms
on the same pool. The oracle of a user is the best fixed grid point over all
rounds; regret is the oracle's recall minus the policy's. Every policy is
compared with the shipped defaults on the same users and rounds; the paired
intervals resample users (``eval_replay.compare``, the evaluator's keep gate).

Every shown card is logged with its rank, whether it filled one of the slate's
random exploration slots, its inclusion probability and its branch, as
``build_slate`` exposes them. From those, per policy: rounds until recall is
back near its pre-drift level, recall while the taste is stable, deck
diversity (mean pairwise cosine distance, branch count), the share of the deck
the defaults also show, the truth hits of the exploration cards, cumulative
unique truth finds (every arm shows the same number of cards, so this is at a
fixed exposure budget and does not collapse when an arm judged its truth
away), first-screen relevance, the weight moves, holds and rollbacks, and
the users that lose against the defaults.

Two grids (``--grid``): ``baseline`` (the step-3 baseline, small) and ``gate``
(the design's gate: wider, at least 8 users and 8 rounds). Two disjoint seed
sets (``--seeds``): ``tuning`` to choose constants and ``fresh`` to read the pass.

Usage (offline guard, local ONNX model, torch blocked as on the Raspberry Pi image):
    PYTHONPATH=$HOME/.cache/alma-124/guard EVAL_BLOCK_TORCH=1 \\
    ALMA_ONNX_MODEL_DIR=$HOME/.cache/alma-onnx/specter2-onnx-fp32 \\
    .venv/bin/python scripts/eval_sim.py --db <backup>/scholar.db --out <dir> \\
        [--work <dir>] [--grid baseline|gate] [--seeds tuning|fresh]
        [--scenario 20:high:0.1[:drift][:quiet] ...] [--users N] [--rounds N] [--policy defaults]

Point ``--db`` at a backup, never at a live database: it is opened immutable
and copied once per user and policy. Results: ``<out>/report.md`` and
``<out>/results.json``.
"""

from __future__ import annotations

import argparse
import json
import pickle
import sqlite3
import sys
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Protocol
from unittest import mock

import numpy as np

# The evaluator and the replay own the copy, the mask, the slate replay and the keep gate;
# this script sits beside them, so their folder is on sys.path.
from eval_replay import _admissible_works, candidate_work, compare, rescored_pool, run_policy
from eval_settings import (
    TRANSFORMS,
    _code_version,
    _hide_held_out,
    capture_slate_input,
    copy_database,
    fold_exploration_seed,
    isolated_env,
    library_lens_id,
    refreshed_deck,
    run_isolated,
)

REPO = Path(__file__).resolve().parents[1]
K = 50  # the Library lens deck size read back (as eval_settings --k)
TRUTH_SIZE = 50  # hidden truth works per user
CENTROIDS = 3  # taste centroids per user
NEIGHBOURS = 30  # papers averaged into one centroid
LIBRARY_REGION = 3  # the Library is drawn from the LIBRARY_REGION x S best-matching papers
ROUND_DAYS = 7  # one refresh per week
RATES_PER_MONTH = {"none": 0, "low": 10, "high": 100}
POSITION_BIAS = 1.0  # examination weight 1 / position ** POSITION_BIAS
ORACLE_UP = 3.0  # the oracle grid scales one family by this, or by 0
EPOCH = "1970-01-01 00:00:00"  # every feedback event is later than this
# Owner taste the reset removes beyond the verdicts: follows, their centroids, the accumulator.
OWNER_TASTE_TABLES = ("followed_authors", "author_centroids", "preference_profiles")
# The laptop runs ALMa from this checkout's interpreter, not the Pi image's /opt/venv.
LAPTOP_SETTINGS = {"ai.python_env_type": "system"}
DRAIN_TIMEOUT_S = 600  # a round's background work must end within this
RANDOM_NOISE = 0.5  # the random control user: a verdict flipped with even odds ignores the taste
RECOVERY_TOLERANCE = 0.05  # recall counts as recovered within this of its pre-drift mean
SCENARIO_OPTIONS = ("drift", "quiet")  # in this order after the noise
IMPRESSION = {"surface": "discovery_card", "sort_mode": "relevance"}  # how the user saw a card
DEFAULT_SCENARIOS = (
    "20:none:0.1",
    "20:low:0.1",
    "20:high:0.1",
    "150:high:0.1",
    "150:high:0.1:drift",
    "1000:low:0.1",
)
# The design's gate (step2_design_draft.md section 5): the baseline plus a big Library at
# high interaction, more noise, the random control and drift at low interaction.
GATE_SCENARIOS = (
    *DEFAULT_SCENARIOS,
    "1000:high:0.1",
    "150:high:0.3",
    "150:high:random",
    "20:low:0.1:drift",
    "150:high:0.1:quiet",
    "5:low:0.1",
)
# Grid name: (scenarios, users, rounds); --users and --rounds override the last two.
GRIDS = {"baseline": (DEFAULT_SCENARIOS, 2, 4), "gate": (GATE_SCENARIOS, 8, 8)}
# First user seed of each set. The sets never meet: tuning holds 0 .. FRESH-1, fresh the rest,
# and the round's exploration draw is shifted the same way. Tuning keeps the baseline's seeds.
SEED_SETS = {"tuning": 0, "fresh": 1_000_000}


# ── scenarios ───────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class Scenario:
    """One user state: Library size, interaction rate, verdict noise, taste drift.

    ``random`` marks the control user whose verdicts ignore its taste (noise
    :data:`RANDOM_NOISE`); ``quiet`` a user who gives no verdict in the middle
    third of the rounds (:func:`quiet_rounds`).
    """

    size: int
    rate: str
    noise: float
    drift: bool
    random: bool = False
    quiet: bool = False

    @property
    def _options(self) -> list[str]:
        """The options set, in :data:`SCENARIO_OPTIONS` order."""
        return [o for o in SCENARIO_OPTIONS if getattr(self, o)]

    @property
    def name(self) -> str:
        """A readable key, e.g. ``S150-high-n0.1-drift`` or ``S150-high-random``."""
        noise = "random" if self.random else f"n{self.noise:g}"
        return "-".join([f"S{self.size}", self.rate, noise, *self._options])

    @property
    def text(self) -> str:
        """The scenario as :func:`parse_scenario` reads it."""
        noise = "random" if self.random else f"{self.noise:g}"
        return ":".join([str(self.size), self.rate, noise, *self._options])


def parse_scenario(text: str) -> Scenario:
    """Read ``size:rate:noise[:drift][:quiet]`` (rate one of :data:`RATES_PER_MONTH`).

    The noise is a probability, or ``random`` for the control user whose
    verdicts are independent of its taste.

    Raises
    ------
    SystemExit
        On a malformed scenario.
    """
    parts = text.split(":")
    options = parts[3:]
    # Options come at most once each, in the documented order.
    if len(parts) < 3 or options != [o for o in SCENARIO_OPTIONS if o in options]:
        raise SystemExit(f"scenario {text!r}: expected size:rate:noise[:drift][:quiet]")
    random_verdicts = parts[2] == "random"
    size, rate = int(parts[0]), parts[1]
    noise = RANDOM_NOISE if random_verdicts else float(parts[2])
    if size < 1 or rate not in RATES_PER_MONTH or not 0.0 <= noise <= 1.0:
        raise SystemExit(
            f"scenario {text!r}: size >= 1, rate in {sorted(RATES_PER_MONTH)}, "
            "0 <= noise <= 1 or random"
        )
    return Scenario(size, rate, noise, "drift" in options, random_verdicts, "quiet" in options)


def user_seed(seed_set: str, user: int) -> int:
    """The seed of user ``user`` (0-based) in a seed set of :data:`SEED_SETS`."""
    return SEED_SETS[seed_set] + user


def round_seed(seed_set: str, rnd: int) -> int:
    """The exploration seed of round ``rnd``, shared by every user and policy of the set."""
    return fold_exploration_seed(SEED_SETS[seed_set] + rnd)


def drift_round(rounds: int) -> int:
    """The round (0-based) from which a drifting taste has moved: the middle one."""
    return rounds // 2


def quiet_rounds(rounds: int) -> range:
    """The rounds (0-based) of a quiet spell: the middle third."""
    return range(rounds // 3, 2 * rounds // 3)


# ── the synthetic user ──────────────────────────────────────────────────────


def taste_scores(unit: np.ndarray, centroids: np.ndarray) -> np.ndarray:
    """Each paper's taste: its best cosine to any centroid (rows are unit vectors)."""
    return (unit @ centroids.T).max(axis=1)


def make_taste(unit: np.ndarray, rng: np.random.Generator) -> np.ndarray:
    """:data:`CENTROIDS` unit centroids, each the mean direction of a random anchor's neighbours.

    Parameters
    ----------
    unit : numpy.ndarray
        Shape ``(n, d)``: the corpus vectors, unit length.
    rng : numpy.random.Generator
        Draws the anchor papers.

    Returns
    -------
    numpy.ndarray
        Shape ``(CENTROIDS, d)``, unit rows.
    """
    anchors = rng.choice(len(unit), size=CENTROIDS, replace=False)
    # Real neighbourhoods: a centroid is where a cluster of actual papers points.
    centroids = []
    for anchor in anchors:
        # The anchor's nearest papers by cosine (itself first), averaged into one direction.
        nearest = np.argsort(-(unit @ unit[anchor]), kind="stable")[:NEIGHBOURS]
        centroids.append(unit[nearest].mean(axis=0))
    centroids = np.asarray(centroids, dtype=np.float32)
    return centroids / np.linalg.norm(centroids, axis=1, keepdims=True)


def drift_taste(centroids: np.ndarray, unit: np.ndarray, rng: np.random.Generator) -> np.ndarray:
    """Each centroid moved halfway towards a freshly drawn one (the normalised sum)."""
    moved = centroids + make_taste(unit, rng)
    return moved / np.linalg.norm(moved, axis=1, keepdims=True)


def draw_library(
    paper_ids: list[str], scores: np.ndarray, size: int, rng: np.random.Generator
) -> list[str]:
    """``size`` papers drawn without repeats from the taste's region (the best ``LIBRARY_REGION`` x size).

    Raises
    ------
    SystemExit
        When the corpus is smaller than the region.
    """
    region = LIBRARY_REGION * size
    if region > len(paper_ids):
        raise SystemExit(
            f"a Library of {size} needs a region of {region} papers; the corpus has {len(paper_ids)}"
        )
    # A real Library is not the taste's very best papers only: draw it from a wider region.
    best = np.argsort(-scores, kind="stable")[:region]
    return [paper_ids[i] for i in sorted(rng.choice(best, size=size, replace=False))]


def hidden_truth(works: dict[str, float], size: int) -> tuple[set[str], float]:
    """The ``size`` best works by taste (ties by work key) and the taste of the last one.

    Raises
    ------
    SystemExit
        When fewer works are available.
    """
    if len(works) < size:
        raise SystemExit(
            f"the truth needs {size} admissible works with a vector; {len(works)} found"
        )
    best = sorted(works.items(), key=lambda item: (-item[1], item[0]))[:size]
    return {w for w, _ in best}, float(best[-1][1])


def examined_positions(n_cards: int, budget: int, rng: np.random.Generator) -> list[int]:
    """The deck positions (0-based, ascending) the user judges this round.

    Position i (1-based) is picked with probability proportional to
    1 / i ** POSITION_BIAS, without repeats: the top is looked at more often.
    """
    count = min(n_cards, budget)
    if count == 0:
        return []
    weights = 1.0 / np.arange(1, n_cards + 1) ** POSITION_BIAS
    return sorted(
        int(i) for i in rng.choice(n_cards, size=count, replace=False, p=weights / weights.sum())
    )


def verdict_budget(rate: str, rng: np.random.Generator) -> int:
    """Verdicts the user gives in one round: Poisson with the rate's mean per round."""
    return int(rng.poisson(RATES_PER_MONTH[rate] * ROUND_DAYS / 30))


def verdict(relevant: bool, noise: float, rng: np.random.Generator) -> str:
    """``like`` for a relevant card, ``dislike`` otherwise, flipped with probability ``noise``."""
    if rng.random() < noise:
        relevant = not relevant
    return "like" if relevant else "dislike"


def recall_at_k(slate: list[str], truth: set[str], judged: set[str], k: int) -> float | None:
    """Share of the truth not judged yet that the first ``k`` cards show (None when none is left).

    The denominator is capped at ``k``: a deck of k cards cannot show more.
    """
    open_truth = truth - judged
    if not open_truth:
        return None
    return len(set(slate[:k]) & open_truth) / min(k, len(open_truth))


# ── per-card log and the deck metrics ───────────────────────────────────────


def persisted_deck(conn: sqlite3.Connection, set_id: str) -> list[dict[str, Any]]:
    """The deck ALMa stored for one refresh, in rank order, with the slate's logged selection.

    Each row: the recommendation, its paper's identity, its branch, and from the
    ranking candidates the refresh logged at that position, ``exploration`` (a
    random exploration slot) and ``inclusion_probability``.
    """
    return [
        dict(row)
        for row in conn.execute(
            "SELECT r.id, r.paper_id, r.rank, r.branch_id, p.openalex_id, p.doi, p.title, p.year, "
            "rc.exploration, rc.inclusion_probability FROM recommendations r "
            "JOIN papers p ON p.id = r.paper_id "
            "LEFT JOIN discovery_ranking_candidates rc "
            "ON rc.suggestion_set_id = r.suggestion_set_id AND rc.final_position = r.rank "
            "AND rc.selected = 1 "
            "WHERE r.suggestion_set_id = ? ORDER BY r.rank",
            (set_id,),
        )
    ]


def card_log(deck: list[dict], truth: set[str]) -> list[dict[str, Any]]:
    """One record per shown card of a persisted deck (:func:`persisted_deck`).

    ``exploration`` and ``inclusion_probability`` are what the slate logged (a
    random exploration slot, and the card's marginal chance to be in the deck).
    ``band`` (core or edge) is None: the slate exposes no band yet.
    """
    return [
        {
            "rank": row["rank"],
            "recommendation_id": row["id"],
            "work": candidate_work(row),
            "paper_id": row["paper_id"],
            "branch_id": row["branch_id"] or None,
            "exploration": bool(row["exploration"]),
            "inclusion_probability": row["inclusion_probability"],
            "band": None,
            "in_truth": candidate_work(row) in truth,
        }
        for row in deck
    ]


def check_parity(persisted: list[str], replayed: list[str]) -> None:
    """Fail when the persisted deck's works differ from the replayed slate's (order included).

    Recall is read on the persisted deck and the oracle rescoring replays the
    slate: on another deck the oracle would compare something else.

    Raises
    ------
    SystemExit
        On any difference.
    """
    if persisted != replayed:
        raise SystemExit(
            f"the persisted deck ({len(persisted)} cards) differs from the replayed slate "
            f"({len(replayed)} cards)"
        )


def deck_diversity(cards: list[dict], user: dict[str, Any]) -> dict[str, Any]:
    """Mean pairwise cosine distance of the deck's cards with a vector, and its branch count.

    The distance is None when fewer than two cards have a vector.
    """
    rows = [user["row_of"][c["paper_id"]] for c in cards if c["paper_id"] in user["row_of"]]
    branches = len({c["branch_id"] for c in cards if c["branch_id"]})
    if len(rows) < 2:
        return {"distance": None, "branches": branches}
    # Unit rows: the cosine of a pair is their dot product; each pair once (upper triangle).
    unit = user["unit"][rows]
    upper = np.triu_indices(len(rows), k=1)
    return {"distance": float(np.mean(1.0 - (unit @ unit.T)[upper])), "branches": branches}


def deck_overlap(deck: list[str], reference: list[str]) -> float | None:
    """Share of ``deck``'s works that ``reference`` also shows (None for an empty deck)."""
    if not deck:
        return None
    return len(set(deck) & set(reference)) / len(deck)


def rounds_to_recover(recalls: list[float | None], drift_at: int, tolerance: float) -> int | None:
    """Rounds after the drift until recall is back within ``tolerance`` of its pre-drift mean.

    0 means the drift round itself is already back; None means it never came back
    in the rounds run (censored). A round with no truth left (None) counts as 0.
    """
    values = [r or 0.0 for r in recalls]
    level = float(np.mean(values[:drift_at])) - tolerance
    return next((k for k, r in enumerate(values[drift_at:]) if r >= level), None)


# ── weight policies and the oracle grid ─────────────────────────────────────


class WeightPolicy(Protocol):
    """Returns the family weights of the next round from the copy and the logged history.

    ``history`` holds one entry per earlier round: ``round``, ``weights``,
    ``suggestion_set_id`` and ``verdicts`` (``[recommendation id, paper id, action]``).
    """

    def __call__(self, conn: sqlite3.Connection | None, history: list[dict]) -> dict[str, float]:
        """The family weights for the next refresh."""
        ...


class ShippedDefaults:
    """The baseline: the shipped family weights, whatever happened."""

    def __call__(self, conn: sqlite3.Connection | None, history: list[dict]) -> dict[str, float]:
        """The ranker's own defaults (no settings)."""
        from alma.application.discovery.ranker import resolve_family_weights

        return resolve_family_weights(None)


POLICIES: dict[str, Callable[[], WeightPolicy]] = {"defaults": ShippedDefaults}


def oracle_grid() -> dict[str, dict[str, float]]:
    """Weight sets the oracle may pick, as multipliers on the shipped defaults.

    The defaults themselves, and each family scaled by :data:`ORACLE_UP` or 0.
    """
    from alma.application.discovery.ranker import FAMILY_SPECS

    grid: dict[str, dict[str, float]] = {"defaults": {}}
    for spec in FAMILY_SPECS:
        grid[f"{spec.key} x{ORACLE_UP:g}"] = {spec.key: ORACLE_UP}
        grid[f"{spec.key} x0"] = {spec.key: 0.0}
    return grid


def relative_multipliers(stored: dict[str, float], target: dict[str, float]) -> dict[str, float]:
    """Multipliers that turn the pool's stored weights into ``target`` (factors of 1 left out).

    Raises
    ------
    SystemExit
        When a family the pool scored at 0 must get a positive weight.
    """
    # A factor per family; exact ones are left out so the stored weights stay as they are.
    out = {}
    for family, weight in target.items():
        if stored[family] > 0:
            factor = weight / stored[family]
        elif weight > 0:
            raise SystemExit(f"the pool scored {family} at 0; it cannot be rescored to {weight}")
        else:
            factor = 1.0
        if factor != 1.0:
            out[family] = factor
    return out


def with_family_weights(weights: dict[str, float], refresh: Callable[[], Any]) -> Any:
    """Run ``refresh`` with the ranker's one weight resolver returning ``weights``.

    ALMa has no hook for a weight policy yet: the ranker resolves its family
    weights from the settings in one function, ``ranker.resolve_family_weights``,
    and this replaces it for the call only.
    """
    from alma.application.discovery import ranker

    with mock.patch.object(ranker, "resolve_family_weights", lambda settings=None: dict(weights)):
        return refresh()


# ── the copy: reset to a fresh user, Library, reactions ─────────────────────


def reset_copy(conn: sqlite3.Connection) -> dict[str, int]:
    """Turn the copy into a fresh user's ALMa on the same corpus. The caller owns the write unit.

    Every paper loses its membership and verdict through the evaluator's mask
    (``_hide_held_out`` on every paper, as of the epoch: every feedback event
    goes), the owner's frontier goes (``drop_frontier``), and so do the owner's
    follows, author centroids and preference accumulator and the stored weight
    sliders and mode (the user starts on the shipped weights).

    Returns
    -------
    dict[str, int]
        Rows changed or deleted per table.

    Raises
    ------
    SystemExit
        When a feedback event survives (one without a readable time).
    """
    from alma.application.discovery.lens_crud import upsert_setting

    # Every paper is "hidden" as of the epoch: no membership, rating, event or deck row stays.
    ids = [r[0] for r in conn.execute("SELECT id FROM papers")]
    counts = _hide_held_out(conn, ids, cut=EPOCH)
    counts.update(TRANSFORMS["drop_frontier"](conn))
    for table in OWNER_TASTE_TABLES:
        counts[table] = conn.execute(f"DELETE FROM {table}").rowcount
    counts["weight_settings"] = conn.execute(
        "DELETE FROM discovery_settings WHERE key LIKE 'weights.%' OR key = 'recommendation_mode'"
    ).rowcount
    for key, value in LAPTOP_SETTINGS.items():
        upsert_setting(conn, key, value)
    # Fail loudly if any verdict could still teach the ranker the owner's taste.
    left = conn.execute("SELECT COUNT(*) FROM feedback_events").fetchone()[0]
    if left:
        raise SystemExit(f"{left} feedback events survived the reset")
    return counts


def seed_library(conn: sqlite3.Connection, paper_ids: list[str]) -> int:
    """Save the papers as an imported Library (star value of a Save). The caller owns the write unit.

    A plain write, not the Save action: an action would schedule enrichment
    jobs that need the network, and an import is not a verdict on a card.
    """
    from alma.application.paper_actions import ACTION_RATINGS
    from alma.core.time import utcnow_iso

    marks = ",".join("?" * len(paper_ids))
    return conn.execute(
        f"UPDATE papers SET status = 'library', rating = ?, added_at = ?, added_from = 'import' "
        f"WHERE id IN ({marks})",
        [ACTION_RATINGS["add"], utcnow_iso(), *paper_ids],
    ).rowcount


def react(conn: sqlite3.Connection, decisions: list[tuple[str, int, str]]) -> None:
    """Record each examined card as seen, then apply each (recommendation id, rank, action).

    The impressions go through ALMa's impression owner (``record_impressions``,
    as the page posts them), the verdicts through the Discovery action owner.
    The caller owns the write unit (one per round, as one request would be).
    """
    from alma.application.discovery import record_impressions
    from alma.application.discovery.lens_crud import mark_recommendation_action

    record_impressions(
        conn,
        [{"recommendation_id": r, "position": rank, **IMPRESSION} for r, rank, _ in decisions],
    )
    for rec_id, _, action in decisions:
        if mark_recommendation_action(conn, rec_id, action) is None:
            raise SystemExit(f"recommendation {rec_id} is not in the copy")


def active_operations(conn: sqlite3.Connection) -> set[str]:
    """Background operations not finished yet, as Activity records them (``operation_status``)."""
    from alma.api.scheduler import _ACTIVE_STATUSES

    marks = ",".join("?" * len(_ACTIVE_STATUSES))
    return {
        r[0]
        for r in conn.execute(
            f"SELECT job_id FROM operation_status WHERE status IN ({marks})",
            sorted(_ACTIVE_STATUSES),
        )
    }


def drain_background(conn: sqlite3.Connection, before: set[str], timeout_s: float) -> float:
    """Wait until every background operation started since ``before`` has finished.

    Verdicts and refreshes schedule background work (materialised views, vector
    fetches that the offline switch defers, Health snapshots), as in ALMa. Between
    two weekly refreshes that work has long finished, and a refresh that raced it
    would read a state that depends on thread timing, so a round ends only once
    it is done.

    Returns
    -------
    float
        Seconds waited.

    Raises
    ------
    SystemExit
        When some operation is still active after ``timeout_s``.
    """
    started = time.perf_counter()
    while busy := active_operations(conn) - before:
        if time.perf_counter() - started > timeout_s:
            raise SystemExit(
                f"background operations still active after {timeout_s} s: {sorted(busy)}"
            )
        time.sleep(0.1)
    return round(time.perf_counter() - started, 1)


# ── child: one user, one policy, all rounds ─────────────────────────────────


def _streams(seed: int) -> dict[str, np.random.Generator]:
    """Independent random streams of one user, so the policy never changes the taste or Library."""
    return {
        name: np.random.default_rng([seed, i])
        for i, name in enumerate(("taste", "library", "drift", "reactions"))
    }


def build_user(conn: sqlite3.Connection, scenario: Scenario, seed: int) -> dict[str, Any]:
    """Reset the copy, draw the taste, save the Library and draw the truth.

    Returns
    -------
    dict[str, Any]
        ``unit`` and ``row_of`` (the corpus vectors), ``taste``, ``streams``,
        ``operations_before`` (Activity rows already active), ``library``,
        ``truth`` and ``cutoff``, ``reset`` (counts).
    """
    from alma.core.db_write import run_write_unit
    from alma.core.vector_blob import corpus_vector_buffer
    from alma.discovery.similarity import get_active_embedding_model

    # A fresh user on the owner's corpus: every verdict and owner trace removed first.
    reset = run_write_unit(conn, lambda: reset_copy(conn), label="eval_sim.reset")
    # The taste is drawn in the stored vector space, from the user's own random stream.
    buffer = corpus_vector_buffer(conn, get_active_embedding_model(conn))
    unit = buffer.unit_rows(np.arange(len(buffer.keys)))
    streams = _streams(seed)
    taste = make_taste(unit, streams["taste"])
    library = draw_library(
        list(buffer.keys), taste_scores(unit, taste), scenario.size, streams["library"]
    )
    run_write_unit(conn, lambda: seed_library(conn, library), label="eval_sim.library")
    # The truth is drawn after the Library is saved, so no Library work can be in it.
    user = {
        "unit": unit,
        "row_of": buffer.rows,
        "taste": taste,
        "streams": streams,
        # Rows the source left active (a copy of a live install) have no worker here.
        "operations_before": active_operations(conn),
    }
    user["truth"], user["cutoff"] = truth_of(conn, user)
    return {**user, "library": library, "reset": reset}


def paper_taste(user: dict[str, Any], paper_id: str) -> float | None:
    """The user's taste for one paper, or None without a vector."""
    row = user["row_of"].get(paper_id)
    return None if row is None else float((user["unit"][row] @ user["taste"].T).max())


def truth_of(conn: sqlite3.Connection, user: dict[str, Any]) -> tuple[set[str], float]:
    """The hidden truth among the admissible works (the deck's own admission rule) with a vector."""
    scores = taste_scores(user["unit"], user["taste"])
    works = {
        work: float(scores[user["row_of"][row["id"]]])
        for work, row in _admissible_works(conn).items()
        if row["id"] in user["row_of"]
    }
    return hidden_truth(works, TRUTH_SIZE)


def refresh_round(
    conn: sqlite3.Connection, lens_id: str, weights: dict, seed: int, rebuild: bool, pkl: Path
) -> dict:
    """One real Library lens refresh under ``weights`` with exploration seed ``seed``.

    ``rebuild`` rebuilds the lens branches (the first round, on a new Library);
    otherwise they continue as in ALMa. Returns the set id, the slate input and
    the refresh time.
    """
    from alma.application.discovery import refresh_lens_recommendations

    def refresh() -> dict | None:
        """The refresh as the scheduler runs it, with its slate input saved."""
        with capture_slate_input(pkl):
            return refresh_lens_recommendations(
                conn,
                lens_id,
                trigger_source="script",
                limit=K,
                rebuild_branches=rebuild,
                exploration_seed=seed,
            )

    # The refresh is timed alone: it is what a weight policy makes ALMa do each round.
    started = time.perf_counter()
    refreshed = with_family_weights(weights, refresh)
    return {
        "set_id": refreshed_deck(conn, lens_id, refreshed)["id"],
        # Written by this process a moment ago (capture_slate_input), never by anyone else.
        "captured": pickle.loads(pkl.read_bytes()),
        "refresh_s": round(time.perf_counter() - started, 1),
    }


def grid_recalls(
    captured: dict, served: list[str], truth: set[str], judged: set[str]
) -> dict[str, float | None]:
    """Recall@K of every oracle grid point on the same pool, rescored from its stored atoms.

    ``served`` is the slate the refresh built (its works in order): a grid point
    equal to the pool's own weights reads it instead of building it again.
    """
    from alma.application.discovery.ranker import resolve_family_weights

    # Grid points are set on the shipped defaults, then expressed against the weights the
    # pool was scored with (the policy's), since the rescoring scales the stored ones.
    defaults = resolve_family_weights(None)
    stored = captured["pool"][0]["exposure_features"]["ranking_weights"]["families"]
    out = {}
    for name, scale in oracle_grid().items():
        target = {f: w * scale.get(f, 1.0) for f, w in defaults.items()}
        multipliers = relative_multipliers(stored, target)
        works = served
        if multipliers:
            pool = rescored_pool(captured["pool"], multipliers)
            works = [candidate_work(c) for c in run_policy("current", {**captured, "pool": pool})]
        out[name] = recall_at_k(works, truth, judged, K)
    return out


def user_round(conn, user, scenario, lens_id, weights, rnd, seed, quiet, pkl, judged) -> dict:
    """Refresh, measure, then let the user react; ``judged`` gains the works it judged.

    ``quiet``: the user gives no verdict this round.
    """
    from alma.core.db_write import run_write_unit

    # Measure before the user reacts, on the persisted deck: recall, every shown card with
    # its slot, propensity and branch, and the oracle grid on the replayed pool.
    refreshed = refresh_round(conn, lens_id, weights, seed, rnd == 0, pkl)
    deck = persisted_deck(conn, refreshed["set_id"])
    cards = card_log(deck, user["truth"])
    served = [c["work"] for c in cards]
    check_parity(served, [candidate_work(c) for c in run_policy("current", refreshed["captured"])])
    record = {
        "round": rnd,
        "weights": weights,
        "suggestion_set_id": refreshed["set_id"],
        "refresh_s": refreshed["refresh_s"],
        "pool": len(refreshed["captured"]["pool"]),
        "recall": recall_at_k(served, user["truth"], judged, K),
        "grid": grid_recalls(refreshed["captured"], served, user["truth"], judged),
        "cards": cards,
        "diversity": deck_diversity(cards, user),
    }
    # The user reacts to the persisted deck, as the page shows it, in rank order.
    rng = user["streams"]["reactions"]
    # The budget is drawn every round, so a quiet spell does not shift the later draws.
    budget = verdict_budget(scenario.rate, rng)
    decisions, verdicts = [], []
    for i in examined_positions(len(deck), 0 if quiet else budget, rng):
        # A card without a vector cannot match the taste: the user finds it off-topic.
        taste = paper_taste(user, deck[i]["paper_id"])
        action = verdict(taste is not None and taste >= user["cutoff"], scenario.noise, rng)
        decisions.append((deck[i]["id"], deck[i]["rank"], action))
        verdicts.append([deck[i]["id"], deck[i]["paper_id"], action])
        judged.add(cards[i]["work"])
    # All of a round's verdicts are written in one unit, through the Discovery action owner.
    started = time.perf_counter()
    run_write_unit(conn, lambda: react(conn, decisions), label="eval_sim.react")
    record["react_s"] = round(time.perf_counter() - started, 1)
    # The week passes: whatever the refresh and the verdicts started in the background ends.
    record["drain_s"] = drain_background(conn, user["operations_before"], DRAIN_TIMEOUT_S)
    record["verdicts"] = verdicts
    record["deck"] = len(deck)
    record["quiet"] = quiet
    return record


def _progress(started: float, text: str) -> None:
    """One progress line on stderr with the seconds since ``started``."""
    print(f"[{time.perf_counter() - started:7.1f} s] {text}", file=sys.stderr, flush=True)


def run_child(spec: dict[str, Any]) -> None:
    """Runs inside the user's own process: env is set, the database is a fresh copy."""
    from alma.api.deps import init_db_schema, open_db_connection

    # Open the run's own copy and refuse anything else.
    began = time.perf_counter()
    init_db_schema()
    conn = open_db_connection()
    opened = Path(conn.execute("PRAGMA database_list").fetchone()[2]).resolve()
    if opened != Path(spec["copy"]).resolve():  # never write anything but this run's copy
        raise SystemExit(f"opened {opened}, expected the copy {spec['copy']}")
    scenario = parse_scenario(spec["scenario"])
    _progress(began, "schema ready")
    started = time.perf_counter()
    user = build_user(conn, scenario, spec["seed"])
    setup_s = round(time.perf_counter() - started, 1)
    _progress(
        began, f"user built: Library {len(user['library'])}, truth cutoff {user['cutoff']:.3f}"
    )
    # Rounds: the policy reads the history so far, the refresh serves, the user reacts.
    lens_id = library_lens_id(conn)
    policy = POLICIES[spec["policy"]]()
    judged: set[str] = set()
    history: list[dict] = []
    drift_at = drift_round(spec["rounds"]) if scenario.drift else None
    quiet = quiet_rounds(spec["rounds"]) if scenario.quiet else range(0)
    for rnd in range(spec["rounds"]):
        # Drift: from the middle round on, the taste has moved and the truth is drawn again.
        if rnd == drift_at:
            user["taste"] = drift_taste(user["taste"], user["unit"], user["streams"]["drift"])
            user["truth"], user["cutoff"] = truth_of(conn, user)
        pkl = Path(spec["result"]).with_name(f"slate_input_r{rnd}.pkl")
        weights = policy(conn, history)
        seed = round_seed(spec["seed_set"], rnd)
        history.append(
            user_round(conn, user, scenario, lens_id, weights, rnd, seed, rnd in quiet, pkl, judged)
        )
        _progress(began, f"round {rnd}: recall {history[-1]['recall']}")
    result = {
        "library": len(user["library"]),
        "setup_s": setup_s,
        "reset": user["reset"],
        "drift_round": drift_at,
        "rounds": history,
    }
    Path(spec["result"]).write_text(json.dumps(result, indent=1, default=str), encoding="utf-8")
    _progress(began, "result written")


# ── parent: orchestrate, aggregate, report ──────────────────────────────────


def run_user(args, scenario: Scenario, user: int, policy: str) -> dict[str, Any]:
    """One user under one policy on its own copy, in its own process; the record it returns."""
    # A fresh copy per run; the user's seed comes from its index in the seed set, so every
    # scenario and policy sees the same users.
    run_dir = args.work / scenario.name / f"user{user}" / policy
    copy_path = run_dir / "scholar.db"
    copy_database(args.db, copy_path)
    spec = {
        "copy": str(copy_path),
        "scenario": scenario.text,
        "seed": user_seed(args.seeds, user),
        "seed_set": args.seeds,
        "policy": policy,
        "rounds": args.rounds,
        "result": str(run_dir / "result.json"),
    }
    (run_dir / "spec.json").write_text(json.dumps(spec), encoding="utf-8")
    label = f"{scenario.name} user {user} policy {policy}"
    print(f"[{datetime.now():%H:%M:%S}] start {label}", file=sys.stderr, flush=True)
    process = run_isolated(
        Path(__file__), run_dir / "spec.json", isolated_env(run_dir, copy_path, {}), label
    )
    # A copy is 300 MB: it goes once its result is read, unless asked to keep it.
    if not args.keep_copies:
        copy_path.unlink()
    result = json.loads((run_dir / "result.json").read_text(encoding="utf-8"))
    return {
        "scenario": scenario.name,
        "user": user,
        "policy": policy,
        "seed": spec["seed"],
        "wall_s": process["wall_s"],
        **result,
    }


def _oracle(record: dict[str, Any]) -> tuple[str, list[float]]:
    """The best fixed grid point of one run over its rounds and its recall per round.

    Ties go to the shipped defaults, then to the last name in order.
    """
    # One weight set for every round (fixed), chosen on the hidden truth: an upper bound
    # for a fixed policy, not for one that may change its weights between rounds.
    names = sorted(record["rounds"][0]["grid"])
    totals = {n: sum(r["grid"][n] or 0.0 for r in record["rounds"]) for n in names}
    best = max(names, key=lambda n: (totals[n], n == "defaults", n))
    return best, [r["grid"][best] or 0.0 for r in record["rounds"]]


def _per_round(values: list[float], users: int) -> list[float]:
    """Mean over users per round, from values ordered user by user."""
    return np.asarray(values).reshape(users, -1).mean(axis=0).tolist()


def _mean(values: list[float | None]) -> float | None:
    """Mean of the values that are not None (None when none is left)."""
    kept = [v for v in values if v is not None]
    return float(np.mean(kept)) if kept else None


def _mode_metrics(runs: list[dict], defaults: list[dict]) -> dict[str, Any]:
    """What an edge-share mode is judged on, over one policy's runs (one per user, user order).

    ``recovery_rounds`` per user (drift scenarios only; None = not back),
    ``stable_recall`` (rounds before the drift, or all rounds), mean deck
    diversity and branch count, mean overlap with the defaults' deck of the same
    user and round, the exploration cards shown and their truth hits, unique truth
    finds per user and the truth share of the first screen.
    """
    from alma.application.discovery.exploration import FIRST_SCREEN_CARDS

    recovery, stable = [], []
    for run in runs:
        recalls = [r["recall"] for r in run["rounds"]]
        drift_at = run["drift_round"]
        if drift_at is not None:
            recovery.append(rounds_to_recover(recalls, drift_at, RECOVERY_TOLERANCE))
        stable += [r or 0.0 for r in recalls[:drift_at]]
    rounds = [r for run in runs for r in run["rounds"]]
    reference = [r for run in defaults for r in run["rounds"]]
    exploration = [c for r in rounds for c in r["cards"] if c["exploration"]]
    # Unique truth works shown per user over all rounds; every arm shows K cards a round.
    finds = [
        len({c["work"] for r in run["rounds"] for c in r["cards"] if c["in_truth"]}) for run in runs
    ]
    return {
        "recovery_rounds": recovery,
        "stable_recall": float(np.mean(stable)),
        "diversity_distance": _mean([r["diversity"]["distance"] for r in rounds]),
        "branches": float(np.mean([r["diversity"]["branches"] for r in rounds])),
        "overlap_with_defaults": _mean(
            [
                deck_overlap([c["work"] for c in r["cards"]], [c["work"] for c in d["cards"]])
                for r, d in zip(rounds, reference, strict=True)
            ]
        ),
        "exploration_cards": len(exploration),
        "exploration_hits": sum(c["in_truth"] for c in exploration),
        "unique_finds": float(np.mean(finds)),
        "first_screen_relevance": _mean(
            [
                (
                    float(np.mean([c["in_truth"] for c in r["cards"][:FIRST_SCREEN_CARDS]]))
                    if r["cards"]
                    else None
                )
                for r in rounds
            ]
        ),
    }


def movement(weights: list[list[dict]], defaults: dict[str, float]) -> dict[str, int]:
    """Weight moves, holds and rollbacks between consecutive rounds, from each user's weights.

    A move is a round whose weights differ from the round before; a rollback a
    move back to ``defaults``; ``moved_users`` the users with at least one move.
    """
    steps = [(a, b) for user in weights for a, b in zip(user, user[1:])]
    moves = [(a, b) for a, b in steps if a != b]
    return {
        "steps": len(steps),
        "moves": len(moves),
        "holds": len(steps) - len(moves),
        "rollbacks": sum(b == defaults for _, b in moves),
        "moved_users": sum(any(a != b for a, b in zip(u, u[1:])) for u in weights),
    }


def user_losses(runs: list[dict], defaults: list[dict]) -> dict[str, Any]:
    """Per user, the mean recall difference against the defaults: users, losing ones, worst."""
    diffs = [
        float(
            np.mean(
                [
                    (r["recall"] or 0.0) - (d["recall"] or 0.0)
                    for r, d in zip(run["rounds"], base["rounds"], strict=True)
                ]
            )
        )
        for run, base in zip(runs, defaults, strict=True)
    ]
    return {"users": len(diffs), "losing": sum(d < 0 for d in diffs), "worst": min(diffs)}


def _policy_summary(runs: list[dict], defaults: list[dict], groups: list[list[str]]) -> dict:
    """One policy's runs (one per user, in user order) against the defaults' runs of the same users.

    A round whose truth was all judged already (recall None) counts as 0.
    """
    from alma.application.discovery.ranker import resolve_family_weights

    recalls = [r["recall"] or 0.0 for run in runs for r in run["rounds"]]
    base = [r["recall"] or 0.0 for run in defaults for r in run["rounds"]]
    # The policy's own oracle: the best fixed grid point on the pools its refreshes staged.
    oracle = [x for run in runs for x in _oracle(run)[1]]
    return {
        "recall_per_round": _per_round(recalls, len(runs)),
        "regret": compare(oracle, recalls, groups),
        "vs_defaults": compare(recalls, base, groups),
        "verdicts_per_user": float(
            np.mean([sum(len(r["verdicts"]) for r in run["rounds"]) for run in runs])
        ),
        "refresh_s_mean": round(
            float(np.mean([r["refresh_s"] for run in runs for r in run["rounds"]])), 1
        ),
        "mode": _mode_metrics(runs, defaults),
        "user_losses": user_losses(runs, defaults),
        "movement": movement(
            [[r["weights"] for r in run["rounds"]] for run in runs], resolve_family_weights(None)
        ),
    }


def summarise(records: list[dict[str, Any]]) -> dict[str, Any]:
    """Per scenario and policy: recall per round, regret against the oracle, and the paired gate vs defaults.

    Units are (user, round) pairs; the group of a unit is its user, so the
    intervals resample users. The scenario's oracle row is the defaults' one.
    """
    out: dict[str, Any] = {}
    for scenario in dict.fromkeys(r["scenario"] for r in records):
        runs = [r for r in records if r["scenario"] == scenario]
        users = sorted({r["user"] for r in runs})
        # Per policy, its runs in user order (one per user).
        by_policy = {
            p: [next(r for r in runs if r["policy"] == p and r["user"] == u) for u in users]
            for p in dict.fromkeys(r["policy"] for r in runs)
        }
        # Units pair the same user and round across policies; a user is one group.
        defaults = by_policy["defaults"]
        groups = [[f"user{run['user']}"] for run in defaults for _ in run["rounds"]]
        oracle = [_oracle(run) for run in defaults]
        out[scenario] = {
            "users": len(users),
            "wall_s": round(sum(r["wall_s"] for r in runs), 1),
            "oracle": {
                "points": {str(u): point for u, (point, _) in zip(users, oracle)},
                "recall_per_round": _per_round([x for _, xs in oracle for x in xs], len(users)),
            },
            "policies": {p: _policy_summary(rs, defaults, groups) for p, rs in by_policy.items()},
        }
    return out


def _interval(cmp: dict[str, Any]) -> str:
    """A paired difference with its interval, e.g. ``+0.010 [-0.020, +0.040]``."""
    low, high = cmp["ci95"]
    return f"{cmp['diff']:+.3f} [{low:+.3f}, {high:+.3f}]"


def render(meta: dict[str, Any], scenarios: list[Scenario], summary: dict[str, Any]) -> str:
    """The markdown report: scenarios, recall per round, regret and the gate vs defaults, limits."""
    lines = [
        "# Synthetic users on the real ranker",
        "",
        f"Source: `{meta['db']}` · code `{meta['code']}` · {meta['finished']} · grid {meta['grid']} · "
        f"seed set {meta['seeds']} · {meta['users']} users x "
        f"{meta['rounds']} rounds (one refresh per {ROUND_DAYS} days) · deck K={K} · truth {TRUTH_SIZE} works · "
        f"total wall {meta['wall_s']} s",
        "",
        "Recall@K: share of the truth works not judged yet that the slate shows (denominator capped at K).",
        "Oracle: the best fixed weight set of the grid (shipped defaults, each family x"
        f"{ORACLE_UP:g} or x0) per user, rescored on the same pools. Intervals resample users.",
        "",
        "## Scenarios",
        "",
        "| scenario | Library | verdicts / month | noise | drift | quiet | users | verdicts per user | refresh s (mean) | run wall s (sum) |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    for s in scenarios:
        row = summary[s.name]
        base = row["policies"]["defaults"]
        lines.append(
            f"| {s.name} | {s.size} | {RATES_PER_MONTH[s.rate]} | {'random' if s.random else f'{s.noise:g}'} | "
            f"{'yes' if s.drift else 'no'} | {'yes' if s.quiet else 'no'} | "
            f"{row['users']} | {base['verdicts_per_user']:.1f} | {base['refresh_s_mean']} | {row['wall_s']} |"
        )
    # One row per arm and scenario, one column per round; the oracle row closes each scenario.
    lines += ["", "## Recall@K per round", ""]
    rounds = meta["rounds"]
    header = "| scenario | arm | " + " | ".join(f"round {r + 1}" for r in range(rounds)) + " |"
    lines += [header, "|---|---|" + "---|" * rounds]
    for s in scenarios:
        row = summary[s.name]
        for policy, p in row["policies"].items():
            lines.append(
                f"| {s.name} | {policy} | "
                + " | ".join(f"{x:.3f}" for x in p["recall_per_round"])
                + " |"
            )
        lines.append(
            f"| {s.name} | oracle | "
            + " | ".join(f"{x:.3f}" for x in row["oracle"]["recall_per_round"])
            + " |"
        )
    lines += [
        "",
        "## Regret and the gate against the shipped defaults",
        "",
        "| scenario | policy | regret vs oracle [95% CI] | vs defaults [95% CI] | passes | clearly worse | oracle point per user |",
        "|---|---|---|---|---|---|---|",
    ]
    for s in scenarios:
        row = summary[s.name]
        points = ", ".join(f"u{u}: {p}" for u, p in row["oracle"]["points"].items())
        for policy, p in row["policies"].items():
            gate = p["vs_defaults"]
            lines.append(
                f"| {s.name} | {policy} | {_interval(p['regret'])} | {_interval(gate)} | "
                f"{'yes' if gate['passes'] else 'no'} | {'yes' if gate['clearly_worse'] else 'no'} | {points} |"
            )
    lines += _mode_lines(scenarios, summary)
    # What a reader must not read into the numbers.
    lines += ["", "## Not modelled", ""] + [f"- {item}" for item in NOT_MODELLED] + [""]
    return "\n".join(lines)


def _number(value: float | None, digits: int = 3) -> str:
    """A rounded number, or ``-`` for None."""
    return "-" if value is None else f"{value:.{digits}f}"


def _mode_lines(scenarios: list[Scenario], summary: dict[str, Any]) -> list[str]:
    """The edge-share table: drift recovery, stable recall, deck shape, exploration, moves, losers."""
    lines = [
        "",
        "## Edge-share mode metrics",
        "",
        f"Recovery: rounds after the drift until recall is within {RECOVERY_TOLERANCE:g} of its "
        "pre-drift mean, per user (- = not back). Stable recall: rounds before the drift, or all. "
        "Distance: mean pairwise cosine distance of the deck. Overlap: share of the deck the "
        "defaults also show (same user and round). Exploration: cards in random exploration "
        "slots and their truth hits. Finds: unique truth works shown per user (same deck budget "
        "for every arm). First screen: truth share of the first cards. Moves: weight changes "
        "between rounds / steps (rollbacks to the defaults). Losing: users below the defaults "
        "(worst user's mean recall difference).",
        "",
        "| scenario | policy | recovery | stable recall | distance | branches | overlap | "
        "exploration (hits) | finds | first screen | moves / steps (rollbacks) | losing (worst) |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for s in scenarios:
        for policy, p in summary[s.name]["policies"].items():
            m, move, loss = p["mode"], p["movement"], p["user_losses"]
            recovery = ", ".join("-" if r is None else str(r) for r in m["recovery_rounds"])
            lines.append(
                f"| {s.name} | {policy} | {recovery or 'n/a'} | {_number(m['stable_recall'])} | "
                f"{_number(m['diversity_distance'])} | {m['branches']:.1f} | "
                f"{_number(m['overlap_with_defaults'])} | {m['exploration_cards']} "
                f"({m['exploration_hits']}) | {m['unique_finds']:.1f} | "
                f"{_number(m['first_screen_relevance'])} | {move['moves']} / {move['steps']} "
                f"({move['rollbacks']}) | {loss['losing']}/{loss['users']} ({loss['worst']:+.3f}) |"
            )
    return lines


NOT_MODELLED = (
    "Time does not pass: rounds run seconds apart, so recency, feedback ageing and the corpus never change between rounds. "
    "ALMa reads the time three ways (alma.core.time.utcnow, datetime.now in signal_projection, paper_signal and others, "
    "and SQLite's own clock, e.g. the feedback_events.created_at default), so no single clock can be advanced.",
    "No new papers arrive: the corpus is the copy's, with no frontier, no Feed, no imports and no network.",
    "The user only likes and dislikes deck cards: no Save, love, dismiss, reading list, follow, Feed or search; the Library never grows.",
    "Relevance is the taste's cosine on the stored vectors against one cutoff; a card without a vector is judged off-topic.",
    "Taste and truth live in the same SPECTER2 vector space the semantic family reads, which favours it; a topic, author or venue taste is not drawn.",
    "Position bias is one fixed law (1/position) and the user reads every card it picks; no fatigue, no skipping a round.",
    "The oracle rescores the pool the policy's refresh staged; it does not re-run retrieval or the staging cut under its weights.",
    "Weights reach the ranker by replacing its weight resolver for the refresh (no product hook yet); settings sliders are unused.",
    "Background work a round starts (materialised views, Health, deferred vector fetches) ends before the next refresh, as between weekly refreshes.",
    "The user sees only the cards it judges: an impression is recorded for each of them, none for the rest of the deck.",
    "No card has a core or edge band (the slate exposes none); exploration means a random exploration slot of today's slate.",
    "Every policy changes family weights only; a deck composition (edge share) arm needs a mode the slate does not expose yet.",
)


def _arguments() -> argparse.Namespace:
    """The command line, checked: the source exists and every policy is known."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--db", type=Path, required=True, help="source database (a backup); never written"
    )
    parser.add_argument(
        "--out", type=Path, required=True, help="directory for report.md and results.json"
    )
    parser.add_argument(
        "--work",
        type=Path,
        default=None,
        help="where the copies go (default ~/.cache/alma-132/sim/<time>)",
    )
    parser.add_argument(
        "--grid", choices=sorted(GRIDS), default="baseline", help="scenarios, users and rounds"
    )
    parser.add_argument(
        "--seeds",
        choices=sorted(SEED_SETS),
        default="tuning",
        help="tuning to choose constants, fresh to read the pass",
    )
    parser.add_argument(
        "--scenario",
        action="append",
        default=None,
        help="size:rate:noise[:drift][:quiet] (noise may be random), repeatable; replaces the grid's",
    )
    parser.add_argument("--users", type=int, default=None, help="users per scenario (grid's)")
    parser.add_argument("--rounds", type=int, default=None, help="refreshes per user (grid's)")
    parser.add_argument(
        "--policy",
        action="append",
        default=[],
        help=f"policy besides the defaults: {sorted(POLICIES)}",
    )
    parser.add_argument("--keep-copies", action="store_true", help="keep each run's database copy")
    parser.add_argument("--jobs", type=int, default=4, help="runs side by side (one process each)")
    args = parser.parse_args()
    args.db = args.db.expanduser().resolve()
    if not args.db.is_file():
        raise SystemExit(f"no database at {args.db}")
    unknown = sorted(set(args.policy) - set(POLICIES))
    if unknown:
        raise SystemExit(f"unknown policies {unknown} (known: {sorted(POLICIES)})")
    # The grid fills whatever the command line left open.
    scenarios, users, rounds = GRIDS[args.grid]
    args.scenario = args.scenario or list(scenarios)
    args.users = args.users or users
    args.rounds = args.rounds or rounds
    return args


def main() -> None:
    """Run every scenario x user x policy, then write the report (or run one child)."""
    # Read this checkout's package, as the evaluator does, never another installed copy.
    sys.path.insert(0, str(REPO / "src"))
    if len(sys.argv) == 3 and sys.argv[1] == "--child":
        run_child(json.loads(Path(sys.argv[2]).read_text(encoding="utf-8")))
        return
    args = _arguments()
    scenarios = [parse_scenario(s) for s in args.scenario]
    policies = ["defaults", *dict.fromkeys(p for p in args.policy if p != "defaults")]
    args.work = (
        args.work
        or Path.home() / ".cache" / "alma-132" / "sim" / datetime.now().strftime("%Y%m%d-%H%M%S")
    ).expanduser()
    started = time.perf_counter()
    # Every (scenario, user, policy) is an independent child on its own copy, so up to
    # --jobs of them run side by side; the records keep this order whatever finishes first.
    # Defaults first in every scenario: they are the reference arm of the gate.
    tasks = [(s, u, p) for s in scenarios for u in range(args.users) for p in policies]
    print(f"{len(tasks)} runs, {args.jobs} at a time", file=sys.stderr, flush=True)
    with ThreadPoolExecutor(max_workers=args.jobs) as pool:
        records = list(pool.map(lambda task: run_user(args, *task), tasks))
    # Aggregate, then write the raw records beside the report so any number can be traced.
    summary = summarise(records)
    meta = {
        "db": str(args.db),
        "code": _code_version(),
        "finished": datetime.now().isoformat(timespec="seconds"),
        "grid": args.grid,
        "seeds": args.seeds,
        "users": args.users,
        "rounds": args.rounds,
        "work": str(args.work),
        "wall_s": round(time.perf_counter() - started, 1),
    }
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "results.json").write_text(
        json.dumps({"meta": meta, "summary": summary, "records": records}, indent=1, default=str),
        encoding="utf-8",
    )
    (args.out / "report.md").write_text(render(meta, scenarios, summary), encoding="utf-8")
    print(f"report: {args.out / 'report.md'}", file=sys.stderr)


if __name__ == "__main__":
    main()
