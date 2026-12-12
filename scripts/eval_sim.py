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
  law), a **noise** rate (each verdict flipped with that probability) and an
  optional **drift** (from the middle round, each centroid moves halfway
  towards a new one, and the truth is drawn again).

A round is one real refresh of the Library lens (``refresh_lens_recommendations``,
offline, with one exploration seed per round shared by every user and policy),
scored with the family weights the **weight policy** returns for that round.
The user then looks at the deck with a position bias (position i is picked
with probability proportional to 1/i, without repeats) and gives a like or a
dislike per card it looks at, through ALMa's own Discovery action owner
(``lens_crud.mark_recommendation_action``), which rates the paper and records
the event with its lens provenance.

Measured per round, on the slate the refresh built (replayed from its captured
input, exactly as ``eval_replay.py`` does): recall@K of the truth works not
judged yet, and the same recall for every weight set of a small oracle grid
(the shipped defaults, each family x3 and x0), rescored from the stored atoms
on the same pool. The oracle of a user is the best fixed grid point over all
rounds; regret is the oracle's recall minus the policy's. Every policy is
compared with the shipped defaults on the same users and rounds; the paired
intervals resample users (``eval_replay.compare``, the evaluator's keep gate).

Usage (offline guard, local ONNX model, torch blocked as on the Raspberry Pi image):
    PYTHONPATH=$HOME/.cache/alma-124/guard EVAL_BLOCK_TORCH=1 \\
    ALMA_ONNX_MODEL_DIR=$HOME/.cache/alma-onnx/specter2-onnx-fp32 \\
    .venv/bin/python scripts/eval_sim.py --db <backup>/scholar.db --out <dir> \\
        [--work <dir>] [--scenario 20:high:0.1[:drift] ...] [--users 2] [--rounds 4] [--policy defaults]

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
DEFAULT_SCENARIOS = (
    "20:none:0.1",
    "20:low:0.1",
    "20:high:0.1",
    "150:high:0.1",
    "150:high:0.1:drift",
    "1000:low:0.1",
)


# ── scenarios ───────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class Scenario:
    """One user state: Library size, interaction rate, verdict noise, taste drift."""

    size: int
    rate: str
    noise: float
    drift: bool

    @property
    def name(self) -> str:
        """A readable key, e.g. ``S150-high-n0.1-drift``."""
        return f"S{self.size}-{self.rate}-n{self.noise:g}" + ("-drift" if self.drift else "")


def parse_scenario(text: str) -> Scenario:
    """Read ``size:rate:noise[:drift]`` (rate one of :data:`RATES_PER_MONTH`).

    Raises
    ------
    SystemExit
        On a malformed scenario.
    """
    parts = text.split(":")
    if len(parts) not in (3, 4) or (len(parts) == 4 and parts[3] != "drift"):
        raise SystemExit(f"scenario {text!r}: expected size:rate:noise[:drift]")
    size, rate, noise = int(parts[0]), parts[1], float(parts[2])
    if size < 1 or rate not in RATES_PER_MONTH or not 0.0 <= noise <= 1.0:
        raise SystemExit(
            f"scenario {text!r}: size >= 1, rate in {sorted(RATES_PER_MONTH)}, 0 <= noise <= 1"
        )
    return Scenario(size, rate, noise, len(parts) == 4)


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


def react(conn: sqlite3.Connection, decisions: list[tuple[str, str]]) -> None:
    """Apply each (recommendation id, action) through the Discovery action owner.

    The caller owns the write unit (one per round, as one request would be).
    """
    from alma.application.discovery.lens_crud import mark_recommendation_action

    for rec_id, action in decisions:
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
    conn: sqlite3.Connection, lens_id: str, weights: dict, rnd: int, pkl: Path
) -> dict:
    """One real Library lens refresh under ``weights``; returns the set id, slate input and time."""
    from alma.application.discovery import refresh_lens_recommendations

    def refresh() -> dict | None:
        """The refresh as the scheduler runs it, with its slate input saved."""
        with capture_slate_input(pkl):
            return refresh_lens_recommendations(
                conn,
                lens_id,
                trigger_source="script",
                limit=K,
                rebuild_branches=True,
                exploration_seed=fold_exploration_seed(rnd),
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


def user_round(conn, user, scenario, lens_id, weights, rnd, pkl, judged) -> dict[str, Any]:
    """Refresh, measure, then let the user react; ``judged`` gains the works it judged."""
    from alma.core.db_write import run_write_unit

    # Measure before the user reacts: recall of this round's slate, and the oracle grid on its pool.
    refreshed = refresh_round(conn, lens_id, weights, rnd, pkl)
    served = [candidate_work(c) for c in run_policy("current", refreshed["captured"])]
    record = {
        "round": rnd,
        "weights": weights,
        "suggestion_set_id": refreshed["set_id"],
        "refresh_s": refreshed["refresh_s"],
        "pool": len(refreshed["captured"]["pool"]),
        "recall": recall_at_k(served, user["truth"], judged, K),
        "grid": grid_recalls(refreshed["captured"], served, user["truth"], judged),
    }
    # The user reacts to the persisted deck, as the page shows it, in rank order.
    deck = conn.execute(
        "SELECT r.id, r.paper_id, p.openalex_id, p.doi, p.title, p.year FROM recommendations r "
        "JOIN papers p ON p.id = r.paper_id WHERE r.suggestion_set_id = ? ORDER BY r.rank",
        (refreshed["set_id"],),
    ).fetchall()
    rng = user["streams"]["reactions"]
    decisions, verdicts = [], []
    for i in examined_positions(len(deck), verdict_budget(scenario.rate, rng), rng):
        # A card without a vector cannot match the taste: the user finds it off-topic.
        taste = paper_taste(user, deck[i]["paper_id"])
        action = verdict(taste is not None and taste >= user["cutoff"], scenario.noise, rng)
        decisions.append((deck[i]["id"], action))
        verdicts.append([deck[i]["id"], deck[i]["paper_id"], action])
        judged.add(candidate_work(dict(deck[i])))
    # All of a round's verdicts are written in one unit, through the Discovery action owner.
    started = time.perf_counter()
    run_write_unit(conn, lambda: react(conn, decisions), label="eval_sim.react")
    record["react_s"] = round(time.perf_counter() - started, 1)
    # The week passes: whatever the refresh and the verdicts started in the background ends.
    record["drain_s"] = drain_background(conn, user["operations_before"], DRAIN_TIMEOUT_S)
    record["verdicts"] = verdicts
    record["deck"] = len(deck)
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
    for rnd in range(spec["rounds"]):
        # Drift: from the middle round on, the taste has moved and the truth is drawn again.
        if scenario.drift and rnd == spec["rounds"] // 2:
            user["taste"] = drift_taste(user["taste"], user["unit"], user["streams"]["drift"])
            user["truth"], user["cutoff"] = truth_of(conn, user)
        pkl = Path(spec["result"]).with_name(f"slate_input_r{rnd}.pkl")
        weights = policy(conn, history)
        history.append(user_round(conn, user, scenario, lens_id, weights, rnd, pkl, judged))
        _progress(began, f"round {rnd}: recall {history[-1]['recall']}")
    result = {
        "library": len(user["library"]),
        "setup_s": setup_s,
        "reset": user["reset"],
        "rounds": history,
    }
    Path(spec["result"]).write_text(json.dumps(result, indent=1, default=str), encoding="utf-8")
    _progress(began, "result written")


# ── parent: orchestrate, aggregate, report ──────────────────────────────────


def run_user(args, scenario: Scenario, user: int, policy: str) -> dict[str, Any]:
    """One user under one policy on its own copy, in its own process; the record it returns."""
    # A fresh copy per run; the user's seed is its index, so every scenario and policy
    # sees the same users.
    run_dir = args.work / scenario.name / f"user{user}" / policy
    copy_path = run_dir / "scholar.db"
    copy_database(args.db, copy_path)
    spec = {
        "copy": str(copy_path),
        "scenario": f"{scenario.size}:{scenario.rate}:{scenario.noise:g}"
        + (":drift" if scenario.drift else ""),
        "seed": user,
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


def _policy_summary(runs: list[dict], defaults: list[dict], groups: list[list[str]]) -> dict:
    """One policy's runs (one per user, in user order) against the defaults' runs of the same users.

    A round whose truth was all judged already (recall None) counts as 0.
    """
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
        f"Source: `{meta['db']}` · code `{meta['code']}` · {meta['finished']} · {meta['users']} users x "
        f"{meta['rounds']} rounds (one refresh per {ROUND_DAYS} days) · deck K={K} · truth {TRUTH_SIZE} works · "
        f"total wall {meta['wall_s']} s",
        "",
        "Recall@K: share of the truth works not judged yet that the slate shows (denominator capped at K).",
        "Oracle: the best fixed weight set of the grid (shipped defaults, each family x"
        f"{ORACLE_UP:g} or x0) per user, rescored on the same pools. Intervals resample users.",
        "",
        "## Scenarios",
        "",
        "| scenario | Library | verdicts / month | noise | drift | users | verdicts per user | refresh s (mean) | run wall s (sum) |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for s in scenarios:
        row = summary[s.name]
        base = row["policies"]["defaults"]
        lines.append(
            f"| {s.name} | {s.size} | {RATES_PER_MONTH[s.rate]} | {s.noise:g} | {'yes' if s.drift else 'no'} | "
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
    # What a reader must not read into the numbers.
    lines += ["", "## Not modelled", ""] + [f"- {item}" for item in NOT_MODELLED] + [""]
    return "\n".join(lines)


NOT_MODELLED = (
    "Time does not pass: rounds run seconds apart, so recency, feedback ageing and the corpus never change between rounds.",
    "No new papers arrive: the corpus is the copy's, with no frontier, no Feed, no imports and no network.",
    "The user only likes and dislikes deck cards: no Save, love, dismiss, reading list, follow, Feed or search; the Library never grows.",
    "Relevance is the taste's cosine on the stored vectors against one cutoff; a card without a vector is judged off-topic.",
    "Taste and truth live in the same SPECTER2 vector space the semantic family reads, which favours it; a topic, author or venue taste is not drawn.",
    "Position bias is one fixed law (1/position) and the user reads every card it picks; no fatigue, no skipping a round.",
    "The oracle rescores the pool the policy's refresh staged; it does not re-run retrieval or the staging cut under its weights.",
    "Weights reach the ranker by replacing its weight resolver for the refresh (no product hook yet); settings sliders are unused.",
    "Background work a round starts (materialised views, Health, deferred vector fetches) ends before the next refresh, as between weekly refreshes.",
    "Recall is read on the slate replayed from the captured input (equal to the stored slate), not on the persisted deck rows.",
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
        "--scenario", action="append", default=None, help="size:rate:noise[:drift], repeatable"
    )
    parser.add_argument(
        "--users", type=int, default=2, help="synthetic users per scenario (seeds 0..n-1)"
    )
    parser.add_argument("--rounds", type=int, default=4, help="refreshes per user")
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
    return args


def main() -> None:
    """Run every scenario x user x policy, then write the report (or run one child)."""
    # Read this checkout's package, as the evaluator does, never another installed copy.
    sys.path.insert(0, str(REPO / "src"))
    if len(sys.argv) == 3 and sys.argv[1] == "--child":
        run_child(json.loads(Path(sys.argv[2]).read_text(encoding="utf-8")))
        return
    args = _arguments()
    scenarios = [parse_scenario(s) for s in args.scenario or DEFAULT_SCENARIOS]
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
