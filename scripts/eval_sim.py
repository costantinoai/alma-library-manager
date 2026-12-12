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

The taste may also be one the vectors do not carry (``taste=``): liked authors
or venues drawn at random (``author``, ``venue``), a semantic taste mixed with
liked authors (``mixed``; ``correlated`` when those authors come from the
semantic region, so two families move together), bridge-positive (moderately
close and citation-linked to the Library) or near-noise (close but unlinked
papers disliked), ``branches`` (one centroid per branch, each with its own kind
of taste, every truth work labelled with its branch), or ``known-<family>``
(the truth is the first pool rescored with that family's weight planted up: a
policy must move towards it, and one that always holds fails by construction).
``reject=venue|author`` adds structured noise (one whole group always
disliked), ``missing=citation`` removes the citation data from the copy, and a
Library of size 0 is the cold start.

A round is one real refresh of the Library lens (``refresh_lens_recommendations``,
offline, with one exploration seed per round shared by every user and policy),
scored with the family weights the **weight policy** returns for that round.
Each round runs in its own simulated week: ALMa's one clock
(``alma.core.time.running_from``) starts round r at the run's start plus r
weeks and runs from there, the user's setup a week before round 0. The parent
picks the start once (``--start``, else its own time) and every child gets it
in its spec, so verdict ageing, recency, the learner's ISO weeks and every
stored timestamp move together, and every arm lives through the same weeks.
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

Three grids (``--grid``): ``baseline`` (the step-3 baseline, small), ``gate``
(the design's gate: wider, at least 8 users and 8 rounds, with Codex's
final-round scenarios) and ``smoke`` (every scenario the baseline lacks, one
user, two rounds). An arm (``--policy``) is a weight policy and an optional
Recommendation Mode, ``<policy>[@<mode>]``: ``defaults`` (shipped),
``defaults@explore`` (fixed edge share, baseline weights), ``product@balanced``
(the product's own weights, where a learned policy acts, composition fixed).
Two disjoint seed sets (``--seeds``): ``tuning`` to choose constants and ``fresh`` to read the pass.

Usage (offline guard, local ONNX model, torch blocked as on the Raspberry Pi image):
    PYTHONPATH=$HOME/.cache/alma-124/guard EVAL_BLOCK_TORCH=1 \\
    ALMA_ONNX_MODEL_DIR=$HOME/.cache/alma-onnx/specter2-onnx-fp32 \\
    .venv/bin/python scripts/eval_sim.py --db <backup>/scholar.db --out <dir> \\
        [--work <dir>] [--grid baseline|gate|smoke] [--seeds tuning|fresh] [--scenario 150:high:0.1:taste=author ...]
        [--users N] [--rounds N] [--policy defaults@explore ...]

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
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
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
FLAGS = ("drift", "quiet")  # scenario switches, first after the noise, in this order
# Valued scenario options after the switches, in this order (``taste=author`` and so on).
VALUED_OPTIONS = ("taste", "reject", "missing")
# What decides the user's truth and verdicts (section "the synthetic user" for each).
TASTES = ("semantic", "author", "venue", "mixed", "correlated", "bridge", "near-noise", "branches")
KNOWN_PREFIX = "known-"  # taste=known-<family>: truth from the ranker with one family planted up
GROUP_KINDS = ("author", "venue")  # groups a user may like or reject as a whole
MISSING_FAMILIES = ("citation",)  # families whose data a scenario may remove from the copy
MIN_GROUP_PAPERS = 5  # an author or venue the user may like has at least this many papers
JITTER = 0.5  # inside the same liked-group count, a paper's taste adds a draw below this
BRIDGE_BAND = (0.80, 0.97)  # semantic percentiles of a bridge paper: moderately close, not close
BRANCH_KINDS = ("semantic", "author", "venue")  # the taste of each centroid's branch, in order
BRANCH_MIN_GROUP_PAPERS = 2  # inside one branch's region, a liked group has this many papers
KNOWN_UP = ORACLE_UP  # the planted family's default weight is multiplied by this
KNOWN_MIN_SHIFT = 0.1  # recovered: the planted family's share rose by this fraction at least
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
    *(
        # Codex's final-round scenarios (tasks/132/codex/01_codex_plan.md section 5):
        # tastes the vectors do not carry, predeclared bridge and near-noise truth,
        # structured noise, correlated and missing families, a known answer, branches
        # with their own tastes, and the empty Library.
        "150:high:0.1:taste=author",
        "150:high:0.1:taste=venue",
        "150:high:0.1:taste=mixed",
        "150:high:0.1:taste=correlated",
        "150:high:0.1:taste=bridge",
        "150:high:0.1:taste=near-noise",
        "150:high:0.1:reject=venue",
        "150:high:0.1:reject=author",
        "150:high:0.1:missing=citation",
        "150:high:0.1:taste=known-citation",
        "150:high:0.1:taste=branches",
        "0:low:0.1",
    ),
)
# The smoke: every scenario the baseline lacks once, tiny (one user, two rounds).
SMOKE_SCENARIOS = tuple(s for s in GATE_SCENARIOS if s not in DEFAULT_SCENARIOS)
# Grid name: (scenarios, users, rounds); --users and --rounds override the last two.
GRIDS = {
    "baseline": (DEFAULT_SCENARIOS, 2, 4),
    "gate": (GATE_SCENARIOS, 8, 8),
    "smoke": (SMOKE_SCENARIOS, 1, 2),
}
# First user seed of each set. The sets never meet: tuning holds 0 .. FRESH-1, fresh the rest,
# and the round's exploration draw is shifted the same way. Tuning keeps the baseline's seeds.
SEED_SETS = {"tuning": 0, "fresh": 1_000_000}


# ── scenarios ───────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class Scenario:
    """One user state: Library size, interaction rate, verdict noise, then the options.

    ``random`` marks the control user whose verdicts ignore its taste (noise
    :data:`RANDOM_NOISE`); ``quiet`` a user who gives no verdict in the middle
    third of the rounds (:func:`quiet_rounds`); ``taste`` what decides its truth
    (:data:`TASTES`, or ``known-<family>``); ``reject`` a group kind of which one
    whole group is always disliked (structured noise); ``missing`` a ranker
    family whose data the copy loses.
    """

    size: int
    rate: str
    noise: float
    drift: bool
    random: bool = False
    quiet: bool = False
    taste: str = "semantic"
    reject: str | None = None
    missing: str | None = None

    @property
    def planted(self) -> str | None:
        """The planted family of a known-answer taste, else None."""
        return (
            self.taste.removeprefix(KNOWN_PREFIX) if self.taste.startswith(KNOWN_PREFIX) else None
        )

    @property
    def _options(self) -> list[tuple[str, str | None]]:
        """The options set, in order: switches (no value), then valued ones (the default taste left out)."""
        flags = [(o, None) for o in FLAGS if getattr(self, o)]
        valued = [(o, getattr(self, o)) for o in VALUED_OPTIONS]
        return flags + [(o, v) for o, v in valued if v not in (None, "semantic")]

    @property
    def name(self) -> str:
        """A readable key, e.g. ``S150-high-n0.1-drift`` or ``S150-high-n0.1-taste-author``."""
        noise = "random" if self.random else f"n{self.noise:g}"
        options = [o if v is None else f"{o}-{v}" for o, v in self._options]
        return "-".join([f"S{self.size}", self.rate, noise, *options])

    @property
    def text(self) -> str:
        """The scenario as :func:`parse_scenario` reads it."""
        noise = "random" if self.random else f"{self.noise:g}"
        options = [o if v is None else f"{o}={v}" for o, v in self._options]
        return ":".join([str(self.size), self.rate, noise, *options])


def _known_taste(taste: str) -> bool:
    """Whether ``taste`` is ``known-<family>`` with a ranker family."""
    from alma.application.discovery.ranker import FAMILY_SPECS

    family = taste.removeprefix(KNOWN_PREFIX)
    return taste.startswith(KNOWN_PREFIX) and family in {spec.key for spec in FAMILY_SPECS}


def _scenario_conflict(s: Scenario) -> str | None:
    """Why the options of ``s`` cannot go together, or None."""
    linked = s.taste in ("bridge", "near-noise")
    if s.drift and s.taste != "semantic":
        return "drift moves the taste's centroids: semantic taste only"
    if linked and s.missing == "citation":
        return f"a {s.taste} truth needs the citations"
    if (linked or s.planted) and s.size < 1:
        return f"a {s.taste} truth needs a Library"
    if s.taste == "branches" and s.size < len(BRANCH_KINDS):
        return f"branches need at least {len(BRANCH_KINDS)} Library papers"
    return None


def parse_scenario(text: str) -> Scenario:
    """Read ``size:rate:noise[:drift][:quiet][:taste=T][:reject=K][:missing=F]``.

    ``rate`` is one of :data:`RATES_PER_MONTH`; the noise is a probability, or
    ``random`` for the control user whose verdicts are independent of its
    taste. ``T`` is one of :data:`TASTES` or ``known-<ranker family>``, ``K``
    one of :data:`GROUP_KINDS`, ``F`` one of :data:`MISSING_FAMILIES`. Options
    come at most once each, in this order. A size of 0 is the empty Library.

    Raises
    ------
    SystemExit
        On a malformed scenario or options that cannot go together.
    """
    parts = text.split(":")
    usage = "size:rate:noise[:drift][:quiet][:taste=T][:reject=K][:missing=F]"
    if len(parts) < 3:
        raise SystemExit(f"scenario {text!r}: expected {usage}")
    keys, values = [], {}
    for option in parts[3:]:
        key, _, value = option.partition("=")
        keys.append(key)
        values[key] = value
    order = [*FLAGS, *VALUED_OPTIONS]
    # Each option once, in the documented order; switches without a value, the rest with one.
    if keys != sorted(set(keys), key=lambda k: order.index(k) if k in order else -1) or any(
        k not in order or (k in FLAGS) == bool(values[k]) for k in keys
    ):
        raise SystemExit(f"scenario {text!r}: expected {usage}")
    random_verdicts = parts[2] == "random"
    size, rate = int(parts[0]), parts[1]
    noise = RANDOM_NOISE if random_verdicts else float(parts[2])
    taste = values.get("taste", "semantic")
    if (
        size < 0
        or rate not in RATES_PER_MONTH
        or not 0.0 <= noise <= 1.0
        or not (taste in TASTES or _known_taste(taste))
        or values.get("reject", GROUP_KINDS[0]) not in GROUP_KINDS
        or values.get("missing", MISSING_FAMILIES[0]) not in MISSING_FAMILIES
    ):
        raise SystemExit(
            f"scenario {text!r}: size >= 0, rate in {sorted(RATES_PER_MONTH)}, 0 <= noise <= 1 "
            f"or random, taste in {list(TASTES)} or known-<family>, reject in {list(GROUP_KINDS)}, "
            f"missing in {list(MISSING_FAMILIES)}"
        )
    scenario = Scenario(
        size,
        rate,
        noise,
        "drift" in keys,
        random_verdicts,
        "quiet" in keys,
        taste,
        values.get("reject"),
        values.get("missing"),
    )
    conflict = _scenario_conflict(scenario)
    if conflict:
        raise SystemExit(f"scenario {text!r}: {conflict}")
    return scenario


def user_seed(seed_set: str, user: int) -> int:
    """The seed of user ``user`` (0-based) in a seed set of :data:`SEED_SETS`."""
    return SEED_SETS[seed_set] + user


def round_seed(seed_set: str, rnd: int) -> int:
    """The exploration seed of round ``rnd``, shared by every user and policy of the set."""
    return fold_exploration_seed(SEED_SETS[seed_set] + rnd)


def round_week(start: datetime, rnd: int) -> AbstractContextManager[None]:
    """ALMa's clock for round ``rnd`` (0-based; -1 is the user's setup): ``start`` plus ``rnd`` weeks.

    The clock runs from there at the machine's pace, so writes inside the round
    keep their order; background threads the round starts read it too.
    """
    from alma.core import time as alma_time

    return alma_time.running_from(start + timedelta(days=ROUND_DAYS * rnd))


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
    """The ``size`` best liked works by taste (ties by work key) and the taste of the last one.

    A work the taste does not like at all (-inf) is never truth.

    Raises
    ------
    SystemExit
        When fewer liked works are available.
    """
    liked = {w: t for w, t in works.items() if np.isfinite(t)}
    if len(liked) < size:
        raise SystemExit(
            f"the truth needs {size} liked admissible works with a vector; {len(liked)} found"
        )
    best = sorted(liked.items(), key=lambda item: (-item[1], item[0]))[:size]
    return {w for w, _ in best}, float(best[-1][1])


# ── tastes the vectors do not carry ─────────────────────────────────────────


def percentile(scores: np.ndarray) -> np.ndarray:
    """Each value's percentile rank in (0, 1] (ties share their mean rank; -inf ranks lowest)."""
    from scipy.stats import rankdata

    return rankdata(scores, method="average") / len(scores)


def mix(*scores: np.ndarray) -> np.ndarray:
    """A taste made of several: the mean of their percentiles, so no part's scale dominates."""
    return np.mean([percentile(s) for s in scores], axis=0)


def paper_groups(conn: sqlite3.Connection, row_of: dict[str, int], kind: str) -> list[list[str]]:
    """Per vector row, its authors (OpenAlex ids) or its venue (lower-cased), as group keys.

    Parameters
    ----------
    conn : sqlite3.Connection
        The copy.
    row_of : dict[str, int]
        Paper id to its row in the corpus vectors.
    kind : str
        ``author`` or ``venue`` (:data:`GROUP_KINDS`).

    Returns
    -------
    list[list[str]]
        One list per row, in row order; empty when the paper has none.
    """
    sql = {
        "author": "SELECT paper_id, openalex_id FROM publication_authors "
        "WHERE openalex_id IS NOT NULL AND openalex_id != ''",
        "venue": "SELECT id, lower(trim(journal)) FROM papers "
        "WHERE journal IS NOT NULL AND trim(journal) != ''",
    }[kind]
    groups: list[list[str]] = [[] for _ in range(len(row_of))]
    for paper_id, key in conn.execute(sql):
        if paper_id in row_of and key not in groups[row_of[paper_id]]:
            groups[row_of[paper_id]].append(key)
    return groups


def draw_liked(
    groups: list[list[str]],
    need: int,
    min_papers: int,
    rng: np.random.Generator,
    among: set[str] | None = None,
) -> set[str]:
    """Groups the user likes: drawn at random among those with ``min_papers`` papers (and in
    ``among`` when given), until their papers cover ``need`` rows. The draw never reads the vectors.

    Raises
    ------
    SystemExit
        When every eligible group together covers fewer than ``need`` rows.
    """
    rows_of: dict[str, set[int]] = {}
    for row, keys in enumerate(groups):
        for key in keys:
            rows_of.setdefault(key, set()).add(row)
    eligible = sorted(
        k
        for k, rows in rows_of.items()
        if len(rows) >= min_papers and (among is None or k in among)
    )
    liked: set[str] = set()
    covered: set[int] = set()
    # One eligible group after the other in a random order, until enough papers are liked.
    for i in rng.permutation(len(eligible)):
        if len(covered) >= need:
            break
        liked.add(eligible[i])
        covered |= rows_of[eligible[i]]
    if len(covered) < need:
        raise SystemExit(
            f"the liked groups cover {len(covered)} papers; the taste needs {need} "
            f"(groups with at least {min_papers} papers)"
        )
    return liked


def group_scores(groups: list[list[str]], liked: set[str], rng: np.random.Generator) -> np.ndarray:
    """Per row: how many liked groups the paper has, plus a draw below :data:`JITTER`.

    The draw orders the papers inside one count (the user likes some papers of a
    venue more than others, not by topic) and never across counts. A paper with
    no liked group is not liked at all (-inf).
    """
    counts = np.array([len(liked.intersection(keys)) for keys in groups], dtype=float)
    scores = counts + rng.uniform(0.0, JITTER, size=len(groups))
    scores[counts == 0] = -np.inf
    return scores


def citation_links(
    conn: sqlite3.Connection, paper_ids: list[str], row_of: dict[str, int]
) -> np.ndarray:
    """Per vector row, its direct citations with the papers ``paper_ids``, both ways.

    A paper citing a Library paper and one a Library paper cites both count
    (once per citation); the Library papers themselves count 0.
    """
    links = np.zeros(len(row_of))
    if not paper_ids:
        return links
    marks = ",".join("?" * len(paper_ids))
    # Outgoing: the Library cites it. Incoming: it cites a Library paper (references
    # store the cited work's number without its W).
    rows = conn.execute(
        "SELECT rp.id FROM publication_references pr "
        "JOIN papers rp ON rp.openalex_id = 'W' || pr.referenced_work_id "
        f"WHERE pr.paper_id IN ({marks}) "
        "UNION ALL SELECT pr.paper_id FROM papers lp JOIN publication_references pr "
        "ON pr.referenced_work_id = CAST(SUBSTR(lp.openalex_id, 2) AS INTEGER) "
        f"WHERE lp.id IN ({marks}) AND lp.openalex_id LIKE 'W%'",
        [*paper_ids, *paper_ids],
    ).fetchall()
    library = set(paper_ids)
    for (paper_id,) in rows:
        if paper_id in row_of and paper_id not in library:
            links[row_of[paper_id]] += 1
    return links


def bridge_scores(semantic: np.ndarray, links: np.ndarray, rng: np.random.Generator) -> np.ndarray:
    """Bridge-positive taste: liked when moderately close (:data:`BRIDGE_BAND` percentiles of
    ``semantic``) and citation-linked to the Library; more links first, a draw inside."""
    pct = percentile(semantic)
    low, high = BRIDGE_BAND
    scores = links + rng.uniform(0.0, JITTER, size=len(links))
    scores[(links == 0) | (pct < low) | (pct >= high)] = -np.inf
    return scores


def near_noise_scores(semantic: np.ndarray, links: np.ndarray) -> np.ndarray:
    """Near-noise taste: the semantic taste, but a paper with no citation link to the Library
    is not liked however close it is."""
    return np.where(links > 0, semantic, -np.inf)


def rejected_group(groups: list[list[str]], truth_rows: list[int]) -> str:
    """The group (venue or author) most frequent among the truth rows (ties by key)."""
    counts: dict[str, int] = {}
    for row in truth_rows:
        for key in groups[row]:
            counts[key] = counts.get(key, 0) + 1
    if not counts:
        raise SystemExit("no truth work has a group to reject")
    return min(counts, key=lambda k: (-counts[k], k))


def branch_taste(
    unit: np.ndarray,
    centroids: np.ndarray,
    groups: dict[str, list[list[str]]],
    size: int,
    rng: np.random.Generator,
) -> dict[str, Any]:
    """A user whose branches like different things: one region and kind per centroid.

    Region k holds the papers nearest centroid k; its kind is
    ``BRANCH_KINDS[k]``: the cosine to the centroid, or liked authors, or liked
    venues drawn among the region's own papers. A paper's taste is its
    percentile inside its region's kind (the best over regions it is in), so the
    kinds share one scale. The Library takes ``size`` papers split over the
    regions, each part from the best of its own kind.

    Parameters
    ----------
    unit : numpy.ndarray
        Shape ``(n, d)``: the corpus vectors, unit length.
    centroids : numpy.ndarray
        Shape ``(len(BRANCH_KINDS), d)``.
    groups : dict[str, list[list[str]]]
        :func:`paper_groups` per kind of :data:`GROUP_KINDS`.
    size : int
        Library size.
    rng : numpy.random.Generator
        Draws the liked groups and the Library.

    Returns
    -------
    dict[str, Any]
        ``scores`` (per row, -inf when not liked), ``region`` (per row, the
        liked paper's region, -1 otherwise) and ``library`` (rows).
    """
    shares = [
        size // len(BRANCH_KINDS) + (k < size % len(BRANCH_KINDS)) for k in range(len(BRANCH_KINDS))
    ]
    scores = np.full(len(unit), -np.inf)
    region = np.full(len(unit), -1)
    library: list[int] = []
    for k, (kind, share) in enumerate(zip(BRANCH_KINDS, shares, strict=True)):
        # The region: twice what its Library part and a truth need, nearest the centroid first.
        need = LIBRARY_REGION * share + TRUTH_SIZE
        rows = np.argsort(-(unit @ centroids[k]), kind="stable")[: 2 * need]
        if kind == "semantic":
            part = unit[rows] @ centroids[k]
        else:
            local = [groups[kind][r] for r in rows]
            part = group_scores(local, draw_liked(local, need, BRANCH_MIN_GROUP_PAPERS, rng), rng)
        liked = np.isfinite(part)
        # Percentile among the region's liked papers, so every kind reads on (0, 1].
        pct = np.full(len(rows), -np.inf)
        pct[liked] = percentile(part[liked])
        better = pct > scores[rows]
        scores[rows[better]] = pct[better]
        region[rows[better]] = k
        # The Library part: drawn from the best of this kind, never a paper another part took.
        taken = set(library)
        best = [r for r in rows[np.argsort(-part, kind="stable")] if r not in taken]
        best = best[: LIBRARY_REGION * share]
        library += [int(r) for r in rng.choice(best, size=share, replace=False)]
    return {"scores": scores, "region": region, "library": sorted(library)}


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


def judge(user: dict[str, Any], paper_id: str, noise: float, rng: np.random.Generator) -> str:
    """The user's verdict on one card: its taste against the truth cutoff, then noise, then rejection.

    A card without a vector cannot match the taste: the user finds it off-topic.
    A card of the rejected group (``user["rejected"]``, structured noise) gets a
    dislike whatever its taste; the noise draw is made anyway, so a rejection
    never shifts the later draws.
    """
    taste = paper_taste(user, paper_id)
    action = verdict(taste is not None and taste >= user["cutoff"], noise, rng)
    if user.get("rejected"):
        row = user["row_of"].get(paper_id)
        if row is not None and user["rejected"][1] in user["reject_groups"][row]:
            return "dislike"
    return action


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


def card_log(deck: list[dict], truth: set[str], selections: list[dict]) -> list[dict[str, Any]]:
    """One record per shown card of a persisted deck (:func:`persisted_deck`).

    ``exploration`` and ``inclusion_probability`` are what the slate logged (a
    random exploration slot, and the card's marginal chance to be in the deck).
    ``band`` (core or edge) and ``mode`` come from the replayed slate's
    ``_selection`` of the same position (``selections``, parity checked); a
    code tree whose slate stamps no band logs None, never a guess.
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
            "band": selection.get("band"),
            "mode": selection.get("mode"),
            "in_truth": candidate_work(row) in truth,
        }
        for row, selection in zip(deck, selections, strict=True)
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
    None leaves the weights to the product's own resolver: the slot of a learned
    policy that lives inside ALMa (ledger 132 learner), registered in
    :data:`POLICIES` by name.
    """

    def __call__(
        self, conn: sqlite3.Connection | None, history: list[dict]
    ) -> dict[str, float] | None:
        """The family weights for the next refresh, or None for the product's own."""
        ...


class ShippedDefaults:
    """The baseline: the shipped family weights, whatever happened."""

    def __call__(self, conn: sqlite3.Connection | None, history: list[dict]) -> dict[str, float]:
        """The ranker's own defaults (no settings)."""
        from alma.application.discovery.ranker import resolve_family_weights

        return resolve_family_weights(None)


class ProductWeights:
    """The product's own weights: nothing is replaced, ALMa resolves them (a learner in ALMa acts here)."""

    def __call__(self, conn: sqlite3.Connection | None, history: list[dict]) -> None:
        """None: the refresh runs with the product's resolver."""
        return None


POLICIES: dict[str, Callable[[], WeightPolicy]] = {
    "defaults": ShippedDefaults,
    "product": ProductWeights,
}
ARM_MODE = "@"  # an arm is <weight policy>[@<recommendation mode>]


def recommendation_modes() -> tuple[str, ...]:
    """The modes of the code tree's edge-share owner (``mode_policy.RECOMMENDATION_MODES``).

    Raises
    ------
    SystemExit
        When the tree has no edge-share mode: on it a mode setting would only
        reach the legacy mode reweighting, which is not the arm asked for.
    """
    try:
        from alma.application.discovery.mode_policy import RECOMMENDATION_MODES
    except ImportError as exc:
        raise SystemExit(
            "a mode arm needs the edge-share mode (alma.application.discovery.mode_policy, "
            "branch feat/132-edge-share); this code tree has none"
        ) from exc
    return tuple(RECOMMENDATION_MODES)


def parse_arm(text: str) -> tuple[str, str | None]:
    """Read ``<policy>[@<mode>]``: a weight policy of :data:`POLICIES` and an optional mode.

    ``defaults`` is the shipped arm (no mode stored, the product's default);
    ``defaults@explore`` a fixed edge share with the baseline weights;
    ``product@balanced`` the product's own (later learned) weights with the
    composition fixed; ``product@explore`` both.

    Raises
    ------
    SystemExit
        On an unknown policy or mode, or a mode on a tree without the edge-share mode.
    """
    policy, sep, mode = text.partition(ARM_MODE)
    if policy not in POLICIES:
        raise SystemExit(f"arm {text!r}: unknown policy (known: {sorted(POLICIES)})")
    if not sep:
        return policy, None
    if mode not in recommendation_modes():
        raise SystemExit(f"arm {text!r}: unknown mode (known: {list(recommendation_modes())})")
    return policy, mode


def set_mode(conn: sqlite3.Connection, mode: str) -> None:
    """Store the arm's Recommendation Mode as the product's setting. The caller owns the write unit."""
    from alma.application.discovery.lens_crud import upsert_setting

    upsert_setting(conn, "recommendation_mode", mode)


def scored_weights(captured: dict) -> dict[str, Any]:
    """The family weights the refresh scored its pool with: one set, or one per branch.

    Read from what every candidate stored (``exposure_features.ranking_weights``),
    so a policy that left the weights to the product is recorded too.
    """
    by_branch = {
        str(c.get("branch_id") or ""): c["exposure_features"]["ranking_weights"]["families"]
        for c in captured["pool"]
    }
    sets = {json.dumps(w, sort_keys=True) for w in by_branch.values()}
    return next(iter(by_branch.values())) if len(sets) == 1 else {"by_branch": by_branch}


def planted_scores(
    captured: dict, family: str, defaults: dict[str, float], row_of: dict[str, int]
) -> np.ndarray:
    """A known-answer taste: the round-0 pool rescored with ``family`` planted up.

    The target weights are the shipped ``defaults`` with ``family`` multiplied
    by :data:`KNOWN_UP`, expressed against the weights the pool was scored with.
    A paper outside the pool, or without a vector, is not liked (-inf).
    """
    stored = captured["pool"][0]["exposure_features"]["ranking_weights"]["families"]
    target = {f: w * (KNOWN_UP if f == family else 1.0) for f, w in defaults.items()}
    scores = np.full(len(row_of), -np.inf)
    for candidate in rescored_pool(captured["pool"], relative_multipliers(stored, target)):
        row = row_of.get(candidate["paper_id"])
        if row is not None:
            scores[row] = candidate["score"]
    return scores


def known_recovered(weights: list[dict], family: str, defaults: dict[str, float]) -> bool:
    """Whether a policy found the planted direction: ``family``'s share of the last round's
    weights is above its share of the ``defaults`` by :data:`KNOWN_MIN_SHIFT` (relative).

    A policy that always holds keeps the default share and cannot pass.

    Raises
    ------
    SystemExit
        On per-branch weights (:func:`scored_weights`): the planted direction is global.
    """
    last = weights[-1]
    if "by_branch" in last:
        raise SystemExit("per-branch weights: a known answer is read on one global weight set")
    share = last.get(family, 0.0) / sum(last.values())
    base = defaults[family] / sum(defaults.values())
    return share > base * (1.0 + KNOWN_MIN_SHIFT)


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


def with_family_weights(weights: dict[str, float] | None, refresh: Callable[[], Any]) -> Any:
    """Run ``refresh`` with the ranker's one weight resolver returning ``weights``.

    ALMa has no hook for a weight policy yet: the ranker resolves its family
    weights from the settings in one function, ``ranker.resolve_family_weights``,
    and this replaces it for the call only. ``None`` replaces nothing.
    """
    from alma.application.discovery import ranker

    if weights is None:
        return refresh()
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


def drop_family_data(conn: sqlite3.Connection, family: str) -> dict[str, int]:
    """Remove every input of one ranker family from the copy. The caller owns the write unit.

    ``citation``: the citation graph (``publication_references``) and every
    citation count the papers carry, so the Citation family has nothing to read.

    Returns
    -------
    dict[str, int]
        Rows deleted or changed per table.
    """
    if family != "citation":
        raise SystemExit(f"no data removal for family {family!r}")
    return {
        "publication_references": conn.execute("DELETE FROM publication_references").rowcount,
        "papers_citation_counts": conn.execute(
            "UPDATE papers SET cited_by_count = NULL, fwci = NULL, influential_citation_count = NULL, "
            "cited_by_percentile_min = NULL, cited_by_percentile_max = NULL, counts_by_year = NULL, "
            "referenced_works_count = NULL"
        ).rowcount,
    }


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


def draw_taste(
    conn: sqlite3.Connection,
    scenario: Scenario,
    unit: np.ndarray,
    row_of: dict[str, int],
    streams: dict[str, np.random.Generator],
) -> dict[str, Any]:
    """The user's taste per corpus row and the rows its Library is drawn by (see ``scenario.taste``).

    ``semantic``: the best cosine to the centroids. ``author`` / ``venue``:
    liked groups drawn at random (:func:`draw_liked`, :func:`group_scores`).
    ``mixed``: semantic and author tastes averaged (:func:`mix`), the authors
    drawn independently of the vectors; ``correlated``: the same, but the liked
    authors are drawn among the semantic region's papers, so the semantic and
    author families move together. ``bridge``, ``near-noise`` and ``known-*``
    draw the Library semantically; their taste needs it (or a pool) and comes
    later (:func:`linked_taste`, :func:`planted_scores`). ``branches``:
    :func:`branch_taste`.

    Returns
    -------
    dict[str, Any]
        ``centroids``, ``semantic`` (per row), ``scores`` (per row, the taste
        the Library is drawn by) and, for branches, ``region`` and ``library_rows``.
    """
    centroids = make_taste(unit, streams["taste"])
    semantic = taste_scores(unit, centroids)
    out: dict[str, Any] = {"centroids": centroids, "semantic": semantic, "scores": semantic}
    kind = scenario.taste
    if kind == "branches":
        groups = {k: paper_groups(conn, row_of, k) for k in GROUP_KINDS}
        branches = branch_taste(unit, centroids, groups, scenario.size, streams["library"])
        out.update(
            scores=branches["scores"],
            region=branches["region"],
            library_rows=branches["library"],
        )
    elif kind in ("author", "venue", "mixed", "correlated"):
        # Enough liked papers for the Library's region and twice the truth.
        need = LIBRARY_REGION * scenario.size + 2 * TRUTH_SIZE
        groups = paper_groups(conn, row_of, "venue" if kind == "venue" else "author")
        among = None
        if kind == "correlated":
            # Only authors of the semantic region's papers may be liked (all their papers count).
            near = np.argsort(-semantic, kind="stable")[:need]
            among = {key for row in near for key in groups[row]}
        drawn = draw_liked(groups, need, MIN_GROUP_PAPERS, streams["taste"], among)
        liked = group_scores(groups, drawn, streams["taste"])
        out["scores"] = liked if kind in ("author", "venue") else mix(semantic, liked)
    return out


def linked_taste(
    conn: sqlite3.Connection,
    kind: str,
    semantic: np.ndarray,
    library: list[str],
    row_of: dict[str, int],
    rng: np.random.Generator,
) -> np.ndarray:
    """The bridge-positive or near-noise taste, from the Library's direct citation links."""
    links = citation_links(conn, library, row_of)
    return (
        bridge_scores(semantic, links, rng)
        if kind == "bridge"
        else near_noise_scores(semantic, links)
    )


def build_user(conn: sqlite3.Connection, scenario: Scenario, seed: int) -> dict[str, Any]:
    """Reset the copy, draw the taste, save the Library and draw the truth.

    A known-answer user gets its truth from the first refresh's pool
    (``truth`` None until then, :func:`plant_truth`).

    Returns
    -------
    dict[str, Any]
        ``unit`` and ``row_of`` (the corpus vectors), ``taste`` (centroids),
        ``scores`` (taste per row), ``streams``, ``operations_before``
        (Activity rows already active), ``library``, ``truth``, ``cutoff``,
        ``truth_groups`` (branches: work to region), ``rejected`` and
        ``reject_groups`` (structured noise), ``reset`` (counts).
    """
    from alma.core.db_write import run_write_unit
    from alma.core.vector_blob import corpus_vector_buffer
    from alma.discovery.similarity import get_active_embedding_model

    # A fresh user on the owner's corpus: every verdict and owner trace removed first, and
    # the scenario's missing family's data with them.
    def reset() -> dict[str, int]:
        counts = reset_copy(conn)
        if scenario.missing:
            counts.update(drop_family_data(conn, scenario.missing))
        return counts

    reset_counts = run_write_unit(conn, reset, label="eval_sim.reset")
    # The taste is drawn in the stored vector space, from the user's own random stream.
    buffer = corpus_vector_buffer(conn, get_active_embedding_model(conn))
    unit = buffer.unit_rows(np.arange(len(buffer.keys)))
    keys = list(buffer.keys)
    streams = _streams(seed)
    drawn = draw_taste(conn, scenario, unit, buffer.rows, streams)
    if "library_rows" in drawn:
        library = [keys[r] for r in drawn["library_rows"]]
    else:
        library = draw_library(keys, drawn["scores"], scenario.size, streams["library"])
    if library:
        run_write_unit(conn, lambda: seed_library(conn, library), label="eval_sim.library")
    user = {
        "unit": unit,
        "row_of": buffer.rows,
        "taste": drawn["centroids"],
        "scores": drawn["scores"],
        "streams": streams,
        # Rows the source left active (a copy of a live install) have no worker here.
        "operations_before": active_operations(conn),
        "truth": None,
        "cutoff": None,
        "truth_groups": None,
        "rejected": None,
    }
    if scenario.taste in ("bridge", "near-noise"):
        user["scores"] = linked_taste(
            conn, scenario.taste, drawn["semantic"], library, buffer.rows, streams["taste"]
        )
    # The truth is drawn after the Library is saved, so no Library work can be in it.
    if not scenario.planted:
        user["truth"], user["cutoff"], rows = truth_of(conn, user)
        if "region" in drawn:
            user["truth_groups"] = {w: int(drawn["region"][r]) for w, r in rows.items()}
        if scenario.reject:
            # Structured noise: the group most frequent in the truth is always disliked.
            user["reject_groups"] = paper_groups(conn, buffer.rows, scenario.reject)
            group = rejected_group(user["reject_groups"], sorted(rows.values()))
            user["rejected"] = (scenario.reject, group)
    return {**user, "library": library, "reset": reset_counts}


def paper_taste(user: dict[str, Any], paper_id: str) -> float | None:
    """The user's taste for one paper (-inf when not liked at all), or None without a vector."""
    row = user["row_of"].get(paper_id)
    return None if row is None else float(user["scores"][row])


def truth_of(
    conn: sqlite3.Connection, user: dict[str, Any]
) -> tuple[set[str], float, dict[str, int]]:
    """The hidden truth among the admissible works (the deck's own admission rule) with a vector.

    Returns the truth, its cutoff and each truth work's vector row.
    """
    rows = {
        work: user["row_of"][row["id"]]
        for work, row in _admissible_works(conn).items()
        if row["id"] in user["row_of"]
    }
    truth, cutoff = hidden_truth({w: float(user["scores"][r]) for w, r in rows.items()}, TRUTH_SIZE)
    return truth, cutoff, {w: rows[w] for w in truth}


def plant_truth(
    conn: sqlite3.Connection, user: dict[str, Any], captured: dict, family: str
) -> None:
    """A known-answer user's taste and truth, from the first refresh's pool (:func:`planted_scores`)."""
    from alma.application.discovery.ranker import resolve_family_weights

    user["scores"] = planted_scores(captured, family, resolve_family_weights(None), user["row_of"])
    user["truth"], user["cutoff"], _ = truth_of(conn, user)


def refresh_round(
    conn: sqlite3.Connection,
    lens_id: str,
    weights: dict | None,
    seed: int,
    rebuild: bool,
    pkl: Path,
    empty_library: bool,
) -> dict:
    """One real Library lens refresh under ``weights`` with exploration seed ``seed``.

    ``rebuild`` rebuilds the lens branches (the first round, on a new Library);
    otherwise they continue as in ALMa. Returns the set id, the slate input and
    the refresh time. With an empty Library the refresh has no seed and writes
    no deck: ``set_id`` and ``captured`` are None and ``message`` says why; any
    other refresh without a deck fails (:func:`refreshed_deck`).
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
    refresh_s = round(time.perf_counter() - started, 1)
    if empty_library and not (refreshed or {}).get("suggestion_set_id"):
        message = str((refreshed or {}).get("message") or "no deck")
        return {"set_id": None, "captured": None, "message": message, "refresh_s": refresh_s}
    return {
        "set_id": refreshed_deck(conn, lens_id, refreshed)["id"],
        # Written by this process a moment ago (capture_slate_input), never by anyone else.
        "captured": pickle.loads(pkl.read_bytes()),
        "refresh_s": refresh_s,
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


def served_round(conn, user, refreshed: dict) -> dict[str, Any]:
    """The persisted deck of a refresh, its card log and the replayed slate (parity checked).

    No deck (an empty Library) gives empty lists.
    """
    if refreshed["set_id"] is None:
        return {"deck": [], "cards": [], "served": [], "modes": []}
    deck = persisted_deck(conn, refreshed["set_id"])
    slate = run_policy("current", refreshed["captured"])
    check_parity([candidate_work(r) for r in deck], [candidate_work(c) for c in slate])
    cards = card_log(deck, user["truth"], [c.get("_selection") or {} for c in slate])
    # The arm's mode must be the one the slate applied.
    modes = sorted({c["mode"] for c in cards if c["mode"]})
    if user["mode"] and modes and modes != [user["mode"]]:
        raise SystemExit(f"the arm set mode {user['mode']}; the slate applied {modes}")
    return {"deck": deck, "cards": cards, "served": [c["work"] for c in cards], "modes": modes}


def user_round(conn, user, scenario, lens_id, weights, rnd, seed, quiet, pkl, judged) -> dict:
    """Refresh, measure, then let the user react; ``judged`` gains the works it judged.

    ``quiet``: the user gives no verdict this round.
    """
    from alma.core.db_write import run_write_unit

    # Measure before the user reacts, on the persisted deck: recall, every shown card with
    # its slot, propensity, branch and band, and the oracle grid on the replayed pool.
    refreshed = refresh_round(conn, lens_id, weights, seed, rnd == 0, pkl, not user["library"])
    if user["truth"] is None:
        # A known-answer truth comes from the first pool the user is served.
        plant_truth(conn, user, refreshed["captured"], scenario.planted)
    shown = served_round(conn, user, refreshed)
    deck, cards, served = shown["deck"], shown["cards"], shown["served"]
    recall = recall_at_k(served, user["truth"], judged, K)
    if weights is None and refreshed["captured"]:
        # The policy left the weights to the product: record what the pool was scored with.
        weights = scored_weights(refreshed["captured"])
    record = {
        "round": rnd,
        "weights": weights,
        "suggestion_set_id": refreshed["set_id"],
        "refresh_s": refreshed["refresh_s"],
        "no_deck": refreshed.get("message"),
        "pool": len(refreshed["captured"]["pool"]) if refreshed["captured"] else 0,
        "recall": recall,
        "grid": (
            grid_recalls(refreshed["captured"], served, user["truth"], judged)
            if deck
            else dict.fromkeys(oracle_grid(), recall)
        ),
        "cards": cards,
        "modes": shown["modes"],
        "diversity": deck_diversity(cards, user),
    }
    # The user reacts to the persisted deck, as the page shows it, in rank order.
    rng = user["streams"]["reactions"]
    # The budget is drawn every round, so a quiet spell does not shift the later draws.
    budget = verdict_budget(scenario.rate, rng)
    decisions, verdicts = [], []
    for i in examined_positions(len(deck), 0 if quiet else budget, rng):
        action = judge(user, deck[i]["paper_id"], scenario.noise, rng)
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
    from alma.core.db_write import run_write_unit

    # Open the run's own copy and refuse anything else.
    began = time.perf_counter()
    start = datetime.fromisoformat(spec["start"])
    init_db_schema()
    conn = open_db_connection()
    opened = Path(conn.execute("PRAGMA database_list").fetchone()[2]).resolve()
    if opened != Path(spec["copy"]).resolve():  # never write anything but this run's copy
        raise SystemExit(f"opened {opened}, expected the copy {spec['copy']}")
    scenario = parse_scenario(spec["scenario"])
    policy_name, mode = parse_arm(spec["policy"])
    _progress(began, "schema ready")
    started = time.perf_counter()
    # The user's Library and the arm's mode are set a week before the first refresh.
    with round_week(start, -1):
        user = build_user(conn, scenario, spec["seed"])
        # The arm's composition: its mode is the product's setting on this copy.
        user["mode"] = mode
        if mode:
            run_write_unit(conn, lambda: set_mode(conn, mode), label="eval_sim.mode")
    setup_s = round(time.perf_counter() - started, 1)
    _progress(began, f"user built: Library {len(user['library'])}, truth cutoff {user['cutoff']}")
    # Rounds: the policy reads the history so far, the refresh serves, the user reacts.
    lens_id = library_lens_id(conn)
    policy = POLICIES[policy_name]()
    judged: set[str] = set()
    history: list[dict] = []
    drift_at = drift_round(spec["rounds"]) if scenario.drift else None
    quiet = quiet_rounds(spec["rounds"]) if scenario.quiet else range(0)
    for rnd in range(spec["rounds"]):
        # Drift: from the middle round on, the taste has moved and the truth is drawn again.
        if rnd == drift_at:
            user["taste"] = drift_taste(user["taste"], user["unit"], user["streams"]["drift"])
            user["scores"] = taste_scores(user["unit"], user["taste"])
            user["truth"], user["cutoff"], _ = truth_of(conn, user)
        pkl = Path(spec["result"]).with_name(f"slate_input_r{rnd}.pkl")
        seed = round_seed(spec["seed_set"], rnd)
        # The round's week: the policy, the refresh, the verdicts and their background work.
        with round_week(start, rnd):
            weights = policy(conn, history)
            history.append(
                user_round(
                    conn, user, scenario, lens_id, weights, rnd, seed, rnd in quiet, pkl, judged
                )
            )
        _progress(began, f"round {rnd}: recall {history[-1]['recall']}")
    result = {
        "start": spec["start"],
        "library": len(user["library"]),
        "setup_s": setup_s,
        "reset": user["reset"],
        "drift_round": drift_at,
        "planted": scenario.planted,
        "rejected": user["rejected"],
        "truth_groups": user["truth_groups"],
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
        "start": args.start,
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
    user and round, the exploration cards shown and their truth hits, the edge
    cards (band ``edge``) shown and their truth hits, unique truth finds per user,
    per truth group (branches: the region of each truth work) and the truth share
    of the first screen.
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
    edge = [c for r in rounds for c in r["cards"] if c.get("band") == "edge"]
    # Per truth group: the unique truth works of that group shown, averaged over users.
    by_group: dict[str, list[int]] = {}
    for run in runs:
        groups = run.get("truth_groups") or {}
        shown = {c["work"] for r in run["rounds"] for c in r["cards"] if c["in_truth"]}
        for group in sorted(set(groups.values())):
            by_group.setdefault(str(group), []).append(sum(groups.get(w) == group for w in shown))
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
        "edge_cards": len(edge),
        "edge_hits": sum(c["in_truth"] for c in edge),
        "finds_by_group": {g: float(np.mean(v)) for g, v in by_group.items()},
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
    shipped = resolve_family_weights(None)
    planted = runs[0].get("planted")
    known = (
        {
            "family": planted,
            "recovered": sum(
                known_recovered([r["weights"] for r in run["rounds"]], planted, shipped)
                for run in runs
            ),
            "users": len(runs),
        }
        if planted
        else None
    )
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
        "movement": movement([[r["weights"] for r in run["rounds"]] for run in runs], shipped),
        "known_answer": known,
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
        "| scenario | Library | verdicts / month | noise | drift | quiet | taste | rejects | missing | users | verdicts per user | refresh s (mean) | run wall s (sum) |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for s in scenarios:
        row = summary[s.name]
        base = row["policies"]["defaults"]
        lines.append(
            f"| {s.name} | {s.size} | {RATES_PER_MONTH[s.rate]} | {'random' if s.random else f'{s.noise:g}'} | "
            f"{'yes' if s.drift else 'no'} | {'yes' if s.quiet else 'no'} | {s.taste} | "
            f"{s.reject or '-'} | {s.missing or '-'} | "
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
        "(worst user's mean recall difference). Edge: cards of band edge and their truth hits "
        "(none where the slate stamps no band). Known: users whose last weights moved towards "
        "the planted family (a policy that holds cannot pass). Finds by branch: unique truth "
        "finds per taste region (branches scenario).",
        "",
        "| scenario | policy | recovery | stable recall | distance | branches | overlap | "
        "exploration (hits) | edge (hits) | finds | finds by branch | first screen | "
        "moves / steps (rollbacks) | losing (worst) | known |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for s in scenarios:
        for policy, p in summary[s.name]["policies"].items():
            m, move, loss = p["mode"], p["movement"], p["user_losses"]
            recovery = ", ".join("-" if r is None else str(r) for r in m["recovery_rounds"])
            groups = ", ".join(f"{g}: {v:.1f}" for g, v in m["finds_by_group"].items())
            known = p["known_answer"]
            known_text = (
                f"{known['recovered']}/{known['users']} ({known['family']})" if known else "-"
            )
            lines.append(
                f"| {s.name} | {policy} | {recovery or 'n/a'} | {_number(m['stable_recall'])} | "
                f"{_number(m['diversity_distance'])} | {m['branches']:.1f} | "
                f"{_number(m['overlap_with_defaults'])} | {m['exploration_cards']} "
                f"({m['exploration_hits']}) | {m['edge_cards']} ({m['edge_hits']}) | "
                f"{m['unique_finds']:.1f} | {groups or '-'} | "
                f"{_number(m['first_screen_relevance'])} | {move['moves']} / {move['steps']} "
                f"({move['rollbacks']}) | {loss['losing']}/{loss['users']} ({loss['worst']:+.3f}) | "
                f"{known_text} |"
            )
    return lines


NOT_MODELLED = (
    "Time passes only on ALMa's clock: each round is one simulated week (verdicts age, the learner sees ISO weeks), but "
    "the corpus never changes between rounds, and the copy's own papers and events keep the dates they had at --start.",
    "No new papers arrive: the corpus is the copy's, with no frontier, no Feed, no imports and no network.",
    "The user only likes and dislikes deck cards: no Save, love, dismiss, reading list, follow, Feed or search; the Library never grows.",
    "Relevance is the taste (cosine, liked authors or venues, citation links, a planted ranker score) against one cutoff; "
    "a card without a vector is judged off-topic, so the corpus of every taste is the papers with a vector.",
    "The default taste lives in the SPECTER2 space the semantic family reads, which favours it; the author, venue, bridge, "
    "near-noise and known-answer tastes do not. A topic taste is not drawn.",
    "Bridge and near-noise truth read direct citations with the Library only (no coupling, no co-citation); the known-answer "
    "truth is the first round's pool rescored, so a work the pool never held cannot be truth.",
    "Structured noise rejects one whole venue or author (the most frequent in the truth); the truth itself keeps its works.",
    "Position bias is one fixed law (1/position) and the user reads every card it picks; no fatigue, no skipping a round.",
    "The oracle rescores the pool the policy's refresh staged; it does not re-run retrieval or the staging cut under its weights.",
    "Weights reach the ranker by replacing its weight resolver for the refresh (no product hook yet); settings sliders are unused.",
    "Background work a round starts (materialised views, Health, deferred vector fetches) ends before the next refresh, as between weekly refreshes.",
    "The user sees only the cards it judges: an impression is recorded for each of them, none for the rest of the deck.",
    "A card's core or edge band is the one the slate stamped; a code tree without the edge-share mode stamps none, and "
    "exploration then means a random exploration slot of today's slate.",
    "A mode arm stores the Recommendation Mode in the copy and needs a code tree with the edge-share mode; the harness "
    "runs the product of its own checkout, so arms of different code trees run as separate grids on the same seeds.",
    "With an empty Library the Library lens has no seed: every round is the refresh's no-deck outcome.",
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
        help="size:rate:noise[:drift][:quiet][:taste=T][:reject=K][:missing=F] (noise may be random), "
        "repeatable; replaces the grid's",
    )
    parser.add_argument("--users", type=int, default=None, help="users per scenario (grid's)")
    parser.add_argument("--rounds", type=int, default=None, help="refreshes per user (grid's)")
    parser.add_argument(
        "--policy",
        action="append",
        default=[],
        help=f"arm besides the defaults, <policy>[@<mode>]; policies {sorted(POLICIES)}, "
        "modes from the code tree's edge-share mode",
    )
    parser.add_argument(
        "--start",
        default=None,
        help="ALMa's clock at round 0, naive-UTC ISO (default: now); round r is r weeks later",
    )
    parser.add_argument("--keep-copies", action="store_true", help="keep each run's database copy")
    parser.add_argument("--jobs", type=int, default=4, help="runs side by side (one process each)")
    args = parser.parse_args()
    args.db = args.db.expanduser().resolve()
    if not args.db.is_file():
        raise SystemExit(f"no database at {args.db}")
    for arm in args.policy:
        parse_arm(arm)  # fails early on an unknown policy or a mode this tree cannot set
    # The grid fills whatever the command line left open.
    scenarios, users, rounds = GRIDS[args.grid]
    args.scenario = args.scenario or list(scenarios)
    args.users = args.users or users
    args.rounds = args.rounds or rounds
    # One start for every child, so every arm and user lives through the same weeks.
    start = (
        datetime.fromisoformat(args.start)
        if args.start
        else datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
    )
    args.start = start.isoformat()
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
        "start": args.start,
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
