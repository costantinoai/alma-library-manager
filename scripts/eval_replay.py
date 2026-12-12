#!/usr/bin/env python3
"""Replay the Discovery pools an ``eval_settings.py`` run stored, offline: parity, funnel, policies, baselines.

Ledger 130. ``eval_settings.py`` keeps, per run,
the database after the refresh (``scholar.db``, with ``--keep-copies``), the masked
inputs before it (``pre_refresh.db``) and the exact input of the slate call
(``slate_input.pkl``). This tool reads them and refreshes nothing:

1. **Parity.** Every staged row's score is recomputed from its stored atoms,
   weights and calibration (``ranker.repaired_prior_score``) and must equal the
   stored ``prior_score``; the staged order must follow the score; the real
   ``build_slate`` replayed on the captured input must give the stored slate
   (positions and exploration flags by candidate key); the persisted deck must
   be the selected rows in position order. Any failure stops the tool.
2. **Funnel per target work:** found by which retrievers, staged, admitted (or
   the admission rule that dropped it), its rank by score among the admitted,
   its slate position, persisted; and for a target the deck lost, whether the
   slate or the score lost it (paired replays below).
3. **Slate policies** on the same captured pool through the real slate
   functions: current, relevance-only (serving order, first K), no branch
   floors, no safety caps, no MMR diversity, no exploration.
4. **Score ablations:** each family's weight set to zero in turn (the others
   renormalised as the ranker does), relevance-only top K.
5. **Native baselines** on ``pre_refresh.db`` with the lens's own seeds and the
   deck's admission rule, top K works each: field-weighted BM25 (SQLite FTS5)
   on the lexical lane's own query terms, direct seed-support references, and
   exact cosine to the seed vectors (nearest seed; seed centroid).

Every variant in one evaluation directory is read as a repeat of one arm. A
target work's outcome is its hit rate over the repeats; arms are compared with
``diagnostics_stats.paired_cluster_bootstrap`` over the fold's groups
(manuscripts or import batches). ``--against <dir>`` compares the deck of this
directory with another's (the keep gate: a mean gain >= 0 keeps a change; an
interval wholly below 0 is "clearly worse", the only verdict that stops a
correctness fix).

Usage:
    PYTHONPATH=src .venv/bin/python scripts/eval_replay.py --runs <eval out dir> --out <dir> \\
        [--against <baseline eval out dir>] [--no-baselines]
"""

from __future__ import annotations

import argparse
import copy
import dataclasses
import functools
import json
import pickle
import sqlite3
import sys
from collections import Counter
from pathlib import Path
from typing import Any
from unittest import mock

import numpy as np

# The evaluator's one work identity; this script sits beside it, so its folder is on sys.path.
from eval_settings import library_lens_id, work_key

REPO = Path(__file__).resolve().parents[1]
FIRST_SCREEN = 20
# Native baselines, frozen before any outcome was read.
BM25_TITLE_WEIGHT = 2.0
BM25_ABSTRACT_WEIGHT = 1.0
BM25_PER_QUERY = 25
RRF_K = 60


# ── loading ─────────────────────────────────────────────────────────────────


def load_runs(out_dir: Path) -> list[dict[str, Any]]:
    """Every run of an evaluation directory, with its files.

    Parameters
    ----------
    out_dir : Path
        The ``--out`` directory of ``eval_settings.py`` (holds ``results.json``).

    Returns
    -------
    list[dict[str, Any]]
        Per run: ``variant``, ``fold``, ``dir``, ``result`` (the child's
        result) and ``spec``.
    """
    results = json.loads((out_dir / "results.json").read_text(encoding="utf-8"))
    work = Path(results["meta"]["work"])
    runs = []
    for variant, folds in results["runs"].items():
        for fold, result in enumerate(folds):
            run_dir = work / f"{variant}.fold{fold}"
            if result.get("lens_error"):
                raise SystemExit(f"{run_dir}: the refresh failed ({result['lens_error']})")
            runs.append(
                {
                    "variant": variant,
                    "fold": fold,
                    "dir": run_dir,
                    "result": result,
                    "spec": json.loads((run_dir / "spec.json").read_text(encoding="utf-8")),
                }
            )
    return runs


def candidate_work(candidate: dict) -> str:
    """The work identity of a pool candidate (the evaluator's ``work_key``)."""
    return work_key(
        candidate.get("openalex_id"),
        candidate.get("doi"),
        candidate.get("title"),
        str(candidate.get("paper_id") or candidate.get("candidate_key") or ""),
        year=candidate.get("year"),
    )


def run_set(conn: sqlite3.Connection, result: dict) -> str:
    """The suggestion set the run's refresh returned, as the run recorded it.

    Parameters
    ----------
    conn : sqlite3.Connection
        The run's own copy, read-only.
    result : dict
        The run's ``result.json``.

    Returns
    -------
    str
        The set id.

    Raises
    ------
    SystemExit
        When the run recorded no set id, or the copy does not hold it.
    """
    set_id = result.get("suggestion_set_id")
    if not set_id:
        raise SystemExit(
            "the run recorded no suggestion set id: rerun it with the current evaluator"
        )
    if conn.execute("SELECT 1 FROM suggestion_sets WHERE id = ?", (set_id,)).fetchone() is None:
        raise SystemExit(f"suggestion set {set_id!r} is not in the run's copy")
    return set_id


# ── 1. parity ───────────────────────────────────────────────────────────────


def score_parity(conn: sqlite3.Connection, set_id: str) -> dict[str, int]:
    """Recompute every staged score from its stored atoms and check the staged order.

    Raises
    ------
    SystemExit
        On any score that differs, or a staged row ranked above a higher score.
    """
    from alma.application.discovery.calibration import ScoringCalibration
    from alma.application.discovery.ranker import repaired_prior_score

    rows = conn.execute(
        "SELECT fused_rank, prior_score, reward_features, exposure_features "
        "FROM discovery_ranking_candidates WHERE suggestion_set_id = ? ORDER BY fused_rank",
        (set_id,),
    ).fetchall()
    previous = float("inf")
    for fused_rank, stored, reward, exposure in rows:
        weights = json.loads(exposure)["ranking_weights"]
        score, _ = repaired_prior_score(
            json.loads(reward),
            weights=weights["families"],
            calibration=ScoringCalibration.from_dict(weights["calibration"]),
        )
        if score != stored:
            raise SystemExit(f"staged row {fused_rank}: rescored {score} != stored {stored}")
        if stored > previous:
            raise SystemExit(f"staged row {fused_rank} scores above the row before it")
        previous = stored
    return {"staged_rows": len(rows)}


def slate_parity(conn: sqlite3.Connection, set_id: str, captured: dict) -> list[dict]:
    """Replay the real slate on the captured input; it must give the stored selection.

    Returns
    -------
    list[dict]
        The replayed slate, in position order.

    Raises
    ------
    SystemExit
        When a candidate's position or exploration flag differs from the stored one.
    """
    slate = run_policy("current", captured)
    stored = {
        key: (position, bool(exploration))
        for key, position, exploration in conn.execute(
            "SELECT candidate_key, final_position, exploration FROM discovery_ranking_candidates "
            "WHERE suggestion_set_id = ? AND selected = 1",
            (set_id,),
        )
    }
    replayed = {
        str(c["candidate_key"]): (c["_selection"]["final_position"], c["_selection"]["exploration"])
        for c in slate
    }
    if replayed != stored:
        diff = sorted(set(replayed.items()) ^ set(stored.items()))[:5]
        raise SystemExit(f"replayed slate differs from the stored one, e.g. {diff}")
    return slate


def persisted_parity(conn: sqlite3.Connection, set_id: str) -> dict[str, int]:
    """The deck rows must be the selected staged rows in position order; drops are counted.

    Raises
    ------
    SystemExit
        When a deck row is not a selected row, or the order differs.
    """
    deck = [
        r[0]
        for r in conn.execute(
            "SELECT paper_id FROM recommendations WHERE suggestion_set_id = ? ORDER BY rank",
            (set_id,),
        )
    ]
    selected = [
        r[0]
        for r in conn.execute(
            "SELECT paper_id FROM discovery_ranking_candidates WHERE suggestion_set_id = ? "
            "AND selected = 1 ORDER BY final_position",
            (set_id,),
        )
    ]
    kept = [pid for pid in selected if pid in set(deck)]
    if kept != deck:
        raise SystemExit("the persisted deck is not the selected rows in position order")
    return {
        "deck": len(deck),
        "selected": len(selected),
        "dropped_at_save": len(selected) - len(deck),
    }


# ── 3. slate policies ───────────────────────────────────────────────────────


def run_policy(name: str, captured: dict) -> list[dict]:
    """One slate policy on a fresh copy of the captured pool, through the real slate functions.

    Parameters
    ----------
    name : str
        One of :data:`POLICIES`.
    captured : dict
        ``pool`` (admitted candidates in serving order) and ``kwargs`` of the call.

    Returns
    -------
    list[dict]
        The slate in position order; each card carries ``_selection``.
    """
    from alma.application.discovery import exploration

    pool = copy.deepcopy(captured["pool"])
    kwargs = dict(captured["kwargs"])
    if name == "relevance_only":
        # The serving order is the score order (stable sort by score alone).
        slate = pool[: max(1, int(kwargs["limit"]))]
        for position, card in enumerate(slate, start=1):
            card["_selection"] = {"final_position": position, "exploration": False}
        return slate
    patches = {
        "current": [],
        "no_floor": [],
        "no_caps": [mock.patch.object(exploration, "_would_exceed_caps", lambda *a, **k: False)],
        "no_mmr": [
            mock.patch.object(
                exploration, "_mmr", functools.partial(exploration._mmr, diversity=0.0)
            )
        ],
        "no_exploration": [],
    }[name]
    if name == "no_floor":
        kwargs["floor_branch_ids"] = ()
    if name == "no_exploration":
        # No edge slots: the whole deck is the core reservation.
        kwargs["policy"] = dataclasses.replace(kwargs["policy"], edge_share=0.0)
    for patch in patches:
        patch.start()
    try:
        slate, _summary = exploration.build_slate(pool, **kwargs)
    finally:
        for patch in patches:
            patch.stop()
    return slate


POLICIES = ("current", "relevance_only", "no_floor", "no_caps", "no_mmr", "no_exploration")


def slate_metrics(
    slate: list[dict], targets: set[str], floor_branches: list[str]
) -> dict[str, Any]:
    """What a slate shows: target hits by position, fill, duplicates, branches, redundancy.

    Parameters
    ----------
    slate : list[dict]
        Cards in position order.
    targets : set[str]
        Target work keys.
    floor_branches : list[str]
        The active branches the slate was asked to keep.

    Returns
    -------
    dict[str, Any]
        ``hits`` (work → best position), ``fill``, ``duplicate_works``,
        ``branches_empty`` and ``branches_empty_first_screen`` (active branches
        with no card in the slate / first screen), ``redundancy`` (mean pairwise
        slate similarity, the slate's own measure).
    """
    from alma.application.discovery.exploration import _similarity

    works = [candidate_work(c) for c in slate]
    hits: dict[str, int] = {}
    for position, work in enumerate(works, start=1):
        if work in targets:
            hits.setdefault(work, position)
    branches = Counter(str(c.get("branch_id") or "") for c in slate)
    first = Counter(str(c.get("branch_id") or "") for c in slate[:FIRST_SCREEN])
    pairs = [_similarity(a, b) for i, a in enumerate(slate) for b in slate[i + 1 :]]
    return {
        "hits": hits,
        "fill": len(slate),
        "duplicate_works": len(works) - len(set(works)),
        "branches_empty": sum(1 for b in floor_branches if not branches[b]),
        "branches_empty_first_screen": sum(1 for b in floor_branches if not first[b]),
        "redundancy": round(float(np.mean(pairs)), 4) if pairs else 0.0,
    }


# ── 4. score ablations ──────────────────────────────────────────────────────


def rescored_pool(pool: list[dict], multipliers: dict[str, float]) -> list[dict]:
    """The pool rescored from its stored atoms under scaled family weights, best first.

    Each family named in ``multipliers`` has its stored weight multiplied (0 is
    the ablation); the weights are then renormalised to sum to 1, as
    ``resolve_family_weights`` does. No multiplier keeps the stored weights
    as they are. Ties keep the serving order (a stable sort).

    Parameters
    ----------
    pool : list[dict]
        Admitted candidates with ``reward_features`` and ``exposure_features``.
    multipliers : dict[str, float]
        Family key to the factor its stored weight is multiplied by.

    Returns
    -------
    list[dict]
        Copies of the candidates with their new ``score``, best first.
    """
    from alma.application.discovery.calibration import ScoringCalibration
    from alma.application.discovery.ranker import repaired_prior_score

    rescored = []
    for candidate in pool:
        weights = candidate["exposure_features"]["ranking_weights"]
        families = dict(weights["families"])
        if multipliers:
            families = {k: v * multipliers.get(k, 1.0) for k, v in families.items()}
            total = sum(families.values())
            families = {k: v / total for k, v in families.items()}
        score, _ = repaired_prior_score(
            candidate["reward_features"],
            weights=families,
            calibration=ScoringCalibration.from_dict(weights["calibration"]),
        )
        rescored.append({**candidate, "score": score})
    return sorted(rescored, key=lambda c: -c["score"])


FAMILIES = (
    "semantic",
    "topic",
    "retrieval",
    "author",
    "lexical",
    "recency",
    "citation",
    "feedback",
    "preference",
    "venue",
)


# ── 2. funnel per target ────────────────────────────────────────────────────


def admission_reason(conn: sqlite3.Connection, paper_ids: list[str]) -> str:
    """Why the deck's admission loop dropped a staged target, read on the pre-refresh state.

    The same predicates the loop applies, in its order: component, work type,
    lifecycle; anything else was a duplicate row or an earlier action.
    """
    from alma.core.components import classify_component
    from alma.core.sql_helpers import is_admissible_candidate
    from alma.openalex.work_types import is_proposed_work_type

    rows = conn.execute(
        f"SELECT doi, work_type, component_type, status, rating, reading_status FROM papers "
        f"WHERE id IN ({','.join('?' * len(paper_ids))})",
        paper_ids,
    ).fetchall()
    if any(r[2] or classify_component(r[0], r[1])[0] for r in rows):
        return "component"
    if any(not is_proposed_work_type(r[1]) for r in rows):
        return "work type"
    if any(not is_admissible_candidate(r[3], r[4], r[5], collection_lens=False) for r in rows):
        return "lifecycle"
    return "duplicate or actioned"


def target_funnel(
    run: dict,
    captured: dict,
    shown: dict[str, dict],
    ablated: dict[str, set[str]],
    pre: sqlite3.Connection,
) -> list[dict[str, Any]]:
    """Per target work: found → staged → admitted → score rank → slate → persisted, and what lost it.

    A target admitted but not shown is lost by the **slate** when the
    relevance-only slate shows it (with the single policies that would have
    shown it), else by the **score** (with the families whose zero weight would
    have put it in the relevance-only top K: a cutoff crossing, not a share of
    points). Joint effects are not split further.
    """
    pool_rank: dict[str, int] = {}
    for rank, candidate in enumerate(captured["pool"], start=1):
        pool_rank.setdefault(candidate_work(candidate), rank)
    out = []
    for held in run["result"]["held_out"]:
        work = held["work"]
        entry = {
            "work": work,
            "found_by": held["found_by"],
            "staged": held["staged"],
            "admitted": work in pool_rank,
            "score_rank": pool_rank.get(work),
            "position": shown["current"]["hits"].get(work),
            "persisted_rank": held["rank"],
            "explored": held["explored"],
        }
        if held["staged"] and work not in pool_rank:
            entry["lost_by"] = "admission: " + admission_reason(pre, held["paper_ids"])
        elif work in pool_rank and entry["position"] is None:
            if work in shown["relevance_only"]["hits"]:
                restoring = [p for p in POLICIES[2:] if work in shown[p]["hits"]]
                entry["lost_by"] = "slate" + (
                    f" ({', '.join(restoring)})" if restoring else " (joint)"
                )
            else:
                families = [f for f in FAMILIES if work in ablated[f]]
                entry["lost_by"] = "score" + (f" ({', '.join(families)})" if families else "")
        out.append(entry)
    return out


# ── 5. native baselines ─────────────────────────────────────────────────────


def _admissible_works(conn: sqlite3.Connection) -> dict[str, dict]:
    """Corpus papers the Library deck may show, one row per work (the first by id).

    The lanes' own gate (unjudged, standalone) plus the deck's admission rule and
    the proposed work types.
    """
    from alma.core.sql_helpers import admissible_candidate_sql, standalone_paper_sql
    from alma.openalex.work_types import is_proposed_work_type

    rows = conn.execute(
        "SELECT id, openalex_id, doi, title, year, abstract, work_type FROM papers p "
        f"WHERE {admissible_candidate_sql('p', collection_lens=False)} AND {standalone_paper_sql('p')} "
        "ORDER BY id"
    ).fetchall()
    works: dict[str, dict] = {}
    for r in rows:
        if is_proposed_work_type(r["work_type"]):
            works.setdefault(
                work_key(r["openalex_id"], r["doi"], r["title"], r["id"], year=r["year"]), dict(r)
            )
    return works


def _top(scores: dict[str, float], k: int) -> list[str]:
    """The k best works by score, ties by work key."""
    return [w for w, _ in sorted(scores.items(), key=lambda item: (-item[1], item[0]))[:k]]


def bm25_baseline(
    conn: sqlite3.Connection, works: dict[str, dict], terms: list[str], k: int
) -> list[str]:
    """Field-weighted BM25 (FTS5, title 2 : abstract 1), one query per lane term, RRF-fused."""
    from alma.core.scoring_math import query_tokens

    fts = sqlite3.connect(":memory:")
    fts.execute("CREATE VIRTUAL TABLE docs USING fts5(work UNINDEXED, title, abstract)")
    fts.executemany(
        "INSERT INTO docs VALUES (?, ?, ?)",
        [(w, r["title"] or "", r["abstract"] or "") for w, r in works.items()],
    )
    fused: dict[str, float] = {}
    for term in terms:
        tokens = query_tokens(term)[1]
        if not tokens:
            continue
        query = " OR ".join('"' + t.replace('"', "") + '"' for t in tokens)
        hits = fts.execute(
            "SELECT work FROM docs WHERE docs MATCH ? ORDER BY bm25(docs, 0, ?, ?), work LIMIT ?",
            (query, BM25_TITLE_WEIGHT, BM25_ABSTRACT_WEIGHT, BM25_PER_QUERY),
        ).fetchall()
        for rank, (work,) in enumerate(hits, start=1):
            fused[work] = fused.get(work, 0.0) + 1.0 / (RRF_K + rank)
    return _top(fused, k)


def seed_reference_baseline(
    conn: sqlite3.Connection, works: dict[str, dict], seed_ids: list[str], k: int
) -> list[str]:
    """Works ranked by how many lens seeds cite them (no corpus popularity)."""
    from alma.core.utils import normalize_openalex_id

    by_number: dict[int, str] = {}
    for work, row in works.items():
        oa = normalize_openalex_id(row["openalex_id"] or "") or ""
        if oa[:1].upper() == "W" and oa[1:].isdigit():
            by_number[int(oa[1:])] = work
    support: dict[str, float] = {}
    marks = ",".join("?" * len(seed_ids))
    for number, count in conn.execute(
        f"SELECT referenced_work_id, COUNT(DISTINCT paper_id) FROM publication_references "
        f"WHERE paper_id IN ({marks}) GROUP BY referenced_work_id",
        seed_ids,
    ):
        if number is not None and int(number) in by_number:
            support[by_number[int(number)]] = float(count)
    return _top(support, k)


def cosine_baselines(
    conn: sqlite3.Connection, works: dict[str, dict], seed_ids: list[str], k: int
) -> dict[str, list[str]]:
    """Exact cosine over the stored vectors: to the nearest seed, and to the seed centroid."""
    from alma.core.vector_blob import corpus_vector_buffer
    from alma.discovery.similarity import get_active_embedding_model

    buffer = corpus_vector_buffer(conn, get_active_embedding_model(conn))
    seeds = buffer.unit_rows(np.array([buffer.rows[p] for p in seed_ids if p in buffer.rows]))
    if not len(seeds):
        return {"cosine_nearest_seed": [], "cosine_centroid": []}
    centroid = seeds.mean(axis=0)
    centroid /= np.linalg.norm(centroid)
    with_vector = [(w, buffer.rows[r["id"]]) for w, r in works.items() if r["id"] in buffer.rows]
    candidates = buffer.unit_rows(np.array([row for _, row in with_vector]))
    nearest = (candidates @ seeds.T).max(axis=1)
    to_centroid = candidates @ centroid
    names = [w for w, _ in with_vector]
    return {
        "cosine_nearest_seed": _top(dict(zip(names, nearest.tolist())), k),
        "cosine_centroid": _top(dict(zip(names, to_centroid.tolist())), k),
    }


def native_baselines(pre_path: Path, k: int) -> dict[str, list[str]]:
    """The four native baselines on the masked pre-refresh copy, top k works each."""
    from alma.application.discovery.lens_crud import get_lens
    from alma.application.discovery.retrieval.lexical import _lexical_query_terms
    from alma.application.discovery.seed_profile import (
        _load_seed_papers_for_lens,
        split_preference_pubs,
    )

    conn = sqlite3.connect(f"file:{pre_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        lens = get_lens(conn, library_lens_id(conn))
        seeds = _load_seed_papers_for_lens(conn, lens)
        positive, _negative = split_preference_pubs(seeds)
        seed_ids = [str(s["id"]) for s in positive]
        works = _admissible_works(conn)
        return {
            "bm25": bm25_baseline(conn, works, _lexical_query_terms(lens, seeds), k),
            "seed_references": seed_reference_baseline(conn, works, seed_ids, k),
            **cosine_baselines(conn, works, seed_ids, k),
        }
    finally:
        conn.close()


# ── one run ─────────────────────────────────────────────────────────────────


def replay_run(run: dict, *, baselines: bool) -> dict[str, Any]:
    """Parity, policies, ablations, funnel and (optionally) native baselines for one stored run.

    Returns
    -------
    dict[str, Any]
        ``parity`` counts, ``admitted`` (pool size) and ``limit``; per policy
        its :func:`slate_metrics`; per ablation and baseline the target works it
        shows; ``funnel`` (one entry per target work).
    """
    conn = sqlite3.connect(f"file:{run['dir'] / 'scholar.db'}?mode=ro", uri=True)
    pre = sqlite3.connect(f"file:{run['dir'] / 'pre_refresh.db'}?mode=ro", uri=True)
    try:
        set_id = run_set(conn, run["result"])
        parity = {**score_parity(conn, set_id), **persisted_parity(conn, set_id)}
        captured = pickle.loads((run["dir"] / "slate_input.pkl").read_bytes())
        slate_parity(conn, set_id, captured)
        limit = int(captured["kwargs"]["limit"])
        targets = {h["work"] for h in run["result"]["held_out"]}
        floor = [str(b) for b in captured["kwargs"].get("floor_branch_ids") or ()]
        shown = {p: slate_metrics(run_policy(p, captured), targets, floor) for p in POLICIES}
        # Score ablations: relevance-only top K of the pool rescored without one family.
        ablated = {
            family: {
                w
                for w in map(candidate_work, rescored_pool(captured["pool"], {family: 0.0})[:limit])
                if w in targets
            }
            for family in FAMILIES
        }
        funnel = target_funnel(run, captured, shown, ablated, pre)
    finally:
        conn.close()
        pre.close()
    native = (
        {
            name: sorted(set(top) & targets)
            for name, top in native_baselines(run["dir"] / "pre_refresh.db", limit).items()
        }
        if baselines
        else {}
    )
    return {
        "variant": run["variant"],
        "fold": run["fold"],
        "parity": parity,
        "limit": limit,
        "admitted": len(captured["pool"]),
        "admitted_targets": sum(1 for f in funnel if f["admitted"]),
        "policies": shown,
        "ablations": {f: sorted(works) for f, works in ablated.items()},
        "baselines": native,
        "funnel": funnel,
    }


# ── comparisons ─────────────────────────────────────────────────────────────


def units_and_groups(runs: list[dict]) -> tuple[list[tuple[int, str]], list[list[str]]]:
    """The paired units (fold, target work) and each unit's groups, from the first run of each fold.

    Raises
    ------
    SystemExit
        When two runs of one fold looked for different works.
    """
    units: list[tuple[int, str]] = []
    groups: list[list[str]] = []
    seen: dict[int, list[str]] = {}
    for run in runs:
        works = [h["work"] for h in run["result"]["held_out"]]
        if run["fold"] in seen:
            if seen[run["fold"]] != works:
                raise SystemExit(f"fold {run['fold']}: runs looked for different target works")
            continue
        seen[run["fold"]] = works
        for h in run["result"]["held_out"]:
            units.append((run["fold"], h["work"]))
            groups.append(sorted({g for pid in h["paper_ids"] for g in run["spec"]["groups"][pid]}))
    return units, groups


def hit_rates(
    units: list[tuple[int, str]], hits_per_run: list[tuple[int, set[str]]]
) -> list[float]:
    """Per unit, the share of its fold's repeats that showed it."""
    per_fold: dict[int, list[set[str]]] = {}
    for fold, hits in hits_per_run:
        per_fold.setdefault(fold, []).append(hits)
    return [
        sum(work in hits for hits in per_fold[fold]) / len(per_fold[fold]) for fold, work in units
    ]


def compare(a: list[float], b: list[float], groups: list[list[str]]) -> dict[str, Any]:
    """a − b over the same units, grouped bootstrap, with the keep verdicts.

    ``passes``: the unrounded mean difference is >= 0 (a change is kept on a gain,
    whatever its interval). ``clearly_worse``: the unrounded upper bound is below 0
    (the whole interval is a loss; the only verdict that stops a correctness fix).
    """
    from alma.application.diagnostics_stats import paired_cluster_bootstrap

    result = paired_cluster_bootstrap(a, b, groups)
    return {
        **result,
        "sum_a": round(sum(a), 3),
        "sum_b": round(sum(b), 3),
        "passes": result["diff"] >= 0,
        "clearly_worse": result["ci95_raw"][1] < 0,
    }


def deck_hits(runs: list[dict]) -> list[tuple[int, set[str]]]:
    """Per run, the target works in its persisted deck (the evaluator's own count)."""
    return [
        (run["fold"], {h["work"] for h in run["result"]["held_out"] if h["rank"] is not None})
        for run in runs
    ]


# ── report ──────────────────────────────────────────────────────────────────


def _row(name: str, cmp: dict[str, Any]) -> str:
    low, high = cmp["ci95_raw"]
    return (
        f"| {name} | {cmp['sum_a']:g} | {cmp['diff']:+.4f} [{low:+.6f}, {high:+.6f}] | "
        f"{'yes' if cmp['passes'] else 'no'} | {'yes' if cmp['clearly_worse'] else 'no'} |"
    )


def summarise(runs: list[dict], replays: list[dict]) -> dict[str, Any]:
    """Every arm against its reference, over the same units: policies and baselines against the
    current slate, ablations against the relevance-only slate (their own same-pool reference)."""
    units, groups = units_and_groups(runs)

    def rates(hits_of) -> list[float]:
        return hit_rates(units, [(r["fold"], set(hits_of(r))) for r in replays])

    current = rates(lambda r: r["policies"]["current"]["hits"])
    relevance = rates(lambda r: r["policies"]["relevance_only"]["hits"])
    out: dict[str, Any] = {"units": len(units), "groups": len({g for u in groups for g in u})}
    out["policies"] = {
        p: compare(rates(lambda r, p=p: r["policies"][p]["hits"]), current, groups)
        for p in POLICIES
    }
    out["ablations"] = {
        f: compare(rates(lambda r, f=f: r["ablations"][f]), relevance, groups) for f in FAMILIES
    }
    if all(r["baselines"] for r in replays):
        out["baselines"] = {
            b: compare(rates(lambda r, b=b: r["baselines"][b]), current, groups)
            for b in replays[0]["baselines"]
        }
    return out


def render(replays: list[dict], summary: dict[str, Any], against: dict | None) -> str:
    """The markdown report."""
    lines = [
        "# Discovery replay (ledger 130)",
        "",
        f"{len(replays)} runs; {summary['units']} target works in {summary['groups']} groups. Each arm's hits are",
        "averaged over the repeats per work; Δ is paired over the same works, groups resampled; the interval",
        "is printed unrounded; `passes` means the mean gain is >= 0 and `clearly worse` means the whole",
        "interval is below 0 (the keep gate).",
        "",
        "## Parity (all checks passed, or the tool would have stopped)",
        "",
        "| run | staged rows | selected | deck | dropped at save |",
        "|---|---|---|---|---|",
    ]
    for r in replays:
        p = r["parity"]
        lines.append(
            f"| {r['variant']} fold {r['fold']} | {p['staged_rows']} | {p['selected']} | {p['deck']} | {p['dropped_at_save']} |"
        )
    lines += [
        "",
        "## Funnel per run (target works)",
        "",
        "| run | targets | found | staged | admitted | admitted works | uniform expectation at K | in relevance-only top K | shown | lost by |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    for r in replays:
        f = r["funnel"]
        lost = Counter(e.get("lost_by", "").split(" (")[0] for e in f if e.get("lost_by"))
        lines.append(
            f"| {r['variant']} fold {r['fold']} | {len(f)} | {sum(bool(e['found_by']) for e in f)} | "
            f"{sum(e['staged'] for e in f)} | {r['admitted_targets']} | {r['admitted']} | "
            f"{r['admitted_targets'] * r['limit'] / max(1, r['admitted']):.1f} | "
            f"{len(r['policies']['relevance_only']['hits'])} | {len(r['policies']['current']['hits'])} | "
            f"{', '.join(f'{k} {v}' for k, v in sorted(lost.items()))} |"
        )
    lines += [
        "",
        "## Slate policies on the same admitted pool (vs current)",
        "",
        "| policy | hits | Δ vs current [95% CI] | passes | clearly worse |",
        "|---|---|---|---|---|",
    ]
    lines += [_row(p, c) for p, c in summary["policies"].items()]
    lines += [
        "",
        "| policy | hits in first 20 (mean) | fill | duplicate works | active branches with no card | none in first 20 | redundancy |",
        "|---|---|---|---|---|---|---|",
    ]
    for p in POLICIES:
        ms = [r["policies"][p] for r in replays]
        lines.append(
            f"| {p} | {np.mean([sum(v <= FIRST_SCREEN for v in m['hits'].values()) for m in ms]):.2f} | "
            f"{np.mean([m['fill'] for m in ms]):.1f} | {np.mean([m['duplicate_works'] for m in ms]):.2f} | "
            f"{np.mean([m['branches_empty'] for m in ms]):.2f} | "
            f"{np.mean([m['branches_empty_first_screen'] for m in ms]):.2f} | "
            f"{np.mean([m['redundancy'] for m in ms]):.4f} |"
        )
    lines += [
        "",
        "## Score ablations: one family's weight at zero, relevance-only top K (vs relevance-only)",
        "",
        "| family zeroed | hits | Δ vs relevance-only [95% CI] | passes | clearly worse |",
        "|---|---|---|---|---|",
    ]
    lines += [_row(f, c) for f, c in summary["ablations"].items()]
    if "baselines" in summary:
        lines += [
            "",
            "## Native baselines on the pre-refresh copy, top K admissible works (vs the current deck)",
            "",
            "| baseline | hits | Δ vs current [95% CI] | passes | clearly worse |",
            "|---|---|---|---|---|",
        ]
        lines += [_row(b, c) for b, c in summary["baselines"].items()]
    if against:
        lines += [
            "",
            f"## Keep gate: this deck vs `{against['dir']}`",
            "",
            "| arm | hits | Δ vs baseline [95% CI] | passes | clearly worse |",
            "|---|---|---|---|---|",
            _row("this directory", against["compare"]),
        ]
    return "\n".join(lines) + "\n"


def main() -> None:
    # Read this checkout's package, as the evaluator does, never another installed copy.
    sys.path.insert(0, str(REPO / "src"))
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--runs", type=Path, required=True, help="eval_settings --out directory to replay"
    )
    parser.add_argument(
        "--out", type=Path, required=True, help="directory for report.md and results.json"
    )
    parser.add_argument(
        "--against", type=Path, help="baseline eval_settings --out directory (keep gate)"
    )
    parser.add_argument("--no-baselines", action="store_true", help="skip the native baselines")
    args = parser.parse_args()
    runs = load_runs(args.runs)
    replays = []
    for run in runs:
        print(f"replay {run['variant']} fold {run['fold']}", file=sys.stderr, flush=True)
        replays.append(replay_run(run, baselines=not args.no_baselines))
    summary = summarise(runs, replays)
    against = None
    if args.against:
        base_runs = load_runs(args.against)
        units, groups = units_and_groups(runs)
        if units_and_groups(base_runs)[0] != units:
            raise SystemExit("the two directories looked for different target works")
        against = {
            "dir": str(args.against),
            "compare": compare(
                hit_rates(units, deck_hits(runs)), hit_rates(units, deck_hits(base_runs)), groups
            ),
        }
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "results.json").write_text(
        json.dumps(
            {"summary": summary, "against": against, "replays": replays}, indent=1, default=str
        ),
        encoding="utf-8",
    )
    (args.out / "report.md").write_text(render(replays, summary, against), encoding="utf-8")
    print(f"report: {args.out / 'report.md'}", file=sys.stderr)


if __name__ == "__main__":
    main()
