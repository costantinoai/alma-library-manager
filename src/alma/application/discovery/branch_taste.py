"""Each Discovery branch learns only from its own seeds and verdicts (D26).

A lens is split into branches, and a candidate is attributed to at most one of
them (:mod:`.branch_attribution`). This module gives every branch its own taste
inputs, so a verdict given in one branch cannot tilt another:

* :func:`verdict_branches` says which branch each verdict belongs to: the branch
  of the Discovery card its winning statement was given on, else the branch
  whose seeds hold the paper, else none (the lens-wide route).
* :func:`branch_tastes` collects each branch's documents and verdicts.
* :func:`branch_scoring_contexts` turns them into the scoring inputs of the
  branches that own candidates, through the same owners the lens uses
  (``offline_measure.build_profile_inputs``, the citation fabric, the walk).

Weights are not branch-local here: every branch ranks with the lens's one
weight map (ledger 132 owns per-branch weights).
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass, replace
from typing import Any

from alma.application.signal_projection import VerdictSource, compute_paper_verdict_sources
from alma.core.sql_helpers import IN_ID_LIST, POSITIVE_RATING, id_list

from .citation_fabric import build_citation_fabric_maps, seed_support_counts
from .offline_measure import build_profile_inputs
from .ppr import compute_seed_set_walks
from .scoring_loop import ScoringContext
from .seed_profile import load_taste_documents, split_preference_pubs


@dataclass(frozen=True)
class BranchTaste:
    """What one branch learns from: its documents and its verdicts."""

    branch_id: str
    #: The branch's member seeds that are not rated down.
    positive_pubs: list[dict]
    #: Its seeds rated down and the papers with a negative verdict attributed to it.
    negative_pubs: list[dict]
    #: Paper id to current verdict, for the papers whose verdict is attributed to it.
    verdicts: dict[str, float]
    #: Every paper the branch learns from (its seeds and its verdict papers).
    paper_ids: frozenset[str]


def verdict_branches(
    db: sqlite3.Connection,
    lens_id: str,
    branches: list[dict],
    sources: dict[str, VerdictSource],
) -> dict[str, str | None]:
    """Which branch of this lens each current verdict belongs to.

    Only the statement that WON the verdict counts (``sources``, from the one
    resolver), never an older exposure: a Dislike on an A card later replaced
    by a Like in the Library or on a B card is not A's, and when a winning
    event is undone the verdict follows whatever wins after it.

    1. The winner was given on a card of THIS lens (its event or legacy row
       names the lens, directly or through its recommendation): the card's
       branch. A card shown lens-wide or ambiguously has no branch, so its
       verdict trains none.
    2. Otherwise (a Library or Feed action, a rating, membership, another
       lens): the branch whose seeds hold the paper, when exactly one does.
    3. Otherwise no branch.

    Parameters
    ----------
    db : sqlite3.Connection
        The database to read (cards known only by their recommendation id).
    lens_id : str
        The lens.
    branches : list of dict
        The lens's branches, each with ``id`` and ``_seed_ids``.
    sources : dict of str to VerdictSource
        Each paper's current verdict and its winning statement
        (``signal_projection.compute_paper_verdict_sources``).

    Returns
    -------
    dict of str to (str or None)
        Paper id to its branch id, or None for the lens-wide route, for every
        paper in ``sources``.
    """
    holders: dict[str, set[str]] = {}
    for branch in branches:
        for seed_id in branch.get("_seed_ids") or []:
            holders.setdefault(str(seed_id), set()).add(str(branch["id"]))
    cards = _cards_by_recommendation(db, sources)

    owner: dict[str, str | None] = {}
    for paper_id, source in sources.items():
        card_lens, card_branch = (source.lens_id, source.branch_id)
        if card_lens is None and source.recommendation_id in cards:
            card_lens, card_branch = cards[source.recommendation_id]
        if card_lens == lens_id:
            owner[paper_id] = card_branch or None
            continue
        held_by = holders.get(paper_id, set())
        owner[paper_id] = next(iter(held_by)) if len(held_by) == 1 else None
    return owner


def _cards_by_recommendation(
    db: sqlite3.Connection, sources: dict[str, VerdictSource]
) -> dict[str, tuple[str | None, str | None]]:
    """Lens and branch of the cards a winning event names only by recommendation id."""
    rec_ids = sorted(
        {
            source.recommendation_id
            for source in sources.values()
            if source.lens_id is None and source.recommendation_id
        }
    )
    if not rec_ids:
        return {}
    rows = db.execute(
        f"SELECT id, lens_id, branch_id FROM recommendations WHERE id {IN_ID_LIST}",
        (id_list(rec_ids),),
    ).fetchall()
    return {
        str(rec_id): (str(lens or "").strip() or None, str(branch or "").strip() or None)
        for rec_id, lens, branch in rows
    }


def branch_tastes(
    db: sqlite3.Connection,
    lens_id: str,
    seeds: list[dict],
    branches: list[dict],
) -> tuple[dict[str, BranchTaste], int]:
    """Each branch's documents and verdicts.

    Positives are the branch's member seeds that are not rated down (the rule
    every lens uses, ``split_preference_pubs``). Negatives are its seeds rated
    down plus every paper whose negative verdict is attributed to it. The
    verdicts are the one resolver's (``compute_paper_signal_map``: standalone
    papers only, D15), restricted to the papers attributed to the branch.

    Parameters
    ----------
    db : sqlite3.Connection
        The database to read.
    lens_id : str
        The lens.
    seeds : list of dict
        The lens's seed papers.
    branches : list of dict
        The lens's branches, each with ``id`` and ``_seed_ids``.

    Returns
    -------
    dict of str to BranchTaste
        Branch id to its taste.
    int
        The number of current verdicts no branch owns (the lens-wide route).
    """
    sources = compute_paper_verdict_sources(db)
    owner = verdict_branches(db, lens_id, branches, sources)
    verdicts = {paper_id: source.value for paper_id, source in sources.items()}
    seed_by_id = {str(seed.get("id")): seed for seed in seeds if seed.get("id")}
    tastes: dict[str, BranchTaste] = {}
    for branch in branches:
        branch_id = str(branch["id"])
        members = [
            seed_by_id[str(i)] for i in branch.get("_seed_ids") or [] if str(i) in seed_by_id
        ]
        positive_pubs, negative_seeds = split_preference_pubs(members)
        own = {pid: verdicts[pid] for pid, b in owner.items() if b == branch_id and pid in verdicts}
        negative_seed_ids = {str(pub["id"]) for pub in negative_seeds}
        negative_ids = [
            pid for pid, value in own.items() if value < 0.0 and pid not in negative_seed_ids
        ]
        tastes[branch_id] = BranchTaste(
            branch_id=branch_id,
            positive_pubs=positive_pubs,
            negative_pubs=[*negative_seeds, *load_taste_documents(db, negative_ids)],
            verdicts=own,
            paper_ids=frozenset({str(seed["id"]) for seed in members} | set(own)),
        )
    return tastes, sum(1 for branch_id in owner.values() if branch_id is None)


def branch_scoring_contexts(
    db: sqlite3.Connection,
    lens_context: ScoringContext,
    tastes: dict[str, BranchTaste],
    merged: dict[str, dict],
    candidate_paper_ids: dict[str, str],
) -> dict[str, ScoringContext]:
    """The scoring inputs of every branch that owns at least one candidate.

    Each is the lens context with the taste replaced by the branch's own:
    profile, centroids, exemplars, texts, lexical profile, Preference maps,
    citation fabric, lead seed support and graph proximity. The candidates'
    own text, vectors, the settings and the calibration are shared.

    Parameters
    ----------
    db : sqlite3.Connection
        The database to read.
    lens_context : ScoringContext
        The lens-wide inputs (the route of ambiguous and lens-wide candidates).
    tastes : dict of str to BranchTaste
        Each branch's taste (:func:`branch_tastes`).
    merged : dict of str to dict
        The candidates by scoring key, attributed.
    candidate_paper_ids : dict of str to str
        Scoring key to local paper id, for candidates that have one.

    Returns
    -------
    dict of str to ScoringContext
        Branch id to its scoring inputs.
    """
    from alma.discovery import similarity as sim_module

    keys_by_branch: dict[str, list[str]] = {}
    for key, candidate in merged.items():
        branch_id = str(candidate.get("branch_id") or "")
        if branch_id in tastes:
            keys_by_branch.setdefault(branch_id, []).append(key)
    if not keys_by_branch:
        return {}

    # One block walk for every branch: proximity to its seeds and to its loved seeds.
    walks = compute_seed_set_walks(
        db,
        {
            f"{branch_id}:{scope}": tuple(
                str(pub["id"])
                for pub in tastes[branch_id].positive_pubs
                if scope == "library" or int(pub.get("rating") or 0) >= POSITIVE_RATING
            )
            for branch_id in keys_by_branch
            for scope in ("library", "loved")
        },
    )

    contexts: dict[str, ScoringContext] = {}
    for branch_id, keys in keys_by_branch.items():
        taste = tastes[branch_id]
        inputs = build_profile_inputs(
            db,
            taste.positive_pubs,
            taste.negative_pubs,
            scope_paper_ids=set(taste.paper_ids),
            verdicts=taste.verdicts,
        )
        texts = {
            key: lens_context.candidate_text_map[key]
            for key in keys
            if key in lens_context.candidate_text_map
        }
        positive_ids = [str(pub["id"]) for pub in taste.positive_pubs]
        local = {key: candidate_paper_ids[key] for key in keys if key in candidate_paper_ids}
        leads = {
            key: str(merged[key].get("openalex_id") or "")
            for key in keys
            if key not in local and merged[key].get("seed_overlap") is not None
        }
        contexts[branch_id] = replace(
            lens_context,
            profile=inputs.profile,
            positive_centroid=inputs.positive_centroid,
            negative_centroid=inputs.negative_centroid,
            positive_texts=inputs.positive_texts,
            negative_texts=inputs.negative_texts,
            positive_example_embeddings=inputs.exemplars,
            negative_example_embeddings=inputs.negative_exemplars,
            lexical_profile=inputs.lexical_profile,
            precomputed_lexical_map=(
                sim_module.batch_compute_lexical_similarity(texts, inputs.lexical_profile)
                if inputs.lexical_profile is not None and texts
                else {}
            ),
            citation_fabric_map=build_citation_fabric_maps(
                db,
                local,
                positive_ids,
                title_lookup={
                    str(pub["id"]): str(pub.get("title") or "") for pub in taste.positive_pubs
                },
            ),
            lead_seed_support=seed_support_counts(db, leads, positive_ids),
            ppr=_branch_proximity(merged, keys, candidate_paper_ids, walks, branch_id),
            preloaded_preference_profile={
                **inputs.preference_maps,
                "authors_by_paper": lens_context.preloaded_preference_profile["authors_by_paper"],
            },
        )
    return contexts


def _branch_proximity(
    merged: dict[str, dict],
    keys: list[str],
    candidate_paper_ids: dict[str, str],
    walks: dict[str, dict[str, float]],
    branch_id: str,
) -> dict[str, dict[str, Any]]:
    """Each candidate's proximity to the branch's seeds, where the lane observed one.

    The graph lane marks which candidates its walk reached (``ppr_library`` /
    ``ppr_loved`` not None); the branch reads its own walk for exactly those,
    so which candidates carry the atom does not change, only what it measures.
    """
    out: dict[str, dict[str, Any]] = {}
    for key in keys:
        candidate = merged[key]
        paper_id = candidate_paper_ids.get(key) or str(candidate.get("paper_id") or "")
        out[key] = {
            scope: (
                walks[f"{branch_id}:{scope}"].get(paper_id, 0.0)
                if candidate.get(f"ppr_{scope}") is not None
                else None
            )
            for scope in ("library", "loved")
        }
    return out
