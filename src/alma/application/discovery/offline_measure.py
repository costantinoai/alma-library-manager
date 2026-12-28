"""Measure corpus papers through the REAL scoring path, outside a refresh.

Two callers need "what would the scorer read for these papers under this
taste profile": the calibration build (a random corpus sample, to derive the
percentile tables and family priors) and the outcome evaluation (papers the
user later judged, under a profile built only from what they had kept before).
Both must go through ``measure_candidate`` + ``build_feature_snapshot`` — the
path a lens refresh uses — or they would be measuring a scorer that does not
exist. This module is that one path.

Offline means no retrieval happened: a corpus paper has no channel evidence
and no citation-fabric entry, so the ``retrieval`` family and the graph atoms
of ``citation`` are unavailable here by construction, not by omission.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from typing import Any

from alma.core import make_way
from alma.core.sql_helpers import standalone_paper_sql


@dataclass(frozen=True)
class ProfileInputs:
    """Everything ``measure_candidate`` needs about the user's taste."""

    profile: dict
    settings: dict
    positive_centroid: Any
    negative_centroid: Any
    positive_texts: list[str]
    negative_texts: list[str]
    saved_vectors: Any
    negative_exemplars: list
    lexical_profile: Any
    model: str
    #: The Preference family's topic and author maps, from the profile's projection.
    preference_maps: dict


def build_profile_inputs(
    conn: sqlite3.Connection,
    positive_pubs: list[dict],
    negative_pubs: list[dict],
    *,
    scope_paper_ids: set[str] | None = None,
    verdicts: dict[str, float] | None = None,
) -> ProfileInputs:
    """The taste profile and its embedding/lexical companions, one owner.

    ``scope_paper_ids`` is ``compute_preference_profile``'s own scoping rule
    (collection topics, tags and the followed-author prior only count papers
    in the set) — the evaluation passes the profile's papers so signals from
    later-judged papers cannot leak in through those aggregates.

    ``verdicts`` is ``compute_preference_profile``'s: the profile learns from
    these verdicts only (none for the calibration); ``None`` reads every
    verdict in the database.
    """
    from alma.discovery import similarity as sim
    from alma.discovery.defaults import read_discovery_settings
    from alma.discovery.scoring import compute_preference_profile
    from alma.services.feedback_substrate import preference_maps

    settings = read_discovery_settings(conn)
    positive_texts = [t for t in (sim.build_similarity_text(p, conn=conn) for p in positive_pubs) if t]
    negative_texts, negative_weights = sim.taste_texts(negative_pubs, conn)
    profile = compute_preference_profile(
        conn,
        positive_pubs,
        negative_pubs,
        settings,
        scope_paper_ids=scope_paper_ids,
        verdicts=verdicts,
    )
    return ProfileInputs(
        profile=profile,
        settings=settings,
        positive_centroid=sim.compute_embedding_centroid(positive_pubs, conn),
        negative_centroid=(
            sim.compute_embedding_centroid(negative_pubs, conn) if negative_pubs else None
        ),
        positive_texts=positive_texts,
        negative_texts=negative_texts,
        saved_vectors=sim.load_saved_vectors(positive_pubs, conn),
        # As many negative exemplars as a lens refresh loads.
        negative_exemplars=(
            sim.load_publication_example_embeddings(negative_pubs, conn, limit=8)
            if negative_pubs
            else []
        ),
        lexical_profile=(
            sim.build_lexical_profile(positive_texts, negative_texts, negative_weights)
            if positive_texts
            else None
        ),
        model=sim.get_active_embedding_model(conn),
        preference_maps=preference_maps(profile["projected_feedback"]),
    )


def measure_corpus_papers(
    conn: sqlite3.Connection,
    paper_ids: Sequence[str],
    inputs: ProfileInputs,
    *,
    calibration: Any,
) -> Iterator[tuple[str, dict, dict]]:
    """Yield ``(paper_id, score_breakdown, reward_features)`` per paper.

    Papers are read with the local-candidate projection the lexical and graph
    retrieval lanes use, so an offline candidate carries exactly the fields a
    locally retrieved one would.
    """
    from alma.application.discovery.features import build_feature_snapshot
    from alma.application.discovery.retrieval._common import (
        LOCAL_PAPER_SELECT,
        local_paper_candidate,
    )
    from alma.core.vector_blob import decode_vector
    from alma.discovery import similarity as sim_module
    from alma.discovery.scoring import measure_candidate, resolve_candidate_topics
    from alma.services.feedback_substrate import preload_candidate_authors

    ids = list(paper_ids)
    for start in range(0, len(ids), 200):
        chunk = ids[start : start + 200]
        placeholders = ",".join("?" for _ in chunk)
        rows = conn.execute(
            f"SELECT {LOCAL_PAPER_SELECT} FROM papers WHERE {standalone_paper_sql('papers')} AND id IN ({placeholders})", chunk
        ).fetchall()
        vectors = {
            r["paper_id"]: decode_vector(r["embedding"])
            for r in conn.execute(
                f"SELECT paper_id, embedding FROM publication_embeddings "
                f"WHERE model = ? AND paper_id IN ({placeholders})",
                (inputs.model, *chunk),
            )
        }
        # The text each paper is scored on, built exactly as measure_candidate
        # builds it (topics resolved from the corpus), then the lexical
        # similarity of the whole chunk in one matrix pass instead of one
        # transform and one cosine per paper (2026-12-06 profile: 32 of the
        # calibration build's 45 s were per-paper lexical calls).
        candidates = [local_paper_candidate(row) for row in rows]
        texts = {
            candidate["paper_id"]: sim_module.build_similarity_text(
                candidate, conn=conn, paper_topics=resolve_candidate_topics(candidate, conn)
            )
            for candidate in candidates
        }
        lexical = (
            sim_module.batch_compute_lexical_similarity(
                {pid: text for pid, text in texts.items() if text.strip()}, inputs.lexical_profile
            )
            if inputs.lexical_profile is not None and inputs.positive_texts
            else {}
        )
        # The Preference family reads the profile's own maps, never the global ones.
        preloaded = {
            **inputs.preference_maps,
            "authors_by_paper": preload_candidate_authors(conn, chunk),
        }
        for candidate in candidates:
            make_way.stop_point()
            breakdown = measure_candidate(
                candidate,
                inputs.profile,
                inputs.positive_centroid,
                inputs.negative_centroid,
                inputs.positive_texts,
                inputs.negative_texts,
                conn,
                inputs.settings,
                candidate_embedding=vectors.get(candidate["paper_id"]),
                candidate_text=texts[candidate["paper_id"]],
                precomputed_lexical_details=lexical.get(candidate["paper_id"]),
                lexical_profile=inputs.lexical_profile,
                saved_vectors=inputs.saved_vectors,
                preloaded_preference_profile=preloaded,
                calibration=calibration,
            )
            candidate["score_breakdown"] = breakdown
            yield candidate["paper_id"], breakdown, build_feature_snapshot(candidate)[0]
