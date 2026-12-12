"""Canonical defaults for discovery settings."""

from __future__ import annotations

from collections.abc import Mapping

from alma.discovery.semantic_scholar import S2_SPECTER2_MODEL

# THE default signal weights — one owner. The ranker's family specs, the API
# model, the settings defaults and the reset route all read this table.
#
# Fitted, not picked (2026-09-18, `application/discovery/outcome_eval.py`):
# non-negative logistic weights that best separate papers the user later KEPT
# from papers they REJECTED and from the random corpus, under a temporal
# holdout through the real scoring path, selected by 5-fold cross-validation,
# on a Library of 539 papers (280 kept / 50 rejected / 600 corpus). Out of
# sample the previous defaults scored AUC 0.65 vs rejected / 0.58 vs corpus;
# these score 0.91 / 0.80. What the fit found, on two snapshots alike:
#   * embedding similarity carries the ranking (alone: 0.93 / 0.77);
#   * author affinity ANTI-predicts against the corpus — a corpus is mostly the
#     back-catalogue of followed authors, which the Feed already delivers;
#   * topic overlap adds nothing beyond the embedding; recency points the wrong
#     way against rejected papers.
# Zero is a fitted value, not an omission: the sliders bring any family back.
#
# Recency 0.05 (ledger 109, owner 2026-11-08): the fit above set recency to 0
# because the papers you rejected came from Feed and Discovery, which show new
# papers, so "recent" looked like "rejected": an artefact of what ALMa showed.
# Against exposure-free ground truth (your Library adds from outside ALMa and the
# works your own papers cite, 352 papers) 0.05 costs -0.006 [-0.020, +0.011] in
# Discovery recall and gives the deck about 16 % papers aged 0-1 instead of 9 %,
# the owner's target of about 15 %. 0.10 cost -0.020 [-0.040, +0.000].
# `source_relevance`, `feedback_adj` and `preference_affinity` cannot be
# measured offline (no retrieval evidence; they read the very events under
# test), so they keep their previous share.
DEFAULT_SIGNAL_WEIGHTS: dict[str, float] = {
    "source_relevance": 0.14,
    "topic_score": 0.0,
    "text_similarity": 0.51,
    "author_affinity": 0.0,
    "journal_affinity": 0.05,
    "recency_boost": 0.05,
    "citation_quality": 0.12,
    "feedback_adj": 0.09,
    "preference_affinity": 0.09,
}
# How the one `text_similarity` slider splits between its two families
# (fitted: semantic 0.444, lexical 0.068).
TEXT_SIMILARITY_SEMANTIC_SHARE = 0.87

# The most branches a lens build keeps, and so the highest Max Branches value
# the settings accept: more clusters than this split one Library into themes too
# small to retrieve for.
MAX_LENS_BRANCHES = 6

DISCOVERY_SETTINGS_DEFAULTS: dict[str, str] = {
    **{f"weights.{key}": str(value) for key, value in DEFAULT_SIGNAL_WEIGHTS.items()},
    # Minimum recommendation score (0-100 scale, matching the emitted
    # `score`). Recommendations scoring below this are dropped at staging time
    # so the feed doesn't pad itself with weak, off-topic matches once the
    # genuinely relevant neighbours run out. 0 = keep everything (legacy
    # behaviour); raise it to tighten the relevance floor.
    "limits.min_score": "0",
    "limits.max_candidates_per_strategy": "20",
    "limits.recency_window_years": "10",
    # Seconds a single retrieval lane may take before the refresh gives up on
    # it and builds the deck without it. Every lane is a LOCAL read (network
    # collection belongs to scheduled maintenance), so this is a backstop
    # against pathological computation, not a normal budget.
    #
    # It was a hardcoded 8.0 and that made it a binding constraint rather than
    # a backstop: the external lane waits on the shared preference profile,
    # which took 7.8 s, so external was cut on EVERY refresh and the deck
    # silently lost a whole retrieval family (measured 2026-07-27). The profile
    # is now a prerequisite completed before lane clocks begin. 60 s leaves
    # cold-start headroom while remaining a finite pathological-work backstop.
    "limits.lane_deadline_seconds": "180",
    "branches.temperature": "0.28",
    "branches.max_clusters": str(MAX_LENS_BRANCHES),
    "branches.max_active_for_retrieval": "4",
    "branches.query_core_variants": "2",
    "branches.query_explore_variants": "2",
    "sources.openalex.enabled": "true",
    "sources.semantic_scholar.enabled": "true",
    "sources.crossref.enabled": "true",
    "sources.arxiv.enabled": "true",
    "sources.biorxiv.enabled": "true",
    "sources.europe_pmc.enabled": "true",
    "monitor_defaults.author_per_refresh": "20",
    "monitor_defaults.search_limit": "15",
    "monitor_defaults.search_temperature": "0.22",
    "monitor_defaults.recency_years": "2",
    "monitor_defaults.include_preprints": "true",
    "monitor_defaults.semantic_scholar_bulk": "true",
    "embedding_model": S2_SPECTER2_MODEL,
    # Auto-refresh is opt-in (default OFF). A periodic job registers only when
    # its `*_enabled` flag is true AND its interval is > 0. The page toggle
    # writes the `*_enabled` flag; Settings writes the interval. The interval
    # default is a sensible 6h so flipping the toggle on "just works" without a
    # second step. Out of the box everything stays OFF because the flags default
    # to "false".
    "schedule.refresh_enabled": "false",
    "schedule.refresh_interval_hours": "6",
    "schedule.feed_refresh_enabled": "false",
    "schedule.feed_refresh_interval_hours": "6",
    "schedule.graph_maintenance_interval_hours": "24",
    "cache.similarity_ttl_hours": "24",
    "recommendation_mode": "balanced",
}


def merge_discovery_defaults(values: Mapping[str, str] | None = None) -> dict[str, str]:
    """Return discovery settings merged with canonical defaults."""
    merged = dict(DISCOVERY_SETTINGS_DEFAULTS)
    if values:
        for key, value in values.items():
            merged[key] = value
    return merged
