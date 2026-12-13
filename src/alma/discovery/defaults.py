"""Canonical defaults for discovery settings."""

from __future__ import annotations

import sqlite3
from collections.abc import Mapping

from alma.core.settings_helpers import setting_float, setting_int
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
# The fit gave Topic and Author a weight of 0, so the ranker no longer measures
# either (ranker v17).
#
# Recency 0.05 (ledger 109): the fit above set recency to 0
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
    "text_similarity": 0.51,
    "journal_affinity": 0.05,
    "recency_boost": 0.05,
    "citation_quality": 0.12,
    "feedback_adj": 0.09,
    "preference_affinity": 0.09,
}
# How the one `text_similarity` slider splits between its two families
# (fitted: semantic 0.444, lexical 0.068).
TEXT_SIMILARITY_SEMANTIC_SHARE = 0.87

# The most branches a lens build keeps: more clusters than this split one
# Library into themes too small to retrieve for. A constant: a setting could
# only lower it, and Cluster detail is the knob for branch count.
MAX_LENS_BRANCHES = 6

DISCOVERY_SETTINGS_DEFAULTS: dict[str, str] = {
    **{f"weights.{key}": str(value) for key, value in DEFAULT_SIGNAL_WEIGHTS.items()},
    # Minimum recommendation score (0-100 scale, matching the emitted
    # `score`). Recommendations scoring below this are dropped at staging time
    # so the feed doesn't pad itself with weak, off-topic matches once the
    # genuinely relevant neighbours run out. 0 = keep everything (legacy
    # behaviour); raise it to tighten the relevance floor.
    "limits.min_score": "0",
    "sources.europe_pmc.enabled": "true",
    "monitor_defaults.author_per_refresh": "20",
    "monitor_defaults.search_limit": "15",
    "monitor_defaults.recency_years": "2",
    # The one preprint switch: whether arXiv and bioRxiv are asked, by Feed
    # monitor searches and by Discovery searches alike.
    "monitor_defaults.include_preprints": "true",
    "embedding_model": S2_SPECTER2_MODEL,
    # Auto-refresh is opt-in (default OFF). A periodic job registers only when
    # its `*_enabled` flag is true AND its interval is > 0. Each page header
    # (Feed, Discovery) holds the switch and the interval beside it, and
    # onboarding asks once. The interval default is a sensible 6h so flipping
    # the switch on "just works" without a second step. Out of the box
    # everything stays OFF because the flags default to "false".
    "schedule.refresh_enabled": "false",
    "schedule.refresh_interval_hours": "6",
    "schedule.feed_refresh_enabled": "false",
    "schedule.feed_refresh_interval_hours": "6",
    "recommendation_mode": "balanced",
}


# The allowed range of each numeric setting, ``key -> (lowest, highest)``. The
# API models refuse a value outside it, the runtime readers clamp a stored one
# into it (:func:`bounded_int`, :func:`bounded_float`), and the Settings screens
# read a copy (``frontend/src/lib/discoverySettingBounds.ts``) that a test
# compares with this table.
DISCOVERY_SETTING_BOUNDS: dict[str, tuple[float, float]] = {
    **{f"weights.{key}": (0.0, 1.0) for key in DEFAULT_SIGNAL_WEIGHTS},
    "limits.min_score": (0, 100),
    "schedule.refresh_interval_hours": (0, 168),
    "schedule.feed_refresh_interval_hours": (0, 168),
    "monitor_defaults.author_per_refresh": (1, 100),
    "monitor_defaults.search_limit": (1, 50),
    "monitor_defaults.recency_years": (0, 10),
}


def bounded_int(settings: Mapping[str, str], key: str) -> int:
    """An integer setting as stored, else its default, clamped into its bounds."""
    lo, hi = DISCOVERY_SETTING_BOUNDS[key]
    return setting_int(settings, key, int(DISCOVERY_SETTINGS_DEFAULTS[key]), int(lo), int(hi))


def bounded_float(settings: Mapping[str, str], key: str) -> float:
    """A number setting as stored, else its default, clamped into its bounds."""
    lo, hi = DISCOVERY_SETTING_BOUNDS[key]
    return setting_float(settings, key, float(DISCOVERY_SETTINGS_DEFAULTS[key]), lo, hi)


def merge_discovery_defaults(values: Mapping[str, str] | None = None) -> dict[str, str]:
    """Return discovery settings merged with canonical defaults."""
    merged = dict(DISCOVERY_SETTINGS_DEFAULTS)
    if values:
        for key, value in values.items():
            merged[key] = value
    return merged


def read_discovery_settings(conn: sqlite3.Connection) -> dict[str, str]:
    """Every ``discovery_settings`` row as text, over the defaults table.

    The one reader of the store: every key of :data:`DISCOVERY_SETTINGS_DEFAULTS`
    is present, as stored or as its default, and rows the table does not know
    (add-on schema versions, cursors) pass through. The table is part of the
    core schema, so a store without it is an error, never the defaults.
    """
    rows = conn.execute("SELECT key, value FROM discovery_settings").fetchall()
    return merge_discovery_defaults({str(row[0]): row[1] for row in rows})


def read_discovery_setting(
    conn: sqlite3.Connection, key: str, default: str | None = None
) -> str | None:
    """One ``discovery_settings`` value as stored, else ``default``.

    The single-key reader of the store, for keys read on their own (the AI
    provider, add-on schema versions, cursors, walkthrough records, user
    fields). It does not merge the defaults table: a caller that wants every
    key over its default uses :func:`read_discovery_settings`. The table is part
    of the core schema, so a store without it raises, as it does for the bulk
    reader.
    """
    # Look the one key up; the first column is the value for tuple and Row rows.
    row = conn.execute("SELECT value FROM discovery_settings WHERE key = ?", (key,)).fetchone()
    # An absent key reads as the caller's default (the column is NOT NULL).
    return default if row is None else str(row[0])
