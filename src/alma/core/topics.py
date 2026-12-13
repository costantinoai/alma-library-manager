"""Shared helpers for OpenAlex topic scores.

OpenAlex ``publication_topics`` rows carry a relevance ``score``. This module
is the single backend source for reading that score into a bounded relevance
that weights a topic's signal.

The helpers here are read-time only. Raw ``publication_topics`` rows stay intact
for auditability, manual topic cleanup, and future re-tuning.
"""

from __future__ import annotations

from typing import Any

from alma.core.scoring_math import clamp

__all__ = [
    "DEFAULT_TOPIC_SCORE",
    "topic_relevance",
    "topic_score_value",
]


DEFAULT_TOPIC_SCORE = 0.5
"""Fallback relevance for legacy rows without a stored OpenAlex score."""


def topic_score_value(raw_score: Any, *, default: float = DEFAULT_TOPIC_SCORE) -> float:
    """Parse a topic score into a bounded numeric relevance.

    ``None``/invalid scores are treated as ``default`` so legacy topic rows do not
    silently disappear. Values are clamped to OpenAlex's expected ``[0, 1]`` range.
    """
    try:
        value = float(default if raw_score is None else raw_score)
    except (TypeError, ValueError):
        value = float(default)
    return clamp(value, 0.0, 1.0)


def topic_relevance(raw_score: Any, *, default: float = DEFAULT_TOPIC_SCORE) -> float:
    """Score used as a multiplier after a topic has passed any confidence gate."""
    return max(0.1, topic_score_value(raw_score, default=default))
