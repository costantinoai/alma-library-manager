"""Recommendation Mode: what each mode does to a Discovery deck.

The one owner of the mode. A mode fixes two things and nothing else:

* the **edge share**, the part of the deck given to edge cards (papers moderately
  close to a branch and tied to its seeds by citations, `edge_band`), the rest
  being a firm core reservation (`exploration.build_slate`);
* the **branch temperature**, how far a branch's retrieval spreads
  (`seed_profile._resolve_branch_temperature`).

It never touches the ranking weights (ledger 132: weights are the configured
baseline, later learned per branch). Every reader goes through
:func:`resolve_mode_policy`, so no second place interprets the stored string.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, get_args

from alma.discovery.defaults import DISCOVERY_SETTINGS_DEFAULTS

#: A value the `recommendation_mode` setting may be written with (the Settings
#: API refuses any other).
RecommendationMode = Literal["exploit", "balanced", "explore"]
#: The stored values of the `recommendation_mode` setting, narrowest first.
RECOMMENDATION_MODES: tuple[str, ...] = get_args(RecommendationMode)
#: The mode an unset or unknown stored value reads as: its one default.
DEFAULT_RECOMMENDATION_MODE = DISCOVERY_SETTINGS_DEFAULTS["recommendation_mode"]


@dataclass(frozen=True)
class ModePolicy:
    """What one Recommendation Mode sets.

    Attributes
    ----------
    mode : str
        The mode's stored name.
    edge_share : float
        Fraction of the deck reserved for edge cards; the rest is core.
    branch_temperature : float
        Branch spread in [0, 1] when the lens sets no Temperature of its own.
    """

    mode: str
    edge_share: float
    branch_temperature: float


#: Fixed budgets (ledger 132 stage 1, `tasks/132/edge_share_spec.md` §2).
#: Exploit keeps a few edge cards so its lenses still test the edges (2 of 50);
#: Balanced sits mid-way in the decided 15-20% (9 of 50); Explore keeps a core
#: majority inside the decided 35-45% (20 of 50). The temperatures are the
#: values the mode fallback always declared; 0.5 and above also draws explore
#: terms from the farthest branch, which is Explore's reach into adjacent areas.
MODE_POLICIES: dict[str, ModePolicy] = {
    "exploit": ModePolicy("exploit", edge_share=0.04, branch_temperature=0.12),
    "balanced": ModePolicy("balanced", edge_share=0.18, branch_temperature=0.28),
    "explore": ModePolicy("explore", edge_share=0.40, branch_temperature=0.55),
}


def normalize_mode(raw: object) -> str:
    """Return the stored mode as one of :data:`RECOMMENDATION_MODES`.

    For reads only: a missing or old stored value reads as the default. A
    write is typed :data:`RecommendationMode`, so bad input is refused there.
    """
    mode = str(raw or "").strip().lower()
    return mode if mode in MODE_POLICIES else DEFAULT_RECOMMENDATION_MODE


def resolve_mode_policy(settings: dict[str, str] | None) -> ModePolicy:
    """The policy of the mode stored in ``settings`` (a Discovery settings map)."""
    return MODE_POLICIES[normalize_mode((settings or {}).get("recommendation_mode"))]
