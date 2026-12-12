"""Which band of a branch a Discovery candidate sits in: core, edge, unknown or too far.

Recommendation Mode gives part of the deck to *edge* cards (`mode_policy`). This
module decides which cards are edge cards, from two measured readings against
the taste the card was scored with (its branch's, else the lens's, D26):

* **semantic closeness**: the larger of the calibrated closeness to the branch
  seed centroid and to its nearest exemplar, the readings the Semantic family
  already takes. It is the card's percentile in this install's corpus, a fixed
  function of the cosine, so it does not depend on the candidate pool: the best
  card of a weak pool is not close for being the best. Centroid and exemplar are
  one axis read twice, so they combine by ``max``.
* **seed-linked graph adjacency**: a seed cites the card, or the card shares
  references with the seeds, or papers cite it together with a seed, each above
  an absolute count. Citation counts, impact and graph walks are never read:
  popularity is not a bridge.

A reading that cannot be trusted is unknown, never zero, and an unknown card
abstains: it is neither edge nor too far, and competes for the core allocation by
score as every card did before. The band never reads a family weight, so a weight
change never moves a card between bands. Spec: `tasks/132/edge_share_spec.md`.
Changing a threshold here changes the slate policy: bump
`exploration.POLICY_VERSION`.
"""

from __future__ import annotations

from collections.abc import Iterable

#: Calibrated semantic closeness (corpus percentile) at which a card is core:
#: closer to the branch than 90% of the corpus, the tail a deck lives in.
SEMANTIC_CORE = 0.90
#: The absolute relevance floor: below it a card is too far and never shown.
#: Closer to the branch than the median corpus paper.
SEMANTIC_FLOOR = 0.50
#: Seed-linked graph evidence that makes a moderately close card a bridge. The
#: last two are the half-saturation counts of the citation fabric's strengths
#: (`citation_fabric.build_citation_fabric_maps`): half-way to a strong tie.
SEED_SUPPORT_MIN = 1
COUPLING_MIN = 3
COCITATION_MIN = 2

#: The semantic atoms the band reads, both calibrated through one corpus table each.
_SEMANTIC_ATOMS = ("semantic_similarity_centroid_raw", "semantic_similarity_exemplar_raw")


def _semantic_closeness(candidate: dict) -> tuple[float | None, str | None]:
    """The calibrated closeness to the branch, or ``(None, reason)`` when unknown."""
    explanation = (candidate.get("score_breakdown") or {}).get("explanation") or {}
    semantic = next(
        (family for family in explanation.get("families") or [] if family.get("key") == "semantic"),
        {},
    )
    measured = {
        atom["key"]: float(atom.get("value") or 0.0)
        for atom in semantic.get("atoms") or []
        if atom.get("key") in _SEMANTIC_ATOMS and atom.get("available")
    }
    if not measured:
        return None, "no_vector"
    # A paper with neither abstract nor TLDR can only have a title vector, and a
    # title does not carry what the paper is about (D23).
    if not str(candidate.get("abstract") or candidate.get("tldr") or "").strip():
        return None, "title_only_vector"
    # A reading counts only when the install's corpus table mapped it to a
    # percentile; a raw cosine has no absolute scale.
    tables = (
        ((candidate.get("exposure_features") or {}).get("ranking_weights") or {}).get("calibration")
        or {}
    ).get("cdf") or {}
    calibrated = [value for key, value in measured.items() if tables.get(key)]
    if not calibrated:
        return None, "uncalibrated"
    return max(calibrated), None


def _graph_relations(candidate: dict) -> tuple[dict[str, int] | None, list[str]]:
    """The seed-linked counts and the relations that reach their minimum.

    Returns ``(None, [])`` when the citation fabric could not observe the card.
    """
    breakdown = candidate.get("score_breakdown") or {}
    if not candidate.get("citation_fabric_available") and "seed_support_count" not in breakdown:
        return None, []
    counts = {
        "seed_support": int(breakdown.get("seed_support_count") or 0),
        "coupling": int(breakdown.get("coupling_count") or 0),
        "cocitation": int(breakdown.get("cocitation_count") or 0),
    }
    relations = [
        reason
        for reason, key, minimum in (
            ("seed_cites", "seed_support", SEED_SUPPORT_MIN),
            ("shared_references", "coupling", COUPLING_MIN),
            ("co_cited", "cocitation", COCITATION_MIN),
        )
        if counts[key] >= minimum
    ]
    return counts, relations


def assign_band(candidate: dict, *, branched: bool) -> None:
    """Stamp ``candidate["edge_band"]`` with its band, reasons and readings.

    Parameters
    ----------
    candidate : dict
        A ranked candidate (``score_breakdown.explanation`` and
        ``exposure_features`` written by the ranker).
    branched : bool
        Whether the lens has branches. Without branches the lens is the one unit
        every card is tied to; with branches a card is tied only when retrieval
        attributed it to exactly one branch.
    """
    semantic, unknown_semantic = _semantic_closeness(candidate)
    graph, relations = _graph_relations(candidate)

    def stamp(band: str, reasons: list[str]) -> None:
        candidate["edge_band"] = {
            "band": band,
            "reasons": reasons,
            "semantic": None if semantic is None else round(semantic, 6),
            "graph": graph,
        }

    # Checked in the spec's order: what is close, what is too far, what bridges.
    if semantic is None:
        stamp("unknown", [unknown_semantic or "no_vector"])
    elif semantic >= SEMANTIC_CORE:
        stamp("core", ["semantic_core"])
    elif semantic < SEMANTIC_FLOOR:
        stamp("too_far", ["below_relevance_floor"])
    elif branched and candidate.get("branch_attribution") != "retrieval_evidence":
        stamp("unknown", ["no_branch_tie"])
    elif graph is None:
        stamp("unknown", ["graph_unmeasured"])
    elif not relations:
        stamp("unknown", ["no_adjacency"])
    else:
        stamp("edge", ["semantic_moderate", "branch_tie", *relations])


def assign_bands(candidates: Iterable[dict], *, branched: bool) -> None:
    """:func:`assign_band` for every candidate of one refresh."""
    for candidate in candidates:
        assign_band(candidate, branched=branched)
