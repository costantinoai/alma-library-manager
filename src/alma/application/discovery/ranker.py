"""The one ranker for every paper score in ALMa.

Discovery, Feed and Online Search all rank through :func:`rank_candidate`, so a
paper cannot score differently depending on which page you opened.  Production
uses a repaired family-level hand prior.

The score is built in exactly three moves, and :func:`repaired_prior_score`
emits all three so the UI can show *only* and *all* of what produced it:

1. every family's value is derived from its atoms (:data:`FAMILY_SPECS`),
2. families are weighted with FIXED weights (unmeasured ones imputed at their
   corpus prior mean),
3. the bounded retraction adjustment (:data:`_RETRACTION_PENALTY`) is added
   and the result is clipped to 0..100.

Invariant, asserted by ``tests/test_score_explanation_closure.py``::

    sum(family points) + sum(adjustment points) + clipped == final_score

``FAMILY_SPECS`` is the single source of truth for what reaches a score. Both
the value and its explanation are derived from it, so the UI can never describe
a formula the scorer is not running — and a measured input nobody declared here
cannot move a score silently.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from alma.discovery.defaults import (
    DEFAULT_SIGNAL_WEIGHTS,
    TEXT_SIMILARITY_SEMANTIC_SHARE,
)

from .calibration import UNCALIBRATED, ScoringCalibration
from .features import build_feature_snapshot

if TYPE_CHECKING:
    from .adaptive_weights import LearnedWeights

# v5: the Signal Lab region + utility heads enter the score as an explained
# adjustment (they were measured and discarded in v4), and the immutable
# snapshot records their signed inputs plus the effective weights.
# v6: how inputs are READ changed. Semantic atoms go through the shared
# similarity calibration instead of raw cosines, `fwci` through a log ratio,
# the citation graph pair corroborates instead of competing, and the atom that
# was `min()` of its own groupmates left the semantic group. Same inputs, same
# weights, different arithmetic — so a v5 score and a v6 score are not
# comparable and stored explanations must not be mixed.
# v7: lexical atoms read through the lexical calibration, the feedback family is
# a bounded weighted mean of its two estimates instead of a clamped sum, and
# every `prior_mean` was re-measured on a random corpus sample through the real
# measurement path (`calibration.build_scoring_calibration`). Bumped so a score
# computed under the v6 arithmetic is never read as comparable with these.
# v8: the Signal Lab heads left main with the feature (D25). The score is
# families + the retraction adjustment, nothing else, so a v7 score carries two
# adjustment rows a v8 score does not and the two must not be mixed.
# v9: the Citation family's count atom reads citations FOR THE PAPER'S AGE
# (`core.scoring_math.impact_for_age`, ledger 109): 0.5 = as expected for its
# age, where v8 read log(count)/log(1000) and gave every new paper 0.
# v12: one current verdict per paper (`signal_projection.load_paper_verdicts`):
# its events, else its rating, else a legacy recommendation action, never their
# sum; the feedback centroid and the negative taste documents read the same
# verdicts. The Feedback family of a v11 and a v12 score are not comparable.
# v13: membership alone is a small positive verdict (`SAVE_VERDICT`, the last
# step of the resolver), so a plain Save now moves the Feedback family.
# v14: the Preference family reads the one verdict per paper carried to its
# topics and authors (`feedback_substrate.get_preference_affinity_signal`),
# not the per-event `preference_profiles` accumulator.
# v15: taste is branch-local (D26). A candidate attributed to a branch is
# measured against that branch's own seeds and verdicts (profile, centroids,
# exemplars, lexical profile, projected feedback, Preference maps, citation
# fabric, seed support, graph proximity); an ambiguous or lens-wide one against
# the lens's. Calibration reads no verdict. A v14 and a v15 score of a branch
# candidate are not comparable.
# v15c: a penalty is contrastive and never a bonus when unknown. It costs only
# what the negative reading exceeds the family's reward reading, and an
# unmeasured negative is read at the family prior (a branch with no passed-on
# papers no longer escapes the penalty that a lens-wide candidate pays).
# v16: Recommendation Mode no longer multiplies family weights; it sets the
# deck's edge share (`mode_policy`). Explore and Exploit scores of a v15 and a
# v16 card are not comparable; Balanced scores are unchanged.
RANKER_VERSION = "discovery-v16-mode-is-edge-share"

# Bounded post-family penalty. Retraction is a verified lifecycle fact, not
# missingness, so it sits outside the families where no signal can hide it.
_RETRACTION_PENALTY = 0.45


@dataclass(frozen=True)
class Atom:
    """One measured input to a family, and how it enters that family's value.

    ``role`` decides the combinator:

    * ``sum``     — adds ``weight * value``.
    * ``max``     — competes inside ``group``; the group adds
      ``weight * max(member values)`` once.  Used where two views of the same
      evidence would otherwise be double-paid (three similarity views of one
      embedding, two graph views of one citation neighbourhood).
    * ``penalty`` — subtracts ``weight * max(0, value - reward)``, where
      ``reward`` is the family's reward reading: it costs only where the paper
      is closer to what was passed on than to what is kept. An unmeasured
      penalty is read at the family prior. It never makes a family "available"
      on its own.

    ``curve`` says HOW the raw value is mapped into [0, 1], and ``scale`` is
    that curve's parameter:

    * ``linear`` (default) — ``value / scale``, for inputs already on a bounded
      or near-uniform range.
    * ``log_ratio`` — for a RATIO to a reference point, where 1.0 means "average"
      and the tail runs orders of magnitude past it:
      ``0.5 + 0.5 * log10(value) / scale``, so 1.0 maps to the middle and
      ``scale`` counts the decades either side that reach the ends.
    * ``lexical`` — the same idea for a lexical overlap fraction, through the
      lexical table of that one calibration.
    * ``similarity`` — for a cosine, through the ONE shared calibration
      (``core.scoring_math.calibrate_similarity_score``), which maps it to its
      percentile in the corpus. A cosine has no useful absolute scale: measured
      over 11k papers, similarity to one library spans 0.785 to 0.956 between
      the 1st and 99th percentiles. Reading that raw let a family holding the
      second-largest weight move the ranking by 0.23 points out of 100 — the
      user's slider silently overridden by the units of the measurement.

    ``fwci`` is the reason the second exists. It is a ratio to the field average
    and it is heavy-tailed: measured over 6,108 papers, the median is 0.16 and
    the maximum 8,825. Dividing by 3 put 22.5% of papers at the ceiling and
    squeezed the median to 0.05, so the input mostly distinguished "enormous"
    from "everything else". Two decades either side of the field average
    (0.01 -> 0, 1 -> 0.5, 100 -> 1) leaves 1% at the ceiling and a median of
    0.30 — a signal that varies where the papers actually are.
    """

    key: str
    label: str
    weight: float
    role: str = "sum"
    group: str = ""
    scale: float = 1.0
    curve: str = "linear"


@dataclass(frozen=True)
class FamilySpec:
    """A ranking family: one weighted question about a paper."""

    key: str
    label: str
    description: str
    #: The settings key whose slider drives this family's weight.
    weight_setting: str
    #: That setting's default, used when it is absent from the settings map.
    #: Mirrors ``alma.discovery.defaults.DISCOVERY_SETTINGS_DEFAULTS``.
    weight_default: float
    #: Fraction of that setting's value this family takes (``text_similarity``
    #: drives both semantic and lexical).
    weight_share: float = 1.0
    #: What this family scores on a typical paper, measured over the corpus.
    #: Used to IMPUTE the family when it could not be measured, so an unknown
    #: neither rewards nor punishes the paper — see `repaired_prior_score`.
    prior_mean: float = 0.5
    atoms: tuple[Atom, ...] = field(default_factory=tuple)
    #: How each ``max``-role group combines its members: ``"max"`` (default) or
    #: ``"noisy_or"``. Declared per group because the right answer depends on
    #: what the members ARE:
    #:
    #: * ``max`` when they are the same evidence measured several ways. Paying
    #:   each would multiply one fact by however many ways we happened to
    #:   measure it.
    #: * ``noisy_or`` (``1 - Π(1 - v)``) when they are DIFFERENT evidence for
    #:   the same question. Two independent reasons to believe should beat one,
    #:   but sub-additively — corroboration, not double payment. Bounded in
    #:   [0, 1] and monotone, so it still cannot exceed the group's weight.
    combine: dict[str, str] = field(default_factory=dict)

# The ten families, in default-weight order. Every number that reaches a score
# is declared here — there is no second place to look.
#
# `prior_mean` values were measured 2026-09-06 on 800 RANDOM corpus papers
# scored through the real measurement path with the real profile (never a
# Discovery deck, which retrieval already selected for these very quantities);
# `calibration.build_scoring_calibration` runs that measurement on each install
# and its `calibration.prior` replaces these values once built. `retrieval` cannot be
# measured that way — a corpus paper has run through no retrieval — and keeps
# its declared value. Re-measure after any change to how a family is read.
FAMILY_SPECS: tuple[FamilySpec, ...] = (
    FamilySpec(
        key="semantic",
        label="Semantic",
        description="Embedding similarity to what you already keep.",
        weight_setting="weights.text_similarity",
        weight_default=DEFAULT_SIGNAL_WEIGHTS["text_similarity"],
        prior_mean=0.452,
        weight_share=TEXT_SIMILARITY_SEMANTIC_SHARE,
        atoms=(
            Atom("semantic_similarity_centroid_raw", "Library centroid", 1.0, "max", "positive", curve="similarity"),
            Atom("semantic_similarity_exemplar_raw", "Closest exemplar", 1.0, "max", "positive", curve="similarity"),
            # `semantic_similarity_support_raw` used to sit in this group as a
            # third competitor. It is defined as `min(centroid, exemplar)`
            # (`similarity.py`), so in a group that pays the MAXIMUM it could
            # never win — not on this corpus, but arithmetically, always. It
            # won 0 of 138 measured papers and dropping it moved no score by
            # any amount. It stays recorded as a diagnostic (the two views
            # agreeing is worth seeing) and out of the arithmetic.
            Atom("semantic_similarity_negative_raw", "Similarity to passed-on papers", 0.5, "penalty", curve="similarity"),
        ),
    ),
    FamilySpec(
        key="topic",
        label="Topic",
        description="Overlap with the topics your rated papers cluster on.",
        weight_setting="weights.topic_score",
        weight_default=DEFAULT_SIGNAL_WEIGHTS["topic_score"],
        prior_mean=0.688,
        atoms=(Atom("topic_score", "Topic overlap", 1.0),),
    ),
    FamilySpec(
        key="retrieval",
        label="Retrieval",
        description="How strongly the search channels surfaced it, and how many agreed.",
        weight_setting="weights.source_relevance",
        weight_default=DEFAULT_SIGNAL_WEIGHTS["source_relevance"],
        prior_mean=0.642,
        atoms=(
            Atom("retrieval_rrf_semantic", "Vector channel rank", 0.75, "max", "rrf"),
            Atom("retrieval_rrf_lexical", "Lexical channel rank", 0.75, "max", "rrf"),
            Atom("retrieval_rrf_citation", "Citation channel rank", 0.75, "max", "rrf"),
            Atom("retrieval_rrf_taste", "Taste channel rank", 0.75, "max", "rrf"),
            Atom("retrieval_family_count", "Channels that agreed", 0.25, "sum", scale=4.0),
        ),
    ),
    FamilySpec(
        key="author",
        label="Author",
        description="Authors you follow or repeatedly save.",
        weight_setting="weights.author_affinity",
        weight_default=DEFAULT_SIGNAL_WEIGHTS["author_affinity"],
        prior_mean=0.588,
        atoms=(Atom("author_affinity", "Author affinity", 1.0),),
    ),
    FamilySpec(
        key="lexical",
        label="Lexical",
        description="Terminology overlap — the words, not the meaning.",
        weight_setting="weights.text_similarity",
        weight_default=DEFAULT_SIGNAL_WEIGHTS["text_similarity"],
        prior_mean=0.380,
        weight_share=1.0 - TEXT_SIMILARITY_SEMANTIC_SHARE,
        atoms=(
            # Same rule as the semantic atoms: a raw overlap fraction goes through
            # the ONE lexical calibration before anything weights it.
            Atom("lexical_similarity_word_raw", "Word overlap", 0.45, curve="lexical"),
            Atom("lexical_similarity_char_raw", "Character n-grams", 0.35, curve="lexical"),
            Atom("lexical_similarity_term_raw", "Key terms", 0.20, curve="lexical"),
            Atom("lexical_similarity_negative_penalty", "Overlap with passed-on papers", 0.5, "penalty", curve="lexical"),
        ),
    ),
    FamilySpec(
        key="recency",
        label="Recency",
        description="How recently it was published.",
        weight_setting="weights.recency_boost",
        weight_default=DEFAULT_SIGNAL_WEIGHTS["recency_boost"],
        prior_mean=0.325,
        atoms=(Atom("recency_boost", "Publication recency", 1.0),),
    ),
    FamilySpec(
        key="citation",
        label="Citation",
        description="Citation weight, and citation-graph proximity to your library.",
        weight_setting="weights.citation_quality",
        weight_default=DEFAULT_SIGNAL_WEIGHTS["citation_quality"],
        # Re-measured 2026-11-08 for v9 (citations for age) with
        # `calibration.build_scoring_calibration` on the 1 Nov 2026 library copy:
        # 0.257, where the same sample read 0.163 under v8's log count.
        prior_mean=0.257,
        # Shared references and co-citation are DIFFERENT relations — measured
        # correlation 0.59, and each decides the group's value on a large share
        # of papers — so a paper with both deserves more than a paper with one.
        # The two PPR walks are near-duplicates (0.92) over nested populations,
        # so they keep competing.
        combine={"graph": "noisy_or", "ppr": "max"},
        atoms=(
            Atom("citation_quality", "Citations for its age", 0.50),
            Atom("fwci", "Field-weighted impact", 0.10, scale=2.0, curve="log_ratio"),
            Atom("coupling_strength", "Shared references with your library", 0.20, "max", "graph"),
            Atom("cocitation_strength", "Cited alongside your library", 0.20, "max", "graph"),
            Atom("seed_support", "Cited by your library papers", 0.20, "max", "graph"),
            Atom("ppr_library_raw", "Graph proximity to library", 0.20, "max", "ppr"),
            Atom("ppr_loved_raw", "Graph proximity to loved papers", 0.20, "max", "ppr"),
        ),
    ),
    FamilySpec(
        key="feedback",
        label="Feedback",
        description="Your explicit verdicts on similar papers.",
        weight_setting="weights.feedback_adj",
        weight_default=DEFAULT_SIGNAL_WEIGHTS["feedback_adj"],
        prior_mean=0.657,
        atoms=(Atom("feedback_adj", "Feedback adjustment", 1.0),),
    ),
    FamilySpec(
        key="preference",
        label="Preference",
        description="Your verdicts, carried to the topics and authors of the papers you judged.",
        weight_setting="weights.preference_affinity",
        weight_default=DEFAULT_SIGNAL_WEIGHTS["preference_affinity"],
        prior_mean=0.513,
        atoms=(Atom("preference_affinity", "Preference affinity", 1.0),),
    ),
    FamilySpec(
        key="venue",
        label="Venue",
        description="Journals and conferences you read.",
        weight_setting="weights.journal_affinity",
        weight_default=DEFAULT_SIGNAL_WEIGHTS["journal_affinity"],
        prior_mean=0.198,
        atoms=(Atom("journal_affinity", "Venue affinity", 1.0),),
    ),
)

_SPEC_BY_KEY = {spec.key: spec for spec in FAMILY_SPECS}


def _clip(value: float, low: float = 0.0, high: float = 1.0) -> float:
    return max(low, min(high, float(value)))


def _atom_reading(snapshot: dict, atom: Atom, calibration: ScoringCalibration) -> tuple[float, bool]:
    """Return ``(clipped value, available)`` for one atom of a family."""

    detail = snapshot.get(atom.key) or {}
    if not isinstance(detail, dict) or not detail.get("availability"):
        return 0.0, False
    raw = float(detail.get("value") or 0.0)
    if atom.curve in ("similarity", "lexical"):
        # Through THIS install's derived table (corpus percentile); raw when
        # the install has not been measured yet.
        reading = calibration.read(atom.key, raw)
    elif atom.curve == "log_ratio":
        # A ratio of 0 is "no measured impact at all", which the log cannot
        # express; the floor puts it at the bottom of the range rather than at
        # negative infinity.
        reading = 0.5 + 0.5 * math.log10(max(raw, 1e-3)) / atom.scale
    else:
        reading = raw / atom.scale
    return _clip(reading), True


def _family_reading(
    snapshot: dict, spec: FamilySpec, calibration: ScoringCalibration | None = None
) -> tuple[float, bool, list[dict]]:
    """Derive one family's value, availability and per-atom explanation.

    A family is *available* when at least one of its non-penalty atoms was
    measured. Unknown costs nothing and buys nothing, at every level: a family
    with no measured reward atom takes its calibrated prior, and inside a
    measured family an unmeasured atom (or a group with no measured member)
    is imputed at that same prior instead of adding 0, so a paper is never
    ranked by how completely it happens to be measured.

    A penalty always applies and is contrastive: it subtracts
    ``weight * max(0, n - R)``, with ``R`` the reward part (measured or
    imputed, on [0, 1] because a family's reward weights sum to 1) and ``n``
    the penalty's reading, in the same calibrated units. An unmeasured penalty
    is read at the prior too, so having no negative evidence neither rewards
    nor punishes a paper against one whose negatives were measured.

    Returns
    -------
    tuple[float, bool, list[dict]]
        The family value in [0, 1] (what the score uses), whether any reward
        atom was measured, and one explanation entry per atom (``imputed``
        marks an atom filled at the prior).
    """

    calibration = calibration or UNCALIBRATED
    prior = calibration.prior(spec.key, spec.prior_mean)
    atoms: list[dict] = []
    reward = 0.0
    penalties: list[tuple[float, float]] = []
    available = False
    # `max`-role atoms share a group; the group pays its weight ONCE, combined
    # by the family's declared policy (`FamilySpec.combine`) over its measured
    # members; a group with none is imputed at the prior.
    max_groups: dict[str, tuple[float, float, bool]] = {}
    group_best: dict[str, tuple[str, float]] = {}

    for atom in spec.atoms:
        value, atom_available = _atom_reading(snapshot, atom, calibration)
        if atom_available and atom.role != "penalty":
            available = True
        atoms.append(
            {
                "key": atom.key,
                "label": atom.label,
                "value": round(value, 6),
                "weight": round(atom.weight, 6),
                "role": atom.role,
                "group": atom.group or None,
                "available": atom_available,
                "imputed": not atom_available,
                # Filled in below for grouped atoms: did THIS atom's value reach
                # the score? Published rather than left for the reader to infer,
                # because the answer now depends on the group's combine policy
                # and a UI recomputing it would drift from the scorer.
                "counted": atom_available,
            }
        )
        if atom.role == "max":
            mode = spec.combine.get(atom.group, "max")
            group_weight, best_value, measured = max_groups.get(
                atom.group, (atom.weight, 0.0, False)
            )
            if not atom_available:
                max_groups[atom.group] = (group_weight, best_value, measured)
                continue
            if mode == "noisy_or":
                combined = 1.0 - (1.0 - _clip(best_value)) * (1.0 - _clip(value))
            else:
                combined = max(best_value, value)
            max_groups[atom.group] = (group_weight, combined, True)
            leader_key, leader_value = group_best.get(atom.group, ("", -1.0))
            if value > leader_value:
                group_best[atom.group] = (atom.key, value)
        elif atom.role == "penalty":
            # Applied once the reward part is known; unknown is read at the prior.
            penalties.append((atom.weight, value if atom_available else prior))
        else:
            reward += atom.weight * (value if atom_available else prior)

    # Under `max` only the strongest member is paid; under `noisy_or` every
    # measured member contributes.
    for entry in atoms:
        group = entry["group"]
        if not group or entry["role"] != "max":
            continue
        if not entry["available"]:
            entry["counted"] = False
        elif spec.combine.get(group, "max") == "max":
            entry["counted"] = group_best.get(group, ("", 0.0))[0] == entry["key"]

    for group_weight, group_value, measured in max_groups.values():
        reward += group_weight * (group_value if measured else prior)

    # No reward atom measured: the whole reward part is the prior.
    if not available:
        reward = prior
    # Each penalty costs only what its reading exceeds the reward reading: a paper
    # closer to what was passed on than to what is kept. A constant closeness to
    # the negatives (they sit near everything in one corpus) then costs nothing.
    penalty = sum(weight * max(0.0, value - reward) for weight, value in penalties)
    return _clip(reward - penalty), available, atoms


def repaired_prior_score(
    snapshot: dict,
    *,
    weights: dict[str, float] | None = None,
    calibration: ScoringCalibration | None = None,
) -> tuple[float, dict]:
    """Score every family once and return the closed explanation.

    **Weights are FIXED — never rescaled per paper.** A score is a ranking key,
    so its only job is to compare papers against each other, and a denominator
    that changes per paper destroys exactly that. Two papers scoring 69 must
    mean the same thing.

    Renormalising over "available" families (shipped briefly in v0.22.0) broke
    that, and it broke it in a biased direction: the families that go missing
    are the ones papers score BADLY on (measured corpus means: citation 0.28,
    lexical 0.27, semantic 0.51 — against feedback 0.96, topic 0.74). Dropping
    a weak family and handing its weight to the strong ones is a free upgrade,
    so a paper rose by having less evidence. Prod showed it: Feed rows (3
    families missing) averaged 68.1 against Discovery's 62.0 with all ten.

    A family that could not be measured is IMPUTED at its corpus prior mean
    (``FamilySpec.prior_mean``) instead. Unknown then costs nothing and buys
    nothing, and the denominator stays constant, so scores remain comparable
    across papers and across surfaces. Zero-filling would be the opposite
    error — it ranks by hydration completeness, which is the trap that got
    ``usefulness_boost`` deleted.

    Returns ``(score, explanation)``; the explanation's family points,
    adjustment points and clipping term sum exactly to the score.
    """

    configured = weights or resolve_family_weights(None)
    calibration = calibration or UNCALIBRATED
    readings = {spec.key: _family_reading(snapshot, spec, calibration) for spec in FAMILY_SPECS}

    families: list[dict] = []
    points_total = 0.0
    for spec in FAMILY_SPECS:
        measured_value, available, atoms = readings[spec.key]
        # The reading already imputes every unmeasured part at the prior. `value`
        # is what the score actually used, so the arithmetic on screen always
        # reconciles; `available` tells the UI to label a wholly unmeasured
        # family as an estimate rather than an observation.
        prior = calibration.prior(spec.key, spec.prior_mean)
        value = measured_value
        weight = max(0.0, configured.get(spec.key, 0.0))
        points = 100.0 * weight * value
        points_total += points
        families.append(
            {
                "key": spec.key,
                "label": spec.label,
                "description": spec.description,
                "value": round(value, 6),
                "weight": round(weight, 6),
                "points": round(points, 6),
                "available": available,
                "imputed": not available,
                "prior_mean": round(prior, 6),
                "atoms": atoms,
            }
        )

    retraction_value, retraction_available = _atom_reading(
        snapshot, Atom("is_retracted", "Retracted", 1.0), calibration
    )
    retraction_points = -100.0 * _RETRACTION_PENALTY * retraction_value
    adjustments = [
        {
            "key": "retraction",
            "label": "Retracted",
            "description": "A retracted paper is capped down regardless of every other signal.",
            "points": round(retraction_points, 6),
            "available": retraction_available,
            "atoms": [],
        },
    ]

    raw_total = points_total + retraction_points
    score = _clip(raw_total, 0.0, 100.0)
    explanation = {
        "ranker_version": RANKER_VERSION,
        "final_score": round(score, 6),
        # What an all-average paper scores under the same weights — the point
        # a reader should compare `final_score` against. Not part of the
        # closure sum; it is a reference, not a contribution.
        "reference_score": round(
            sum(
                100.0 * configured.get(spec.key, 0.0) * calibration.prior(spec.key, spec.prior_mean)
                for spec in FAMILY_SPECS
            ),
            6,
        ),
        # Which derived calibration read the inputs (None ⇒ uncalibrated).
        "calibration": calibration.generation,
        "families": families,
        "adjustments": adjustments,
        # Closes the invariant when the raw total left the 0..100 band.
        "clipped": round(score - raw_total, 6),
    }
    return round(score, 6), explanation


def typical_prior_score(
    scoring_settings: dict[str, str] | None = None,
    calibration: ScoringCalibration | None = None,
) -> float:
    """The score a paper at every family's corpus prior would get, under the
    active weights. THE reference point for reading a score.

    The scale runs 0..100, but a paper that is average on everything does not
    score 50 — it scores whatever the weighted priors sum to (about 58 at the
    shipped defaults). The meter used to colour anything under 70 as a caution,
    so the typical candidate read as a warning. A score is only meaningful
    relative to this number, so the ranker publishes it beside every score.
    """

    weights = resolve_family_weights(scoring_settings)
    calibration = calibration or UNCALIBRATED
    return round(
        sum(
            100.0 * weights[spec.key] * calibration.prior(spec.key, spec.prior_mean)
            for spec in FAMILY_SPECS
        ),
        6,
    )


def rank_candidate(
    candidate: dict,
    *,
    timestamp: str,
    scoring_settings: dict[str, str] | None = None,
    calibration: ScoringCalibration | None = None,
) -> tuple[float, dict]:
    """Rank ONE candidate. The single entry point for Feed and Online Search.

    Discovery ranks in bulk through :func:`apply_repaired_prior`; both land on
    the same families, weights and explanation, which is what keeps a paper's
    score identical on every surface that shows it.
    """

    ranked = {"_": candidate}
    apply_repaired_prior(
        ranked, timestamp=timestamp, scoring_settings=scoring_settings, calibration=calibration
    )
    return float(candidate["score"]), candidate["score_breakdown"]


def apply_repaired_prior(
    candidates: dict[str, dict],
    *,
    timestamp: str,
    scoring_settings: dict[str, str] | None = None,
    calibration: ScoringCalibration | None = None,
    learned: LearnedWeights | None = None,
) -> None:
    """Attach immutable features and write the ranking score in place.

    ``learned`` holds the lens's learned offsets per unit
    (``adaptive_weights.load_learned_weights``). A card of a unit with an
    offset is scored with that unit's weights; every other card, and every
    card when ``learned`` is None, with the configured weights.
    """

    configured_weights = resolve_family_weights(scoring_settings)
    calibration = calibration or UNCALIBRATED
    calibration_record = calibration.as_dict()
    # One resolved weight map per unit, so each unit renormalises once.
    unit_weights: dict[str, dict[str, float]] = {}
    for candidate in candidates.values():
        unit, generation, theta = (
            learned.for_candidate(candidate) if learned is not None else (None, None, None)
        )
        if theta is not None:
            if unit not in unit_weights:
                unit_weights[unit] = resolve_family_weights(scoring_settings, theta=theta)
            active_weights = unit_weights[unit]
        else:
            active_weights = configured_weights
        reward, exposure = build_feature_snapshot(candidate, timestamp=timestamp)
        score, explanation = repaired_prior_score(
            reward, weights=active_weights, calibration=calibration
        )
        # What the score was computed WITH, next to what it was computed FROM,
        # so an immutable observation can be replayed under the same settings
        # and any later drift in weights or model generation is visible.
        ranking_weights = {
            "ranker_version": RANKER_VERSION,
            "families": dict(active_weights),
            # The derived tables and priors this score was read through, so a
            # replay is exact even after the calibration has been rebuilt.
            "calibration": calibration_record,
        }
        if theta is not None:
            # Which learned state moved these weights (D26: one unit, one state).
            ranking_weights["unit"] = unit
            ranking_weights["generation"] = generation
        exposure["ranking_weights"] = ranking_weights
        candidate["reward_features"] = reward
        candidate["exposure_features"] = exposure
        candidate["score"] = score
        candidate["prior_score"] = score
        breakdown = candidate.get("score_breakdown") or {}
        breakdown["ranker_version"] = RANKER_VERSION
        breakdown["explanation"] = explanation
        breakdown["final_score"] = score
        candidate["score_breakdown"] = breakdown


def replay_inputs(
    snapshot: dict, calibration: ScoringCalibration | None = None
) -> tuple[dict[str, float], float]:
    """What a stored snapshot contributes to a score under ANY weights.

    The score is ``100 * sum(weight * value) + adjustment`` before the 0..100
    clip, so a learner can replay a logged card under candidate weights with
    the same family readings :func:`repaired_prior_score` used.

    Parameters
    ----------
    snapshot : dict
        A card's stored reward features.
    calibration : ScoringCalibration, optional
        The calibration the card was scored through (its logged record).

    Returns
    -------
    tuple of (dict of str to float, float)
        Each family's value in [0, 1], and the retraction points.
    """
    calibration = calibration or UNCALIBRATED
    values = {
        spec.key: _family_reading(snapshot, spec, calibration)[0] for spec in FAMILY_SPECS
    }
    retraction_value, _ = _atom_reading(
        snapshot, Atom("is_retracted", "Retracted", 1.0), calibration
    )
    return values, -100.0 * _RETRACTION_PENALTY * retraction_value


def resolve_family_weights(
    settings: dict[str, str] | None,
    theta: dict[str, float] | None = None,
) -> dict[str, float]:
    """Map the user-visible weight sliders onto family weights.

    Each family declares which setting drives it and what share of it it takes
    (``FamilySpec.weight_setting`` / ``weight_share``), so adding a family is a
    one-line change here-adjacent instead of a second mapping to keep in sync.

    ``theta`` is a learned log-offset per family (``adaptive_weights``): each
    configured weight is multiplied by ``exp(theta[family])`` before the one
    renormalisation, so a slider at 0 stays at 0 and ``None`` (or all zeros)
    gives exactly the configured weights.
    """

    settings = settings or {}
    theta = theta or {}

    def configured(spec: FamilySpec) -> float:
        try:
            raw = float(settings.get(spec.weight_setting, spec.weight_default))
        except (TypeError, ValueError):
            raw = spec.weight_default
        weight = max(0.0, raw) * spec.weight_share
        offset = float(theta.get(spec.key, 0.0))
        return weight * math.exp(offset) if offset else weight

    raw = {spec.key: configured(spec) for spec in FAMILY_SPECS}
    total = sum(raw.values())
    if total <= 0.0:
        raise ValueError("At least one Discovery ranking weight must be positive")
    return {family: weight / total for family, weight in raw.items()}
