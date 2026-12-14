"""Canonical data-health assessment — the single source of truth for
"what's wrong with the corpus" (task 24, Pillar 1).

Health used to be recomputed independently in ~5 surfaces (Operational
Status, Insights Diagnostics, papers/authors needs-attention, Overview),
which drifted apart. This module consolidates the detection into ONE
assessor that every surface reads (via the materialised-view layer), so
there is one code path per number = consistency by construction.

It is **pure-read derivation** — no new tables. It reuses the existing
building blocks rather than reinventing them:
- ``corpus_rehydrate.build_enrichment_status`` — per-field missing counts.
- ``embedding_chain.count_s2_fetch_candidates`` and
  ``embeddings.count_local_embed_candidates`` — counts that mirror the actual
  repair SELECTs (so a shown count equals the work a repair would do).
- the active-embedding-model coverage formula used by ``graphs.py``.

Each emitted **dimension** carries not just the metric but the
human-facing *problem* (``explanation``/``impact``) and the *fix*
(``actions``) so the Health cards, needs-attention rows, and operational
states all render the same guidance.

Always read this through ``mv.get(conn, "health:corpus")`` — never call
``assess_corpus`` on the request path (the missing-field aggregate scans
``papers`` with EXISTS subqueries; cheap for a backgrounded MV build,
not for every GET).
"""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from alma.ai.graph_versions import with_version
from alma.application import materialized_views as mv
from alma.core.paper_groups import PAPER_GROUP_DEFECT_KEYS
from alma.core.paper_tiers import maintained_paper_sql
from alma.core.time import utcnow_aware
from alma.services.s2_dispatch import s2_passed_clocks_sql

logger = logging.getLogger(__name__)

# embeddings_ready flips true at this coverage % (user decision 2026-05-25).
EMBEDDINGS_READY_THRESHOLD = 80.0

# Dimension measurement states (H-2 / H-7). The UI renders each distinctly so a
# real failure, an empty corpus, or a switched-off feature can never masquerade
# as a healthy measured "0". ``measured`` is the normal path.
DIM_MEASURED = "measured"
DIM_ERROR = "error"  # the assessor raised — count is unknown, NOT zero
DIM_NOT_APPLICABLE = "not_applicable"  # the feature isn't configured — N/A, not a gap
DIM_INSUFFICIENT_DATA = "insufficient_data"  # empty universe — nothing to measure yet
DIM_QUEUED = "queued"  # the gap is (nearly) all enqueued background work — runs when idle, not a defect (41.3)


@dataclass(frozen=True, slots=True)
class AssessorOutcome:
    """Whether an assessor answered, and — when it did not — what it said.

    Truthy when the measurement succeeded, so every existing ``if not ok:``
    reads the same. What it adds is the CAUSE: the failure used to be logged and
    then dropped, which is why every failed dimension could only say "couldn't
    measure — see logs" and leave the user to go looking.
    """

    label: str
    cause: str | None = None

    def __bool__(self) -> bool:
        return self.cause is None

    @classmethod
    def failed(cls, label: str, cause: object) -> AssessorOutcome:
        """Record a failure verbatim, trimmed. Never invent a cause."""
        text = str(cause or "").strip()
        return cls(label, (text[:160] or "the cause was not recorded"))


def unmeasured_reason(outcome: AssessorOutcome, *, what: str) -> str:
    """The ONE thing a dimension says when its assessor failed.

    Four things a person needs and the old "Couldn't measure — see logs" gave
    none of: WHICH measurement failed, WHY (verbatim, or an explicit "not
    recorded" — never a guessed cause), that the number is unknown rather than
    zero, and exactly where to look and what to press next.

    Both references are real: "Re-assess" is the button on the Health page, and
    the application log is `/api/v1/logs`, where `_safe_assess` writes the
    traceback under that exact assessor label. There is no log viewer in the UI,
    so this does not send anyone to one.
    """
    cause = outcome.cause or "the cause was not recorded"
    return (
        f"{what} could not be measured: {cause}. "
        "The number is unknown, not zero. "
        "Press Re-assess; if it fails again the traceback is in the application "
        f"log (/api/v1/logs), under: health assessor '{outcome.label}'."
    )


def _safe_assess(label: str, fn: Callable[[], Any]) -> tuple[Any, AssessorOutcome]:
    """Run a health assessor; on failure log LOUDLY and signal it (H-2).

    Returns ``(value, outcome)``. A falsy outcome means the assessor raised — the
    caller MUST render a typed ``error`` state, never a healthy zero. A missing
    table / malformed migration / SQL regression must look broken, not green (the
    project's no-silent-failure rule). The traceback goes to the log with the
    assessor label, and the outcome carries the cause so the dimension can say it
    instead of sending the user to go and find it.
    """
    try:
        return fn(), AssessorOutcome(label)
    except Exception as exc:  # deliberately broad: ANY failure must be loud, not silent
        logger.error("health assessor %r failed: %s", label, exc, exc_info=True)
        return None, AssessorOutcome.failed(label, f"{type(exc).__name__}: {exc}")

HEALTH_CORPUS_VIEW_KEY = "health:corpus"

Severity = str  # "ok" | "info" | "warning" | "critical"


# --------------------------------------------------------------------------
# Papers needs-attention predicates — the single source of truth for the
# "this Library paper has a concrete gap" thresholds. The Library landing
# card (``library.py`` ``get_library_workflow_summary``) builds its per-row
# flag columns, its ``issue_count``, AND its ``WHERE``/count clauses from
# these, so the surfaced rows and the headline count can never drift apart
# (they used to repeat the same predicate three times by hand).
#
# Column references are unqualified so a fragment drops straight into any
# ``... FROM papers`` query; the caller adds the membership scope (e.g.
# ``status = 'library'``). Each key is the ``attention_reasons`` ``code``
# the frontend switches on — do not rename without updating the UI.
# Insertion order defines flag-column / issue_count order.
# --------------------------------------------------------------------------

PAPER_ATTENTION_PREDICATES: dict[str, str] = {
    "no_identifier": (
        "(openalex_id IS NULL OR TRIM(openalex_id) = '') "
        "AND (doi IS NULL OR TRIM(doi) = '')"
    ),
    "no_abstract": "abstract IS NULL OR LENGTH(TRIM(abstract)) < 40",
    "no_authors": "authors IS NULL OR LENGTH(TRIM(authors)) < 3",
    # `not_openalex_resolved` is a known state, not a stuck one: every source
    # answered (OpenAlex has no such work, or only Semantic Scholar knows it;
    # `library.enrichment._openalex_answer`). Only a resolve still owed (a
    # source failed, `pending_enrichment`) or a failure is stuck (ingest row 10).
    "enrichment_stuck": (
        "openalex_resolution_status IN ('pending_enrichment', 'failed')"
    ),
}


def paper_attention_flag_columns_sql() -> str:
    """``CASE WHEN <pred> THEN 1 ELSE 0 END AS flag_<code>`` for every predicate.

    Drop into a SELECT list; the resulting ``flag_<code>`` columns are what
    the Library summary's ``_attention_reasons`` reads by name.
    """
    return ",\n".join(
        f"CASE WHEN {pred} THEN 1 ELSE 0 END AS flag_{code}"
        for code, pred in PAPER_ATTENTION_PREDICATES.items()
    )


def paper_attention_issue_count_sql(alias: str = "issue_count") -> str:
    """Sum of the predicate flags, aliased (drives the needs-attention ordering)."""
    terms = "\n    + ".join(
        f"CASE WHEN {pred} THEN 1 ELSE 0 END"
        for pred in PAPER_ATTENTION_PREDICATES.values()
    )
    return f"({terms}) AS {alias}"


def paper_attention_where_sql() -> str:
    """OR of every predicate — a row qualifies if *any* single gap is present."""
    return "\n     OR ".join(
        f"({pred})" for pred in PAPER_ATTENTION_PREDICATES.values()
    )


# --------------------------------------------------------------------------
# Authors needs-attention ladder — single source of truth for which author
# rows the identity resolver couldn't finish and in what severity order.
# Shared so the ``/authors/needs-attention`` row query AND ``assess_authors``
# below select / rank the same buckets (the ladder lived only in the endpoint
# before, so author health had no canonical counterpart). Column refs use the
# ``a.`` alias both callers give the ``authors`` table; status strings are the
# resolver state-machine enum.
# --------------------------------------------------------------------------

# Resolution statuses that qualify a row for attention. 'unresolved' qualifies
# (it lands in the WHERE) but carries no dedicated severity rank → falls to 9.
AUTHOR_ATTENTION_STATUSES: tuple[str, ...] = (
    "error",
    "no_match",
    "needs_manual_review",
    "unresolved",
)

# Status → severity rank (lower = surface first). Mirrors the endpoint's CASE.
_AUTHOR_STATUS_RANK: tuple[tuple[str, int], ...] = (
    ("error", 0),
    ("no_match", 1),
    ("needs_manual_review", 2),
)

# A *followed* author with no OpenAlex id — the resolver never bridged them.
# Ranks just below the explicit failure statuses (severity 3 in the endpoint).
# ``dismissed`` is the user's terminal "can't be identified — stop flagging"
# acknowledgment: excluded here so an accepted author never re-surfaces as a
# fixable gap (the exact-status counts already skip it, being a new status).
_AUTHOR_FOLLOWED_SQL = "EXISTS (SELECT 1 FROM followed_authors fa WHERE fa.author_id = a.id)"
_AUTHOR_FOLLOWED_UNRESOLVED_SQL = (
    f"{_AUTHOR_FOLLOWED_SQL} "
    "AND COALESCE(a.openalex_id, '') = '' "
    "AND COALESCE(a.id_resolution_status, '') != 'dismissed'"
)

# Author tier, like papers (ingest row 10): the authors Health maintains are
# the followed ones, the people the user asked for. A background author (a
# co-author written by ingest) whose name search found nothing is a KNOWN
# state: the search ran and answered, and nobody needs that identity. It is
# reported as the known slice, never as an issue. Errors and ambiguous
# candidates stay issues for every author (a failure, or a decision).
_AUTHOR_KNOWN_NO_MATCH_SQL = (
    f"COALESCE(a.id_resolution_status, '') = 'no_match' AND NOT ({_AUTHOR_FOLLOWED_SQL})"
)


_AUTHOR_ACTIVE_SQL = "COALESCE(a.status, 'active') != 'removed'"


def author_attention_severity_case_sql(alias: str = "severity") -> str:
    """The ``CASE … END AS severity`` that ranks attention rows (lower first)."""
    whens = "\n".join(
        f"                WHEN COALESCE(a.id_resolution_status, '') = '{status}' THEN {rank}"
        for status, rank in _AUTHOR_STATUS_RANK
    )
    return (
        "CASE\n"
        f"{whens}\n"
        f"                WHEN {_AUTHOR_FOLLOWED_UNRESOLVED_SQL} THEN 3\n"
        "                ELSE 9\n"
        f"            END AS {alias}"
    )


def author_attention_where_sql() -> str:
    """The ``WHERE`` predicate selecting every author row that needs attention.

    A soft-removed author (D3, or the alt of a merge) keeps its last resolver
    status, but it is out of every list and nothing can act on it, so it is
    never a row here.
    """
    status_list = ", ".join(f"'{s}'" for s in AUTHOR_ATTENTION_STATUSES)
    return (
        f"{_AUTHOR_ACTIVE_SQL}\n"
        f"           AND ((COALESCE(a.id_resolution_status, '') IN ({status_list})\n"
        f"                 AND NOT ({_AUTHOR_KNOWN_NO_MATCH_SQL}))\n"
        f"           OR ({_AUTHOR_FOLLOWED_UNRESOLVED_SQL}))"
    )


# --------------------------------------------------------------------------
# Severity helpers
# --------------------------------------------------------------------------


# --------------------------------------------------------------------------
# Severity policy — impact-aware, not one-size-fits-all (H-7).
#
# A raw proportion is not severity: 100% of 3 papers missing a landing-page URL
# is not a crisis, but a single broken canonical pointer (a paper silently
# vanishes) is. So every "fewer is better" gap is tagged with an IMPACT TIER and
# the tier — not a universal 5%/25% — decides the thresholds:
#   - proportion thresholds scale with how much the gap hurts (a high-impact gap
#     crosses to critical far sooner than a low-impact one);
#   - an absolute ``floor`` caps a tiny gap at ``info`` regardless of proportion,
#     so a near-empty corpus doesn't paint everything critical — EXCEPT the
#     ``integrity`` tier, where even one corrupt row warrants a warning;
#   - the empty / unconfigured universe is a typed ``insufficient_data`` /
#     ``not_applicable`` state (NOT critical), so onboarding and "feature off"
#     never read as failure.
# The chosen tier + a one-line reason ride along in the payload (``impact_tier`` /
# ``severity_reason``) so the UI can show WHY a row is the color it is — there is
# deliberately NO single opaque "health score".
# --------------------------------------------------------------------------

Impact = str  # "integrity" | "high" | "medium" | "low"

# Impact tier → thresholds. ``floor`` = absolute count below which the gap is
# capped at ``info`` (a handful of rows isn't an emergency); ``integrity`` sets
# it to 0 so a single corruption still warns.
_IMPACT_TIERS: dict[Impact, dict[str, float]] = {
    "integrity": {"warn_frac": 0.0, "crit_frac": 0.02, "floor": 0},
    "high": {"warn_frac": 0.05, "crit_frac": 0.25, "floor": 5},
    "medium": {"warn_frac": 0.15, "crit_frac": 0.50, "floor": 10},
    "low": {"warn_frac": 0.40, "crit_frac": 0.80, "floor": 25},
}


def _assess_gap(count: int, total: int, *, impact: Impact) -> tuple[Severity, str, str]:
    """Impact-aware severity for a "fewer is better" gap (H-7).

    Returns ``(severity, state, reason)``. ``state`` is ``insufficient_data`` for
    an empty universe (NOT ``critical``) so onboarding reads as onboarding; the
    ``reason`` is the one-line justification surfaced in the payload.
    """
    tier = _IMPACT_TIERS[impact]
    if total <= 0:
        return "ok", DIM_INSUFFICIENT_DATA, "No papers assessed yet — nothing to measure."
    if count <= 0:
        return "ok", DIM_MEASURED, "No affected papers."
    frac = count / total
    pct = round(frac * 100, 1)
    floor = int(tier["floor"])
    warn_at = int(tier["warn_frac"] * 100)
    crit_at = int(tier["crit_frac"] * 100)
    if count < floor:
        return (
            "info",
            DIM_MEASURED,
            f"{count} affected ({pct}%) — under the {floor}-paper floor for {impact}-impact gaps.",
        )
    if frac >= tier["crit_frac"]:
        return (
            "critical",
            DIM_MEASURED,
            f"{pct}% of the corpus affected (≥{crit_at}% is critical for {impact}-impact gaps).",
        )
    if frac >= tier["warn_frac"]:
        return (
            "warning",
            DIM_MEASURED,
            f"{pct}% of the corpus affected (≥{warn_at}% warns for {impact}-impact gaps).",
        )
    return "info", DIM_MEASURED, f"{pct}% affected — below the {warn_at}% warning threshold."


def _count_severity(
    count: int | None, *, warn_at: int | None, crit_at: int | None, noun: str
) -> tuple[Severity, str, str]:
    """Severity from an ABSOLUTE count (H-7), for dimensions with no honest
    denominator — the author buckets, where "total authors" is dominated by
    co-authors so any proportion rounds to ~0% and would hide a real problem.

    ``warn_at`` / ``crit_at`` are absolute thresholds; ``None`` means the
    dimension never escalates to that level (``warn_at=None`` → stays ``info``).
    """
    if not count or count <= 0:
        return "ok", DIM_MEASURED, f"No {noun}."
    if crit_at is not None and count >= crit_at:
        return "critical", DIM_MEASURED, f"{count} {noun} — past the {crit_at} critical line."
    if warn_at is not None and count >= warn_at:
        return "warning", DIM_MEASURED, f"{count} {noun} — needs attention."
    return "info", DIM_MEASURED, f"{count} {noun}."


def _assess_coverage(cov: dict[str, Any]) -> tuple[Severity, str, str]:
    """Impact-aware severity for embedding coverage — a "more is better" % (H-7).

    Configured-aware: a measurement error (carried on ``cov``) → ``error``; an
    empty corpus → ``insufficient_data``; no active model → ``not_applicable``.
    Only a populated, configured corpus gets warning/critical for low coverage,
    so an empty/onboarding corpus is never falsely critical.
    """
    if cov.get("error"):
        return (
            "warning",
            DIM_ERROR,
            unmeasured_reason(
                AssessorOutcome.failed("embedding_coverage", cov.get("error")),
                what="Embedding coverage",
            ),
        )
    if not cov.get("active_model"):
        return "ok", DIM_NOT_APPLICABLE, "No embedding model configured — coverage doesn't apply."
    if int(cov.get("papers_count") or 0) <= 0:
        return "ok", DIM_INSUFFICIENT_DATA, "No papers to embed yet."
    pct = float(cov.get("coverage_pct") or 0.0)
    ready = int(EMBEDDINGS_READY_THRESHOLD)
    if pct >= EMBEDDINGS_READY_THRESHOLD:
        return "ok", DIM_MEASURED, f"{pct}% covered (ready at ≥{ready}%)."
    if pct >= 50.0:
        return "warning", DIM_MEASURED, f"{pct}% covered — below the {ready}% ready line."
    return "critical", DIM_MEASURED, f"Only {pct}% covered — semantic ranking is largely unavailable."


def _gap_dim_args(
    count: int | None, total: int, *, impact: Impact, ok: AssessorOutcome, what: str
) -> tuple[Severity, str, str]:
    """``(severity, state, reason)`` for a gap dimension, honoring the assessor
    ok-flag (H-2 + H-7). A failed assessor yields a typed ``error`` state — never
    a measured zero — so the two concerns compose in one place. ``what`` names the
    measurement, because "couldn't measure" is not worth reading without it."""
    if not ok:
        return "warning", DIM_ERROR, unmeasured_reason(ok, what=what)
    return _assess_gap(int(count or 0), total, impact=impact)


# Fraction of a gap that must be enqueued-never-attempted for the WHOLE dimension
# to read as `queued` (a calm "runs when idle") rather than a warning (41.3).
_QUEUED_STATE_THRESHOLD = 0.9


def _gap_dim_args_queued(
    count: int | None,
    total: int,
    *,
    impact: Impact,
    ok: AssessorOutcome,
    what: str,
    queued: int = 0,
    queued_text: str = "queued for background enrichment — they run when the app is idle",
    queued_short: str = "queued for background enrichment",
) -> tuple[Severity, str, str]:
    """Like ``_gap_dim_args`` but treats enqueued-but-never-attempted rows as
    background work-in-progress, not a defect (41.3).

    ``queued_text`` / ``queued_short`` say what the waiting part waits for, when
    it is not the app being idle (a provider's retry time).

    When (nearly) the entire gap is queued, the dimension is a calm ``queued``
    state ("N queued — runs when idle"), not a warning — so a freshly-onboarded
    corpus whose pipeline simply hasn't run yet reads as onboarding, not broken.
    When only part is queued, severity is graded on the NON-queued remainder (the
    work a repair op could move now) and the reason surfaces the split. ``queued``
    is clamped to ``count`` so a coarse input can never make a dimension look
    calmer than its real fixable gap.
    """
    if not ok:
        return "warning", DIM_ERROR, unmeasured_reason(ok, what=what)
    c = int(count or 0)
    q = max(0, min(int(queued or 0), c))
    if c <= 0 or total <= 0:
        return _assess_gap(c, total, impact=impact)
    if q / c >= _QUEUED_STATE_THRESHOLD:
        return (
            "ok",
            DIM_QUEUED,
            f"{q} of {c} are {queued_text}.",
        )
    remainder = c - q
    sev, _st, reason = _assess_gap(remainder, total, impact=impact)
    if q > 0:
        reason = f"{remainder} to fix now · {q} {queued_short}. {reason}"
    return sev, DIM_MEASURED, reason


# --------------------------------------------------------------------------
# Fix actions — keyed by repair_task. The ``operation_key`` values line up
# with the maintenance registry (task 24 Phase 2); the ``target`` is the
# existing manual endpoint so the action is usable before the registry lands.
# --------------------------------------------------------------------------

# ``operation_key`` is the maintenance-registry task key (== repair_task), so a
# dimension's action maps directly to POST /api/v1/health/operations/{key}/run.
# ``target`` is the bounded run-now endpoint for that task.
_REPAIR_ACTIONS: dict[str, list[dict[str, str]]] = {
    "corpus_metadata": [
        {
            "label": "Rehydrate metadata",
            "kind": "run_now",
            "operation_key": "corpus_metadata",
            "target": "/api/v1/health/operations/corpus_metadata/run",
        }
    ],
    "s2_vector": [
        {
            "label": "Fetch missing S2 vectors",
            "kind": "run_now",
            "operation_key": "s2_vector",
            "target": "/api/v1/health/operations/s2_vector/run",
        }
    ],
    "embedding": [
        {
            "label": "Compute embeddings locally",
            "kind": "run_now",
            "operation_key": "embedding",
            "target": "/api/v1/health/operations/embedding/run",
        }
    ],
    "title_resolution": [
        {
            "label": "Resolve missing identity",
            "kind": "run_now",
            "operation_key": "title_resolution",
            "target": "/api/v1/health/operations/title_resolution/run",
        }
    ],
    "paper_group_reconcile": [
        {
            "label": "Reconcile paper groups",
            "kind": "run_now",
            "operation_key": "paper_group_reconcile",
            "target": "/api/v1/health/operations/paper_group_reconcile/run",
        }
    ],
    "author_seed_thin": [
        {
            "label": "Seed their papers",
            "kind": "run_now",
            "operation_key": "author_seed_thin",
            "target": "/api/v1/health/operations/author_seed_thin/run",
        }
    ],
    "authorship_check": [
        {
            "label": "Verify against OpenAlex",
            "kind": "run_now",
            "operation_key": "authorship_check",
            "target": "/api/v1/health/operations/authorship_check/run",
        }
    ],
}


def _task_supports_targets(operation_key: str) -> bool:
    """Does this maintenance task honour a per-paper target list?

    Read straight off the maintenance registry (the owner of the flag) instead
    of duplicating it here — a task that flips ``supports_targets`` changes the
    UI's offered actions with no second edit. Unknown key → False (never claim a
    targeting capability we can't prove).
    """
    try:
        from alma.services.maintenance import REGISTRY

        task = REGISTRY.get(operation_key)
    except Exception:  # registry unavailable — stay conservative, not crash health
        logger.debug("supports_targets lookup failed for %r", operation_key, exc_info=True)
        return False
    return bool(getattr(task, "supports_targets", False)) if task else False


# --------------------------------------------------------------------------
# Paper-group relationship defects — the user-facing half of the vocabulary
# detected by ``alma.core.paper_groups.paper_group_defect_map``. Keys mirror
# ``PAPER_GROUP_DEFECT_KEYS`` exactly; each entry is
# (breakdown title, per-paper chip label, what it means + what the repair does).
# This is the ONE place a defect is explained — the dimension breakdown and the
# drilldown row chips both read it, so they can never describe it differently.
# --------------------------------------------------------------------------

_PAPER_GROUP_DEFECT_META: dict[str, tuple[str, str, str]] = {
    "dangling_canonical": (
        "Dangling canonical pointer",
        "Canonical target missing",
        "The paper is filed under a canonical paper that no longer exists, so it is "
        "invisible everywhere the group's root is used. Reconciliation clears the "
        "pointer and restores it as a standalone paper.",
    ),
    "dangling_parent": (
        "Dangling parent pointer",
        "Parent missing",
        "A component row (chapter, dataset, erratum) points at a parent paper that is "
        "no longer in the corpus. Reconciliation clears the link and purges the "
        "orphan's leftover state.",
    ),
    "self_links": (
        "Self-referencing pointer",
        "Points at itself",
        "The paper is its own canonical/parent, which makes root resolution "
        "meaningless. Reconciliation clears the self-reference.",
    ),
    "cycles": (
        "Pointer cycle",
        "Pointer cycle",
        "Two or more papers point at each other, so no root can ever be resolved and "
        "every operation on the group fails. Reconciliation flattens the cycle onto a "
        "single root.",
    ),
    "chains": (
        "Chained pointer",
        "Chained pointer",
        "The paper points at another paper that itself points elsewhere (A → B → C). "
        "Group membership then depends on how far a reader walks. Reconciliation "
        "flattens the chain so every member points straight at the final root.",
    ),
    "component_roots": (
        "Filed under a component",
        "Filed under a component",
        "The paper is filed under a component (a chapter, dataset or figure) instead "
        "of a real paper. Reconciliation re-parents it onto the component's own "
        "parent paper.",
    ),
    "published_under_preprint": (
        "Published version filed under a preprint",
        "Published under preprint",
        "A published journal paper sits under its own preprint, so the preprint wins "
        "in Library, Discovery and the graphs. Reconciliation promotes the published "
        "version as the group root.",
    ),
    "orphan_components": (
        "Component with no parent",
        "Component with no parent",
        "A component row has no parent paper at all, so it floats in the corpus as a "
        "fragment. Reconciliation links it to its parent, or purges its state when "
        "the parent isn't in the corpus.",
    ),
    "ambiguous_preprints": (
        "Ambiguous preprint matches",
        "Multiple possible published versions",
        "Title and year identify several plausible versions. These papers stay separate; "
        "inspect their identifiers and versions before choosing a match. Automatic repair does not guess.",
    ),
    "subordinate_user_state": (
        "Child rows still carrying Library state",
        "Leftover Library state",
        "Versions and components must not own saved membership, ratings, reading state or notes. "
        "Reconcile transfers eligible preprint state to the published paper and clears child state.",
    ),
    "subordinate_sidecars": (
        "Child rows still carrying sidecar state",
        "Leftover sidecar rows",
        "Child rows still own vectors, graph caches, enrichment status or preference "
        "rows that belong to the parent, so they keep affecting counts, graphs and "
        "recommendations. Reconciliation purges the child's sidecar rows. (Counted in "
        "sidecar rows, not papers — one child can hold several.)",
    ),
}


def paper_group_breakdown(counts: Mapping[str, int]) -> list[dict[str, Any]]:
    """Explained, non-zero defect classes for the paper-group integrity dimension.

    Shape: ``[{key, label, count, explanation}]`` in the canonical defect order —
    the "actionable items" the Health drilldown lists above the affected papers.
    """
    out: list[dict[str, Any]] = []
    for key in PAPER_GROUP_DEFECT_KEYS:
        value = int(counts.get(key) or 0)
        if value <= 0:
            continue
        label, _chip, explanation = _PAPER_GROUP_DEFECT_META[key]
        out.append({"key": key, "label": label, "count": value, "explanation": explanation})
    return out


def _dimension(
    *,
    key: str,
    entity: str,
    label: str,
    count: int,
    total: int,
    severity: Severity,
    explanation: str,
    impact: str = "",
    breakdown: list[dict[str, Any]] | None = None,
    repair_task: str | None = None,
    coverage_pct: float | None = None,
    scope: str = "corpus",
    extra_actions: list[dict[str, str]] | None = None,
    exhausted: int | None = None,
    queued: int | None = None,
    state: str = DIM_MEASURED,
    severity_reason: str = "",
    impact_tier: str | None = None,
) -> dict[str, Any]:
    """Build one uniform dimension record (the shape every surface reads).

    ``exhausted`` (when given) is the subset of this gap that no repair op can
    fix — tried and terminal (e.g. Semantic Scholar has no vector for them). The
    UI splits it out so the user isn't surprised that Run-now skips them.

    ``state`` (H-2 / H-7): ``measured`` normally; ``error`` when the assessor
    failed; ``not_applicable`` / ``insufficient_data`` when the feature is off or
    the universe is empty. ``count`` is ``None`` for ``error`` (unknown, NOT 0).

    ``severity_reason`` / ``impact_tier`` (H-7): the one-line justification and
    the impact tier behind the severity, so the UI can explain WHY a row is the
    color it is rather than presenting an opaque verdict.

    ``breakdown`` (optional): the explained sub-classes of a compound gap —
    ``[{key, label, count, explanation}]``. The drilldown renders them as the
    "what exactly is broken, and what does the fix do" list above the papers.
    """
    actions = [
        # Truthful UI: stamp each action with whether its maintenance task can
        # actually run on a SELECTION of papers. Without this the drilldown offers
        # "Fix N selected" for tasks that ignore target ids and silently run a
        # bulk batch instead.
        {**action, "supports_targets": _task_supports_targets(action.get("operation_key", ""))}
        for action in _REPAIR_ACTIONS.get(repair_task or "", [])
    ]
    if extra_actions:
        actions = actions + extra_actions
    return {
        "key": key,
        "entity": entity,
        "label": label,
        "count": int(count) if count is not None else None,
        "total": int(total) if total is not None else None,
        "coverage_pct": coverage_pct,
        "severity": severity,
        "severity_reason": severity_reason,
        "impact_tier": impact_tier,
        "explanation": explanation,
        "impact": impact,
        "breakdown": breakdown,
        "repair_task": repair_task,
        "actions": actions,
        # API owns this capability. The UI must not maintain a second list that
        # can drift from dimension_items_page().
        "has_drilldown": key in DIMENSION_ITEM_KEYS,
        "scope": scope,
        "exhausted": int(exhausted) if exhausted is not None else None,
        # Subset of the gap that is enqueued-but-never-attempted background work
        # (41.3) — the UI shows "N queued" and it doesn't count against severity.
        "queued": int(queued) if queued is not None else None,
        "state": state,
    }


# --------------------------------------------------------------------------
# Missing-field metadata — drives the per-field paper dimensions.
# (label, why-missing clause, impact text, repair_task, impact_tier)
# The ``impact_tier`` (H-7) sets the severity policy: a missing abstract makes a
# paper unembeddable (``high``), a missing landing-page URL is cosmetic (``low``).
# --------------------------------------------------------------------------

_MISSING_FIELD_META: dict[str, tuple[str, str, str, str, str]] = {
    "abstract": (
        "Missing abstract",
        "have an OpenAlex id but no abstract",
        "Abstracts power embeddings and ranking — without one a paper is hard to embed or recommend.",
        "corpus_metadata",
        "high",
    ),
    "references": (
        "Missing references",
        "have no stored reference list",
        "References build the citation graph that Discovery and the graph views rely on.",
        "corpus_metadata",
        "medium",
    ),
    "topics": (
        "Missing topics",
        "have no topics",
        "Topics drive topic-overlap scoring and the topic map.",
        "corpus_metadata",
        "medium",
    ),
    "authorships": (
        "Missing authors",
        "have no author rows",
        "Author links feed author tracking, suggestions, and dedup.",
        "corpus_metadata",
        "high",
    ),
    "doi": (
        "Missing DOI",
        "have an OpenAlex id but no DOI",
        "A DOI is the most reliable cross-source key for vectors and dedup.",
        "corpus_metadata",
        "medium",
    ),
    "publication_date": (
        "Missing publication date",
        "have no publication date",
        "Dates drive recency in Feed and Discovery.",
        "corpus_metadata",
        "medium",
    ),
    "url": (
        "Missing URL",
        "have no landing-page URL",
        "A URL lets you open the paper at the source.",
        "corpus_metadata",
        "low",
    ),
}


# --------------------------------------------------------------------------
# Sub-signals (cheap reads reused / replicated from existing code)
# --------------------------------------------------------------------------


def embedding_coverage(
    conn: sqlite3.Connection, model: str | None = None
) -> dict[str, Any]:
    """Canonical embedding-coverage definition: active-model vectors / CANONICAL
    papers.

    This is the single source of truth for the headline coverage % — both the
    Health snapshot (``assess_corpus``) and Settings' ``/ai/status`` call it so
    the two surfaces can never report a different number. ``model`` defaults to
    ``get_active_embedding_model(conn)`` (the ``discovery_settings.embedding_model``
    setting); callers that track a provider-specific model (``/ai/status``) pass
    it explicitly so their headline matches their own per-model breakdown.
    (``graphs.py`` still keeps an equivalent inline copy — folding it in is a
    separate DRY follow-up.)

    H-1: numerator AND denominator are restricted to CANONICAL papers (via
    ``canonical_paper_filter``) — the same universe the ``embeddings.coverage``
    drilldown uses — so the headline % reconciles with the affected-items list
    (covered + missing = canonical total). Counting merged-away alias rows here
    (as it did before) inflated both counts with papers the drilldown could never
    show, and could even push the numerator above the denominator.
    """
    # H-2: a SQL/schema failure must NOT silently read as 0% healthy coverage.
    # Log loudly and flag ``error`` so callers render a "couldn't measure" state
    # (coverage_pct=None, ready=False) — never a misleading zero.
    error: str | None = None
    try:
        if model is None:
            from alma.discovery.similarity import get_active_embedding_model

            model = get_active_embedding_model(conn)
        emb = conn.execute(
            f"""
            SELECT COUNT(*) AS c
            FROM publication_embeddings pe
            JOIN papers p ON p.id = pe.paper_id
            WHERE pe.model = ? AND {maintained_paper_sql('p')}
            """,
            (model,),
        ).fetchone()
        emb_count = int((emb["c"] if emb else 0) or 0)
    except Exception as exc:  # reported as the typed `error` field below
        logger.error("embedding_coverage: embedding count failed: %s", exc, exc_info=True)
        model = ""
        emb_count = 0
        error = "embedding count failed"
    try:
        pub = conn.execute(
            f"SELECT COUNT(*) AS c FROM papers p WHERE {maintained_paper_sql('p')}"
        ).fetchone()
        pub_count = int((pub["c"] if pub else 0) or 0)
    except Exception as exc:  # reported as the typed `error` field below
        logger.error("embedding_coverage: paper count failed: %s", exc, exc_info=True)
        pub_count = 0
        error = "paper count failed"
    pct = round((emb_count / pub_count * 100.0), 1) if pub_count > 0 else 0.0
    return {
        "active_model": model,
        "embeddings_count": emb_count,
        "papers_count": pub_count,
        "coverage_pct": None if error else pct,
        "ready": error is None and pct >= EMBEDDINGS_READY_THRESHOLD,
        "error": error,
    }


def _count_uncovered_queued(conn: sqlite3.Connection, model: str | None = None) -> int:
    """Standalone papers with no active-model vector that are enqueued but never
    attempted (41.3) — the queued slice of the embedding-coverage gap, so a fresh
    corpus reads "coverage rises as the queue runs" instead of critically low."""
    from alma.services.corpus_rehydrate import queued_metadata_exists_sql

    if model is None:
        from alma.discovery.similarity import get_active_embedding_model

        model = get_active_embedding_model(conn)
    row = conn.execute(
        f"""
        SELECT COUNT(*) AS c FROM papers p
        WHERE {maintained_paper_sql('p')}
          AND NOT EXISTS (
              SELECT 1 FROM publication_embeddings pe
              WHERE pe.paper_id = p.id AND pe.model = ?
          )
          AND {queued_metadata_exists_sql('p')}
        """,
        (model,),
    ).fetchone()
    return int((row["c"] if row else 0) or 0)


def _count_missing_fields_queued(conn: sqlite3.Connection) -> dict[str, int]:
    """Per field: maintained papers missing it whose OpenAlex metadata fetch is
    enqueued but not yet attempted (ingest row 1, 41.3 for the per-field dims).

    The metadata fetch fills every one of these fields at once, so a missing
    field on a queued paper is work in progress, not a defect. Same field
    predicates as the drilldown (``_DIMENSION_PREDICATES``) and the ONE shared
    "queued" predicate the identity / S2 / local / coverage counts use, so the
    card, its drilldown and its queued split cannot drift apart.

    A missing abstract is also queued while abstract recovery, its last
    channel, has not tried the paper (`corpus_rehydrate.abstract_untried_sql`):
    a FULL ingest stamps the OpenAlex fetch as done, so the OpenAlex queue
    alone read a follow's fresh works as critical (118 row 29).
    """
    from alma.services.corpus_rehydrate import abstract_untried_sql, queued_metadata_exists_sql

    queued_fetch = queued_metadata_exists_sql("p")
    queued_by_field = dict.fromkeys(_MISSING_FIELD_META, queued_fetch)
    queued_by_field["abstract"] = f"({queued_fetch} OR {abstract_untried_sql()})"
    fields = list(_MISSING_FIELD_META)
    sums = ",\n".join(
        f"SUM(CASE WHEN {_DIMENSION_PREDICATES[f'papers.missing_{field}']} "
        f"AND {queued_by_field[field]} THEN 1 ELSE 0 END) AS q_{field}"
        for field in fields
    )
    row = conn.execute(
        f"""
        SELECT {sums}
        FROM papers p
        WHERE {maintained_paper_sql('p')}
        """
    ).fetchone()
    return {field: int((row[f"q_{field}"] if row else 0) or 0) for field in fields}


def _count_uncoverable(conn: sqlite3.Connection, model: str | None = None) -> int:
    """Standalone papers that can NEVER get an active-model vector (42.7):
    no vector now, no abstract to compute one locally, AND Semantic Scholar is
    terminal for them (tried, no vector). They move OUT of the coverage
    denominator into an explicit "N uncoverable" slice rather than sit as a
    permanent low-coverage warning no repair op could ever clear."""
    from alma.services.s2_dispatch import s2_vector_final_sql

    if model is None:
        from alma.discovery.similarity import get_active_embedding_model

        model = get_active_embedding_model(conn)
    row = conn.execute(
        f"""
        SELECT COUNT(*) AS c FROM papers p
        WHERE {maintained_paper_sql('p')}
          AND NOT EXISTS (
              SELECT 1 FROM publication_embeddings pe
              WHERE pe.paper_id = p.id AND pe.model = ?
          )
          AND COALESCE(NULLIF(TRIM(p.abstract), ''), '') = ''
          AND {s2_vector_final_sql('p')}
        """,
        (model,),
    ).fetchone()
    return int((row["c"] if row else 0) or 0)


# --------------------------------------------------------------------------
# The canonical assessor
# --------------------------------------------------------------------------


def assess_corpus(conn: sqlite3.Connection) -> dict[str, Any]:
    """Canonical corpus-health snapshot — the MV ``health:corpus`` build_fn.

    Returns ``{generated_at, totals, dimensions: [<uniform records>]}``.
    Reuses ``build_enrichment_status`` + the candidate counts + coverage so
    every number reconciles with the surfaces that compute them today.
    """
    from alma.discovery.semantic_scholar import S2_SPECTER2_MODEL
    from alma.services.corpus_rehydrate import build_enrichment_status
    from alma.services.embedding_chain import (
        count_s2_fetch_candidates,
        count_s2_fetch_terminal,
        count_s2_recheck_waiting,
    )
    from alma.services.embeddings import LOCAL_EMBED_MAX_ATTEMPTS, count_local_embed_candidates

    # H-2: every assessor runs through _safe_assess, so a failure becomes a typed
    # ``error`` dimension (loud in the log, count=None in the UI) — never a
    # healthy-looking zero. The per-field metadata dims all derive from ``enr``,
    # so they share its state.
    enr, enr_ok = _safe_assess("enrichment_status", lambda: build_enrichment_status(conn))
    enr = enr or {}
    papers_total = int(enr.get("papers_total") or 0)
    missing = enr.get("missing") or {}
    # Per-field exhausted = the slice of the gap OpenAlex already tried and can't
    # fill (no source value). Severity ranks on the FIXABLE remainder, and the UI
    # shows "N missing · M no fix", so the dimension agrees with its repair op's
    # pending instead of flagging a warning the op can never move.
    exhausted_by_field = enr.get("exhausted") or {}
    coverage = embedding_coverage(conn)  # carries its own ``error`` flag (assessed below)
    s2_missing, s2_ok = _safe_assess("s2_fetch_candidates", lambda: count_s2_fetch_candidates(conn))
    s2_terminal, _ = _safe_assess("s2_fetch_terminal", lambda: count_s2_fetch_terminal(conn))
    s2_asked_later, _ = _safe_assess("s2_recheck_waiting", lambda: count_s2_recheck_waiting(conn))
    # The local fill's own selector: what it embeds, and what it leaves out
    # because the paper failed too often with its current text.
    local_computable, local_ok = _safe_assess(
        "local_specter2_candidates",
        lambda: count_local_embed_candidates(conn, scope="missing", model=S2_SPECTER2_MODEL),
    )
    local_failed, _ = _safe_assess(
        "local_specter2_failed",
        lambda: count_local_embed_candidates(
            conn, scope="missing", model=S2_SPECTER2_MODEL, failed=True
        ),
    )
    # The paper-group check reads the repair's own preview, so the check, the
    # operation's pending count and the run agree on one selector: relationship
    # defects, components to classify and ready same-work merges are fixable.
    # Same "rank severity on the fixable remainder" rule the per-field gaps use
    # below: an orphan component whose parent is not in the corpus, and an
    # ambiguous preprint match, are TERMINAL — no pass can repair them, so they
    # are the ``exhausted`` slice, not pending work.
    from alma.services.paper_group_reconcile import preview_paper_group_repairs

    group_preview, group_ok = _safe_assess(
        "paper_group_repairs", lambda: preview_paper_group_repairs(conn)
    )
    group_preview = group_preview or {}
    group_fixable = int(group_preview.get("repairable") or 0)
    group_terminal = int(group_preview.get("terminal_orphans") or 0) + int(
        group_preview.get("ambiguous_defect_rows") or 0
    )
    group_defects = group_fixable + group_terminal
    group_integrity = group_preview.get("integrity_counts") or {}
    without_oa = int(enr.get("without_openalex_id") or 0)
    retryable_waiting = int(enr.get("retryable_waiting") or 0)
    # identity.unresolved now counts the population title_resolution ACTUALLY
    # processes — papers with no usable DOI/S2 identity for embedding (or stuck
    # 'unmatched') — NOT just papers with no OpenAlex id. The dimension, its repair
    # op's pending, and its drilldown all share title_resolution's one eligibility
    # predicate, so the card's count agrees with its pending and its drilldown
    # (the old without-OpenAlex-id count was a narrow ~4 against a ~2,300 pending).
    from alma.services.title_resolution import count_remaining_eligible

    unresolved, unres_ok = _safe_assess(
        "title_resolution_eligible", lambda: count_remaining_eligible(conn)
    )
    unresolved = int(unresolved or 0)

    # Queued subcounts (41.3): the enqueued-but-never-attempted slice of each
    # enrichment-serviced gap. On a fresh corpus the pipeline simply hasn't run
    # yet, so these dominate — grading them as "queued" (runs when idle) instead
    # of warnings is what lets onboarding end healthy, not red.
    queued_unresolved, _ = _safe_assess(
        "title_resolution_queued", lambda: count_remaining_eligible(conn, queued_only=True)
    )
    s2_queued, _ = _safe_assess(
        "s2_fetch_queued", lambda: count_s2_fetch_candidates(conn, queued_only=True)
    )
    local_queued, _ = _safe_assess(
        "local_specter2_queued",
        lambda: count_local_embed_candidates(
            conn, scope="missing", model=S2_SPECTER2_MODEL, queued_only=True
        ),
    )
    uncovered_queued, _ = _safe_assess(
        "coverage_queued", lambda: _count_uncovered_queued(conn)
    )
    uncoverable, _ = _safe_assess(
        "coverage_uncoverable", lambda: _count_uncoverable(conn)
    )
    fields_queued, _ = _safe_assess(
        "missing_fields_queued", lambda: _count_missing_fields_queued(conn)
    )
    fields_queued = fields_queued or {}

    dims: list[dict[str, Any]] = []

    # --- Identity ----------------------------------------------------------
    # High impact: a paper with no usable identity can't be embedded or ranked.
    id_sev, id_state, id_reason = _gap_dim_args_queued(
        unresolved,
        papers_total,
        impact="high",
        ok=unres_ok,
        what="Papers with no usable identity",
        queued=queued_unresolved,
    )
    dims.append(
        _dimension(
            key="identity.unresolved",
            entity="identity",
            label="Unresolved identity",
            count=unresolved if unres_ok else None,
            total=papers_total,
            queued=queued_unresolved if unres_ok else None,
            state=id_state,
            severity=id_sev,
            severity_reason=id_reason,
            impact_tier="high",
            explanation=(
                f"{unresolved} papers have no usable identity for embedding — no "
                "Semantic Scholar id or DOI, or a previous title search left them "
                "'unmatched'. Resolve missing identity (Semantic Scholar title search) "
                "finds a match so they can be embedded and ranked."
                if unres_ok
                else unmeasured_reason(unres_ok, what="Papers with no usable identity")
            ),
            impact="A usable DOI / Semantic Scholar identity unlocks vectors, ranking, and enrichment.",
            repair_task="title_resolution",
        )
    )
    # Always emitted: the repair operation reads its pending count from this
    # dimension, so "nothing to repair" is a measured 0 and a failed preview is
    # an ``error`` record, never a missing row.
    # Integrity tier: a single dangling pointer silently hides a paper, so any
    # occurrence warns (≥2% of the corpus escalates to critical).
    group_sev, group_state, group_reason = _gap_dim_args(
        group_fixable, papers_total, impact="integrity", ok=group_ok, what="Paper-group repairs"
    )
    if group_ok and group_terminal:
        group_reason = (
            f"{group_reason} {group_terminal} of {group_defects} findings need a parent "
            "or an unambiguous match — terminal for automatic repair; inspect the breakdown."
        )
    group_merges = int(group_preview.get("title_matches_ready") or 0)
    group_components = int(group_preview.get("components_to_classify") or 0)
    dims.append(
        _dimension(
            key="identity.paper_group_integrity",
            entity="identity",
            label="Paper group integrity",
            count=group_defects if group_ok else None,
            exhausted=group_terminal or None,
            total=papers_total,
            state=group_state,
            severity=group_sev,
            severity_reason=group_reason,
            impact_tier="integrity",
            explanation=(
                # Deliberately "defects", not "papers": one paper can trip several
                # classes, and leftover-sidecar defects are counted in sidecar rows.
                f"{group_defects} paper-group defects across "
                f"{len(paper_group_breakdown(group_integrity))} kinds"
                f" (with {group_merges} same-work merge(s) ready and "
                f"{group_components} component(s) to classify). Each one below says "
                "what is broken and what the repair does about it; the list underneath names "
                "the papers carrying them."
                if group_ok
                else group_reason
            ),
            impact="Broken paper-group pointers can hide papers or let child rows affect graphs, counts, and preferences.",
            repair_task="paper_group_reconcile",
            breakdown=paper_group_breakdown(group_integrity),
        )
    )

    # --- Per-field metadata gaps ------------------------------------------
    for field, meta in _MISSING_FIELD_META.items():
        count = int(missing.get(field) or 0)
        label, why, impact, repair, tier = meta
        # Rank severity on the FIXABLE remainder (total gap − already-exhausted), so
        # a gap OpenAlex can't fill (e.g. 1,565 of 1,570 missing abstracts already
        # tried) reads as informational rather than a warning no run can clear — and
        # the dimension's actionable count agrees with the repair op's pending.
        exhausted = int(exhausted_by_field.get(field) or 0)
        fixable = max(0, count - exhausted)
        # Ingest row 1: the slice whose metadata fetch is queued is work in
        # progress, graded like identity / S2 / local (41.3). Clamped to the
        # fixable remainder so it can never make the card calmer than its gap.
        field_queued = max(0, min(int(fields_queued.get(field) or 0), fixable))
        sev, st, reason = _gap_dim_args_queued(
            fixable,
            papers_total,
            impact=tier,
            ok=enr_ok,
            what=f"Papers {why}",
            queued=field_queued,
        )
        if enr_ok and count > 0 and fixable == 0:
            # Every missing value is a known state: the sources were asked and
            # have none. Nothing to fix, nothing in progress.
            reason = (
                f"All {count} are known gaps: the sources were asked and have no value."
            )
        explanation = (
            f"{count} papers {why}."
            if enr_ok
            else unmeasured_reason(enr_ok, what=f"Papers {why}")
        )
        if enr_ok and exhausted:
            explanation += (
                f" {exhausted} were already fetched from OpenAlex, which has no value "
                f"for them — only the remaining {fixable} can still be filled."
            )
        if enr_ok and field_queued:
            explanation += (
                f" {field_queued} are queued for the OpenAlex metadata fetch, "
                "which fills them when it runs."
            )
        dims.append(
            _dimension(
                key=f"papers.missing_{field}",
                entity="paper",
                label=label,
                count=count if enr_ok else None,
                total=papers_total,
                state=st,
                severity=sev,
                severity_reason=reason,
                impact_tier=tier,
                explanation=explanation,
                impact=impact,
                repair_task=repair,
                exhausted=exhausted if (enr_ok and exhausted) else None,
                queued=field_queued if (enr_ok and field_queued) else None,
            )
        )

    # --- Embeddings --------------------------------------------------------
    # Configured-aware coverage (H-7): an empty/onboarding corpus reads as
    # insufficient_data, not a false "critically low coverage".
    cov_sev, cov_state, cov_reason = _assess_coverage(coverage)
    cov_measured = cov_state == DIM_MEASURED
    # 41.3 + 42.7: for a measured corpus, judge coverage on the ATTAINABLE
    # denominator (excluding terminally-uncoverable papers) and read an
    # all-queued gap as "queued", not critical — so a fresh corpus whose vectors
    # simply haven't been computed yet is onboarding, not broken, and a permanent
    # no-abstract/no-S2 floor shows as "N uncoverable" instead of a stuck warning.
    cov_exhausted: int | None = None
    cov_queued: int | None = None
    # Readiness shown in totals must agree with how the DIMENSION is graded:
    # both judge coverage on the attainable denominator (uncoverable papers
    # excluded). The raw `coverage["ready"]` (all standalone papers) could say
    # "not ready" while the dimension read ok — two contradicting signals on
    # the same page. A queued gap stays not-ready: vectors genuinely absent.
    cov_ready_effective = bool(coverage["ready"])
    if cov_measured:
        papers_ct = int(coverage["papers_count"] or 0)
        emb_ct = int(coverage["embeddings_count"] or 0)
        uncovered = max(0, papers_ct - emb_ct)
        unc = max(0, min(int(uncoverable or 0), uncovered))
        uq = max(0, min(int(uncovered_queued or 0), uncovered))
        cov_queued = uq
        if uncovered > 0 and uq / uncovered >= _QUEUED_STATE_THRESHOLD:
            cov_sev, cov_state, cov_reason = (
                "ok",
                DIM_QUEUED,
                f"{uq} of {uncovered} uncovered papers are queued for background "
                "enrichment — coverage rises as they run.",
            )
        else:
            attainable = max(0, papers_ct - unc)
            adj_pct = round(emb_ct / attainable * 100.0, 1) if attainable > 0 else 100.0
            cov_ready_effective = adj_pct >= EMBEDDINGS_READY_THRESHOLD
            ready = int(EMBEDDINGS_READY_THRESHOLD)
            if adj_pct >= EMBEDDINGS_READY_THRESHOLD:
                cov_sev, cov_reason = "ok", f"{adj_pct}% of coverable papers embedded (ready at ≥{ready}%)."
            elif adj_pct >= 50.0:
                cov_sev, cov_reason = "warning", f"{adj_pct}% of coverable papers embedded — below the {ready}% ready line."
            else:
                cov_sev, cov_reason = "critical", f"Only {adj_pct}% of coverable papers embedded."
            if unc > 0:
                cov_reason += f" {unc} are uncoverable (no abstract + Semantic Scholar has no vector)."
            cov_exhausted = unc or None
    dims.append(
        _dimension(
            key="embeddings.coverage",
            entity="embedding",
            label="Embedding coverage",
            count=coverage["embeddings_count"] if cov_measured else None,
            total=coverage["papers_count"] if cov_measured else None,
            coverage_pct=coverage["coverage_pct"],
            exhausted=cov_exhausted,
            queued=cov_queued,
            state=cov_state,
            severity=cov_sev,
            severity_reason=cov_reason,
            impact_tier="high",
            explanation=(
                f"{coverage['coverage_pct']}% of papers have a vector for the active "
                f"model. Ready at ≥{int(EMBEDDINGS_READY_THRESHOLD)}%."
                if cov_measured
                else cov_reason
            ),
            impact="Discovery similarity depends on embedding coverage.",
            # Coverage itself isn't a single runner; it improves by fetching S2
            # vectors and computing local ones, so it carries both as actions.
            repair_task=None,
            extra_actions=_REPAIR_ACTIONS["s2_vector"] + _REPAIR_ACTIONS["embedding"],
        )
    )
    # Medium impact: fetched vectors improve coverage but local compute is a
    # fallback, so a backlog degrades rather than blocks.
    s2_sev, s2_state, s2_reason = _gap_dim_args_queued(
        s2_missing,
        papers_total,
        impact="medium",
        ok=s2_ok,
        what="Papers that can fetch a Semantic Scholar vector",
        queued=s2_queued,
        # A refused paper waits for Semantic Scholar's retry time, not for idle.
        queued_text=(
            "waiting: queued, or held until Semantic Scholar's retry time "
            "(it refuses many requests); they are asked again on their own"
        ),
        queued_short="waiting (queued, or held until Semantic Scholar's retry time)",
    )
    # Papers S2 had nothing for: asked again on a schedule (`s2_dispatch`), so
    # they are neither a gap to fix now nor final. Named, never counted as fetchable.
    from alma.services.s2_dispatch import S2_NOT_FOUND_RECHECK_DAYS, S2_RECHECK_INTERVAL_DAYS

    s2_later = int(s2_asked_later or 0)
    s2_later_note = (
        f" {s2_later} paper{'s' if s2_later != 1 else ''} Semantic Scholar did not know or had no vector for yet "
        f"{'are' if s2_later != 1 else 'is'} asked again ({S2_NOT_FOUND_RECHECK_DAYS} days after a \"not found\", "
        f"{S2_RECHECK_INTERVAL_DAYS} days after a \"no vector\")."
        if s2_later
        else ""
    )
    dims.append(
        _dimension(
            key="embeddings.s2_vector_missing",
            entity="embedding",
            label="Fetchable S2 vectors",
            count=s2_missing if s2_ok else None,
            total=papers_total,
            queued=s2_queued if s2_ok else None,
            state=s2_state,
            severity=s2_sev,
            severity_reason=s2_reason,
            impact_tier="medium",
            explanation=(
                f"{s2_missing} papers have a DOI/S2 id and could fetch a precomputed "
                "SPECTER2 vector from Semantic Scholar. Papers that Semantic Scholar "
                "has no vector for fall through to local compute below." + s2_later_note
                if s2_ok
                else unmeasured_reason(s2_ok, what="Papers that can fetch a Semantic Scholar vector")
            ),
            # Not "higher quality": measured 2026-11-30 on 300 papers, the local
            # SPECTER2 model gives the same vectors as Semantic Scholar (cosine
            # median 1.0000). What a fetched vector saves is the computing.
            impact="A fetched vector is the same as a locally computed one and costs no local computing.",
            repair_task="s2_vector",
            # Tried + terminal at S2 (no vector / unmatched): not re-fetched — only
            # local compute can help. Split out so they don't read as actionable here.
            exhausted=s2_terminal,
        )
    )
    local_sev, local_state, local_reason = _gap_dim_args_queued(
        local_computable,
        papers_total,
        impact="medium",
        ok=local_ok,
        what="Papers that can be embedded locally",
        queued=local_queued,
    )
    dims.append(
        _dimension(
            key="embeddings.local_computable",
            entity="embedding",
            label="Locally computable embeddings",
            count=local_computable if local_ok else None,
            total=papers_total,
            queued=local_queued if local_ok else None,
            state=local_state,
            severity=local_sev,
            severity_reason=local_reason,
            impact_tier="medium",
            explanation=(
                f"{local_computable} papers have a title + abstract and can be embedded "
                "locally with SPECTER2 — this is the only fix for papers Semantic Scholar "
                "has no vector for. Papers missing a title or abstract can't be embedded "
                "at all; fix those via metadata rehydration first (see the missing-abstract "
                "/ missing-title gaps above)."
                + (
                    f" {local_failed} more failed {LOCAL_EMBED_MAX_ATTEMPTS} times with their "
                    "current title and abstract; they are tried again when that text changes."
                    if local_failed
                    else ""
                )
                if local_ok
                else unmeasured_reason(local_ok, what="Papers that can be embedded locally")
            ),
            impact="Covers papers Semantic Scholar can't supply a vector for.",
            repair_task="embedding",
            # Failed with their current text: the fill leaves them out until it changes.
            exhausted=local_failed or None,
        )
    )

    # --- Ledger health (informational; the retry clock working as intended)
    if retryable_waiting:
        dims.append(
            _dimension(
                key="ledger.retry_waiting",
                entity="ops",
                label="Waiting to retry",
                count=retryable_waiting,
                total=papers_total,
                queued=retryable_waiting,
                state=DIM_QUEUED,
                severity="ok",
                severity_reason=(
                    f"{retryable_waiting} queued with a retry time — they run when the clock is due."
                ),
                explanation=(
                    f"{retryable_waiting} papers got no answer from OpenAlex or Semantic "
                    "Scholar (a rate limit or a transient error) and are cooling down "
                    "before an automatic retry — no action needed."
                ),
                impact="These resolve themselves once their retry clock elapses.",
                repair_task=None,
            )
        )

    by_severity = {s: 0 for s in ("ok", "info", "warning", "critical")}
    for d in dims:
        by_severity[d["severity"]] = by_severity.get(d["severity"], 0) + 1

    return {
        "generated_at": utcnow_aware().isoformat(),
        "totals": {
            "papers_total": papers_total,
            "with_openalex_id": int(enr.get("with_openalex_id") or 0),
            "without_openalex_id": without_oa,
            "eligible_now": int(enr.get("eligible_now") or 0),
            "embedding_coverage_pct": coverage["coverage_pct"],
            "embeddings_ready": cov_ready_effective,
            "dimensions_by_severity": by_severity,
        },
        "dimensions": dims,
    }


# --------------------------------------------------------------------------
# Materialised-view registration (cheap <1s reads via mv.get)
# --------------------------------------------------------------------------

# Fingerprint changes exactly when the assessment should: row counts +
# latest-mutation timestamps over papers and the two paper ledgers, plus the
# active embedding-model setting. All subqueries are NULL-safe (a missing
# settings row yields '' rather than an error that would defeat caching).
#
# The leading logic-version literal forces a one-time rebuild whenever the
# *assessment logic* changes (the data fingerprint can't see code changes — e.g.
# adding actions to a dimension). Bump it when assess_corpus' output shape /
# dimensions / actions change.
# H-1: the paper count AND the embedding count are both over the STANDALONE
# universe (the helper), matching embedding_coverage's numerator/denominator —
# the fingerprint used to mix canonical papers with ALL embedding rows, so an
# alias gaining/losing a vector wouldn't invalidate the snapshot. v4→v5 forced
# one rebuild for the canonical-only fix; v9→v10 forces another now that the
# universe also excludes part-of components (standalone_paper_sql), so the
# component-corrected coverage lands.
# v10→v11: the enrichment-serviced dimensions gained a `queued` split (41.3) and
# coverage now judges the attainable denominator + an uncoverable slice (42.7).
# The queued input itself is already captured — a never-attempted row becoming
# attempted bumps paper_enrichment_status.updated_at (below) — so only the logic
# literal needs the bump to force one rebuild onto the new assessment.
# v11→v12: relationship integrity now uses the full paper-group defect summary
# and exposes the paper_group_reconcile repair operation.
# v13→v14: dimensions expose backend-owned drilldown capability.
# v15→v16: per-field metadata dims gained the queued split (ingest row 1).
# v17→v18: S2 clocks and rechecks that have passed are part of the fingerprint
# (ledger 120 step 2): a wait that ends changes no row.
# v18→v19: the paper-group dimension reads the repair preview and is always
# emitted (task 117 item 4, bug 3).
# v19→v20: the local-embedding dimension reads the fill's selector and carries
# the failed-out papers as its no-fix slice. A failed attempt updates its row
# in place (the attempt count), so the latest fetch-status time is an input.
_HEALTH_CORPUS_FINGERPRINT_SQL = f"""
    SELECT
      'health-logic-v20',
      (SELECT COUNT(*) FROM papers p WHERE {maintained_paper_sql('p')}),
      (SELECT COALESCE(MAX(updated_at),'') FROM papers),
      (SELECT COUNT(*) FROM paper_enrichment_status),
      (SELECT COALESCE(MAX(updated_at),'') FROM paper_enrichment_status),
      (SELECT COUNT(*) FROM publication_embeddings pe
         JOIN papers p ON p.id = pe.paper_id WHERE {maintained_paper_sql('p')}),
      (SELECT COUNT(*) FROM publication_embedding_fetch_status),
      (SELECT COALESCE(MAX(updated_at),'') FROM publication_embedding_fetch_status),
      (SELECT COALESCE(MAX(value),'') FROM discovery_settings WHERE key LIKE '%embedding_model%')
"""


def _passed_clocks(conn: sqlite3.Connection) -> str:
    """S2 clocks and rechecks passed by now, read at each fingerprint (ALMa's clock moves)."""
    row = conn.execute(f"SELECT {s2_passed_clocks_sql()}").fetchone()
    return "|".join(str(value) for value in row)


mv.register(
    mv.View(
        key=HEALTH_CORPUS_VIEW_KEY,
        fingerprint_sql=_HEALTH_CORPUS_FINGERPRINT_SQL,
        fingerprint_extra=_passed_clocks,
        build_fn=assess_corpus,
        operation_key="materialize.health.corpus",
    )
)


# --------------------------------------------------------------------------
# Author identity health — the canonical counterpart to assess_corpus.
# --------------------------------------------------------------------------

HEALTH_AUTHORS_VIEW_KEY = "health:authors"

_AUTHOR_REVIEW_ACTION = [
    {
        "label": "Review on the Authors page",
        "kind": "link",
        "operation_key": "",
        "target": "/api/v1/authors/needs-attention",
    }
]


def assess_authors(conn: sqlite3.Connection) -> dict[str, Any]:
    """Canonical author-identity-health snapshot — the ``health:authors`` build_fn.

    Counts the same attention buckets the ``/authors/needs-attention`` endpoint
    surfaces (via the shared ladder above) plus the unresolved-merge and
    affiliation conflicts, so the Health page author cards reconcile with the
    needs-attention list by construction. Read via ``mv.get`` like the corpus
    assessor; degrades to zeros if the resolution columns aren't present yet.
    """
    total = 0
    n_error = n_no_match = n_review = n_followed_unresolved = 0
    n_no_match_known = 0
    # H-10: the four status buckets OVERLAP (a followed author can also be an
    # 'error'), so their sum is an ISSUE count, not a head count. This separate
    # DISTINCT-row tally over the shared attention predicate is the honest
    # "how many authors actually need attention" — reported alongside, never
    # conflated with, the issue total.
    n_unique_attention = 0
    try:
        row = conn.execute(
            f"""
            SELECT
              COUNT(*) AS total,
              SUM(CASE WHEN COALESCE(a.id_resolution_status, '') = 'error'
                       THEN 1 ELSE 0 END) AS n_error,
              SUM(CASE WHEN COALESCE(a.id_resolution_status, '') = 'no_match'
                        AND NOT ({_AUTHOR_KNOWN_NO_MATCH_SQL})
                       THEN 1 ELSE 0 END) AS n_no_match,
              SUM(CASE WHEN ({_AUTHOR_KNOWN_NO_MATCH_SQL})
                       THEN 1 ELSE 0 END) AS n_no_match_known,
              SUM(CASE WHEN COALESCE(a.id_resolution_status, '') = 'needs_manual_review'
                       THEN 1 ELSE 0 END) AS n_review,
              SUM(CASE WHEN ({_AUTHOR_FOLLOWED_UNRESOLVED_SQL})
                       THEN 1 ELSE 0 END) AS n_followed_unresolved,
              SUM(CASE WHEN ({author_attention_where_sql()})
                       THEN 1 ELSE 0 END) AS n_unique_attention
            FROM authors a
            WHERE {_AUTHOR_ACTIVE_SQL}
            """
        ).fetchone()
        if row:
            total = int(row["total"] or 0)
            n_error = int(row["n_error"] or 0)
            n_no_match = int(row["n_no_match"] or 0)
            n_no_match_known = int(row["n_no_match_known"] or 0)
            n_review = int(row["n_review"] or 0)
            n_followed_unresolved = int(row["n_followed_unresolved"] or 0)
            n_unique_attention = int(row["n_unique_attention"] or 0)
    except sqlite3.OperationalError as exc:
        # Documented degradation: the id_resolution_* columns may not exist yet on
        # a mid-migration DB → zeros are the right answer there. But log it (H-2)
        # so a real SQL regression isn't fully silent.
        logger.warning("author identity counts unavailable (schema not ready?): %s", exc)

    # Conflict counts come from the same helpers the endpoint uses, so the
    # numbers can't diverge from the rows it renders. H-2: a failed assessor must
    # surface an ``error`` state (loud in the log), never a healthy 0.
    def _count_merge_conflicts() -> int:
        from alma.application.author_merge import list_unresolved_conflicts

        return len(list_unresolved_conflicts(conn) or [])

    def _count_affiliation_conflicts() -> int:
        from alma.application.author_affiliation import list_affiliation_conflicts

        # limit=None: the dimension count is a TOTAL — a capped list length
        # silently clipped the count (and attention_total) at the cap.
        return len(list_affiliation_conflicts(conn, limit=None) or [])

    def _count_thin_suggested() -> tuple[int, int]:
        # (seedable, exhausted): authors still missing papers, and authors the
        # source has nothing more for. One owner, shared with the repair's count.
        from alma.services.maintenance import count_thin_suggested_authors

        return count_thin_suggested_authors(conn)

    merge_conflicts, merge_ok = _safe_assess("author_merge_conflicts", _count_merge_conflicts)
    thin_counts, thin_ok = _safe_assess("author_thin_suggested", _count_thin_suggested)
    thin_fixable, thin_exhausted = (
        thin_counts if thin_ok else (None, None)
    )
    affiliation_conflicts, affil_ok = _safe_assess(
        "author_affiliation_conflicts", _count_affiliation_conflicts
    )

    def _count_stacked_authorships() -> dict[str, int]:
        # Papers with more than one first or last author row, per stored
        # OpenAlex verdict. Pure SQL; the verification itself is a background
        # maintenance task (`authorship_check`), never this build.
        from alma.services import health_authorship_check as authorship_check

        return authorship_check.stacked_summary(conn)

    stacked, stacked_ok = _safe_assess("stacked_authorships", _count_stacked_authorships)

    def _count_library_not_kept_current() -> int:
        # Library authors the upkeep sweep leaves out: one owner, shared with
        # the sweep's Activity log.
        from alma.application.followed_authors import count_library_authors_not_kept_current

        return count_library_authors_not_kept_current(conn)

    not_kept, not_kept_ok = _safe_assess(
        "library_not_kept_current", _count_library_not_kept_current
    )
    if not_kept_ok:
        from alma.application.followed_authors import library_not_kept_current_text

        not_kept_text = library_not_kept_current_text(not_kept)
    else:
        not_kept_text = unmeasured_reason(not_kept_ok, what="Library authors not kept current")

    # H-7: author buckets use ABSOLUTE-count severity, not a fraction of all
    # authors — "total authors" is dominated by co-authors, so any proportion
    # rounds to ~0% and would mask a real problem. Thresholds reflect meaning:
    # a refresh error is worse than an unmatched co-author; a followed author the
    # resolver never bridged is a warning even at count 1 (the user asked for it).
    err_sev, _, err_reason = _count_severity(n_error, warn_at=1, crit_at=10, noun="refresh errors")
    nomatch_sev, _, nomatch_reason = _count_severity(
        n_no_match, warn_at=10, crit_at=None, noun="unmatched followed authors"
    )
    if n_no_match_known:
        nomatch_reason += (
            f" {n_no_match_known} co-authors you do not follow have no OpenAlex match: "
            "a known state, not counted."
        )
    review_sev, _, review_reason = _count_severity(
        n_review, warn_at=None, crit_at=None, noun="ambiguous authors"
    )
    follow_sev, _, follow_reason = _count_severity(
        n_followed_unresolved, warn_at=1, crit_at=None, noun="followed-but-unresolved authors"
    )
    # A suggestion is a co-author you do not follow (followed authors are never
    # suggested; following one queues its full-history backfill). Fewer than two
    # of its papers in the corpus is how every co-author of a saved paper starts:
    # a known state, never an issue, and ingest does not seed it (118 row 17,
    # like the unmatched co-authors of row 10). The seed repair stays available
    # and keeps its own pool (`maintenance.count_thin_suggested_authors`).
    thin_known = (thin_fixable or 0) + (thin_exhausted or 0) if thin_ok else None
    if thin_ok:
        thin_sev = "ok"
        thin_reason = (
            f"{thin_known} suggested authors have fewer than two papers in the corpus: "
            "a known state for co-authors you do not follow, not counted."
            if thin_known
            else "Every suggested author has at least two papers in the corpus."
        )
    else:
        thin_sev = "warning"
        thin_reason = unmeasured_reason(thin_ok, what="Suggested-author paper coverage")
    dims: list[dict[str, Any]] = [
        _dimension(
            key="authors.resolution_error",
            entity="author",
            label="Refresh errors",
            count=n_error,
            total=total,
            severity=err_sev,
            severity_reason=err_reason,
            explanation=f"{n_error} authors hit an exception on their last identity refresh.",
            impact="Their profile, affiliation, and corpus can't update until the refresh succeeds.",
            extra_actions=_AUTHOR_REVIEW_ACTION,
        ),
        _dimension(
            key="authors.no_match",
            entity="author",
            label="No OpenAlex match",
            count=n_no_match,
            total=total,
            exhausted=n_no_match_known or None,
            severity=nomatch_sev,
            severity_reason=nomatch_reason,
            explanation=(
                f"{n_no_match} followed authors returned zero OpenAlex candidates by name."
                + (
                    f" {n_no_match_known} co-authors you do not follow got the same answer; "
                    "the search ran, so they are a known state and not counted."
                    if n_no_match_known
                    else ""
                )
            ),
            impact="Without an OpenAlex id an author can't be tracked or deduped automatically.",
            extra_actions=_AUTHOR_REVIEW_ACTION,
        ),
        _dimension(
            key="authors.needs_review",
            entity="author",
            label="Ambiguous candidates",
            count=n_review,
            total=total,
            severity=review_sev,
            severity_reason=review_reason,
            explanation=f"{n_review} authors had multiple OpenAlex candidates scored too close to auto-pick.",
            impact="A human pick resolves the identity; until then the author stays unlinked.",
            extra_actions=_AUTHOR_REVIEW_ACTION,
        ),
        _dimension(
            key="authors.followed_unresolved",
            entity="author",
            label="Followed but unresolved",
            count=n_followed_unresolved,
            total=total,
            severity=follow_sev,
            severity_reason=follow_reason,
            explanation=(
                f"{n_followed_unresolved} followed authors still have no OpenAlex id, "
                "so their feed and corpus can't refresh cleanly."
            ),
            impact="A followed author with no identity bridge produces no new matches.",
            extra_actions=_AUTHOR_REVIEW_ACTION,
        ),
        _dimension(
            key="authors.needing_papers",
            entity="author",
            label="Suggested authors needing papers",
            # Nothing here is outstanding: every thin suggestion is the known
            # slice (`exhausted`), like `authors.no_match`'s co-authors.
            count=0 if thin_ok else None,
            total=total,
            state=DIM_MEASURED if thin_ok else DIM_ERROR,
            severity=thin_sev,
            severity_reason=thin_reason,
            exhausted=thin_known or None,
            explanation=(
                (
                    f"{thin_known} suggested authors (co-authors you do not follow) have "
                    "fewer than two papers in the corpus. That is how a co-author of a "
                    "saved paper starts, so it is not counted."
                    + (
                        f" Seeding can add papers for {thin_fixable} of them if you want to "
                        "judge those suggestions."
                        if thin_fixable
                        else ""
                    )
                    + (
                        f" For {thin_exhausted} the source has no more papers."
                        if thin_exhausted
                        else ""
                    )
                )
                if thin_ok
                else unmeasured_reason(thin_ok, what="Suggested-author paper coverage")
            ),
            impact=(
                "Seeding adds source papers so you can judge these author suggestions."
            ),
            repair_task="author_seed_thin",
        ),
        _dimension(
            key="authors.merge_conflicts",
            entity="author",
            # Integrity-adjacent: a kept conflicting identifier can mis-attribute
            # papers across people, so any unresolved conflict warns.
            label="Unresolved merge conflicts",
            count=merge_conflicts if merge_ok else None,
            total=total,
            state=DIM_MEASURED if merge_ok else DIM_ERROR,
            severity=(
                _count_severity(merge_conflicts, warn_at=1, crit_at=None, noun="merge conflicts")[0]
                if merge_ok
                else "warning"
            ),
            severity_reason=(
                _count_severity(merge_conflicts, warn_at=1, crit_at=None, noun="merge conflicts")[2]
                if merge_ok
                else unmeasured_reason(merge_ok, what="Unresolved merge conflicts")
            ),
            explanation=(
                f"{merge_conflicts} merges kept a conflicting hard identifier "
                "(orcid / scholar id) that needs a human decision."
                if merge_ok
                else unmeasured_reason(merge_ok, what="Unresolved merge conflicts")
            ),
            impact="A wrong identifier can mis-attribute papers across people.",
            extra_actions=_AUTHOR_REVIEW_ACTION,
        ),
        _dimension(
            key="authors.affiliation_conflicts",
            entity="author",
            label="Affiliation conflicts",
            count=affiliation_conflicts if affil_ok else None,
            total=total,
            state=DIM_MEASURED if affil_ok else DIM_ERROR,
            # Display-only disagreement → informational (never escalates).
            severity=(
                _count_severity(affiliation_conflicts, warn_at=None, crit_at=None, noun="affiliation conflicts")[0]
                if affil_ok
                else "warning"
            ),
            severity_reason=(
                _count_severity(affiliation_conflicts, warn_at=None, crit_at=None, noun="affiliation conflicts")[2]
                if affil_ok
                else unmeasured_reason(affil_ok, what="Affiliation conflicts")
            ),
            explanation=(
                f"{affiliation_conflicts} authors have affiliation evidence that "
                "disagrees across sources."
                if affil_ok
                else unmeasured_reason(affil_ok, what="Affiliation conflicts")
            ),
            impact="The displayed institution may be wrong until reviewed.",
            extra_actions=_AUTHOR_REVIEW_ACTION,
        ),
        _stacked_authorship_dimension(stacked, stacked_ok),
        _dimension(
            key="authors.library_not_kept_current",
            entity="author",
            label="Library authors not kept current",
            # A scope the owner chose, not a fault: the whole number is the
            # known slice (`exhausted`), and nothing is outstanding.
            count=0 if not_kept_ok else None,
            total=total,
            state=DIM_MEASURED if not_kept_ok else DIM_ERROR,
            severity="ok" if not_kept_ok else "warning",
            severity_reason=not_kept_text,
            exhausted=(not_kept or None) if not_kept_ok else None,
            explanation=not_kept_text,
            impact="Their saved papers stay; their other works are not pulled.",
        ),
    ]

    by_severity = {s: 0 for s in ("ok", "info", "warning", "critical")}
    for d in dims:
        by_severity[d["severity"]] = by_severity.get(d["severity"], 0) + 1

    # H-10: `issue_count` is the sum of overlapping buckets (one author can raise
    # several issues); `unique_affected_authors` is the DISTINCT head count of
    # authors flagged by the shared status predicate. They are reported as two
    # explicitly-named numbers so neither is mistaken for the other — plus the
    # two conflict tallies, which are issue rows (in their own tables), not author
    # rows, hence folded into the issue total only.
    # `or 0`: a failed conflict assessor (None) must not crash the totals — its
    # dimension already carries the error state.
    issue_count = (
        n_error
        + n_no_match
        + n_review
        + n_followed_unresolved
        + (merge_conflicts or 0)
        + (affiliation_conflicts or 0)
    )
    return {
        "generated_at": utcnow_aware().isoformat(),
        "totals": {
            "authors_total": total,
            "issue_count": issue_count,
            "unique_affected_authors": n_unique_attention,
            # Back-compat alias: `attention_total` has always meant the issue sum.
            "attention_total": issue_count,
            "dimensions_by_severity": by_severity,
        },
        "dimensions": dims,
    }


# Verdict → (breakdown title, what it means). One place, read by the breakdown
# and the drilldown detail. `unverified` = no verdict for the current rows yet.
_STACKED_VERDICT_META: dict[str, tuple[str, str]] = {
    "unverified": (
        "Not verified yet",
        "Run 'Verify against OpenAlex' to compare these author rows with OpenAlex's list.",
    ),
    "polluted": (
        "Polluted: other works' authors",
        "OpenAlex does not list some stored people for this work or any of its versions. "
        "They came from another paper; removing them is a separate, reviewed repair.",
    ),
    "no_openalex": (
        "Cannot verify",
        "The paper has no OpenAlex id, or OpenAlex lists no authors for it.",
    ),
    "id_drift": (
        "Same people, other profile ids",
        "Every stored person is on the work under another OpenAlex profile. Not counted.",
    ),
    "preprint_merge": (
        "Preprint authors merged in",
        "The extra rows are the authors of a merged preprint version. Not counted.",
    ),
    "clean": (
        "Matches OpenAlex",
        "OpenAlex lists every stored author row. Not counted.",
    ),
}


def _stacked_authorship_dimension(
    stacked: Mapping[str, int] | None, ok: AssessorOutcome
) -> dict[str, Any]:
    """`papers.stacked_authorships`: more than one first or last author row.

    The invariant (pure SQL) has false positives, so the headline counts only
    papers still in question: unverified, polluted, and the ones nobody can
    verify. The last are the ``exhausted`` slice (no repair can check them), so
    severity ranks on unverified + polluted. Verified false positives (id drift,
    preprint merge, clean) stay visible in the breakdown and stop warning.
    """
    what = "Papers with stacked author rows"
    if not ok or stacked is None:
        return _dimension(
            key="papers.stacked_authorships",
            entity="paper",
            label="Stacked author rows",
            count=None,
            total=None,
            state=DIM_ERROR,
            severity="warning",
            severity_reason=unmeasured_reason(ok, what=what),
            explanation=unmeasured_reason(ok, what=what),
            impact_tier="integrity",
            repair_task="authorship_check",
        )
    actionable = int(stacked.get("unverified", 0)) + int(stacked.get("polluted", 0))
    unverifiable = int(stacked.get("no_openalex", 0))
    flagged = int(stacked.get("flagged", 0))
    severity, _state, reason = _count_severity(
        actionable, warn_at=1, crit_at=None, noun="papers with stacked author rows to verify or repair"
    )
    breakdown = [
        {"key": key, "label": label, "count": int(stacked.get(key, 0)), "explanation": text}
        for key, (label, text) in _STACKED_VERDICT_META.items()
        if int(stacked.get(key, 0)) > 0
    ]
    return _dimension(
        key="papers.stacked_authorships",
        entity="paper",
        label="Stacked author rows",
        count=actionable + unverifiable,
        total=flagged,
        exhausted=unverifiable or None,
        severity=severity,
        severity_reason=reason,
        impact_tier="integrity",
        explanation=(
            f"{flagged} papers have more than one first or last author row. "
            f"{int(stacked.get('unverified', 0))} are not verified yet, "
            f"{int(stacked.get('polluted', 0))} hold authors OpenAlex does not list for them, "
            f"{unverifiable} cannot be verified; the rest match OpenAlex and are not counted."
        ),
        impact="Another work's authors on a paper mislead author tracking, suggestions and ranking.",
        repair_task="authorship_check",
        breakdown=breakdown,
    )


# H-3: every input to assess_authors must appear here or the ribbon goes stale.
# The leading logic-version literal forces a one-time rebuild on assessment-logic
# changes (the data fingerprint can't see code changes); bump it when the authors
# output shape / dimensions / actions change.
_HEALTH_AUTHORS_FINGERPRINT_SQL = """
    SELECT
      'health-authors-v3',
      (SELECT COUNT(*) FROM authors),
      (SELECT COALESCE(MAX(id_resolution_updated_at), '') FROM authors),
      (SELECT COALESCE(MAX(last_fetched_at), '') FROM authors),
      (SELECT COUNT(*) FROM followed_authors),
      -- Suggested-author coverage is part of this view too. Paper/authorship
      -- growth and terminal seed outcomes must invalidate it even when no
      -- authors row changed.
      (SELECT COUNT(*) FROM papers),
      (SELECT COALESCE(MAX(updated_at), '') FROM papers),
      (SELECT COUNT(*) FROM publication_authors),
      (SELECT COUNT(*) FROM publication_embeddings),
      (SELECT COUNT(*) FROM author_seed_status),
      (SELECT COALESCE(MAX(updated_at), '') FROM author_seed_status),
      -- Affiliation-conflict counts feed this view, so any evidence change
      -- (a manual pick OR an auto-refresh replacing source rows) must
      -- invalidate it — otherwise the ribbon shows a stale conflict count.
      (SELECT COUNT(*) FROM author_affiliation_evidence),
      (SELECT COALESCE(MAX(observed_at), '') FROM author_affiliation_evidence),
      -- Stacked author rows (papers.stacked_authorships): a row added after a
      -- delete leaves the count unchanged but raises the max rowid, and every
      -- recorded OpenAlex verdict changes what the dimension counts.
      (SELECT COALESCE(MAX(rowid), 0) FROM publication_authors),
      (SELECT COUNT(*) || '|' || COALESCE(MAX(updated_at), '')
         FROM paper_enrichment_status WHERE source = 'authorship_check'),
      -- H-3: unresolved merge-conflict count (the dimension's metric) + a
      -- mutation marker, so creating OR resolving a conflict rebuilds the view
      -- even when the net count is unchanged (one resolved, one created).
      (SELECT COUNT(*) FROM author_merge_conflicts WHERE status = 'unresolved'),
      (SELECT COALESCE(MAX(created_at), '') || '|' || COALESCE(MAX(resolved_at), '')
         FROM author_merge_conflicts)
"""


# Assessor LOGIC version. The fingerprint above hashes input DATA only, so a
# code change — a new dimension, a corrected threshold — leaves it identical and
# the stale payload keeps serving: the fix ships and the Health page never shows
# it. Bump whenever `assess_authors` changes shape or meaning.
# 2026-07-26: added the `authors.unplaceable` dimension (suggested authors the
#             corpus holds <2 papers for) + its `author_seed_thin` repair.
# 2026.07-3:  `authors.unplaceable` now counts PLACED papers, not paper rows —
#             authors with two unembedded papers are still off the map, and
#             counting rows let the row go green while the map stayed empty.
#             Measurement failures now propagate to DIM_ERROR instead of being
#             swallowed into a green zero.
# 2026.09-1: separate seedable papers from missing map placement, so the seed
#             operation and its dimension describe exactly the same population.
# 2026.09-2: "placed" means a row in the core semantic partition, not a map
#             layout row (task 67 C2); copy says semantic placement.
# 2026.11-1: `papers.stacked_authorships` (more than one first/last author row,
#             net of OpenAlex-verified false positives) + `authorship_check`.
# 2026.11-2: `authors.no_match` counts followed authors; a co-author nobody
#             follows with no match is the known slice (ingest row 10).
# 2026.11-3: `authors.needing_papers` counts thin suggestions as the known
#             slice, not as issues; the view's fingerprint carries the
#             suggestion rail's build stamp (118 row 17).
# 2026.12-1: `authors.library_not_kept_current` names the Library authors the
#             upkeep sweep leaves out.
_AUTHOR_HEALTH_LOGIC_VERSION = "2026.12-1"


def _authors_fingerprint_extra(conn: sqlite3.Connection) -> str:
    """The suggestion rail Health reads is an in-process cache no SQL aggregate
    sees: when it is rebuilt, the authors view is stale too."""
    from alma.application.authors import SUGGESTION_REVIEW_WINDOW, author_suggestion_rail_stamp

    return author_suggestion_rail_stamp(conn, limit=SUGGESTION_REVIEW_WINDOW)


def _settle_author_suggestion_rail(conn: sqlite3.Connection) -> None:
    """Bring the suggestion rail up to date before the authors view takes its
    fingerprint: ``assess_authors`` reads the rail, and filling it during the
    build moved the rail stamp after the fingerprint was taken."""
    from alma.application.authors import SUGGESTION_REVIEW_WINDOW, list_author_suggestions

    list_author_suggestions(conn, limit=SUGGESTION_REVIEW_WINDOW)


mv.register(
    mv.View(
        key=HEALTH_AUTHORS_VIEW_KEY,
        fingerprint_sql=with_version(
            _HEALTH_AUTHORS_FINGERPRINT_SQL, _AUTHOR_HEALTH_LOGIC_VERSION
        ),
        build_fn=assess_authors,
        operation_key="materialize.health.authors",
        fingerprint_extra=_authors_fingerprint_extra,
        settle_inputs=_settle_author_suggestion_rail,
    )
)


# --------------------------------------------------------------------------
# Dimension drilldown — list the papers affected by a dimension, so the Health
# page can show "which papers" + per-issue fix operations. Read-only; the
# predicates mirror the counts in build_enrichment_status / the candidate
# counters so the list matches the card. Always paginated (these scan papers).
# --------------------------------------------------------------------------

_HAS_OA = "COALESCE(NULLIF(TRIM(p.openalex_id), ''), '') <> ''"

# dim key → WHERE predicate (alias ``p`` = papers). Special dims that need a
# join (identity, s2 vectors, coverage, retry) are handled separately in
# dimension_items. ``identity.unresolved`` is NOT a simple predicate: it shares
# title_resolution's eligibility (no usable DOI/S2 identity), reused below so the
# drilldown reconciles with the dimension count + the op's pending.
_DIMENSION_PREDICATES: dict[str, str] = {
    "papers.missing_abstract": f"{_HAS_OA} AND COALESCE(NULLIF(TRIM(p.abstract), ''), '') = ''",
    "papers.missing_doi": f"{_HAS_OA} AND COALESCE(NULLIF(TRIM(p.doi), ''), '') = ''",
    "papers.missing_url": f"{_HAS_OA} AND COALESCE(NULLIF(TRIM(p.url), ''), '') = ''",
    "papers.missing_publication_date": (
        f"{_HAS_OA} AND COALESCE(NULLIF(TRIM(p.publication_date), ''), '') = ''"
    ),
    "papers.missing_authorships": (
        f"{_HAS_OA} AND NOT EXISTS "
        "(SELECT 1 FROM publication_authors pa WHERE pa.paper_id = p.id)"
    ),
    "papers.missing_topics": (
        f"{_HAS_OA} AND NOT EXISTS "
        "(SELECT 1 FROM publication_topics pt WHERE pt.paper_id = p.id)"
    ),
    "papers.missing_references": (
        f"{_HAS_OA} AND NOT EXISTS "
        "(SELECT 1 FROM publication_references pr WHERE pr.paper_id = p.id)"
    ),
}

# Short, dimension-specific "what's wrong with this row" label.
_DIMENSION_DETAIL: dict[str, str] = {
    "identity.unresolved": "No usable DOI / S2 identity",
    # Fallback only — each row's real detail names its own defects
    # (see `_paper_group_integrity_items`).
    "identity.paper_group_integrity": "Broken group pointer",
    # Fallback only — each row names its own counts and verdict
    # (see `_stacked_authorship_items`).
    "papers.stacked_authorships": "More than one first or last author",
    "papers.missing_abstract": "Abstract empty",
    "papers.missing_doi": "No DOI",
    "papers.missing_url": "No URL",
    "papers.missing_publication_date": "No publication date",
    "papers.missing_authorships": "No author rows",
    "papers.missing_topics": "No topics",
    "papers.missing_references": "No references",
    "embeddings.local_computable": "Embeddable locally (SPECTER2)",
    "embeddings.s2_vector_missing": "Vector fetchable from Semantic Scholar",
    "embeddings.coverage": "No vector for the active model",
    "ledger.retry_waiting": "Cooling down before retry",
}

_ITEM_COLUMNS = (
    "p.id AS paper_id, p.title, p.publication_date, p.authors, p.status, "
    "p.doi, p.openalex_id, COALESCE(p.openalex_resolution_status, '') AS resolution_status"
)


def _project_dimension_rows(
    key: str,
    rows: list[sqlite3.Row],
    *,
    detail_by_id: Mapping[str, str] | None = None,
) -> list[dict[str, Any]]:
    """Shape drilldown rows into the uniform item dict (shared by every dim path).

    ``detail_by_id`` overrides the dimension's single fixed detail label for
    dimensions where each row is broken in its OWN way (paper-group integrity).
    """
    out: list[dict[str, Any]] = []
    base_detail = _DIMENSION_DETAIL.get(key, "")
    for r in rows:
        detail = (detail_by_id or {}).get(str(r["paper_id"]), base_detail)
        # `extra` only exists on the SQL-built rows; the key guard short-circuits
        # before touching it for paths (e.g. identity) whose rows omit the column.
        if key == "ledger.retry_waiting" and r["extra"]:
            detail = f"Retry at {r['extra']}"
        elif key == "identity.unresolved" and r["resolution_status"]:
            detail = f"Needs resolution ({r['resolution_status']})" if r["resolution_status"] else detail
        out.append(
            {
                "paper_id": r["paper_id"],
                "title": r["title"] or "(untitled)",
                "publication_date": r["publication_date"] or None,
                "authors": r["authors"] or None,
                "status": r["status"],
                "doi": r["doi"] or None,
                "openalex_id": r["openalex_id"] or None,
                "detail": detail,
            }
        )
    return out


def _paper_group_integrity_items(
    conn: sqlite3.Connection, *, limit: int, offset: int
) -> list[dict[str, Any]]:
    """Papers carrying paper-group relationship defects, worst-first.

    Reads the SAME row-level ledger the dimension's count sums
    (``paper_group_defect_map``), so the list and the headline number describe
    one population — the count is in DEFECTS, the list is in PAPERS, and each
    row names the defects it carries.
    """
    from alma.core.paper_groups import paper_group_defect_map

    ledger = paper_group_defect_map(conn)
    if not ledger:
        return []
    # Worst-first: most defect occurrences, then id for a stable page boundary.
    ordered = sorted(ledger, key=lambda pid: (-sum(ledger[pid].values()), pid))
    page_ids = ordered[offset : offset + limit]
    if not page_ids:
        return []
    placeholders = ",".join("?" for _ in page_ids)
    rows = conn.execute(
        f"SELECT {_ITEM_COLUMNS}, '' AS extra FROM papers p WHERE p.id IN ({placeholders})",
        page_ids,
    ).fetchall()
    by_id = {str(r["paper_id"]): r for r in rows}
    detail_by_id = {
        pid: " · ".join(
            _PAPER_GROUP_DEFECT_META[defect][1]
            for defect in PAPER_GROUP_DEFECT_KEYS
            if ledger[pid].get(defect)
        )
        for pid in page_ids
    }
    # Keep the worst-first page order (the IN-clause SELECT returns table order).
    ordered_rows = [by_id[pid] for pid in page_ids if pid in by_id]
    return _project_dimension_rows(
        "identity.paper_group_integrity", ordered_rows, detail_by_id=detail_by_id
    )


def _stacked_authorship_items(
    conn: sqlite3.Connection, *, limit: int, offset: int
) -> list[dict[str, Any]]:
    """Papers the stacked-author-rows dimension counts, worst first.

    Reads the SAME pass as the count (`authorship_check.stacked_papers`) and
    keeps exactly the counted verdicts, so the list reconciles with the
    headline: verified false positives (id drift, preprint merge, clean) are in
    the breakdown, not here. Each row names its first/last counts and verdict.
    """
    from alma.services.health_authorship_check import FALSE_POSITIVE_VERDICTS, stacked_papers

    # Polluted first, then unverified, then the ones nobody can verify;
    # most rows first inside each group, id for a stable page boundary.
    rank = {"polluted": 0, "unverified": 1, "no_openalex": 2}
    counted = [r for r in stacked_papers(conn) if r["verdict"] not in FALSE_POSITIVE_VERDICTS]
    counted.sort(key=lambda r: (rank.get(r["verdict"], 3), -r["n_rows"], r["paper_id"]))
    page = counted[offset : offset + limit]
    if not page:
        return []
    page_ids = [r["paper_id"] for r in page]
    placeholders = ",".join("?" for _ in page_ids)
    rows = conn.execute(
        f"SELECT {_ITEM_COLUMNS}, '' AS extra FROM papers p WHERE p.id IN ({placeholders})",
        page_ids,
    ).fetchall()
    by_id = {str(r["paper_id"]): r for r in rows}
    detail_by_id = {
        r["paper_id"]: (
            f"{r['n_first']} first · {r['n_last']} last · {r['n_rows']} author rows · "
            f"verdict: {r['verdict']}"
        )
        for r in page
    }
    ordered_rows = [by_id[pid] for pid in page_ids if pid in by_id]
    return _project_dimension_rows(
        "papers.stacked_authorships", ordered_rows, detail_by_id=detail_by_id
    )


def dimension_items(
    conn: sqlite3.Connection, key: str, *, limit: int = 20, offset: int = 0
) -> list[dict[str, Any]]:
    """Paginated list of papers affected by dimension ``key`` (read-only)."""
    limit = max(1, min(int(limit), 100))
    offset = max(0, int(offset))
    order = "ORDER BY COALESCE(p.publication_date, '') DESC, p.title"
    # identity.unresolved drills via title_resolution's shared eligibility
    # predicate — the SAME one its count and the op's pending use — so the list
    # reconciles with both (H-1). `list_remaining_eligible` returns rows shaped
    # like _ITEM_COLUMNS (+ the fetch status), so it joins the common output loop.
    if key == "identity.unresolved":
        from alma.services.title_resolution import list_remaining_eligible

        try:
            rows = list_remaining_eligible(conn, limit=limit, offset=offset)
        except sqlite3.OperationalError as exc:
            logger.error("dimension_items drilldown %r failed: %s", key, exc, exc_info=True)
            return []
        return _project_dimension_rows(key, rows)

    if key == "identity.paper_group_integrity":
        try:
            return _paper_group_integrity_items(conn, limit=limit, offset=offset)
        except sqlite3.OperationalError as exc:
            logger.error("dimension_items drilldown %r failed: %s", key, exc, exc_info=True)
            return []

    if key == "papers.stacked_authorships":
        try:
            return _stacked_authorship_items(conn, limit=limit, offset=offset)
        except sqlite3.OperationalError as exc:
            logger.error("dimension_items drilldown %r failed: %s", key, exc, exc_info=True)
            return []

    if key == "embeddings.local_computable":
        # The local fill's own selector, in its order of work, so the list is
        # exactly what the count and the next fill take.
        from alma.discovery.semantic_scholar import S2_SPECTER2_MODEL
        from alma.services.embeddings import local_embed_candidates

        try:
            ids = [
                str(row["id"])
                for row in local_embed_candidates(
                    conn, scope="missing", model=S2_SPECTER2_MODEL, limit=limit, offset=offset
                )
            ]
            by_id = {
                str(row["paper_id"]): row
                for row in conn.execute(
                    f"SELECT {_ITEM_COLUMNS}, '' AS extra FROM papers p "
                    f"WHERE p.id IN ({','.join('?' for _ in ids)})",
                    ids,
                )
            }
        except sqlite3.OperationalError as exc:
            logger.error("dimension_items drilldown %r failed: %s", key, exc, exc_info=True)
            return []
        return _project_dimension_rows(key, [by_id[pid] for pid in ids if pid in by_id])

    pred = _DIMENSION_PREDICATES.get(key)
    if pred is not None:
        # Every metadata-gap count excludes subordinate and LIGHT rows
        # (build_enrichment_status uses maintained_paper_sql), so the drilldown
        # must too or it won't reconcile
        # with the headline count (H-1). One injection here gates every simple
        # predicate at once.
        sql = (
            f"SELECT {_ITEM_COLUMNS}, '' AS extra FROM papers p "
            f"WHERE {maintained_paper_sql('p')} AND {pred} {order} LIMIT ? OFFSET ?"
        )
        params: tuple[Any, ...] = (limit, offset)
    elif key == "embeddings.s2_vector_missing":
        from alma.services.s2_dispatch import s2_vector_gap_sql

        sql = f"""
            SELECT {_ITEM_COLUMNS}, '' AS extra
            FROM papers p
            WHERE {s2_vector_gap_sql('p')}
            AND {maintained_paper_sql('p')}
            {order} LIMIT ? OFFSET ?
        """
        params = (limit, offset)
    elif key == "embeddings.coverage":
        from alma.discovery.similarity import get_active_embedding_model

        model = get_active_embedding_model(conn)
        # Same STANDALONE universe + model as embedding_coverage()'s denominator,
        # so this affected-items list == (standalone total − covered) (H-1).
        sql = f"""
            SELECT {_ITEM_COLUMNS}, '' AS extra
            FROM papers p
            WHERE {maintained_paper_sql('p')}
              AND NOT EXISTS (
                SELECT 1 FROM publication_embeddings pe
                WHERE pe.paper_id = p.id AND pe.model = ?
              )
            {order} LIMIT ? OFFSET ?
        """
        params = (model, limit, offset)
    elif key == "ledger.retry_waiting":
        from alma.services.corpus_rehydrate import retry_clock_next_sql, retry_clock_running_sql

        sql = f"""
            SELECT {_ITEM_COLUMNS}, COALESCE({retry_clock_next_sql('p')}, '') AS extra
            FROM papers p
            WHERE {maintained_paper_sql('p')}
              AND {retry_clock_running_sql('p')}
            ORDER BY extra ASC LIMIT ? OFFSET ?
        """
        params = (limit, offset)
    else:
        return []

    try:
        rows = conn.execute(sql, params).fetchall()
    except sqlite3.OperationalError as exc:
        # H-2: an empty drilldown must not silently read as "no affected papers"
        # when the query actually FAILED. Log loudly; the caller can still render
        # an empty list, but the failure is now visible/actionable.
        logger.error("dimension_items drilldown %r failed: %s", key, exc, exc_info=True)
        return []

    return _project_dimension_rows(key, rows)


def dimension_items_page(
    conn: sqlite3.Connection, key: str, *, limit: int = 20, offset: int = 0
) -> tuple[list[dict[str, Any]], bool]:
    """``dimension_items`` plus an honest ``has_more`` flag (H-11).

    Offset pagination can't tell a full page from the last page, so the old UI
    showed "Load more" on an exact final page. This fetches ONE sentinel row
    beyond the page (no second COUNT query) and reports whether it exists.

    Returns ``(items[:limit], has_more)``. (At the 100-row service ceiling the
    sentinel is absorbed by the internal clamp, so a page of exactly 100 can read
    ``has_more=False``; the drilldown uses a page size of 20, well clear of it.)
    """
    page = max(1, min(int(limit), 100))
    rows = dimension_items(conn, key, limit=page + 1, offset=offset)
    return rows[:page], len(rows) > page


# Valid drilldown keys = simple predicates + the special-cased dims.
DIMENSION_ITEM_KEYS: frozenset[str] = frozenset(_DIMENSION_PREDICATES) | {
    "embeddings.local_computable",
    "identity.unresolved",
    "identity.paper_group_integrity",
    "papers.stacked_authorships",
    "embeddings.s2_vector_missing",
    "embeddings.coverage",
    "ledger.retry_waiting",
}
