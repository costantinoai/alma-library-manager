"""Shared scoring primitives used across paper Discovery and the author rail.

These four helpers were duplicated across `discovery.scoring`,
`application.signal_projection`, `application.authors`,
`application.discovery`, `application.feed`, `application.gap_radar`,
`application.paper_signal`, and `discovery.source_search` — sometimes
multiple times in the same file. Consolidating here means a calibration
change (e.g. tuning the consensus bonus fraction or the half-life
default) takes effect everywhere by construction.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Set
from datetime import datetime, timezone

from alma.core.utils import normalize_text

# Tokens too common to discriminate results for the query-text match.
# Deliberately tiny — only glue words that appear in almost every academic
# title. Dropping them stops "the role of X in Y" queries from scoring every
# paper containing "the/of/in".
QUERY_STOPWORDS = frozenset(
    {"a", "an", "and", "are", "at", "by", "for", "from", "in", "is", "of", "on", "or", "the", "to", "with"}
)


def safe_div(numerator: float, denominator: float) -> float:
    """``numerator / denominator``, or 0.0 when the denominator is not positive."""
    if denominator <= 0:
        return 0.0
    return numerator / denominator


def redistributed_composite(
    components: Mapping[str, float],
    present: Mapping[str, bool],
    weights: Mapping[str, float],
    names: tuple[str, ...],
) -> float:
    """Weighted sum of the present components, clamped to [0, 1].

    A missing component's weight is shared out over the present ones in
    proportion to their weights, so a paper or author with no vector (say)
    still reaches the full scale through the signals it has. Returns 0.0 when
    no named component is present.
    """
    present_weight = sum(weights[n] for n in names if present.get(n))
    missing_weight = sum(weights[n] for n in names if not present.get(n))
    if present_weight <= 0.0:
        return 0.0
    bonus_factor = 1.0 + (missing_weight / present_weight)
    score = 0.0
    for name in names:
        if not present.get(name):
            continue
        score += components[name] * weights[name] * bonus_factor
    return max(0.0, min(1.0, score))


def clamp(value: float, lo: float, hi: float) -> float:
    """Constrain ``value`` to ``[lo, hi]``."""
    return max(lo, min(hi, value))


# Reciprocal-rank-fusion smoothing constant (Cormack et al., SIGIR 2009). 60 is
# the value from that paper and the de-facto standard: it compresses the gap
# between rank 1 and rank 10 enough that agreement ACROSS retrievers outweighs
# any single retriever's top slot.
#
# Declared here, once. Three modules fuse ranks — the Find & Add search merge,
# the Discovery lexical lane, and the two-level channel merge — and each used
# to carry its own `60` and its own inline `1/(k+rank)`. A constant that means
# "how much do we trust rank position" cannot live in three files.
RRF_K: int = 60


def rrf_weight(rank: int, *, k: int = RRF_K) -> float:
    """Contribution of ONE appearance at 1-based ``rank`` to an RRF score.

    Summed across every list a candidate appears in. Unbounded above (a
    candidate in many lists scores higher), which is the property that makes
    RRF reward consensus.
    """
    return 1.0 / (k + max(1, int(rank)))


def rrf_score_normalized(rank: int, *, k: int = RRF_K) -> float:
    """RRF contribution rescaled so rank 1 == 1.0.

    Used where a fused value has to stay on a comparable 0–1 scale before being
    multiplied by a channel weight — summing raw ``rrf_weight`` there would let
    the absolute pool size leak into the blend.
    """
    return (k + 1.0) / (k + max(1, int(rank)))


def query_tokens(query: str) -> tuple[str, list[str]]:
    """``(normalized_query, discriminating_tokens)`` for `query_match_score`.

    Glue words are dropped unless the query is *nothing but* glue words, in
    which case they are kept so a degenerate query still matches something.
    """
    query_norm = normalize_text(query or "")
    all_tokens = query_norm.split()
    tokens = [t for t in all_tokens if t not in QUERY_STOPWORDS] or all_tokens
    return query_norm, tokens


def query_match_score(query_norm: str, tokens: list[str], candidate: Mapping) -> float:
    """Lexical closeness of one candidate to the search query, in ``[0, 1]``.

    Two ingredients, both over `normalize_text` output:

    - token coverage: fraction of query tokens found in the title/authors
      (full weight) or the abstract (half weight — a token buried in the
      abstract is weaker evidence than one in the title);
    - exact phrase: the whole normalized query appearing inside the title
      (or, weaker, the abstract) — the strongest "this is the paper I typed"
      signal, e.g. pasting a full title.

    Lives here rather than in `discovery.source_search` because the Semantic
    Scholar bulk adapter needs it too: `/paper/search/bulk` has **no relevance
    sort** (only `paperId` / `publicationDate` / `citationCount`), so the
    ordering has to be reconstructed locally from text. Importing it from
    `source_search` would be circular — that module imports the adapter.
    """
    title_norm, strong_tokens, abstract_norm, abstract_tokens = prepare_query_match_candidate(
        candidate
    )
    return query_match_score_prepared(
        query_norm,
        tokens,
        title_norm=title_norm,
        strong_tokens=strong_tokens,
        abstract_norm=abstract_norm,
        abstract_tokens=abstract_tokens,
    )


def prepare_query_match_candidate(
    candidate: Mapping,
) -> tuple[str, frozenset[str], str, frozenset[str]]:
    """Normalise one candidate once for one or many query comparisons."""
    title_norm = normalize_text(str(candidate.get("title") or ""))
    authors_norm = normalize_text(str(candidate.get("authors") or ""))
    abstract_norm = normalize_text(str(candidate.get("abstract") or ""))
    strong_tokens = frozenset(title_norm.split()) | frozenset(authors_norm.split())
    abstract_tokens = frozenset(abstract_norm.split())
    return title_norm, strong_tokens, abstract_norm, abstract_tokens


def query_match_score_prepared(
    query_norm: str,
    tokens: list[str],
    *,
    title_norm: str,
    strong_tokens: Set[str],
    abstract_norm: str,
    abstract_tokens: Set[str],
) -> float:
    """Score against pre-normalised text, preserving `query_match_score`."""
    if not tokens:
        return 0.0

    covered = sum(
        1.0 if token in strong_tokens else (0.5 if token in abstract_tokens else 0.0)
        for token in tokens
    )
    coverage = covered / len(tokens)
    phrase = 1.0 if query_norm in title_norm else (0.5 if query_norm in abstract_norm else 0.0)
    return clamp((0.8 * coverage) + (0.2 * phrase), 0.0, 1.0)


def rank_score(index: int, total: int, *, ndigits: int = 4) -> float:
    """Descending position score in ``[0, 1]``: ``1.0`` for the top result,
    decaying linearly to ``0`` at the tail.

    ``round(max(0.0, 1.0 - index / max(total, 1)), ndigits)``. The discovery
    source adapters (arxiv / crossref / openalex_related / semantic_scholar)
    use this to turn a result's rank into a relevance proxy when the source
    returns no numeric score. ``max(total, 1)`` guards the empty case.
    """
    return round(max(0.0, 1.0 - (index / max(total, 1))), ndigits)


def age_decay(age_days: float | None, *, half_life_days: float) -> float:
    """Half-life decay factor in ``(0, 1]``.

    Returns ``1.0`` when ``age_days`` is ``None`` (treat as fresh) or
    ``0.5 ** (age_days / half_life_days)`` otherwise. The same shape
    is used for paper-feedback events, recommendation history, missing-
    author feedback, feedback events, and the recency component of
    paper_signal scoring.
    """
    if age_days is None:
        return 1.0
    return math.pow(0.5, age_days / half_life_days)


def consensus_bonus(
    n: int, *, fraction: float = 0.12, max_score: float = 100.0
) -> float:
    """Band-relative diminishing-returns bonus for ``N>1`` source confirmations.

    Returns ``fraction × max_score × sqrt(n - 1)`` when ``n > 1``,
    otherwise ``0``. With the default calibration (`fraction=0.12`,
    `max_score=100`) this gives ``+12 / +17 / +21 / +24`` for
    2 / 3 / 4 / 5 sources — diminishing returns so multi-source
    agreement registers as confirmation without overrunning a strong
    single-source signal. Both paper Discovery and the author
    suggestion rail use this with the same defaults.
    """
    if n <= 1:
        return 0.0
    return fraction * max_score * math.sqrt(n - 1)


def log_prevalence_weights(counts: Mapping[str, float]) -> dict[str, float]:
    """Sign-preserving log-prevalence normalization to ``[-1, 1]``.

    For each entry returns ``sign(v) × log(1 + |v|) / log(1 + max|v|)``.
    The top entry is pinned at ``±1.0``; long-tail entries decay
    logarithmically rather than linearly. Empty / all-zero inputs are
    returned as a plain dict copy.

    Mirrors the prevalence pattern the author rail already used —
    sharing the user's #1 topic gets weight 1.0, sharing one that
    appears in 5/50 of the user's papers gets ~0.42 (versus ~0.10
    under linear max-normalization). Long-tail interests stay
    visible in scoring instead of being drowned by the dominant
    cluster.
    """
    if not counts:
        return {}
    max_abs = max(abs(v) for v in counts.values())
    if max_abs <= 0:
        return dict(counts)
    max_log = math.log1p(max_abs)
    if max_log <= 0:
        return dict(counts)
    return {
        key: math.copysign(math.log1p(abs(value)) / max_log, value)
        for key, value in counts.items()
    }


def days_since(raw, now: datetime) -> float | None:
    """Whole-day age of an ISO timestamp ``raw`` relative to ``now`` (made
    UTC-aware), clamped to >= 0; ``None`` when missing/unparseable. Uses
    ``datetime.fromisoformat`` (+ trailing-Z handling). The more permissive
    strptime-loop variant in ``application/paper_signal`` accepts a wider set of
    SQLite timestamp formats and is intentionally kept separate."""
    if not raw:
        return None
    text = str(raw).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = f"{text[:-1]}+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    # `core.time.utcnow()` is naive UTC (ALMa's storage contract): read a naive
    # `now` as UTC too, rather than failing on the subtraction.
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    return max(0.0, (now - dt.astimezone(timezone.utc)).total_seconds() / 86400.0)


# -- Citations for a paper's age (ledger 109) ---------------------------------
#
# A raw citation count mostly says how OLD a paper is: a two-year-old paper has
# had two years to be cited. Ranking on it pushed every new paper to the bottom
# of the Citation family and lifted old papers for their age alone. These
# helpers read a count against what a paper of that age typically has, so a new
# paper starts neutral and an old one scores high only for citations well above
# its age.
#
# Expected log1p(citations) at t years since publication:
#     E(t) = CITATION_CURVE_E_INF * (1 - exp(-t / CITATION_CURVE_TAU_YEARS))
# Fitted 2026-11-07 on a 17,820-paper library copy: 3,052 papers of a citable
# type published from 2012 on, each followed year by year through OpenAlex
# `counts_by_year` (no cohort or survivorship effect). E_inf 2.95 (about 18
# citations), tau 1.9 years: 90 % of the plateau by age 4. The paper-level
# spread around the curve is 1.99 log1p units. Against OpenAlex's field- and
# year-normalised fwci the residual ranks papers alike from age 2 on (Spearman
# 0.83-0.95); at ages 0-1 neither says much, which is why young papers are
# shrunk to neutral.
CITATION_CURVE_E_INF = 2.95
CITATION_CURVE_TAU_YEARS = 1.9
CITATION_RESIDUAL_SD = 1.99
#: How sharply the score follows the distance from the curve (logistic slope per SD).
IMPACT_STEEPNESS = 1.0
#: Confidence in a paper's citation count grows as 1 - exp(-t / IMPACT_YOUNG_YEARS);
#: below that the score is pulled toward neutral (0.5).
IMPACT_YOUNG_YEARS = 2.0
_DAYS_PER_YEAR = 365.25


def paper_age_years(year: int | None, publication_date, now: datetime) -> float | None:
    """Years since publication, from the full date when there is one, else mid-year.

    ``None`` when neither gives a year. A year-only paper is taken as published
    on 1 July, so a paper of the current year is between 0 and 0.5 years old.
    Never negative (forthcoming papers count as just published).
    """
    text = str(publication_date or "").strip()
    if len(text) >= 10 and text[:4].isdigit():
        days = days_since(text[:10], now)
        if days is not None:
            return days / _DAYS_PER_YEAR
    if year in (None, "", 0):
        if len(text) >= 4 and text[:4].isdigit():
            year = int(text[:4])
        else:
            return None
    try:
        published = int(year) + 0.5
    except (TypeError, ValueError):
        return None
    now_years = now.year + (now.timetuple().tm_yday - 1) / _DAYS_PER_YEAR
    return max(0.0, now_years - published)


def expected_log_citations(age_years: float) -> float:
    """Expected log1p(citations) of a paper ``age_years`` after publication."""
    t = max(0.0, float(age_years))
    return CITATION_CURVE_E_INF * (1.0 - math.exp(-t / CITATION_CURVE_TAU_YEARS))


def impact_for_age(
    citations: int | float | None,
    age_years: float | None,
    *,
    steepness: float = IMPACT_STEEPNESS,
    young_years: float = IMPACT_YOUNG_YEARS,
) -> float:
    """How far a paper's citations sit above what its age predicts, in [0, 1].

    0.5 = cited as expected for its age. A paper too young to have been cited
    stays near 0.5 whatever its count; an old paper scores high only for
    citations well above the curve, and low for few. Unknown age: read against
    the plateau with full confidence (a paper of unknown age is not assumed new).
    """
    count = max(0.0, float(citations or 0))
    if age_years is None:
        expected, confidence = CITATION_CURVE_E_INF, 1.0
    else:
        t = max(0.0, float(age_years))
        expected = expected_log_citations(t)
        confidence = 1.0 - math.exp(-t / max(1e-9, young_years))
    z = (math.log1p(count) - expected) / CITATION_RESIDUAL_SD
    score = 1.0 / (1.0 + math.exp(-steepness * z))
    return 0.5 + confidence * (score - 0.5)


def rank_churn(
    baseline: Mapping[str, float],
    adjusted: Mapping[str, float],
    *,
    top_n: int,
) -> dict[str, float | int]:
    """How differently two scorings of the SAME pool order it.

    ``baseline`` / ``adjusted`` map one candidate id to its score under each
    scoring; they must cover the same ids. Returns

    * ``mean_rank_displacement`` — mean absolute change in rank position,
    * ``top_overlap`` — fraction of the baseline top-``top_n`` still in the
      adjusted top-``top_n`` (``k = min(top_n, pool)``),
    * ``entered_top`` — how many candidates joined that top-``k``,
    * ``pool`` / ``top_n`` — the sizes those numbers are relative to.

    One implementation for every "what would promoting this head DO" probe,
    so two callers never report differently-defined displacements under one
    label.
    """

    ids = list(baseline)
    if set(ids) != set(adjusted):
        raise ValueError("rank_churn: baseline and adjusted must score the same pool")
    pool = len(ids)
    k = min(int(top_n), pool)
    if pool < 2:
        return {
            "pool": pool,
            "top_n": k,
            "mean_rank_displacement": 0.0,
            "top_overlap": 1.0 if pool else 0.0,
            "entered_top": 0,
        }
    # Ties break on id so two identical scorings always report zero churn.
    base_order = sorted(ids, key=lambda cid: (-baseline[cid], cid))
    adj_order = sorted(ids, key=lambda cid: (-adjusted[cid], cid))
    base_rank = {cid: pos for pos, cid in enumerate(base_order)}
    displacement = sum(abs(base_rank[cid] - pos) for pos, cid in enumerate(adj_order))
    base_top = set(base_order[:k])
    adj_top = set(adj_order[:k])
    return {
        "pool": pool,
        "top_n": k,
        "mean_rank_displacement": round(displacement / pool, 3),
        "top_overlap": round(len(base_top & adj_top) / k, 3),
        "entered_top": len(adj_top - base_top),
    }


# ── Calibration tables ─────────────────────────────────────────────────────
#
# A raw similarity or overlap has no useful absolute scale, so calibrated inputs
# are read as their percentile in THIS install's corpus. The tables are derived
# per library (`application/discovery/calibration.py`) and stored, never written
# into code: a corpus in another field sits somewhere else entirely. This module
# only owns the arithmetic.


def interpolate_calibration(
    raw_score: float, points: tuple[tuple[float, float], ...]
) -> float:
    """Piecewise-linear interpolation through a monotone (x, y) table."""

    if raw_score <= points[0][0]:
        return points[0][1]
    for (x0, y0), (x1, y1) in zip(points, points[1:]):
        if raw_score <= x1:
            if x1 <= x0:
                return y1
            ratio = (raw_score - x0) / (x1 - x0)
            return y0 + ((y1 - y0) * ratio)
    return points[-1][1]


def calibrate_similarity_score(
    raw_score: float, points: tuple[tuple[float, float], ...] | None
) -> float:
    """Map a raw similarity onto [0, 1] through a derived table.

    ``points`` ``None`` means "this install has not been measured yet": the raw
    value is returned clipped, which is the honest uncalibrated reading rather
    than a curve tuned for some other corpus.
    """

    try:
        score = float(raw_score)
    except (TypeError, ValueError):
        return 0.0
    score = max(0.0, min(1.0, score))
    if not points:
        return score
    return float(max(0.0, min(1.0, interpolate_calibration(score, points))))
