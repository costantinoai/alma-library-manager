"""Measurement functions for discovery candidates.

This module MEASURES; it does not rank. :func:`measure_candidate` returns a
breakdown of every atom it can observe about a candidate and no score at all —
every weight that reaches a score lives in
:mod:`alma.application.discovery.ranker`, which is the one owner of importance.
Callers turn a measurement into a score with ``ranker.rank_candidate``.

Nine measured signals:
  1. source_relevance  — retrieval confidence from the channel that found the paper
  2. topic_score       — overlap between paper topics and user preference profile
  3. text_similarity   — semantic (embedding) or lexical (TF-IDF) text match
  4. author_affinity   — overlap between paper authors and preferred authors
  5. journal_affinity  — overlap between paper journal and preferred journals
  6. recency_boost     — preference for recent publications
  7. citation_quality  — citations for the paper's age (`core.scoring_math.impact_for_age`)
  8. feedback_adj      — adjustment from explicit paper preference history
  9. preference_affinity — your verdicts carried to the paper's topics and authors

plus the finer-grained atoms the ranker's families are actually built from
(the three semantic similarity views, the three lexical views, citation-fabric
coupling / co-citation strengths).

All functions are stateless — they take a DB connection and settings dict
rather than depending on class state.
"""

from __future__ import annotations

import logging
import re
import sqlite3
from typing import Any

from alma.application.author_signal import build_discovery_author_affinity
from alma.application.signal_projection import (
    ProjectedPaperSignals,
    cached_projected_paper_signals,
    compute_paper_signal_map,
    project_verdicts,
)
from alma.core import topics
from alma.core.author_names import parse_author_names
from alma.core.keywords import parse_keywords
from alma.core.scoring_math import (
    clamp as _clamp,
)
from alma.core.scoring_math import (
    impact_for_age,
    log_prevalence_weights,
    paper_age_years,
    seed_support_strength,
)
from alma.core.sql_helpers import (
    IN_ID_LIST,
    id_list,
    preference_evidence_sql,
    standalone_paper_sql,
)
from alma.core.time import utcnow
from alma.core.utils import candidate_paper_id
from alma.discovery import similarity as sim_module
from alma.discovery.defaults import DISCOVERY_SETTINGS_DEFAULTS
from alma.services.feedback_substrate import get_preference_affinity_signal

logger = logging.getLogger(__name__)

# Feedback family: the structured projection's clamp, and how the two estimates
# of "resembles what you rated up" are averaged (embedding view vs entity view).
_PROJECTED_FEEDBACK_CAP = 0.6
_FEEDBACK_SEMANTIC_SHARE = 0.6


# Sentinel for `measure_candidate(topic_provider=...)`: distinguishes "caller
# did not pass a provider → resolve lazily" from "caller explicitly passed
# None → no provider available". Lets the hot loop hoist the subprocess-backed
# `get_active_provider` out of the per-candidate path.
_PROVIDER_UNSET = object()

def author_affinity_keys(name: str) -> set[str]:
    """Return robust match keys for author affinity matching."""
    tokens = [t for t in re.split(r"[^a-z0-9]+", (name or "").lower()) if t]
    if not tokens:
        return set()
    first = tokens[0]
    last = tokens[-1]
    keys = {" ".join(tokens)}
    if first and last:
        keys.add(f"{last}|{first[0]}")
    return keys


def _pub_text(pub: dict) -> str:
    """Build a richer similarity document for embedding / lexical scoring."""
    return sim_module.build_similarity_text(pub)


# ---------------------------------------------------------------------------
# Embedding centroid helper
# ---------------------------------------------------------------------------

def compute_centroid_from_ids(
    conn: sqlite3.Connection,
    paper_ids: list[str],
    weights: dict[str, float] | None = None,
) -> Any | None:
    """Average the cached embeddings of ``paper_ids``.

    Only rows produced by the currently-active embedding model are averaged;
    vectors from older models are ignored so the result always has the active
    model's dimensionality.

    Parameters
    ----------
    conn : sqlite3.Connection
        The database to read.
    paper_ids : list of str
        The papers whose vectors are averaged.
    weights : dict of str to float, optional
        A weight per paper id; each vector counts in proportion to it. Without
        it every vector counts once.

    Returns
    -------
    numpy.ndarray or None
        The (weighted) mean vector, or None when no paper has a vector.
    """
    if not paper_ids:
        return None
    import numpy as np

    active_model = sim_module.get_active_embedding_model(conn)
    rows = conn.execute(
        f"""
        SELECT pe.paper_id, pe.embedding
        FROM publication_embeddings pe
        JOIN papers p ON p.id = pe.paper_id
        WHERE pe.model = ?
          AND pe.paper_id {IN_ID_LIST}
          AND {standalone_paper_sql('p')}
        """,
        [active_model, id_list(paper_ids)],
    ).fetchall()
    if not rows:
        return None
    from alma.core.vector_blob import decode_vectors_uniform

    matrix, kept = decode_vectors_uniform(r["embedding"] for r in rows)
    if matrix.size == 0:
        return None
    if weights is None:
        return np.mean(matrix, axis=0)
    # A vector dropped while decoding drops its weight with it.
    row_weights = [weights[str(r["paper_id"])] for r, keep in zip(rows, kept) if keep]
    return np.average(matrix, axis=0, weights=row_weights)


# ---------------------------------------------------------------------------
# Preference profile
# ---------------------------------------------------------------------------

def load_settings(conn: sqlite3.Connection) -> dict[str, str]:
    """Read discovery settings from DB, merged with defaults."""
    kv: dict[str, str] = dict(DISCOVERY_SETTINGS_DEFAULTS)
    try:
        rows = conn.execute("SELECT key, value FROM discovery_settings").fetchall()
        for r in rows:
            kv[r["key"] if isinstance(r, sqlite3.Row) else r[0]] = (
                r["value"] if isinstance(r, sqlite3.Row) else r[1]
            )
    except sqlite3.OperationalError:
        pass
    return kv


#: Years over which the recency reading falls from 1 to 0. The Recency weight
#: (`weights.recency_boost`) was measured at this window (ledger 109); a
#: constant since the settings audit of 2026-12-13.
RECENCY_WINDOW_YEARS = 10

TITLE_FALLBACK_TOPIC_SCORE = 0.3
"""Weight given to a word plucked out of a title when nothing better exists."""

TITLE_FALLBACK_MIN_WORD_LENGTH = 4
"""Shorter tokens are function words; embedding them buys noise."""

_TOPIC_TOKEN_STRIP = ".,;:!?()[]{}\"'"


def resolve_candidate_topics(
    candidate: dict,
    conn: sqlite3.Connection | None = None,
) -> list[dict]:
    """THE topic terms a candidate will be SCORED on, in priority order.

    One owner, two callers, and that is the whole point. The scorer resolves
    topics through three fallbacks — the candidate's own list, the stored
    `publication_topics` rows, then tokens off the title/abstract — while the
    refresh separately pre-warms the topic-embedding cache so the semantic
    overlap does not pay one SPECTER2 forward per term.

    Those two pieces of code used to derive the term list independently, and
    they disagreed: the warm-up read only `candidate["topics"]`, so a candidate
    with no curated topics fell through to ~80 title tokens that had never been
    warmed, and `compute_topic_overlap` embedded each of them ONE AT A TIME.
    Measured 2026-07-27: ~2.6 s per candidate, ~480 s to score a 185-candidate
    deck. Task 19 F1 had already fixed this once for the curated-topic path; the
    fallback path silently reintroduced it because the knowledge lived in two
    places.

    So the resolution lives here and both callers ask for it. A future fallback
    can only be added in one place, and the warm-up gets it for free.

    Args:
        candidate: The merged candidate dict.
        conn: Open connection, when the stored-topics lookup should be tried.
            Omit it in the warm-up pass, which works from candidate dicts only.

    Returns:
        ``[{"term": str, "score": float}, ...]``, possibly empty.
    """
    topics: list[dict] = list(candidate.get("topics") or [])
    if topics:
        return topics

    paper_id = candidate_paper_id(candidate)
    if conn is not None and paper_id:
        try:
            rows = conn.execute(
                "SELECT term, score FROM publication_topics WHERE paper_id = ?",
                (paper_id,),
            ).fetchall()
            topics = [{"term": r["term"], "score": r["score"]} for r in rows]
        except sqlite3.OperationalError:
            topics = []
    if topics:
        return topics

    words = _pub_text(candidate).lower().split()
    return [
        {"term": token, "score": TITLE_FALLBACK_TOPIC_SCORE}
        for token in (w.strip(_TOPIC_TOKEN_STRIP) for w in words)
        if len(token) >= TITLE_FALLBACK_MIN_WORD_LENGTH
    ]


def compute_preference_profile(
    conn: sqlite3.Connection,
    positive_pubs: list[dict],
    negative_pubs: list[dict],
    settings: dict[str, str] | None = None,
    *,
    scope_paper_ids: set[str] | None = None,
    verdicts: dict[str, float] | None = None,
) -> dict:
    """Compute a user preference profile from rated publications.

    Aggregates signals from:
    - Rated/liked publications (topics, authors, journals)
    - Collection items (topic overlap with weight 0.5)
    - User-applied tags (treated as high-weight topic signals)
    - Past explicit paper preference

    Returns a dict with topic_weights, author_affinity, journal_affinity,
    feedback positive / negative semantic centroids, and the projected
    paper-feedback graph from `signal_projection`.

    ``scope_paper_ids`` restricts the aggregate signals to a specific set of
    papers (a collection-typed lens passes its collection's paper ids). When
    set, the collection-topic and tag signals only count papers in that set,
    and the followed-author background prior — an explicit Library-expansion
    signal — is skipped, so a collection lens is not contaminated by topics
    and authors from the rest of the Library. ``None`` (the default) keeps the
    Library-wide behaviour used by the ``library_global`` lens.

    ``verdicts`` makes the profile learn ONLY from the given papers (a
    Discovery branch, D26): author affinity accumulates over the positive and
    negative papers by the same rule as topics and venues, instead of reading
    the Library-wide author signal, and the feedback centroid and the projected
    feedback are built from these verdicts alone (an empty map learns from no
    verdict). ``None`` (the default) reads every verdict in the database.
    """
    if settings is None:
        settings = load_settings(conn)

    topic_weights: dict[str, float] = {}
    journal_affinity: dict[str, float] = {}
    # Only filled for a profile scoped to its own verdicts (see ``verdicts``).
    author_counts: dict[str, float] = {}

    def _accumulate(pubs: list[dict], sign: float) -> None:
        # Each document counts by its weight (a skipped paper less than a disliked one).
        for pub in pubs:
            weight = sign * sim_module.document_weight(pub)
            paper_id = pub.get("id", "")
            if paper_id:
                try:
                    topic_rows = conn.execute(
                        "SELECT pt.term, pt.score, t.canonical_name "
                        "FROM publication_topics pt "
                        "LEFT JOIN topics t ON pt.topic_id = t.topic_id "
                        "WHERE pt.paper_id = ?",
                        (paper_id,),
                    ).fetchall()
                    for tr in topic_rows:
                        term = (tr["canonical_name"] or tr["term"] or "").strip().lower()
                        if term:
                            # 44.1: only the magic 0.5 → the shared default. NO
                            # topic_relevance() here — its 0.1 floor/clamp is a
                            # signal change gated on an A/B (task 10).
                            topic_weights[term] = topic_weights.get(term, 0) + weight * (tr["score"] or topics.DEFAULT_TOPIC_SCORE)
                except sqlite3.OperationalError:
                    logger.warning("publication_topics table not available for preference profile")

            journal = (pub.get("journal") or "").strip().lower()
            if journal:
                journal_affinity[journal] = journal_affinity.get(journal, 0) + weight
            if verdicts is not None:
                # Every match key of every author, so a lookup by any of them hits.
                for name in parse_author_names(pub.get("authors") or ""):
                    for key in author_affinity_keys(name):
                        author_counts[key] = author_counts.get(key, 0.0) + weight

    _accumulate(positive_pubs, 1.0)
    _accumulate(negative_pubs, -1.0)

    # -- Collection signals --
    try:
        collection_topic_rows = conn.execute(
            f"""SELECT ci.paper_id, pt.term, pt.score, t.canonical_name
               FROM collection_items ci
               JOIN papers p ON p.id = ci.paper_id
               JOIN publication_topics pt ON pt.paper_id = ci.paper_id
               LEFT JOIN topics t ON pt.topic_id = t.topic_id
               WHERE p.status = 'library'
                 AND {standalone_paper_sql('p')}"""
        ).fetchall()
        for cr in collection_topic_rows:
            c_paper_id = (cr["paper_id"] or "").strip() if isinstance(cr, sqlite3.Row) else ""
            if not c_paper_id:
                continue
            if scope_paper_ids is not None and c_paper_id not in scope_paper_ids:
                # Collection-scoped lens: ignore papers from other collections.
                continue
            term = (cr["canonical_name"] or cr["term"] or "").strip().lower()
            if term:
                # 44.1: shared default only (no floor/clamp — see above).
                topic_weights[term] = topic_weights.get(term, 0) + 0.5 * (
                    cr["score"] or topics.DEFAULT_TOPIC_SCORE
                )
    except sqlite3.OperationalError:
        logger.debug("collection topic signals unavailable")

    # -- Tag signals --
    try:
        tag_rows = conn.execute(
            f"""
            SELECT pt.paper_id, t.name
            FROM publication_tags pt
            JOIN tags t ON pt.tag_id = t.id
            JOIN papers p ON p.id = pt.paper_id
            WHERE {standalone_paper_sql('p')}
            """
        ).fetchall()
        for tr in tag_rows:
            if scope_paper_ids is not None:
                tagged_id = (tr["paper_id"] or "").strip() if isinstance(tr, sqlite3.Row) else ""
                if tagged_id not in scope_paper_ids:
                    # Collection-scoped lens: only tags on in-collection papers.
                    continue
            tag_name = (tr["name"] or "").strip().lower()
            if tag_name:
                topic_weights[tag_name] = topic_weights.get(tag_name, 0) + 2.0
    except sqlite3.OperationalError:
        logger.debug("tags/publication_tags tables not available")

    # -- Followed-author background corpus priors --
    # Followed authors contribute a weak, non-library prior. This expands
    # ranking context without conflating the curated Library with the full
    # monitored corpus. A collection-scoped lens deliberately skips it: the
    # whole point of the collection scope is to keep the taste narrow, and a
    # Library-wide monitored-corpus prior would reintroduce off-collection
    # topics (exactly the contamination the scope is meant to remove).
    try:
        # A collection-scoped lens skips this Library-wide prior entirely.
        if scope_paper_ids is None:
            # Note: the join condition is `lower(...)` only, NOT `lower(trim(...))`.
            # The redundant `trim()` defeats the expression index
            # `idx_publication_authors_openalex_norm` and turned this query into a
            # 12s+ table scan on every Discovery / Find&add request.
            bg_topic_rows = conn.execute(
                f"""
                SELECT COALESCE(t.canonical_name, pt.term, '') AS term, COUNT(DISTINCT pt.paper_id) AS papers
                FROM papers p
                JOIN publication_topics pt ON pt.paper_id = p.id
                JOIN publication_authors pa ON pa.paper_id = p.id
                JOIN authors a ON lower(a.openalex_id) = lower(pa.openalex_id)
                JOIN followed_authors fa ON fa.author_id = a.id
                LEFT JOIN topics t ON t.topic_id = pt.topic_id
                WHERE p.status <> 'library'
                  AND {preference_evidence_sql('p')}
                  AND {standalone_paper_sql('p')}
                  AND COALESCE(TRIM(pt.term), '') <> ''
                GROUP BY COALESCE(t.canonical_name, pt.term, '')
                ORDER BY papers DESC, term ASC
                LIMIT 24
                """
            ).fetchall()
            max_bg_topic = max((int(row["papers"] or 0) for row in bg_topic_rows), default=0)
            for row in bg_topic_rows:
                term = str(row["term"] or "").strip().lower()
                papers = int(row["papers"] or 0)
                if term and max_bg_topic > 0:
                    topic_weights[term] = topic_weights.get(term, 0.0) + (0.22 * (papers / max_bg_topic))
    except sqlite3.OperationalError:
        logger.debug("followed-author background topic priors unavailable")

    try:
        bg_venue_rows = conn.execute(
            f"""
            SELECT p.journal, COUNT(DISTINCT p.id) AS papers
            FROM papers p
            JOIN publication_authors pa ON pa.paper_id = p.id
            JOIN authors a ON lower(a.openalex_id) = lower(pa.openalex_id)
            JOIN followed_authors fa ON fa.author_id = a.id
            WHERE p.status <> 'library'
              AND {preference_evidence_sql('p')}
              AND {standalone_paper_sql('p')}
              AND COALESCE(TRIM(p.journal), '') <> ''
            GROUP BY lower(trim(p.journal)), p.journal
            ORDER BY papers DESC, p.journal ASC
            LIMIT 16
            """
        ).fetchall()
        max_bg_venue = max((int(row["papers"] or 0) for row in bg_venue_rows), default=0)
        for row in bg_venue_rows:
            journal = str(row["journal"] or "").strip().lower()
            papers = int(row["papers"] or 0)
            if journal and max_bg_venue > 0:
                journal_affinity[journal] = journal_affinity.get(journal, 0.0) + (0.18 * (papers / max_bg_venue))
    except sqlite3.OperationalError:
        logger.debug("followed-author background venue priors unavailable")

    # -- Normalize accumulated weights to [0, 1] --
    # All three preference dictionaries (topic, author, journal) now go
    # through log-prevalence: log(1 + count) / max_log. The original
    # rationale for keeping authors on linear max-normalization
    # ("identity match, not prevalence") falls apart on heavily skewed
    # libraries — when one author appears on >50% of saved papers, the
    # linear scheme floors every other author at <0.1 and the
    # dominant author crowds out the long tail. Long-tail co-authors
    # still register as "this is someone you've worked with"; they
    # just compete with the dominant author on log-curve terms instead
    # of being drowned by the linear max.
    topic_weights = log_prevalence_weights(topic_weights)
    journal_affinity = log_prevalence_weights(journal_affinity)

    # Author affinity is the canonical author signal (one definition, shared
    # with the Authors page, suggestions, and rankings — see
    # `alma.application.author_signal`). We take its STABLE preference
    # (library + rating + embedding similarity + neighborhood); the volatile
    # interaction component keeps flowing through `_projected_feedback_adjustment`
    # / `_dismissal_cluster_penalty` below, so the two never double-count the
    # same feedback. This replaces the old name-prevalence count and gives the
    # ranker embedding-similarity-aware author affinity for free.
    # A profile scoped to its own verdicts reads its authors from its own papers;
    # the canonical author signal is built from the whole Library and every rating.
    author_affinity = (
        build_discovery_author_affinity(conn)
        if verdicts is None
        else log_prevalence_weights(author_counts)
    )
    followed_author_ids: set[str] = set()
    followed_author_names: set[str] = set()
    for row in conn.execute(
        """
        SELECT a.openalex_id, a.name
        FROM followed_authors fa
        JOIN authors a ON a.id = fa.author_id
        """
    ).fetchall():
        author_id = str(row["openalex_id"] or "").strip().lower()
        author_name = " ".join(str(row["name"] or "").lower().split())
        if author_id:
            followed_author_ids.add(author_id)
        if author_name:
            followed_author_names.add(author_name)

    # -- Feedback centroid from the papers you rated up --
    # Structured per-author / per-topic / per-venue / per-keyword / per-tag
    # signal flows through `load_projected_paper_signals` instead — the
    # `_incorporate_feedback` now produces only the positive embedding
    # centroid. Explicit negative preference stays in the structured
    # projection; visibility-only dismissals never enter either path.
    if verdicts is None:
        feedback_pos_centroid, feedback_neg_centroid = _incorporate_feedback(
            conn, compute_paper_signal_map(conn)
        )
        projected_feedback = cached_projected_paper_signals(conn)
    else:
        feedback_pos_centroid, feedback_neg_centroid = _incorporate_feedback(conn, verdicts)
        projected_feedback = project_verdicts(conn, verdicts)

    return {
        "topic_weights": topic_weights,
        "author_affinity": author_affinity,
        "followed_author_ids": followed_author_ids,
        "followed_author_names": followed_author_names,
        "journal_affinity": journal_affinity,
        "feedback_positive_centroid": feedback_pos_centroid,
        "feedback_negative_centroid": feedback_neg_centroid,
        "projected_feedback": projected_feedback,
    }


def _normalize_weights(weights: dict[str, float]) -> dict[str, float]:
    """Scale weight dict so the maximum absolute value is 1.0.

    Preserves relative rankings and sign (for negative weights from
    dismissed papers). Returns empty dict unchanged.
    """
    if not weights:
        return weights
    max_abs = max(abs(v) for v in weights.values())
    if max_abs <= 0:
        return weights
    return {k: v / max_abs for k, v in weights.items()}




def _incorporate_feedback(
    conn: sqlite3.Connection, verdicts: dict[str, float]
) -> tuple[Any, Any]:
    """Build the positive semantic centroid from the papers you rated up.

    The papers are those of ``verdicts`` whose verdict is positive: every
    standalone paper's (:func:`compute_paper_signal_map`, the one resolver),
    wherever it was given, or a Discovery branch's own. A Like from the
    Library or the Feed counts as much as one from Discovery. Each vector is weighted by its verdict, so a 5-star paper
    (1.0) weighs twice a 4-star one (0.5). A paper you removed carries a
    negative verdict (D3), so it is not here. The centroid feeds
    `measure_candidate`'s `feedback_adj` via cosine similarity.

    Explicit negative preference flows through the structured projection
    (`load_projected_paper_signals`) and the negative taste documents; a
    visibility-only dismiss must never become a global negative centroid, so
    the second value is always None.

    Parameters
    ----------
    conn : sqlite3.Connection
        The database to read.
    verdicts : dict of str to float
        Paper id to its current verdict.

    Returns
    -------
    tuple
        The positive centroid (None without a positive verdict that has a
        vector) and None.
    """
    positive = {paper_id: value for paper_id, value in verdicts.items() if value > 0.0}
    pos_centroid = None
    if positive:
        try:
            pos_centroid = compute_centroid_from_ids(conn, list(positive), weights=positive)
        except Exception as exc:
            logger.warning("Failed to compute positive feedback centroid: %s", exc)
    return pos_centroid, None


# ---------------------------------------------------------------------------
# Candidate measurement
# ---------------------------------------------------------------------------

def _has_rows(examples) -> bool:
    """Whether an exemplar collection (a list or an array) holds at least one row."""
    return examples is not None and len(examples) > 0


def measure_candidate(
    candidate: dict,
    preference_profile: dict,
    positive_centroid,
    negative_centroid,
    positive_texts: list[str] | None,
    negative_texts: list[str] | None,
    conn: sqlite3.Connection,
    settings: dict[str, str] | None = None,
    *,
    candidate_text: str | None = None,
    candidate_embedding=None,
    lexical_profile=None,
    positive_example_embeddings=None,
    negative_example_embeddings=None,
    precomputed_lexical_details: dict[str, float] | None = None,
    user_topic_embeddings: dict[str, Any] | None = None,
    preloaded_preference_profile: dict[str, Any] | None = None,
    topic_provider: Any = _PROVIDER_UNSET,
    citation_fabric: dict[str, Any] | None = None,
    calibration: Any = None,
) -> dict[str, Any]:
    """Measure every observable signal for a candidate paper.

    Deliberately returns NO score. Ranking is
    :func:`alma.application.discovery.ranker.rank_candidate`'s job, and keeping
    the two apart is what stops a second, competing formula from growing here:
    a caller that wants a number has to go through the ranker to get one.

    ``topic_provider`` lets a hot-loop caller (the lens-refresh scoring
    loop) pass the embedding provider it already resolved once, so we
    don't re-run ``get_active_provider`` (a subprocess env-probe) per
    candidate. Defaults to the sentinel ``_PROVIDER_UNSET`` → resolve
    lazily, preserving the legacy behaviour for ad-hoc / test callers.

    Returns:
        The breakdown dict: nine ``{"value": …}`` signal entries plus the
        raw atoms and provenance the ranker and the UI read.
    """
    if settings is None:
        settings = load_settings(conn)

    # Resolve the provider once for this call (or reuse the hoisted one).
    if topic_provider is _PROVIDER_UNSET:
        try:
            from alma.ai.providers import get_active_provider
            _scoring_provider = get_active_provider(conn)
        except Exception:
            _scoring_provider = None
    else:
        _scoring_provider = topic_provider

    now = utcnow()
    current_year = now.year
    recency_window = RECENCY_WINDOW_YEARS

    # -- 1. Source relevance --
    source_relevance = float(candidate.get("source_relevance", candidate.get("score", 0.5)))
    # Normalize to [0, 1]
    if source_relevance > 1.0:
        source_relevance = min(1.0, source_relevance / 100.0)

    # The install's derived calibration (corpus percentiles). `None` ⇒ the
    # uncalibrated fallback, which reads raw and says so in the explanation.
    from alma.application.discovery.calibration import UNCALIBRATED

    _calibration = calibration if calibration is not None else UNCALIBRATED

    # -- 2. Topic score --
    paper_topics = resolve_candidate_topics(candidate, conn)

    topic_score = (
        sim_module.compute_topic_overlap(
            preference_profile.get("topic_weights", {}), paper_topics,
            conn=conn,
            user_topic_embeddings=user_topic_embeddings,
            provider=_scoring_provider,
        )
        if paper_topics
        else 0.0
    )
    topic_score = (topic_score + 1.0) / 2.0  # Normalize [-1,1] → [0,1]

    topic_match_mode = "none"
    if paper_topics:
        try:
            topic_match_mode = "semantic" if _scoring_provider is not None else "keyword"
        except Exception as exc:
            # Loud-on-degrade: a failed provider lookup silently dropped
            # the user from semantic to keyword matching. The score
            # downgrade is invisible without this log; users wondering
            # why their semantic discovery quality dropped can find the
            # cause in the backend logs instead of guessing.
            logger.warning(
                "Topic-match provider lookup failed; falling back to keyword-only mode: %s",
                exc,
            )
            topic_match_mode = "keyword"

    # -- 3. Text similarity --
    text_similarity = 0.0
    text_similarity_mode = "none"
    semantic_similarity_raw = 0.0
    lexical_similarity_raw = 0.0
    candidate_text = str(candidate_text or "").strip() or sim_module.build_similarity_text(
        candidate,
        conn=conn,
        paper_topics=paper_topics,
    )
    if candidate_text.strip():
        try:
            semantic_details = sim_module.compute_semantic_similarity_details(
                candidate_embedding=candidate_embedding,
                positive_centroid=positive_centroid,
                negative_centroid=negative_centroid,
                positive_examples=positive_example_embeddings,
                negative_examples=negative_example_embeddings,
            )
            semantic_similarity_raw = float(semantic_details.get("raw_score") or 0.0)
        except Exception as exc:
            # Score 0.0 here means "couldn't compute", not "actually
            # zero similarity" — log at warning so the operator sees
            # when the embedding stack is silently producing neutral
            # scores for every paper.
            logger.warning(
                "Semantic similarity computation failed for candidate (paper_id=%s): %s",
                candidate.get("id") if isinstance(candidate, dict) else None,
                exc,
            )
            semantic_similarity_raw = 0.0
            semantic_details = {
                "positive_centroid_raw": 0.0,
                "positive_exemplar_raw": 0.0,
                "negative_centroid_raw": 0.0,
                "negative_exemplar_raw": 0.0,
                "candidate_embedding_ready": False,
            }
    else:
        semantic_details = {
            "positive_centroid_raw": 0.0,
            "positive_exemplar_raw": 0.0,
            "negative_centroid_raw": 0.0,
            "negative_exemplar_raw": 0.0,
            "candidate_embedding_ready": False,
        }

    semantic_similarity = (
        _calibration.read("semantic_similarity_raw", semantic_similarity_raw)
        if semantic_similarity_raw > 0.0
        else 0.0
    )

    # Lexical similarity is measured only against a fitted profile (positive
    # texts); text alone measures nothing.
    lexical_measured = False
    if precomputed_lexical_details is not None:
        # Use batch-precomputed results (avoids per-candidate transform overhead)
        lexical_details = precomputed_lexical_details
        lexical_similarity_raw = float(lexical_details.get("raw_score") or 0.0)
        lexical_measured = True
    elif candidate_text.strip() and positive_texts:
        try:
            lexical_details = sim_module.compute_lexical_similarity_details(
                candidate_text,
                positive_texts,
                negative_texts=negative_texts,
                profile=lexical_profile,
            )
            lexical_similarity_raw = float(lexical_details.get("raw_score") or 0.0)
            lexical_measured = True
        except Exception as exc:
            logger.debug("Lexical similarity failed: %s", exc)
            lexical_similarity_raw = 0.0
            lexical_details = {
                "word_raw": 0.0,
                "char_raw": 0.0,
                "term_raw": 0.0,
                "negative_penalty": 0.0,
            }
    else:
        lexical_details = {
            "word_raw": 0.0,
            "char_raw": 0.0,
            "term_raw": 0.0,
            "negative_penalty": 0.0,
        }
    lexical_similarity = (
        _calibration.read("lexical_similarity_raw", lexical_similarity_raw)
        if lexical_similarity_raw > 0.0
        else 0.0
    )

    semantic_blend_weight = 1.0 if semantic_similarity > 0.0 else 0.0
    lexical_blend_weight = 1.0 if lexical_similarity > 0.0 else 0.0
    if semantic_similarity > 0.0 and lexical_similarity > 0.0:
        semantic_blend_weight = 0.68
        lexical_blend_weight = 0.32
        semantic_support = float(semantic_details.get("positive_support_raw") or 0.0)
        lexical_term_support = float(lexical_details.get("term_raw") or 0.0)
        lexical_word_support = float(lexical_details.get("word_raw") or 0.0)
        if semantic_support >= 0.24:
            semantic_blend_weight += 0.08
        elif semantic_support <= 0.10:
            semantic_blend_weight -= 0.06
        if lexical_term_support >= 0.18 or lexical_word_support >= 0.16:
            semantic_blend_weight -= 0.08
        semantic_blend_weight = _clamp(semantic_blend_weight, 0.56, 0.80)
        lexical_blend_weight = 1.0 - semantic_blend_weight
        text_similarity = _clamp(
            (semantic_similarity * semantic_blend_weight) + (lexical_similarity * lexical_blend_weight),
            0.0,
            1.0,
        )
        text_similarity_mode = "hybrid"
    elif semantic_similarity > 0.0:
        text_similarity = semantic_similarity
        text_similarity_mode = "semantic"
    elif lexical_similarity > 0.0:
        text_similarity = lexical_similarity
        text_similarity_mode = "lexical"

    # -- 4. Author affinity --
    author_score = 0.0
    author_affinity_values: list[float] = []
    authors_str = (candidate.get("authors") or "").strip()
    affinity = preference_profile.get("author_affinity", {})
    if authors_str:
        parts = parse_author_names(authors_str)
        for name in parts:
            value = 0.0
            for key in author_affinity_keys(name):
                if key in affinity:
                    value = float(affinity[key])
                    break
            author_affinity_values.append(value)
            author_score += value
        if parts:
            author_score = min(1.0, max(0.0, author_score / max(len(parts), 1)))
    candidate_author_ids = set(_candidate_author_ids(candidate))
    candidate_author_names = {
        " ".join(name.lower().split()) for name in parse_author_names(authors_str)
    }
    followed_author_match = bool(
        candidate_author_ids & set(preference_profile.get("followed_author_ids") or ())
        or candidate_author_names
        & set(preference_profile.get("followed_author_names") or ())
    )

    # -- 5. Journal affinity --
    journal = (candidate.get("journal") or "").strip().lower()
    j_affinity = preference_profile.get("journal_affinity", {})
    journal_score = min(1.0, max(0.0, j_affinity.get(journal, 0))) if journal else 0.0

    # -- 6. Recency boost --
    # Resolve the candidate's year. External-lane candidates often
    # arrive with `year=None` because the merge step drops the int but
    # keeps the ISO `publication_date` — fall back to the date string
    # so corpus rehydration (which fills publication_date but not year
    # on every code path) still drives recency.
    year_value: int | None = None
    raw_year = candidate.get("year")
    if raw_year not in (None, "", 0):
        try:
            year_value = int(raw_year)
        except (TypeError, ValueError):
            year_value = None
    if year_value is None:
        pub_date = str(candidate.get("publication_date") or "").strip()
        if len(pub_date) >= 4 and pub_date[:4].isdigit():
            year_value = int(pub_date[:4])
    if year_value:
        try:
            # Clamp to [0, 1]. A future-dated paper (year_value >
            # current_year, common when OpenAlex back-fills a
            # forthcoming paper with next year's `publication_year`)
            # must not produce recency > 1.0 — that would let a single
            # signal silently overshoot its weight bucket and bias the
            # the family ranker.
            recency = 1.0 - ((current_year - year_value) / max(1, recency_window))
            recency = min(1.0, max(0.0, recency))
        except (TypeError, ValueError):
            recency = 0.0
    else:
        recency = 0.0

    # -- 7. Citation quality --
    cited_by_count = candidate.get("cited_by_count", 0) or 0
    try:
        cited_by_count = int(cited_by_count)
    except (TypeError, ValueError):
        cited_by_count = 0
    # T5: influential citation count (when S2 supplies it) carries 2×
    # weight — a 500-citation textbook no longer out-ranks a 30-
    # influential-citation method paper that actually moved the field.
    influential_raw = candidate.get("influential_citation_count", 0) or 0
    try:
        influential_count = int(influential_raw)
    except (TypeError, ValueError):
        influential_count = 0
    effective_citations = max(cited_by_count, 2 * influential_count)
    # Read against the paper's age (ledger 109): 0.5 = cited as expected for
    # its age, so a new paper is neutral, not last, and an old one scores high
    # only for citations well above what its age predicts.
    citation_quality = impact_for_age(
        effective_citations,
        paper_age_years(year_value, candidate.get("publication_date"), now),
    )

    # -- 8. Feedback adjustment --
    # Two complementary inputs:
    #   1. Semantic centroid similarity — cosine of the candidate's
    #      embedding against the average liked paper centroid. Explicit
    #      negative preference comes from the structured projection below.
    #      Captures full-document meaning that structured
    #      tags cannot.
    #   2. Structured projected signal (`signal_projection`) — per
    #      author / topic / venue / keyword / tag / semantic-neighbour /
    #      citation-neighbour signals from `feedback_events`,
    #      `papers.rating`, and `recommendations.user_action`.
    # Both contribute additively, then clamp to [-1, 1].
    feedback_adj = 0.0
    fb_pos_centroid = preference_profile.get("feedback_positive_centroid")
    fb_neg_centroid = preference_profile.get("feedback_negative_centroid")
    projected_axes = _projected_feedback_axes(
        candidate,
        paper_topics,
        authors_str,
        preference_profile.get("projected_feedback"),
    )
    projected_adj = _clamp(
        (0.65 * projected_axes["paper"])
        + (0.55 * projected_axes["semantic_neighbor"])
        + (0.45 * projected_axes["citation_neighbor"])
        + (0.35 * projected_axes["venue"])
        + (0.45 * projected_axes["topic"])
        + (0.30 * projected_axes["keyword"])
        + (0.30 * projected_axes["tag"])
        + (0.40 * projected_axes["author"])
        + (0.30 * projected_axes["author_name"]),
        -_PROJECTED_FEEDBACK_CAP,
        _PROJECTED_FEEDBACK_CAP,
    )

    # The two inputs estimate the SAME latent quantity — "resembles what you
    # rated up" — one from the full-document embedding, one from structured
    # entities. They were summed and clamped, so two confident positives
    # saturated at 1.0 (77% of a measured deck sat at the ceiling, and the
    # family with a 0.10 weight moved the ranking by 0.30 points). A bounded
    # weighted mean keeps both voices, never exceeds either's range, and
    # reserves 1.0 for a paper both estimates are certain about.
    semantic_signed = 0.0
    semantic_available = fb_pos_centroid is not None and candidate_embedding is not None
    if semantic_available:
        try:
            semantic_signed = sim_module.feedback_semantic_signal(
                candidate_embedding, fb_pos_centroid, fb_neg_centroid,
                points=_calibration.table("semantic_similarity_centroid_raw"),
            )
        except Exception as exc:
            logger.debug("Semantic feedback centroid failed: %s", exc)
            semantic_available = False
    projected_signed = projected_adj / _PROJECTED_FEEDBACK_CAP  # → [-1, 1]
    if semantic_available:
        feedback_adj = (
            _FEEDBACK_SEMANTIC_SHARE * semantic_signed
            + (1.0 - _FEEDBACK_SEMANTIC_SHARE) * projected_signed
        )
    else:
        feedback_adj = projected_signed
    feedback_adj = max(-1.0, min(1.0, feedback_adj))
    feedback_adj_norm = (feedback_adj + 1.0) / 2.0  # Shift to [0, 1]

    # -- 9. Preference affinity --
    pref_affinity_raw = 0.0
    try:
        # The scoring loop passes its preload, so no candidate reads the
        # database here; a caller outside the loop omits it and the maps are
        # read for this one call.
        pref_affinity_raw = get_preference_affinity_signal(
            conn, candidate, preloaded=preloaded_preference_profile,
        )
    except Exception as exc:
        logger.debug("Preference affinity signal failed: %s", exc)
    pref_affinity = (pref_affinity_raw + 1.0) / 2.0  # Shift [-1,1] → [0,1]

    # -- Citation-fabric channels (task 47 §7): local-only coupling + co-citation
    # strength vs the loved/saved set, precomputed in the orchestrator. Missing
    # (cold start / no local paper) → 0, so the channel simply doesn't fire. --
    cf = citation_fabric or {}
    coupling_strength = max(0.0, min(1.0, float(cf.get("coupling_strength") or 0.0)))
    cocitation_strength = max(0.0, min(1.0, float(cf.get("cocitation_strength") or 0.0)))

    # -- The nine measured signals. Values only: this function MEASURES, it does
    # not combine. `alma.application.discovery.ranker` owns every weight that
    # reaches a score, so there is exactly one place where importance is
    # decided. --
    values = {
        "source_relevance": source_relevance,
        "topic_score": topic_score,
        "text_similarity": text_similarity,
        "author_affinity": author_score,
        "journal_affinity": journal_score,
        "recency_boost": recency,
        "citation_quality": citation_quality,
        "feedback_adj": feedback_adj_norm,
        "preference_affinity": pref_affinity,
    }

    breakdown: dict[str, Any] = {}
    for signal, raw_value in values.items():
        # Force Python float — semantic similarities arrive as numpy
        # float32 from the cosine path and would otherwise propagate
        # into json.dumps at staging time, blowing up lens refresh
        # with "Object of type float32 is not JSON serializable".
        breakdown[signal] = {"value": round(float(raw_value), 4)}
    breakdown["source_type"] = candidate.get("source_type", "")
    breakdown["source_key"] = candidate.get("source_key", "")
    breakdown["text_similarity_mode"] = text_similarity_mode
    breakdown["semantic_similarity_raw"] = round(float(semantic_similarity_raw or 0.0), 4)
    breakdown["lexical_similarity_raw"] = round(float(lexical_similarity_raw or 0.0), 4)
    breakdown["semantic_similarity_centroid_raw"] = float(semantic_details.get("positive_centroid_raw") or 0.0)
    breakdown["semantic_similarity_exemplar_raw"] = float(semantic_details.get("positive_exemplar_raw") or 0.0)
    breakdown["semantic_similarity_support_raw"] = float(semantic_details.get("positive_support_raw") or 0.0)
    breakdown["semantic_similarity_signal_raw"] = float(semantic_details.get("positive_signal_raw") or 0.0)
    breakdown["semantic_similarity_negative_raw"] = round(
        max(
            float(semantic_details.get("negative_centroid_raw") or 0.0),
            float(semantic_details.get("negative_exemplar_raw") or 0.0),
        ),
        4,
    )
    breakdown["semantic_similarity_negative_signal_raw"] = float(semantic_details.get("negative_signal_raw") or 0.0)
    breakdown["lexical_similarity_word_raw"] = float(lexical_details.get("word_raw") or 0.0)
    breakdown["lexical_similarity_char_raw"] = float(lexical_details.get("char_raw") or 0.0)
    breakdown["lexical_similarity_term_raw"] = float(lexical_details.get("term_raw") or 0.0)
    breakdown["lexical_similarity_negative_penalty"] = float(lexical_details.get("negative_penalty") or 0.0)
    breakdown["text_similarity_semantic_weight"] = round(float(semantic_blend_weight), 3)
    breakdown["text_similarity_lexical_weight"] = round(float(lexical_blend_weight), 3)
    breakdown["candidate_embedding_ready"] = bool(semantic_details.get("candidate_embedding_ready"))
    # Which similarity atoms were measured against real lens evidence: a vector
    # or a text compared with nothing is unknown, not a measured zero.
    vector_ready = breakdown["candidate_embedding_ready"]
    breakdown["semantic_centroid_available"] = vector_ready and positive_centroid is not None
    breakdown["semantic_exemplar_available"] = vector_ready and _has_rows(
        positive_example_embeddings
    )
    breakdown["semantic_negative_available"] = vector_ready and (
        negative_centroid is not None or _has_rows(negative_example_embeddings)
    )
    breakdown["lexical_available"] = lexical_measured
    breakdown["lexical_negative_available"] = lexical_measured and bool(negative_texts)
    breakdown["topic_match_mode"] = topic_match_mode
    breakdown["projected_feedback_raw"] = round(float(projected_adj or 0.0), 4)
    breakdown["projected_feedback_axes_raw"] = {
        key: round(float(value), 6)
        for key, value in projected_axes.items()
    }
    breakdown["author_affinity_atoms"] = {
        "max": round(max(author_affinity_values, default=0.0), 6),
        "mean": round(
            sum(author_affinity_values) / max(1, len(author_affinity_values)), 6
        ),
        "first": round(author_affinity_values[0], 6)
        if author_affinity_values
        else 0.0,
        "last": round(author_affinity_values[-1], 6)
        if author_affinity_values
        else 0.0,
        "followed": 1.0 if followed_author_match else 0.0,
        "evidence_count": len(author_affinity_values),
    }
    # Citation-fabric provenance (task 47 §7): the two [0,1] strengths and —
    # when a channel fired — the raw count + the single best-matching
    # high-signal paper id, so the UI can render an evidence string
    # ("shares N references with <title>", "cited together with <title> in N
    # papers"). Strengths are always emitted; counts/partners only when non-zero.
    breakdown["coupling_strength"] = round(coupling_strength, 4)
    breakdown["cocitation_strength"] = round(cocitation_strength, 4)
    # Seed support only when the fabric could observe it: absent means
    # unavailable, never a zero.
    if "seed_support_count" in cf:
        breakdown["seed_support_count"] = int(cf["seed_support_count"] or 0)
        breakdown["seed_support"] = round(seed_support_strength(breakdown["seed_support_count"]), 6)
    if cf.get("coupling_count"):
        breakdown["coupling_count"] = int(cf.get("coupling_count") or 0)
        if cf.get("coupling_partner_id"):
            breakdown["coupling_partner_id"] = str(cf["coupling_partner_id"])
        if cf.get("coupling_partner_title"):
            breakdown["coupling_partner_title"] = str(cf["coupling_partner_title"])
    if cf.get("cocitation_count"):
        breakdown["cocitation_count"] = int(cf.get("cocitation_count") or 0)
        if cf.get("cocitation_partner_id"):
            breakdown["cocitation_partner_id"] = str(cf["cocitation_partner_id"])
        if cf.get("cocitation_partner_title"):
            breakdown["cocitation_partner_title"] = str(cf["cocitation_partner_title"])

    return breakdown


def _projected_feedback_axes(
    candidate: dict,
    paper_topics: list[dict],
    authors_str: str,
    projected: Any,
) -> dict[str, float]:
    """Return all nine raw projection axes before model weights or clamping."""

    axis_names = (
        "paper",
        "author",
        "author_name",
        "topic",
        "venue",
        "keyword",
        "tag",
        "semantic_neighbor",
        "citation_neighbor",
    )
    if not isinstance(projected, ProjectedPaperSignals):
        return {
            key: 0.0
            for axis in axis_names
            for key in (axis, f"{axis}_evidence_count")
        }

    axes = {
        key: 0.0
        for axis in axis_names
        for key in (axis, f"{axis}_evidence_count")
    }

    def add(axis: str, value: float) -> None:
        axes[axis] += float(value)
        axes[f"{axis}_evidence_count"] += 1.0

    paper_id = candidate_paper_id(candidate).lower()
    if paper_id:
        add("paper", projected.paper.get(paper_id, 0.0))
        add("semantic_neighbor", projected.semantic_neighbor.get(paper_id, 0.0))
        add("citation_neighbor", projected.citation_neighbor.get(paper_id, 0.0))

    journal = str(candidate.get("journal") or "").strip().lower()
    if journal:
        add("venue", projected.venue.get(journal, 0.0))

    for topic in paper_topics or []:
        term = str(topic.get("term") or topic.get("name") or "").strip().lower()
        if not term:
            continue
        try:
            # 44.1: shared default only (no floor/clamp — A/B-gated).
            topic_strength = float(topic.get("score") or topics.DEFAULT_TOPIC_SCORE)
        except (TypeError, ValueError):
            topic_strength = topics.DEFAULT_TOPIC_SCORE
        add(
            "topic",
            _clamp(topic_strength, 0.1, 1.0)
            * float(projected.topic.get(term, 0.0)),
        )

    for keyword in _candidate_keywords(candidate):
        add("keyword", projected.keyword.get(keyword, 0.0))
        add("tag", projected.tag.get(keyword, 0.0))

    for author_id in _candidate_author_ids(candidate):
        add("author", projected.author.get(author_id, 0.0))

    for author_name in parse_author_names(authors_str):
        add(
            "author_name",
            projected.author_name.get(author_name.strip().lower(), 0.0),
        )

    return axes


def _candidate_author_ids(candidate: dict) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for authorship in candidate.get("authorships") or []:
        if not isinstance(authorship, dict):
            continue
        author = authorship.get("author")
        raw = (
            authorship.get("openalex_id")
            or authorship.get("author_id")
            or (author.get("id") if isinstance(author, dict) else None)
        )
        normalized = str(raw or "").strip().rstrip("/").split("/")[-1].lower()
        if normalized and normalized not in seen:
            seen.add(normalized)
            out.append(normalized)
    for key in ("author_openalex_ids", "openalex_author_ids", "author_ids"):
        raw = candidate.get(key)
        values: list[Any]
        if isinstance(raw, list):
            values = raw
        elif isinstance(raw, str):
            values = re.split(r"[,;]", raw)
        else:
            values = []
        for value in values:
            normalized = str(value or "").strip().lower()
            if normalized and normalized not in seen:
                seen.add(normalized)
                out.append(normalized)
    return out


def _candidate_keywords(candidate: dict) -> list[str]:
    # Keep the keyword|tags fallback selection here; delegate the actual parsing to
    # the shared single-source parser (alma.core.keywords.parse_keywords). Real
    # discovery candidates carry Python lists of strings, on which parse_keywords is
    # identical to the previous inline split; the only added capability is correctly
    # decoding a JSON-*string* candidate (characterized in tests).
    return parse_keywords(candidate.get("keywords") or candidate.get("tags") or [])
