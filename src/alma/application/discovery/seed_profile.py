"""Discovery seed loading, preference profiling & branch building.

Loads a lens's seed papers, mines keyword / author / venue preference signals
from the library, clusters seeds into branches (vector or lexical), runs the
deterministic branch-query planner, and builds the topic cold-start summary.
Split out of the discovery god-module (D-9): pure move, every name re-exported
from ``alma.application.discovery``.

Depends on the ``lens_crud`` leaf (branch-control lifecycle, settings, lens
reads); never on the retrieval layer, which depends on this one.
"""

from __future__ import annotations

import logging
import sqlite3
from collections import defaultdict
from typing import Any, NamedTuple

from alma.application.signal_projection import (
    compute_paper_signal_map,
    normalize_feedback_event_value,
)
from alma.core.scoring_math import clamp
from alma.core.sql_helpers import (
    IN_ID_LIST,
    POSITIVE_RATING,
    id_list,
    preference_evidence_sql,
    standalone_paper_sql,
    taste_paper_sql,
)
from alma.core.time import utcnow
from alma.discovery import similarity as sim_module
from alma.discovery.defaults import DISCOVERY_SETTINGS_DEFAULTS

from .branch_identity import (
    FIT_FLOOR_QUANTILE,
    MISFIT_RECOMMEND,
    TURNOVER_RECOMMEND,
    StoredBranch,
    carry_controls,
    load_stored_branches,
    plan_branch_lineage,
    read_retired_branches,
    rebuild_reason,
    resolve_branch_identities,
)
from .lens_crud import (
    _apply_branch_auto_lifecycle,
    _apply_branch_controls,
    _enrich_branches_with_outcomes,
    _load_branch_outcome_map,
    _make_branch_id,
    _resolve_lens_branch_controls,
    get_lens,
    read_settings,
)
from .mode_policy import resolve_mode_policy

logger = logging.getLogger(__name__)

_clamp = clamp  # D-3: canonical clamp under the legacy local name

# SPECTER2 vector ops degrade gracefully when numpy is unavailable; mirror the
# orchestrator's module-level guard so the vector clustering path stays intact.
try:
    import numpy as np

    _NUMPY_AVAILABLE = True
except Exception:
    np = None  # type: ignore[assignment]
    _NUMPY_AVAILABLE = False


def _planner_clamp(value: float, lo: float, hi: float) -> float:
    """Bound `value` into [lo, hi]. Used by the deterministic branch planner."""
    return clamp(value, lo, hi)


def _planner_sanitize_queries(values: list[Any], max_items: int) -> list[str]:
    """Deduplicate, normalise, length-clip a list of candidate query strings.

    Used by `_plan_branch_queries_deterministic` to scrub the queries it
    stitches together from branch topics + seed titles. Strips internal
    whitespace, drops duplicates (case-insensitive), enforces a 6..180
    char window, and caps the result at `max_items`.
    """
    seen: set[str] = set()
    out: list[str] = []
    for value in values:
        if not isinstance(value, str):
            continue
        q = " ".join(value.replace("\n", " ").split()).strip()
        if len(q) < 6:
            continue
        if len(q) > 180:
            q = q[:180].strip()
        key = q.lower()
        if key in seen:
            continue
        seen.add(key)
        out.append(q)
        if len(out) >= max_items:
            break
    return out


# How many queries the planner writes per branch: the shipped defaults of the
# former sliders. Constants, not settings (owner 2026-12-13): the planner builds
# at most 2 core and 3 explore queries, so the sliders' upper values did nothing.
# A third explore query would change retrieval and needs a yardstick run first.
BRANCH_CORE_QUERIES = 2
BRANCH_EXPLORE_QUERIES = 2


def _plan_branch_queries_deterministic(
    branch: dict,
    *,
    temperature: float,
    max_core: int = BRANCH_CORE_QUERIES,
    max_explore: int = BRANCH_EXPLORE_QUERIES,
) -> dict[str, Any]:
    """Stitch a small set of branch search queries from topics + seed titles.

    Lifted out of the (now-deleted) LLM-backed `discovery_query_planner`
    so Discovery branch retrieval has a single, deterministic, zero-LLM
    path. Builds:
      - `core_queries`: anchored on the branch's `core_topics`, optionally
        combined with the strongest seed title. Bounded to `max_core`.
      - `explore_queries`: blends `explore_topics` with the lead core
        topic to nudge retrieval slightly outside the cluster centre.
        Bounded to `max_explore`. Temperature picks a soft modifier
        (`benchmarks` for low temp, `applications` for higher).
    """
    temperature = _planner_clamp(float(temperature), 0.0, 1.0)

    core_topics = [str(x).strip() for x in (branch.get("core_topics") or []) if str(x).strip()]
    explore_topics = [
        str(x).strip() for x in (branch.get("explore_topics") or []) if str(x).strip()
    ]
    seed_context = branch.get("seed_context") or []
    seed_titles: list[str] = []
    if isinstance(seed_context, list):
        for item in seed_context[:3]:
            if not isinstance(item, dict):
                continue
            title = str(item.get("title") or "").strip()
            if title:
                seed_titles.append(title)

    core: list[str] = []
    if core_topics:
        core.append(" ".join(core_topics[:3]))
    if seed_titles and core_topics:
        core.append(f"{seed_titles[0]} {core_topics[0]}")
    elif seed_titles:
        core.append(seed_titles[0])
    core = _planner_sanitize_queries(core, max_core)
    if not core and core_topics:
        core = _planner_sanitize_queries([" ".join(core_topics[:2])], max_core)

    explore: list[str] = []
    if explore_topics:
        explore.append(" ".join(explore_topics[:3]))
    if core_topics and explore_topics:
        explore.append(f"{core_topics[0]} {explore_topics[0]} methods")
    if seed_titles and explore_topics:
        explore.append(f"{seed_titles[0]} {explore_topics[0]}")
    if not explore and core_topics:
        soft = "applications" if temperature >= 0.4 else "benchmarks"
        explore.append(f"{core_topics[0]} {soft}")

    return {
        "core_queries": _planner_sanitize_queries(core, max_core),
        "explore_queries": _planner_sanitize_queries(explore, max_explore),
    }


def _load_seed_papers_for_lens(db: sqlite3.Connection, lens: dict) -> list[dict]:
    """Every paper the lens's context names, strongest first.

    There is deliberately no cap. A limit on this order silences the same
    papers on every refresh, so membership is the context itself and bounded
    work belongs to the steps that use it. A keyword lens matches the local
    corpus, which is bounded the same way as the Library, minus what the user
    took out: every seed is a positive for that lens.
    """
    context_type = lens["context_type"]
    config = lens.get("context_config") or {}
    if context_type == "library_global":
        rows = db.execute(
            f"""
            SELECT id, title, abstract, doi, openalex_id, authors, journal, year, cited_by_count, rating
            FROM papers
            WHERE {taste_paper_sql("papers")}
              AND {standalone_paper_sql("papers")}
            ORDER BY COALESCE(rating, 0) DESC, COALESCE(cited_by_count, 0) DESC
            """
        ).fetchall()
        return [dict(r) for r in rows]
    if context_type == "collection":
        collection_id = str(config.get("collection_id") or "").strip()
        if not collection_id:
            return []
        rows = db.execute(
            f"""
            SELECT p.id, p.title, p.abstract, p.doi, p.openalex_id, p.authors, p.journal, p.year, p.cited_by_count, p.rating
            FROM papers p
            JOIN collection_items ci ON ci.paper_id = p.id
            WHERE ci.collection_id = ?
              AND p.status = 'library'
              AND {standalone_paper_sql("p")}
            ORDER BY COALESCE(p.rating, 0) DESC, COALESCE(p.cited_by_count, 0) DESC
            """,
            (collection_id,),
        ).fetchall()
        return [dict(r) for r in rows]
    if context_type == "topic_keyword":
        keyword = str(config.get("keyword") or config.get("query") or "").strip()
        if not keyword:
            return []
        pattern = f"%{keyword}%"
        rows = db.execute(
            f"""
            SELECT id, title, abstract, doi, openalex_id, authors, journal, year, cited_by_count, rating
            FROM papers
            WHERE (title LIKE ? OR abstract LIKE ?)
              AND {preference_evidence_sql("papers")}
              AND {standalone_paper_sql("papers")}
            ORDER BY COALESCE(cited_by_count, 0) DESC
            """,
            (pattern, pattern),
        ).fetchall()
        return [dict(r) for r in rows]
    if context_type == "tag":
        tag_id = str(config.get("tag_id") or "").strip()
        tag_name = str(config.get("tag") or "").strip()
        if tag_id:
            rows = db.execute(
                f"""
                SELECT p.id, p.title, p.abstract, p.doi, p.openalex_id, p.authors, p.journal, p.year, p.cited_by_count, p.rating
                FROM papers p
                JOIN publication_tags pt ON pt.paper_id = p.id
                WHERE pt.tag_id = ?
                  AND {standalone_paper_sql("p")}
                ORDER BY COALESCE(p.cited_by_count, 0) DESC
                """,
                (tag_id,),
            ).fetchall()
            return [dict(r) for r in rows]
        if tag_name:
            row = db.execute("SELECT id FROM tags WHERE name = ?", (tag_name,)).fetchone()
            if row:
                return _load_seed_papers_for_lens(
                    db,
                    {**lens, "context_config": {"tag_id": row["id"]}},
                )
        return []
    return []


_KEYWORD_STOP_WORDS: frozenset[str] = frozenset(
    {
        "the",
        "and",
        "for",
        "with",
        "from",
        "using",
        "towards",
        "into",
        "between",
        "study",
        "studies",
        "analysis",
        "approach",
        "model",
        "models",
        "data",
        "this",
        "that",
        "these",
        "those",
        "paper",
        "papers",
        "method",
        "methods",
        "result",
        "results",
        "research",
        "review",
        "reviews",
        "library",
        "scientific",
    }
)


def _tokenize_for_keywords(text: str) -> list[str]:
    """Split a title+abstract blob into lowercase alnum tokens worth ≥4 chars."""
    out: list[str] = []
    for token in text.lower().replace("/", " ").replace("-", " ").split():
        t = "".join(ch for ch in token if ch.isalnum())
        if len(t) < 4 or t in _KEYWORD_STOP_WORDS:
            continue
        out.append(t)
    return out


def _seed_text(seed: dict) -> str:
    """The title and abstract of a seed, as one text for the keyword tokenizer."""
    return f"{seed.get('title', '')} {seed.get('abstract', '')}"


def _seed_token_set(seed: dict) -> set[str]:
    """Distinct kept tokens for a seed's title + abstract (memoised per call)."""
    return set(_tokenize_for_keywords(f"{seed.get('title', '')} {seed.get('abstract', '')}"))


def _extract_keywords(
    seeds: list[dict],
    explicit: list[str] | None = None,
    max_keywords: int = 12,
    *,
    background: list[dict] | None = None,
) -> list[str]:
    """Return the top distinctive keywords for `seeds`.

    Two-mode behaviour:

    * **Plain frequency mode** (when `background` is None): the historical
      bag-of-words most-common-N. Used for one-shot extractors that just
      want "what does this seed set talk about" without a comparison
      corpus (e.g. cluster query planning when there's only one cluster).
    * **TF-IDF mode** (when `background` is provided): per-token frequency
      inside `seeds` is divided by the document-frequency that token
      reaches across the broader `background` corpus. Tokens that show
      up in *every* background document score near 0; tokens that are
      common in `seeds` but rare elsewhere score highest. This is the
      mode `_build_seed_branches` uses to pick *distinctive* per-cluster
      `core_topics` so labels stop converging on the same handful of
      universal words ("learning / cortex" everywhere).
    """
    counts: dict[str, int] = {}
    for seed in seeds:
        for t in _tokenize_for_keywords(f"{seed.get('title', '')} {seed.get('abstract', '')}"):
            counts[t] = counts.get(t, 0) + 1
    if not counts:
        return list(explicit or [])[:max_keywords]

    if background:
        # scikit-learn's TF-IDF with the seeds' own tokens as the vocabulary:
        # document frequency comes from the background corpus (which may
        # itself include `seeds`), and a token the background never uses
        # gets the smoothed idf ln((n + 1) / 1) + 1, the rarest possible.
        # The seeds are one document, so a token's weight is its count over
        # all seeds times its idf; dividing by the seeds' token total makes
        # that count a frequency.
        from sklearn.feature_extraction.text import TfidfVectorizer

        vectorizer = TfidfVectorizer(
            tokenizer=_tokenize_for_keywords,
            lowercase=False,
            token_pattern=None,
            vocabulary=sorted(counts),
            smooth_idf=True,
            norm=None,
        ).fit(_seed_text(bg_seed) for bg_seed in background)
        weights = vectorizer.transform([" ".join(_seed_text(seed) for seed in seeds)]).toarray()[0]
        seed_total = sum(counts.values()) or 1
        scored = [
            (float(weight) / seed_total, token)
            for token, weight in zip(vectorizer.get_feature_names_out(), weights)
        ]
        scored.sort(key=lambda x: (x[0], x[1]), reverse=True)
        words = [token for _, token in scored]
    else:
        words = [w for w, _ in sorted(counts.items(), key=lambda x: (x[1], x[0]), reverse=True)]

    if explicit:
        for item in explicit:
            s = (item or "").strip().lower()
            if s and s not in words:
                words.insert(0, s)
    return words[:max_keywords]


def split_preference_pubs(pubs: list[dict]) -> tuple[list[dict], list[dict]]:
    """Split a lens's OWN context papers into positive/negative taste documents.

    A context-scoped lens (collection / topic / tag / author) is defined by its
    seed set: every seed is an endorsement of what the lens is about, so every
    seed is a positive signal UNLESS the user explicitly disliked it (rating
    1-2). Crucially this does NOT drop the default-rated (rating 3) papers — a
    freshly imported collection is almost all rating 3, and treating those as
    "not a signal" collapses the taste to nothing (the whole-Library heuristic
    in :func:`load_library_preference_inputs`, which excludes rating 3, is the
    wrong rule for a curated set). Used by every non-library lens so each is
    scoped to its own papers.
    """
    negative_pubs = [dict(p) for p in pubs if 1 <= int(p.get("rating") or 0) <= 2]
    positive_pubs = [dict(p) for p in pubs if not (1 <= int(p.get("rating") or 0) <= 2)]
    return positive_pubs, negative_pubs


def load_library_preference_inputs(
    db: sqlite3.Connection,
) -> tuple[list[dict], list[dict], list[dict]]:
    """Load the whole-Library taste inputs (used by the ``library_global`` lens).

    Positives follow ONE rule with every other lens
    (:func:`split_preference_pubs`): a taste paper is an endorsement unless it
    was explicitly rated down (1-2). Until 2026-09-18 rating-3 papers were
    excluded as "lukewarm", but a plain Save stamps rating 3
    (``ACTION_RATINGS["add"]``), so the default way of keeping a paper
    contributed nothing: on the dev Library 106 of 141 saves were invisible to
    the centroid, exemplars and lexical profile, and taste was learned from 35
    papers. Product decision (user, 2026-09-18): an unrated save is a positive.

    Negatives are every standalone paper whose current verdict is negative
    (:func:`~alma.application.signal_projection.compute_paper_signal_map`, the
    one resolver), in the Library or not: a tracked paper you disliked and never
    saved is as much a "not this" as a saved one you rated down, and a paper you
    removed carries its Remove as a negative verdict.

    Parameters
    ----------
    db : sqlite3.Connection
        The database to read.

    Returns
    -------
    tuple of (list of dict, list of dict, list of dict)
        The taste papers, the positive taste documents and the negative ones,
        each newest-added first.
    """
    rows = db.execute(
        f"""SELECT {_TASTE_DOCUMENT_COLUMNS}
           FROM papers
           WHERE {taste_paper_sql("papers")}
             AND {standalone_paper_sql("papers")}
           ORDER BY COALESCE(added_at, '') DESC"""
    ).fetchall()
    library_pubs = [dict(r) for r in rows]
    positive_pubs, _ = split_preference_pubs(library_pubs)
    return library_pubs, positive_pubs, load_negative_documents(db, compute_paper_signal_map(db))


#: The verdict of a fresh Dislike: the strength a negative taste document has at
#: weight 1. Read from the one normaliser, so it follows the Dislike's value.
_DISLIKE_MAGNITUDE = abs(
    normalize_feedback_event_value(
        "paper_action", {"action": "dislike", "rating": 1, "signal_value": -1}
    )
)


def negative_document_weight(verdict: float) -> float:
    """How much one negative taste document counts: its verdict over a Dislike's.

    A fresh Dislike counts 1 and a skip (``SKIP_VERDICT``) a tenth; an aged
    verdict counts what is left of it. Capped at 1, so a stronger negative (a
    Remove) counts once, as every negative did before weights existed.

    Parameters
    ----------
    verdict : float
        The paper's negative verdict from the one resolver.

    Returns
    -------
    float
        The weight in (0, 1].
    """
    return min(1.0, abs(float(verdict)) / _DISLIKE_MAGNITUDE)


def load_negative_documents(db: sqlite3.Connection, verdicts: dict[str, float]) -> list[dict]:
    """The negatively judged papers as taste documents, each with its weight.

    The one owner of negative taste documents (Andrea, 2026-12-13: a negative
    counts in proportion to its strength). Every reader of negatives (the
    preference profile, the negative centroid and exemplars, the lexical
    profile) reads ``taste_weight`` (:func:`negative_document_weight`).

    Parameters
    ----------
    db : sqlite3.Connection
        The database to read.
    verdicts : dict of str to float
        Paper verdicts from the one resolver; the negative ones are loaded.

    Returns
    -------
    list of dict
        One document per negatively judged paper found, newest-added first.
    """
    negative = {pid: value for pid, value in verdicts.items() if value < 0.0}
    documents = load_taste_documents(db, sorted(negative))
    for document in documents:
        document["taste_weight"] = negative_document_weight(negative[str(document["id"])])
    return documents


#: The columns a taste document carries (text, identity, rating, recency).
_TASTE_DOCUMENT_COLUMNS = "id, title, abstract, url, doi, authors, journal, year, rating, added_at"


def load_taste_documents(db: sqlite3.Connection, paper_ids: list[str]) -> list[dict]:
    """The given papers as taste documents, newest-added first.

    Parameters
    ----------
    db : sqlite3.Connection
        The database to read.
    paper_ids : list of str
        The papers to load.

    Returns
    -------
    list of dict
        One document per paper found.
    """
    return [
        dict(r)
        for r in db.execute(
            f"""SELECT {_TASTE_DOCUMENT_COLUMNS}
               FROM papers
               WHERE id {IN_ID_LIST}
               ORDER BY COALESCE(added_at, '') DESC""",
            (id_list(paper_ids),),
        ).fetchall()
    ]


def _top_profile_terms(
    weights: dict[str, float],
    *,
    limit: int,
    min_weight: float = 0.16,
) -> list[tuple[str, float]]:
    ranked = [
        ((term or "").strip(), float(weight))
        for term, weight in weights.items()
        if (term or "").strip() and float(weight or 0.0) >= min_weight
    ]
    ranked.sort(key=lambda item: (item[1], len(item[0])), reverse=True)
    return ranked[: max(1, limit)]


def _scoped_top_authors(
    db: sqlite3.Connection,
    scope_paper_ids: set[str],
    *,
    limit: int,
    dominance_cap: float,
) -> list[tuple[str, float]]:
    """Top taste-author queries confined to a lens's own papers.

    Ranks authors by how many of the lens's context papers they appear on
    (the same "prevalence" idea the Library path uses for its dominance cap),
    so a collection / topic / tag / author lens fans its explicit author
    queries at its OWN authors instead of the global Library's. Authors on more
    than ``dominance_cap`` of the scoped set are dropped from the explicit-query
    list (still picked up by author_affinity scoring on retrieved candidates).
    """
    ids = [pid for pid in scope_paper_ids if pid]
    if not ids:
        return []
    counts: dict[str, int] = {}
    display_names: dict[str, str] = {}
    for start in range(0, len(ids), 400):
        chunk = ids[start : start + 400]
        placeholders = ",".join("?" for _ in chunk)
        try:
            rows = db.execute(
                f"""
                SELECT pa.display_name AS display_name,
                       COUNT(DISTINCT pa.paper_id) AS n
                FROM publication_authors pa
                WHERE pa.paper_id IN ({placeholders})
                  AND COALESCE(TRIM(pa.display_name), '') != ''
                GROUP BY LOWER(TRIM(pa.display_name))
                """,
                chunk,
            ).fetchall()
        except sqlite3.OperationalError:
            return []
        for row in rows:
            display_name = str(row["display_name"] or "").strip()
            key = display_name.lower()
            if not key:
                continue
            counts[key] = counts.get(key, 0) + int(row["n"] or 0)
            display_names.setdefault(key, display_name)
    scope_size = len(ids)
    ranked = [
        (display_names[key], count / scope_size)
        for key, count in counts.items()
        # Drop authors dominating the scoped set (only meaningful once the set
        # is big enough for a share to be informative).
        if not (scope_size >= 5 and (count / scope_size) > dominance_cap)
    ]
    ranked.sort(key=lambda item: (item[1], item[0]), reverse=True)
    return ranked[: max(1, limit)]


def resolve_author_openalex_ids(db: sqlite3.Connection, names: list[str]) -> dict[str, str]:
    """Map author display names to their OpenAlex author ids.

    The taste-author lane needs an id, not a name: OpenAlex's ``search``
    parameter covers title / abstract / fulltext and does **not** index author
    names, so querying a name as free text returns papers that merely *mention*
    the person. ``filter=authorships.author.id:A123`` is the correct
    projection, and this resolves the names we already rank into the ids that
    filter needs.

    Matching is case-insensitive on the collapsed display name. When one name
    maps to several ids (a not-yet-merged duplicate identity) the id appearing
    on the most papers wins — the same "most evidence" rule the author rail
    uses.

    Args:
        db: Open connection.
        names: Display names, typically from :func:`_top_preferred_authors`.

    Returns:
        ``{lowercased display name: openalex_id}``. Names with no id are absent
        rather than mapped to an empty string, so callers must handle a miss
        explicitly instead of silently issuing a nonsense query.
    """
    wanted = {" ".join(str(n or "").lower().split()) for n in names or []}
    wanted.discard("")
    if not wanted:
        return {}

    placeholders = ",".join("?" for _ in wanted)
    try:
        rows = db.execute(
            f"""
            SELECT LOWER(TRIM(pa.display_name)) AS name,
                   pa.openalex_id              AS openalex_id,
                   COUNT(DISTINCT pa.paper_id) AS n
            FROM publication_authors pa
            WHERE COALESCE(TRIM(pa.openalex_id), '') != ''
              AND LOWER(TRIM(pa.display_name)) IN ({placeholders})
            GROUP BY 1, 2
            ORDER BY n DESC
            """,
            list(wanted),
        ).fetchall()
    except sqlite3.OperationalError:
        return {}

    out: dict[str, str] = {}
    for row in rows:
        name = str(row["name"] or "").strip()
        openalex_id = str(row["openalex_id"] or "").strip()
        if name and openalex_id and name not in out:  # ORDER BY n DESC → best first
            out[name] = openalex_id
    return out


def _top_preferred_authors(
    db: sqlite3.Connection,
    *,
    limit: int,
    library_dominance_cap: float = 0.4,
    scope_paper_ids: set[str] | None = None,
) -> list[tuple[str, float]]:
    """Return the top N authors to fan external taste-author queries
    out to. Excludes authors who appear on more than
    `library_dominance_cap` of the library — sending an explicit
    `"<dominant author>"` query to OpenAlex/S2 just amplifies the same
    author and starves the secondary tail. The dominant author is
    still picked up by author_affinity scoring on candidates pulled
    via topic / keyword / journal lanes; we just don't make him the
    explicit search query.

    ``scope_paper_ids`` confines the author queries to a specific lens context
    (collection / topic / tag / author lens) instead of the whole Library, so
    every lens is scoped to its own authors the same way the library lens is
    scoped to the Library.
    """
    if scope_paper_ids is not None:
        return _scoped_top_authors(
            db, scope_paper_ids, limit=limit, dominance_cap=library_dominance_cap
        )

    scores: dict[str, float] = {}
    display_names: dict[str, str] = {}

    # Library author prevalence (count of library papers each author
    # appears on, divided by library size) — used to cap dominance.
    library_size = 0
    library_author_share: dict[str, float] = {}
    try:
        size_row = db.execute(
            f"SELECT COUNT(*) AS n FROM papers WHERE {taste_paper_sql('papers')} AND {standalone_paper_sql('papers')}"
        ).fetchone()
        library_size = int(size_row["n"] or 0) if size_row else 0
        if library_size > 0:
            share_rows = db.execute(
                f"""
                SELECT pa.display_name AS display_name, COUNT(DISTINCT pa.paper_id) AS n
                FROM publication_authors pa
                JOIN papers p ON p.id = pa.paper_id
                WHERE {taste_paper_sql("p")}
                  AND COALESCE(TRIM(pa.display_name), '') != ''
                  AND {standalone_paper_sql("p")}
                GROUP BY LOWER(TRIM(pa.display_name))
                """
            ).fetchall()
            for row in share_rows:
                key = str(row["display_name"] or "").strip().lower()
                if not key:
                    continue
                share = float(row["n"] or 0) / float(library_size)
                library_author_share[key] = max(library_author_share.get(key, 0.0), share)
    except sqlite3.OperationalError:
        pass

    try:
        rows = db.execute(
            """
            SELECT entity_id, affinity_weight, confidence, interaction_count
            FROM preference_profiles
            WHERE entity_type = 'author'
              AND affinity_weight > 0
            ORDER BY (affinity_weight * confidence) DESC, interaction_count DESC
            LIMIT ?
            """,
            (max(limit * 3, 8),),
        ).fetchall()
        for row in rows:
            display_name = str(row["entity_id"] or "").strip()
            key = display_name.lower()
            if not key:
                continue
            score = float(row["affinity_weight"] or 0.0) * max(0.2, float(row["confidence"] or 0.0))
            current = scores.get(key, 0.0)
            if score > current:
                scores[key] = score
                display_names[key] = display_name
    except sqlite3.OperationalError:
        pass

    try:
        rows = db.execute(
            """
            SELECT a.name
            FROM followed_authors fa
            JOIN authors a ON a.id = fa.author_id
            WHERE COALESCE(TRIM(a.name), '') != ''
            LIMIT ?
            """,
            (max(limit * 2, 6),),
        ).fetchall()
        for row in rows:
            display_name = str(row["name"] or "").strip()
            key = display_name.lower()
            if not key:
                continue
            scores[key] = max(scores.get(key, 0.0), 0.7)
            display_names[key] = display_name
    except sqlite3.OperationalError:
        pass

    # Drop dominant authors from the explicit-query list. Keep them
    # available as scoring boosts (handled elsewhere) but don't fan
    # external API queries at them.
    if library_size >= 5:
        for key in list(scores.keys()):
            if library_author_share.get(key, 0.0) > library_dominance_cap:
                scores.pop(key, None)

    ranked = sorted(scores.items(), key=lambda item: item[1], reverse=True)
    return [(display_names.get(key, key), score) for key, score in ranked[: max(1, limit)]]


def _recent_positive_publications(
    db: sqlite3.Connection,
    fallback: list[dict],
    *,
    limit: int,
) -> list[dict]:
    try:
        rows = db.execute(
            f"""
            SELECT p.id, p.title, p.abstract, p.authors, p.journal, p.year, r.action_at
            FROM recommendations r
            JOIN papers p ON p.id = r.paper_id
            WHERE (r.user_action IN ('save', 'like') OR COALESCE(p.rating, 0) >= {POSITIVE_RATING})
              AND COALESCE(r.user_action, '') NOT IN ('dismiss', 'dislike')
              AND {standalone_paper_sql("p")}
            ORDER BY COALESCE(r.action_at, r.created_at, '') DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        recent = [dict(r) for r in rows if str(r["title"] or "").strip()]
        if recent:
            return recent
    except sqlite3.OperationalError:
        pass
    return list(fallback[:limit])


def _build_recent_win_queries(
    db: sqlite3.Connection,
    positive_pubs: list[dict],
    *,
    limit: int,
) -> list[tuple[str, float]]:
    recent_pubs = _recent_positive_publications(db, positive_pubs, limit=max(limit * 2, 4))
    queries: list[tuple[str, float]] = []
    seen: set[str] = set()
    for idx, pub in enumerate(recent_pubs):
        terms = _extract_keywords([pub], max_keywords=5)
        query = " ".join(terms[:3]).strip()
        if not query:
            continue
        if query in seen:
            continue
        seen.add(query)
        strength = _clamp(0.92 - (idx * 0.12), 0.45, 0.92)
        queries.append((query, strength))
        if len(queries) >= limit:
            break
    return queries


def _negative_preference_context(
    db: sqlite3.Connection,
    preference_profile: dict[str, Any] | None,
) -> dict[str, dict[str, float]]:
    topic_weights = dict((preference_profile or {}).get("topic_weights") or {})
    journal_affinity = dict((preference_profile or {}).get("journal_affinity") or {})
    negative_topics = {
        str(term).strip().lower(): abs(float(weight))
        for term, weight in topic_weights.items()
        if str(term).strip() and float(weight or 0.0) <= -0.16
    }
    negative_journals = {
        str(journal).strip().lower(): abs(float(weight))
        for journal, weight in journal_affinity.items()
        if str(journal).strip() and float(weight or 0.0) <= -0.16
    }
    negative_authors: dict[str, float] = {}
    try:
        rows = db.execute(
            """
            SELECT entity_id, affinity_weight, confidence
            FROM preference_profiles
            WHERE entity_type = 'author'
              AND affinity_weight < 0
            ORDER BY affinity_weight ASC
            LIMIT 40
            """
        ).fetchall()
        for row in rows:
            name = str(row["entity_id"] or "").strip().lower()
            if not name:
                continue
            negative_authors[name] = abs(float(row["affinity_weight"] or 0.0)) * max(
                0.2,
                float(row["confidence"] or 0.0),
            )
    except sqlite3.OperationalError:
        pass
    return {
        "topics": negative_topics,
        "authors": negative_authors,
        "journals": negative_journals,
    }


def _top_negative_terms(
    values: dict[str, float],
    *,
    limit: int,
    field_name: str,
) -> list[dict[str, Any]]:
    ranked = [
        {field_name: key, "weight": round(float(weight), 4)}
        for key, weight in sorted(
            (
                (str(key).strip(), float(weight))
                for key, weight in values.items()
                if str(key).strip() and float(weight or 0.0) > 0.0
            ),
            key=lambda item: item[1],
            reverse=True,
        )[: max(1, limit)]
    ]
    return ranked


def _candidate_negative_preference_penalty(
    candidate: dict,
    negative_context: dict[str, dict[str, float]],
) -> float:
    if not negative_context:
        return 0.0

    penalty = 0.0
    title = str(candidate.get("title") or "").strip().lower()
    journal = str(candidate.get("journal") or "").strip().lower()
    authors_text = str(candidate.get("authors") or "").strip().lower()

    for term, weight in negative_context.get("topics", {}).items():
        if not term:
            continue
        if term in title:
            penalty += min(0.42, 0.12 + (weight * 0.28))

    for author, weight in negative_context.get("authors", {}).items():
        if author and author in authors_text:
            penalty += min(0.45, 0.18 + (weight * 0.25))

    for venue, weight in negative_context.get("journals", {}).items():
        if venue and venue == journal:
            penalty += min(0.35, 0.12 + (weight * 0.18))

    return _clamp(penalty, 0.0, 0.95)


def _resolve_branch_temperature(
    settings: dict[str, str] | None = None,
    override: float | None = None,
) -> float:
    """Branch spread: the lens's own Temperature, else the Recommendation Mode's."""
    if override is not None:
        return _clamp(float(override), 0.0, 1.0)
    return resolve_mode_policy(settings).branch_temperature


# Branch-clustering granularity: the lens's "Cluster detail" knob, passed to the
# clustering engine (`ai.clustering.cluster_publications`). >1 finer, <1 coarser.
BRANCH_RESOLUTION_DEFAULT = 1.0
BRANCH_RESOLUTION_MIN = 0.5
BRANCH_RESOLUTION_MAX = 3.0


def _resolve_branch_resolution(override: float | None = None) -> float:
    """Resolve the branch cluster-granularity (>1 finer, <1 coarser).

    Priority: explicit ``override`` (live slider / persisted lens control) →
    engine default 1.0. The lens's control is the only one: there is no global
    setting. Clamped to the same [0.5, 3.0] band as the graph so the two
    surfaces share one contract."""
    if override is not None:
        try:
            return _clamp(float(override), BRANCH_RESOLUTION_MIN, BRANCH_RESOLUTION_MAX)
        except (TypeError, ValueError):
            pass
    return BRANCH_RESOLUTION_DEFAULT


def _seed_strength(seed: dict) -> float:
    """Seed-paper strength used to rank / cluster lens seeds.

    Prefers the composite `paper_signal.score_papers_batch` value
    when callers have stamped it on the seed via
    `_attach_signal_scores_to_seeds` — that read-once batch covers
    rating, topic alignment, embedding similarity, author alignment,
    feedback events, and recency through one shared primitive.
    Falls back to the legacy rating + citation + recency heuristic
    when the stamp is missing (ad-hoc callers, tests, or pipelines
    that have not yet been threaded through the batch).
    """
    stamped = seed.get("_signal_score")
    if stamped is not None:
        try:
            return float(stamped)
        except (TypeError, ValueError):
            pass
    rating_raw = int(seed.get("rating") or 0)
    rating_score = 0.6 if rating_raw <= 0 else _clamp(rating_raw / 5.0, 0.0, 1.0)
    citations = float(seed.get("cited_by_count") or 0.0)
    citation_score = _clamp(citations / 200.0, 0.0, 1.0)
    year_raw = int(seed.get("year") or 0)
    current_year = utcnow().year
    recency_score = _clamp((year_raw - (current_year - 12)) / 12.0, 0.0, 1.0)
    return (rating_score * 0.6) + (citation_score * 0.25) + (recency_score * 0.15)


def _attach_signal_scores_to_seeds(db: sqlite3.Connection, seeds: list[dict]) -> list[dict]:
    """Stamp `_signal_score` on each seed via `paper_signal.score_papers_batch`.

    One batched call per refresh; the per-seed sort key inside
    `_seed_strength` then becomes a dict lookup. Seeds whose IDs
    can't be scored (missing from papers, etc.) keep their existing
    heuristic-only behavior.
    """
    if not seeds:
        return seeds
    paper_ids = [str(seed.get("id") or "").strip() for seed in seeds]
    paper_ids = [pid for pid in paper_ids if pid]
    if not paper_ids:
        return seeds
    try:
        from alma.application.paper_signal import score_papers_batch

        scores = score_papers_batch(db, paper_ids)
    except Exception as exc:
        logger.debug("score_papers_batch unavailable for seed strength: %s", exc)
        return seeds
    for seed in seeds:
        pid = str(seed.get("id") or "").strip()
        if pid in scores:
            seed["_signal_score"] = scores[pid]
    return seeds


def _fetch_seed_embedding_vectors(
    db: sqlite3.Connection,
    seeds: list[dict],
) -> dict[str, np.ndarray]:
    if not _NUMPY_AVAILABLE:
        return {}
    seed_ids = [str(seed.get("id") or "").strip() for seed in seeds]
    seed_ids = [sid for sid in seed_ids if sid]
    if not seed_ids:
        return {}
    active_model = sim_module.get_active_embedding_model(db)
    try:
        rows = db.execute(
            f"""
            SELECT pe.paper_id, pe.embedding
            FROM publication_embeddings pe
            JOIN papers p ON p.id = pe.paper_id
            WHERE pe.model = ?
              AND pe.paper_id {IN_ID_LIST}
              AND {standalone_paper_sql("p")}
            """,
            [active_model, id_list(seed_ids)],
        ).fetchall()
    except sqlite3.OperationalError:
        return {}
    from alma.core.vector_blob import decode_vector

    out: dict[str, np.ndarray] = {}
    for row in rows:
        paper_id = str(row["paper_id"] or "").strip()
        if not paper_id:
            continue
        try:
            vec = decode_vector(row["embedding"])
            norm = float(np.linalg.norm(vec))
            if norm <= 0.0:
                continue
            out[paper_id] = vec / norm
        except Exception:
            continue
    return out


def _cluster_seed_papers_vector(
    seeds: list[dict],
    vectors: dict[str, np.ndarray],
    max_clusters: int,
    resolution: float = BRANCH_RESOLUTION_DEFAULT,
) -> list[dict[str, Any]]:
    """Cluster lens seeds into branches with the clustering engine.

    Delegates to ``ai.clustering.cluster_publications`` (UMAP + HDBSCAN); the
    lens's ``resolution`` knob (>1 finer, <1 coarser) sets the granularity.

    Cluster COUNT is inferred by the engine from ``resolution``; ``max_clusters``
    is only a display ceiling. Overflow clusters + density-noise outliers are
    absorbed into the nearest retained centroid (cosine), and a seed with no
    vector joins the branch sharing the most terms with it, so NO seed is dropped
    from the branch view. Returns ``[{"seeds": [...], "centroid": np.ndarray}]``
    with unit-normalized raw-vector centroids for the downstream
    core-pull / explore-push neighbour geometry.
    """
    seed_by_id = {str(seed.get("id") or ""): seed for seed in seeds}
    emb: dict[str, list[float]] = {}
    for paper_id, vec in vectors.items():
        if paper_id in seed_by_id:
            emb[paper_id] = vec.tolist() if hasattr(vec, "tolist") else list(vec)
    if not emb:
        return []
    if len(emb) == 1:
        sid = next(iter(emb))
        return [{"seeds": list(seeds), "centroid": vectors[sid]}]

    def _unit(v: np.ndarray) -> np.ndarray:
        n = float(np.linalg.norm(v))
        return v / n if n > 0.0 else v

    from alma.ai.clustering import cluster_publications

    result = cluster_publications(emb, resolution=resolution)

    real: list[dict[str, Any]] = []
    for cluster in result.clusters:
        ids = [k for k in cluster.member_keys if k in seed_by_id]
        if not ids:
            continue
        real.append({"ids": ids, "centroid": _unit(np.asarray(cluster.centroid, dtype=float))})

    if not real:
        # The engine placed every seed in density-noise → one catch-all branch
        # (never collapse the whole library to an empty branch view).
        all_ids = list(emb.keys())
        centroid = _unit(np.mean(np.vstack([vectors[i] for i in all_ids]), axis=0))
        pooled = sorted(seeds, key=_seed_strength, reverse=True)
        return [{"seeds": pooled, "centroid": centroid}]

    # Rank by size, then by id, and cap to the display ceiling. Which clusters
    # survive is structure, so a tie never reads a rating or a signal score.
    real.sort(key=lambda c: (-len(c["ids"]), min(c["ids"])))
    cap = len(real) if max_clusters <= 0 else max(2, min(int(max_clusters), len(real)))
    retained = real[:cap]

    # Absorb overflow-cluster members + density outliers into the nearest
    # retained centroid so the branch view still covers every seed.
    leftover: list[str] = list(result.outliers)
    for cluster in real[cap:]:
        leftover.extend(cluster["ids"])
    for paper_id in leftover:
        vec = vectors.get(paper_id)
        if vec is None or paper_id not in seed_by_id:
            continue
        best = max(retained, key=lambda c: float(np.dot(vec, c["centroid"])))
        best["ids"].append(paper_id)

    clusters: list[dict[str, Any]] = []
    for cluster in retained:
        group_seeds = [seed_by_id[i] for i in cluster["ids"] if i in seed_by_id]
        if not group_seeds:
            continue
        clusters.append({"seeds": group_seeds, "centroid": cluster["centroid"]})
    _attach_seeds_without_vector(clusters, [s for s in seeds if str(s.get("id") or "") not in emb])
    for cluster in clusters:
        cluster["seeds"].sort(key=_seed_strength, reverse=True)

    clusters.sort(
        key=lambda c: (
            sum(_seed_strength(s) for s in c["seeds"]) / max(1, len(c["seeds"])),
            len(c["seeds"]),
        ),
        reverse=True,
    )
    return clusters


def _attach_seeds_without_vector(clusters: list[dict[str, Any]], seeds: list[dict]) -> None:
    """Give a vector-less seed the branch whose seeds share the most terms with it.

    Its text then shapes that branch's topics and queries, and its id counts in
    the branch's identity. The branch centroid stays a mean of real vectors.
    """
    if not seeds or not clusters:
        return
    vocabularies = [
        set().union(*(_seed_token_set(seed) for seed in cluster["seeds"])) for cluster in clusters
    ]
    for seed in seeds:
        tokens = _seed_token_set(seed)
        best = max(
            range(len(clusters)),
            key=lambda index: len(tokens & vocabularies[index]) / max(1, len(vocabularies[index])),
        )
        clusters[best]["seeds"].append(seed)


def _mean_unit_vector(paper_ids: list[str], vectors: dict[str, np.ndarray]) -> np.ndarray | None:
    """Unit mean of the vectors these papers have, or None when none has one."""
    found = [vectors[paper_id] for paper_id in paper_ids if paper_id in vectors]
    if not found:
        return None
    mean = np.mean(np.vstack(found), axis=0)
    norm = float(np.linalg.norm(mean))
    return mean / norm if norm > 0.0 else None


def _assign_seeds_to_stored_branches(
    seeds: list[dict],
    vectors: dict[str, np.ndarray],
    stored: list[StoredBranch],
) -> list[dict[str, Any]]:
    """Keep every stored member in place and give each new seed a branch.

    Membership reads semantics only: the stored ids, the vectors and the terms.
    A new seed joins the nearest centroid, computed before anyone joins, so the
    result does not depend on seed order. A seed with no vector joins by shared
    terms, and is new again once its vector exists. A stored id that left the
    lens simply stops being a member, and a branch with no member left is absent
    from the result, which `persist_branch_identities` records as emptied.
    """
    seed_by_id = {str(seed.get("id") or ""): seed for seed in seeds}
    clusters: list[dict[str, Any]] = []
    placed: set[str] = set()
    for branch in stored:
        kept = sorted(
            paper_id
            for paper_id in branch.seed_ids
            if paper_id in seed_by_id
            and paper_id not in placed
            and not (branch.joined.get(paper_id) == "terms" and paper_id in vectors)
        )
        if not kept:
            continue
        placed.update(kept)
        clusters.append(
            {
                "branch_id": branch.id,
                "seeds": [seed_by_id[paper_id] for paper_id in kept],
                "centroid": _mean_unit_vector(kept, vectors),
                "joined": {
                    paper_id: branch.joined[paper_id]
                    for paper_id in kept
                    if paper_id in branch.joined
                },
            }
        )
    if not clusters:
        return []

    new_ids = sorted(set(seed_by_id) - placed)
    with_centroid = [cluster for cluster in clusters if cluster["centroid"] is not None]
    by_vector = [paper_id for paper_id in new_ids if paper_id in vectors and with_centroid]
    if by_vector:
        centroids = np.vstack([cluster["centroid"] for cluster in with_centroid])
        nearest = np.argmax(np.vstack([vectors[i] for i in by_vector]) @ centroids.T, axis=1)
        for paper_id, index in zip(by_vector, nearest, strict=True):
            with_centroid[int(index)]["seeds"].append(seed_by_id[paper_id])
            with_centroid[int(index)]["joined"][paper_id] = "vector"

    by_terms = [seed_by_id[paper_id] for paper_id in new_ids if paper_id not in by_vector]
    before = [len(cluster["seeds"]) for cluster in clusters]
    _attach_seeds_without_vector(clusters, by_terms)
    for cluster, count in zip(clusters, before, strict=True):
        for seed in cluster["seeds"][count:]:
            cluster["joined"][str(seed.get("id") or "")] = "terms"
        cluster["seeds"].sort(key=_seed_strength, reverse=True)

    clusters.sort(
        key=lambda c: (
            sum(_seed_strength(s) for s in c["seeds"]) / len(c["seeds"]),
            len(c["seeds"]),
            c["branch_id"],
        ),
        reverse=True,
    )
    return clusters


def _measure_drift(
    structure: dict[str, Any] | None,
    clusters: list[dict[str, Any]],
    vectors: dict[str, np.ndarray],
) -> dict[str, Any]:
    """How far the papers have moved from the structure built for them.

    Everything here comes from the stored rows and the live vectors, so a
    preview and a refresh agree. Turnover counts papers in and out of the lens
    since the build. A misfit is a joiner less similar to its branch than the
    bottom tenth of the built members are to theirs, which is how a new topic
    shows up long before turnover does.
    """
    built = int((structure or {}).get("seed_count") or 0)
    members = sum(len(cluster["seeds"]) for cluster in clusters)
    joined = sum(len(cluster["joined"]) for cluster in clusters)
    left = max(0, built - (members - joined))

    built_fit: list[float] = []
    joiner_fit: list[float] = []
    for cluster in clusters:
        ids = [str(seed.get("id") or "") for seed in cluster["seeds"]]
        anchor = _mean_unit_vector([i for i in ids if i not in cluster["joined"]], vectors)
        if anchor is None:
            continue
        for paper_id in ids:
            if paper_id in vectors:
                fit = float(np.dot(vectors[paper_id], anchor))
                (joiner_fit if paper_id in cluster["joined"] else built_fit).append(fit)
    misfit = 0
    if built_fit and joiner_fit:
        floor = float(np.quantile(built_fit, FIT_FLOOR_QUANTILE))
        misfit = sum(1 for fit in joiner_fit if fit < floor)

    turnover = (joined + left) / max(1, built)
    misfit_share = misfit / max(1, members)
    return {
        "joined": joined,
        "left": left,
        "misfit": misfit,
        "turnover": round(turnover, 3),
        "misfit_share": round(misfit_share, 3),
        "rebuild_recommended": turnover >= TURNOVER_RECOMMEND or misfit_share >= MISFIT_RECOMMEND,
    }


def _cluster_seeds(
    seeds: list[dict],
    vectors: dict[str, np.ndarray],
    max_clusters: int,
    resolution: float,
) -> list[dict[str, Any]]:
    """The one partition step a build runs: vectors when four exist, else terms.

    Every profile clusters vectors: a few hundred seeds take seconds, also on a
    Raspberry Pi. Below four seeds with a vector there is no structure to find,
    so the seeds are grouped by their shared terms instead.
    """
    # Four vectors is the smallest set the clustering engine can split.
    if len(vectors) >= 4:
        return _cluster_seed_papers_vector(seeds, vectors, max_clusters, resolution=resolution)
    return _cluster_seed_papers_lexical(seeds, max_clusters)


def _cluster_seed_papers_lexical(
    seeds: list[dict],
    max_clusters: int,
) -> list[dict[str, Any]]:
    """Cluster seeds when no embeddings exist (small / fresh libraries).

    The previous implementation assigned each seed to its first keyword
    that also appeared in the global top-N — which collapsed every seed
    whose top word was "neural" into the same cluster regardless of the
    paper's actual topic. The replacement uses TF-IDF: for each seed we
    pick the token with the highest `seed_freq * idf` against the rest
    of the corpus, so the *distinctive* term anchors the seed, not the
    *most-common* one.
    """
    if not seeds:
        return []
    if len(seeds) == 1:
        return [{"seeds": list(seeds), "centroid": None}]

    # scikit-learn's TF-IDF over the seeds (smoothed idf, raw counts, no
    # normalisation). Each seed is anchored by its most distinctive token,
    # the highest count x idf in its own row; dividing by the seed's token
    # total would not change which token wins. A token in every seed has
    # idf exactly 1 (ln 1 + 1) and is skipped: those are the "neural /
    # cortex" universal words the clusterer has to look past. The
    # vocabulary is sorted, so argmax breaks a tie by the alphabetically
    # first token, which keeps clusters stable between refreshes. A seed
    # with no eligible token goes to "__misc__".
    from sklearn.feature_extraction.text import TfidfVectorizer

    groups: dict[str, list[dict]] = defaultdict(list)
    texts = [_seed_text(seed) for seed in seeds]
    if not any(_tokenize_for_keywords(text) for text in texts):
        groups["__misc__"].extend(seeds)
    else:
        vectorizer = TfidfVectorizer(
            tokenizer=_tokenize_for_keywords,
            lowercase=False,
            token_pattern=None,
            smooth_idf=True,
            norm=None,
        )
        scores = vectorizer.fit_transform(texts).toarray()
        tokens = vectorizer.get_feature_names_out()
        scores[:, vectorizer.idf_ == 1.0] = 0.0
        for seed, row in zip(seeds, scores):
            best = int(np.argmax(row))
            groups[str(tokens[best]) if row[best] > 0.0 else "__misc__"].append(seed)

    clusters: list[dict[str, Any]] = []
    for anchor, group in groups.items():
        group_sorted = sorted(group, key=_seed_strength, reverse=True)
        clusters.append({"seeds": group_sorted, "centroid": None, "anchor": anchor})

    clusters.sort(
        key=lambda c: (
            len(c["seeds"]),
            sum(_seed_strength(s) for s in c["seeds"]) / max(1, len(c["seeds"])),
        ),
        reverse=True,
    )

    if len(clusters) > max_clusters and max_clusters > 0:
        overflow: list[dict] = []
        for cluster in clusters[max_clusters:]:
            overflow.extend(cluster["seeds"])
        clusters = clusters[:max_clusters]
        if clusters and overflow:
            clusters[-1]["seeds"].extend(overflow)
            clusters[-1]["seeds"].sort(key=_seed_strength, reverse=True)
    return clusters


def _build_seed_branches(
    db: sqlite3.Connection,
    seeds: list[dict],
    *,
    settings: dict[str, str] | None = None,
    max_branches: int = 6,
    temperature: float | None = None,
    resolution: float | None = None,
    lens_id: str | None = None,
) -> list[dict]:
    """Cluster `seeds` from scratch and describe each cluster as a branch."""
    if not seeds:
        return []
    effective_max = max(2, min(12, int(max_branches or 6)))
    effective_temp = _resolve_branch_temperature(settings, temperature)
    effective_resolution = _resolve_branch_resolution(resolution)
    vectors = _fetch_seed_embedding_vectors(db, seeds)
    clusters = _cluster_seeds(seeds, vectors, effective_max, effective_resolution)
    return _describe_seed_branches(
        clusters, seeds, temperature=effective_temp, max_branches=effective_max, lens_id=lens_id
    )


def _describe_seed_branches(
    clusters: list[dict[str, Any]],
    seeds: list[dict],
    *,
    temperature: float,
    max_branches: int,
    lens_id: str | None,
) -> list[dict]:
    """Turn a partition into branches: topics, label, samples, score.

    Everything here is derived from the members on each call, whether the
    partition came from a build or from the stored rows.
    """
    if not clusters:
        return []

    global_terms = _extract_keywords(seeds, max_keywords=40)
    # Build a "background corpus" of all *other* clusters' seeds so the
    # TF-IDF call below picks tokens that are distinctive to *this*
    # cluster, not common across the whole library. Without this every
    # cluster's `core_topics` converged on the same universal terms
    # ("learning / cortex / model") and every branch label looked the
    # same — defeating the entire point of clustering.
    branches: list[dict] = []
    for i, cluster in enumerate(clusters[:max_branches], start=1):
        cluster_seeds = cluster.get("seeds") or []
        if not cluster_seeds:
            continue
        background_seeds: list[dict] = []
        for j, other in enumerate(clusters[:max_branches]):
            if j == i - 1:
                continue
            background_seeds.extend(other.get("seeds") or [])
        cluster_terms = _extract_keywords(
            cluster_seeds,
            max_keywords=14,
            background=background_seeds or None,
        )
        if not cluster_terms:
            cluster_terms = global_terms

        core_count = max(2, min(4, int(round(4.0 - (temperature * 2.4)))))
        core_topics = cluster_terms[:core_count] if cluster_terms else []
        if not core_topics and global_terms:
            core_topics = global_terms[:2]
        if not core_topics:
            core_topics = [f"branch-{i}"]

        neighbor_terms: list[str] = []
        direction_hint: str | None = None

        # explore_topics neighbour selection is temperature-gated:
        #   - cold lens (temperature < 0.5)  → nearest cluster, gradient
        #     discovery: explore terms are a small step away from core.
        #   - hot lens  (temperature ≥ 0.5)  → farthest cluster, leap
        #     discovery: explore terms come from the most-different
        #     cluster on the seed-embedding manifold, surfacing
        #     genuinely orthogonal threads.
        # Either way the user has full control via the temperature
        # setting (and per-lens override).
        prefer_far_neighbour = temperature >= 0.5
        own_centroid = cluster.get("centroid")
        if _NUMPY_AVAILABLE and own_centroid is not None and len(clusters) > 1:
            best_idx: int | None = None
            best_sim = -2.0 if prefer_far_neighbour else float("-inf")
            for j, other in enumerate(clusters):
                if other is cluster:
                    continue
                other_centroid = other.get("centroid")
                if other_centroid is None:
                    continue
                sim = float(np.dot(own_centroid, other_centroid))
                if prefer_far_neighbour:
                    # We want the lowest similarity (= farthest direction).
                    # Initialise best_sim to +inf and pick min.
                    if best_idx is None or sim < best_sim:
                        best_sim = sim
                        best_idx = j
                else:
                    if sim > best_sim:
                        best_sim = sim
                        best_idx = j
            if best_idx is not None:
                neighbor_terms = _extract_keywords(
                    clusters[best_idx].get("seeds") or [], max_keywords=12
                )
                if neighbor_terms:
                    direction_hint = " / ".join(neighbor_terms[:2])

        if not neighbor_terms and len(clusters) > 1:
            next_cluster = clusters[(i) % len(clusters)]
            neighbor_terms = _extract_keywords(next_cluster.get("seeds") or [], max_keywords=12)
            if neighbor_terms:
                direction_hint = " / ".join(neighbor_terms[:2])

        explore_count = max(1, min(5, int(round(1.0 + (temperature * 4.0)))))
        explore_pool: list[str] = []
        for term in [*neighbor_terms, *global_terms]:
            if term in core_topics or term in explore_pool:
                continue
            explore_pool.append(term)
        explore_topics = explore_pool[:explore_count]

        branch_score = sum(_seed_strength(seed) for seed in cluster_seeds) / max(
            1, len(cluster_seeds)
        )
        label = " / ".join(core_topics[:2]) if core_topics else f"Branch {i}"

        sample_papers: list[dict] = []
        ranked_cluster = sorted(cluster_seeds, key=_seed_strength, reverse=True)
        for seed in ranked_cluster[:3]:
            sample_papers.append(
                {
                    "paper_id": seed.get("id"),
                    "title": seed.get("title") or "Untitled",
                    "year": seed.get("year"),
                    "rating": int(seed.get("rating") or 0),
                }
            )
        seed_context: list[dict] = []
        for seed in ranked_cluster[:6]:
            abstract = (seed.get("abstract") or "").strip()
            if len(abstract) > 1400:
                abstract = abstract[:1400].rstrip() + "..."
            seed_context.append(
                {
                    "paper_id": seed.get("id"),
                    "title": seed.get("title") or "Untitled",
                    "abstract": abstract,
                    "year": seed.get("year"),
                    "rating": int(seed.get("rating") or 0),
                    "cited_by_count": int(seed.get("cited_by_count") or 0),
                }
            )

        # Derive the branch identity from the sorted set of cluster seed
        # paper IDs (scoped by lens_id). This is stable across preview /
        # refresh cycles: labels can drift, but the cluster's seed set is
        # the cluster's identity. See `_make_branch_id` for the full D-AUDIT-5
        # rationale.
        cluster_seed_ids = [str(seed.get("id") or "") for seed in cluster_seeds]
        branches.append(
            {
                "id": cluster.get("branch_id")
                or _make_branch_id(lens_id, cluster_seed_ids, core_topics),
                "_seed_ids": sorted(set(cluster_seed_ids)),
                "_joined": dict(cluster.get("joined") or {}),
                "label": label,
                "seed_count": len(cluster_seeds),
                "branch_score": round(branch_score, 4),
                "core_topics": core_topics,
                "explore_topics": explore_topics,
                "direction_hint": direction_hint,
                "sample_papers": sample_papers,
                "seed_context": seed_context,
            }
        )

    branches.sort(
        key=lambda b: (float(b.get("branch_score") or 0.0), int(b.get("seed_count") or 0)),
        reverse=True,
    )
    return branches[:max_branches]


class BranchPlan(NamedTuple):
    """The one branch plan a refresh runs on and a preview shows."""

    branches: list[dict]
    temperature: float
    resolution: float
    structure: dict[str, Any]


def lens_branch_cap(settings: dict[str, str]) -> int:
    """The ceiling on branches a build keeps, shared by refresh and preview.

    The stored setting is the ceiling: the settings model bounds it by
    ``MAX_LENS_BRANCHES`` and migration 70 brought older values within it.
    """
    return int(
        settings.get("branches.max_clusters", DISCOVERY_SETTINGS_DEFAULTS["branches.max_clusters"])
    )


def resolve_lens_branches(
    db: sqlite3.Connection,
    lens: dict,
    seeds: list[dict],
    *,
    max_branches: int = 6,
    temperature: float | None = None,
    resolution: float | None = None,
    rebuild: bool = False,
) -> BranchPlan:
    """Resolve the one branch plan consumed by preview and every refresh lane.

    Read-only. The stored membership stands unless `rebuild_reason` names a
    reason to recluster, so an ordinary Save never reshuffles a lens.
    """
    lens_id = str(lens["id"])
    settings = read_settings(db)
    controls = _resolve_lens_branch_controls(lens)
    effective_temp = _resolve_branch_temperature(
        settings,
        temperature if temperature is not None else controls.get("temperature"),
    )
    effective_resolution = _resolve_branch_resolution(
        resolution if resolution is not None else controls.get("resolution")
    )
    built = lens.get("branch_structure")
    stored = load_stored_branches(db, lens_id=lens_id)
    vectors = _fetch_seed_embedding_vectors(db, seeds)
    assigned = _assign_seeds_to_stored_branches(seeds, vectors, stored)
    drift = _measure_drift(built, assigned, vectors)
    # With no member left there is nothing to join, so this starts over.
    reason = rebuild_reason(
        built if assigned else None,
        resolution=effective_resolution,
        turnover=drift["turnover"],
        requested=rebuild,
    )

    lineage: dict[str, Any] | None = None
    if reason is None:
        branches = _describe_seed_branches(
            assigned,
            seeds,
            temperature=effective_temp,
            max_branches=len(assigned),
            lens_id=lens_id,
        )
        for branch in branches:
            branch["identity_state"] = "continued"
    else:
        effective_max = max(2, min(12, int(max_branches or 6)))
        branches = resolve_branch_identities(
            db,
            lens_id=lens_id,
            branches=_describe_seed_branches(
                _cluster_seeds(seeds, vectors, effective_max, effective_resolution),
                seeds,
                temperature=effective_temp,
                max_branches=effective_max,
                lens_id=lens_id,
            ),
        )
        lineage = plan_branch_lineage(
            stored,
            branches,
            current_seed_ids={str(seed.get("id") or "") for seed in seeds},
            controls=controls,
        )
        controls = carry_controls(controls, lineage["controls_carried"])

    structure = {
        "reason": reason,
        "resolution": effective_resolution,
        "seed_count": len(seeds),
        "lineage": lineage,
        **drift,
    }
    branches = _apply_branch_controls(branches, controls)
    branch_outcomes = _load_branch_outcome_map(db, lens_id=lens_id, days=60)
    enriched_branches = _enrich_branches_with_outcomes(branches, branch_outcomes)
    enriched_branches = _apply_branch_auto_lifecycle(enriched_branches)
    return BranchPlan(enriched_branches, effective_temp, effective_resolution, structure)


def preview_lens_branches(
    db: sqlite3.Connection,
    lens_id: str,
    *,
    max_branches: int = 6,
    temperature: float | None = None,
    resolution: float | None = None,
) -> dict | None:
    """Read-only view of the exact branch plan a refresh would start from."""
    lens = get_lens(db, lens_id)
    if lens is None:
        return None
    seeds = _attach_signal_scores_to_seeds(db, _load_seed_papers_for_lens(db, lens))
    plan = resolve_lens_branches(
        db,
        lens,
        seeds,
        max_branches=min(max_branches, lens_branch_cap(read_settings(db))),
        temperature=temperature,
        resolution=resolution,
    )
    built = lens.get("branch_structure") or {}
    return {
        "lens_id": lens_id,
        "lens_name": lens.get("name"),
        "context_type": lens.get("context_type"),
        "seed_count": len(seeds),
        "temperature": round(plan.temperature, 3),
        "resolution": round(plan.resolution, 3),
        "generated_at": utcnow().isoformat(),
        "structure": {
            "revision": built.get("revision"),
            "built_at": built.get("built_at"),
            "trigger": built.get("trigger"),
            "seed_count_at_build": built.get("seed_count"),
            "rebuild_reason": plan.structure["reason"],
            "lineage": plan.structure["lineage"],
            **{
                key: plan.structure[key]
                for key in ("joined", "left", "misfit", "turnover", "misfit_share", "rebuild_recommended")
            },
        },
        "retired_branches": read_retired_branches(db, lens=lens),
        "branches": [
            {key: value for key, value in branch.items() if not key.startswith("_")}
            for branch in plan.branches
        ],
    }


def _build_topic_keyword_cold_start_summary(
    lens: dict[str, Any],
    *,
    seed_count: int,
    lexical_count: int,
    graph_count: int,
    external_lane_counts: dict[str, int],
) -> dict[str, Any] | None:
    if str(lens.get("context_type") or "") != "topic_keyword":
        return None
    config = lens.get("context_config") or {}
    keyword = str(config.get("keyword") or config.get("query") or "").strip()
    cold_start_results = int(external_lane_counts.get("cold_start_topic") or 0)
    if seed_count <= 0 and cold_start_results >= 3:
        state = "validated"
    elif seed_count <= 0 and cold_start_results > 0:
        state = "partial"
    elif seed_count <= 0:
        state = "blocked"
    elif cold_start_results > 0:
        state = "hybrid"
    else:
        state = "seeded"
    return {
        "keyword": keyword,
        "seed_count": int(seed_count),
        "lexical_results": int(lexical_count),
        "graph_results": int(graph_count),
        "external_results": cold_start_results,
        "state": state,
    }
