"""TF-IDF and semantic similarity computation for publication discovery.

Uses scikit-learn's TfidfVectorizer and cosine_similarity to find
publications that are textually similar to a user's liked papers.

Dense semantic similarity reads cached vectors from ``publication_embeddings``.
Heavy vector computation is triggered explicitly through Activity-backed AI
jobs, not from read/scoring helpers.
"""

from __future__ import annotations

import heapq
import logging
import re
import sqlite3
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

from alma.core.author_names import parse_author_names

# The similarity calibration lives in `core.scoring_math`: one curve for the
# composite signal, the feedback comparison and the ranker's atoms.
from alma.core.scoring_math import calibrate_similarity_score, clamp
from alma.core.sql_helpers import is_missing_table, standalone_paper_sql_for_db
from alma.core.vector_blob import cosine_similarity as _cosine_similarity_np
from alma.core.vector_blob import unit_vector

logger = logging.getLogger(__name__)

_SCHOLARLY_STOPWORDS = {
    "about", "after", "also", "among", "analysis", "approach", "around", "based", "because",
    "between", "brief", "can", "could", "data", "dataset", "datasets", "different", "during",
    "each", "effect", "effects", "find", "findings", "from", "have", "into", "more", "most",
    "paper", "papers", "results", "result", "show", "shows", "study", "their", "there", "these",
    "this", "those", "using", "used", "use", "very", "were", "what", "when", "where", "which",
    "while", "with", "within", "without", "your",
}

@dataclass
class LexicalProfile:
    """Precomputed lexical similarity profile for one scoring run."""

    positive_texts: list[str]
    negative_texts: list[str] = field(default_factory=list)
    word_vectorizer: Any = None
    word_positive_matrix: Any = None
    word_negative_matrix: Any = None
    char_vectorizer: Any = None
    char_positive_matrix: Any = None
    char_negative_matrix: Any = None
    positive_terms: Counter = field(default_factory=Counter)
    negative_terms: Counter = field(default_factory=Counter)
    #: Each negative text's weight (:func:`document_weight`), in text order.
    negative_weights: list[float] = field(default_factory=list)


def document_weight(pub: dict) -> float:
    """How much one taste document counts: its ``taste_weight``, else 1.

    Negative documents carry the weight their verdict earned
    (``seed_profile.load_negative_documents``); every other document counts 1.
    """
    return float(pub.get("taste_weight", 1.0))


def taste_texts(pubs: list[dict], conn: sqlite3.Connection) -> tuple[list[str], list[float]]:
    """Each document's similarity text with its weight, empty texts dropped.

    The pair :func:`build_lexical_profile` takes, so a text and its weight
    never fall out of step.
    """
    pairs = [(build_similarity_text(pub, conn=conn), document_weight(pub)) for pub in pubs]
    kept = [(text, weight) for text, weight in pairs if text]
    return [text for text, _ in kept], [weight for _, weight in kept]


def _weighted_negative_max(similarities: Any, weights: list[float]) -> float:
    """The strongest weighted similarity to a negative: ``max_i w_i * sim_i``."""
    return float(
        (numpy.asarray(similarities, dtype=numpy.float64).ravel() * numpy.asarray(weights)).max()
    )

try:
    from sklearn.feature_extraction.text import TfidfVectorizer
    from sklearn.metrics.pairwise import cosine_similarity

    _SKLEARN_AVAILABLE = True
except ImportError:
    _SKLEARN_AVAILABLE = False
    logger.warning(
        "scikit-learn is not installed. TF-IDF similarity features are disabled. "
        "Install with: pip install scikit-learn"
    )

try:
    import numpy

    np = numpy

    _NUMPY_AVAILABLE = True
except ImportError:
    np = None  # type: ignore[assignment]
    _NUMPY_AVAILABLE = False


def has_active_embeddings(conn: sqlite3.Connection, *, min_count: int = 1) -> bool:
    """Return True when cached vectors exist for the active model.

    This is intentionally independent of local embedding-provider availability:
    API-sourced Semantic Scholar/SPECTER2 vectors are useful for ranking even
    when local SPECTER2 dependencies are not installed.
    """
    if not _NUMPY_AVAILABLE:
        return False
    try:
        active_model = get_active_embedding_model(conn)
        row = conn.execute(
            f"""
            SELECT COUNT(*) AS c
            FROM publication_embeddings pe
            JOIN papers p ON p.id = pe.paper_id
            WHERE pe.model = ?
              AND {standalone_paper_sql_for_db(conn, 'p')}
            """,
            (active_model,),
        ).fetchone()
        count = int((row["c"] if row else 0) or 0)
        return count >= max(1, int(min_count or 1))
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
        return False


def _tokenize_lexical_terms(text: str) -> list[str]:
    return [tok for tok in re.split(r"[^a-z0-9]+", str(text or "").lower()) if len(tok) >= 3]


def _extract_scholarly_terms(*parts: str, limit: int = 10) -> list[str]:
    weighted_terms: Counter = Counter()
    for idx, part in enumerate(parts):
        raw = str(part or "").strip().lower()
        if not raw:
            continue
        tokens = [
            token
            for token in re.split(r"[^a-z0-9]+", raw)
            if len(token) >= 4 and token not in _SCHOLARLY_STOPWORDS
        ]
        multiplier = 2 if idx == 0 else 1
        weighted_terms.update({token: multiplier for token in tokens})
        if len(tokens) >= 2:
            bigrams = []
            for left, right in zip(tokens, tokens[1:]):
                if left == right:
                    continue
                bigram = f"{left} {right}"
                if any(term in _SCHOLARLY_STOPWORDS for term in (left, right)):
                    continue
                bigrams.append(bigram)
            weighted_terms.update({term: multiplier + 1 for term in bigrams})
    return [
        term
        for term, _count in weighted_terms.most_common(max(1, int(limit or 10)))
    ]


def _format_similarity_facets(title: str, values: Iterable[str], *, label: str, limit: int = 8) -> str:
    items = [str(value or "").strip() for value in values if str(value or "").strip()]
    if not items:
        return ""
    unique: list[str] = []
    seen: set[str] = set()
    for item in items:
        lowered = item.lower()
        if lowered in seen:
            continue
        seen.add(lowered)
        unique.append(item)
        if len(unique) >= max(1, int(limit or 8)):
            break
    if not unique:
        return ""
    emphasis = f"{title}. " if title else ""
    return f"{emphasis}{label}: {', '.join(unique)}."


def _extract_weighted_terms(text: str) -> Counter:
    tokens = _tokenize_lexical_terms(text)
    weighted = Counter(tokens)
    if len(tokens) >= 2:
        weighted.update({" ".join(pair): 2 for pair in zip(tokens, tokens[1:])})
    return weighted


def build_lexical_profile(
    positive_texts: list[str],
    negative_texts: list[str] | None = None,
    negative_weights: list[float] | None = None,
) -> LexicalProfile | None:
    """Precompute lexical scorers once for a full candidate-scoring pass.

    ``negative_weights`` gives each negative text its weight (in the same
    order; :func:`taste_texts` builds both); without it every negative counts 1.
    A negative counts by its weight in the term overlap and in the nearest-
    negative similarity.
    """
    positives = [str(text or "").strip() for text in positive_texts if str(text or "").strip()]
    raw_negatives = list(negative_texts or [])
    weights = list(negative_weights) if negative_weights is not None else [1.0] * len(raw_negatives)
    assert len(weights) == len(raw_negatives), "one weight per negative text"
    kept = [
        (str(text or "").strip(), w)
        for text, w in zip(raw_negatives, weights)
        if str(text or "").strip()
    ]
    negatives = [text for text, _ in kept]
    if not positives:
        return None

    profile = LexicalProfile(
        positive_texts=positives,
        negative_texts=negatives,
        negative_weights=[float(w) for _, w in kept],
    )
    for text in positives:
        profile.positive_terms.update(_extract_weighted_terms(text))
    for text, weight in kept:
        profile.negative_terms.update(
            {term: count * float(weight) for term, count in _extract_weighted_terms(text).items()}
        )

    if not _SKLEARN_AVAILABLE:
        return profile

    corpus = positives + negatives
    try:
        word_vectorizer = TfidfVectorizer(
            max_features=7000,
            stop_words="english",
            min_df=1,
            max_df=0.98,
            sublinear_tf=True,
            ngram_range=(1, 2),
        )
        word_matrix = word_vectorizer.fit_transform(corpus)
        profile.word_vectorizer = word_vectorizer
        profile.word_positive_matrix = word_matrix[: len(positives)]
        profile.word_negative_matrix = word_matrix[len(positives) :] if negatives else None
    except ValueError as exc:
        logger.debug("Word lexical profile failed: %s", exc)

    try:
        char_vectorizer = TfidfVectorizer(
            analyzer="char_wb",
            ngram_range=(3, 5),
            max_features=9000,
            min_df=1,
            sublinear_tf=True,
        )
        char_matrix = char_vectorizer.fit_transform(corpus)
        profile.char_vectorizer = char_vectorizer
        profile.char_positive_matrix = char_matrix[: len(positives)]
        profile.char_negative_matrix = char_matrix[len(positives) :] if negatives else None
    except ValueError as exc:
        logger.debug("Character lexical profile failed: %s", exc)

    return profile


def _normalize_embedding_vector(vec: numpy.ndarray | None) -> numpy.ndarray | None:
    if vec is None:
        return None
    unit = unit_vector(vec, reject_infinite=True)
    return None if unit is None else unit.astype(np.float32)


def prepare_text_specter2(title: str, abstract: str) -> str:
    """Build the canonical SPECTER2 input string.

    Per the SPECTER2 HF README, the model expects
    ``title + tokenizer.sep_token + abstract``. We hard-code ``[SEP]``
    because every SPECTER2 base model is BERT-tokenizer-based and uses
    that exact sep token; the truncation to 512 tokens happens inside
    the encoder. Using ``prepare_text``'s enriched format here was
    causing local vectors to land at ~0.99 cosine to S2-downloaded
    vectors (probe 2026-04-26) instead of the ~1.0 we want when both
    sources share one canonical model key.
    """
    title = (title or "").strip()
    abstract = (abstract or "").strip()
    if not title and not abstract:
        return ""
    return f"{title}[SEP]{abstract}"


def prepare_text(
    title: str,
    abstract: str,
    *,
    keywords: list[str] | None = None,
    topics: list[str] | None = None,
    max_tokens: int = 256,
    query_prefix: str = "",
    is_query: bool = False,
) -> str:
    """Prepare publication text for embedding with model-aware enrichment.

    Strategies applied:
    1. Title repetition — title appears twice for emphasis.
    2. Metadata enrichment — keywords and topics appended when available.
    3. Instruction prefix — provider-specific query hints when configured.
    4. Token-aware truncation — approximate char limit from max_tokens.
    """
    title = (title or "").strip()
    abstract = (abstract or "").strip()

    # ~4 chars per token for English, minus headroom for tokenizer overhead
    prefix = query_prefix if is_query and query_prefix else ""
    char_budget = max_tokens * 4 - 20 - len(prefix)

    parts: list[str] = []
    if title:
        parts.append(f"{title}. {title}.")
    if abstract:
        parts.append(abstract)
    if keywords:
        kw_str = ", ".join(kw for kw in keywords if kw)
        if kw_str:
            parts.append(f"Keywords: {kw_str}.")
    if topics:
        topic_str = ", ".join(t for t in topics if t)
        if topic_str:
            parts.append(f"Topics: {topic_str}.")

    text = " ".join(parts).strip()
    if len(text) > char_budget:
        text = text[:char_budget].rsplit(" ", 1)[0]

    return f"{prefix}{text}" if prefix else text


def _split_author_names(authors_raw: object, *, limit: int = 4) -> list[str]:
    return parse_author_names(str(authors_raw or ""))[: max(1, int(limit or 4))]


def _load_publication_topic_terms(
    conn: sqlite3.Connection | None,
    paper_id: str,
    *,
    limit: int = 8,
) -> list[str]:
    if conn is None or not paper_id:
        return []
    try:
        rows = conn.execute(
            """
            SELECT COALESCE(t.canonical_name, pt.term, '') AS topic_name, COALESCE(pt.score, 0.0) AS topic_score
            FROM publication_topics pt
            LEFT JOIN topics t ON t.topic_id = pt.topic_id
            WHERE pt.paper_id = ?
            ORDER BY topic_score DESC, topic_name ASC
            LIMIT ?
            """,
            (paper_id, max(1, int(limit or 8))),
        ).fetchall()
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
        return []
    return [str(row["topic_name"] or "").strip() for row in rows if str(row["topic_name"] or "").strip()]


def build_similarity_text(
    pub: dict,
    *,
    conn: sqlite3.Connection | None = None,
    paper_topics: list[dict[str, float]] | None = None,
    max_tokens: int = 320,
) -> str:
    """Build a richer scholarly text representation for similarity.

    This is intentionally denser than plain ``title + abstract``. It keeps the
    abstract as the core semantic document, then appends concise metadata that
    often carries domain signal in academic papers: topics, keywords,
    venue/journal, authors, and work type when available.
    """
    title = str(pub.get("title") or "").strip()
    abstract = str(pub.get("abstract") or "").strip()
    paper_id = str(pub.get("id") or pub.get("paper_id") or "").strip()

    topic_terms: list[str] = []
    if paper_topics:
        for item in paper_topics:
            term = str((item or {}).get("term") or "").strip()
            if term:
                topic_terms.append(term)
    if not topic_terms and paper_id:
        topic_terms = _load_publication_topic_terms(conn, paper_id)

    keyword_terms = [str(term).strip() for term in (pub.get("keywords") or []) if str(term).strip()]
    authors = _split_author_names(pub.get("authors"))
    journal = str(pub.get("journal") or pub.get("published_journal") or "").strip()
    work_type = str(pub.get("work_type") or "").strip()
    publication_date = str(pub.get("publication_date") or "").strip()
    terminology_terms = _extract_scholarly_terms(title, abstract, limit=10)

    base = prepare_text(
        title,
        abstract,
        keywords=keyword_terms[:8] or None,
        topics=topic_terms[:8] or None,
        max_tokens=max_tokens,
    )

    extras: list[str] = []
    if topic_terms:
        extras.append(_format_similarity_facets(title, topic_terms, label="Research areas", limit=8))
    if keyword_terms:
        extras.append(_format_similarity_facets("", keyword_terms, label="Keywords", limit=8))
    if terminology_terms:
        extras.append(_format_similarity_facets(title, terminology_terms, label="Terminology", limit=10))
    if authors:
        extras.append(_format_similarity_facets("", authors, label="Authors", limit=4))
    if journal:
        extras.append(f"{title}. Venue: {journal}.")
    if work_type:
        extras.append(f"Study type: {work_type}.")
    if publication_date:
        extras.append(f"Publication date: {publication_date}.")

    full_text = " ".join(part for part in [base, *extras] if part).strip()
    if len(full_text) > max_tokens * 5:
        full_text = full_text[: max_tokens * 5].rsplit(" ", 1)[0]
    return full_text


# ---------------------------------------------------------------------------
# Embedding cache
# ---------------------------------------------------------------------------


def get_active_embedding_model(conn: sqlite3.Connection) -> str:
    """Return the ``model`` value of the currently-configured embedding model.

    Read from ``discovery_settings.embedding_model`` (default from
    ``DISCOVERY_SETTINGS_DEFAULTS``); this helper is the single source of truth
    for every read that filters ``publication_embeddings`` by model.
    """
    from alma.discovery.defaults import DISCOVERY_SETTINGS_DEFAULTS, read_discovery_setting

    # An absent or blank row reads as the one default, from the defaults table.
    raw = (read_discovery_setting(conn, "embedding_model") or "").strip()
    return raw or DISCOVERY_SETTINGS_DEFAULTS["embedding_model"]


def get_cached_embedding(
    paper_id: str,
    conn: sqlite3.Connection,
) -> numpy.ndarray | None:
    """Return the cached active-model embedding for ``paper_id``.

    This helper never computes missing vectors. Expensive AI vector work
    belongs to explicit Activity-backed jobs.

    Args:
        paper_id: Paper UUID used as the cache key.
        conn: Open SQLite connection with access to the
              ``publication_embeddings`` table.

    Returns:
        1-D numpy array with the active model's dimensionality, or ``None``
        when no cached vector exists.
    """
    if not _NUMPY_AVAILABLE:
        return None

    active_model = get_active_embedding_model(conn)

    row = conn.execute(
        f"""
        SELECT pe.embedding
        FROM publication_embeddings pe
        JOIN papers p ON p.id = pe.paper_id
        WHERE pe.paper_id = ?
          AND pe.model = ?
          AND {standalone_paper_sql_for_db(conn, 'p')}
        """,
        (paper_id, active_model),
    ).fetchone()

    if row is not None:
        from alma.core.vector_blob import decode_vector
        return decode_vector(row["embedding"])

    return None


# ---------------------------------------------------------------------------
# Centroid computation
# ---------------------------------------------------------------------------


def compute_embedding_centroid(
    pubs: list[dict],
    conn: sqlite3.Connection,
) -> numpy.ndarray | None:
    """Compute the average embedding of a list of publications.

    Each publication dict should contain at least ``id`` (paper_id),
    ``title``, and optionally ``abstract``. Each vector counts by its
    document's weight (:func:`document_weight`), so the result is a weighted
    mean; documents without a weight count once.

    Args:
        pubs: List of publication dicts.
        conn: Open SQLite connection.

    Returns:
        1-D numpy array representing the centroid, or ``None`` when no
        embeddings could be computed.
    """
    if not _NUMPY_AVAILABLE:
        return None

    embeddings: list[numpy.ndarray] = []
    weights: list[float] = []
    for pub in pubs:
        embedding = get_cached_embedding(pub["id"], conn)
        if embedding is not None:
            embeddings.append(embedding)
            weights.append(document_weight(pub))

    if not embeddings:
        return None

    # Filter to the modal dim so a single legacy-fp32 row (decoded
    # by `get_cached_embedding` to twice the canonical dim) doesn't
    # crash the np.stack with a shape mismatch.
    from collections import Counter
    dims = Counter(int(v.shape[0]) for v in embeddings)
    target_dim = dims.most_common(1)[0][0]
    aligned = [(v, w) for v, w in zip(embeddings, weights) if int(v.shape[0]) == target_dim]
    if not aligned:
        return None
    return np.average(np.stack([v for v, _ in aligned]), axis=0, weights=[w for _, w in aligned])


# Rows of N similarities held in memory at once by `select_representatives`.
_COVERAGE_BLOCK_ROWS = 1024


def _coverage_gains(matrix: numpy.ndarray, rows: list[int], cover: numpy.ndarray) -> list[float]:
    """How much each of ``rows`` would raise the coverage, one block at a time."""
    total = cover.sum(dtype=numpy.float64)
    gains: list[float] = []
    for start in range(0, len(rows), _COVERAGE_BLOCK_ROWS):
        block = matrix[rows[start : start + _COVERAGE_BLOCK_ROWS]] @ matrix.T
        gains.extend((numpy.maximum(block, cover).sum(axis=1, dtype=numpy.float64) - total).tolist())
    return gains


def select_representatives(vectors: list[numpy.ndarray], limit: int) -> list[numpy.ndarray]:
    """The ``limit`` vectors that best COVER the whole set — greedy facility location.

    Each pick maximises the total gain in "how similar is every seed to its
    nearest chosen exemplar", so every theme in the set earns an exemplar in
    proportion to how much of the set it explains, and an isolated outlier
    (which covers only itself) comes last. Deterministic for a given order.
    Cosine on unit vectors; ``limit >= len(vectors)`` returns them all.

    Every vector takes part, so the cost must stay linear in memory: a Library
    of 25,000 papers would need 5 GB for one N x N similarity matrix. Lazy greedy
    needs no such matrix. A candidate's gain can only shrink as coverage grows
    (the objective is submodular), so its gain from an earlier pick bounds its
    gain now, and only candidates that could still win are evaluated again.
    Memory is the N x d matrix plus one block of at most 1,024 rows.
    """
    n = len(vectors)
    if n <= max(1, int(limit)):
        return list(vectors)
    matrix = numpy.stack(vectors, dtype=numpy.float32)
    cover = numpy.zeros(n, dtype=numpy.float32)
    bounds = [
        (-gain, index)
        for index, gain in enumerate(_coverage_gains(matrix, list(range(n)), cover))
    ]
    heapq.heapify(bounds)
    chosen: list[int] = []
    for _ in range(int(limit)):
        while True:
            _, index = heapq.heappop(bounds)
            gain = _coverage_gains(matrix, [index], cover)[0]
            # `not <`, so a NaN gain ends the search instead of re-entering the heap.
            if not bounds or not gain < -bounds[0][0]:
                break
            heapq.heappush(bounds, (-gain, index))
        chosen.append(index)
        cover = numpy.maximum(cover, matrix[index] @ matrix.T)
    return [vectors[i] for i in chosen]


def load_publication_example_embeddings(
    pubs: list[dict],
    conn: sqlite3.Connection,
    *,
    limit: int,
) -> list[numpy.ndarray]:
    """The papers you passed on that a candidate's negative similarity is measured against.

    Chosen to cover the set (:func:`select_representatives`), from every
    publication in the list. One rule, used by lens scoring and by the offline
    measurements alike.

    Each is its unit vector times its document's weight
    (:func:`document_weight`): a weighted negative covers, and later counts, in
    proportion to its weight (:func:`compute_semantic_similarity_details` reads
    its length as its weight).
    """
    if not _NUMPY_AVAILABLE:
        return []

    pool: list[numpy.ndarray] = []
    seen: set[str] = set()
    for pub in pubs:
        paper_id = str(pub.get("id") or "").strip()
        if not paper_id or paper_id in seen:
            continue
        seen.add(paper_id)
        normalized = _normalize_embedding_vector(get_cached_embedding(paper_id, conn))
        if normalized is not None:
            pool.append((normalized * document_weight(pub)).astype(np.float32))
    return select_representatives(pool, max(1, int(limit)))


# ---------------------------------------------------------------------------
# Semantic similarity scoring
# ---------------------------------------------------------------------------


def feedback_semantic_signal(
    candidate_embedding: numpy.ndarray | None,
    positive_centroid: numpy.ndarray | None,
    negative_centroid: numpy.ndarray | None = None,
    *,
    points: tuple[tuple[float, float], ...] | None = None,
) -> float:
    """Signed [-1, 1] resemblance to what you rated up (and, if any, down).

    Each cosine goes through this install's derived table first (``points``, the
    corpus CDF of similarity to the Library), so it is a percentile before it is
    compared with anything:

    * with a negative centroid: ``cal(pos) - cal(neg)`` — 0 means "as close to
      what you liked as to what you disliked";
    * without one: ``2 * cal(pos) - 1`` — 0 means "as close to what you liked
      as the median corpus paper".

    The previous form combined the two raw cosines (``pos - 0.5 * neg``) and
    THEN calibrated the difference, feeding a curve built for cosines a number
    that is not one; and its caller added the structured projection on top and
    clamped, so the family sat at the ceiling on 77% of a deck.
    """
    if candidate_embedding is None or positive_centroid is None or not _NUMPY_AVAILABLE:
        return 0.0
    cand = unit_vector(numpy.asarray(candidate_embedding, dtype=numpy.float32))
    if cand is None:
        return 0.0
    positive = calibrate_similarity_score(
        _cosine_similarity_np(cand, positive_centroid), points
    )
    if negative_centroid is None:
        return max(-1.0, min(1.0, 2.0 * positive - 1.0))
    negative = calibrate_similarity_score(
        _cosine_similarity_np(cand, negative_centroid), points
    )
    return max(-1.0, min(1.0, positive - negative))


#: How many saved papers a candidate's nearest-papers similarity averages.
#:
#: The library average says little for a library with several topics: it lies
#: between them, and every candidate of any topic is about as close to it. The
#: single nearest paper is one coincidence. Ten is a topic's worth.
NEAREST_SAVED = 10


def load_saved_vectors(pubs: list[dict], conn: sqlite3.Connection) -> numpy.ndarray:
    """The unit vector of every publication in ``pubs`` that has one, one row each.

    Read from the shared buffer of the active model's stored vectors.
    """
    from alma.core.vector_blob import corpus_vector_buffer

    buffer = corpus_vector_buffer(conn, get_active_embedding_model(conn))
    ids = dict.fromkeys(str(pub.get("id") or "") for pub in pubs)
    return buffer.unit_rows(
        np.asarray([buffer.rows[pid] for pid in ids if pid in buffer.rows], dtype=np.int64)
    )


def nearest_saved_similarity(vectors: numpy.ndarray, saved: numpy.ndarray) -> numpy.ndarray:
    """Per row of ``vectors``, the mean cosine to its `NEAREST_SAVED` nearest rows of ``saved``.

    Both hold unit vectors. With fewer saved papers than that, all of them count.
    """
    cosines = vectors @ saved.T
    if len(saved) > NEAREST_SAVED:
        cosines = np.partition(cosines, -NEAREST_SAVED, axis=1)[:, -NEAREST_SAVED:]
    return cosines.mean(axis=1)


def compute_semantic_similarity_details(
    *,
    candidate_embedding: numpy.ndarray | None = None,
    positive_centroid: numpy.ndarray | None,
    negative_centroid: numpy.ndarray | None = None,
    saved_vectors: numpy.ndarray | None = None,
    negative_examples: list[numpy.ndarray] | None = None,
) -> dict[str, float | bool]:
    """Return richer semantic-similarity diagnostics for one candidate.

    The caller must pass a ``candidate_embedding`` produced by the
    active provider; this helper will not encode text on the fly. That
    way every vector in play here (candidate, centroids, exemplars)
    shares the active model's dimensionality.
    """
    if not _NUMPY_AVAILABLE:
        return {
            "raw_score": 0.0,
            "positive_centroid_raw": 0.0,
            "positive_nearest_raw": 0.0,
            "negative_centroid_raw": 0.0,
            "negative_exemplar_raw": 0.0,
            "candidate_embedding_ready": False,
        }

    normalized_candidate = _normalize_embedding_vector(candidate_embedding)

    if normalized_candidate is None:
        return {
            "raw_score": 0.0,
            "positive_centroid_raw": 0.0,
            "positive_nearest_raw": 0.0,
            "negative_centroid_raw": 0.0,
            "negative_exemplar_raw": 0.0,
            "candidate_embedding_ready": False,
        }

    pos_centroid = _normalize_embedding_vector(positive_centroid)
    neg_centroid = _normalize_embedding_vector(negative_centroid)
    # A negative exemplar's length is its weight (`load_publication_example_embeddings`).
    negative_exemplars = [
        (normalized, float(np.linalg.norm(vec)))
        for vec, normalized in ((vec, _normalize_embedding_vector(vec)) for vec in (negative_examples or []))
        if normalized is not None
    ]

    centroid_raw = _cosine_similarity_np(normalized_candidate, pos_centroid) if pos_centroid is not None else 0.0
    nearest_raw = (
        float(nearest_saved_similarity(normalized_candidate[None, :], saved_vectors)[0])
        if saved_vectors is not None and len(saved_vectors)
        else 0.0
    )
    neg_centroid_raw = _cosine_similarity_np(normalized_candidate, neg_centroid) if neg_centroid is not None else 0.0
    neg_exemplar_raw = max(
        (_cosine_similarity_np(normalized_candidate, vec) * weight for vec, weight in negative_exemplars),
        default=0.0,
    )

    positive_signal = max(nearest_raw, (centroid_raw * 0.35) + (nearest_raw * 0.65))
    positive_support = min(centroid_raw, nearest_raw)
    negative_signal = max(neg_exemplar_raw, (neg_centroid_raw * 0.55) + (neg_exemplar_raw * 0.45))
    raw_score = max(
        0.0,
        min(1.0, positive_signal + (positive_support * 0.12) - (0.38 * negative_signal)),
    )

    return {
        "raw_score": float(raw_score),
        "positive_centroid_raw": round(float(centroid_raw), 4),
        "positive_nearest_raw": round(float(nearest_raw), 4),
        "positive_support_raw": round(float(positive_support), 4),
        "positive_signal_raw": round(float(positive_signal), 4),
        "negative_centroid_raw": round(float(neg_centroid_raw), 4),
        "negative_exemplar_raw": round(float(neg_exemplar_raw), 4),
        "negative_signal_raw": round(float(negative_signal), 4),
        "candidate_embedding_ready": True,
    }


def compute_lexical_similarity_details(
    candidate_text: str,
    positive_texts: list[str],
    negative_texts: list[str] | None = None,
    *,
    profile: LexicalProfile | None = None,
) -> dict[str, float]:
    """Return richer lexical similarity diagnostics for one candidate."""
    candidate = (candidate_text or "").strip()
    positives = [t.strip() for t in positive_texts if str(t or "").strip()]
    negatives = [t.strip() for t in (negative_texts or []) if str(t or "").strip()]
    if not candidate or not positives:
        return {
            "raw_score": 0.0,
            "word_raw": 0.0,
            "char_raw": 0.0,
            "term_raw": 0.0,
            "negative_penalty": 0.0,
        }

    profile = profile or build_lexical_profile(positives, negatives)
    positives = profile.positive_texts if profile is not None else positives
    negatives = profile.negative_texts if profile is not None else negatives

    word_raw = 0.0
    char_raw = 0.0
    word_neg = 0.0
    char_neg = 0.0

    if profile is not None and profile.word_vectorizer is not None and profile.word_positive_matrix is not None:
        try:
            cand_word = profile.word_vectorizer.transform([candidate])
            if profile.word_positive_matrix.shape[0] > 0:
                word_raw = float(cosine_similarity(cand_word, profile.word_positive_matrix).max())
            if profile.word_negative_matrix is not None and profile.word_negative_matrix.shape[0] > 0:
                word_neg = _weighted_negative_max(
                    cosine_similarity(cand_word, profile.word_negative_matrix), profile.negative_weights
                )
        except Exception as exc:
            logger.debug("Word lexical similarity failed: %s", exc)

    if profile is not None and profile.char_vectorizer is not None and profile.char_positive_matrix is not None:
        try:
            cand_char = profile.char_vectorizer.transform([candidate])
            if profile.char_positive_matrix.shape[0] > 0:
                char_raw = float(cosine_similarity(cand_char, profile.char_positive_matrix).max())
            if profile.char_negative_matrix is not None and profile.char_negative_matrix.shape[0] > 0:
                char_neg = _weighted_negative_max(
                    cosine_similarity(cand_char, profile.char_negative_matrix), profile.negative_weights
                )
        except Exception as exc:
            logger.debug("Character lexical similarity failed: %s", exc)

    candidate_terms = _extract_weighted_terms(candidate)
    candidate_term_total = float(sum(candidate_terms.values()) or 1.0)
    term_raw = 0.0
    term_neg = 0.0
    if candidate_terms:
        pos_terms = profile.positive_terms if profile is not None else Counter()
        neg_terms = profile.negative_terms if profile is not None else Counter()
        if pos_terms:
            matched = sum(float(min(weight, pos_terms.get(term, 0))) for term, weight in candidate_terms.items())
            term_raw = matched / candidate_term_total
        if neg_terms:
            neg_matched = sum(float(min(weight, neg_terms.get(term, 0))) for term, weight in candidate_terms.items())
            term_neg = neg_matched / candidate_term_total

    negative_penalty = (word_neg * 0.30) + (char_neg * 0.18) + (term_neg * 0.22)
    score = clamp((word_raw * 0.42) + (char_raw * 0.18) + (term_raw * 0.40) - negative_penalty, 0.0, 1.0)
    return {
        "raw_score": float(score),
        "word_raw": round(float(word_raw), 4),
        "char_raw": round(float(char_raw), 4),
        "term_raw": round(float(term_raw), 4),
        "negative_penalty": round(float(negative_penalty), 4),
    }


def batch_compute_lexical_similarity(
    candidate_texts: dict[str, str],
    profile: LexicalProfile | None,
) -> dict[str, dict]:
    """Batch-compute lexical similarity for all candidates at once.

    Instead of calling compute_lexical_similarity_details per candidate
    (each doing its own transform + cosine_similarity), this transforms
    all candidate texts in one call and computes cosine similarity as a
    single matrix operation — eliminating per-candidate overhead.

    Args:
        candidate_texts: Mapping of candidate key -> text.
        profile: Precomputed LexicalProfile from build_lexical_profile.

    Returns:
        Dict mapping each candidate key to its lexical details dict
        (same shape as compute_lexical_similarity_details output).
    """
    keys = list(candidate_texts.keys())
    texts = [candidate_texts[k] for k in keys]
    n = len(keys)

    # Default result for all candidates
    empty = {"raw_score": 0.0, "word_raw": 0.0, "char_raw": 0.0, "term_raw": 0.0, "negative_penalty": 0.0}
    if not keys or profile is None:
        return {k: dict(empty) for k in keys}

    # --- Batch word TF-IDF cosine similarity ---
    word_raws = [0.0] * n
    word_negs = [0.0] * n
    if profile.word_vectorizer is not None and profile.word_positive_matrix is not None:
        try:
            cand_word_matrix = profile.word_vectorizer.transform(texts)
            if profile.word_positive_matrix.shape[0] > 0:
                # Shape: (n_candidates, n_positive_docs) — take row-wise max
                sim_matrix = cosine_similarity(cand_word_matrix, profile.word_positive_matrix)
                for i in range(n):
                    word_raws[i] = float(sim_matrix[i].max())
            if profile.word_negative_matrix is not None and profile.word_negative_matrix.shape[0] > 0:
                neg_matrix = cosine_similarity(cand_word_matrix, profile.word_negative_matrix)
                for i in range(n):
                    word_negs[i] = _weighted_negative_max(neg_matrix[i], profile.negative_weights)
        except Exception as exc:
            logger.debug("Batch word lexical similarity failed: %s", exc)

    # --- Batch char TF-IDF cosine similarity ---
    char_raws = [0.0] * n
    char_negs = [0.0] * n
    if profile.char_vectorizer is not None and profile.char_positive_matrix is not None:
        try:
            cand_char_matrix = profile.char_vectorizer.transform(texts)
            if profile.char_positive_matrix.shape[0] > 0:
                sim_matrix = cosine_similarity(cand_char_matrix, profile.char_positive_matrix)
                for i in range(n):
                    char_raws[i] = float(sim_matrix[i].max())
            if profile.char_negative_matrix is not None and profile.char_negative_matrix.shape[0] > 0:
                neg_matrix = cosine_similarity(cand_char_matrix, profile.char_negative_matrix)
                for i in range(n):
                    char_negs[i] = _weighted_negative_max(neg_matrix[i], profile.negative_weights)
        except Exception as exc:
            logger.debug("Batch char lexical similarity failed: %s", exc)

    # --- Per-candidate term overlap (lightweight, no sklearn) ---
    pos_terms = profile.positive_terms
    neg_terms = profile.negative_terms
    results: dict[str, dict] = {}
    for i, key in enumerate(keys):
        candidate_terms = _extract_weighted_terms(texts[i])
        candidate_term_total = float(sum(candidate_terms.values()) or 1.0)
        term_raw = 0.0
        term_neg = 0.0
        if candidate_terms:
            if pos_terms:
                matched = sum(float(min(w, pos_terms.get(t, 0))) for t, w in candidate_terms.items())
                term_raw = matched / candidate_term_total
            if neg_terms:
                neg_matched = sum(float(min(w, neg_terms.get(t, 0))) for t, w in candidate_terms.items())
                term_neg = neg_matched / candidate_term_total

        negative_penalty = (word_negs[i] * 0.30) + (char_negs[i] * 0.18) + (term_neg * 0.22)
        score = clamp((word_raws[i] * 0.42) + (char_raws[i] * 0.18) + (term_raw * 0.40) - negative_penalty, 0.0, 1.0)
        results[key] = {
            "raw_score": float(score),
            "word_raw": round(float(word_raws[i]), 4),
            "char_raw": round(float(char_raws[i]), 4),
            "term_raw": round(float(term_raw), 4),
            "negative_penalty": round(float(negative_penalty), 4),
        }

    return results
