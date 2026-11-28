"""TF-IDF and semantic similarity computation for publication discovery.

Uses scikit-learn's TfidfVectorizer and cosine_similarity to find
publications that are textually similar to a user's liked papers.
Also provides topic-overlap scoring for multi-signal recommendations.

Dense semantic similarity reads cached vectors from ``publication_embeddings``.
Heavy vector computation is triggered explicitly through Activity-backed AI
jobs, not from read/scoring helpers.
"""

from __future__ import annotations

import heapq
import logging
import os
import re
import sqlite3
import threading
import time
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

# The similarity calibration lives in `core.scoring_math` — one curve for the
# composite signal, the feedback comparison AND the ranker's atoms. Re-exported
# here because this module is the historical import path (`sim_module.calibrate_
# similarity_score`); it is a re-export, not a second implementation.
from alma.core.author_names import parse_author_names
from alma.core.scoring_math import calibrate_similarity_score  # noqa: F401
from alma.core.sql_helpers import standalone_paper_sql_for_db
from alma.core.vector_blob import cosine_similarity as _cosine_similarity_np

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


def is_available() -> bool:
    """Return True if scikit-learn is installed and similarity features work."""
    return _SKLEARN_AVAILABLE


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
    except sqlite3.OperationalError:
        return False


def _tokenize_lexical_terms(text: str) -> list[str]:
    return [tok for tok in re.split(r"[^a-z0-9]+", str(text or "").lower()) if len(tok) >= 3]


#: Source name of a Hugging Face hub row in the outgoing-call ledger.
HF_HUB_SOURCE = "huggingface_hub"
_hub_calls_logged = False
_hub_calls_lock = threading.Lock()


def _log_hub_calls() -> None:
    """Make every Hugging Face hub request a row in the outgoing-call ledger. Idempotent.

    ``huggingface_hub`` sends through a ``requests`` session from its backend
    factory (``transformers`` and ``adapters`` download through it too). The
    factory is replaced by one that builds the library's own default session
    (read from ``configure_http_backend``'s default, the public way to it) and
    hooks it (``http_sources.log_requests_session_calls``). The network switch
    and the scheduler's admission still decide whether a download starts
    (:meth:`SpecterEmbedder._load_model`).
    """
    global _hub_calls_logged
    with _hub_calls_lock:
        if _hub_calls_logged:
            return
        import inspect

        from huggingface_hub import configure_http_backend

        from alma.core.http_sources import log_requests_session_calls

        default_factory = inspect.signature(configure_http_backend).parameters["backend_factory"].default
        configure_http_backend(
            backend_factory=lambda: log_requests_session_calls(default_factory(), HF_HUB_SOURCE)
        )
        _hub_calls_logged = True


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
) -> LexicalProfile | None:
    """Precompute lexical scorers once for a full candidate-scoring pass."""
    positives = [str(text or "").strip() for text in positive_texts if str(text or "").strip()]
    negatives = [str(text or "").strip() for text in (negative_texts or []) if str(text or "").strip()]
    if not positives:
        return None

    profile = LexicalProfile(positive_texts=positives, negative_texts=negatives)
    for text in positives:
        profile.positive_terms.update(_extract_weighted_terms(text))
    for text in negatives:
        profile.negative_terms.update(_extract_weighted_terms(text))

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


# Sentinel: "caller did not pass a provider → resolve lazily" vs "passed None
# → no provider". Lets the lens-refresh hot loop hoist the subprocess-backed
# `get_active_provider` out of the per-candidate path (it resolves once and
# passes the provider in).
_PROVIDER_UNSET = object()


def compute_topic_overlap(
    user_topics: dict[str, float],
    paper_topics: list[dict[str, float]],
    *,
    conn: sqlite3.Connection | None = None,
    user_topic_embeddings: dict[str, numpy.ndarray | None] | None = None,
    provider: Any = _PROVIDER_UNSET,
) -> float:
    """Compute weighted topic overlap between user preferences and a paper.

    When an embedding provider is available (via ``conn``), unmatched topics
    are compared semantically so that e.g. "Machine Learning" and "Deep
    Learning" still contribute a partial score.

    **Hot-path optimization (D-AUDIT-10, 2026-04-24).** When called inside
    `refresh_lens_recommendations` — once per candidate across potentially
    hundreds of candidates — every candidate re-embedded every user-topic
    term on every call. Even with the module-level LRU cache, the
    `_get_topic_embedding` round-trip per `(term, ut)` pair cost ~0.5 ms
    each, and at O(candidates × unmatched_topics × user_topics) it
    dominated the scoring loop wall time on real libraries. Callers in
    the scoring loop must now **pre-compute user-topic embeddings once
    per refresh** and pass them in via `user_topic_embeddings`; the
    inner loop then does a cheap dict lookup instead of another cache
    probe. Callers outside the scoring loop (tests, ad-hoc scoring)
    can still omit the kwarg and pay the legacy path — the module cache
    keeps it bearable at low call volume.

    Args:
        user_topics: Mapping of ``{topic_name: avg_rating_weight}``.  Positive
            weights indicate preferred topics, negative weights indicate topics
            the user dislikes.
        paper_topics: List of dicts with ``term`` (str) and ``score`` (float)
            representing the paper's topics and their relevance scores.
        conn: Optional DB connection for checking embedding provider availability.
        user_topic_embeddings: Optional pre-computed ``{ut: embedding}``
            dict from a single shared caller-side pass. When supplied,
            the semantic fallback skips `_get_topic_embedding(provider,
            ut)` on every iteration.

    Returns:
        A score between -1 and 1: the preference-weighted share of the PAPER's
        topic mass that matches your profile. 0.0 when nothing matches or the
        inputs are empty; negative when the matches are topics you rated down.
    """
    if not user_topics or not paper_topics:
        return 0.0

    score = 0.0
    # Denominator: the paper's ENTIRE topic mass, matched or not. Normalising by
    # the matched mass instead (the behaviour until 2026-09-06) makes the result
    # `score / |score|` whenever every user weight is positive — i.e. exactly 1.0
    # for any paper sharing a single topic, and 0.0 otherwise. Measured on the
    # dev corpus, that produced 132 papers at 1.0 and 10 at 0.0 out of 142: a
    # boolean wearing the label "topic overlap", in the family carrying the
    # joint-largest weight. Dividing by the whole mass asks the question the
    # name promises — how much of THIS paper is about things you care about —
    # and stays in [-1, 1] because |weight| <= 1.
    total_relevance = 0.0
    unmatched: list[tuple[str, float]] = []  # (term, relevance)

    for t in paper_topics:
        term = (t.get("term") or "").strip().lower()
        relevance = t.get("score", 0.5) or 0.5
        if not term:
            continue
        total_relevance += relevance
        if term in user_topics:
            score += user_topics[term] * relevance
        else:
            unmatched.append((term, relevance))

    # Semantic fallback for unmatched terms.
    #
    # Hot-path vectorisation (2026-04-26 evening): the previous version did a
    # nested Python loop — for every unmatched paper-term, scan every
    # user-topic and call `_cosine_similarity_np`. cProfile of one full lens
    # refresh recorded 4.3 M calls into `_cosine_similarity_np` and 8.6 M
    # calls into `numpy.linalg.norm`, ~30 s of pure overhead per refresh on
    # a real library.
    #
    # Replace with one matmul against a stacked, pre-normalised user-topic
    # matrix per candidate. Build the (n_user, dim) matrix once per refresh
    # by caching it on `user_topic_embeddings` itself (the dict already lives
    # for the duration of the refresh). Each unmatched term then becomes a
    # single dot product into that matrix, and the argmax-with-threshold
    # logic is preserved.
    if unmatched and conn is not None:
        try:
            if provider is _PROVIDER_UNSET:
                from alma.ai.providers import get_active_provider
                provider = get_active_provider(conn)
            if provider is not None:
                local_ut_embs: dict[str, numpy.ndarray | None]
                if user_topic_embeddings is not None:
                    local_ut_embs = user_topic_embeddings
                else:
                    local_ut_embs = {
                        ut: _get_topic_embedding(provider, ut)
                        for ut in user_topics
                    }
                stacked = _get_or_build_user_topic_matrix(local_ut_embs, user_topics)
                if stacked is not None:
                    ut_matrix, ut_weights = stacked
                    # F1: embed every unmatched term in ONE batched forward
                    # before the loop, so each `_get_topic_embedding` below is
                    # a cache hit instead of a single-item SPECTER2 inference.
                    _batch_warm_topic_embeddings(provider, [t for t, _ in unmatched])
                    for term, relevance in unmatched:
                        term_emb = _get_topic_embedding(provider, term)
                        if term_emb is None:
                            continue
                        # Cosine vs every user-topic in one matmul.
                        term_norm = float(np.linalg.norm(term_emb))
                        if term_norm <= 0.0:
                            continue
                        sims = (ut_matrix @ term_emb) / term_norm
                        best_idx = int(np.argmax(sims))
                        best_sim = float(sims[best_idx])
                        if best_sim >= 0.6:
                            best_weight = ut_weights[best_idx]
                            semantic_match = (best_sim - 0.6) / 0.4  # 0→1
                            score += best_weight * relevance * semantic_match
        except Exception:
            pass

    return score / total_relevance if total_relevance > 0 else 0.0


def _get_or_build_user_topic_matrix(
    user_topic_embeddings: dict[str, numpy.ndarray | None],
    user_topics: dict[str, float],
) -> tuple[numpy.ndarray, numpy.ndarray] | None:
    """Return a pre-normalised stacked matrix of user-topic embeddings.

    Cached on the `user_topic_embeddings` dict itself via a magic key so
    subsequent candidates in the same refresh reuse the same matrix
    instead of rebuilding. Returns `(matrix (n, dim) row-normalised,
    weights (n,))` or `None` if no usable embeddings were found.
    """
    if not _NUMPY_AVAILABLE or user_topic_embeddings is None or user_topics is None:
        return None
    cache_key = "__matrix_cache__"
    cached = user_topic_embeddings.get(cache_key) if isinstance(user_topic_embeddings, dict) else None
    if isinstance(cached, tuple) and len(cached) == 2:
        return cached  # type: ignore[return-value]

    rows: list[numpy.ndarray] = []
    weights: list[float] = []
    for ut, weight in user_topics.items():
        emb = user_topic_embeddings.get(ut)
        if emb is None:
            continue
        norm = float(np.linalg.norm(emb))
        if norm <= 0.0:
            continue
        rows.append(np.asarray(emb, dtype=np.float32) / norm)
        weights.append(float(weight))
    if not rows:
        out = None
    else:
        out = (np.stack(rows, axis=0), np.asarray(weights, dtype=np.float32))
    try:
        user_topic_embeddings[cache_key] = out  # type: ignore[assignment]
    except Exception:
        pass
    return out


# Module-level cache for topic term embeddings with size limit.
# Sized to comfortably exceed the distinct-term count of a single lens
# refresh (a few thousand title/abstract word-tokens + curated topics) so
# the per-refresh warm (`_batch_warm_topic_embeddings`) is NOT evicted
# mid-scoring. The old 500-cap thrashed — every cache miss evicted
# freshly-warmed terms, forcing re-embedding and making per-term SPECTER2
# inference the dominant scoring cost (task 19 F1: 4.5k batch-size-1
# forwards, ~96 s/refresh). ~16k × 768 float32 ≈ 50 MB worst case.
_topic_embedding_cache: dict[str, numpy.ndarray | None] = {}
_TOPIC_CACHE_MAX_SIZE = 16384
_topic_cache_model: str | None = None


def _bind_topic_cache(provider) -> None:
    """One cache, one model. A provider change in a live process empties it.

    Vectors of two models differ in size and meaning, so a term cached under
    the previous provider must never reach a matrix built under the next one.
    Binding a model also loads the vectors a previous process saved for it.
    """
    global _topic_cache_model
    model = getattr(provider, "model_name", None)
    if model != _topic_cache_model:
        _topic_embedding_cache.clear()
        _topic_cache_model = model
        if model:
            _load_topic_store(model)


# -- Topic vectors that survive a restart (task 100) -------------------------
# The cache above lives in memory, so after every restart the first searches
# and lens refreshes embedded their topic terms again with local SPECTER2. The
# vectors are saved to one file per model under `<DATA_DIR>/cache/`, float16
# (cosine thresholds of 0.6 do not notice), at most every few minutes and only
# after enough new terms. A file, not a table: a cache must never take the
# database writer, and deleting the file only costs the next warm-up.
_TOPIC_STORE_MIN_NEW_TERMS = 256
_TOPIC_STORE_MIN_INTERVAL_S = 600.0
_topic_store_lock = threading.Lock()

#: One local SPECTER2 load at a time in the process (see ``SpecterEmbedder._load_model``).
_SPECTER_LOAD_LOCK = threading.Lock()
_topic_store_unsaved = 0
_topic_store_saved_at = 0.0


def _topic_store_path(model: str):
    from alma.config import get_data_dir

    slug = re.sub(r"[^A-Za-z0-9._-]+", "_", model).strip("_") or "model"
    return get_data_dir() / "cache" / f"topic-embeddings-{slug}.npz"


def _load_topic_store(model: str) -> None:
    """Fill the in-memory cache from the saved file, if one exists."""
    try:
        path = _topic_store_path(model)
        if not path.is_file():
            return
        with np.load(path, allow_pickle=False) as data:
            terms = data["terms"].tolist()
            vectors = data["vectors"]
        room = _TOPIC_CACHE_MAX_SIZE - len(_topic_embedding_cache)
        for term, vector in list(zip(terms, vectors))[: max(0, room)]:
            _topic_embedding_cache.setdefault(str(term), vector.astype(np.float32))
        logger.info("Loaded %d saved topic vectors for %s", min(len(terms), max(0, room)), model)
    except Exception:
        logger.warning("Saved topic vectors for %s are unreadable; ignoring them", model, exc_info=True)


def _note_new_topic_vectors(count: int) -> None:
    """Save the cache when enough new vectors arrived and the last save is old."""
    global _topic_store_unsaved, _topic_store_saved_at
    model = _topic_cache_model
    if count <= 0 or not model:
        return
    with _topic_store_lock:
        _topic_store_unsaved += count
        now = time.monotonic()
        if (
            _topic_store_unsaved < _TOPIC_STORE_MIN_NEW_TERMS
            or now - _topic_store_saved_at < _TOPIC_STORE_MIN_INTERVAL_S
        ):
            return
        _topic_store_unsaved = 0
        _topic_store_saved_at = now
    _save_topic_store(model)


def _save_topic_store(model: str) -> None:
    """Write the cached vectors of ``model`` atomically (temp file + rename)."""
    snapshot = [(term, vec) for term, vec in list(_topic_embedding_cache.items()) if vec is not None]
    if not snapshot:
        return
    try:
        path = _topic_store_path(model)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + ".tmp.npz")
        np.savez(
            tmp,
            terms=np.array([term for term, _ in snapshot], dtype=str),
            vectors=np.stack([vec for _, vec in snapshot]).astype(np.float16),
        )
        os.replace(tmp, path)
    except Exception:
        logger.warning("Could not save topic vectors for %s", model, exc_info=True)


def _get_topic_embedding(provider, term: str) -> numpy.ndarray | None:
    """Get or compute embedding for a topic term, using module-level cache."""
    _bind_topic_cache(provider)
    if term in _topic_embedding_cache:
        return _topic_embedding_cache[term]
    # Evict oldest entries when cache is full
    if len(_topic_embedding_cache) >= _TOPIC_CACHE_MAX_SIZE:
        # Remove first ~20% of entries (dict preserves insertion order)
        to_remove = list(_topic_embedding_cache.keys())[: _TOPIC_CACHE_MAX_SIZE // 5]
        for k in to_remove:
            del _topic_embedding_cache[k]
    try:
        embeddings = provider.embed([term])
        if embeddings and embeddings[0]:
            emb = np.array(embeddings[0], dtype=np.float32)
            _topic_embedding_cache[term] = emb
            _note_new_topic_vectors(1)
            return emb
    except Exception:
        pass
    _topic_embedding_cache[term] = None
    return None


def _batch_warm_topic_embeddings(provider, terms: list[str]) -> None:
    """Embed every not-yet-cached term in as few provider calls as possible.

    `compute_topic_overlap`'s semantic fallback otherwise embeds each
    unmatched term one at a time (`_get_topic_embedding` →
    ``provider.embed([term])`` = one SPECTER2 forward per term). For
    candidates with no curated topics — which fall back to title/abstract
    word-tokens — that is ~80 single-item forwards per candidate and was
    the dominant lens-refresh scoring cost (task 19 F1). Embedding the
    whole batch in one forward collapses that to ~1 forward per candidate,
    and far fewer once the module cache warms across candidates.

    Writes directly to the module cache (bypassing the per-miss eviction in
    `_get_topic_embedding`), so it trims first to keep the cache bounded
    across a long-lived process.
    """
    if provider is None:
        return
    _bind_topic_cache(provider)
    seen: set[str] = set()
    pending: list[str] = []
    for term in terms:
        if term and term not in _topic_embedding_cache and term not in seen:
            seen.add(term)
            pending.append(term)
    if not pending:
        return
    # Keep the cache bounded — the warm path writes directly, so enforce the
    # cap here the way `_get_topic_embedding` does on its miss path.
    overflow = len(_topic_embedding_cache) + len(pending) - _TOPIC_CACHE_MAX_SIZE
    if overflow > 0:
        for stale_key in list(_topic_embedding_cache.keys())[:overflow]:
            del _topic_embedding_cache[stale_key]
    for chunk_start in range(0, len(pending), 256):
        chunk = pending[chunk_start:chunk_start + 256]
        try:
            embeddings = provider.embed(chunk)
        except Exception:
            embeddings = []
        if not embeddings:
            for term in chunk:
                _topic_embedding_cache[term] = None
            continue
        added = 0
        for term, vec in zip(chunk, embeddings):
            if vec:
                try:
                    _topic_embedding_cache[term] = np.array(vec, dtype=np.float32)
                    added += 1
                except Exception:
                    _topic_embedding_cache[term] = None
            else:
                _topic_embedding_cache[term] = None
        _note_new_topic_vectors(added)


class SpecterEmbedder:
    """Lazy-loading local SPECTER2 embedder using a named adapter."""

    _instance: SpecterEmbedder | None = None
    _model = None
    _tokenizer = None
    _torch = None
    _device: str = "cpu"
    MODEL_NAME = "allenai/specter2_base"
    ADAPTER_NAME = "allenai/specter2"
    ADHOC_QUERY_ADAPTER_NAME = "allenai/specter2_adhoc_query"
    EMBEDDING_DIM = 768

    def __init__(
        self,
        model_name: str = "allenai/specter2_base",
        embedding_dim: int = 768,
        max_length: int = 512,
        adapter_name: str = "allenai/specter2",
        adapter_key: str = "specter2",
    ) -> None:
        self._model_name = model_name
        self._embedding_dim = embedding_dim
        self._max_length = max_length
        self._adapter_name = adapter_name
        self._adapter_key = adapter_key

    @classmethod
    def get_instance(
        cls,
        model_name: str = "allenai/specter2_base",
        embedding_dim: int = 768,
        max_length: int = 512,
        adapter_name: str = "allenai/specter2",
        adapter_key: str = "specter2",
    ) -> SpecterEmbedder:
        """Return the singleton SpecterEmbedder, recreating if config changed.

        Refuses in light mode: every path into local SPECTER2 passes here, so
        no caller can run AI with light mode on by forgetting a gate.
        """
        from alma.core.compute_profile import LightModeError, is_light

        if is_light():
            raise LightModeError("Local SPECTER2 does not run in light mode")
        if (
            cls._instance is None
            or cls._instance._model_name != model_name
            or cls._instance._adapter_name != adapter_name
            or cls._instance._adapter_key != adapter_key
            or cls._instance._max_length != max_length
        ):
            if cls._instance is not None:
                logger.info(
                    "SPECTER2 config changed from %s/%s to %s/%s; reloading",
                    cls._instance._model_name,
                    cls._instance._adapter_name,
                    model_name,
                    adapter_name,
                )
                cls._instance._model = None
                cls._instance._tokenizer = None
            cls._instance = cls(
                model_name=model_name,
                embedding_dim=embedding_dim,
                max_length=max_length,
                adapter_name=adapter_name,
                adapter_key=adapter_key,
            )
            cls.MODEL_NAME = model_name
            cls.EMBEDDING_DIM = embedding_dim
        return cls._instance

    def _resolve_device(self) -> str:
        """Prefer NVIDIA CUDA when available; otherwise use CPU."""
        try:
            import torch

            if torch.cuda.is_available():
                return "cuda"
        except Exception:
            pass
        return "cpu"

    def _load_model(self):
        """Return ``(model, tokenizer, torch)``, loading them once per process.

        One load at a time, process-wide (ledger 106 step 3b): transformers
        builds the modules on the meta device through a process-wide patch, so
        two first-use loads at once (two vector jobs starting together) failed
        with "Cannot copy out of meta tensor; no data!" (3 of 3 tries; one load
        alone works). A load that waited on the lock reuses the loaded model.
        """
        if self._model is None or self._tokenizer is None:
            with _SPECTER_LOAD_LOCK:
                if self._model is None or self._tokenizer is None:
                    self._load_model_once()
        return self._model, self._tokenizer, self._torch

    def _load_model_once(self) -> None:
        """Load SPECTER2 base and the configured adapter (the caller holds the lock).

        The local cache is read first, with no hub request: py-spy (ledger 108
        step 5) caught every load of a fully cached model asking the Hugging Face
        hub anyway (etag HEADs, a safetensors probe, the adapter's revision),
        whatever ALMa's network switch said, and retrying each refused request
        with backoff. Only a model that is not fully cached is downloaded, and a
        download is outbound traffic, so it passes the network policy first: with
        network access off the load ends in a logged
        ``NetworkAccessDisabledError``, never a silent fallback. In an operation
        nobody asked for at that moment (the clock and the chains it starts) the
        download also needs the scheduler's admission, and the operation logs the
        download or the refusal (``scheduler.admit_operation_download``).
        """
        try:
            import adapters  # noqa: F401
            import torch
            import transformers  # noqa: F401
        except ImportError as exc:
            raise RuntimeError(
                "Local SPECTER2 requires `adapters`, `transformers`, `torch`, and `numpy`. "
                "Install `adapters` in the selected AI environment and retry."
            ) from exc

        if not _NUMPY_AVAILABLE:
            raise RuntimeError("Local SPECTER2 requires numpy")

        from alma.api.scheduler import admit_operation_download
        from alma.core.network_policy import NetworkAccessDisabledError, require_network_access

        try:
            tokenizer, model = self._load_pretrained(local_files_only=True)
            source = "local model cache"
        except OSError as cache_miss:
            # Not (fully) cached: only a download can load it.
            try:
                require_network_access("Hugging Face model hub")
            except NetworkAccessDisabledError:
                logger.error(
                    "Local SPECTER2 (%s, adapter %s) is not in the local model cache and "
                    "network access is disabled, so it was not downloaded: %s",
                    self._model_name,
                    self._adapter_name,
                    cache_miss,
                )
                raise
            # Raises UnattendedNetworkRefusedError (logged in the operation)
            # when the operation was not asked for and may not go online.
            admit_operation_download(f"Local SPECTER2 model {self._model_name} (adapter {self._adapter_name})")
            logger.info(
                "Local SPECTER2 (%s, adapter %s) is not in the local model cache (%s); "
                "downloading it from the Hugging Face hub",
                self._model_name,
                self._adapter_name,
                cache_miss,
            )
            tokenizer, model = self._load_pretrained(local_files_only=False)
            source = "Hugging Face hub"

        device = self._resolve_device()
        model.to(device)
        model.eval()
        self._device = device
        self._torch = torch
        self._tokenizer = tokenizer
        self._model = model
        logger.info(
            "Local SPECTER2 (%s, adapter %s) loaded from the %s on %s",
            self._model_name,
            self._adapter_name,
            source,
            device,
        )

    def _load_pretrained(self, *, local_files_only: bool):
        """Return ``(tokenizer, model)`` with the adapter active, cache-only or not.

        Raises ``OSError`` when ``local_files_only`` and a file is not cached.
        The adapter is resolved to its snapshot folder and loaded from that
        path: ``adapters`` drops ``local_files_only`` on its own hub lookup
        (``pull_from_hf_model_hub`` calls ``snapshot_download`` without it), so
        a repo id there always asks the hub. It is resolved first because it is
        the cheapest file to miss. Every hub request is a row in the
        outgoing-call ledger (:func:`_log_hub_calls`).
        """
        from adapters import AutoAdapterModel
        from huggingface_hub import snapshot_download
        from transformers import AutoTokenizer

        _log_hub_calls()
        adapter_dir = snapshot_download(self._adapter_name, local_files_only=local_files_only)
        tokenizer = AutoTokenizer.from_pretrained(self._model_name, local_files_only=local_files_only)
        model = AutoAdapterModel.from_pretrained(self._model_name, local_files_only=local_files_only)
        model.load_adapter(adapter_dir, load_as=self._adapter_key, set_active=True)
        model.set_active_adapters(self._adapter_key)
        active = model.active_adapters
        if active is None or self._adapter_key not in str(active):
            # Without the adapter the base model gives vectors that are not
            # S2's `specter_v2`: refuse loudly instead of storing them.
            raise RuntimeError(
                f"Local SPECTER2 adapter {self._adapter_name} is not active after loading "
                f"(active adapters: {active!r})"
            )
        return tokenizer, model

    @property
    def device(self) -> str:
        """Return the currently selected compute device."""
        _ = self._load_model()
        return self._device

    def encode(self, texts: list[str]) -> numpy.ndarray:
        """Encode texts to SPECTER2 vectors using [CLS] pooling."""
        model, tokenizer, torch = self._load_model()
        cleaned = [str(text or "").strip() or "empty" for text in texts]
        batch = tokenizer(
            cleaned,
            padding=True,
            truncation=True,
            max_length=self._max_length,
            return_tensors="pt",
        )
        batch = {key: value.to(self._device) for key, value in batch.items()}
        with torch.no_grad():
            outputs = model(**batch)
            vectors = outputs.last_hidden_state[:, 0, :].detach().cpu().numpy()
        return np.asarray(vectors, dtype=np.float32)

    def encode_single(self, text: str) -> numpy.ndarray:
        """Encode a single text string."""
        return self.encode([text])[0]


def _normalize_embedding_vector(vec: numpy.ndarray | None) -> numpy.ndarray | None:
    if vec is None:
        return None
    try:
        norm = float(np.linalg.norm(vec))
    except Exception:
        return None
    if not np.isfinite(norm) or norm <= 0.0:
        return None
    return (vec / norm).astype(np.float32)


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


def prepare_query_text(
    query: str,
    *,
    max_tokens: int = 256,
    query_prefix: str = "",
) -> str:
    """Prepare a search query for embedding with optional instruction prefix."""
    query = (query or "").strip()
    prefix = query_prefix
    char_budget = max_tokens * 4 - 20 - len(prefix)
    if len(query) > char_budget:
        query = query[:char_budget].rsplit(" ", 1)[0]
    return f"{prefix}{query}" if prefix else query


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
    except sqlite3.OperationalError:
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
    from alma.discovery.defaults import DISCOVERY_SETTINGS_DEFAULTS

    try:
        row = conn.execute(
            "SELECT value FROM discovery_settings WHERE key = 'embedding_model'"
        ).fetchone()
    except sqlite3.OperationalError:
        row = None
    raw = ""
    if row is not None:
        raw = str(row["value"] or "").strip()
    if not raw:
        raw = DISCOVERY_SETTINGS_DEFAULTS["embedding_model"]
    return raw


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
    ``title``, and optionally ``abstract``.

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
    for pub in pubs:
        embedding = get_cached_embedding(pub["id"], conn)
        if embedding is not None:
            embeddings.append(embedding)

    if not embeddings:
        return None

    # Filter to the modal dim so a single legacy-fp32 row (decoded
    # by `get_cached_embedding` to twice the canonical dim) doesn't
    # crash the np.stack with a shape mismatch.
    from collections import Counter
    dims = Counter(int(v.shape[0]) for v in embeddings)
    target_dim = dims.most_common(1)[0][0]
    aligned = [v for v in embeddings if int(v.shape[0]) == target_dim]
    if not aligned:
        return None
    return np.mean(np.stack(aligned), axis=0)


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
    limit: int = 12,
) -> list[numpy.ndarray]:
    """The exemplars a candidate's ``exemplar`` similarity is measured against.

    Until 2026-09-06 these were simply the first ``limit`` publications in
    list order — the most recently added — so a lens whose branches differ in
    age could carry a whole theme with no exemplar at all, and candidates near
    it earned semantic credit only from the lens-wide centroid, which sits
    between the themes. Now the exemplars are chosen to cover the seed set
    (:func:`select_representatives`), from every publication in the list.
    One rule, used by lens scoring and by the calibration build alike.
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
            pool.append(normalized)
    return select_representatives(pool, max(1, int(limit or 12)))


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
    cand = numpy.asarray(candidate_embedding, dtype=numpy.float32)
    norm = float(numpy.linalg.norm(cand))
    if norm <= 0.0:
        return 0.0
    cand = cand / norm
    positive = calibrate_similarity_score(
        _cosine_similarity_np(cand, positive_centroid), points
    )
    if negative_centroid is None:
        return max(-1.0, min(1.0, 2.0 * positive - 1.0))
    negative = calibrate_similarity_score(
        _cosine_similarity_np(cand, negative_centroid), points
    )
    return max(-1.0, min(1.0, positive - negative))


def compute_semantic_similarity_details(
    *,
    candidate_embedding: numpy.ndarray | None = None,
    positive_centroid: numpy.ndarray | None,
    negative_centroid: numpy.ndarray | None = None,
    positive_examples: list[numpy.ndarray] | None = None,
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
            "positive_exemplar_raw": 0.0,
            "negative_centroid_raw": 0.0,
            "negative_exemplar_raw": 0.0,
            "candidate_embedding_ready": False,
        }

    normalized_candidate = _normalize_embedding_vector(candidate_embedding)

    if normalized_candidate is None:
        return {
            "raw_score": 0.0,
            "positive_centroid_raw": 0.0,
            "positive_exemplar_raw": 0.0,
            "negative_centroid_raw": 0.0,
            "negative_exemplar_raw": 0.0,
            "candidate_embedding_ready": False,
        }

    pos_centroid = _normalize_embedding_vector(positive_centroid)
    neg_centroid = _normalize_embedding_vector(negative_centroid)
    positive_exemplars = [
        normalized
        for normalized in (_normalize_embedding_vector(vec) for vec in (positive_examples or []))
        if normalized is not None
    ]
    negative_exemplars = [
        normalized
        for normalized in (_normalize_embedding_vector(vec) for vec in (negative_examples or []))
        if normalized is not None
    ]

    centroid_raw = _cosine_similarity_np(normalized_candidate, pos_centroid) if pos_centroid is not None else 0.0
    exemplar_raw = max((_cosine_similarity_np(normalized_candidate, vec) for vec in positive_exemplars), default=0.0)
    neg_centroid_raw = _cosine_similarity_np(normalized_candidate, neg_centroid) if neg_centroid is not None else 0.0
    neg_exemplar_raw = max((_cosine_similarity_np(normalized_candidate, vec) for vec in negative_exemplars), default=0.0)

    positive_signal = max(exemplar_raw, (centroid_raw * 0.35) + (exemplar_raw * 0.65))
    positive_support = min(centroid_raw, exemplar_raw)
    negative_signal = max(neg_exemplar_raw, (neg_centroid_raw * 0.55) + (neg_exemplar_raw * 0.45))
    raw_score = max(
        0.0,
        min(1.0, positive_signal + (positive_support * 0.12) - (0.38 * negative_signal)),
    )

    return {
        "raw_score": float(raw_score),
        "positive_centroid_raw": round(float(centroid_raw), 4),
        "positive_exemplar_raw": round(float(exemplar_raw), 4),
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
                word_neg = float(cosine_similarity(cand_word, profile.word_negative_matrix).max())
        except Exception as exc:
            logger.debug("Word lexical similarity failed: %s", exc)

    if profile is not None and profile.char_vectorizer is not None and profile.char_positive_matrix is not None:
        try:
            cand_char = profile.char_vectorizer.transform([candidate])
            if profile.char_positive_matrix.shape[0] > 0:
                char_raw = float(cosine_similarity(cand_char, profile.char_positive_matrix).max())
            if profile.char_negative_matrix is not None and profile.char_negative_matrix.shape[0] > 0:
                char_neg = float(cosine_similarity(cand_char, profile.char_negative_matrix).max())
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
    score = max(0.0, min(1.0, (word_raw * 0.42) + (char_raw * 0.18) + (term_raw * 0.40) - negative_penalty))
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
                    word_negs[i] = float(neg_matrix[i].max())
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
                    char_negs[i] = float(neg_matrix[i].max())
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
        score = max(0.0, min(1.0, (word_raws[i] * 0.42) + (char_raws[i] * 0.18) + (term_raw * 0.40) - negative_penalty))
        results[key] = {
            "raw_score": float(score),
            "word_raw": round(float(word_raws[i]), 4),
            "char_raw": round(float(char_raws[i]), 4),
            "term_raw": round(float(term_raw), 4),
            "negative_penalty": round(float(negative_penalty), 4),
        }

    return results
