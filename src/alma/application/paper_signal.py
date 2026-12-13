"""Composite paper-signal score — blends every local signal we have.

Used anywhere we need a single "how strong is this paper as a signal
right now" number. Today that's seed selection for the D12 network
author-suggestion buckets; the same helper is reusable from Discovery
lens seeding.

Design rationale (2026-04-24):
  - A verdict alone is too discrete and misses every paper a user
    hasn't judged yet. The composite lifts unjudged papers that still
    look strong on topic / embedding / author signals.
  - Every component is independent and normalized to [0, 1]. When a
    component is missing (no vector, unrated, no publication date)
    its weight is redistributed proportionally to present components
    — so an unrated paper with a good embedding + strong topic
    alignment still scores well, rather than being zeroed out.
  - Weights are `PAPER_SIGNAL_WEIGHTS` below.

Signals blended:
  topic_alignment — mean of library topic-weights over paper's topics
  embedding_sim   — cos(paper_vec, library_centroid), [-1,1]→[0,1]
  author_alignment— max cos(author_centroid, library_centroid) over
                    this paper's authors that have cached centroids
  feedback_events — the paper's one current verdict (`load_paper_verdicts`:
                    its events, else its stored rating, else a legacy
                    recommendation action), [-1,1]→[0,1]; absent when the
                    paper has none. The composite reads the rating only
                    through this part, so it counts once.
  recency         — half-life decay over publication_date (2yr)
"""

from __future__ import annotations

import logging
import sqlite3
import threading
from dataclasses import dataclass, field
from datetime import datetime, timezone

from alma.application.signal_projection import load_paper_verdicts
from alma.core.scoring_math import age_decay, clamp, redistributed_composite
from alma.core.sql_helpers import (
    IN_ID_LIST,
    id_list,
    is_missing_table,
    standalone_paper_sql,
    taste_paper_sql,
)
from alma.core.time import utcnow_aware

logger = logging.getLogger(__name__)


# -- weights ----------------------------------------------------------
# The D12 paper-signal composite: the share of each component in a paper's
# signal. Used wherever one "how strong is this paper as a signal right now"
# number is needed (seed selection for network author suggestions, the Library
# signal score). A missing component's weight goes to the present ones, so a
# paper without a vector still scores.
PAPER_SIGNAL_WEIGHTS: dict[str, float] = {
    "topic_alignment": 0.20,
    "embedding_sim": 0.25,
    "author_alignment": 0.15,
    "feedback_events": 0.30,
    "recency": 0.10,
}
_COMPONENT_NAMES: tuple[str, ...] = tuple(PAPER_SIGNAL_WEIGHTS)

_RECENCY_HALF_LIFE_DAYS = 730.0  # ~2 years
_FEEDBACK_SATURATION = 1.0  # a fresh Love (one verdict at full strength) reads 1.0
_POSITIVE_EVENTS = {"love", "like", "add", "reaction_positive", "swipe_right", "triage_pick"}
_NEGATIVE_EVENTS = {"dislike", "remove", "reaction_negative", "swipe_left"}


# -- library state (shared across a batch of papers) ------------------

@dataclass
class LibraryState:
    """Snapshot of library-level features used by `score_papers_batch`.

    Recomputed once per "refresh pass" — not per paper. Carrying a
    numpy array in a dataclass is fine because we only hold one
    reference per scoring call.
    """

    model: str = ""
    centroid: object | None = None  # numpy.ndarray | None
    topic_weights: dict[str, float] = field(default_factory=dict)
    author_centroid_sim: dict[str, float] = field(
        default_factory=dict
    )  # openalex_id (lowercased) → cos(centroid, lib_centroid)

    def has_embeddings(self) -> bool:
        return self.centroid is not None

    def has_topics(self) -> bool:
        return bool(self.topic_weights)

    def has_author_centroids(self) -> bool:
        return bool(self.author_centroid_sim)


def load_library_state(db: sqlite3.Connection) -> LibraryState:
    """Compute the library-level snapshot once per refresh pass."""

    state = LibraryState()
    try:
        from alma.discovery.similarity import get_active_embedding_model

        state.model = get_active_embedding_model(db) or ""
    except Exception:
        logger.debug("active embedding model unavailable", exc_info=True)
        state.model = ""

    state.centroid = _load_library_centroid(db, state.model)
    state.topic_weights = _load_library_topic_weights(db)

    if state.centroid is not None:
        state.author_centroid_sim = _load_author_centroid_similarities(
            db, state.model, state.centroid
        )
    return state


def _load_library_centroid(db: sqlite3.Connection, model: str):
    """Mean active-model SPECTER2 vector over Library papers."""

    if not model:
        return None
    try:
        import numpy as np
    except ImportError:
        return None
    try:
        rows = db.execute(
            f"""
            SELECT pe.embedding AS embedding
            FROM publication_embeddings pe
            JOIN papers p ON p.id = pe.paper_id
            WHERE {taste_paper_sql('p')} AND pe.model = ?
              AND {standalone_paper_sql('p')}
            """,
            (model,),
        ).fetchall()
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
        return None
    from alma.core.vector_blob import decode_vectors_uniform

    # Use the uniform-dim decoder so any legacy float32 row gets
    # auto-rescued at the byte-length boundary and any genuinely
    # mismatched row is dropped instead of crashing the np.stack.
    matrix, _ = decode_vectors_uniform(row["embedding"] for row in rows)
    if matrix.size == 0:
        return None
    centroid = np.mean(matrix, axis=0)
    norm = float(np.linalg.norm(centroid))
    if norm <= 0.0:
        return None
    return (centroid / norm).astype(np.float32)


def _load_library_topic_weights(db: sqlite3.Connection) -> dict[str, float]:
    """L1-normalized `{term: weight}` over Library papers' topics."""

    try:
        rows = db.execute(
            f"""
            SELECT pt.term AS term, SUM(COALESCE(pt.score, 0)) AS w
            FROM publication_topics pt
            JOIN papers p ON p.id = pt.paper_id
            WHERE {taste_paper_sql('p')} AND COALESCE(pt.term, '') <> ''
              AND {standalone_paper_sql('p')}
            GROUP BY pt.term
            """
        ).fetchall()
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
        return {}
    raw: dict[str, float] = {}
    total = 0.0
    for row in rows:
        term = str(row["term"] or "").strip().lower()
        weight = float(row["w"] or 0.0)
        if not term or weight <= 0.0:
            continue
        raw[term] = weight
        total += weight
    if total <= 0.0:
        return {}
    return {term: w / total for term, w in raw.items()}


def _load_author_centroid_similarities(
    db: sqlite3.Connection,
    model: str,
    lib_centroid,
) -> dict[str, float]:
    """Pre-compute cos(author_centroid, lib_centroid) for every cached author.

    Reads `author_centroids` (populated by the backfill job) and
    returns the cosine similarity so the per-paper hot loop only does
    dictionary lookups.
    """

    try:
        import numpy as np
    except ImportError:
        return {}
    try:
        rows = db.execute(
            """
            SELECT author_openalex_id AS oid, centroid_blob AS blob
            FROM author_centroids
            WHERE model = ?
            """,
            (model,),
        ).fetchall()
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
        return {}
    from alma.core.vector_blob import decode_vector

    # We know the canonical dim — it's whatever the library centroid
    # came back at. Pass it through so legacy float32 author-centroid
    # blobs (written before commit 918e5fc) decode correctly at the
    # byte-length boundary instead of crashing np.dot with a phantom
    # 2× dimension. Anything still wrong-shape is skipped with a
    # debug log.
    expected_dim = int(lib_centroid.shape[0])
    out: dict[str, float] = {}
    for row in rows:
        oid = str(row["oid"] or "").strip().lower()
        blob = row["blob"]
        if not oid or not blob:
            continue
        try:
            vec = decode_vector(blob, expected_dim=expected_dim)
        except ValueError as exc:
            # A blob of a length no vector has: this author has no centroid signal.
            logger.warning("Author %s: stored centroid unreadable, skipped: %s", oid, exc)
            continue
        if vec.shape[0] != expected_dim:
            logger.debug(
                "skipping author centroid for %s: dim %d != lib dim %d",
                oid, vec.shape[0], expected_dim,
            )
            continue
        norm = float(np.linalg.norm(vec))
        if norm <= 0.0:
            continue
        vec = vec / norm
        sim = float(np.dot(lib_centroid, vec))  # both unit-normed
        out[oid] = (sim + 1.0) / 2.0  # map [-1, 1] → [0, 1]
    return out


# -- scoring ----------------------------------------------------------

def score_papers_batch(
    db: sqlite3.Connection,
    paper_ids: list[str],
    state: LibraryState | None = None,
    *,
    now: datetime | None = None,
) -> dict[str, float]:
    """Composite paper-signal score for each id in `paper_ids`.

    Returns a dict `{paper_id: score in [0, 1]}`. Papers not found in
    the DB are silently dropped from the returned map (caller can
    default missing entries to 0).

    Batched to avoid N+1 DB round trips: one query per data source
    (papers, embeddings, topics, authors, feedback_events), joined in
    Python by paper_id.
    """

    if not paper_ids:
        return {}
    if state is None:
        state = load_library_state(db)
    if now is None:
        now = utcnow_aware()
    weights = PAPER_SIGNAL_WEIGHTS

    try:
        import numpy as np
    except ImportError:
        np = None  # type: ignore[assignment]

    ids_param = id_list(paper_ids)

    # --- papers: publication_date ----------------------------------
    try:
        rows = db.execute(
            f"""
            SELECT id, publication_date
            FROM papers
            WHERE id {IN_ID_LIST}
              AND {standalone_paper_sql('papers')}
            """,
            (ids_param,),
        ).fetchall()
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
        return {}
    paper_meta: dict[str, dict] = {}
    for row in rows:
        paper_meta[str(row["id"])] = {
            "publication_date": str(row["publication_date"] or "") or None,
        }
    if not paper_meta:
        return {}

    # --- embeddings --------------------------------------------------
    embed_sim: dict[str, float] = {}
    if state.has_embeddings() and np is not None:
        try:
            emb_rows = db.execute(
                f"""
                SELECT pe.paper_id, pe.embedding
                FROM publication_embeddings pe
                JOIN papers p ON p.id = pe.paper_id
                WHERE pe.model = ?
                  AND pe.paper_id {IN_ID_LIST}
                  AND {standalone_paper_sql('p')}
                """,
                (state.model, ids_param),
            ).fetchall()
        except sqlite3.OperationalError as exc:
            if not is_missing_table(exc):
                raise
            emb_rows = []
        from alma.core.vector_blob import decode_vector
        for row in emb_rows:
            blob = row["embedding"]
            if not blob:
                continue
            vec = decode_vector(blob)
            norm = float(np.linalg.norm(vec))
            if norm <= 0.0:
                continue
            vec = vec / norm
            sim = float(np.dot(state.centroid, vec))
            embed_sim[str(row["paper_id"])] = (sim + 1.0) / 2.0

    # --- topic alignment ---------------------------------------------
    topic_align: dict[str, float] = {}
    if state.has_topics():
        try:
            topic_rows = db.execute(
                f"""
                SELECT paper_id, term, COALESCE(score, 0) AS score
                FROM publication_topics
                WHERE paper_id {IN_ID_LIST}
                """,
                (ids_param,),
            ).fetchall()
        except sqlite3.OperationalError as exc:
            if not is_missing_table(exc):
                raise
            topic_rows = []
        by_paper: dict[str, list[tuple[str, float]]] = {}
        for row in topic_rows:
            pid = str(row["paper_id"])
            term = str(row["term"] or "").strip().lower()
            if not term:
                continue
            by_paper.setdefault(pid, []).append((term, float(row["score"] or 0.0)))
        for pid, pairs in by_paper.items():
            # Weighted mean of library_weights[term] using each topic's
            # own score as the weighting — a topic the paper is tagged
            # with at score 0.9 counts more than one at 0.2.
            total_w = sum(max(0.0, score) for _, score in pairs)
            if total_w <= 0.0:
                continue
            num = 0.0
            for term, score in pairs:
                num += state.topic_weights.get(term, 0.0) * max(0.0, score)
            alignment = num / total_w
            # Library-weight values are probabilities (they sum to 1),
            # so alignment is typically small. Scale into a usable
            # range by comparing to the top-percentile weight.
            top_ref = max(state.topic_weights.values(), default=0.0) or 1.0
            topic_align[pid] = clamp(alignment / top_ref, 0.0, 1.0)

    # --- author alignment --------------------------------------------
    author_align: dict[str, float] = {}
    if state.has_author_centroids():
        try:
            pa_rows = db.execute(
                f"""
                SELECT paper_id, lower(trim(openalex_id)) AS oid
                FROM publication_authors
                WHERE paper_id {IN_ID_LIST}
                  AND COALESCE(TRIM(openalex_id), '') <> ''
                """,
                (ids_param,),
            ).fetchall()
        except sqlite3.OperationalError as exc:
            if not is_missing_table(exc):
                raise
            pa_rows = []
        for row in pa_rows:
            pid = str(row["paper_id"])
            oid = str(row["oid"] or "")
            sim = state.author_centroid_sim.get(oid)
            if sim is None:
                continue
            prev = author_align.get(pid, 0.0)
            if sim > prev:
                author_align[pid] = sim

    # --- feedback_events ---------------------------------------------
    # One verdict per paper, the rule `compute_paper_signal_map` uses.
    verdicts = load_paper_verdicts(db, paper_ids=paper_ids)

    # --- assemble per-paper -----------------------------------------
    results: dict[str, float] = {}
    for pid, meta in paper_meta.items():
        components: dict[str, float] = {n: 0.0 for n in _COMPONENT_NAMES}
        present: dict[str, bool] = {n: False for n in _COMPONENT_NAMES}

        if pid in topic_align:
            components["topic_alignment"] = topic_align[pid]
            present["topic_alignment"] = True

        if pid in embed_sim:
            components["embedding_sim"] = embed_sim[pid]
            present["embedding_sim"] = True

        if pid in author_align:
            components["author_alignment"] = author_align[pid]
            present["author_alignment"] = True

        if pid in verdicts:
            raw = verdicts[pid] / _FEEDBACK_SATURATION
            components["feedback_events"] = clamp((raw + 1.0) / 2.0, 0.0, 1.0)
            present["feedback_events"] = True

        if meta["publication_date"]:
            age = _days_since(meta["publication_date"], now)
            if age is not None and age >= 0:
                components["recency"] = age_decay(age, half_life_days=_RECENCY_HALF_LIFE_DAYS)
                present["recency"] = True

        if not any(present.values()):
            results[pid] = 0.0
            continue
        results[pid] = redistributed_composite(components, present, weights, _COMPONENT_NAMES)

    return results


# -- helpers ----------------------------------------------------------

def _days_since(ts: str | None, now: datetime) -> float | None:
    """Return days between `ts` (ISO-ish) and `now`; None if unparseable."""

    if not ts:
        return None
    raw = str(ts).strip()
    if not raw:
        return None
    for fmt in ("%Y-%m-%dT%H:%M:%S.%f%z", "%Y-%m-%dT%H:%M:%S%z",
                "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            parsed = datetime.strptime(raw, fmt)
            break
        except ValueError:
            continue
    else:
        # SQLite's default "YYYY-MM-DD HH:MM:SS" may miss tz; fall back
        # to fromisoformat which is permissive in Py 3.11+.
        try:
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError:
            return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    delta = now - parsed
    return delta.total_seconds() / 86400.0


def recompute_library_signal_scores(
    db: sqlite3.Connection,
    *,
    only_missing: bool = False,
) -> int:
    """Persist ``papers.global_signal_score`` for saved Library rows.

    The paper_signal composite is a LIBRARY-WIDE derived cache: one paper's
    save or rating shifts the library centroid + topic weights, so every row's
    score can move. This is the single canonical writer of the column.

    It runs OFF the read path (43.2) and off every request: its one home is
    the local job ``library_signal_refresh`` (:func:`refresh_library_signal`),
    which converges it after saves, ratings, feedback and embedding/centroid
    fills. A whole-Library rescore takes seconds, too long for a request;
    `tests/test_library_signal_rescore.py` keeps it out of requests. A compute or write failure raises: the job ends failed
    with the reason instead of a debug line.

    ``only_missing=True`` scores just never-computed rows (cheap fill for a
    freshly-saved paper); the default full recompute is for input-changing
    mutations + maintenance.

    Compute is CPU-only (no network) and runs BEFORE the write window, so the
    writer gate is never held across it (write-discipline rule #2). Returns the
    number of rows written.
    """
    from alma.core.db_write import write_in_timed_sections

    where = f"status = 'library' AND {standalone_paper_sql('papers')}"
    if only_missing:
        where += " AND COALESCE(global_signal_score, 0) = 0"
    try:
        pending_rows = db.execute(f"SELECT id, global_signal_score FROM papers WHERE {where}").fetchall()
    except sqlite3.OperationalError as exc:
        logger.debug("signal recompute skipped (schema): %s", exc)
        return 0
    stored = {str(r["id"]): r["global_signal_score"] for r in pending_rows}
    if not stored:
        return 0

    # Gather + score outside any write window (no gate held across compute).
    state = load_library_state(db)
    scores = score_papers_batch(db, list(stored), state)
    if not scores:
        return 0

    # Only rows whose score moved are written, in short gated sections, so a
    # rescore of the whole Library never holds the writer gate as one unit.
    updates = []
    for pid, old in stored.items():
        new = float(scores.get(pid, 0.0))
        if old is None or float(old) != new:
            updates.append((new, pid))
    write_in_timed_sections(
        db,
        updates,
        lambda row: db.execute("UPDATE papers SET global_signal_score = ? WHERE id = ?", row),
        label="library_signal_recompute",
    )
    return len(updates)


#: Corpus growth alone (new papers, vectors, centroids) rescores the Library at
#: most this often: one rescore costs seconds on a Raspberry Pi. A taste change
#: (rating, save, like, feedback, follow) rescored on the next tick.
LIBRARY_SIGNAL_CORPUS_REFRESH_S = 15 * 60

_signal_state_lock = threading.Lock()
#: Per database: (taste fingerprint, corpus fingerprint, monotonic time) of the last rescore.
_last_signal_state: dict[str, tuple[object, object, float]] = {}


def refresh_library_signal(db: sqlite3.Connection) -> dict:
    """The ``library_signal_refresh`` job: rescore the Library when its inputs moved.

    Local, no network. A cheap fingerprint read decides: the taste state moved
    (rating, save, like, feedback, follow) -> rescore now; only the corpus grew
    -> rescore when the last one is :data:`LIBRARY_SIGNAL_CORPUS_REFRESH_S` old;
    nothing moved -> ``noop``. The first run after a start rescores once.
    Returns the periodic envelope's outcome; a failure raises (job ``failed``).
    """
    import time

    from alma.core.derived_cache import database_key
    from alma.core.sql_helpers import taste_inputs_stamp

    key = database_key(db)
    taste, corpus = taste_inputs_stamp(db)
    now = time.monotonic()
    with _signal_state_lock:
        last = _last_signal_state.get(key)
    if last is not None:
        last_taste, last_corpus, last_at = last
        if last_taste == taste and (
            last_corpus == corpus or now - last_at < LIBRARY_SIGNAL_CORPUS_REFRESH_S
        ):
            return {"status": "noop", "message": "Library signal is current"}
        reason = "taste changed" if last_taste != taste else "corpus grew"
    else:
        reason = "first run since start"
    started = time.perf_counter()
    rescored = recompute_library_signal_scores(db)
    with _signal_state_lock:
        _last_signal_state[key] = (taste, corpus, now)
    return {
        "status": "completed",
        "message": f"Rescored {rescored} Library papers ({reason})",
        "result": {"rescored": rescored, "reason": reason, "seconds": round(time.perf_counter() - started, 1)},
    }
