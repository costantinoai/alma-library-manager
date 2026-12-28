"""Per-library scoring calibration — derived from THIS corpus, never hardcoded.

A cosine, an overlap fraction or a family value has no useful absolute scale:
measured over one corpus, similarity to the Library ran 0.785..0.956 between
the 1st and 99th percentiles, and a different library on a different field
will sit somewhere else entirely. So every calibrated input is read as its
**percentile in this install's own corpus**, and every family's imputation
prior is **what a random paper from this corpus scores** — both measured here,
stored as the ``scoring:calibration`` materialized view, and handed to the
ranker as a value object.

How it is built (:func:`build_scoring_calibration`): a seeded random sample of
corpus papers is scored through the real measurement path with the real
preference profile — the same code a lens refresh runs — and the raw inputs and
family values are collected. Two things fall out:

* ``cdf`` — per calibrated input, its quantile table (raw value → percentile),
  the similarity-to-centroid one taken over EVERY corpus vector so the top tail
  (where a Discovery deck lives) keeps its order;
* ``prior_mean`` — each family's mean value under that calibration.

Never measured on a Discovery deck: retrieval already selected the deck for the
very quantities being measured, and a prior taken from it would be biased in
exactly the direction that inflates missing-evidence papers.

How it is used: loaded ONCE per scoring pass (:func:`load_calibration` — a pure
row read — or :func:`ensure_calibration` inside a background job, which also
builds/refreshes it) and passed explicitly to ``measure_candidate`` and the
ranker. Every ranking snapshot
records the tables it was scored with, so a replay is exact even after the
calibration has been rebuilt.

Until an install has been measured (no library, no vectors, first ever refresh)
:data:`UNCALIBRATED` applies: inputs are read raw and families impute at their
declared fallback priors. The explanation says so (``calibration`` is ``None``).
"""

from __future__ import annotations

import logging
import math
import random
import sqlite3
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from typing import Any

import numpy as np

from alma.ai.graph_versions import with_version
from alma.application import materialized_views as mv
from alma.core import make_way
from alma.core.scoring_math import clamp, interpolate_calibration
from alma.core.sql_helpers import standalone_paper_sql, taste_paper_sql
from alma.core.time import utcnow
from alma.core.utils import chunked
from alma.core.vector_blob import corpus_vector_buffer, unit_vector

logger = logging.getLogger(__name__)

CALIBRATION_VIEW_KEY = "scoring:calibration"

# Bump when the build logic or the set of calibrated inputs changes: the stored
# row must be rebuilt even though the corpus did not move.
# 2026.09-3: exemplars are chosen to cover the seed set (facility location),
#            so the exemplar percentile tables must be re-measured.
# 2026.09-4: an unrated save counts as a positive in the profile the corpus is
#            measured against (`split_preference_pubs`), so every similarity
#            table and prior mean is read against a different Library.
# 2026.11-1: the Citation family reads citations for the paper's age (ranker
#            v9), so its prior mean must be re-measured.
# 2026.12-1: the negative taste documents are every paper with a negative
#            current verdict, and the feedback centroid is weighted by verdict
#            (ranker v12), so the negative tables and the Feedback prior move.
# 2026.12-2: a plain Save is a small positive verdict (ranker v13), so every
#            saved paper enters the feedback centroid and the Feedback prior moves.
# 2026.12-3: the Preference family reads the one verdict per paper (ranker
#            v14), so its prior mean must be re-measured.
# 2026.12-4: the fit reads no verdict (D26, ranker v15): the corpus is measured
#            against the Library's membership only, with no negatives, no
#            feedback centroid and no projected verdicts, the sample is drawn by
#            membership, and a feedback event no longer moves the refit key. A
#            verdict in one Discovery branch cannot move another branch's
#            percentiles or priors.
# 2026.12-5: penalties are contrastive and an unmeasured one is read at the
#            family prior (ranker v15c), so the Semantic and Lexical priors,
#            measured through the same family reading, must be re-measured.
# 2026.12-6: similarity is read against the ten nearest saved papers (ranker
#            v19), which needs a table of its own and moves the Semantic prior.
CALIBRATION_VERSION = "2026.12-6"

#: The quantile grid every CDF table is sampled on. Dense at the top because a
#: Discovery deck is drawn from the top percent of the corpus.
_QUANTILES = (0.5, 1, 5, 10, 25, 50, 75, 90, 95, 99, 99.5, 99.9)

#: Inputs read through a CDF table, and the raw breakdown key each is measured
#: from. Anything not listed here is read raw.
CALIBRATED_INPUTS: tuple[str, ...] = (
    "semantic_similarity_centroid_raw",
    "semantic_similarity_nearest_raw",
    "semantic_similarity_negative_raw",
    "semantic_similarity_raw",
    "lexical_similarity_word_raw",
    "lexical_similarity_char_raw",
    "lexical_similarity_term_raw",
    "lexical_similarity_negative_penalty",
    "lexical_similarity_raw",
)

#: Inputs whose own corpus distribution cannot be measured (a negative centroid
#: exists only once something was rated down) borrow another input's table.
_TABLE_ALIASES = {
    "semantic_similarity_negative_raw": "semantic_similarity_nearest_raw",
    "lexical_similarity_negative_penalty": "lexical_similarity_word_raw",
}

#: How many random corpus papers the build scores. Enough for a stable median
#: and 99th percentile of every family; the similarity tail uses all vectors.
SAMPLE_SIZE = 600
_MIN_LIBRARY = 3
_MIN_SAMPLE = 30


@dataclass(frozen=True)
class ScoringCalibration:
    """What the ranker and measurer read inputs through. Immutable, explicit."""

    cdf: dict[str, tuple[tuple[float, float], ...]] = field(default_factory=dict)
    prior_mean: dict[str, float] = field(default_factory=dict)
    #: Provenance of the stored artifact; ``None`` means the uncalibrated fallback.
    generation: dict[str, Any] | None = None

    @property
    def calibrated(self) -> bool:
        return self.generation is not None and bool(self.cdf)

    def table(self, key: str) -> tuple[tuple[float, float], ...] | None:
        return self.cdf.get(key) or self.cdf.get(_TABLE_ALIASES.get(key, ""))

    def read(self, key: str, raw: float) -> float:
        """Raw input → its corpus percentile, or the clipped raw value when no
        table exists (honest: uncalibrated, not silently rescaled)."""

        table = self.table(key)
        if not table:
            return clamp(raw, 0.0, 1.0)
        return clamp(interpolate_calibration(clamp(raw, 0.0, 1.0), table), 0.0, 1.0)

    def prior(self, family: str, declared: float) -> float:
        return float(self.prior_mean.get(family, declared))

    def as_dict(self) -> dict[str, Any]:
        return {
            "cdf": {k: [list(p) for p in v] for k, v in self.cdf.items()},
            "prior_mean": dict(self.prior_mean),
            "generation": self.generation,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> ScoringCalibration:
        if not data:
            return UNCALIBRATED
        cdf = {
            str(k): tuple((float(x), float(y)) for x, y in v)
            for k, v in (data.get("cdf") or {}).items()
        }
        return cls(
            cdf=cdf,
            prior_mean={str(k): float(v) for k, v in (data.get("prior_mean") or {}).items()},
            generation=data.get("generation"),
        )

    @classmethod
    def from_samples(
        cls,
        samples: dict[str, list[float]],
        prior_mean: dict[str, float],
        generation: dict[str, Any] | None,
    ) -> ScoringCalibration:
        """Build the tables from raw samples. Also the seam tests use."""

        return cls(
            cdf={key: quantile_table(values) for key, values in samples.items() if values},
            prior_mean=dict(prior_mean),
            generation=generation,
        )


UNCALIBRATED = ScoringCalibration()


def quantile_table(values: list[float]) -> tuple[tuple[float, float], ...]:
    """Raw value → percentile, as a monotone piecewise-linear table."""

    ordered = sorted(clamp(v, 0.0, 1.0) for v in values)
    n = len(ordered)
    points: list[tuple[float, float]] = [(0.0, 0.0)]
    for q in _QUANTILES:
        x = ordered[min(n - 1, int(n * q / 100.0))]
        y = q / 100.0
        # Keep it a function: a repeated x (ties at the floor) keeps the LAST y.
        if points and x <= points[-1][0]:
            points[-1] = (points[-1][0], max(points[-1][1], y))
        else:
            points.append((x, y))
    if points[-1][0] < 1.0:
        points.append((1.0, 1.0))
    return tuple(points)


# ── build ──────────────────────────────────────────────────────────────────


def _over_corpus(
    conn: sqlite3.Connection,
    model: str,
    paper_ids: list[str],
    measure: Callable[[np.ndarray], np.ndarray],
) -> list[float]:
    """``measure`` of the unit vector of every given paper that has one."""
    buffer = corpus_vector_buffer(conn, model)
    rows = np.asarray([buffer.rows[pid] for pid in paper_ids if pid in buffer.rows], dtype=np.int64)
    values: list[float] = []
    for chunk in chunked(rows, 2000):
        make_way.stop_point()
        values += measure(buffer.unit_rows(chunk)).tolist()
    return values


def with_lens_scale(
    conn: sqlite3.Connection,
    calibration: ScoringCalibration,
    saved_vectors: np.ndarray | None,
    model: str,
) -> ScoringCalibration:
    """The calibration for a lens on part of the Library, such as a collection.

    The stored table says how close a corpus paper comes to its ten nearest of
    ALL saved papers. The ten nearest of a small collection are farther away, so
    read on that table its best candidates fell below the relevance floor (four in
    ten for a collection of three). The lens gets its own table, over the same
    corpus.
    """
    from alma.discovery.similarity import nearest_saved_similarity

    if not calibration.calibrated or saved_vectors is None or not len(saved_vectors):
        return calibration
    paper_ids = list(corpus_vector_buffer(conn, model).keys)
    nearest = _over_corpus(
        conn, model, paper_ids, lambda vectors: nearest_saved_similarity(vectors, saved_vectors)
    )
    return replace(
        calibration,
        cdf={**calibration.cdf, "semantic_similarity_nearest_raw": quantile_table(nearest)},
    )


def build_scoring_calibration(conn: sqlite3.Connection) -> dict[str, Any]:
    """Score a random corpus sample through the REAL measurement path and
    derive the tables. Runs inside the materialized-view job, never on a GET."""

    from alma.application.discovery import load_library_preference_inputs
    from alma.application.discovery.offline_measure import (
        build_profile_inputs,
        measure_corpus_papers,
    )
    from alma.application.discovery.ranker import FAMILY_SPECS, _family_reading
    from alma.discovery import similarity as sim

    model = sim.get_active_embedding_model(conn)

    # Membership only: the scale every score is read through must not move with
    # a verdict.
    _, positive_pubs, _ = load_library_preference_inputs(conn)
    if len(positive_pubs) < _MIN_LIBRARY:
        return {"ready": False, "reason": "library too small to measure against"}

    # The papers a deck could hold, by membership: a verdict on a tracked paper
    # must not take it out of the sample.
    ids = [
        r["id"]
        for r in conn.execute(
            f"""SELECT p.id FROM papers p JOIN publication_embeddings pe ON pe.paper_id = p.id
               WHERE {standalone_paper_sql('p')} AND NOT {taste_paper_sql('p')} AND pe.model = ?""",
            (model,),
        )
    ]
    if len(ids) < _MIN_SAMPLE:
        return {"ready": False, "reason": "corpus has too few embedded papers to measure"}

    # The one offline measurement path, shared with the outcome evaluation, with
    # no negative documents and no verdicts.
    inputs = build_profile_inputs(conn, positive_pubs, [], verdicts={})
    positive_centroid = inputs.positive_centroid

    # Seeded, so the same corpus yields the same tables: the fingerprint says
    # WHEN to rebuild, determinism says the rebuild means something changed.
    rng = random.Random(f"{len(ids)}:{model}")
    sample_ids = ids[:]
    rng.shuffle(sample_ids)
    sample_ids = sample_ids[:SAMPLE_SIZE]

    def measure_all(calibration: ScoringCalibration) -> tuple[dict[str, list[float]], list[dict]]:
        """Score the sample through the real path under ``calibration``."""

        raw_samples: dict[str, list[float]] = {key: [] for key in CALIBRATED_INPUTS}
        rewards: list[dict] = []
        for _pid, breakdown, reward in measure_corpus_papers(
            conn, sample_ids, inputs, calibration=calibration
        ):
            if breakdown.get("candidate_embedding_ready"):
                for key in CALIBRATED_INPUTS:
                    if key in breakdown and key not in _TABLE_ALIASES:
                        raw_samples[key].append(float(breakdown[key] or 0.0))
            rewards.append(reward)
        return raw_samples, rewards

    # Pass 1, uncalibrated: the RAW distributions the tables are built from.
    raw_samples, _ = measure_all(UNCALIBRATED)

    # The two similarity tables come from EVERY corpus vector: the sample's
    # 99.9th percentile is one paper, the corpus's is dozens.
    if positive_centroid is not None:
        centroid = unit_vector(np.asarray(positive_centroid, dtype=np.float32))
        raw_samples["semantic_similarity_centroid_raw"] = _over_corpus(
            conn, model, ids, lambda vectors: vectors @ centroid
        )
        raw_samples["semantic_similarity_nearest_raw"] = _over_corpus(
            conn,
            model,
            ids,
            lambda vectors: sim.nearest_saved_similarity(vectors, inputs.saved_vectors),
        )

    tables = ScoringCalibration.from_samples(
        {k: v for k, v in raw_samples.items() if v}, prior_mean={}, generation={}
    )
    # Pass 2, under the derived tables: priors must be the family values AS
    # SCORING WILL READ THEM. The feedback family calibrates its cosine inside
    # `measure_candidate`, so a prior taken from the raw pass would be for a
    # reading the ranker never sees (measured: 0.93 raw against 0.5 calibrated).
    _, rewards = measure_all(tables)
    prior_mean: dict[str, float] = {}
    for spec in FAMILY_SPECS:
        values = [
            value
            for value, available, _ in (_family_reading(r, spec, tables) for r in rewards)
            if available
        ]
        if values:
            prior_mean[spec.key] = round(sum(values) / len(values), 4)

    return {
        "ready": True,
        "cdf": {k: [list(p) for p in v] for k, v in tables.cdf.items()},
        "prior_mean": prior_mean,
        "sample": {
            "papers_scored": len(rewards),
            "corpus_vectors": len(ids),
            "library_papers": len(positive_pubs),
            "embedding_model": model,
            "version": CALIBRATION_VERSION,
        },
    }


# When to rebuild: when what the fit READS grew enough to move a percentile, or
# the fit is old; never on vector traffic alone. The build scores hundreds of
# papers (2.5-8 min per refit on the owner's corpus). The old fingerprint also
# moved on every new day of vector writes and counted every model's vectors:
# on the 1 Nov prod copy 2 of 5 refits moved nothing but that day (ledger 108
# step 3). What the fit reads, and how each part is keyed:
#
# * the labels (standalone taste papers, i.e. the Library and papers rated up;
#   no feedback event, since the fit reads no verdict) and the active model's vector pool, each by its size
#   on a geometric scale, one step per GROWTH_STEP. Adding dn values to n moves
#   any percentile by at most dn / (n + dn), so within a step no table entry
#   moves by more than ~5 points: one verdict does not refit, and a vector
#   rewritten in place or stored for another model moves nothing. A labelled
#   paper's own vector enters through the pool step, not row by row;
# * the embedding model;
# * a maximum age, so what is not keyed (growth inside a step, papers enriched
#   in place, citation ages) cannot keep a fit stale forever.
#
# A rebuild is deduped and served-stale-meanwhile by the view layer.

#: Growth that refits, for the labels and for the vector pool: 5 % (~48 labels
#: and ~730 vectors on the 1 Nov prod copy).
GROWTH_STEP = 1.05

#: A fit is refit at the first check after each boundary of this period, even
#: when nothing it keys on moved: at most this old plus one check interval.
#: Owner-confirmed 2026-11-08.
MAX_AGE_DAYS = 14

_FINGERPRINT_SQL = with_version("SELECT 'fit inputs: see _fit_inputs_fingerprint'", CALIBRATION_VERSION)

_LABELS_SQL = f"""
    SELECT COUNT(*) FROM papers p WHERE {taste_paper_sql('p')} AND {standalone_paper_sql('p')}
"""


def growth_step(count: int) -> int:
    """``count`` on the GROWTH_STEP scale: it moves once per 5 % growth or shrinkage."""
    return math.floor(math.log(count) / math.log(GROWTH_STEP)) if count > 0 else -1


def _fit_inputs_fingerprint(conn: sqlite3.Connection) -> str:
    """What the fit reads, as the view's content fingerprint. Pure reads."""
    from alma.discovery.similarity import get_active_embedding_model

    model = get_active_embedding_model(conn)
    labels = int(conn.execute(_LABELS_SQL).fetchone()[0])
    pool = int(
        conn.execute("SELECT COUNT(*) FROM publication_embeddings WHERE model = ?", (model,)).fetchone()[0]
    )
    age_period = utcnow().toordinal() // MAX_AGE_DAYS
    return repr((model, growth_step(labels), growth_step(pool), age_period))


mv.register(
    mv.View(
        key=CALIBRATION_VIEW_KEY,
        fingerprint_sql=_FINGERPRINT_SQL,
        build_fn=build_scoring_calibration,
        operation_key="materialize.scoring.calibration",
        makes_way=True,
        fingerprint_extra=_fit_inputs_fingerprint,
    )
)


# ── consume ────────────────────────────────────────────────────────────────


def _from_envelope(envelope: dict[str, Any] | None) -> ScoringCalibration:
    payload = (envelope or {}).get("payload") or {}
    if not payload.get("ready"):
        return UNCALIBRATED
    return ScoringCalibration.from_dict(
        {
            "cdf": payload.get("cdf"),
            "prior_mean": payload.get("prior_mean"),
            "generation": {
                "fingerprint": envelope.get("fingerprint"),
                "computed_at": envelope.get("computed_at"),
                **(payload.get("sample") or {}),
            },
        }
    )


def load_calibration(conn: sqlite3.Connection) -> ScoringCalibration:
    """The stored calibration, or the uncalibrated fallback. Pure row read —
    safe on any request path; never builds.

    It does not ask whether a rebuild is running: scoring never reads that
    flag, and answering it took the scheduler's job lock and opened a second
    connection on every call, once per scored candidate (task 100)."""

    return _from_envelope(mv.get_stored(conn, CALIBRATION_VIEW_KEY, include_rebuilding=False))


def ensure_calibration(conn: sqlite3.Connection) -> ScoringCalibration:
    """For background jobs: the fresh calibration, built now if it has never
    been, refreshed in the background if its inputs moved (the previous one is
    served meanwhile).

    One of another `CALIBRATION_VERSION` counts as never built: after an update
    it lacks tables the ranker reads.
    """
    try:
        stored = load_calibration(conn).generation
        if stored and stored.get("version") != CALIBRATION_VERSION:
            mv.rebuild(conn, CALIBRATION_VIEW_KEY)
        return _from_envelope(mv.get(conn, CALIBRATION_VIEW_KEY))
    except Exception as exc:  # scoring must not die on a calibration hiccup
        logger.warning("scoring calibration unavailable, scoring uncalibrated: %s", exc)
        return load_calibration(conn)
