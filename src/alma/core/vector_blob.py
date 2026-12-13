"""Float16 storage / float32 runtime for embedding vectors.

Embeddings used to be stored as 4-byte float32 blobs. SPECTER2's
768-dim vectors are 3072 bytes each at that precision, which adds up
fast: a 5,700-paper library has ~6.6 MB of vectors plus ~1.5 MB of
author centroids, all duplicated through index pages and caches.

Float16 halves on-disk storage with effectively zero recall loss for
cosine similarity over normalized SPECTER2 vectors (the worst-case
absolute error is ~3e-4, well below the noise floor of any downstream
ranking signal).

All call sites should encode/decode through this module rather than
inlining ``np.frombuffer`` so the storage dtype can be tuned in one
place if we ever migrate to int8 quantization.
"""

from __future__ import annotations

import logging
import math
import sqlite3
from collections.abc import Iterable, Sequence
from dataclasses import dataclass

import numpy as np

from alma.core.sql_helpers import IN_ID_LIST, id_list, is_missing_table

logger = logging.getLogger(__name__)

# What the database stores. Changing this requires a one-shot migration
# in ``init_db_schema`` to rewrite every existing blob.
STORAGE_DTYPE = np.float16

# What downstream math operates on. Cosine similarity, centroid
# averaging, and clustering all expect float32; upcasting on read keeps
# every existing call site numerically equivalent to the float32 era.
RUNTIME_DTYPE = np.float32

# Byte width of the storage dtype. Used by the migration helper to
# detect legacy float32 rows (exactly 2× the canonical float16 length
# and divisible by 4).
_STORAGE_BYTES = np.dtype(STORAGE_DTYPE).itemsize  # 2
_LEGACY_BYTES = 4  # float32

# Rows upcast to float32 at a time when a buffer is built: bounds the temporary
# copy (2,048 x 768 x 4 bytes, about 6 MiB) whatever the corpus size.
_BUFFER_BLOCK_ROWS = 2048


def cosine_similarity(a: np.ndarray, b: np.ndarray) -> float:
    """Cosine similarity between two 1-D embedding vectors.

    Returns ``0.0`` when either vector is the zero vector — the
    geometric similarity is undefined there and 0 is the contract every
    caller already expects (callers had this exact byte-for-byte helper
    duplicated in `discovery.similarity` and the auto tagger).
    """
    norm_a = np.linalg.norm(a)
    norm_b = np.linalg.norm(b)
    if norm_a == 0.0 or norm_b == 0.0:
        return 0.0
    return float(np.dot(a, b) / (norm_a * norm_b))


def unit_vector(vec: np.ndarray, *, reject_infinite: bool = False) -> np.ndarray | None:
    """Scale a vector to unit length, or return None when it has no direction.

    The one owner of "divide by the norm". A vector has no direction when its
    norm is not positive: the zero vector, or a NaN entry (a NaN norm). Each
    caller decides what such a vector means for it (skip it, keep it as it is,
    score it 0).

    Parameters
    ----------
    vec : numpy.ndarray
        A 1-D vector; its dtype is kept.
    reject_infinite : bool
        Also return None when the norm is infinite (an infinite entry), for a
        caller that must only hand on finite unit vectors.

    Returns
    -------
    numpy.ndarray or None
        ``vec / ||vec||``, or None as above.
    """
    norm = float(np.linalg.norm(vec))
    # Zero or NaN norm: no direction to keep.
    if not norm > 0.0:
        return None
    # An infinite norm, when the caller refuses one.
    if reject_infinite and not math.isfinite(norm):
        return None
    return vec / norm


#: Dimension of the vectors of each embedding model the database stores. The one
#: owner of this table: a writer names its model and the dimension is read here.
#: SPECTER2 (Semantic Scholar's ``embedding.specter_v2`` and the local ONNX
#: encoder, both stored under this key) gives 768 values.
MODEL_DIMS: dict[str, int] = {"allenai/specter2_base": 768}


class VectorRefusedError(ValueError):
    """A vector that is not a usable embedding and must not be stored.

    Parameters
    ----------
    reason : str
        Why the vector was refused, for the writer's log and outcome.
    """

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def validate_vector(vec, *, model: str | None = None) -> np.ndarray:
    """Check that a vector is a usable embedding and cast it to the storage dtype.

    Task 127 finding 13: writers stored any length, non-finite values and the
    zero vector, and one such row broke every reader that stacks rows. This is
    the one admission check; :func:`encode_vector` calls it, so every writer
    gets it.

    Parameters
    ----------
    vec : array_like
        The vector: a list, a tuple or a numpy array of numbers.
    model : str or None
        The model key the vector is stored under. When given, the vector must
        have that model's dimension from :data:`MODEL_DIMS`, and a model absent
        from the table is refused. Writers of ``publication_embeddings`` and
        frontier vectors pass it; derived vectors (a centroid of stored rows)
        do not.

    Returns
    -------
    numpy.ndarray
        The vector in :data:`STORAGE_DTYPE`, 1-D.

    Raises
    ------
    VectorRefusedError
        When the values are not numbers, the array is not 1-D or is empty, the
        dimension is not the model's, a value is not finite before or after the
        float16 cast, or the norm is zero.
    """
    # Values that are not numbers cannot be cast at all.
    try:
        wide = np.asarray(vec, dtype=np.float64)
    except (TypeError, ValueError) as exc:
        raise VectorRefusedError(f"values are not numbers: {exc}") from exc
    # One row per vector: a scalar, a matrix or an empty list is not a vector.
    if wide.ndim != 1 or wide.size == 0:
        raise VectorRefusedError(f"shape {wide.shape} is not a non-empty 1-D vector")
    # The dimension must be the model's, read from the one table.
    if model is not None:
        if model not in MODEL_DIMS:
            raise VectorRefusedError(f"model {model!r} has no known dimension")
        if wide.size != MODEL_DIMS[model]:
            raise VectorRefusedError(
                f"dimension {wide.size} is not {MODEL_DIMS[model]} for {model!r}"
            )
    # NaN or inf in the input.
    if not np.all(np.isfinite(wide)):
        raise VectorRefusedError("a value is not finite")
    # A finite value beyond the float16 range (about 65504) becomes inf when stored.
    with np.errstate(over="ignore"):
        stored = wide.astype(STORAGE_DTYPE)
    if not np.all(np.isfinite(stored)):
        raise VectorRefusedError("a value overflows the float16 storage")
    # The zero vector has no direction, so every cosine with it is undefined.
    if not np.any(stored):
        raise VectorRefusedError("the norm is zero")
    return stored


def encode_vector(vec, *, model: str | None = None) -> bytes:
    """Validate a vector, cast it to the storage dtype and return its raw bytes.

    Every writer goes through this helper, so the storage dtype is invariant
    and no unusable vector is stored.

    Parameters
    ----------
    vec : array_like
        The vector: a list, a tuple or a numpy array of numbers.
    model : str or None
        The model key the vector is stored under; see :func:`validate_vector`.

    Returns
    -------
    bytes
        The float16 bytes to store.

    Raises
    ------
    VectorRefusedError
        When :func:`validate_vector` refuses the vector. The writer turns it
        into an explicit outcome with the reason.
    """
    return validate_vector(vec, model=model).tobytes()


def decode_vector(blob: bytes, *, expected_dim: int | None = None) -> np.ndarray:
    """Decode one stored blob into a 1-D float32 array.

    Two-level robustness:

    * **Default**: blob is interpreted as the canonical storage dtype
      (float16). This is the contract every writer respects — see
      :func:`encode_vector`.

    * **With** ``expected_dim``: the byte length of the blob disambig-
      uates float16 vs legacy float32 storage:

        - ``len(blob) == expected_dim * 2`` → float16 (canonical)
        - ``len(blob) == expected_dim * 4`` → float32 (pre-918e5fc
          legacy; reader auto-converts to runtime float32)
        - otherwise → fall back to the canonical decode (caller
          decides what to do with the wrong-shape result)

    Pass ``expected_dim`` whenever the caller already knows the
    canonical dim for this row (e.g. after computing a library centroid
    for the same model). That makes the read path resilient even
    before the init-time migration finishes rewriting legacy blobs.

    Returns a copy (not a view over the bytes object), so callers can
    mutate the result freely.
    """
    if expected_dim is not None:
        n = len(blob)
        if n == int(expected_dim) * _STORAGE_BYTES:
            return (
                np.frombuffer(blob, dtype=STORAGE_DTYPE)
                .astype(RUNTIME_DTYPE, copy=False)
                .copy()
            )
        if n == int(expected_dim) * _LEGACY_BYTES:
            # Legacy float32 row (e.g. an author_centroids blob
            # written before commit 918e5fc). Decode at the legacy
            # width and upcast to the runtime dtype — no data loss.
            return (
                np.frombuffer(blob, dtype=np.float32)
                .astype(RUNTIME_DTYPE, copy=False)
                .copy()
            )
        # Fall through to default decode; caller can shape-check the
        # result and skip the row.
    return np.frombuffer(blob, dtype=STORAGE_DTYPE).astype(RUNTIME_DTYPE, copy=False).copy()


def decode_vectors_uniform(
    blobs: Iterable[bytes],
    *,
    expected_dim: int | None = None,
) -> tuple[np.ndarray, list[bool]]:
    """Decode blobs to a uniform-dim float32 matrix, rescuing legacy rows.

    Used everywhere we ``np.stack`` a pool of vectors. A single
    legacy/corrupt blob with a mismatched length would otherwise blow
    up the entire batch with ``shapes ... not aligned`` or ``all input
    arrays must have the same shape``.

    Two-pass algorithm:

    1. **Probe**: decode each blob with the canonical (float16) dtype
       to collect candidate dims. The modal dim wins (or
       ``expected_dim`` when caller supplies it).
    2. **Reconcile**: re-decode each blob using
       :func:`decode_vector` with ``expected_dim=target_dim``. That
       call interprets the blob as float16 if its byte length matches
       the float16 width, or float32 if it matches the legacy float32
       width — so a stray legacy row is correctly upcast instead of
       being dropped. Anything still wrong-shape is dropped with a
       warning so the operator can investigate.

    Returns ``(matrix, kept_mask)`` where ``matrix`` is float32 with
    rows = kept vectors (empty 1-D array if nothing survives), and
    ``kept_mask[i]`` indicates whether ``blobs[i]`` was kept. Empty /
    falsy blobs are always dropped.
    """
    blob_list = list(blobs)
    if not blob_list:
        return np.zeros((0,), dtype=RUNTIME_DTYPE), []

    if expected_dim is None:
        # Probe: canonical-dtype decode of each blob, then pick the
        # modal dim. Legacy-fp32 rows show up here at "wrong" dim but
        # in the minority case (most rows are already canonical), so
        # the modal still picks the right target.
        from collections import Counter

        probe_dims: list[int] = []
        for blob in blob_list:
            if not blob:
                continue
            try:
                probe_dims.append(
                    np.frombuffer(blob, dtype=STORAGE_DTYPE).shape[0]
                )
            except ValueError:
                # An odd byte count is no float16 vector; the decode below
                # drops it again and counts it in the "dropped" warning.
                continue
        if not probe_dims:
            return np.zeros((0,), dtype=RUNTIME_DTYPE), [False] * len(blob_list)
        target_dim = Counter(probe_dims).most_common(1)[0][0]
    else:
        target_dim = int(expected_dim)

    kept: list[np.ndarray] = []
    kept_mask: list[bool] = []
    rescued_legacy = 0
    dropped = 0
    for blob in blob_list:
        if not blob:
            kept_mask.append(False)
            continue
        try:
            vec = decode_vector(blob, expected_dim=target_dim)
        except ValueError:
            # Not a whole vector of the storage dtype: dropped and counted.
            kept_mask.append(False)
            dropped += 1
            continue
        if vec.shape[0] != target_dim:
            kept_mask.append(False)
            dropped += 1
            continue
        # Heads-up when we just rescued a legacy fp32 row so the
        # operator knows the init-time migration hasn't run yet on
        # this table.
        if len(blob) == target_dim * _LEGACY_BYTES:
            rescued_legacy += 1
        kept.append(vec)
        kept_mask.append(True)

    if rescued_legacy:
        logger.warning(
            "decode_vectors_uniform rescued %d legacy float32 vector(s) "
            "(target dim=%d) — run the init-time migration to rewrite them",
            rescued_legacy, target_dim,
        )
    if dropped:
        logger.warning(
            "decode_vectors_uniform dropped %d vector(s) with mismatched "
            "dim (target=%d)",
            dropped, target_dim,
        )
    if not kept:
        return np.zeros((0,), dtype=RUNTIME_DTYPE), kept_mask
    return np.stack(kept), kept_mask


@dataclass(frozen=True)
class VectorBuffer:
    """Every stored vector of one model, kept as one float16 matrix.

    Built once per vector generation (:func:`corpus_vector_buffer`) and shared
    by every reader of the whole corpus: the vector lane and the
    semantic-neighbour projection. The matrix stays in the storage dtype, half
    the memory of a float32 copy; readers upcast the rows they score.

    Attributes
    ----------
    keys : tuple of str
        Paper id of each row, in ``publication_embeddings`` rowid order.
    rows : dict of str to int
        Row index of each paper id.
    matrix : numpy.ndarray
        Shape ``(n, d)``, float16, read-only: the stored values.
    norms : numpy.ndarray
        Shape ``(n,)``, float32: each row's norm, computed as
        ``np.linalg.norm`` of the row's float32 decode, so a unit row is
        bit-identical to ``decode_vector(blob) / float(norm)``.
    """

    keys: tuple[str, ...]
    rows: dict[str, int]
    matrix: np.ndarray
    norms: np.ndarray

    def unit_rows(self, index: np.ndarray) -> np.ndarray:
        """Float32 unit vectors of the given rows.

        Parameters
        ----------
        index : numpy.ndarray
            Integer row indices.

        Returns
        -------
        numpy.ndarray
            Shape ``(len(index), d)``, float32: each row divided by its norm.
        """
        out = np.empty((len(index), self.matrix.shape[1]), dtype=RUNTIME_DTYPE)
        # Block by block, so the only full-size array is the result: upcast the
        # stored rows into it, then divide them in place by their float32 norms
        # (the same float32 division as the decoded row divided by its norm).
        for start in range(0, len(index), _BUFFER_BLOCK_ROWS):
            rows = index[start : start + _BUFFER_BLOCK_ROWS]
            block = out[start : start + len(rows)]
            block[...] = self.matrix[rows]
            np.divide(block, self.norms[rows, None], out=block)
        return out


def vector_generation(
    conn: sqlite3.Connection, model: str, paper_ids: Sequence[str] | None = None
) -> tuple:
    """A cheap read that moves whenever a stored vector of ``model`` changes.

    The count catches a row added or removed, the newest ``created_at`` a
    replacement written by the upsert, the rowid sum a delete and re-insert.
    The one owner of this signal: the corpus vector buffer keys on it, and the
    Discovery centroid cache keys on it for the seed rows only.

    Parameters
    ----------
    conn : sqlite3.Connection
        Open connection.
    model : str
        The embedding model key.
    paper_ids : sequence of str, optional
        Restrict the read to these papers (one primary-key lookup each);
        None reads every vector of the model.

    Returns
    -------
    tuple
        ``(count, newest created_at, rowid sum)``.
    """
    # All vectors of the model, or only the named papers' rows.
    if paper_ids is None:
        sql, params = "WHERE model = ?", [model]
    else:
        sql, params = f"WHERE model = ? AND paper_id {IN_ID_LIST}", [model, id_list(list(paper_ids))]
    return tuple(
        conn.execute(
            f"SELECT COUNT(*), MAX(created_at), TOTAL(rowid) FROM publication_embeddings {sql}", params
        ).fetchone()
    )


def _build_vector_buffer(conn: sqlite3.Connection, model: str) -> VectorBuffer:
    """Read every stored vector of ``model`` into one float16 matrix.

    Parameters
    ----------
    conn : sqlite3.Connection
        Open connection.
    model : str
        The embedding model key.

    Returns
    -------
    VectorBuffer
        The buffer; zero-norm rows are left out, as every reader skips them.

    Raises
    ------
    ValueError
        When the rows do not all have the same byte length (one matrix needs
        one dimension; a stacking reader raised the same way before).
    """
    rows = conn.execute(
        "SELECT paper_id, embedding FROM publication_embeddings WHERE model = ? ORDER BY rowid",
        (model,),
    ).fetchall()
    lengths = {len(row[1]) for row in rows}
    if len(lengths) > 1:
        raise ValueError(f"vectors of {model!r} have mixed byte lengths {sorted(lengths)}")
    dim = lengths.pop() // _STORAGE_BYTES if lengths else 0
    # One preallocated float16 matrix, filled row by row from the blobs.
    matrix = np.empty((len(rows), dim), dtype=STORAGE_DTYPE)
    for index, row in enumerate(rows):
        matrix[index] = np.frombuffer(row[1], dtype=STORAGE_DTYPE)
    # Each norm exactly as np.linalg.norm of the float32 row computes it (a BLAS
    # dot per row); a vectorised sum rounds differently and would move cosines.
    norms = np.empty(len(rows), dtype=RUNTIME_DTYPE)
    for start in range(0, len(rows), _BUFFER_BLOCK_ROWS):
        block = matrix[start : start + _BUFFER_BLOCK_ROWS].astype(RUNTIME_DTYPE)
        norms[start : start + len(block)] = [np.linalg.norm(vec) for vec in block]
    # A zero vector has no direction; every reader skipped it, so the buffer does.
    keep = np.flatnonzero(norms > 0.0)
    if len(keep) < len(rows):
        logger.warning(
            "vector buffer for %s left out %d zero vector(s)", model, len(rows) - len(keep)
        )
        matrix, norms = matrix[keep], norms[keep]
    keys = tuple(str(rows[index][0]) for index in keep)
    matrix.setflags(write=False)
    norms.setflags(write=False)
    return VectorBuffer(
        keys=keys,
        rows={key: index for index, key in enumerate(keys)},
        matrix=matrix,
        norms=norms,
    )


def corpus_vector_buffer(conn: sqlite3.Connection, model: str) -> VectorBuffer:
    """The one float16 buffer of ``model``'s vectors, rebuilt per vector generation.

    Cached process-wide in :data:`alma.core.derived_cache.DERIVED` under the
    database and model; :func:`vector_generation` is the fingerprint, so a new,
    replaced or removed vector rebuilds it on the next read. Callers must
    treat it as read-only.

    Parameters
    ----------
    conn : sqlite3.Connection
        Open connection.
    model : str
        The embedding model key.

    Returns
    -------
    VectorBuffer
        The buffer of the current generation.
    """
    from alma.core.derived_cache import DERIVED, database_key

    return DERIVED.get(
        ("vector_buffer", database_key(conn), model),
        fingerprint=lambda: vector_generation(conn, model),
        build=lambda: _build_vector_buffer(conn, model),
        ttl_s=math.inf,
    )


def top_k_desc(scores: np.ndarray, k: int, tie_keys: Sequence[str]) -> np.ndarray:
    """Indices of the ``k`` highest scores, highest first, ties by key ascending.

    Exact: ``np.argpartition`` finds the k-th highest value in linear time,
    every index at or above it is kept (so a tie at the cut is never decided by
    memory order), and only those are sorted. The result equals a full stable
    sort by ``(-score, key)`` cut at ``k``.

    Parameters
    ----------
    scores : numpy.ndarray
        1-D scores, no NaN.
    k : int
        How many indices to return (at most ``len(scores)``).
    tie_keys : sequence of str
        One key per score; equal scores are ordered by it.

    Returns
    -------
    numpy.ndarray
        Integer indices into ``scores``.
    """
    n = len(scores)
    k = min(int(k), n)
    if k <= 0:
        return np.zeros(0, dtype=np.int64)
    # The k-th highest value; every score at or above it is a candidate.
    kth = scores[np.argpartition(scores, n - k)[n - k]]
    candidates = np.flatnonzero(scores >= kth)
    # Sort only the candidates: score descending, then key ascending.
    order = sorted(candidates.tolist(), key=lambda index: (-float(scores[index]), tie_keys[index]))
    return np.asarray(order[:k], dtype=np.int64)


def migrate_blob_column_to_float16(
    conn: sqlite3.Connection,
    table: str,
    blob_col: str,
    *,
    key_cols: tuple[str, ...],
    model_col: str | None = "model",
) -> int:
    """Re-encode any legacy float32 blobs in a vector column as float16.

    Generic version of the algorithm used by ``init_db_schema``: per
    ``model`` (or globally when ``model_col`` is None), the modal blob
    length is taken as canonical (float16). Rows with a blob exactly
    twice the modal length and divisible by 4 are decoded as float32
    and re-encoded through :func:`encode_vector`. Idempotent.

    ``key_cols`` is the tuple of primary-key columns used to scope the
    UPDATE — every (table, blob_col) pair has its own PK shape so the
    caller passes it explicitly rather than us guessing from
    ``PRAGMA table_info``.

    Returns the number of rows fixed.
    """
    try:
        if model_col:
            rows = conn.execute(
                f"SELECT {model_col} AS model, length({blob_col}) AS n, "
                f"COUNT(*) AS c FROM {table} "
                f"GROUP BY {model_col}, length({blob_col})"
            ).fetchall()
        else:
            rows = conn.execute(
                f"SELECT '' AS model, length({blob_col}) AS n, "
                f"COUNT(*) AS c FROM {table} "
                f"GROUP BY length({blob_col})"
            ).fetchall()
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
        return 0

    counts: dict[tuple[str, int], int] = {
        (str(r["model"] or ""), int(r["n"])): int(r["c"]) for r in rows
    }
    if not counts:
        return 0

    modal_len: dict[str, int] = {}
    for (model, n), c in counts.items():
        if model not in modal_len or c > counts[(model, modal_len[model])]:
            modal_len[model] = n

    fixed = 0
    where_keys = " AND ".join(f"{col} = ?" for col in key_cols)
    select_keys = ", ".join(key_cols)
    for model, mod_len in modal_len.items():
        target_len = mod_len * 2
        # Legacy float32 blobs are exactly 4 bytes per element ⇒ length
        # divisible by 4 AND twice the canonical float16 length.
        if target_len % _LEGACY_BYTES != 0 or counts.get((model, target_len), 0) == 0:
            continue
        if model_col:
            broken = conn.execute(
                f"SELECT {select_keys}, {blob_col} AS _blob FROM {table} "
                f"WHERE {model_col} = ? AND length({blob_col}) = ?",
                (model, target_len),
            ).fetchall()
        else:
            broken = conn.execute(
                f"SELECT {select_keys}, {blob_col} AS _blob FROM {table} "
                f"WHERE length({blob_col}) = ?",
                (target_len,),
            ).fetchall()
        for row in broken:
            # The length is a multiple of 4 (checked above), so it decodes.
            vec = np.frombuffer(row["_blob"], dtype=np.float32)
            new_blob = encode_vector(vec)
            params = (new_blob, *(row[col] for col in key_cols))
            conn.execute(
                f"UPDATE {table} SET {blob_col} = ? WHERE {where_keys}",
                params,
            )
            fixed += 1

    if fixed:
        logger.info(
            "Re-encoded %d %s.%s rows from float32 to float16",
            fixed, table, blob_col,
        )
    return fixed


__all__ = [
    "STORAGE_DTYPE",
    "RUNTIME_DTYPE",
    "MODEL_DIMS",
    "VectorRefusedError",
    "validate_vector",
    "encode_vector",
    "decode_vector",
    "decode_vectors_uniform",
    "VectorBuffer",
    "vector_generation",
    "corpus_vector_buffer",
    "top_k_desc",
    "migrate_blob_column_to_float16",
]
