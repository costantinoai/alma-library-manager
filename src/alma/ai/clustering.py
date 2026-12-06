"""Group SPECTER2 vectors into clusters: the partition behind Discovery's branches.

The recipe is the one BERTopic popularised for sentence embeddings:

    L2-normalise rows  ->  UMAP to 5 dimensions (cosine)  ->  HDBSCAN (excess of mass)

L2-normalising makes euclidean distance rank-equivalent to cosine in the original
768-dimensional space, the geometry SPECTER2 was trained for. UMAP then reduces the
rows to five dimensions purely as a clustering substrate: HDBSCAN's density estimate is
unreliable in 768 dimensions at a personal library's scale (tens to a few thousand
papers) and tractable in five. UMAP is a nonlinear projection, so euclidean distance in
the reduced space approximates the semantic geometry; it is not exact. Below 15 papers
UMAP's neighbourhood estimate is noise, and HDBSCAN runs on the normalised raw rows.

HDBSCAN is scikit-learn's implementation. The number of clusters is inferred from the
data, and points in no dense region stay outliers instead of being forced into the
nearest cluster.
"""

import logging
import math
from dataclasses import dataclass, field

import numpy as np
import umap
from sklearn.cluster import HDBSCAN

logger = logging.getLogger(__name__)

# UMAP reduces the vectors to this many dimensions before HDBSCAN (BERTopic's value).
_CLUSTER_REDUCED_DIM = 5

# Below this many points UMAP's neighbourhood estimate is too noisy to help, so the
# normalised raw vectors are clustered instead.
_UMAP_MIN_POINTS = 15

# UMAP's own default is 500 optimisation epochs below 10,000 points. From this size on,
# the clustering substrate is bounded at the value below: measured on an 8,333-paper
# corpus, HDBSCAN's coverage at 300 epochs equals the 500-epoch result.
_BOUNDED_EPOCHS_MIN_N = 2000
_CLUSTER_EPOCHS_LARGE_N = 300


@dataclass
class Cluster:
    """One cluster: its members and their mean raw SPECTER2 vector.

    Attributes:
        cluster_id: Dense id, 0 to N-1, in a stable order.
        member_keys: The keys (paper ids) of the members.
        centroid: Mean of the members' raw (unnormalised) vectors, 768 values.
    """

    cluster_id: int
    member_keys: list[str]
    centroid: list[float]


@dataclass
class ClusteringResult:
    """Outcome of one clustering run.

    Attributes:
        clusters: The real clusters only, dense ids 0 to N-1.
        outliers: Keys HDBSCAN judged to be density noise. They are not forced into a
            cluster; the caller decides where they go.
    """

    clusters: list[Cluster]
    outliers: list[str] = field(default_factory=list)


def _density_clusterer(min_cluster_size: int, min_samples: int) -> HDBSCAN:
    """The one HDBSCAN set-up the clustering uses (scikit-learn's implementation).

    Excess-of-mass selection infers the number of clusters from the data and keeps
    density noise as noise. ``min_samples`` follows the convention of the original
    ``hdbscan`` library (neighbours, not counting the point); scikit-learn counts the
    point itself, so one is added here and the parameter keeps its meaning.

    Args:
        min_cluster_size: Smallest group HDBSCAN reports as a cluster.
        min_samples: Neighbours a point needs to be a core point (point excluded).

    Returns:
        An unfitted ``sklearn.cluster.HDBSCAN`` on euclidean distance (callers pass
        L2-normalised or UMAP-reduced rows).
    """
    return HDBSCAN(
        min_cluster_size=min_cluster_size,
        min_samples=min_samples + 1,
        metric="euclidean",
        cluster_selection_method="eom",
    )


def _l2_normalise(vectors: np.ndarray) -> np.ndarray:
    """Row-wise L2-normalise an (n, d) matrix, as float32.

    SPECTER2 is trained for cosine similarity, so a vector's length carries no meaning.
    On unit rows ``|a - b|^2 = 2(1 - cos(a, b))``, so euclidean distance ranks pairs
    exactly as cosine does. A zero row stays zero instead of dividing by zero.
    """
    out = vectors.astype(np.float32, copy=True)
    norms = np.linalg.norm(out, axis=1, keepdims=True)
    norms[norms == 0] = 1.0
    return out / norms


def reduce_for_clustering(vectors: np.ndarray, *, random_state: int = 42) -> np.ndarray:
    """L2-normalise SPECTER2 vectors and UMAP-reduce them to the clustering substrate.

    Args:
        vectors: (n, 768) raw SPECTER2 vectors.
        random_state: UMAP's seed; fixed so the same seeds give the same branches.

    Returns:
        (n, 5) float32 reduced rows, or the (n, 768) normalised rows when n is below
        ``_UMAP_MIN_POINTS`` or UMAP fails (the failure is logged).
    """
    normalized = _l2_normalise(vectors)
    n = int(normalized.shape[0])
    # Below this size UMAP's neighbourhood estimate is noise: cluster the raw rows.
    if n < _UMAP_MIN_POINTS:
        return normalized
    # A large build bounds the optimisation epochs; a small one keeps UMAP's default.
    n_epochs = _CLUSTER_EPOCHS_LARGE_N if n >= _BOUNDED_EPOCHS_MIN_N else None
    try:
        reducer = umap.UMAP(
            n_components=min(_CLUSTER_REDUCED_DIM, max(2, n - 1)),
            n_neighbors=min(15, max(5, n - 1)),
            min_dist=0.0,  # tight clusters help HDBSCAN's density signal
            metric="cosine",
            random_state=random_state,
            n_epochs=n_epochs,
        )
        return np.asarray(reducer.fit_transform(normalized), dtype=np.float32)
    except Exception as exc:
        logger.warning(
            "UMAP reduction for clustering failed (n=%d); falling back to "
            "normalised raw vectors: %s",
            n,
            exc,
        )
        return normalized


def cluster_publications(
    embeddings: dict[str, list[float]], *, resolution: float = 1.0
) -> ClusteringResult:
    """Cluster publication vectors with UMAP + HDBSCAN.

    The number of clusters is inferred, not targeted: excess-of-mass selection with a
    minimum cluster size of ``max(3, min(12, round(sqrt(n) * 0.5)))`` returns the
    structure the data supports, possibly a single cluster on a tight library.

    Args:
        embeddings: Map of paper id to raw SPECTER2 vector (768 values).
        resolution: The user's detail knob (default 1.0): above 1 gives more, smaller
            clusters, below 1 fewer, larger ones. The minimum cluster size is divided by it.

    Returns:
        The clusters (centroids on the raw vectors, so nearest-centroid lookups work in
        the original space) and the density-noise outliers.
    """
    if not embeddings:
        return ClusteringResult(clusters=[])

    keys = list(embeddings.keys())
    vectors = np.array([embeddings[k] for k in keys], dtype=np.float32)
    n_items = len(keys)

    # Minimum cluster size: about half the square root of the library, scaled by the
    # detail knob, floored at 2 and capped at a quarter of the library (a larger demand
    # would turn everything into noise).
    base = max(3, min(12, int(round(math.sqrt(n_items) * 0.5))))
    scale = 1.0 / resolution if resolution and resolution > 0 else 1.0
    ceiling = max(3, n_items // 4)
    min_cluster_size = max(2, min(int(round(base * scale)), ceiling))
    # min_samples is HDBSCAN's conservativeness: at 1 every point is a core point and
    # nothing can be noise, so it sits at half the cluster size, at least 2.
    min_samples = max(2, min(min_cluster_size - 1, min_cluster_size // 2))

    # Reduce, then let HDBSCAN find the dense groups; -1 marks density noise.
    substrate = reduce_for_clustering(vectors)
    labels = np.asarray(
        _density_clusterer(min_cluster_size, min_samples).fit_predict(substrate),
        dtype=np.int32,
    )

    # Renumber the real clusters 0..N-1 in label order; noise keeps -1.
    unique_labels = sorted(int(x) for x in np.unique(labels) if int(x) >= 0)
    label_map = {old: new for new, old in enumerate(unique_labels)}

    # Group the members and set the noise points apart.
    cluster_map: dict[int, list[str]] = {}
    outliers: list[str] = []
    for key, label in zip(keys, labels):
        dense = label_map.get(int(label), -1)
        if dense == -1:
            outliers.append(key)
            continue
        cluster_map.setdefault(dense, []).append(key)

    # Each centroid is the mean of its members' raw vectors.
    clusters = [
        Cluster(
            cluster_id=cid,
            member_keys=members,
            centroid=np.array([embeddings[k] for k in members]).mean(axis=0).tolist(),
        )
        for cid, members in sorted(cluster_map.items())
    ]
    return ClusteringResult(clusters=clusters, outliers=outliers)
