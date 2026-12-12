"""Personalized PageRank over the local citation graph.

What it answers
---------------

"How close is this paper to the part of the literature I already care about?",
using citation structure alone. A random walker starts on the user's Library
(or just their loved papers), follows citation edges, and restarts from the
seeds with probability ``1 - alpha``. The stationary distribution scores every
reachable paper by proximity-to-taste in one pass.

Why this and not just the embedding
-----------------------------------

SPECTER2 is *itself* a citation-trained embedding, so dense retrieval already
encodes citation structure — smoothed and globally. PPR is the exact, local
view: it knows that *this* paper is two hops from *that* specific paper you
loved, which a 768-d average cannot represent. They fail differently, which is
precisely why fusing them is worth more than either alone.

Cost: the dev corpus has 395,560 reference edges. Power iteration on a scipy
CSR matrix converges in ~30 iterations, well under 100 ms — cheap enough to run
inside a refresh, unlike every network lane.

Geometry contract
-----------------

Seeding a walk on Library membership reads membership as a node *attribute* to
decide where to start; it never writes a coordinate, a cluster, or a community
assignment. That is ranking, not geometry, and is permitted under
``CLAUDE.md`` → "Geometry is corpus-intrinsic". This module must stay OUT of
the layout builders' import closure so
``tests/test_geometry_admission_contract.py`` keeps passing by construction.
"""

from __future__ import annotations

import json
import math
import sqlite3

from alma.core.sql_helpers import (
    POSITIVE_RATING,
    inadmissible_paper_ids_sql,
    standalone_paper_sql,
    taste_paper_sql,
)

# Restart probability complement. 0.85 is the classic PageRank damping factor;
# lower values keep the walk tighter around the seeds.
DEFAULT_ALPHA = 0.85

# The walk stops when one step changes it by less than this (L1). On the Pi copy
# (8,383 papers, 81,610 edges) both scopes reach it in 57 to 59 steps, and the
# top 2,000 then equal the fully converged walk's (task 128 step 4,
# tasks/128/ppr_parity.log). The step cap follows from it: see _iteration_cap.
CONVERGENCE_TOL = 1e-8

# Seed scopes. `library` = everything you kept; `loved` = only what you rated
# 4+. The two answer different questions and both are useful as features, so
# they are computed separately rather than blended into one number.
SEED_LIBRARY = "library"
SEED_LOVED = "loved"


def compute_ppr(
    db: sqlite3.Connection,
    *,
    seed_scope: str = SEED_LIBRARY,
    alpha: float = DEFAULT_ALPHA,
    top_k: int = 2000,
) -> dict[str, float]:
    """Return ``{paper_id: ppr_score}`` for the top ``top_k`` non-seed papers.

    Scores are normalised so the highest is 1.0, which makes them directly
    usable as a retrieval score without the caller needing to know the graph's
    size. Seeds themselves are excluded — a paper you already have is not a
    recommendation.

    Args:
        db: Open connection.
        seed_scope: :data:`SEED_LIBRARY` or :data:`SEED_LOVED`.
        alpha: Probability of following an edge rather than restarting.
        top_k: How many scored papers to return.

    Returns:
        ``{paper_id: score}``, empty when the graph is empty or there are no
        seeds.
    """
    return compute_ppr_variants(
        db,
        seed_scopes=(seed_scope,),
        alpha=alpha,
        top_k=top_k,
    )[seed_scope]


def _ppr_inputs_stamp(db: sqlite3.Connection) -> tuple:
    """Stamp the graph substrate the cached walk read, beyond corpus growth.

    Parameters
    ----------
    db : sqlite3.Connection
        Connection the stamp is read on.

    Returns
    -------
    tuple
        ``((reference count, sum of referenced work ids), (paper count,))``.

    Notes
    -----
    The counts move when a reference or a paper is removed. The sum of the
    referenced work ids moves when one reference is replaced by another to a
    different work, which keeps every count (task 127 finding 10b). Both come
    from one scan of ``publication_references`` (0.04 s for 481,362 rows on
    the Pi copy). A reference moved to another citing paper with the same
    target is not seen: catching it needs a join or per-row string work
    (0.3 to 0.4 s on the same copy).
    """
    # One scan gives the edge count and the edge-content signature.
    refs = db.execute(
        "SELECT COUNT(*), TOTAL(referenced_work_id) FROM publication_references"
    ).fetchone()
    # The paper count moves when a node of the graph is removed.
    papers = db.execute("SELECT COUNT(*) FROM papers").fetchone()
    return (tuple(refs or ()), tuple(papers or ()))


def compute_ppr_variants(
    db: sqlite3.Connection,
    *,
    seed_scopes: tuple[str, ...] = (SEED_LIBRARY, SEED_LOVED),
    alpha: float = DEFAULT_ALPHA,
    top_k: int = 2000,
) -> dict[str, dict[str, float]]:
    """Compute several personalized walks over one shared graph substrate.

    Cached per taste state and graph size: every lens refresh walked the whole
    reference graph again (0.4 s on a laptop, seconds on a Pi, per lens) for the
    same answer (task 100). One cached walk of :data:`PPR_CACHED_TOP_K` serves
    every ``top_k`` up to it (each caller takes its slice), so the warm job can
    build the one value a lens refresh reads: a cold walk inside the graph lane
    took 65 s on a Pi under load and the lane was dropped (117 Pi run 3).
    Callers get their own copy.

    Only papers a deck may show fill the slice (task 127 finding 5): the walk
    drops the inadmissible ones before its own cut, and this read drops them
    again from the cached walk with the admission state read now. The cache
    key need not carry the admission state: a paper judged, hidden or merged
    after the walk was cached is removed here, so a stale cached value can only
    hold fewer admissible papers, never an inadmissible one. Scores keep the
    walk's normalisation.
    """
    from alma.core.sql_helpers import cached_taste_value

    cached_k = max(int(top_k), PPR_CACHED_TOP_K)
    cached = cached_taste_value(
        db,
        "ppr_variants",
        lambda conn, scopes, walk_alpha, k: _compute_ppr_variants(conn, seed_scopes=scopes, alpha=walk_alpha, top_k=k),
        key=(tuple(sorted(seed_scopes)), float(alpha), cached_k),
        inputs_stamp=_ppr_inputs_stamp,
        heavy=True,
    )
    # The admission state now, so a cached walk never serves a paper judged since.
    inadmissible = _inadmissible_ids(db)
    out: dict[str, dict[str, float]] = {}
    for scope in seed_scopes:
        scores = {
            pid: score
            for pid, score in (cached.get(scope) or {}).items()
            if pid not in inadmissible
        }
        if len(scores) > top_k:
            top = sorted(scores.items(), key=lambda item: (-item[1], item[0]))[: int(top_k)]
            out[scope] = dict(top)
        else:
            out[scope] = dict(scores)
    return out


#: The size of the one cached walk (the module's largest ``top_k`` default).
PPR_CACHED_TOP_K = 2000


def _compute_ppr_variants(
    db: sqlite3.Connection,
    *,
    seed_scopes: tuple[str, ...],
    alpha: float,
    top_k: int,
) -> dict[str, dict[str, float]]:
    """The walks themselves (see ``compute_ppr_variants``): every scope in one block walk.

    Parameters
    ----------
    db : sqlite3.Connection
        Connection the graph, the seeds and the admission state are read on.
    seed_scopes : tuple of str
        :data:`SEED_LIBRARY` and/or :data:`SEED_LOVED`.
    alpha : float
        Probability of following an edge rather than restarting, in (0, 1).
    top_k : int
        How many scored papers each scope keeps.

    Returns
    -------
    dict
        ``{scope: {paper_id: score}}``, scores scaled so each scope's best is 1.
    """
    invalid = [scope for scope in seed_scopes if scope not in (SEED_LIBRARY, SEED_LOVED)]
    if invalid:
        raise ValueError(
            f"seed_scope must be {SEED_LIBRARY!r} or {SEED_LOVED!r}, got {invalid[0]!r}"
        )
    if not 0.0 < alpha < 1.0:
        raise ValueError(f"alpha must lie strictly between 0 and 1, got {alpha!r}")
    if not seed_scopes:
        return {}
    scopes = list(dict.fromkeys(seed_scopes))
    return _walk(
        db, {scope: _load_seed_ids(db, scope) for scope in scopes}, alpha=alpha, top_k=top_k
    )


def compute_seed_set_walks(
    db: sqlite3.Connection,
    seed_sets: dict[str, tuple[str, ...]],
    *,
    alpha: float = DEFAULT_ALPHA,
    top_k: int = PPR_CACHED_TOP_K,
) -> dict[str, dict[str, float]]:
    """Walks restarted from the given seed sets, e.g. one Discovery branch's papers.

    The Library and loved walks (:func:`compute_ppr_variants`) restart from
    every paper you kept or loved; a branch measures proximity to its own seeds
    only (D26). Same block walk, cached per seed sets and graph state, and read
    through the same admission filter.

    Parameters
    ----------
    db : sqlite3.Connection
        Connection the graph and the admission state are read on.
    seed_sets : dict of str to tuple of str
        Name of each walk to the paper ids it restarts from.
    alpha : float
        Probability of following an edge rather than restarting, in (0, 1).
    top_k : int
        How many scored papers each walk keeps.

    Returns
    -------
    dict
        ``{name: {paper_id: score}}``, scores scaled so each walk's best is 1;
        an empty seed set gives an empty walk.
    """
    from alma.core.sql_helpers import cached_taste_value

    key = tuple(sorted((name, tuple(sorted(ids))) for name, ids in seed_sets.items()))
    cached = cached_taste_value(
        db,
        "ppr_seed_set_walks",
        lambda conn, sets, walk_alpha, k: _walk(conn, dict(sets), alpha=walk_alpha, top_k=k),
        key=(key, float(alpha), int(top_k)),
        inputs_stamp=_ppr_inputs_stamp,
        # The walk reads its seeds from the key, not from taste.
        taste_stamp=lambda conn: None,
    )
    inadmissible = _inadmissible_ids(db)
    return {
        name: {
            pid: score for pid, score in (cached.get(name) or {}).items() if pid not in inadmissible
        }
        for name in seed_sets
    }


def _walk(
    db: sqlite3.Connection,
    seed_sets: dict[str, list[str] | tuple[str, ...]],
    *,
    alpha: float,
    top_k: int,
) -> dict[str, dict[str, float]]:
    """One block walk with a restart column per seed set (see ``_compute_ppr_variants``)."""
    import numpy as np

    scopes = list(seed_sets)
    edges = _load_edges(db)
    if not edges:
        return {scope: {} for scope in scopes}
    node_by_index, transition, dangling = _transition_matrix(edges)
    index_of = {node: index for index, node in enumerate(node_by_index)}

    def rows_of(ids) -> np.ndarray:
        """The graph rows of the given paper ids (ids outside the graph are skipped)."""
        return np.fromiter((index_of[i] for i in ids if i in index_of), dtype=np.int64)

    # One restart column per scope: uniform over that scope's seeds in the graph.
    seed_rows = {scope: rows_of(seed_sets[scope]) for scope in scopes}
    restart = np.zeros((len(node_by_index), len(scopes)), dtype=np.float64)
    for column, scope in enumerate(scopes):
        if seed_rows[scope].size:
            restart[seed_rows[scope], column] = 1.0 / seed_rows[scope].size
    rank = _power_iterate(transition, dangling, restart, alpha)

    # Seeds and papers no deck may show are dropped before the cut, so the
    # top_k slots go to proposable papers only (task 127 finding 5).
    inadmissible = np.zeros(len(node_by_index), dtype=bool)
    inadmissible[rows_of(_inadmissible_ids(db))] = True
    output: dict[str, dict[str, float]] = {}
    for column, scope in enumerate(scopes):
        excluded = inadmissible.copy()
        excluded[seed_rows[scope]] = True
        output[scope] = _top_scores(node_by_index, rank[:, column], excluded, top_k)
    return output


def _transition_matrix(edges: list[tuple[str, str]]) -> tuple:
    """Index the graph's papers and build the walk's column-stochastic transition matrix.

    Parameters
    ----------
    edges : list of (str, str)
        ``(citing_paper_id, cited_paper_id)`` pairs, both local papers.

    Returns
    -------
    node_by_index : list of str
        The papers' ids, sorted, so a row's index orders it by id.
    transition : scipy.sparse.csr_matrix
        Citations read in both directions, each column scaled to sum to 1
        (float64, the walk's own precision).
    dangling : numpy.ndarray
        True for a paper with no edge (its mass returns through the restart).
    """
    import numpy as np
    from scipy import sparse

    # One sorted index for every paper an edge touches; each edge end becomes its row.
    node_by_index = sorted({node for edge in edges for node in edge})
    index_of = {node: index for index, node in enumerate(node_by_index)}
    ends = np.fromiter(
        (index_of[node] for edge in edges for node in edge), dtype=np.int64, count=2 * len(edges)
    )
    n_nodes = len(node_by_index)
    adjacency = sparse.coo_matrix(
        (np.ones(len(edges), dtype=np.float64), (ends[0::2], ends[1::2])),
        shape=(n_nodes, n_nodes),
    ).tocsr()
    # A citation links both papers, whichever cites the other.
    adjacency = adjacency + adjacency.T

    # Column-normalise to a stochastic matrix. Dangling mass returns through
    # the personalized restart distribution, not a uniform/global substitute.
    out_degree = np.asarray(adjacency.sum(axis=0)).ravel()
    inv = np.divide(1.0, out_degree, out=np.zeros_like(out_degree), where=out_degree > 0)
    transition = (adjacency @ sparse.diags(inv)).tocsr()
    return node_by_index, transition, out_degree == 0


def _iteration_cap(alpha: float) -> int:
    """The number of steps after which every walk has met :data:`CONVERGENCE_TOL`.

    Parameters
    ----------
    alpha : float
        Probability of following an edge, in (0, 1).

    Returns
    -------
    int
        The smallest k with ``2 * alpha**k < CONVERGENCE_TOL``, plus one.

    Notes
    -----
    One step contracts the walk by ``alpha`` in L1 and two distributions differ
    by at most 2, so the change of step k is at most ``2 * alpha**(k - 1)``.
    The cap therefore never stops a walk before its tolerance: 119 steps at
    alpha 0.85, where a fixed cap of 60 relied on the graph mixing fast.
    """
    return math.ceil(math.log(CONVERGENCE_TOL / 2.0) / math.log(alpha)) + 1


def _power_iterate(transition, dangling, restart, alpha: float):
    """Run the personalized walks of all restart columns in one sparse product per step.

    Parameters
    ----------
    transition : scipy.sparse.csr_matrix
        (n, n) column-stochastic transition matrix.
    dangling : numpy.ndarray
        (n,) True for a paper with no edge.
    restart : numpy.ndarray
        (n, k) restart distributions, one column per scope (an all-zero column
        stays zero).
    alpha : float
        Probability of following an edge rather than restarting.

    Returns
    -------
    numpy.ndarray
        (n, k) stationary distributions. A column stops moving at the first
        step that changes it by less than :data:`CONVERGENCE_TOL` (L1), so each
        equals the walk of its scope alone.
    """
    import numpy as np

    rank = restart.copy()
    moving = np.ones(restart.shape[1], dtype=bool)
    for _ in range(_iteration_cap(alpha)):
        # Mass on papers with no edge restarts from the seeds, as the teleport does.
        dangling_mass = rank[dangling].sum(axis=0)
        nxt = alpha * (transition @ rank + restart * dangling_mass) + (1.0 - alpha) * restart
        # Renormalise each walk against rounding drift (an empty column stays zero).
        totals = nxt.sum(axis=0)
        nxt /= np.where(totals > 0, totals, 1.0)
        change = np.abs(nxt - rank).sum(axis=0)
        # Only the columns still moving take the step; a converged column is final.
        rank[:, moving] = nxt[:, moving]
        moving &= change >= CONVERGENCE_TOL
        if not moving.any():
            break
    return rank


def _top_scores(node_by_index, rank, excluded, top_k: int) -> dict[str, float]:
    """The ``top_k`` best-scored proposable papers of one walk, best scaled to 1.

    Parameters
    ----------
    node_by_index : list of str
        (n,) paper ids, sorted.
    rank : numpy.ndarray
        (n,) the walk's stationary distribution.
    excluded : numpy.ndarray
        (n,) True for a seed or a paper no deck may show.
    top_k : int
        How many papers to keep (at least one).

    Returns
    -------
    dict
        ``{paper_id: score}`` best first, ties by paper id; empty when no
        paper is reachable.
    """
    import numpy as np

    candidates = np.flatnonzero(~excluded & (rank > 0.0))
    if not candidates.size:
        return {}
    # Highest score first; equal scores in id order (rows are sorted by id).
    order = candidates[np.lexsort((candidates, -rank[candidates]))][: max(1, top_k)]
    top = float(rank[order[0]]) or 1.0
    return {str(node_by_index[index]): round(float(rank[index]) / top, 6) for index in order}


def _load_edges(db: sqlite3.Connection) -> list[tuple[str, str]]:
    """Citation edges as ``(citing_paper_id, cited_paper_id)`` pairs.

    Only edges where BOTH endpoints are local papers are used: an edge to a
    work we hold no row for cannot be scored or recommended, and including it
    would inflate the graph with millions of dangling nodes for no gain.
    """
    # One JSON value, not one Python row per edge. Each fetched row is a round trip
    # through the GIL, and a walk over this table fought every other thread for
    # 13 s: a writer holding the gate slowed to a crawl behind it (2026-10-31).
    edges = db.execute(
        f"""
        SELECT json_group_array(json_array(pr.paper_id, q.id))
        FROM publication_references pr
        JOIN papers q ON q.openalex_id = 'W' || pr.referenced_work_id
        JOIN papers p ON p.id = pr.paper_id
        WHERE COALESCE(TRIM(pr.referenced_work_id), '') != ''
          AND {standalone_paper_sql('p')}
          AND {standalone_paper_sql('q')}
        """
    ).fetchone()[0]
    return [(str(src), str(dst)) for src, dst in json.loads(edges) if src and dst]


def _inadmissible_ids(db: sqlite3.Connection) -> set[str]:
    """Ids of the papers no non-collection lens may propose.

    Parameters
    ----------
    db : sqlite3.Connection
        Connection the ids are read on.

    Returns
    -------
    set of str
        The rows named by ``sql_helpers.inadmissible_paper_ids_sql``: Library,
        judged, rejected and subordinate papers.
    """
    rows = db.execute(inadmissible_paper_ids_sql(collection_lens=False)).fetchall()
    return {str(row[0]) for row in rows if row[0]}


def _load_seed_ids(db: sqlite3.Connection, seed_scope: str) -> list[str]:
    """Paper ids the walk restarts from."""
    where = (
        f"COALESCE(p.rating, 0) >= {POSITIVE_RATING} AND {taste_paper_sql('p')}"
        if seed_scope == SEED_LOVED
        else taste_paper_sql("p")
    )
    rows = db.execute(
        f"SELECT p.id FROM papers p WHERE {where} AND {standalone_paper_sql('p')}"
    ).fetchall()
    return [str(r["id"]) for r in rows if r["id"]]
