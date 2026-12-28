"""Local citation retrieval over cached edges and frontier metadata."""

from __future__ import annotations

import json
import math
import sqlite3
from typing import Any

from alma.core.scoring_math import rrf_weight
from alma.core.sql_helpers import (
    IN_ID_LIST,
    admissible_candidate_sql,
    id_list,
    inadmissible_paper_ids_sql,
    inadmissible_work_ids_sql,
    standalone_citer_sql,
    standalone_paper_sql,
)
from alma.core.time import utcnow_iso

from ..frontier import load_frontier_candidates, new_lead_references
from ..ppr import PPR_CACHED_TOP_K, SEED_LIBRARY, SEED_LOVED, compute_ppr_variants
from ..seed_profile import split_preference_pubs
from ._common import (
    FAMILY_CITATION,
    LOCAL_PAPER_SELECT,
    attach_hits,
    candidate_dedup_key,
    local_paper_candidate,
    new_paper_cutoff,
)


def _retrieve_graph_channel(
    db: sqlite3.Connection,
    lens: dict,
    seeds: list[dict],
    *,
    limit: int,
) -> tuple[list[dict], dict[str, Any]]:
    """Retrieve graph candidates without any HTTP on refresh hot path."""

    # The deck admission rule depends on the lens type (a collection lens keeps
    # Library papers); every sub-run applies it before its own budget.
    collection_lens = lens.get("context_type") == "collection"
    seed_ids = [str(seed.get("id") or "").strip() for seed in seeds]
    seed_ids = [paper_id for paper_id in seed_ids if paper_id]
    if not seed_ids:
        return [], _summary()

    # Direct references follow the positive seeds only: a disliked seed's
    # reference list says nothing about what the lens wants.
    positive_ids = [
        str(seed.get("id")) for seed in split_preference_pubs(seeds)[0] if seed.get("id")
    ]
    direct = _direct_reference_candidates(
        db, positive_ids, limit=max(limit * 2, 50), collection_lens=collection_lens
    )
    attach_hits(
        direct,
        family=FAMILY_CITATION,
        retriever_id="graph:direct_reference",
        source_api="local",
        relation="reference",
        query_key="lens_seeds",
    )

    coupling = _bibliographic_coupling_candidates(
        db,
        seed_ids,
        limit=max(limit * 2, 50),
        collection_lens=collection_lens,
    )
    attach_hits(
        coupling,
        family=FAMILY_CITATION,
        retriever_id="graph:bibliographic_coupling",
        source_api="local",
        relation="bibliographic_coupling",
        query_key="lens_seeds",
    )

    cocitation = _cocitation_candidates(
        db,
        seed_ids,
        limit=max(limit * 2, 50),
        collection_lens=collection_lens,
    )
    attach_hits(
        cocitation,
        family=FAMILY_CITATION,
        retriever_id="graph:cocitation",
        source_api="local",
        relation="cocitation",
        query_key="lens_seeds",
    )

    # The walk is cached at PPR_CACHED_TOP_K, so reading all of it costs no
    # extra walk. Admission runs over that whole ranking and the budget is cut
    # after it, so a dropped paper never takes an eligible paper's slot.
    ppr_budget = max(limit * 3, 100)
    ppr_scores = compute_ppr_variants(db, top_k=PPR_CACHED_TOP_K)
    ppr_library = _ppr_candidates(
        db,
        ppr_scores[SEED_LIBRARY],
        score_field="ppr_library",
        collection_lens=collection_lens,
    )[:ppr_budget]
    attach_hits(
        ppr_library,
        family=FAMILY_CITATION,
        retriever_id="graph:ppr_library",
        source_api="local",
        relation="ppr",
        seed_key=SEED_LIBRARY,
    )

    ppr_loved = _ppr_candidates(
        db,
        ppr_scores[SEED_LOVED],
        score_field="ppr_loved",
        collection_lens=collection_lens,
    )[:ppr_budget]
    attach_hits(
        ppr_loved,
        family=FAMILY_CITATION,
        retriever_id="graph:ppr_loved",
        source_api="local",
        relation="ppr",
        seed_key=SEED_LOVED,
    )

    merged: dict[str, dict] = {}
    for run in (direct, coupling, cocitation, ppr_library, ppr_loved):
        for candidate in run:
            key = candidate_dedup_key(candidate)
            existing = merged.get(key)
            if existing is None:
                merged[key] = candidate
                continue
            existing.setdefault("retrieval_hits", []).extend(
                candidate.get("retrieval_hits") or []
            )
            for field in (
                "ppr_library",
                "ppr_loved",
                "coupling_count",
                "cocitation_count",
                "seed_overlap",
                "reference_support_count",
            ):
                if candidate.get(field) is not None:
                    existing[field] = max(
                        float(existing.get(field) or 0.0),
                        float(candidate.get(field) or 0.0),
                    )
            if float(candidate.get("score") or 0.0) > float(
                existing.get("score") or 0.0
            ):
                existing["score"] = candidate["score"]

    # The cut fuses the sub-runs by rank (reciprocal rank fusion): each sub-run
    # scales its score to its own top, so raw scores from different sub-runs are
    # not comparable, and one run of near-1.0 scores would take every slot. A work
    # several sub-runs return gains from each.
    fused = {
        key: sum(rrf_weight(hit.rank) for hit in candidate.get("retrieval_hits") or [])
        for key, candidate in merged.items()
    }
    order = sorted(merged, key=lambda key: (-fused[key], key))
    ranked = [merged[key] for key in order[: max(1, int(limit))]]

    # New papers by what they cite, with their own budget: every run above needs
    # a paper that others cite or whose references are in the corpus.
    citing = _new_citing_candidates(db, positive_ids, limit=limit, collection_lens=collection_lens)
    attach_hits(
        citing,
        family=FAMILY_CITATION,
        retriever_id="graph:new_citing",
        source_api="local",
        relation="cites",
        query_key="lens_seeds",
    )
    return [*ranked, *citing], {
        "seed_total": len(seed_ids),
        "direct_reference_candidates": len(direct),
        "bibliographic_coupling_candidates": len(coupling),
        "cocitation_candidates": len(cocitation),
        "ppr_library_candidates": len(ppr_library),
        "ppr_loved_candidates": len(ppr_loved),
        "new_citing_candidates": len(citing),
        "network_calls": 0,
    }


def _new_citing_candidates(
    db: sqlite3.Connection,
    seed_ids: list[str],
    *,
    limit: int,
    collection_lens: bool = False,
) -> list[dict]:
    """New papers that cite the lens seeds, the most devoted to them first.

    A new paper has no citer yet, but its own reference list says what it is
    about. The score is the number of seeds it cites over the square root of its
    list length (Salton's cosine up to a constant), so a review with 300
    references does not win by its length; it is normalised by the lane's top.

    Parameters
    ----------
    db : sqlite3.Connection
        Open connection.
    seed_ids : list[str]
        The lens's positive seed paper ids.
    limit : int
        The lane's budget of new papers.
    collection_lens : bool
        True for a collection lens (deck admission rule).

    Returns
    -------
    list[dict]
        Candidates in rank order, local papers and frontier leads.
    """
    since = new_paper_cutoff()
    seed_works = {
        int(row[0])
        for row in db.execute(
            f"""
            SELECT SUBSTR(openalex_id, 2) FROM papers
            WHERE id {IN_ID_LIST} AND openalex_id GLOB 'W[0-9]*'
            """,
            [id_list(seed_ids)],
        )
    }
    # (seeds cited, references) per new paper: corpus papers from the citation
    # table, leads from their stored reference list.
    cited: dict[tuple[str, str], tuple[int, int]] = {}
    for paper_id, references, seeds_cited in db.execute(
        f"""
        SELECT pr.paper_id, COUNT(*), SUM(pr.referenced_work_id {IN_ID_LIST})
        FROM publication_references pr
        WHERE pr.paper_id IN (SELECT id FROM papers WHERE publication_date >= ?)
          AND pr.paper_id NOT IN ({inadmissible_paper_ids_sql(collection_lens=collection_lens)})
        GROUP BY pr.paper_id
        """,
        [id_list(seed_works), since],
    ):
        cited["paper", str(paper_id)] = (int(seeds_cited or 0), int(references))
    for frontier_key, works in new_lead_references(db, published_since=since).items():
        numbers = {int(work[1:]) for work in works if work[1:].isdigit()}
        cited["lead", frontier_key] = (len(numbers & seed_works), len(numbers))

    scores = {key: n / math.sqrt(references) for key, (n, references) in cited.items() if n}
    order = sorted(scores, key=lambda key: (-scores[key], key))[: max(1, int(limit))]
    papers = _candidates_by_paper_id(
        db,
        [paper_id for kind, paper_id in order if kind == "paper"],
        collection_lens=collection_lens,
    )
    leads = load_frontier_candidates(db, [key for kind, key in order if kind == "lead"])
    out: list[dict] = []
    for kind, identity in order:
        candidate = (papers if kind == "paper" else leads).get(identity)
        if candidate is None:
            continue
        candidate.update(
            {
                "score": round(scores[kind, identity] / scores[order[0]], 6),
                "source_type": "graph_citing",
                "source_api": "local",
                "source_key": "lens_seeds",
            }
        )
        out.append(candidate)
    return out


def _direct_reference_candidates(
    db: sqlite3.Connection,
    seed_ids: list[str],
    *,
    limit: int,
    collection_lens: bool = False,
) -> list[dict]:
    """Works the lens seeds cite, ranked by how many of those seeds cite them.

    Seed support (distinct standalone seeds with a stored edge to the work)
    orders the lane and gives its score, normalised by the lane's top support;
    how many corpus papers cite the work only breaks ties, then the work id.
    A work many seeds cite is what the lens is about; a work the whole corpus
    cites is merely popular.

    Parameters
    ----------
    db : sqlite3.Connection
        Open connection.
    seed_ids : list[str]
        The lens's positive seed paper ids (the caller drops disliked seeds).
    limit : int
        The lane's budget of cited works.
    collection_lens : bool
        True for a collection lens (deck admission rule).

    Returns
    -------
    list[dict]
        Candidates in rank order, local papers and frontier leads.
    """
    # A cited work the deck would drop is excluded before the LIMIT, so the
    # budget goes to works the deck can show (task 127 finding 5).
    rows = db.execute(
        f"""
        SELECT CAST(pr.referenced_work_id AS TEXT) AS rid,
               COUNT(DISTINCT pr.paper_id) AS corpus_overlap,
               COUNT(DISTINCT CASE WHEN pr.paper_id {IN_ID_LIST} THEN pr.paper_id END)
                   AS seed_overlap
        FROM publication_references pr
        WHERE pr.referenced_work_id IN (
            SELECT DISTINCT referenced_work_id
            FROM publication_references
            WHERE paper_id {IN_ID_LIST}
        )
          AND {standalone_citer_sql("pr.paper_id")}
          AND pr.referenced_work_id NOT IN ({inadmissible_work_ids_sql(collection_lens=collection_lens)})
        GROUP BY pr.referenced_work_id
        ORDER BY seed_overlap DESC, corpus_overlap DESC, pr.referenced_work_id
        LIMIT ?
        """,
        [id_list(seed_ids), id_list(seed_ids), max(1, int(limit))],
    ).fetchall()
    if not rows:
        return []

    work_ids = [f"W{row['rid']}" for row in rows]
    candidates = _candidates_by_openalex_id(db, work_ids, collection_lens=collection_lens)
    top_support = max(int(row["seed_overlap"] or 0) for row in rows) or 1
    out: list[dict] = []
    for row in rows:
        work_id = f"W{row['rid']}"
        candidate = candidates.get(work_id)
        if not candidate:
            continue
        seed_support = int(row["seed_overlap"] or 0)
        candidate.update(
            {
                "score": round(seed_support / top_support, 6),
                "reference_support_count": int(row["corpus_overlap"] or 0),
                "seed_overlap": seed_support,
                "source_type": "graph_reference",
                "source_api": "local",
                "source_key": "lens_seeds",
            }
        )
        out.append(candidate)
    return out


def _bibliographic_coupling_candidates(
    db: sqlite3.Connection,
    seed_ids: list[str],
    *,
    limit: int,
    collection_lens: bool = False,
) -> list[dict]:
    """Local papers sharing references with the lens seeds.

    Parameters
    ----------
    db : sqlite3.Connection
        Open connection.
    seed_ids : list[str]
        The lens seed paper ids.
    limit : int
        The lane's budget of coupled papers.
    collection_lens : bool
        True for a collection lens (deck admission rule).

    Returns
    -------
    list[dict]
        Candidates in rank order.
    """
    # The coupled paper is both the citing row and the candidate: excluding the
    # inadmissible ids drops subordinate citers (D15) and papers the deck would
    # drop, before the LIMIT.
    rows = db.execute(
        f"""
        WITH seed_references AS (
            SELECT DISTINCT referenced_work_id
            FROM publication_references
            WHERE paper_id {IN_ID_LIST}
        )
        SELECT pr.paper_id,
               COUNT(DISTINCT pr.referenced_work_id) AS overlap
        FROM publication_references pr
        JOIN seed_references sr
          ON sr.referenced_work_id = pr.referenced_work_id
        WHERE pr.paper_id NOT {IN_ID_LIST}
          AND pr.paper_id NOT IN ({inadmissible_paper_ids_sql(collection_lens=collection_lens)})
        GROUP BY pr.paper_id
        ORDER BY overlap DESC, pr.paper_id
        LIMIT ?
        """,
        [id_list(seed_ids), id_list(seed_ids), max(1, int(limit))],
    ).fetchall()
    candidates = _candidates_by_paper_id(
        db,
        [str(row["paper_id"]) for row in rows],
        collection_lens=collection_lens,
    )
    top_overlap = max((int(row["overlap"] or 0) for row in rows), default=1)
    out: list[dict] = []
    for row in rows:
        paper_id = str(row["paper_id"])
        candidate = candidates.get(paper_id)
        if not candidate:
            continue
        overlap = int(row["overlap"] or 0)
        candidate.update(
            {
                "score": round(overlap / max(1, top_overlap), 6),
                "coupling_count": overlap,
                "source_type": "graph_coupling",
                "source_api": "local",
                "source_key": "lens_seeds",
            }
        )
        out.append(candidate)
    return out


def _cocitation_candidates(
    db: sqlite3.Connection,
    seed_ids: list[str],
    *,
    limit: int,
    collection_lens: bool = False,
) -> list[dict]:
    """Works cited alongside a lens seed by papers in the local corpus.

    Parameters
    ----------
    db : sqlite3.Connection
        Open connection.
    seed_ids : list[str]
        The lens seed paper ids.
    limit : int
        The lane's budget of co-cited works.
    collection_lens : bool
        True for a collection lens (deck admission rule).

    Returns
    -------
    list[dict]
        Candidates in rank order, local papers and frontier leads.
    """

    seed_rows = db.execute(
        f"""
        SELECT CAST(SUBSTR(openalex_id, 2) AS INTEGER) AS work_id
        FROM papers
        WHERE id {IN_ID_LIST}
          AND openalex_id GLOB 'W[0-9]*'
        """,
        [id_list(seed_ids)],
    ).fetchall()
    seed_work_ids = [
        int(row["work_id"])
        for row in seed_rows
        if row["work_id"] is not None
    ]
    if not seed_work_ids:
        return []
    rows = db.execute(
        f"""
        WITH seed_citers AS (
            SELECT DISTINCT paper_id
            FROM publication_references
            WHERE referenced_work_id {IN_ID_LIST}
              AND {standalone_citer_sql("paper_id")}
        )
        SELECT CAST(pr.referenced_work_id AS TEXT) AS rid,
               COUNT(DISTINCT pr.paper_id) AS cocitation_count
        FROM publication_references pr
        JOIN seed_citers sc ON sc.paper_id = pr.paper_id
        WHERE pr.referenced_work_id NOT {IN_ID_LIST}
          AND pr.referenced_work_id NOT IN ({inadmissible_work_ids_sql(collection_lens=collection_lens)})
        GROUP BY pr.referenced_work_id
        ORDER BY cocitation_count DESC, pr.referenced_work_id
        LIMIT ?
        """,
        [id_list(seed_work_ids), id_list(seed_work_ids), max(1, int(limit))],
    ).fetchall()
    candidates = _candidates_by_openalex_id(
        db,
        [f"W{row['rid']}" for row in rows],
        collection_lens=collection_lens,
    )
    top_count = max(
        (int(row["cocitation_count"] or 0) for row in rows),
        default=1,
    )
    out: list[dict] = []
    for row in rows:
        work_id = f"W{row['rid']}"
        candidate = candidates.get(work_id)
        if not candidate:
            continue
        count = int(row["cocitation_count"] or 0)
        candidate.update(
            {
                "score": round(count / max(1, top_count), 6),
                "cocitation_count": count,
                "source_type": "graph_cocitation",
                "source_api": "local",
                "source_key": "lens_seeds",
            }
        )
        out.append(candidate)
    return out


def _candidates_by_paper_id(
    db: sqlite3.Connection,
    paper_ids: list[str],
    *,
    collection_lens: bool,
) -> dict[str, dict]:
    """Load the admissible paper candidates in bounded chunks."""

    out: dict[str, dict] = {}
    for offset in range(0, len(paper_ids), 400):
        chunk = paper_ids[offset : offset + 400]
        placeholders = ",".join("?" for _ in chunk)
        rows = db.execute(
            f"""
            SELECT {LOCAL_PAPER_SELECT}
            FROM papers
            WHERE id IN ({placeholders})
              AND {admissible_candidate_sql('', collection_lens=collection_lens)}
              AND {standalone_paper_sql('papers')}
            """,
            chunk,
        ).fetchall()
        for row in rows:
            out[str(row["id"])] = local_paper_candidate(row)
    return out


def _candidates_by_openalex_id(
    db: sqlite3.Connection,
    work_ids: list[str],
    *,
    collection_lens: bool,
) -> dict[str, dict]:
    """Load the admissible corpus papers, else the live frontier leads, by OpenAlex id."""
    work_ids = list(dict.fromkeys(work_ids))
    out: dict[str, dict] = {}
    for offset in range(0, len(work_ids), 400):
        chunk = work_ids[offset : offset + 400]
        placeholders = ",".join("?" for _ in chunk)
        paper_rows = db.execute(
            f"""
            SELECT {LOCAL_PAPER_SELECT}
            FROM papers
            WHERE openalex_id IN ({placeholders})
              AND {admissible_candidate_sql('', collection_lens=collection_lens)}
              AND {standalone_paper_sql('papers')}
            """,
            chunk,
        ).fetchall()
        for row in paper_rows:
            out[str(row["openalex_id"])] = local_paper_candidate(row)

        frontier_rows = db.execute(
            f"""
            SELECT frontier_key, title, authors, doi, openalex_id, s2_id, year,
                   venue, cited_by_count, coupling_count, metadata
            FROM discovery_frontier
            WHERE openalex_id IN ({placeholders})
              AND (expires_at IS NULL OR expires_at > ?)
            """,
            [*chunk, utcnow_iso()],
        ).fetchall()
        for row in frontier_rows:
            work_id = str(row["openalex_id"] or "")
            if work_id in out:
                continue
            try:
                candidate = json.loads(row["metadata"] or "{}")
            except (TypeError, ValueError):
                candidate = {}
            if not isinstance(candidate, dict):
                candidate = {}
            candidate.update(
                {
                    "frontier_key": row["frontier_key"],
                    "title": row["title"] or "",
                    "authors": row["authors"] or "",
                    "doi": row["doi"] or "",
                    "openalex_id": work_id,
                    "semantic_scholar_id": row["s2_id"] or "",
                    "year": row["year"],
                    "journal": row["venue"] or "",
                    "cited_by_count": row["cited_by_count"] or 0,
                    "coupling_count": row["coupling_count"] or 0,
                }
            )
            out[work_id] = candidate
    return out


def _ppr_candidates(
    db: sqlite3.Connection,
    scores: dict[str, float],
    *,
    score_field: str,
    collection_lens: bool = False,
) -> list[dict]:
    """The admissible papers of a PPR ranking, in its order.

    Parameters
    ----------
    db : sqlite3.Connection
        Open connection.
    scores : dict[str, float]
        ``{paper_id: score}`` in rank order.
    score_field : str
        The candidate field that carries the score (``ppr_library``, ``ppr_loved``).
    collection_lens : bool
        True for a collection lens (deck admission rule).

    Returns
    -------
    list[dict]
        Candidates in the ranking's order; the caller cuts its budget.
    """
    if not scores:
        return []
    by_id: dict[str, dict] = {}
    paper_ids = list(scores)
    for offset in range(0, len(paper_ids), 400):
        chunk = paper_ids[offset : offset + 400]
        placeholders = ",".join("?" for _ in chunk)
        rows = db.execute(
            f"""
            SELECT {LOCAL_PAPER_SELECT}
            FROM papers
            WHERE id IN ({placeholders})
              AND {admissible_candidate_sql('', collection_lens=collection_lens)}
              AND {standalone_paper_sql('papers')}
            """,
            chunk,
        ).fetchall()
        for row in rows:
            by_id[str(row["id"])] = local_paper_candidate(row)
    out: list[dict] = []
    for paper_id, score in scores.items():
        candidate = by_id.get(paper_id)
        if not candidate:
            continue
        candidate.update(
            {
                "score": float(score),
                score_field: float(score),
                "source_type": score_field,
                "source_api": "local",
            }
        )
        out.append(candidate)
    return out


def _summary() -> dict[str, Any]:
    return {
        "seed_total": 0,
        "direct_reference_candidates": 0,
        "bibliographic_coupling_candidates": 0,
        "cocitation_candidates": 0,
        "ppr_library_candidates": 0,
        "ppr_loved_candidates": 0,
        "new_citing_candidates": 0,
        "network_calls": 0,
    }
