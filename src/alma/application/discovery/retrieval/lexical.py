"""Local lexical retrieval over corpus plus offline candidate frontier."""

from __future__ import annotations

import heapq
import sqlite3
from array import array
from dataclasses import dataclass, field

from alma.core import text_index
from alma.core.scoring_math import (
    prepare_query_match_candidate,
    query_match_score_prepared,
    query_tokens,
    rrf_weight,
)
from alma.core.sql_helpers import standalone_paper_sql, unjudged_candidate_sql

from ..frontier import iter_frontier_candidates, live_frontier_keys, load_frontier_candidates
from ..seed_profile import _extract_keywords
from ._common import (
    FAMILY_LEXICAL,
    LOCAL_PAPER_SELECT,
    _candidate_key,
    attach_hits,
    local_paper_candidate,
)

_MAX_TOPIC_QUERIES = 8
_PER_QUERY_LIMIT = 25
# Text-index candidates per topic (bm25), scored with the lane's own rule.
# Measured on the 69k-paper Pi-scale copy (ledger 113): see _local_paper_rows.
_INDEX_CANDIDATES = 500
_UNRANKED = float(1 << 30)


def _retrieve_lexical_channel(
    db: sqlite3.Connection,
    lens: dict,
    seeds: list[dict],
    *,
    limit: int,
) -> list[dict]:
    """Rank cached candidates per topic, then fuse topic runs with RRF.

    One pass over the pool scores every row against every topic; only each
    topic's top rows become candidate dicts again. The lane used to hold the
    whole pool as dicts and re-normalise every row once per topic: on a 24.6k
    pool with 8 topics that was 11.6 of 14.4 s and +322 MB, and on a Pi with
    ~3.7x the papers it ran past the 60 s lane deadline (task 111).
    """

    topics = _lexical_query_terms(lens, seeds)
    if not topics:
        return []
    pool = _score_local_pool(db, [query_tokens(topic) for topic in topics])
    if not pool.size:
        return []

    winners = [
        _top_positions(pool.scores[index], pool.tie_ranks[index], _PER_QUERY_LIMIT)
        for index in range(len(topics))
    ]
    candidates = _materialize_positions(
        db, pool, {position for top in winners for position, _score in top}
    )

    runs: list[tuple[str, list[dict]]] = []
    for topic, top in zip(topics, winners):
        # A fresh dict per topic run: `attach_hits` and `_fuse_runs` mutate
        # them, and each run must carry its own hit.
        ranked = [
            {**candidates[position], "score": score}
            for position, score in top
            if position in candidates
        ]
        if not ranked:
            continue
        attach_hits(
            ranked,
            family=FAMILY_LEXICAL,
            retriever_id="lexical:topic",
            source_api="local",
            query_key=topic,
        )
        runs.append((topic, ranked))
    return _fuse_runs(runs, limit=limit)


def _lexical_query_terms(lens: dict, seeds: list[dict]) -> list[str]:
    config = lens.get("context_config") or {}
    explicit_topics = (
        config.get("topics") if isinstance(config.get("topics"), list) else None
    )
    if lens["context_type"] == "topic_keyword":
        keyword = str(config.get("keyword") or config.get("query") or "").strip()
        explicit_topics = [keyword] if keyword else []
    topics = _extract_keywords(seeds, explicit=explicit_topics, max_keywords=10)

    from ..lens_crud import _resolve_lens_branch_controls

    for direction in _resolve_lens_branch_controls(lens).get(
        "custom_directions"
    ) or []:
        for term in direction.get("terms") or []:
            term = str(term).strip()
            if term and term not in topics:
                topics.append(term)
    return topics[:_MAX_TOPIC_QUERIES]


@dataclass
class _ScoredPool:
    """Every pool row's score per topic, without holding the rows themselves.

    A position is one candidate identity (`_candidate_key`), in the order the
    pool first met it: searchable non-Library papers, then live frontier leads
    not already among them. A paper key met twice keeps its first position and
    its last row, and a frontier lead never replaces a paper, exactly as the
    dict-built pool did.
    """

    paper_ids: list[str | None] = field(default_factory=list)
    frontier_keys: list[str | None] = field(default_factory=list)
    scores: list[array] = field(default_factory=list)
    # Per topic, the text index's relevance rank of each position (0 = best),
    # `_UNRANKED` for frontier leads and for every row of a scan. It breaks ties
    # of the lane's own score: a one-word topic gives 1.0 to every paper with
    # the word in its title, often thousands, and the index's bm25 order picks
    # the most relevant of them instead of the oldest rows (ledger 113).
    tie_ranks: list[array] = field(default_factory=list)
    # "text index" when the full-text index chose the papers, "scan" otherwise.
    paper_source: str = "scan"

    @property
    def size(self) -> int:
        return len(self.paper_ids)


def _score_local_pool(
    db: sqlite3.Connection, queries: list[tuple[str, list[str]]]
) -> _ScoredPool:
    """Stream the pool once: normalise each row once, score it for every query."""

    pool = _ScoredPool(scores=[array("d") for _ in queries], tie_ranks=[array("d") for _ in queries])
    position_by_key: dict[str, int] = {}

    def score(candidate: dict) -> list[float]:
        title_norm, strong, abstract_norm, abstract_tokens = (
            prepare_query_match_candidate(candidate)
        )
        return [
            query_match_score_prepared(
                query_norm,
                tokens,
                title_norm=title_norm,
                strong_tokens=strong,
                abstract_norm=abstract_norm,
                abstract_tokens=abstract_tokens,
            )
            for query_norm, tokens in queries
        ]

    def place(
        key: str, paper_id: str | None, frontier_key: str | None, values: list[float], ranks: list[float]
    ) -> None:
        position = position_by_key.get(key)
        if position is None:
            position_by_key[key] = pool.size
            pool.paper_ids.append(paper_id)
            pool.frontier_keys.append(frontier_key)
            for column, value in zip(pool.scores, values):
                column.append(value)
            for column, rank in zip(pool.tie_ranks, ranks):
                column.append(rank)
            return
        pool.paper_ids[position] = paper_id
        pool.frontier_keys[position] = frontier_key
        for column, value in zip(pool.scores, values):
            column[position] = value
        for column, rank in zip(pool.tie_ranks, ranks):
            column[position] = rank

    unranked = [_UNRANKED] * len(queries)
    rows, pool.paper_source, index_ranks = _local_paper_rows(db, queries)
    for row in rows:
        candidate = local_paper_candidate(row)
        paper_id = str(row["id"])
        ranks = [float(by_id.get(paper_id, _UNRANKED)) for by_id in index_ranks] or unranked
        place(_candidate_key(candidate), paper_id, None, score(candidate), ranks)

    # Leads are decoded one at a time and dropped after scoring; the winners
    # are read again by key in `_materialize_positions`.
    for lead in iter_frontier_candidates(db, live_frontier_keys(db)):
        key = _candidate_key(lead)
        if key in position_by_key:
            continue
        place(key, None, str(lead["frontier_key"]), score(lead), unranked)
    return pool


def _local_paper_rows(db: sqlite3.Connection, queries: list[tuple[str, list[str]]]):
    """The unjudged standalone papers the lane scores, in rowid order (the tie-break).

    With the full-text index built (`core.text_index`), only each topic's best
    `_INDEX_CANDIDATES` papers by bm25 are read and scored; without it, every
    such paper is (the scan the index replaces; a database whose one-time index
    build has not finished). Returns ``(rows, source, ranks)``: ``ranks`` holds,
    per query, each candidate's bm25 rank (empty for a scan).
    """
    usable = f"{unjudged_candidate_sql('p')} AND {standalone_paper_sql('p')}"
    if not text_index.is_ready(db):
        return (
            db.execute(f"SELECT {LOCAL_PAPER_SELECT} FROM papers p WHERE {usable} ORDER BY p.rowid"),
            "scan",
            [],
        )
    ranks: list[dict[str, int]] = []
    for _query_norm, tokens in queries:
        found = text_index.candidate_paper_ids(db, tokens, limit=_INDEX_CANDIDATES, where_sql=usable)
        ranks.append({paper_id: rank for rank, paper_id in enumerate(found)})
    ids = sorted({paper_id for by_id in ranks for paper_id in by_id})
    rows = []
    for start in range(0, len(ids), 500):
        chunk = ids[start : start + 500]
        rows.extend(
            db.execute(
                f"SELECT p.rowid AS pool_order, {LOCAL_PAPER_SELECT} FROM papers p "
                f"WHERE p.id IN ({','.join('?' * len(chunk))}) AND {usable}",
                chunk,
            ).fetchall()
        )
    rows.sort(key=lambda row: row["pool_order"])
    return rows, "text index", ranks


def _top_positions(scores: array, tie_ranks: array, limit: int) -> list[tuple[int, float]]:
    """The ``limit`` best positions with a positive score, best first.

    Equal scores go to the better text-index rank, then to pool order
    (`heapq.nlargest` equals ``sorted(..., reverse=True)[:limit]``, so it is
    stable). For a scan every rank is `_UNRANKED`: pool order, as before.
    """

    top = heapq.nlargest(limit, range(len(scores)), key=lambda p: (scores[p], -tie_ranks[p]))
    return [(position, scores[position]) for position in top if scores[position] > 0.0]


def _materialize_positions(
    db: sqlite3.Connection, pool: _ScoredPool, positions: set[int]
) -> dict[int, dict]:
    """Candidate dicts for the winning positions only, read again by paper id or lead key.

    A row that left the pool between the two reads (a paper saved, a lead
    expired) is simply absent from the answer.
    """

    out: dict[int, dict] = {}
    by_paper_id: dict[str, int] = {}
    by_frontier_key: dict[str, int] = {}
    for position in positions:
        frontier_key = pool.frontier_keys[position]
        if frontier_key is not None:
            by_frontier_key[frontier_key] = position
        else:
            by_paper_id[str(pool.paper_ids[position])] = position
    for frontier_key, lead in load_frontier_candidates(db, sorted(by_frontier_key)).items():
        lead.update({"source_type": "lexical_frontier", "source_api": "local"})
        out[by_frontier_key[frontier_key]] = lead
    if by_paper_id:
        ids = sorted(by_paper_id)
        rows = db.execute(
            f"SELECT {LOCAL_PAPER_SELECT} FROM papers WHERE id IN ({','.join('?' * len(ids))})",
            ids,
        ).fetchall()
        for row in rows:
            candidate = local_paper_candidate(row)
            candidate.update({"source_type": "lexical_local", "source_api": "local"})
            out[by_paper_id[str(row["id"])]] = candidate
    return out


def _fuse_runs(
    runs: list[tuple[str, list[dict]]],
    *,
    limit: int,
) -> list[dict]:
    fused: dict[str, dict] = {}
    rrf: dict[str, float] = {}
    for query_key, results in runs:
        for rank, item in enumerate(results, start=1):
            key = _candidate_key(item)
            rrf[key] = rrf.get(key, 0.0) + rrf_weight(rank)
            existing = fused.get(key)
            if existing is None:
                item["source_key"] = query_key
                fused[key] = item
            else:
                existing.setdefault("retrieval_hits", []).extend(
                    item.get("retrieval_hits") or []
                )
    if not fused:
        return []
    top = max(rrf.values())
    for key, item in fused.items():
        item["score"] = round(rrf[key] / top, 6)
    ranked = sorted(
        fused.values(),
        key=lambda candidate: float(candidate.get("score") or 0.0),
        reverse=True,
    )
    return ranked[: max(1, int(limit))]
