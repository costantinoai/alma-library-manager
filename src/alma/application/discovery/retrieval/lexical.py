"""Local lexical retrieval over corpus plus offline candidate frontier."""

from __future__ import annotations

import heapq
import sqlite3
from array import array
from collections.abc import Callable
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
    attach_hits,
    candidate_dedup_key,
    local_paper_candidate,
)

_MAX_TOPIC_QUERIES = 8
_PER_QUERY_LIMIT = 25
# The lane's score (`query_match_score_prepared`) is 0.8 x word coverage + 0.2 x
# phrase. A word in the title or authors counts 1, in the abstract 0.5; the
# phrase counts 1 inside the title, 0.5 inside the abstract. A paper with no
# topic word in its title or authors therefore scores at most
# 0.8 x 0.5 + 0.2 x 0.5 = 0.5, and the title index finds every paper above it.
_OUTSIDE_TITLE_MAX = 0.5
_TOP_SCORE = 1.0
# Rows read back per query while scoring the index's candidates in pool order.
_FETCH_CHUNK = 200


def _retrieve_lexical_channel(
    db: sqlite3.Connection,
    lens: dict,
    seeds: list[dict],
    *,
    limit: int,
) -> tuple[list[dict], dict]:
    """Rank cached candidates per topic, then fuse topic runs with RRF.

    Returns ``(candidates, summary)``; ``summary["source"]`` says which papers
    were scored: ``"title index"`` or ``"scan: <why>"``. Both give the same
    answer: the scan's, ties in pool order (oldest row first).

    One pass scores every pool row against every topic; only each topic's top
    rows become candidate dicts again. The lane used to hold the whole pool as
    dicts and re-normalise every row once per topic: on a 24.6k pool with 8
    topics that was 11.6 of 14.4 s and +322 MB, and on a Pi with ~3.7x the
    papers it ran past the 60 s lane deadline (task 111).
    """

    topics = _lexical_query_terms(lens, seeds)
    if not topics:
        return [], {"source": "no topics"}
    pool = _score_pool(db, [query_tokens(topic) for topic in topics])
    summary = {"source": pool.source}
    if not pool.size:
        return [], summary

    winners = [
        _top_positions(pool.scores[index], pool.order, _PER_QUERY_LIMIT)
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
    return _fuse_runs(runs, limit=limit), summary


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
    """Every scored candidate's score per topic, without holding the rows themselves.

    A candidate is one identity (`candidate_dedup_key`). Its ``order`` is where the
    scan meets it first: searchable non-Library papers in rowid order, then live
    frontier leads that no such paper already holds. A paper key met twice keeps
    its first order and its LAST row; a frontier lead never replaces a paper.
    Equal scores go to the lower order (`_top_positions`).
    """

    paper_ids: list[str | None] = field(default_factory=list)
    frontier_keys: list[str | None] = field(default_factory=list)
    scores: list[array] = field(default_factory=list)
    order: array = field(default_factory=lambda: array("d"))
    # "title index", or "scan: <why>" (logged with the refresh).
    source: str = "scan"

    @property
    def size(self) -> int:
        return len(self.paper_ids)

    def add(self, paper_id: str | None, frontier_key: str | None, values: list[float], order: float) -> int:
        self.paper_ids.append(paper_id)
        self.frontier_keys.append(frontier_key)
        for column, value in zip(self.scores, values):
            column.append(value)
        self.order.append(order)
        return self.size - 1

    def replace(self, position: int, paper_id: str | None, values: list[float]) -> None:
        self.paper_ids[position] = paper_id
        for column, value in zip(self.scores, values):
            column[position] = value


def _scorer(queries: list[tuple[str, list[str]]]) -> Callable[[dict], list[float]]:
    """Normalise a candidate once and score it for every query (the lane's own rule)."""

    def score(candidate: dict) -> list[float]:
        title_norm, strong, abstract_norm, abstract_tokens = prepare_query_match_candidate(candidate)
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

    return score


def _usable_sql(alias: str = "p") -> str:
    """Papers the lane may propose: unjudged, standalone."""
    return f"{unjudged_candidate_sql(alias)} AND {standalone_paper_sql(alias)}"


def _score_pool(db: sqlite3.Connection, queries: list[tuple[str, list[str]]]) -> _ScoredPool:
    """The index's exact answer when it can give one, the full scan otherwise."""
    pool, why_not = _indexed_pool(db, queries)
    if pool is not None:
        return pool
    pool = _scanned_pool(db, queries)
    pool.source = f"scan: {why_not}"
    return pool


def _scanned_pool(db: sqlite3.Connection, queries: list[tuple[str, list[str]]]) -> _ScoredPool:
    """Stream every usable paper, then every live frontier lead: the reference answer."""
    pool = _ScoredPool(scores=[array("d") for _ in queries])
    score = _scorer(queries)
    position_by_key: dict[str, int] = {}
    rows = db.execute(f"SELECT {LOCAL_PAPER_SELECT} FROM papers p WHERE {_usable_sql()} ORDER BY p.rowid")
    for row in rows:
        candidate = local_paper_candidate(row)
        key = candidate_dedup_key(candidate)
        position = position_by_key.get(key)
        if position is None:
            position_by_key[key] = pool.add(str(row["id"]), None, score(candidate), float(pool.size))
        else:
            pool.replace(position, str(row["id"]), score(candidate))
    _add_frontier_leads(db, pool, score, held_keys=position_by_key, first_order=float(pool.size))
    return pool


def _add_frontier_leads(db, pool: _ScoredPool, score, *, held_keys, first_order: float) -> None:
    """Live leads no usable paper holds, in frontier order, after every paper.

    Leads are decoded one at a time and dropped after scoring; the winners are
    read again by key in `_materialize_positions`.
    """
    seen: set[str] = set()
    for lead in iter_frontier_candidates(db, live_frontier_keys(db)):
        key = candidate_dedup_key(lead)
        if key in held_keys or key in seen:
            continue
        seen.add(key)
        pool.add(None, str(lead["frontier_key"]), score(lead), first_order + len(seen))


@dataclass
class _UsableIdentities:
    """Every usable paper's identity in scan order, from light columns only."""

    first_order: dict[str, int]  # key -> where the scan meets it first
    last_id: dict[str, str]  # key -> the row the scan keeps (the last one)
    key_of: dict[str, str]  # paper id -> its key


def _usable_identities(db: sqlite3.Connection) -> _UsableIdentities:
    first_order: dict[str, int] = {}
    last_id: dict[str, str] = {}
    key_of: dict[str, str] = {}
    rows = db.execute(
        f"SELECT p.id, p.doi, p.openalex_id, p.title, p.year, p.url FROM papers p "
        f"WHERE {_usable_sql()} ORDER BY p.rowid"
    )
    for paper_id, doi, openalex_id, title, year, url in rows:
        # The fields `candidate_dedup_key` reads, as `local_paper_candidate` sets them.
        key = candidate_dedup_key(
            {
                "doi": doi or "",
                "openalex_id": openalex_id or "",
                "title": title or "",
                "year": year,
                "url": url or "",
            }
        )
        first_order.setdefault(key, len(first_order))
        last_id[key] = str(paper_id)
        key_of[str(paper_id)] = key
    return _UsableIdentities(first_order, last_id, key_of)


def _indexed_pool(
    db: sqlite3.Connection, queries: list[tuple[str, list[str]]]
) -> tuple[_ScoredPool | None, str]:
    """The scan's answer from the title index, or ``(None, why)`` when it cannot be exact.

    Why it is exact (Codex review of ledger 113):

    - Every paper scoring above 0.5 for a topic has a topic word in its title or
      authors (`_OUTSIDE_TITLE_MAX`), and the trigram index finds every such
      paper as a substring match, so the candidates hold all of them.
    - Identity follows the scan: each candidate key is scored on the LAST usable
      row with that key and placed where the scan meets the key FIRST, from the
      identities of every usable paper; a lead is skipped when ANY usable paper
      holds its key.
    - Candidates are scored in scan order. Once a topic has 25 papers at the
      top score, nothing later can enter its top 25 (equal scores keep scan
      order), so the pass stops when every topic is there, and leads, which
      come after every paper, are not read at all.
    - Otherwise every candidate and every lead is scored; the answer is exact
      when each such topic's 25th score is above 0.5. When it is not, papers
      matching only in their abstract could enter: the lane scans.
    """
    if not text_index.is_ready(db):
        return None, "title index not built yet"
    matched_ids: set[str] = set()
    for _query_norm, tokens in queries:
        ids = text_index.title_author_matches(db, tokens)
        if ids is None:
            return None, f"a topic word shorter than {text_index.MIN_TOKEN_CHARS} letters"
        matched_ids.update(ids)

    usable = _usable_identities(db)
    keys = sorted(
        {usable.key_of[paper_id] for paper_id in matched_ids if paper_id in usable.key_of},
        key=usable.first_order.__getitem__,
    )
    pool = _ScoredPool(scores=[array("d") for _ in queries], source="title index")
    score = _scorer(queries)
    at_top = [0] * len(queries)

    def every_topic_full() -> bool:
        return all(count >= _PER_QUERY_LIMIT for count in at_top)

    for start in range(0, len(keys), _FETCH_CHUNK):
        chunk = keys[start : start + _FETCH_CHUNK]
        ids = [usable.last_id[key] for key in chunk]
        rows = {
            str(row["id"]): row
            for row in db.execute(
                f"SELECT {LOCAL_PAPER_SELECT} FROM papers WHERE id IN ({','.join('?' * len(ids))})", ids
            ).fetchall()
        }
        for key, paper_id in zip(chunk, ids):
            row = rows.get(paper_id)
            if row is None:  # removed between the two reads: absent, as for the scan
                continue
            values = score(local_paper_candidate(row))
            pool.add(paper_id, None, values, float(usable.first_order[key]))
            for index, value in enumerate(values):
                if value >= _TOP_SCORE:
                    at_top[index] += 1
        if every_topic_full():
            return pool, ""

    _add_frontier_leads(db, pool, score, held_keys=usable.first_order, first_order=float(len(usable.first_order)))
    for index, column in enumerate(pool.scores):
        if at_top[index] >= _PER_QUERY_LIMIT:
            continue
        above = sum(1 for value in column if value > _OUTSIDE_TITLE_MAX)
        if above < _PER_QUERY_LIMIT:
            return None, f"topic {queries[index][0]!r} has {above} title or author matches above {_OUTSIDE_TITLE_MAX}"
    return pool, ""


def _top_positions(scores: array, order: array, limit: int) -> list[tuple[int, float]]:
    """The ``limit`` best positions with a positive score, best first; equal scores in scan order."""

    top = heapq.nlargest(limit, range(len(scores)), key=lambda p: (scores[p], -order[p]))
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
            key = candidate_dedup_key(item)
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
