"""Similar-paper retrieval and the Library read helpers shared with it.

``discover_similar_with_meta`` backs ``POST /discovery/similar`` (OpenAlex related
works, the seeds' nearest corpus papers, the shared 8-signal scorer and a diversity
interleaver).
``application/openalex_manual.py`` reuses the settings, Library and preference
readers here. Lens refreshes do not run through this module:
they live in ``application/discovery``.

Star-rating weighted preferences: publications rated 4-5 are strong positive
signals, 1-2 are negative signals, and 3/unrated are neutral.
"""

from __future__ import annotations

import json
import logging
import re
import sqlite3
import uuid
from collections import defaultdict
from typing import Any

from alma.core.http_sources import provider_lookup
from alma.core.paper_groups import (
    resolve_paper_root_id,
)
from alma.core.scoring_math import clamp
from alma.core.sql_helpers import is_missing_table, standalone_paper_sql, unjudged_candidate_sql
from alma.core.sqlite_config import SQLITE_CONNECT_TIMEOUT_S, apply_busy_timeout
from alma.core.time import utcnow
from alma.core.utils import candidate_dedup_key
from alma.discovery import openalex_related
from alma.discovery import similarity as sim_module
from alma.discovery.defaults import read_discovery_settings
from alma.discovery.scoring import (
    compute_preference_profile,
    measure_candidate,
)

logger = logging.getLogger(__name__)


#: Discover similar adds at most this many of the seeds' nearest corpus papers
#: (unjudged, outside the Library) beside the network results, scored together.
SIMILAR_CORPUS_NEIGHBOURS = 10

#: Discover similar keeps at most this many candidates from each strategy (a
#: constant: one action reads it and no measure sets it).
MAX_CANDIDATES_PER_STRATEGY = 20


def connect(db_path: str) -> sqlite3.Connection:
    """Open a SQLite connection with row-factory enabled."""
    conn = sqlite3.connect(db_path, check_same_thread=False, timeout=SQLITE_CONNECT_TIMEOUT_S)
    conn.row_factory = sqlite3.Row
    apply_busy_timeout(conn)
    # Re-assert WAL (persisted in the header, but cheap to confirm) so this
    # lane matches the canonical contract in alma.api.deps.open_db_connection
    # and never silently runs against a rollback-journal DB.
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def get_library_papers(conn: sqlite3.Connection) -> list[dict]:
    """Fetch all papers with status='library' (saved papers)."""
    try:
        rows = conn.execute(
            f"""SELECT id, title, abstract, url, doi, authors, journal, year
               FROM papers
               WHERE status = 'library'
                 AND {standalone_paper_sql("papers")}
               ORDER BY added_at DESC"""
        ).fetchall()
        return [dict(r) for r in rows]
    except sqlite3.OperationalError as exc:
        logger.warning("Failed to query library papers: %s", exc)
        return []


def get_rated_publications(conn: sqlite3.Connection) -> tuple[list[dict], list[dict]]:
    """Fetch rated papers and split into positive and negative groups."""
    positive: list[dict] = []
    negative: list[dict] = []

    try:
        rows = conn.execute(
            f"""SELECT id, title, abstract, url, doi, authors, journal, year, rating
               FROM papers
               WHERE rating > 0
                 AND {standalone_paper_sql("papers")}"""
        ).fetchall()
        for r in rows:
            d = dict(r)
            rating = d.get("rating", 0)
            if rating >= 4:
                positive.append(d)
            elif rating <= 2:
                negative.append(d)
    except Exception as exc:
        logger.warning("Failed to fetch rated papers: %s", exc)

    return positive, negative


def build_preference_profile(
    conn: sqlite3.Connection,
    positive_pubs: list[dict],
    negative_pubs: list[dict],
    settings: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Build the discovery preference profile via scoring.py."""
    return compute_preference_profile(conn, positive_pubs, negative_pubs, settings)


def score_discovery_candidate(
    candidate: dict,
    preference_profile: dict[str, Any],
    positive_centroid,
    negative_centroid,
    positive_texts: list[str] | None,
    negative_texts: list[str] | None,
    conn: sqlite3.Connection,
    settings: dict[str, str] | None = None,
) -> tuple[float, dict[str, Any]]:
    """Measure then rank one discovery candidate, through the one ranker.

    The legacy engine takes the same two steps as the lens pipeline
    (``measure_candidate`` → ``rank_candidate``) so a paper it scores is
    directly comparable with one Discovery scored.
    """
    from alma.application.discovery.calibration import load_calibration
    from alma.application.discovery.ranker import rank_candidate

    calibration = load_calibration(conn)
    candidate["score_breakdown"] = measure_candidate(
        candidate,
        preference_profile,
        positive_centroid,
        negative_centroid,
        positive_texts,
        negative_texts,
        conn,
        settings,
        calibration=calibration,
    )
    return rank_candidate(
        candidate,
        timestamp=utcnow().isoformat(),
        scoring_settings=settings,
        calibration=calibration,
    )


_AUTHOR_SPLIT_RE = re.compile(r"\s*(?:[;,]|\band\b|\&)\s*", re.IGNORECASE)


def _candidate_authors_for_diversity(candidate: dict) -> set[str]:
    """Return the first + last author keys we use to detect dominance.

    Author strings arrive in inconsistent shapes — semicolon-separated
    from S2, comma-separated from OpenAlex normalisation, sometimes
    "et al" or " and " conjoined. Split on any of those delimiters so
    the cap actually catches dominant first/last authors.
    """
    authors_str = str(candidate.get("authors") or "").strip()
    if not authors_str:
        return set()
    parts = [p.strip().lower() for p in _AUTHOR_SPLIT_RE.split(authors_str) if p.strip()]
    parts = [p for p in parts if p and p != "et al" and p != "et al."]
    if not parts:
        return set()
    out = {parts[0]}
    if len(parts) > 1:
        out.add(parts[-1])
    return out


def diversity_interleave(
    candidates: list[dict],
    max_results: int,
    *,
    max_per_author: int = 2,
    max_per_source_key: int | None = None,
) -> list[dict]:
    """Interleave candidates from different source types for diversity,
    then apply author and per-source-key caps so no single dominant
    author or external query oversaturates the staged top-K. Candidates
    that exceed a cap are not dropped — they're moved to an overflow
    queue and appended after every other candidate has had a chance to
    place. This way the lens always staffs `max_results` if the raw
    pool is large enough; we only reorder.

    `max_per_author` defaults to 2 (first/last author, individually).
    `max_per_source_key` defaults to ceil(max_results / 4): no single
    external search query can supply more than ~25% of the staged set.
    """
    if max_per_source_key is None:
        max_per_source_key = max(1, (max_results + 3) // 4)

    groups: dict[str, list[dict]] = defaultdict(list)
    for c in candidates:
        groups[c.get("source_type", "unknown")].append(c)

    for key in groups:
        groups[key].sort(key=lambda x: x.get("score", 0), reverse=True)

    group_order = sorted(
        groups.keys(),
        key=lambda k: groups[k][0].get("score", 0) if groups[k] else 0,
        reverse=True,
    )

    primary: list[dict] = []
    overflow: list[dict] = []
    group_idx: dict[str, int] = {k: 0 for k in group_order}
    author_counts: dict[str, int] = {}
    source_key_counts: dict[str, int] = {}

    def _accept(cand: dict) -> bool:
        # Per-author cap (first OR last author exceeding the cap blocks).
        for author in _candidate_authors_for_diversity(cand):
            if author_counts.get(author, 0) >= max_per_author:
                return False
        # Per-source-key cap. The key is an external query identifier
        # (`taste_author:smith`, `taste_topic:visual cortex`, …) — a
        # generic lane label like "vector" or "lexical" is not a source
        # key in this sense and shouldn't share a 25% bucket. We skip
        # the cap when only the lane label is available so the vector /
        # lexical lanes don't artificially throttle each other.
        raw_source_key = (cand.get("source_key") or "").strip()
        cap_source_key = raw_source_key if raw_source_key not in {"", "lens_retrieval"} else None
        if cap_source_key and source_key_counts.get(cap_source_key, 0) >= max_per_source_key:
            return False
        for author in _candidate_authors_for_diversity(cand):
            author_counts[author] = author_counts.get(author, 0) + 1
        if cap_source_key:
            source_key_counts[cap_source_key] = source_key_counts.get(cap_source_key, 0) + 1
        return True

    # Round-robin across source_types so each lane gets representation,
    # but only commit a candidate if it doesn't violate the diversity
    # caps. Caps-violators land in overflow and backfill at the end.
    while len(primary) < max_results:
        added_this_round = False
        for key in group_order:
            if group_idx[key] >= len(groups[key]):
                continue
            cand = groups[key][group_idx[key]]
            group_idx[key] += 1
            added_this_round = True
            if _accept(cand):
                primary.append(cand)
                if len(primary) >= max_results:
                    break
            else:
                overflow.append(cand)
        if not added_this_round:
            break

    # Backfill from overflow (still ranked by original score) if the
    # diversity pass left empty slots — better to seat dominant-author
    # papers than to return fewer recs.
    if len(primary) < max_results:
        overflow.sort(key=lambda x: x.get("score", 0), reverse=True)
        for cand in overflow:
            if len(primary) >= max_results:
                break
            primary.append(cand)

    return primary


def get_existing_recommendation_titles(conn: sqlite3.Connection) -> set[str]:
    """Return titles already present in the recommendations table."""
    try:
        rows = conn.execute(
            f"""SELECT p.title
               FROM recommendations r
               JOIN papers p ON r.paper_id = p.id
               WHERE {standalone_paper_sql('p')}"""
        ).fetchall()
        return {(r["title"] or "").strip().lower() for r in rows}
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
        return set()


# D-7: one canonical in-memory dedup key (canonical_doi -> doi -> openalex_id ->
# year+title -> url -> title), shared with discovery/source_search. The old
# DOI->URL->title variant ignored openalex_id + year, so the same paper keyed
# differently between the retrieval merge and this skip-set and dedup missed.
canonical_candidate_key = candidate_dedup_key


def get_existing_recommendation_keys(conn: sqlite3.Connection) -> set[str]:
    """Return canonical identity keys from existing recommendations."""
    try:
        rows = conn.execute(
            f"""SELECT p.title, p.url, p.doi, p.openalex_id, p.year
               FROM recommendations r
               JOIN papers p ON r.paper_id = p.id
               WHERE {standalone_paper_sql('p')}"""
        ).fetchall()
        return {
            candidate_dedup_key(
                {
                    "title": r["title"],
                    "url": r["url"],
                    "doi": r["doi"],
                    "openalex_id": r["openalex_id"],
                    "year": r["year"],
                }
            )
            for r in rows
        }
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
        return set()


def publication_text(pub: dict) -> str:
    """Build a text string from title + abstract for embedding / TF-IDF use."""
    title = (pub.get("title") or "").strip()
    abstract = (pub.get("abstract") or "").strip()
    return f"{title} {abstract}".strip()


def get_local_titles(conn: sqlite3.Connection) -> set[str]:
    """Return lowercased titles of all papers already in the DB."""
    try:
        rows = conn.execute("SELECT title FROM papers").fetchall()
        return {(r["title"] or "").strip().lower() for r in rows}
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
        return set()


def get_local_keys(conn: sqlite3.Connection) -> set[str]:
    """Return canonical identity keys from local papers."""
    try:
        rows = conn.execute(
            "SELECT title, url, doi, openalex_id, year FROM papers"
        ).fetchall()
        return {
            candidate_dedup_key(
                {
                    "title": r["title"],
                    "url": r["url"],
                    "doi": r["doi"],
                    "openalex_id": r["openalex_id"],
                    "year": r["year"],
                }
            )
            for r in rows
        }
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
        return set()


def merge_candidate(
    merged: dict[str, dict],
    skip_titles: set[str],
    skip_keys: set[str],
    candidate: dict,
    source_type: str,
    source_key: str,
    now: str,
    score_override: float | None = None,
) -> None:
    """Merge one candidate into the result set, preferring higher scores."""
    title_lower = (candidate.get("title") or "").strip().lower()
    if not title_lower:
        return
    candidate_key = canonical_candidate_key(candidate)
    if title_lower in skip_titles or candidate_key in skip_keys:
        return

    score = score_override if score_override is not None else candidate.get("score", 0.5)

    if candidate_key not in merged or merged[candidate_key]["score"] < score:
        merged[candidate_key] = {
            "id": uuid.uuid4().hex,
            # The stored paper a corpus candidate is (None for a network one),
            # so the result opens its detail panel.
            "paper_id": candidate.get("paper_id") or None,
            "source_type": source_type,
            "source_key": source_key,
            "title": (candidate.get("title") or "").strip(),
            "authors": (candidate.get("authors") or "").strip(),
            "url": (candidate.get("url") or "").strip(),
            "doi": (candidate.get("doi") or "").strip(),
            "abstract": (candidate.get("abstract") or "").strip(),
            "journal": (candidate.get("journal") or "").strip(),
            "publication_date": (candidate.get("publication_date") or "").strip(),
            "openalex_id": (candidate.get("openalex_id") or "").strip(),
            "semantic_scholar_id": (candidate.get("semantic_scholar_id") or "").strip(),
            "semantic_scholar_corpus_id": str(candidate.get("semantic_scholar_corpus_id") or "").strip(),
            "specter2_embedding": candidate.get("specter2_embedding"),
            "specter2_model": candidate.get("specter2_model"),
            "score": round(score, 4),
            "year": candidate.get("year"),
            "cited_by_count": candidate.get("cited_by_count", 0),
            "tldr": (candidate.get("tldr") or "").strip(),
            "influential_citation_count": candidate.get("influential_citation_count"),
            "topics": candidate.get("topics", []),
            "created_at": now,
        }


def _recommendation_skip_sets(conn: sqlite3.Connection) -> tuple[set[str], set[str]]:
    """Build deduplication sets for recommendation generation."""
    existing_titles = get_existing_recommendation_titles(conn)
    local_titles = get_local_titles(conn)
    existing_keys = get_existing_recommendation_keys(conn)
    local_keys = get_local_keys(conn)
    return existing_titles | local_titles, existing_keys | local_keys


def _corpus_neighbour_candidates(
    conn: sqlite3.Connection,
    seed_papers: list[dict],
    *,
    limit: int,
) -> list[dict]:
    """The seeds' nearest corpus papers by SPECTER2 vector (`publication_embeddings`).

    Every row here is a corpus paper, so the "already known" skip sets of the
    network channels do not apply: the SQL keeps the papers Discovery may still
    propose (not in the Library, not judged, one root per work), and the seeds
    themselves are left out. Returns candidates in the same merge shape the
    rest of the engine emits, each with its ``paper_id``.

    Empty only when there is nothing to compare: no stored vectors, no seed
    vector, or a zero centroid. A failed read raises, so the search fails
    with its error instead of reporting "0 from the corpus" (the source-error
    rule the network channels follow).
    """
    import numpy as np

    from alma.application.discovery.retrieval.vector import (
        _score_pool,
        _top_hits,
        _unit,
        _VectorPool,
    )
    from alma.core.vector_blob import corpus_vector_buffer

    if not sim_module.has_active_embeddings(conn):
        return []
    centroid = _unit(sim_module.compute_embedding_centroid(seed_papers, conn))
    if centroid is None:
        return []

    seed_ids = {str(p.get("id") or "") for p in seed_papers}
    model = sim_module.get_active_embedding_model(conn)
    # The papers Discovery may still propose, by their fields only: the
    # vectors come from the shared float16 buffer of the model (one per vector
    # generation), not decoded row by row on every request.
    papers = {
        str(row["id"]): dict(row)
        for row in conn.execute(
            f"""
            SELECT p.id, p.title, p.authors, p.year, p.doi, p.url, p.abstract,
                   p.journal, p.cited_by_count
            FROM publication_embeddings pe
            JOIN papers p ON pe.paper_id = p.id
            WHERE pe.model = ?
              AND {unjudged_candidate_sql('p')}
              AND {standalone_paper_sql('p')}
            """,
            (model,),
        ).fetchall()
        if row["id"] and str(row["id"]) not in seed_ids and (row["title"] or "").strip()
    }
    buffer = corpus_vector_buffer(conn, model)
    # Buffer rows of those papers, in buffer order (a zero vector is not in the buffer).
    index = np.asarray(
        [position for position, paper_id in enumerate(buffer.keys) if paper_id in papers],
        dtype=np.int64,
    )
    if not len(index):
        return []
    pool = _VectorPool(
        buffer=buffer,
        rows=index,
        keys=tuple(buffer.keys[position] for position in index),
        frontier=None,
        frontier_metadata=(),
    )
    # Cosine of every candidate with the seeds' centroid, the best `limit` first
    # (equal scores by paper id), as the vector lane scores its pool.
    [scores] = _score_pool(pool, [centroid])
    ranked = [
        (float(scores[position]), papers[paper_id])
        for paper_id, position in _top_hits(pool, scores, limit)
    ]

    now = utcnow().isoformat()
    out: list[dict] = []
    for score, row_dict in ranked:
        real_paper_id = str(row_dict.get("id") or "").strip()
        out.append(
            {
                # `id` is the transient merge key used by merge_candidate;
                # `paper_id` carries the real `papers.id` so the Similarity
                # route can thread it through and the frontend can open
                # `PaperDetailPanel` on click.
                "id": real_paper_id or uuid.uuid4().hex,
                "paper_id": real_paper_id or None,
                "source_type": "corpus_neighbour",
                "source_key": "specter2_centroid",
                "title": (row_dict.get("title") or "").strip(),
                "authors": (row_dict.get("authors") or "").strip(),
                "url": (row_dict.get("url") or "").strip(),
                "doi": (row_dict.get("doi") or "").strip(),
                "abstract": (row_dict.get("abstract") or "").strip(),
                "semantic_scholar_id": "",
                "semantic_scholar_corpus_id": "",
                "specter2_embedding": None,
                "specter2_model": None,
                "score": round(clamp(score, 0.0, 1.0), 4),
                "year": row_dict.get("year"),
                "cited_by_count": row_dict.get("cited_by_count") or 0,
                "topics": [],
                "created_at": now,
            }
        )
    return out


def _discover_similar_with_meta_and_conn(
    conn: sqlite3.Connection,
    paper_ids: list[str],
    limit: int,
) -> tuple[list[dict], dict[str, Any]]:
    """Core discover-similar logic returning both candidates and channel meta.

    Meta dict shape:

        {
            "channels": [
                {"name": "openalex_related", "fetched": int,
                 "skipped_as_existing": int, "error": str | None},
                ...
            ],
            "corpus_neighbours": int,
            "seeds_with_doi": int,
            "seeds_with_s2_id": int,
            "seed_count": int,
        }
    """
    settings = read_discovery_settings(conn)
    # `read_discovery_settings` merges the defaults table, so every key is present.
    per_strategy = MAX_CANDIDATES_PER_STRATEGY

    seed_papers: list[dict] = []
    for paper_id in paper_ids:
        try:
            root_id = resolve_paper_root_id(conn, str(paper_id), strict=False)
            row = conn.execute(
                f"""SELECT id, title, abstract, url, doi, authors, journal, year,
                          semantic_scholar_id, semantic_scholar_corpus_id
                   FROM papers
                   WHERE id = ?
                     AND {standalone_paper_sql('papers')}
                   LIMIT 1""",
                (root_id,),
            ).fetchone()
            if row:
                seed_papers.append(dict(row))
        except sqlite3.OperationalError as exc:
            logger.debug("Failed to look up seed paper '%s': %s", paper_id, exc)

    meta: dict[str, Any] = {
        "channels": [],
        "corpus_neighbours": 0,
        "seeds_with_doi": 0,
        "seeds_with_s2_id": 0,
        "seed_count": len(seed_papers),
    }

    if not seed_papers:
        logger.info("discover_similar: no seed papers found for the given IDs")
        return [], meta

    meta["seeds_with_doi"] = sum(
        1 for seed in seed_papers if (seed.get("doi") or "").strip()
    )
    meta["seeds_with_s2_id"] = sum(
        1
        for seed in seed_papers
        if (seed.get("semantic_scholar_id") or "").strip()
        or (seed.get("semantic_scholar_corpus_id") or "").strip()
    )

    skip_titles, skip_keys = _recommendation_skip_sets(conn)
    now = utcnow().isoformat()
    merged: dict[str, dict] = {}

    def _merge_batch(
        works: list[dict],
        *,
        source_type: str,
        source_key: str,
    ) -> tuple[int, int]:
        fetched = 0
        skipped = 0
        for work in works:
            fetched += 1
            title_lower = (work.get("title") or "").strip().lower()
            if not title_lower:
                skipped += 1
                continue
            cand_key = canonical_candidate_key(work)
            if title_lower in skip_titles or cand_key in skip_keys:
                skipped += 1
                continue
            merge_candidate(
                merged,
                skip_titles,
                skip_keys,
                work,
                source_type=source_type,
                source_key=source_key,
                now=now,
            )
        return fetched, skipped

    # Per channel: candidates fetched, candidates already known, and how many
    # lookups no provider answered. A lookup without an answer is an error the
    # channel reports, never "no results" (the source-error rule).
    tally = {
        name: {"fetched": 0, "skipped_as_existing": 0, "asked": 0, "unanswered": 0}
        for name in ("openalex_related", "openalex_citing", "semantic_scholar_recommend")
    }

    def _ask(channel: str, fetch, *, source_type: str, source_key: str) -> None:
        rows, answered = provider_lookup(fetch)
        stat = tally[channel]
        stat["asked"] += 1
        stat["unanswered"] += 0 if answered else 1
        fetched, skipped = _merge_batch(rows, source_type=source_type, source_key=source_key)
        stat["fetched"] += fetched
        stat["skipped_as_existing"] += skipped

    from alma.discovery import semantic_scholar as s2_mod

    for seed in seed_papers:
        doi = (seed.get("doi") or "").strip()
        s2_id = (seed.get("semantic_scholar_id") or "").strip()
        corpus_id = str(seed.get("semantic_scholar_corpus_id") or "").strip()

        if doi:
            _ask(
                "openalex_related",
                lambda: openalex_related.fetch_related_works(doi, limit=per_strategy),
                source_type="openalex_related",
                source_key=doi,
            )
            _ask(
                "openalex_citing",
                lambda: openalex_related.fetch_citing_works(doi, limit=per_strategy),
                source_type="citation_chain",
                source_key=doi,
            )

        # THE owner of a paper's S2 lookup id (native paperId first).
        seed_id = s2_mod.best_s2_lookup_id({"s2": s2_id, "doi": doi, "corpus_id": corpus_id})
        if seed_id:
            # CS papers of all years: measured to re-find Library papers even
            # for non-CS seeds (ledger 104 item 8); OpenAlex lanes above
            # cover the other fields.
            _ask(
                "semantic_scholar_recommend",
                lambda: s2_mod.recommend_for_paper(
                    seed_id, pool=s2_mod.RECOMMENDATION_POOL_CS_ALL_YEARS, limit=per_strategy
                ),
                source_type="semantic_scholar_recommend",
                source_key=seed_id,
            )

    meta["channels"] = [
        {
            "name": name,
            "fetched": stat["fetched"],
            "skipped_as_existing": stat["skipped_as_existing"],
            "error": (
                f"no answer for {stat['unanswered']} of {stat['asked']} seed(s)"
                if stat["unanswered"]
                else None
            ),
        }
        for name, stat in tally.items()
    ]

    # The seeds' nearest corpus papers come beside the network results, capped,
    # and are scored with them below. A corpus paper is never a network
    # candidate (those skip every stored paper), and the merge key keeps one
    # candidate per work.
    for candidate in _corpus_neighbour_candidates(conn, seed_papers, limit=SIMILAR_CORPUS_NEIGHBOURS):
        merge_candidate(
            merged,
            set(),
            set(),
            candidate,
            source_type="corpus_neighbour",
            source_key="specter2_centroid",
            now=now,
        )
        meta["corpus_neighbours"] += 1

    if not merged:
        logger.info("discover_similar: no candidates found (network + corpus)")
        return [], meta

    preference_profile = build_preference_profile(
        conn,
        positive_pubs=seed_papers,
        negative_pubs=[],
        settings=settings,
    )

    positive_centroid = None
    negative_centroid = None
    positive_texts = [publication_text(pub) for pub in seed_papers]
    positive_texts = [text for text in positive_texts if text]
    negative_texts: list[str] = []
    if sim_module.has_active_embeddings(conn):
        try:
            positive_centroid = sim_module.compute_embedding_centroid(seed_papers, conn)
        except Exception as exc:
            logger.debug("discover_similar: failed to compute seed centroid: %s", exc)

    scored_candidates: list[dict] = []
    for candidate in merged.values():
        full_score, breakdown = score_discovery_candidate(
            candidate,
            preference_profile,
            positive_centroid,
            negative_centroid,
            positive_texts,
            negative_texts,
            conn,
            settings,
        )
        candidate["score"] = round(full_score, 4)
        candidate["score_breakdown"] = json.dumps(breakdown)
        scored_candidates.append(candidate)

    interleaved = diversity_interleave(scored_candidates, limit)
    logger.info(
        "discover_similar: returning %d results from %d candidates (%d from the corpus)",
        len(interleaved),
        len(merged),
        meta["corpus_neighbours"],
    )
    return interleaved, meta


def discover_similar_with_meta(
    db_path: str, paper_ids: list[str], limit: int = 20
) -> tuple[list[dict], dict[str, Any]]:
    """Discover candidates + channel metadata (new form used by the route).

    Returns ``(candidates, meta)`` where ``meta`` exposes per-channel
    fetch/skip counts, how many corpus neighbours were added,
    and how many seeds carried a DOI / S2 identifier.
    """
    conn = connect(db_path)
    try:
        return _discover_similar_with_meta_and_conn(conn, paper_ids, limit)
    except Exception as exc:
        logger.error("discover_similar_with_meta failed: %s", exc)
        return [], {
            "channels": [],
            "corpus_neighbours": 0,
            "seeds_with_doi": 0,
            "seeds_with_s2_id": 0,
            "seed_count": 0,
            "error": str(exc),
        }
    finally:
        conn.close()
