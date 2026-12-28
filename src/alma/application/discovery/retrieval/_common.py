"""Retrieval shared helpers.

Candidate identity keys, source/author/topic/venue bucketing, and the
deadline-bounded future drainer. Split out of the discovery god-module (D-9);
pure move. Depends on nothing else in the discovery package — the merge layer
and the graph channel import from here.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Iterable
from datetime import timedelta

from alma.core.sql_helpers import IN_ID_LIST, id_list
from alma.core.time import utcnow
from alma.core.utils import candidate_dedup_key, float_or_none, lower_collapsed
from alma.discovery.scoring import parse_author_names

from .types import RetrievalHit

# The four evidence families the two-level RRF fuses across. A family groups
# retrievers that fail the same way, so fusing inside a family first stops 16
# topic queries from outvoting one vector run.
FAMILY_LEXICAL = "lexical"
FAMILY_SEMANTIC = "semantic"
FAMILY_CITATION = "citation"
FAMILY_TASTE = "taste"

#: Retrieval family -> the lens channel weight that scales it in the fusion
#: (and that the lens weights panel shows). One owner: the fusion reads it to
#: weight families.
CHANNEL_BY_FAMILY: dict[str, str] = {
    FAMILY_LEXICAL: "lexical",
    FAMILY_SEMANTIC: "vector",
    FAMILY_CITATION: "graph",
    FAMILY_TASTE: "external",
}
RETRIEVAL_FAMILIES = (FAMILY_LEXICAL, FAMILY_SEMANTIC, FAMILY_CITATION, FAMILY_TASTE)

#: Days after its publication during which a paper counts as new.
#:
#: Nobody has cited a new paper yet, so in one ranking with older papers it
#: loses to thousands that show the same similarity plus a citation record. The
#: lanes that can judge it by its own content rank new papers among themselves
#: as well, with a budget of their own; the ranker then compares everything.
NEW_PAPER_DAYS = 365


def new_paper_cutoff() -> str:
    """The first publication date (ISO) of a paper that counts as new today."""
    return (utcnow() - timedelta(days=NEW_PAPER_DAYS)).date().isoformat()


def is_new_paper(candidate: dict, *, since: str | None = None) -> bool:
    """Whether the candidate was published since `new_paper_cutoff` (or ``since``); no date: no."""
    return str(candidate.get("publication_date") or "")[:10] >= (since or new_paper_cutoff())


# ── The local `papers` → candidate projection. ONE owner. ──────────────────
#
# Every lane that pulls candidates out of the local corpus reads THESE columns
# and builds its dict with `local_paper_candidate`. It was copy-pasted in four
# places (lexical once, graph three times), all selecting the same eleven
# columns — which is why the ranker could declare inputs the pipeline never
# delivered, silently, for as long as nobody edited all four copies:
#
#   * `is_retracted` was never selected, so the −45-point retraction
#     adjustment — the one bounded safety penalty in the ranker — never fired
#     for a single locally-sourced candidate;
#   * `fwci` was never selected, so the field-weighted-impact atom was dead on
#     6,108 papers that had the value stored;
#   * `referenced_works_count` likewise.
#
# Adding a ranking input is therefore a two-line change here, not a
# four-file search. `tests/test_ranking_inputs_fire.py` fails if a declared
# input stops arriving.
LOCAL_PAPER_COLUMNS: tuple[str, ...] = (
    "id",
    "title",
    "authors",
    "abstract",
    "url",
    "doi",
    "openalex_id",
    "semantic_scholar_id",
    "year",
    "publication_date",
    "journal",
    "cited_by_count",
    "influential_citation_count",
    "fwci",
    "referenced_works_count",
    "is_retracted",
)

#: The column list as it appears in a ``SELECT``; lanes interpolate this.
LOCAL_PAPER_SELECT = ", ".join(LOCAL_PAPER_COLUMNS)


def local_paper_candidate(row) -> dict:
    """One ``papers`` row → the candidate dict the scorer expects.

    Text columns are coerced to ``""`` because downstream string handling
    expects a string. Numeric and boolean columns are NOT zero-filled: the
    feature snapshot distinguishes "measured zero" from "not measured", and
    zero-filling would tell the ranker that a paper with no known impact has a
    measured impact of zero. That is the trap that got ``usefulness_boost``
    deleted — ranking by how completely a row happens to be hydrated.
    """

    def text(column: str) -> str:
        return row[column] or ""

    candidate = {
        "paper_id": row["id"],
        "title": text("title"),
        "authors": text("authors"),
        "abstract": text("abstract"),
        "url": text("url"),
        "doi": text("doi"),
        "openalex_id": text("openalex_id"),
        "semantic_scholar_id": text("semantic_scholar_id"),
        "year": row["year"],
        "publication_date": row["publication_date"],
        "journal": text("journal"),
        "cited_by_count": row["cited_by_count"],
        "is_retracted": bool(row["is_retracted"]),
    }
    # Present only when actually known, so `build_feature_snapshot` can mark
    # them unavailable rather than measured-at-zero.
    if row["influential_citation_count"] is not None:
        candidate["influential_citation_count"] = row["influential_citation_count"]
    if row["fwci"] is not None:
        candidate["fwci"] = row["fwci"]
    if row["referenced_works_count"] is not None:
        candidate["referenced_works_count"] = row["referenced_works_count"]
    return candidate


def hydrate_local_candidates(db: sqlite3.Connection, candidates: Iterable[dict]) -> int:
    """Fill every corpus candidate from its stored row, whichever lane found it.

    A lane returns what its own query selected: the vector lane's pool reads a
    few light columns, so a paper it alone found reached scoring without its
    abstract, date, FWCI or retraction state, and a retracted paper missed its
    penalty (task 127 finding 7a). One batch read of ``LOCAL_PAPER_SELECT`` for
    the merged candidates gives each the same facts. A stored value replaces
    the lane's; a blank stored text keeps what the lane brought.

    Parameters
    ----------
    db : sqlite3.Connection
        Open connection.
    candidates : Iterable[dict]
        Merged candidates; those with a ``paper_id`` are updated in place.

    Returns
    -------
    int
        How many candidates were filled from a stored row.
    """
    by_id: dict[str, list[dict]] = {}
    for candidate in candidates:
        paper_id = str(candidate.get("paper_id") or "").strip()
        if paper_id:
            by_id.setdefault(paper_id, []).append(candidate)
    if not by_id:
        return 0
    # One read for all candidates: the id list is one bound JSON parameter.
    rows = db.execute(
        f"SELECT {LOCAL_PAPER_SELECT} FROM papers WHERE id {IN_ID_LIST}",
        [id_list(by_id)],
    ).fetchall()
    filled = 0
    for row in rows:
        stored = local_paper_candidate(row)
        for candidate in by_id.get(str(row["id"]), []):
            # Keep a lane's text when the row has none (`local_paper_candidate`
            # turns a missing text into "").
            candidate.update({k: v for k, v in stored.items() if v != "" or k not in candidate})
            filled += 1
    return filled


def attach_hits(
    items: list[dict],
    *,
    family: str,
    retriever_id: str,
    source_api: str | None = None,
    query_key: str | None = None,
    seed_key: str | None = None,
    relation: str | None = None,
    branch_id: str | None = None,
    branch_mode: str | None = None,
) -> list[dict]:
    """Stamp one ``RetrievalHit`` per item for a single retriever run.

    Every lane calls this on the ordered results of each individual query /
    seed / relation, so ``rank`` is meaningful (1-based within *that* run) and
    a candidate surfaced by several runs accumulates several hits.

    Also backfills the flat ``source_type`` / ``source_api`` provenance fields.
    82 of 119 embedding-less recommendations in the dev DB carried a NULL
    ``source_api`` because only the lexical lane stamped it, which made the
    embedding gap unattributable by lane. Provenance is now set at the one
    place every lane already passes through.

    Args:
        items: Ordered candidate dicts from one retriever run, best first.
        family: One of :data:`RETRIEVAL_FAMILIES`.
        retriever_id: Stable identifier for the algorithm/query surface
            (``"lexical:topic"``, ``"graph:reference"``, ``"taste:author"``).
            Deliberately not an API name — API identity must never become an
            extra relevance vote (task 62 §3).
        source_api: Which upstream answered. When omitted, each item must carry
            its own ``source_api``; API identity is exposure only.
        query_key / seed_key / relation / branch_id / branch_mode: Optional
            provenance describing *what* was asked.

    Returns:
        The same list, mutated in place, for call-site chaining.
    """
    if family not in RETRIEVAL_FAMILIES:
        raise ValueError(f"family must be one of {RETRIEVAL_FAMILIES}, got {family!r}")

    stamped_at = utcnow().isoformat()
    pool_size = len(items)
    for idx, item in enumerate(items):
        if not isinstance(item, dict):
            continue
        hit_source_api = str(source_api or item.get("source_api") or "").strip()
        if not hit_source_api:
            raise ValueError("Every retrieval hit requires source_api provenance")
        hit = RetrievalHit(
            candidate_key=candidate_dedup_key(item),
            family=family,
            retriever_id=retriever_id,
            source_api=hit_source_api,
            rank=idx + 1,
            pool_size=pool_size,
            raw_score=float_or_none(item.get("score")),
            query_key=query_key,
            seed_key=seed_key,
            relation=relation,
            branch_id=branch_id or (str(item.get("branch_id") or "").strip() or None),
            branch_mode=branch_mode or (str(item.get("branch_mode") or "").strip() or None),
            retrieved_at=stamped_at,
        )
        item.setdefault("retrieval_hits", []).append(hit)
        # Flat provenance: fill only when the lane has not already set a more
        # specific value, so a sublane's own label is never overwritten.
        if not str(item.get("source_type") or "").strip():
            item["source_type"] = retriever_id
        if not str(item.get("source_api") or "").strip():
            item["source_api"] = hit_source_api
        if query_key and not str(item.get("source_key") or "").strip():
            item["source_key"] = query_key
    return items


def _candidate_author_keys(candidate: dict) -> list[str]:
    names = parse_author_names(str(candidate.get("authors") or ""))
    out: list[str] = []
    seen: set[str] = set()
    for name in names:
        key = lower_collapsed(name)
        if len(key) < 3 or key in seen:
            continue
        seen.add(key)
        out.append(key)
        if len(out) >= 8:
            break
    return out


def _candidate_topic_keys(candidate: dict) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    raw = candidate.get("topics") or []
    raw_topics = [raw] if isinstance(raw, str) else list(raw)
    for topic in raw_topics:
        term = ""
        if isinstance(topic, dict):
            term = str(topic.get("term") or topic.get("name") or "").strip().lower()
        else:
            term = str(topic or "").strip().lower()
        if term and term not in seen:
            seen.add(term)
            out.append(term)
        if len(out) >= 5:
            break
    raw_core = candidate.get("branch_core_topics") or []
    raw_explore = candidate.get("branch_explore_topics") or []
    core_topics = [raw_core] if isinstance(raw_core, str) else list(raw_core)
    explore_topics = [raw_explore] if isinstance(raw_explore, str) else list(raw_explore)
    for topic in core_topics + explore_topics:
        term = str(topic or "").strip().lower()
        if term and term not in seen:
            seen.add(term)
            out.append(term)
        if len(out) >= 5:
            break
    return out


def _candidate_venue_key(candidate: dict) -> str:
    return lower_collapsed(candidate.get("journal"))
