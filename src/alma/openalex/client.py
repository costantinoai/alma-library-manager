"""OpenAlex client utilities.

Higher-level helpers that fetch authors, works, and profiles from OpenAlex
and persist them locally.  All HTTP traffic goes through the shared
:class:`~alma.openalex.http.OpenAlexClient` singleton (API-key auth,
rate-limit tracking, automatic retries).
"""

from __future__ import annotations

import json
import logging
import re
import sqlite3
from collections.abc import Callable, Iterable
from difflib import SequenceMatcher
from pathlib import Path
from typing import Any, Literal, TypeVar

from alma.core.components import resolve_component
from alma.core.db_write import write_section
from alma.core.fetch_outcome import IdentifierFetchOutcome, SourceRequestError
from alma.core.network_policy import ExternalAccessError
from alma.core.paper_groups import (
    classify_preprint_source,
    is_component_row,
    is_standalone_paper,
    settle_new_paper_group,
)
from alma.core.paper_updates import fill_only_update_paper
from alma.core.scholar_access import ScholarIntent, scholarly_client
from alma.core.utils import (
    normalize_doi as _normalize_doi,
)
from alma.core.utils import (
    normalize_openalex_id,
    utcnow_iso,
)
from alma.core.utils import (
    normalize_text as _normalize_text,
)
from alma.openalex.http import get_client

logger = logging.getLogger(__name__)
_T = TypeVar("_T")


def find_author_id_by_name(name: str, mailto: str | None = None) -> str | None:
    try:
        client = get_client()
        resp = client.get("/authors", params={"search": name, "per-page": 1}, timeout=20)
        data = resp.json()
        results = data.get("results", [])
        if results:
            return results[0].get("id")
    except Exception as e:
        logger.warning(f"OpenAlex author search failed for '{name}': {e}")
    return None


def get_author_name_by_id(author_openalex_id: str, mailto: str | None = None) -> str | None:
    """Fetch an OpenAlex author's display name by ID.

    Returns the display name or None if not found.
    """
    try:
        client = get_client()
        aid = _normalize_openalex_author_id(author_openalex_id)
        resp = client.get(
            f"/authors/{aid}", params={"select": "id,display_name"}, timeout=20
        )
        if resp.status_code != 200:
            return None
        data = resp.json()
        return data.get("display_name")
    except Exception as e:
        logger.warning(f"OpenAlex author get failed for '{author_openalex_id}': {e}")
        return None


def find_author_by_orcid(orcid: str, mailto: str | None = None) -> dict[str, str] | None:
    """Resolve an ORCID to an OpenAlex author record.

    Returns dict with keys {"id", "display_name"} if found, else None.
    """
    try:
        # Normalize ORCID (strip URL prefix)
        o = orcid.strip()
        if o.startswith('http'):
            o = o.rstrip('/').split('/')[-1]
        client = get_client()
        resp = client.get(
            "/authors",
            params={"filter": f"orcid:{o}", "per-page": 1},
            timeout=20,
        )
        if resp.status_code != 200:
            return None
        data = resp.json() or {}
        results = data.get('results') or []
        if not results:
            return None
        rec = results[0]
        return {"id": rec.get("id"), "display_name": rec.get("display_name")}
    except Exception as e:
        logger.warning(f"OpenAlex ORCID lookup failed for '{orcid}': {e}")
        return None


def _normalize_openalex_author_id(author_id: str) -> str:
    """Thin wrapper over :func:`alma.core.utils.normalize_openalex_id` (43.4).

    Kept as a module-local name because many callers in this file reference it;
    the canonical implementation now lives once in ``core/utils`` next to
    ``normalize_doi`` / ``normalize_orcid``.
    """
    return normalize_openalex_id(author_id)


def _normalize_openalex_work_id(work_id: str) -> str:
    """Normalize an OpenAlex work ID by stripping URL prefixes."""
    if not work_id:
        return work_id
    wid = work_id.strip()
    for prefix in (
        "https://openalex.org/",
        "http://openalex.org/",
        "openalex.org/",
    ):
        if wid.lower().startswith(prefix.lower()):
            return wid[len(prefix):].rstrip("/")
    if wid.startswith("http"):
        return wid.rstrip("/").split("/")[-1]
    return wid


def _work_id_to_int(work_id: str) -> int | None:
    """Convert an OpenAlex work ID to its bare integer form.

    ``W65738273`` → ``65738273``. URL-form variants are normalized
    first. Returns ``None`` for empty / malformed input — callers
    silently drop those rows rather than corrupting the references
    table with sentinel values.
    """
    norm = _normalize_openalex_work_id(work_id or "")
    if not norm or len(norm) < 2 or norm[0] not in ("W", "w"):
        return None
    try:
        return int(norm[1:])
    except (ValueError, TypeError):
        return None


def fetch_works_for_author(
    author_openalex_id: str,
    from_year: int | None = None,
    mailto: str | None = None,
) -> list[dict]:
    """Every work of an OpenAlex author, walked with cursor pagination.

    One page at a time through :func:`fetch_works_page_for_author`, so both
    walks share ONE request builder, ONE type/title filter and ONE normalizer.
    They did not: this function built its own request and normalized the
    response by hand, and that second normalizer dropped the work's
    ``openalex_id``, its type and its structured ``authorships``. Papers landed
    through here therefore carried no OpenAlex id and no author links, and had
    to be rescued later by title resolution (task 85).

    It also swallowed every exception and returned the works collected so far,
    so a 429, a disabled network switch or an exhausted quota read exactly like
    "this author has no works". Failures now propagate; an empty list means the
    author genuinely has no works of a type we accept.
    """
    works: list[dict] = []
    cursor: str | None = "*"
    while cursor:
        page = fetch_works_page_for_author(
            author_openalex_id,
            cursor=cursor,
            per_page=100,
            from_year=from_year,
            mailto=mailto,
        )
        works.extend(page["results"])
        # An empty page is not the end of the catalogue — client-side filtering
        # can empty one — so only a None cursor ends the walk.
        cursor = page["next_cursor"]
    logger.info("OpenAlex fetched %d works for author %s", len(works), author_openalex_id)
    return works


def fetch_works_page_for_author(
    author_openalex_id: str,
    *,
    cursor: str = "*",
    per_page: int = 50,
    sort: str = "cited_by_count:desc",
    from_year: int | None = None,
    mailto: str | None = None,
) -> dict:
    """Fetch one page of an author's works from OpenAlex.

    Mirrors ``fetch_works_for_author`` but returns one cursor-paged batch
    plus the next cursor, so the UI can lazily page through a prolific
    author without blocking the dialog open on a full corpus download.

    Returns:
        ``{"results": [...], "next_cursor": str | None, "total": int | None}``
        where each result has the same normalized shape as
        ``fetch_works_for_author``.

    Raises on ANY upstream or transport failure (HTTP error, timeout, network
    switch off, quota exhausted). It used to swallow the error into an empty
    page with an ``error`` key, which every caller that only read ``results``
    took for "this author has no works": the works runner stamped such an
    author fetched and fresh for 14 days, the suggestion rail counted zero
    co-authors, and the works dialog showed an empty list — while two of those
    callers already wrapped the call in ``try/except`` that could never fire.

    An empty ``results`` list is therefore never an error — but it is not the
    end of the catalogue either: works outside the type allowlist and
    file-looking titles are dropped client-side, so a page can come back empty
    while ``next_cursor`` still points at more. Only a ``None`` cursor ends a walk.
    """
    client = get_client()
    oaid = _normalize_openalex_author_id(author_openalex_id)
    filt = f"author.id:{oaid}"
    if from_year:
        # OpenAlex wants a date, not a year, as the lower bound.
        filt = f"{filt},from_publication_date:{from_year}-01-01"
    params = {
        "filter": filt,
        "per-page": max(1, min(per_page, 100)),
        "cursor": cursor or "*",
        "sort": sort,
        "select": _WORKS_SELECT_FIELDS,
    }
    resp = client.get("/works", params=params, timeout=30)
    resp.raise_for_status()
    data = resp.json() or {}

    batch = data.get("results", []) or []
    kept: list[dict] = []
    for w in batch:
        title = (w or {}).get("display_name") or ""
        if _looks_like_file_title(title):
            continue
        wtype = (w or {}).get("type")
        allowed_types = {
            "journal-article", "proceedings-article", "book-chapter",
            "report", "book", "preprint", "posted-content", "article",
        }
        if wtype and wtype not in allowed_types:
            continue
        kept.append(w)
    # A listed author list stops at 100: complete it before anyone reads it.
    results = [_normalize_work(w) for w in complete_capped_authorships(kept)]

    meta = data.get("meta") or {}
    next_cursor = meta.get("next_cursor")
    total_count = meta.get("count")
    return {
        "results": results,
        "next_cursor": next_cursor if isinstance(next_cursor, str) and next_cursor else None,
        "total": int(total_count) if isinstance(total_count, int) else None,
    }


# Same `select` field list used by both `fetch_author_profile` (single)
# and `batch_get_author_profiles` (pipe-filter), so the two helpers
# always observe the same OpenAlex response shape — and downstream
# consumers (`apply_author_profile_update`, `_ensure_authorship_row`,
# the local-coverage shortcut in `refresh_author_works_and_vectors`)
# can treat the two interchangeably.
_AUTHOR_PROFILE_SELECT_FIELDS = ",".join([
    "id", "display_name", "orcid",
    "last_known_institutions",  # current affiliations
    "affiliations",             # institutional history
    "works_count", "cited_by_count",
    "summary_stats",            # h_index, i10_index etc
    "topics",                   # research topics
    "counts_by_year",           # yearly citation/works counts
    "x_concepts",              # broader concepts
])


def _shape_author_profile(data: dict) -> dict:
    """Reshape a raw OpenAlex `/authors/{id}` JSON dict into the curated
    profile shape that callers consume.

    Extracted from `fetch_author_profile` so the batched
    `batch_get_author_profiles` returns identical dicts. Keys:
    display_name, affiliation, citedby, h_index, interests, works_count,
    orcid, cited_by_year, institutions.
    """
    last_insts = data.get("last_known_institutions") or []
    affiliation = last_insts[0].get("display_name") if last_insts else None

    summary = data.get("summary_stats") or {}
    h_index = summary.get("h_index", 0)

    topics_raw = data.get("topics") or []
    interests = [t.get("display_name") for t in topics_raw[:10] if t.get("display_name")]
    if not interests:
        concepts = data.get("x_concepts") or []
        interests = [c.get("display_name") for c in concepts[:10] if c.get("display_name")]

    counts = data.get("counts_by_year") or []
    cited_by_year = {str(c["year"]): c.get("cited_by_count", 0) for c in counts if "year" in c}

    affiliations_raw = data.get("affiliations") or []
    institutions = []
    for aff in affiliations_raw:
        inst = aff.get("institution") or {}
        years = aff.get("years") or []
        institutions.append({
            "name": inst.get("display_name", ""),
            "country": inst.get("country_code", ""),
            "years": years,
        })

    return {
        "display_name": data.get("display_name"),
        "affiliation": affiliation,
        "citedby": data.get("cited_by_count", 0),
        "h_index": h_index,
        "interests": interests,
        "works_count": data.get("works_count", 0),
        "orcid": data.get("orcid"),
        "cited_by_year": cited_by_year,
        "institutions": institutions,
    }


def fetch_author_profile(
    author_openalex_id: str,
    mailto: str | None = None,
) -> dict | None:
    """Fetch full author profile from OpenAlex.

    Returns dict with: display_name, affiliation, citedby, h_index, interests/topics,
    works_count, url_picture (thumbnail), orcid, cited_by_year, institutions, email_domain
    """
    try:
        client = get_client()
        aid = _normalize_openalex_author_id(author_openalex_id)
        params = {"select": _AUTHOR_PROFILE_SELECT_FIELDS}
        resp = client.get(f"/authors/{aid}", params=params, timeout=20)
        if resp.status_code != 200:
            return None
        return _shape_author_profile(resp.json() or {})
    except Exception as e:
        logger.warning(f"OpenAlex author profile fetch failed for '{author_openalex_id}': {e}")
        return None


def openalex_reachable() -> bool:
    """Whether OpenAlex answers at all, to tell "found nothing" from "could not ask"."""
    try:
        return get_client().get("/authors", params={"per-page": 1, "select": "id"}, timeout=10).status_code == 200
    except Exception as exc:
        logger.warning("OpenAlex reachability check failed: %s", exc)
        return False


def openalex_author_exists(author_openalex_id: str) -> bool | None:
    """Whether OpenAlex knows this author id. ``None`` when it could not say.

    Only a 404 is a "no": a rate limit or an outage says nothing about the id,
    and a retired id that redirects to its survivor still answers 200.
    """
    try:
        aid = _normalize_openalex_author_id(author_openalex_id)
        resp = get_client().get(f"/authors/{aid}", params={"select": "id"}, timeout=20)
    except Exception as exc:
        logger.warning("OpenAlex existence check failed for '%s': %s", author_openalex_id, exc)
        return None
    if resp.status_code == 404:
        return False
    return True if resp.status_code == 200 else None


def batch_get_author_profiles(
    openalex_author_ids: list[str],
    batch_size: int = 50,
    max_workers: int = 4,
    mailto: str | None = None,
) -> dict[str, dict]:
    """Batched form of `fetch_author_profile`.

    Uses ``GET /authors?filter=openalex_id:A1|A2|...&select=...`` to
    fetch up to `batch_size` profiles per HTTP call (one credit each)
    instead of one singleton lookup per author. Chunks run in parallel
    via a small ThreadPoolExecutor.

    Returns ``dict[oid_norm → profile]`` where each profile has the
    exact same keys as `fetch_author_profile`'s return — so callers
    can swap a per-author fetch for a `cache.get(oid)` lookup with no
    other code changes.

    Why: `_deep_refresh_all_impl` hits hundreds of authors; a single
    pre-flight batched roundtrip pays for itself many times over.
    """
    raw_ids = list({_normalize_openalex_author_id(aid) for aid in openalex_author_ids if aid})
    raw_ids = [aid for aid in raw_ids if aid]
    if not raw_ids:
        return {}

    client = get_client()
    batch_size = max(1, min(int(batch_size or 50), 50))
    max_workers = max(1, int(max_workers or 1))
    chunks = [raw_ids[i : i + batch_size] for i in range(0, len(raw_ids), batch_size)]

    def _fetch_chunk(chunk_idx: int, chunk_ids: list[str]) -> dict[str, dict]:
        """Fetch one pipe-filter chunk; halves on 400 / 414 (URL too long)."""
        def _request(ids: list[str]) -> dict[str, dict]:
            pipe_filter = "openalex_id:" + "|".join(
                f"https://openalex.org/{aid}" for aid in ids
            )
            try:
                resp = client.get(
                    "/authors",
                    params={
                        "filter": pipe_filter,
                        "per-page": len(ids),
                        "select": _AUTHOR_PROFILE_SELECT_FIELDS,
                    },
                    timeout=30,
                )
            except Exception as exc:
                logger.warning("Batch profile fetch errored for chunk %d: %s", chunk_idx, exc)
                return {}
            if resp.status_code == 200:
                out: dict[str, dict] = {}
                for item in (resp.json() or {}).get("results") or []:
                    aid_raw = (item.get("id") or "").strip()
                    if not aid_raw:
                        continue
                    aid_norm = _normalize_openalex_author_id(aid_raw)
                    if aid_norm:
                        out[aid_norm] = _shape_author_profile(item)
                return out
            if resp.status_code in {400, 414} and len(ids) > 1:
                mid = len(ids) // 2
                left = _request(ids[:mid])
                right = _request(ids[mid:])
                left.update(right)
                return left
            logger.warning(
                "Batch profile fetch returned %d for chunk %d (size=%d)",
                resp.status_code, chunk_idx, len(ids),
            )
            return {}

        return _request(chunk_ids)

    result = _run_chunked_parallel(
        chunks, max_workers, _fetch_chunk, label="Batch author profiles"
    )
    logger.info(
        "Batch author profiles: fetched %d/%d in %d batches",
        len(result), len(raw_ids), (len(raw_ids) + batch_size - 1) // batch_size,
    )
    return result


def _decode_abstract(inv_index: dict[str, list[int]] | None) -> str | None:
    # OpenAlex stores abstracts as inverted indices; reconstruct string
    if not inv_index:
        return None
    # Build a list of words positioned by their first index
    max_pos = 0
    for positions in inv_index.values():
        max_pos = max(max_pos, max(positions))
    words = [None] * (max_pos + 1)
    for word, positions in inv_index.items():
        for pos in positions:
            if 0 <= pos < len(words):
                words[pos] = word
    return " ".join([w for w in words if w])


def _looks_like_file_title(title: str) -> bool:
    if not title:
        return False
    t = title.strip().lower()
    # Typical file extensions
    if re.search(r"\.(zip|tar|tar\.gz|gz|bz2|7z|rar|mat|csv|tsv|xlsx|xls|docx?|pptx?|txt)$", t):
        return True
    # Likely file-like if contains no spaces and has an extension
    if ('.' in t) and (' ' not in t):
        return True
    return False


def _ensure_schema(conn: sqlite3.Connection) -> None:
    """Validator: assert the papers table exists (current schema).

    The schema is created by ``init_db_schema()`` at startup (bootstrap
    DDL + ``core.migrations``); writers call this to fail loudly when
    handed an uninitialised connection. No capability flags — the column
    set is startup-guaranteed.
    """
    try:
        cols_info = conn.execute("PRAGMA table_info(papers)").fetchall()
        if not cols_info:
            raise RuntimeError(
                "papers table does not exist. Ensure init_db_schema() was called at startup."
            )
    except sqlite3.OperationalError as e:
        logger.error("Failed to verify papers table schema: %s", e)
        raise RuntimeError(
            "papers table verification failed. Ensure init_db_schema() was called at startup."
        ) from e


def _upsert_topics(conn: sqlite3.Connection, paper_id: str, topics: list[dict]) -> None:
    """Replace topic rows for a paper (v3 schema).

    When canonical topic dedup data is available (``topic_aliases`` table),
    each raw term is resolved to its ``topic_id`` so that publication_topics
    rows are linked to canonical topics automatically during enrichment.
    """
    if not topics:
        return
    try:
        conn.execute(
            "DELETE FROM publication_topics WHERE paper_id = ?",
            (paper_id,),
        )

        # Lazy-import resolve helper; graceful fallback if not available yet.
        _resolve = None
        try:
            from alma.library.topic_deduplication import resolve_topic_id
            _resolve = resolve_topic_id
        except Exception:
            pass

        for t in topics:
            term = (t.get("term") or "").strip() if isinstance(t, dict) else str(t)
            if not term:
                continue
            score_val = t.get("score") if isinstance(t, dict) else None
            domain = (t.get("domain") or "").strip() if isinstance(t, dict) else ""
            field = (t.get("field") or "").strip() if isinstance(t, dict) else ""
            subfield = (t.get("subfield") or "").strip() if isinstance(t, dict) else ""

            topic_id = None
            if _resolve:
                try:
                    topic_id = _resolve(conn, term)
                except Exception:
                    pass

            conn.execute(
                "INSERT OR REPLACE INTO publication_topics "
                "(paper_id, term, score, domain, field, subfield, topic_id) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (paper_id, term, score_val, domain, field, subfield, topic_id),
            )
    except sqlite3.OperationalError as e:
        logger.warning("Failed to upsert topics for paper %s: %s", paper_id, e)


def _upsert_institutions(conn: sqlite3.Connection, paper_id: str, institutions: list[dict]) -> None:
    """Replace institution rows for a paper (v3 schema)."""
    if not institutions:
        return
    try:
        conn.execute(
            "DELETE FROM publication_institutions WHERE paper_id = ?",
            (paper_id,),
        )
        seen: set = set()
        for inst in institutions:
            inst_id = (inst.get("id") or "").strip()
            inst_name = (inst.get("name") or "").strip()
            ccode = (inst.get("country_code") or "").strip().upper()
            key = inst_id or inst_name
            if not key or key in seen:
                continue
            seen.add(key)
            conn.execute(
                "INSERT OR REPLACE INTO publication_institutions "
                "(paper_id, institution_id, institution_name, country_code) "
                "VALUES (?, ?, ?, ?)",
                (paper_id, inst_id, inst_name, ccode),
            )
    except sqlite3.OperationalError as e:
        logger.warning("Failed to upsert institutions for paper %s: %s", paper_id, e)


def _upsert_referenced_works(
    conn: sqlite3.Connection,
    paper_id: str,
    referenced_work_ids: list[str],
) -> int:
    """Replace local reference rows for one paper.

    OpenAlex work IDs are stored as INTEGER (bare numeric suffix of the
    ``W…`` ID); see the schema in ``init_db_schema``. Non-conforming
    inputs are dropped rather than written as sentinels.
    """
    if not paper_id:
        return 0
    try:
        conn.execute(
            "DELETE FROM publication_references WHERE paper_id = ?",
            (paper_id,),
        )
        work_ids: dict[int, None] = {}
        for raw_work_id in referenced_work_ids or []:
            work_id_int = _work_id_to_int(str(raw_work_id or ""))
            if work_id_int is not None:
                work_ids[work_id_int] = None
        # One statement, not one per reference: this runs per work inside a
        # write section, and a work can cite hundreds of papers.
        conn.execute(
            """
            INSERT OR REPLACE INTO publication_references (paper_id, referenced_work_id)
            SELECT ?, value FROM json_each(?)
            """,
            (paper_id, json.dumps(list(work_ids))),
        )
        return len(work_ids)
    except sqlite3.OperationalError as e:
        logger.warning("Failed to upsert references for paper %s: %s", paper_id, e)
        return 0


def _upsert_authorships(
    conn: sqlite3.Connection,
    paper_id: str,
    authorships: list[dict],
) -> int:
    """Replace structured authorship rows for one paper."""
    if not paper_id:
        return 0
    try:
        conn.execute("DELETE FROM publication_authors WHERE paper_id = ?", (paper_id,))
        inserted = 0
        from alma.core.author_identity import canonical_author_oid, merged_author_redirects
        from alma.core.utils import normalize_orcid, repair_display_text

        # A merged-away id comes back on every refresh of its papers.
        redirects = merged_author_redirects(conn)
        written: set[str] = set()
        for a in authorships or []:
            oaid = canonical_author_oid(conn, a.get("openalex_id"), redirects=redirects)
            # A paper listing both profiles of one person keeps the first.
            if oaid.lower() in written:
                continue
            dname = repair_display_text((a.get("display_name") or "").strip())
            orcid = normalize_orcid(a.get("orcid")) or ""
            position = (a.get("position") or "").strip()
            is_corr = 1 if a.get("is_corresponding") else 0
            insts = a.get("institutions") or []
            inst_name = ""
            if insts and isinstance(insts, list):
                inst_name = repair_display_text((insts[0].get("name") or "").strip()) if isinstance(insts[0], dict) else ""
            if oaid and dname:
                conn.execute(
                    """INSERT OR REPLACE INTO publication_authors
                        (paper_id, openalex_id, display_name, orcid, position, is_corresponding, institution)
                        VALUES (?, ?, ?, ?, ?, ?, ?)""",
                    (paper_id, oaid, dname, orcid, position, is_corr, inst_name),
                )
                inserted += 1
                written.add(oaid.lower())
        return inserted
    except sqlite3.OperationalError as e:
        logger.warning("Failed to upsert authorships for paper %s: %s", paper_id, e)
        return 0


def work_belongs_to_paper(conn: sqlite3.Connection, paper_id: str, work_id: str | None) -> bool:
    """False when the paper already names a DIFFERENT OpenAlex work than ``work_id``.

    The one rule every sidecar write goes through (ledger 106 item 4c): the
    authors, topics and references of work W may land only on the paper that IS
    W. A paper with no OpenAlex id yet, or a work without one, cannot be checked
    and passes. Polluted author tables (one paper holding 200+ authors of other
    works) are what this stops from growing.
    """
    want = _normalize_openalex_work_id(str(work_id or "").strip()).upper()
    if not want:
        return True
    row = conn.execute("SELECT openalex_id FROM papers WHERE id = ?", (paper_id,)).fetchone()
    have = _normalize_openalex_work_id(str((row[0] if row else "") or "").strip()).upper()
    return not have or have == want


def upsert_work_sidecars(
    conn: sqlite3.Connection,
    paper_id: str,
    *,
    work_id: str | None,
    topics: list[dict] | None = None,
    institutions: list[dict] | None = None,
    authorships: list[dict] | None = None,
    referenced_works: list[str] | None = None,
) -> dict[str, int]:
    """Persist structured per-paper enrichment sidecars when available.

    ``work_id`` (required; ``None`` only when the work has no OpenAlex id) names
    the work these rows come from. When the paper is a different work, nothing
    is written and the refusal is logged as an error with both ids
    (`work_belongs_to_paper`); the summary carries ``refused = 1``.

    A merged version or component gets none: a monitor re-delivers those works on
    every refresh, and the group repair would delete the rows again.
    """
    summary = {
        "topics": 0,
        "institutions": 0,
        "authorships": 0,
        "references": 0,
    }
    if not is_standalone_paper(conn, paper_id):
        return summary
    if not work_belongs_to_paper(conn, paper_id, work_id):
        logger.error(
            "Refused sidecars of OpenAlex work %s for paper %s: the paper is a different work",
            work_id,
            paper_id,
        )
        summary["refused"] = 1
        return summary
    if topics is not None:
        _upsert_topics(conn, paper_id, topics)
        summary["topics"] = len(topics or [])
    if institutions is not None:
        _upsert_institutions(conn, paper_id, institutions)
        summary["institutions"] = len(institutions or [])
    if authorships is not None:
        summary["authorships"] = _upsert_authorships(conn, paper_id, authorships)
    if referenced_works is not None:
        summary["references"] = _upsert_referenced_works(conn, paper_id, referenced_works)
    return summary


def _upsert_single_paper(conn: sqlite3.Connection, w: dict) -> str | None:
    """Upsert a single paper (v3 schema). Returns paper_id (UUID) if successful.

    Collision-safe since 2026-04-24: resolves existing rows via the canonical
    triple (openalex_id, doi, title+year) with blank-string → NULL boundary
    normalization, uses `INSERT OR IGNORE` on the new-row path so a parallel
    writer doesn't blow the partial UNIQUE index, and catches per-paper
    IntegrityError so a single collision doesn't abort multi-hour jobs.
    """
    import uuid

    from alma.core.utils import clean_display_text, normalize_doi, resolve_existing_paper_id

    title = clean_display_text((w.get("title") or "").strip())
    if not title:
        return None

    # Boundary-normalize:
    #  - blank strings → None so the partial UNIQUE index on openalex_id
    #    (WHERE openalex_id IS NOT NULL) can't collide on `''`.
    #  - URL-form (`https://openalex.org/W...`) → bare `W...` so
    #    `resolve_existing_paper_id` finds a row the DB stored in bare
    #    form, and the partial UNIQUE index treats both forms as the
    #    same value.  Prior to this (D-AUDIT-10 Phase B follow-up,
    #    2026-04-25) the two forms lived side-by-side; a deep refresh
    #    that resolved by DOI/title then set openalex_id to the bare
    #    form would hit `UNIQUE constraint failed: papers.openalex_id`
    #    against any row already storing the bare form.
    openalex_id = _normalize_openalex_work_id((w.get("openalex_id") or "").strip()) or None
    doi = normalize_doi((w.get("doi") or "").strip()) or None
    url = (w.get("pub_url") or "").strip()
    journal = clean_display_text((w.get("journal") or "").strip())
    authors_str = clean_display_text((w.get("authors") or "").strip())
    abstract = clean_display_text((w.get("abstract") or "").strip())
    year = w.get("year")
    pub_date = w.get("publication_date")
    work_type = str(w.get("work_type") or w.get("type") or "").strip() or None
    component_type, parent_paper_id = resolve_component(
        conn,
        doi=doi,
        work_type=work_type,
        relation_parent_doi=w.get("relation_parent_doi"),
        title=title,
    )
    preprint_source = classify_preprint_source(
        doi,
        preprint_source=w.get("preprint_source"),
        work_type=work_type,
        journal=journal,
    )
    topics = w.get("topics") or []
    institutions = w.get("institutions") or []
    authorships = w.get("authorships") or []
    referenced_works = w.get("referenced_works") if isinstance(w.get("referenced_works"), list) else None

    try:
        cites = int(w.get("num_citations")) if w.get("num_citations") is not None else 0
    except (ValueError, TypeError):
        cites = 0

    existing_paper_id = resolve_existing_paper_id(
        conn,
        openalex_id=openalex_id or "",
        doi=doi or "",
        title=title,
        year=int(year) if isinstance(year, int) or (isinstance(year, str) and year.strip().isdigit()) else None,
    )

    is_new_row = existing_paper_id is None
    # Canonical isoformat (no Z) — matches `core.utils.utcnow_iso` and
    # the rest of the codebase. Avoids the half-Z / half-isoformat split
    # that used to land in `papers.fetched_at` (Z) and `papers.updated_at`
    # (no Z) on the same UPDATE.
    now = utcnow_iso()
    source_id = doi or url or title

    if existing_paper_id:
        # If the UPDATE would set a new openalex_id on a row whose own
        # openalex_id is blank, first guard against the partial UNIQUE
        # index firing on another row that already owns this openalex_id
        # (preprint/journal twin that isn't merged yet).  Skipping the
        # openalex_id overwrite for that iteration keeps the job making
        # progress; preprint_dedup will collapse the twin later.
        safe_openalex_id = openalex_id
        if openalex_id:
            twin = conn.execute(
                "SELECT id FROM papers WHERE openalex_id = ? AND id != ?",
                (openalex_id, existing_paper_id),
            ).fetchone()
            if twin is not None:
                logger.debug(
                    "Skipping openalex_id overwrite on %s — %s already owns %s",
                    existing_paper_id,
                    twin[0] if not isinstance(twin, sqlite3.Row) else twin["id"],
                    openalex_id,
                )
                safe_openalex_id = None
        # COALESCE each identifier so we don't clobber an already-hydrated row
        # with a bare Scholar record that re-resolved into an OpenAlex match.
        def _apply(include_identifiers: bool) -> None:
            fill: dict[str, Any] = {
                "authors": authors_str,
                "journal": journal,
                "abstract": abstract,
                "url": url,
                "publication_date": pub_date,
                "work_type": work_type,
                "preprint_source": preprint_source,
            }
            if component_type:
                fill["component_type"] = component_type
                if parent_paper_id:
                    fill["parent_paper_id"] = parent_paper_id
            if include_identifiers:
                if doi is not None:
                    fill["doi"] = doi
                if safe_openalex_id is not None:
                    fill["openalex_id"] = safe_openalex_id
            fill_only_update_paper(
                conn,
                str(existing_paper_id),
                fill_fields=fill,
                fill_null_fields={"year": year, "source_id": source_id},
                max_int_fields={"cited_by_count": cites},
                always_fields={
                    "title": title,
                    "fetched_at": now,
                    "updated_at": now,
                },
                touch_updated_at=False,
            )

        try:
            _apply(include_identifiers=True)
        except sqlite3.IntegrityError as exc:
            # Last-line defence: some other UNIQUE constraint fired
            # (e.g. a pre-heal URL-form row). Retry with all identifiers
            # scrubbed so the row's non-identifier columns still update
            # and the job keeps moving.  The identifier heal lives in
            # `init_db_schema`; don't abort a multi-hour job on one row.
            logger.warning(
                "IntegrityError on papers UPDATE (id=%s, openalex_id=%s, doi=%s): %s — retrying without identifier overwrites",
                existing_paper_id,
                openalex_id,
                doi,
                exc,
            )
            _apply(include_identifiers=False)
        paper_id = existing_paper_id
    else:
        paper_id = str(uuid.uuid4())
        try:
            conn.execute(
                """INSERT OR IGNORE INTO papers (
                    id, title, authors, year, journal, abstract, url, doi,
                    publication_date, openalex_id, cited_by_count, source_id,
                    fetched_at, created_at, updated_at, status, work_type,
                    preprint_source, component_type, parent_paper_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    paper_id, title, authors_str, year, journal, abstract, url, doi,
                    pub_date, openalex_id, cites, source_id,
                    now, now, now, 'tracked', work_type, preprint_source,
                    component_type, parent_paper_id,
                ),
            )
        except sqlite3.IntegrityError as exc:
            # Partial UNIQUE on openalex_id can still fire if a sibling writer
            # won the race. Re-resolve and try the UPDATE path instead of
            # tearing down the whole job.
            logger.warning(
                "IntegrityError on papers insert (openalex_id=%s, doi=%s): %s",
                openalex_id,
                doi,
                exc,
            )
            existing_paper_id = resolve_existing_paper_id(
                conn,
                openalex_id=openalex_id or "",
                doi=doi or "",
                title=title,
                year=int(year) if isinstance(year, int) or (isinstance(year, str) and year.strip().isdigit()) else None,
            )
            if existing_paper_id:
                paper_id = existing_paper_id
            else:
                # Still can't find it — give up on this row, don't abort.
                return None

    persisted = conn.execute(
        "SELECT id, doi, work_type, preprint_source, component_type, "
        "parent_paper_id FROM papers WHERE id = ?",
        (paper_id,),
    ).fetchone()
    # One settle step for every writer (see `settle_new_paper_group`): absorb or
    # purge a component, else promote over a preprint twin and adopt orphan
    # components against the surviving root.
    if persisted is not None and is_component_row(persisted):
        return settle_new_paper_group(
            conn,
            str(paper_id),
            component_type=str(persisted["component_type"] or "component"),
            parent_paper_id=str(persisted["parent_paper_id"] or "").strip() or None,
            reason="openalex_component_ingest",
        )

    delivered_id = str(paper_id)
    paper_id = settle_new_paper_group(
        conn, delivered_id, doi=None, reason="openalex_ingest", is_new=is_new_row
    )
    # A re-delivered preprint describes the preprint: its topics and references
    # must not replace those of the published root it resolved to.
    if paper_id == delivered_id:
        upsert_work_sidecars(
            conn,
            paper_id,
            work_id=openalex_id,
            topics=topics,
            institutions=institutions,
            authorships=authorships,
            referenced_works=referenced_works,
        )

    try:
        from alma.services.corpus_rehydrate import enqueue_pending_hydration

        enqueue_pending_hydration(conn, str(paper_id))
    except Exception as exc:
        logger.debug("OpenAlex paper hydration enqueue skipped for %s: %s", paper_id, exc)

    return paper_id


def upsert_one_normalized_work(conn: sqlite3.Connection, work: dict) -> str | None:
    """Upsert one already-normalized work into an open SQLite connection."""
    _ensure_schema(conn)
    return _upsert_single_paper(conn, work)


def upsert_papers(works: Iterable[dict], db_path: Path = Path("./data/scholar.db")) -> int:
    """Insert/replace works into papers DB (v3 schema).

    Args:
        works: Iterable of normalized work dicts (from _normalize_work or fetch_works_for_author).
        db_path: Path to the unified scholar.db database.

    Returns:
        Number of papers successfully upserted.
    """
    from alma.core.database import connect_scholar_db

    # `_upsert_single_paper` and the group primitives it calls read columns by
    # NAME, so this connection MUST carry the Row factory — a bare
    # `sqlite3.connect` here is what killed the periodic author refresh.
    conn = connect_scholar_db(str(db_path))
    try:
        with conn:  # transaction scope: rolls back if a write raises
            _ensure_schema(conn)
            count = 0
            for w in works:
                if _upsert_single_paper(conn, w):
                    count += 1
            conn.commit()
        return count
    finally:
        # The caller hands us a path, so we own the connection's lifetime — the
        # periodic refresh calls this once per author and used to leak each one.
        conn.close()


def _get_author_details(
    openalex_author_id: str,
    mailto: str | None = None,
) -> dict[str, object] | None:
    """Fetch minimal details for an OpenAlex author (display_name, orcid, last_known_institution).

    Returns None on failure.
    """
    try:
        client = get_client()
        aid = _normalize_openalex_author_id(openalex_author_id)
        params = {
            "select": ",".join([
                "id",
                "display_name",
                "orcid",
                "last_known_institution",
                "works_count",
            ])
        }
        r = client.get(f"/authors/{aid}", params=params, timeout=20)
        if r.status_code != 200:
            return None
        d = r.json() or {}
        inst = (d.get("last_known_institution") or {}) if isinstance(d, dict) else {}
        return {
            "id": d.get("id"),
            "display_name": d.get("display_name"),
            "orcid": d.get("orcid"),
            "institution": (inst.get("display_name") or "") if isinstance(inst, dict) else "",
        }
    except Exception as e:
        logger.warning(f"OpenAlex author details fetch failed for '{openalex_author_id}': {e}")
        return None


# Standard select fields for OpenAlex /authors requests.
_AUTHORS_SELECT_FIELDS = ",".join([
    "id", "display_name", "orcid", "ids",
    "last_known_institutions", "affiliations",
    "works_count", "cited_by_count", "summary_stats",
    "topics",
])


def _normalize_author_detail(item: dict) -> dict[str, object]:
    """Extract a rich author detail dict from a raw OpenAlex author response."""
    aid = _normalize_openalex_author_id((item.get("id") or "").strip())

    # ORCID
    orcid_raw = (item.get("orcid") or "").strip()

    # Institution — prefer last_known_institutions (new API), fall back to last_known_institution
    institution = ""
    lki = item.get("last_known_institutions") or []
    if isinstance(lki, list) and lki:
        institution = (lki[0].get("display_name") or "").strip() if isinstance(lki[0], dict) else ""
    if not institution:
        lki_old = item.get("last_known_institution") or {}
        if isinstance(lki_old, dict):
            institution = (lki_old.get("display_name") or "").strip()

    # Summary stats
    stats = item.get("summary_stats") or {}
    h_index = stats.get("h_index") or 0
    i10_index = stats.get("i10_index") or 0

    # Topics (top 5)
    topics = []
    for t in (item.get("topics") or [])[:5]:
        if isinstance(t, dict) and t.get("display_name"):
            topics.append({
                "term": (t.get("display_name") or "").strip(),
                "score": t.get("score"),
                "count": t.get("count"),
            })

    # Affiliations (institution history)
    affiliations = []
    for aff in (item.get("affiliations") or [])[:10]:
        inst_obj = aff.get("institution") or {}
        if isinstance(inst_obj, dict) and inst_obj.get("display_name"):
            affiliations.append({
                "name": (inst_obj.get("display_name") or "").strip(),
                "country_code": (inst_obj.get("country_code") or "").strip().upper(),
                "type": (inst_obj.get("type") or "").strip(),
                "years": aff.get("years") or [],
            })

    return {
        "id": aid,
        "display_name": (item.get("display_name") or "").strip(),
        "orcid": orcid_raw,
        "institution": institution,
        "works_count": item.get("works_count") or 0,
        "cited_by_count": item.get("cited_by_count") or 0,
        "h_index": h_index,
        "i10_index": i10_index,
        "topics": topics,
        "affiliations": affiliations,
    }


def _run_chunked_parallel(
    chunks: list[list[str]],
    max_workers: int,
    fetch_chunk: Callable[[int, list[str]], dict[str, _T]],
    *,
    label: str,
) -> dict[str, _T]:
    """Run chunk fetches sequentially or in parallel and merge results."""
    merged: dict[str, _T] = {}
    if not chunks:
        return merged

    workers = max(1, min(int(max_workers or 1), len(chunks)))
    if workers == 1:
        for idx, chunk in enumerate(chunks):
            try:
                merged.update(fetch_chunk(idx, chunk))
            except Exception as e:
                logger.warning("%s failed for chunk %d: %s", label, idx, e)
        return merged

    from concurrent.futures import as_completed

    from alma.core.concurrency import bounded_thread_pool

    with bounded_thread_pool(workers) as pool:
        futures = {
            pool.submit(fetch_chunk, idx, chunk): idx
            for idx, chunk in enumerate(chunks)
        }
        for future in as_completed(futures):
            idx = futures[future]
            try:
                merged.update(future.result())
            except Exception as e:
                logger.warning("%s failed for chunk %d: %s", label, idx, e)
    return merged


def batch_get_author_details(
    openalex_author_ids: list[str],
    batch_size: int = 50,
    max_workers: int = 4,
) -> dict[str, dict[str, object]]:
    """Fetch rich details for multiple OpenAlex authors using pipe filter.

    Uses ``GET /authors?filter=id:A1|A2|...`` to fetch authors
    per request (1 credit each) instead of individual singleton lookups.

    Returns:
        Dict mapping normalized OpenAlex ID → detail dict with keys:
        id, display_name, orcid, institution, works_count, cited_by_count,
        h_index, i10_index, topics, affiliations.
    """
    raw_ids = list({_normalize_openalex_author_id(aid) for aid in openalex_author_ids if aid})
    raw_ids = [aid for aid in raw_ids if aid]
    if not raw_ids:
        return {}

    client = get_client()
    batch_size = max(1, min(batch_size, 50))
    max_workers = max(1, int(max_workers or 1))
    chunks = [raw_ids[i : i + batch_size] for i in range(0, len(raw_ids), batch_size)]

    def _fetch_chunk(chunk_idx: int, chunk_ids: list[str]) -> dict[str, dict[str, object]]:
        def _request(ids: list[str]) -> dict[str, dict[str, object]]:
            pipe_filter = "openalex_id:" + "|".join(
                f"https://openalex.org/{aid}" for aid in ids
            )
            resp = client.get(
                "/authors",
                params={
                    "filter": pipe_filter,
                    "per-page": len(ids),
                    "select": _AUTHORS_SELECT_FIELDS,
                },
                timeout=30,
            )
            if resp.status_code == 200:
                op_stats = getattr(client, "_op_stats", None)
                if op_stats is not None:
                    op_stats.batch_requests += 1
                    op_stats.batch_items += len(ids)
                out: dict[str, dict[str, object]] = {}
                for item in (resp.json() or {}).get("results") or []:
                    detail = _normalize_author_detail(item)
                    aid = detail["id"]
                    if aid:
                        out[aid] = detail
                return out
            if resp.status_code in {400, 414} and len(ids) > 1:
                mid = len(ids) // 2
                left = _request(ids[:mid])
                right = _request(ids[mid:])
                left.update(right)
                return left
            logger.warning(
                "Batch author details returned %d for chunk %d (size=%d)",
                resp.status_code,
                chunk_idx,
                len(ids),
            )
            return {}

        return _request(chunk_ids)

    result = _run_chunked_parallel(
        chunks,
        max_workers,
        _fetch_chunk,
        label="Batch author details",
    )

    logger.info(
        "Batch author details: fetched %d/%d in %d batches",
        len(result), len(raw_ids), (len(raw_ids) + batch_size - 1) // batch_size,
    )
    return result


def get_author_details_singleton(author_openalex_id: str) -> dict | None:
    """Fetch ONE author's normalized detail dict via the free singleton
    endpoint (``GET /authors/{id}``, $0) — same shape as one entry of
    `batch_get_author_details`'s result. The right call for per-author
    hydration loops, where a batch-of-1 list+filter call spends a credit
    for the same payload."""
    aid = _normalize_openalex_author_id(author_openalex_id)
    if not aid:
        return None
    try:
        client = get_client()
        resp = client.get(
            f"/authors/{aid}", params={"select": _AUTHORS_SELECT_FIELDS}, timeout=20
        )
        if resp.status_code != 200:
            return None
        item = resp.json() or {}
        if not item:
            return None
        return _normalize_author_detail(item)
    except Exception as exc:
        logger.warning(
            "OpenAlex author details fetch failed for '%s': %s",
            author_openalex_id,
            exc,
        )
        return None


def batch_fetch_recent_works_for_authors(
    author_openalex_ids: list[str],
    from_year: int | None = None,
    per_author_limit: int = 10,
) -> dict[str, list[dict]]:
    """Fetch recent works for multiple authors in batched queries.

    Uses pipe-separated ``author.id`` filters to resolve many authors in
    far fewer API calls than individual lookups.  Results are mapped back
    to each author by inspecting the ``authorships`` field of each returned
    work.

    Args:
        author_openalex_ids: List of OpenAlex author IDs (bare or URL form).
        from_year: Only include works published from this year onwards.
        per_author_limit: Maximum works to keep per author in the result.

    Returns:
        Dict mapping normalized author ID -> list of raw OpenAlex work dicts.
        Authors with no works are omitted from the result.

    Raises on ANY upstream or transport failure (HTTP error, timeout, network
    switch off, quota exhausted). It used to log a warning, ``break`` out of the
    chunk and return what it had, which every caller read as "these authors
    published nothing recently": a Feed refresh that hit a 429 reported its
    author monitors clean with zero new papers, and the ``try/except`` Feed
    already wrapped this call in could never fire (task 85 — the same defect
    `fetch_works_page_for_author` had). An author missing from the result means
    we read the response and it held no works for them.
    """
    # Deduplicate and normalize IDs
    clean_ids: list[str] = []
    seen: set[str] = set()
    for aid in author_openalex_ids:
        bare = _normalize_openalex_author_id((aid or "").strip())
        if not bare:
            continue
        key = bare.lower()
        if key in seen:
            continue
        seen.add(key)
        clean_ids.append(bare)

    if not clean_ids:
        return {}

    client = get_client()
    # Use smaller batch size than DOI batches because each author can
    # return many works -- keep requests manageable.
    batch_size = 50
    chunks = [clean_ids[i : i + batch_size] for i in range(0, len(clean_ids), batch_size)]

    # Collect all works keyed by author
    author_works: dict[str, list[dict]] = {aid: [] for aid in clean_ids}

    # The ONE works projection (`_WORKS_SELECT_FIELDS`, ledger 106 step 3): a
    # Feed paper arrives as complete as any other path (references, counts,
    # biblio included), so nothing re-fetches it later. Same request, same cost.

    for chunk_ids in chunks:
        chunk_by_lower = {aid.lower(): aid for aid in chunk_ids}
        # Build piped author filter
        author_filter = "author.id:" + "|".join(chunk_ids)
        filter_parts = [author_filter]
        if from_year:
            filter_parts.append(f"from_publication_date:{from_year}-01-01")
        filter_str = ",".join(filter_parts)

        # Use cursor pagination to fetch all matching works
        cursor: str | None = "*"
        works_fetched = 0
        max_works = per_author_limit * len(chunk_ids) * 2  # generous upper bound

        while cursor:
            resp = client.get(
                "/works",
                params={
                    "filter": filter_str,
                    "sort": "publication_date:desc",
                    "per-page": 100,
                    "cursor": cursor,
                    "select": _WORKS_SELECT_FIELDS,
                },
                timeout=30,
            )
            resp.raise_for_status()

            op_stats = getattr(client, "_op_stats", None)
            if op_stats is not None:
                op_stats.batch_requests += 1
                op_stats.batch_items += len(chunk_ids)

            data = resp.json() or {}
            # Complete capped author lists BEFORE matching works to authors: the
            # filter matched the full list, the answer shows only 100 of it.
            results = complete_capped_authorships(data.get("results") or [])

            if not results:
                break

            for work in results:
                # Map work to each author from this chunk that appears
                # in the work's authorships.
                authorships = work.get("authorships") or []
                matched_aids: set[str] = set()
                for authorship in authorships:
                    author_obj = authorship.get("author") or {}
                    work_aid_raw = (author_obj.get("id") or "").strip()
                    if not work_aid_raw:
                        continue
                    work_aid = _normalize_openalex_author_id(work_aid_raw)
                    canonical = chunk_by_lower.get(work_aid.lower())
                    if canonical:
                        matched_aids.add(canonical)
                for canonical in matched_aids:
                    # Other-chunk coauthors must wait for their own sorted
                    # query, or an older shared work can consume their cap.
                    if len(author_works[canonical]) < per_author_limit:
                        author_works[canonical].append(work)

            works_fetched += len(results)
            cursor = (data.get("meta") or {}).get("next_cursor")

            # Stop paginating if we have collected enough works or if
            # all authors in this chunk already have per_author_limit.
            if works_fetched >= max_works:
                break
            all_full = all(
                len(author_works.get(cid, [])) >= per_author_limit
                for cid in chunk_ids
            )
            if all_full:
                break

        # The global page cap bounds cost, not any individual author's
        # catalogue. A prolific author's newest works can consume every page
        # before an older work by another author is reached. Resolve each
        # underfilled author separately when that cap truncates the batch;
        # otherwise an unvisited author is silently reported as having no work.
        if cursor and works_fetched >= max_works:
            for aid in chunk_ids:
                if len(author_works[aid]) >= per_author_limit:
                    continue
                author_filter_parts = [f"author.id:{aid}"]
                if from_year:
                    author_filter_parts.append(f"from_publication_date:{from_year}-01-01")
                recent: list[dict] = []
                author_cursor: str | None = "*"
                # At most ceil(limit / 100) pages per underfilled author.
                # Replace the partial batch list so cursor restarts cannot
                # double-count works already seen in the shared response.
                for _ in range((per_author_limit + 99) // 100):
                    resp = client.get(
                        "/works",
                        params={
                            "filter": ",".join(author_filter_parts),
                            "sort": "publication_date:desc",
                            "per-page": min(100, per_author_limit - len(recent)),
                            "cursor": author_cursor,
                            "select": _WORKS_SELECT_FIELDS,
                        },
                        timeout=30,
                    )
                    resp.raise_for_status()
                    op_stats = getattr(client, "_op_stats", None)
                    if op_stats is not None:
                        op_stats.batch_requests += 1
                        op_stats.batch_items += 1
                    data = resp.json() or {}
                    recent.extend(complete_capped_authorships(data.get("results") or []))
                    author_cursor = (data.get("meta") or {}).get("next_cursor")
                    if not author_cursor or len(recent) >= per_author_limit:
                        break
                author_works[aid] = recent[:per_author_limit]

    # Remove empty entries
    result = {aid: works for aid, works in author_works.items() if works}
    logger.info(
        "Batch author works: fetched works for %d/%d authors",
        len(result),
        len(clean_ids),
    )
    return result


def search_works_by_title(query: str, *, per_page: int = 10) -> list[dict]:
    """OpenAlex ``/works?search=`` for a title: raw works, the ONE title search.

    An empty list means OpenAlex answered and found nothing. Every failed
    request (transport error, timeout, any non-200 status, an answer without a
    ``results`` list) raises `SourceRequestError` (``status_code`` 429 when
    rate-limited), so no caller can stamp "no match" because of an outage
    (ledger 106 step 2c). Network-off and quota refusals propagate unchanged.
    Asks for the full ``_WORKS_SELECT_FIELDS`` projection, so a hit carries
    everything the writers read. This is a PAID call (search credits): callers
    budget it.
    """
    text = (query or "").strip()
    if not text:
        return []
    try:
        resp = get_client().get(
            "/works",
            params={
                "search": text,
                "per-page": max(1, min(int(per_page or 10), 25)),
                "select": _WORKS_SELECT_FIELDS,
            },
            timeout=20,
        )
    except ExternalAccessError:
        raise  # network off / quota: stop the operation, not a per-paper outcome
    except Exception as exc:
        # The client's retry ladder ends in an HTTPError that carries the last
        # response: keep its status so a 429 still reads as rate-limited.
        status = getattr(getattr(exc, "response", None), "status_code", None)
        raise SourceRequestError(
            f"OpenAlex title search failed for {text[:60]!r}: {exc}",
            source="openalex",
            status_code=status,
        ) from exc
    if resp.status_code != 200:
        raise SourceRequestError(
            f"OpenAlex title search HTTP {resp.status_code} for {text[:60]!r}",
            source="openalex",
            status_code=resp.status_code,
        )
    try:
        payload = resp.json()
    except ValueError as exc:
        raise SourceRequestError(
            f"OpenAlex title search sent malformed JSON for {text[:60]!r}", source="openalex"
        ) from exc
    results = payload.get("results") if isinstance(payload, dict) else None
    if not isinstance(results, list):
        raise SourceRequestError(
            f"OpenAlex title search answer has no results list for {text[:60]!r}",
            source="openalex",
        )
    return complete_capped_authorships([work for work in results if isinstance(work, dict)])


# Flip known-ID batch fetchers to the free singleton path once the
# server-reported remaining daily credits fall to this reserve.
_SINGLETON_FALLBACK_RESERVE = 25


def fetch_works_outcome(
    ids: list[str],
    *,
    by: Literal["doi", "openalex_id"],
    batch_size: int = 50,
    max_workers: int = 4,
    rescue_misses: bool = False,
) -> IdentifierFetchOutcome:
    """Fetch works by DOI or OpenAlex id and say, per requested id, what happened.

    THE OpenAlex known-id batch primitive (ledger 106 step 2). Each requested id
    ends in exactly one bucket, keyed by the string the caller passed:

    - found (``rows_by_requested_id``): the raw work, even when OpenAlex answered
      under another id (a merged/redirected work found by ``rescue_misses``);
    - not found: a valid, complete answer did not contain it;
    - terminal: OpenAlex rejected the id itself (400/414 on a single id);
    - retryable: the request failed (429, 5xx, 403, transport error, malformed
      answer). Never a miss: collapsing the two is what turned outages into
      permanent ``terminal_no_match`` stamps.

    ``GET /works?filter=doi:a|b`` or ``filter=openalex_id:...`` with the full
    projection, up to 50 ids per call (100 for DOIs is accepted but not assumed
    safe for URL length). With a drained credit budget or one or two ids, the
    free singleton path is used. ``rescue_misses`` re-asks each miss of a valid
    batch once as a singleton, which follows OpenAlex redirects.
    """
    from alma.core.utils import normalize_doi as _norm_doi

    def key_of(value: str) -> str:
        if by == "doi":
            return (_norm_doi(value) or "").lower()
        return _normalize_openalex_work_id(str(value or "")).upper()

    requested: dict[str, str] = {}  # normalised key -> the caller's own string
    for raw in ids:
        key = key_of(raw or "")
        if key and key not in requested:
            requested[key] = raw

    def path_of(key: str) -> str:
        return f"doi:{key}" if by == "doi" else key

    def returned_key(work: dict) -> str:
        return key_of(work.get("doi") or "") if by == "doi" else key_of(work.get("id") or "")

    found: dict[str, dict] = {}
    missing: set[str] = set()
    rejected: set[str] = set()
    failed: set[str] = set()
    calls: list[int] = []  # one entry per HTTP call (list.append is thread-safe)
    if not requested:
        return IdentifierFetchOutcome({}, frozenset(), frozenset(), 0)

    client = get_client()

    def singleton(keys: Iterable[str]) -> None:
        for key in keys:
            calls.append(1)
            try:
                work = client.get_singleton(path_of(key), select=_WORKS_SELECT_FIELDS, timeout=20)
            except Exception as exc:  # 429, 5xx, transport: retry later, never a miss
                logger.warning("OpenAlex singleton %s failed (left retryable): %s", path_of(key), exc)
                failed.add(key)
                continue
            if work:
                found[key] = work
                missing.discard(key)
            else:
                missing.add(key)

    keys = list(requested)
    if client.budget_drained(_SINGLETON_FALLBACK_RESERVE) or len(keys) <= 2:
        singleton(keys)
    else:
        size = max(1, min(int(batch_size or 50), 100 if by == "doi" else 50))
        chunks = [keys[i : i + size] for i in range(0, len(keys), size)]
        prefix = "doi:" if by == "doi" else "openalex_id:"

        def request(chunk: list[str]) -> dict[str, tuple[str, dict | None]]:
            calls.append(1)
            values = chunk if by == "doi" else [f"https://openalex.org/{k}" for k in chunk]
            try:
                resp = client.get(
                    "/works",
                    params={"filter": prefix + "|".join(values), "per-page": len(chunk), "select": _WORKS_SELECT_FIELDS},
                    timeout=30,
                )
            except Exception as exc:
                logger.warning("OpenAlex batch (%s, %d ids) failed, left retryable: %s", by, len(chunk), exc)
                return {k: ("retryable", None) for k in chunk}
            if resp.status_code in {400, 414}:
                if len(chunk) == 1:
                    return {chunk[0]: ("terminal", None)}
                mid = len(chunk) // 2
                return {**request(chunk[:mid]), **request(chunk[mid:])}
            if resp.status_code != 200:
                logger.warning(
                    "OpenAlex batch (%s, %d ids) returned %d, left retryable", by, len(chunk), resp.status_code
                )
                return {k: ("retryable", None) for k in chunk}
            try:
                results = (resp.json() or {}).get("results")
            except Exception:
                results = None
            if not isinstance(results, list):
                logger.warning("OpenAlex batch (%s, %d ids): malformed answer, left retryable", by, len(chunk))
                return {k: ("retryable", None) for k in chunk}
            op_stats = getattr(client, "_op_stats", None)
            if op_stats is not None:
                op_stats.batch_requests += 1
                op_stats.batch_items += len(chunk)
            works = complete_capped_authorships([w for w in results if isinstance(w, dict)])
            got = {returned_key(w): w for w in works}
            return {k: ("found", got[k]) if k in got else ("not_found", None) for k in chunk}

        merged = _run_chunked_parallel(chunks, max_workers, lambda _i, chunk: request(chunk), label=f"OpenAlex {by} batch")
        for key in keys:
            state, work = merged.get(key, ("retryable", None))  # a chunk that raised is retryable
            if state == "found":
                found[key] = work
            elif state == "not_found":
                missing.add(key)
            elif state == "terminal":
                rejected.add(key)
            else:
                failed.add(key)
        if rescue_misses and missing:
            singleton(sorted(missing))

    logger.info(
        "OpenAlex %s fetch: %d asked, %d found, %d not found, %d rejected, %d retryable, %d calls",
        by, len(keys), len(found), len(missing), len(rejected), len(failed), len(calls),
    )
    return IdentifierFetchOutcome(
        rows_by_requested_id={requested[k]: w for k, w in found.items()},
        terminal_ids=frozenset(requested[k] for k in missing | rejected),
        retryable_ids=frozenset(requested[k] for k in failed),
        request_count=len(calls),
        not_found_ids=frozenset(requested[k] for k in missing),
    )


def batch_fetch_works_by_dois(
    dois: list[str],
    batch_size: int = 100,
    max_workers: int = 4,
) -> dict[str, dict]:
    """Works by DOI, keyed by lower-case bare DOI (found ones only).

    Thin wrapper over :func:`fetch_works_outcome` for callers that only need
    the hits. Callers that stamp a "no match" must use the outcome instead: a
    failed request is not a miss.
    """
    from alma.core.utils import normalize_doi as _norm_doi

    outcome = fetch_works_outcome(dois, by="doi", batch_size=batch_size, max_workers=max_workers)
    return {(_norm_doi(k) or k).lower(): w for k, w in outcome.rows_by_requested_id.items()}


def batch_fetch_works_by_openalex_ids(
    work_ids: list[str],
    batch_size: int = 50,
    max_workers: int = 4,
) -> dict[str, dict]:
    """Works by OpenAlex id, keyed by bare work id ``W…`` (found ones only).

    Thin wrapper over :func:`fetch_works_outcome`; see its docstring for the
    outcome callers that record a "no match" must use.
    """
    outcome = fetch_works_outcome(work_ids, by="openalex_id", batch_size=batch_size, max_workers=max_workers)
    return {_normalize_openalex_work_id(k).upper(): w for k, w in outcome.rows_by_requested_id.items()}


def batch_fetch_referenced_works_for_openalex_ids(
    work_ids: list[str],
    batch_size: int = 25,
    max_workers: int = 4,
) -> dict[str, list[str]]:
    """Fetch referenced OpenAlex work IDs for multiple source works in batches."""
    clean_ids: list[str] = []
    seen: set[str] = set()
    for wid in work_ids:
        value = _normalize_openalex_work_id(wid or "")
        key = value.lower()
        if not value or key in seen:
            continue
        seen.add(key)
        clean_ids.append(value)
    if not clean_ids:
        return {}

    client = get_client()
    batch_size = max(1, min(batch_size, 25))
    max_workers = max(1, int(max_workers or 1))
    chunks = [clean_ids[i : i + batch_size] for i in range(0, len(clean_ids), batch_size)]

    def _fetch_chunk(chunk_idx: int, chunk_ids: list[str]) -> dict[str, list[str]]:
        def _request(ids: list[str]) -> dict[str, list[str]]:
            pipe_filter = "openalex_id:" + "|".join(f"https://openalex.org/{wid}" for wid in ids)
            resp = client.get(
                "/works",
                params={
                    "filter": pipe_filter,
                    "per-page": len(ids),
                    "select": "id,referenced_works",
                },
                timeout=30,
            )
            if resp.status_code == 200:
                out: dict[str, list[str]] = {}
                for work in (resp.json() or {}).get("results") or []:
                    work_id = _normalize_openalex_work_id(str(work.get("id") or ""))
                    if not work_id:
                        continue
                    ref_ids = [
                        _normalize_openalex_work_id(str(ref_id or ""))
                        for ref_id in (work.get("referenced_works") or [])
                    ]
                    out[work_id] = [ref_id for ref_id in ref_ids if ref_id]
                return out
            if resp.status_code in {400, 414} and len(ids) > 1:
                mid = len(ids) // 2
                left = _request(ids[:mid])
                right = _request(ids[mid:])
                left.update(right)
                return left
            logger.warning(
                "Batch referenced-work fetch returned %d for chunk %d (size=%d)",
                resp.status_code,
                chunk_idx,
                len(ids),
            )
            return {}

        return _request(chunk_ids)

    result = _run_chunked_parallel(
        chunks,
        max_workers,
        _fetch_chunk,
        label="Batch referenced-work fetch",
    )
    logger.info(
        "Batch referenced-work fetch: resolved %d/%d source works in %d batches",
        len(result),
        len(clean_ids),
        (len(clean_ids) + batch_size - 1) // batch_size,
    )
    return result


# Terminal-stamp identity for the reference backfill (42.1). A work OpenAlex
# reports ZERO references for can never leave the `pr.paper_id IS NULL` pool, so
# we stamp a terminal `paper_enrichment_status` row (its own source, so it never
# collides with the metadata/S2/crossref ledgers) and the selector excludes it.
_REFERENCES_SOURCE = "references"
_REFERENCES_FIELDS_KEY = "references_v1"
_REFERENCES_TERMINAL_STATUSES = ("enriched", "terminal_no_match")


def backfill_missing_publication_references(
    conn: sqlite3.Connection,
    *,
    paper_ids: list[str] | None = None,
    limit: int = 250,
    batch_size: int = 25,
    max_workers: int = 4,
) -> dict[str, int]:
    """Backfill missing `publication_references` rows from OpenAlex in batches."""
    from alma.core.sql_helpers import standalone_paper_sql

    _ensure_schema(conn)

    _terminal_list = ", ".join(f"'{s}'" for s in _REFERENCES_TERMINAL_STATUSES)
    params: list[object] = []
    where_clauses = [
        "COALESCE(p.openalex_id, '') <> ''",
        "pr.paper_id IS NULL",
        # Count parity with the health/enrichment reference counts (42.1): both
        # gate the standalone universe, so op-pool == dimension count.
        standalone_paper_sql("p"),
        # Drain: skip papers already stamped terminal for references so the pool
        # can reach zero instead of re-walking the same works every run.
        f"""NOT EXISTS (
            SELECT 1 FROM paper_enrichment_status es
            WHERE es.paper_id = p.id
              AND es.source = '{_REFERENCES_SOURCE}'
              AND es.purpose = 'metadata'
              AND es.status IN ({_terminal_list})
        )""",
    ]
    if paper_ids:
        cleaned_ids = [str(paper_id or "").strip() for paper_id in paper_ids if str(paper_id or "").strip()]
        if not cleaned_ids:
            return {"candidates": 0, "fetched": 0, "papers_updated": 0, "references_inserted": 0}
        placeholders = ",".join("?" for _ in cleaned_ids)
        where_clauses.append(f"p.id IN ({placeholders})")
        params.extend(cleaned_ids)

    sql = f"""
        SELECT p.id, p.openalex_id
        FROM papers p
        LEFT JOIN publication_references pr ON pr.paper_id = p.id
        WHERE {' AND '.join(where_clauses)}
        GROUP BY p.id, p.openalex_id
        ORDER BY COALESCE(p.updated_at, p.created_at, p.publication_date, '') DESC
        LIMIT ?
    """
    params.append(max(1, int(limit or 250)))
    rows = conn.execute(sql, params).fetchall()
    if not rows:
        return {"candidates": 0, "fetched": 0, "papers_updated": 0, "references_inserted": 0}

    openalex_to_papers: dict[str, list[str]] = {}
    for row in rows:
        openalex_id = _normalize_openalex_work_id(str(row["openalex_id"] or ""))
        paper_id = str(row["id"] or "").strip()
        if not openalex_id or not paper_id:
            continue
        openalex_to_papers.setdefault(openalex_id, []).append(paper_id)

    references_by_work = batch_fetch_referenced_works_for_openalex_ids(
        list(openalex_to_papers.keys()),
        batch_size=batch_size,
        max_workers=max_workers,
    )
    from alma.services.corpus_rehydrate import _write_ledger

    papers_updated = 0
    references_inserted = 0
    terminal_stamped = 0
    # Network fetch already returned above; the write window is local-only —
    # gate it (BEGIN IMMEDIATE + writer gate) instead of a raw commit.
    with write_section(conn, label="openalex backfill_references"):
        for openalex_id, paper_group in openalex_to_papers.items():
            referenced_ids = references_by_work.get(openalex_id)
            if referenced_ids is None:
                continue  # fetch miss — transient, leave eligible for next run
            for paper_id in paper_group:
                references_inserted += _upsert_referenced_works(conn, paper_id, referenced_ids)
                papers_updated += 1
                if not referenced_ids:
                    # OpenAlex has the work but it lists ZERO references — terminal
                    # (42.1). Stamp it so the paper leaves the pool; without this it
                    # matches `pr.paper_id IS NULL` forever and the op never drains.
                    _write_ledger(
                        conn,
                        paper_id=paper_id,
                        source=_REFERENCES_SOURCE,
                        lookup_key=openalex_id,
                        status="terminal_no_match",
                        reason="no_references",
                        fields_filled=[],
                        fields_key=_REFERENCES_FIELDS_KEY,
                        retry_after=None,
                    )
                    terminal_stamped += 1
    return {
        "candidates": len(openalex_to_papers),
        "fetched": len(references_by_work),
        "papers_updated": papers_updated,
        "references_inserted": references_inserted,
        "terminal_no_references": terminal_stamped,
    }


def resolve_openalex_candidates_from_scholar(
    scholar_id: str,
    mailto: str | None = None,
    *,
    intent: ScholarIntent = "auto",
) -> list[dict[str, object]]:
    """Resolve OpenAlex author candidates using Google Scholar metadata (name, affiliation, and one work).

    Returns no candidates, with no contact, unless `scholarly_client` allows
    this ``intent`` (D14). ``manual`` is for a person asking; everything else is
    ``auto``.

    Strategy:
    1. Use `scholarly` to fetch author name, affiliation, and at least one publication title.
    2. Query OpenAlex `works` endpoint with the publication title.
    3. Collect authors from matching works whose names align with the Scholar author's name.
    4. For each candidate OpenAlex author, fetch ORCID and last_known_institution.
    5. Compute a simple confidence score and return candidates.

    Returns a list of candidates sorted by score desc.
    """
    name = None
    affiliation = None
    sample_title = None
    candidates: dict[str, dict[str, object]] = {}

    # Step 1: fetch from Scholar
    _sch = scholarly_client(intent)
    if _sch is None:
        return []
    try:
        a = _sch.search_author_id(scholar_id)
        a = _sch.fill(a)
        name = (a or {}).get("name")
        affiliation = (a or {}).get("affiliation") or (a or {}).get("organization")
        pubs = (a or {}).get("publications") or []
        if isinstance(pubs, list) and pubs:
            # Prefer the most recent filled pub title; otherwise first available title
            try:
                # Sometimes need to fill a publication to get full title; but we avoid network here
                sample_title = (pubs[0] or {}).get("bib", {}).get("title")
            except Exception:
                sample_title = None
    except Exception as e:
        logger.warning(f"Scholar fetch failed for {scholar_id}: {e}")

    # No sample title? Still try author search fallback
    client = get_client()
    if sample_title:
        try:
            params = {
                "search": sample_title,
                "per-page": 25,
                "select": ",".join([
                    "id",
                    "display_name",
                    "authorships",
                    "primary_location",
                    "doi",
                ]),
            }
            r = client.get("/works", params=params, timeout=30)
            r.raise_for_status()
            works = (r.json() or {}).get("results", []) or []
            for w in works:
                w_title = (w or {}).get("display_name") or ""
                # Accept loose match if title contains our sample substring (case-insensitive)
                if sample_title and sample_title.lower() not in (w_title or "").lower():
                    continue
                authorships = (w or {}).get("authorships") or []
                for a in authorships:
                    auth = (a or {}).get("author") or {}
                    aid = (auth.get("id") or "").strip()
                    aname = (auth.get("display_name") or "").strip()
                    if not aid or not aname:
                        continue

                    # FILTER: Only include authors whose name matches the Scholar author
                    # Skip co-authors with unrelated names
                    if not name:
                        continue

                    scholar_last = name.split()[-1].lower() if name else ""
                    candidate_last = aname.split()[-1].lower() if aname else ""

                    # Skip if last names don't match at all
                    if scholar_last and candidate_last and scholar_last != candidate_last:
                        continue

                    # Name alignment scoring (only for candidates that pass the filter)
                    score = 1
                    if name and aname and aname.lower() == name.lower():
                        score += 3  # Exact match
                    elif name and aname and (name.split()[0].lower() in aname.lower()):
                        score += 2  # First name match
                    # Institution overlap heuristic
                    insts = (a.get("institutions") or [])
                    inst_names = [ (i.get("display_name") or "").strip() for i in insts if isinstance(i, dict) ]
                    inst_hit = False
                    if affiliation:
                        for nm in inst_names:
                            if nm and affiliation.lower() in nm.lower():
                                inst_hit = True
                                break
                    if inst_hit:
                        score += 1
                    # Matched work is the one we used
                    matched = {
                        "title": w_title,
                        "id": (w or {}).get("id"),
                        "doi": (w or {}).get("doi"),
                        "url": ((w or {}).get("primary_location") or {}).get("landing_page_url") or ((w or {}).get("id") or ""),
                    }
                    if aid not in candidates:
                        candidates[aid] = {
                            "openalex_id": aid,
                            "display_name": aname,
                            "orcid": None,
                            "institution": inst_names[0] if inst_names else "",
                            "matched_work": matched,
                            "score": score,
                        }
                    else:
                        # Boost score if we see the same author again
                        candidates[aid]["score"] = int(candidates[aid]["score"]) + score
        except Exception as e:
            logger.warning(f"OpenAlex works search failed for '{sample_title}': {e}")

    # Fallback: author search by name only
    if not candidates and name:
        try:
            params = {"search": name, "per-page": 10, "select": "id,display_name,orcid,last_known_institution"}
            r = client.get("/authors", params=params, timeout=20)
            if r.status_code == 200:
                results = (r.json() or {}).get("results", [])
                for rec in results:
                    aid = (rec or {}).get("id")
                    aname = (rec or {}).get("display_name")
                    inst = ((rec or {}).get("last_known_institution") or {}).get("display_name") if isinstance(rec, dict) else None
                    candidates[aid] = {
                        "openalex_id": aid,
                        "display_name": aname,
                        "orcid": (rec or {}).get("orcid"),
                        "institution": inst or "",
                        "matched_work": None,
                        "score": 1,
                    }
        except Exception as e:
            logger.warning(f"OpenAlex author search failed for '{name}': {e}")

    # Enrich the incomplete candidates in ONE pipe-filtered request instead of a
    # singleton GET each (task 61 F6). This is the only genuine per-result
    # enrichment loop in this module, and it is on an interactive path, so the
    # trade is worth making explicitly: under OpenAlex's usage-based pricing a
    # singleton entity GET is FREE and a list/filter call costs 1 credit
    # ($0.0001 — see `_CLASS_COSTS_USD` in `openalex/http.py`). We spend that
    # hundredth of a cent to turn N sequential round trips into one, because the
    # user is waiting. The other singleton lookups in this module stay singleton
    # on purpose: they fetch one author and would gain nothing but cost.
    needs_details = [
        aid for aid, cand in candidates.items()
        if aid and (not cand.get("orcid") or not cand.get("institution"))
    ]
    details_by_id: dict[str, dict[str, object]] = {}
    if needs_details:
        try:
            details_by_id = batch_get_author_details(needs_details)
        except Exception as exc:
            logger.warning("OpenAlex batch author enrichment failed: %s", exc)

    out: list[dict[str, object]] = []
    for aid, cand in candidates.items():
        normalized_aid = _normalize_openalex_author_id(aid)
        details = details_by_id.get(normalized_aid) or {}
        if details:
            cand["orcid"] = cand.get("orcid") or details.get("orcid")
            if not cand.get("institution"):
                cand["institution"] = details.get("institution") or cand.get("institution") or ""
        cand["openalex_url"] = f"https://openalex.org/{normalized_aid}"
        out.append(cand)

    out.sort(key=lambda x: int(x.get("score") or 0), reverse=True)
    # Return only top 3 candidates to avoid overwhelming the user with irrelevant matches
    return out[:3]


# Standard select fields for OpenAlex /works requests.
# Covers all data we extract in _normalize_work().
_WORKS_SELECT_FIELDS = ",".join([
    "id", "doi", "display_name", "publication_year", "publication_date",
    "abstract_inverted_index", "primary_location", "cited_by_count",
    "authorships", "topics", "concepts",
    # Extra enrichment fields for stats & insights
    "type", "language", "open_access", "is_retracted",
    "cited_by_percentile_year", "fwci", "counts_by_year",
    "keywords", "referenced_works", "referenced_works_count", "biblio",
    "sustainable_development_goals",
    "institutions_distinct_count", "countries_distinct_count",
])

# Lean select for candidate SCORING paths (title/identity matching reads only
# title, doi, year, authors, citations). The full 25-field projection pulls
# `abstract_inverted_index` / `referenced_works` / `counts_by_year` for
# nothing on those paths — same credit cost, but ~10× the payload.
_WORKS_SCORING_SELECT = ",".join([
    "id", "doi", "display_name", "publication_year", "publication_date",
    "authorships", "cited_by_count",
])

#: OpenAlex LIST answers (``/works?filter=`` / ``?search=``) carry at most this
#: many authorships per work; a single-work answer carries them all. Verified
#: live 2026-11-07 (ledger 106 step 3): one paper had 2,932 authorships alone
#: and 100 in a list answer. OpenAlex serves no flag or count for this
#: (``is_authors_truncated`` is accepted in ``select`` and never returned).
OPENALEX_LIST_AUTHORSHIP_CAP = 100
#: Set on a listed work whose capped author list could not be completed. The
#: ingest reader turns it into authorships INCOMPLETE (retry), never "complete".
AUTHORSHIPS_CAPPED_KEY = "_alma_authorships_capped"


def complete_capped_authorships(works: list[dict]) -> list[dict]:
    """Return ``works`` with every capped author list completed by a single fetch.

    THE rule for the list-answer cap, applied by every works-list fetcher whose
    works can be stored as papers: a work listed with
    ``OPENALEX_LIST_AUTHORSHIP_CAP`` authorships may have more, so it is fetched
    alone (``/works/{id}``, full projection, 0 credits) and replaced by that
    answer. Without this, a followed author past position 100 never matches the
    work and the stored author list is cut.

    Network only: call it in the fetch phase, before any write unit opens. A
    failed or empty single fetch keeps the listed work and marks it with
    ``AUTHORSHIPS_CAPPED_KEY``; network-off and quota refusals propagate. Order
    and length of ``works`` are kept.
    """
    capped = [
        index
        for index, work in enumerate(works)
        if isinstance(work, dict)
        and len(work.get("authorships") or []) >= OPENALEX_LIST_AUTHORSHIP_CAP
    ]
    if not capped:
        return works
    client = get_client()
    completed = list(works)
    still_capped = 0
    for index in capped:
        listed = works[index]
        work_id = _normalize_openalex_work_id(str(listed.get("id") or ""))
        full: dict | None = None
        if work_id:
            try:
                full = client.get_singleton(work_id, select=_WORKS_SELECT_FIELDS, timeout=30)
            except ExternalAccessError:
                raise
            except Exception as exc:
                logger.warning("OpenAlex author-list completion failed for %s: %s", work_id, exc)
        if isinstance(full, dict) and full.get("authorships"):
            completed[index] = full
        else:
            completed[index] = {**listed, AUTHORSHIPS_CAPPED_KEY: True}
            still_capped += 1
    logger.info(
        "OpenAlex author lists: %d capped in a list answer, %d completed, %d left capped",
        len(capped),
        len(capped) - still_capped,
        still_capped,
    )
    return completed


def fetch_citing_works_for_openalex_id(
    work_id: str,
    *,
    limit: int = 30,
    sort_by_citations: bool = True,
) -> list[dict]:
    """Fetch the works that cite ``work_id`` from OpenAlex.

    Backs the user-facing "derivative works" view: returns up to
    ``limit`` papers whose ``referenced_works`` contains ``work_id``,
    sorted by ``cited_by_count`` descending so high-impact citing
    papers surface first. The result is the raw OpenAlex shape; the
    caller is expected to push it through ``_normalize_work`` (or its
    equivalent) before persisting or returning to the UI.

    Returns ``[]`` on empty input, network errors, or non-200 responses
    so callers can fall back to local data without an exception.
    """
    normalized = _normalize_openalex_work_id(work_id or "")
    if not normalized:
        return []
    bounded = max(1, min(int(limit or 30), 200))
    sort_param = "cited_by_count:desc" if sort_by_citations else "publication_date:desc"
    try:
        client = get_client()
        resp = client.get(
            "/works",
            params={
                "filter": f"cites:{normalized}",
                "per-page": bounded,
                "sort": sort_param,
                "select": _WORKS_SELECT_FIELDS,
            },
            timeout=30,
        )
    except Exception as exc:
        logger.warning("OpenAlex cites:%s fetch failed: %s", normalized, exc)
        return []
    if resp.status_code != 200:
        logger.warning(
            "OpenAlex cites:%s returned %d", normalized, resp.status_code
        )
        return []
    return complete_capped_authorships(list((resp.json() or {}).get("results") or []))


def fetch_referenced_works_for_openalex_id(
    work_id: str,
    *,
    limit: int = 30,
) -> list[dict]:
    """Fetch the works that ``work_id`` references, with full metadata.

    Two-step: pull the seed's ``referenced_works`` list (just W-IDs),
    then batch-fetch each target's metadata via
    ``batch_fetch_works_by_openalex_ids``. Capped at ``limit`` so we
    don't pull a 1000-citation review's full bibliography just to
    populate a sidebar.

    Returns ``[]`` on empty input, network errors, or non-200 responses.
    """
    normalized = _normalize_openalex_work_id(work_id or "")
    if not normalized:
        return []
    refs_by_seed = batch_fetch_referenced_works_for_openalex_ids(
        [normalized], batch_size=1, max_workers=1
    )
    ref_ids = refs_by_seed.get(normalized, [])
    if not ref_ids:
        return []
    bounded = max(1, min(int(limit or 30), 200))
    target_ids = ref_ids[:bounded]
    works_by_id = batch_fetch_works_by_openalex_ids(target_ids)
    # Preserve the OpenAlex-declared reference order so the caller can
    # render the bibliography in publication order.
    return [
        works_by_id[wid]
        for wid in target_ids
        if wid in works_by_id
    ]


def _normalize_work(w: dict) -> dict:
    """Normalize a raw OpenAlex work dict into a standard internal format.

    Extracts title, authors, year, abstract, citations, journal, doi, url,
    topics, institutions, open access info, and more from the raw API
    response.  Used by the enrichment pipeline and candidate resolution.
    """
    title = (w or {}).get("display_name") or ""
    year = (w or {}).get("publication_year")
    pub_date = (w or {}).get("publication_date")
    abstract = _decode_abstract((w or {}).get("abstract_inverted_index"))
    primary_location = (w or {}).get("primary_location") or {}
    url = (
        primary_location.get("landing_page_url")
        or primary_location.get("pdf_url")
        or (w or {}).get("id")
    )
    src = (primary_location.get("source") or {}) if isinstance(primary_location, dict) else {}
    journal = src.get("display_name")
    doi = _normalize_doi((w or {}).get("doi"))
    cites = (w or {}).get("cited_by_count")

    # Authors (flat string for backward compat)
    authorships = (w or {}).get("authorships") or []
    auths = ", ".join(
        (a.get("author") or {}).get("display_name", "") for a in authorships
    )

    # Institutions (from authorships)
    insts = []
    for a in authorships:
        for inst in a.get("institutions") or []:
            inst_id = (inst.get("id") or "").strip()
            inst_name = (inst.get("display_name") or "").strip()
            ccode = (inst.get("country_code") or "").strip().upper()
            if not inst_id and not inst_name and not ccode:
                continue
            insts.append({"id": inst_id, "name": inst_name, "country_code": ccode})

    # Topics (prefer `topics`, fallback to `concepts`)
    topics_list = []
    raw_topics = (w or {}).get("topics") or []
    if isinstance(raw_topics, list) and raw_topics:
        topics_list = [
            {
                "term": (t.get("display_name") or "").strip(),
                "score": t.get("score"),
                "domain": (t.get("domain") or {}).get("display_name") if isinstance(t.get("domain"), dict) else "",
                "field": (t.get("field") or {}).get("display_name") if isinstance(t.get("field"), dict) else "",
                "subfield": (t.get("subfield") or {}).get("display_name") if isinstance(t.get("subfield"), dict) else "",
            }
            for t in raw_topics
            if isinstance(t, dict) and (t.get("display_name") or "").strip()
        ]
    elif isinstance((w or {}).get("concepts"), list):
        raw_concepts = (w or {}).get("concepts") or []
        topics_list = [
            {
                "term": (c.get("display_name") or "").strip(),
                "score": c.get("score"),
            }
            for c in raw_concepts
            if isinstance(c, dict) and (c.get("display_name") or "").strip()
        ]

    # Structured authorships (preserves OpenAlex author IDs, ORCIDs, etc.)
    structured_authorships = []
    for a in authorships:
        author_obj = a.get("author") or {}
        raw_aid = (author_obj.get("id") or "").strip()
        if not raw_aid:
            continue
        structured_authorships.append({
            "openalex_id": _normalize_openalex_author_id(raw_aid),
            "display_name": (author_obj.get("display_name") or "").strip(),
            "orcid": (author_obj.get("orcid") or "").strip(),
            "position": (a.get("author_position") or "").strip(),
            "is_corresponding": bool(a.get("is_corresponding")),
            "institutions": [
                {
                    "id": (si.get("id") or "").strip(),
                    "name": (si.get("display_name") or "").strip(),
                    "ror": (si.get("ror") or "").strip(),
                    "country_code": (si.get("country_code") or "").strip().upper(),
                    "type": (si.get("type") or "").strip(),
                }
                for si in (a.get("institutions") or [])
                if (si.get("id") or si.get("display_name"))
            ],
        })

    # Open access info. Absent stays absent ({}): an unrequested or missing
    # block is "unknown", never "closed" (writers skip an empty dict).
    oa_raw = (w or {}).get("open_access")
    open_access = {
        "is_oa": bool(oa_raw.get("is_oa")),
        "oa_status": (oa_raw.get("oa_status") or "").strip(),
        "oa_url": (oa_raw.get("oa_url") or "").strip(),
    } if isinstance(oa_raw, dict) and "is_oa" in oa_raw else {}

    # Biblio (volume, issue, pages)
    biblio_raw = (w or {}).get("biblio") or {}
    biblio = {
        "volume": (biblio_raw.get("volume") or "").strip(),
        "issue": (biblio_raw.get("issue") or "").strip(),
        "first_page": (biblio_raw.get("first_page") or "").strip(),
        "last_page": (biblio_raw.get("last_page") or "").strip(),
    } if isinstance(biblio_raw, dict) else {}

    # Keywords
    keywords = [
        (kw.get("keyword") or kw.get("display_name") or "").strip()
        for kw in ((w or {}).get("keywords") or [])
        if isinstance(kw, dict) and (kw.get("keyword") or kw.get("display_name") or "").strip()
    ]

    # Citation percentile
    pctile_raw = (w or {}).get("cited_by_percentile_year") or {}
    cited_by_percentile = {
        "min": pctile_raw.get("min"),
        "max": pctile_raw.get("max"),
    } if isinstance(pctile_raw, dict) else {}

    return {
        "title": title,
        "authors": auths,
        "authorships": structured_authorships,
        "abstract": abstract or "",
        "year": year,
        "publication_date": pub_date,
        "num_citations": cites,
        "journal": journal or "",
        "pub_url": url or "",
        "doi": doi or "",
        "topics": topics_list,
        "institutions": insts,
        # Extended fields
        "openalex_id": (w or {}).get("id") or "",
        "type": (w or {}).get("type") or "",
        "language": (w or {}).get("language") or "",
        "open_access": open_access,
        # None = OpenAlex did not say (field not requested or missing); only an
        # explicit value is evidence. Writers must never clear a stored
        # retraction from a missing field.
        "is_retracted": (
            bool((w or {}).get("is_retracted"))
            if (w or {}).get("is_retracted") is not None
            else None
        ),
        "fwci": (w or {}).get("fwci"),
        "cited_by_percentile": cited_by_percentile,
        "counts_by_year": (w or {}).get("counts_by_year") or [],
        "keywords": keywords,
        "referenced_works": (
            [
                _normalize_openalex_work_id(str(ref_id or ""))
                for ref_id in ((w or {}).get("referenced_works") or [])
                if _normalize_openalex_work_id(str(ref_id or ""))
            ]
            if "referenced_works" in (w or {})
            else None
        ),
        "referenced_works_count": (w or {}).get("referenced_works_count") or 0,
        "biblio": biblio,
        "institutions_distinct_count": (w or {}).get("institutions_distinct_count") or 0,
        "countries_distinct_count": (w or {}).get("countries_distinct_count") or 0,
        "sdgs": [
            {
                "display_name": (s.get("display_name") or "").strip(),
                "score": s.get("score"),
            }
            for s in ((w or {}).get("sustainable_development_goals") or [])
            if isinstance(s, dict) and (s.get("display_name") or "").strip()
        ],
    }


def resolve_openalex_candidates_from_metadata(
    author_name: str,
    sample_titles: list[str],
    per_title: int = 5,
    prefetched_title_results: dict[str, list[dict[str, object]]] | None = None,
    prefetched_author_details: dict[str, dict[str, object]] | None = None,
) -> list[dict[str, object]]:
    """Resolve OpenAlex author candidates from local author name + paper titles."""
    name = (author_name or "").strip()
    titles = [t.strip() for t in (sample_titles or []) if (t or "").strip()][:3]
    if not name or not titles:
        return []

    def _title_similarity(a: str, b: str) -> float:
        an = _normalize_text(a)
        bn = _normalize_text(b)
        if not an or not bn:
            return 0.0
        if an == bn:
            return 1.0
        if an in bn or bn in an:
            return 0.9
        return SequenceMatcher(None, an, bn).ratio()

    def _name_match_strength(target_name: str, candidate_name: str) -> float:
        t = _normalize_text(target_name)
        c = _normalize_text(candidate_name)
        if not t or not c:
            return 0.0
        if t == c:
            return 1.0
        t_parts = t.split()
        c_parts = c.split()
        if not t_parts or not c_parts:
            return 0.0
        t_last = t_parts[-1]
        c_last = c_parts[-1]
        if t_last != c_last:
            return 0.0
        t_first = t_parts[0]
        c_first = c_parts[0]
        if t_first == c_first:
            return 0.9
        if t_first[:1] and c_first[:1] and t_first[:1] == c_first[:1]:
            return 0.7
        return 0.55

    candidates: dict[str, dict[str, object]] = {}
    try:
        client = None
        for title in titles:
            works: list[dict[str, object]] = []
            if prefetched_title_results is not None:
                works = prefetched_title_results.get(title) or []
            else:
                if client is None:
                    client = get_client()
                resp = client.get(
                    "/works",
                    params={
                        "search": title,
                        "per-page": max(1, min(int(per_title), 10)),
                        "select": "display_name,cited_by_count,authorships",
                    },
                    timeout=20,
                )
                if resp.status_code != 200:
                    continue
                works = (resp.json() or {}).get("results") or []
            for work in works:
                work_title = (work.get("display_name") or "").strip()
                sim = _title_similarity(title, work_title)
                if sim < 0.55:
                    continue
                title_points = max(1.0, round(sim * 6, 2))
                cites = int(work.get("cited_by_count") or 0)
                cite_points = min(2.0, cites / 400.0)
                for auth in (work.get("authorships") or []):
                    author = (auth or {}).get("author") or {}
                    aid_raw = (author.get("id") or "").strip()
                    aname = (author.get("display_name") or "").strip()
                    aid = _normalize_openalex_author_id(aid_raw)
                    if not aid or not aname:
                        continue
                    name_strength = _name_match_strength(name, aname)
                    if name_strength <= 0:
                        continue
                    score_add = title_points + cite_points + (name_strength * 4.0)
                    bucket = candidates.setdefault(
                        aid,
                        {
                            "openalex_id": aid,
                            "display_name": aname,
                            "score": 0.0,
                            "matches": 0,
                            "matched_titles": [],
                            "orcid": None,
                            "institution": "",
                        },
                    )
                    bucket["score"] = float(bucket["score"]) + score_add
                    bucket["matches"] = int(bucket["matches"]) + 1
                    mt = bucket["matched_titles"]
                    if isinstance(mt, list) and title not in mt:
                        mt.append(title)
    except Exception as e:
        logger.warning("OpenAlex metadata-based candidate resolution failed for '%s': %s", author_name, e)

    if not candidates:
        return []

    # Enrich only top-3 candidates (after scoring) with ORCID/institution
    # details to avoid wasting API calls on low-score matches.
    out = sorted(candidates.values(), key=lambda x: float(x.get("score") or 0.0), reverse=True)[:5]
    # Use batch fetch when we have a live client (normal path), fall back to
    # individual lookups when prefetched results are provided (test/offline).
    detail_ids = [str(c.get("openalex_id") or "") for c in out[:3] if c.get("openalex_id")]
    if detail_ids and prefetched_author_details is not None:
        for cand in out[:3]:
            aid = _normalize_openalex_author_id(str(cand.get("openalex_id") or ""))
            det = prefetched_author_details.get(aid) or {}
            cand["orcid"] = det.get("orcid")
            cand["institution"] = det.get("institution") or ""
    elif detail_ids and prefetched_title_results is None:
        # Normal path: batch-fetch in 1 API call instead of N
        try:
            details_map = batch_get_author_details(detail_ids)
            for cand in out[:3]:
                aid = _normalize_openalex_author_id(str(cand.get("openalex_id") or ""))
                det = details_map.get(aid) or {}
                cand["orcid"] = det.get("orcid")
                cand["institution"] = det.get("institution") or ""
        except Exception:
            # Graceful fallback to individual lookups
            for cand in out[:3]:
                try:
                    det = _get_author_details(str(cand.get("openalex_id") or "")) or {}
                    cand["orcid"] = det.get("orcid")
                    cand["institution"] = det.get("institution") or ""
                except Exception:
                    pass
    else:
        # Prefetched path or no IDs: use per-candidate detail lookup
        for cand in out[:3]:
            try:
                det = _get_author_details(str(cand.get("openalex_id") or "")) or {}
                cand["orcid"] = det.get("orcid")
                cand["institution"] = det.get("institution") or ""
            except Exception:
                pass
    return out
