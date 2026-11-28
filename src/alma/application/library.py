"""Library use-case layer: paper CRUD, collections, tags.

All SQL queries against the v3 papers/collections/tags tables live here.
Routes are thin transport callers to these functions.
"""

import json
import logging
import re
import sqlite3
import uuid

from alma.application import paper_actions
from alma.core import addons
from alma.core.components import resolve_component
from alma.core.paper_groups import (
    absorb_paper_group,
    record_paper_split,
    remove_paper_split,
    resolve_action_paper_id,
    resolve_paper_root_id,
    settle_new_paper_group,
)
from alma.core.paper_tiers import promote_to_full, schedule_hydration_after_promotion
from alma.core.sql_helpers import standalone_paper_sql
from alma.core.time import utcnow
from alma.core.utils import (
    normalize_doi,
    normalize_title_key,
    resolve_existing_paper_id,
    resolve_existing_paper_ids,
)

logger = logging.getLogger(__name__)

TRACKED_STATUS = "tracked"
#: D13 — the capture buffer between `tracked` and `library`. Papers you sent
#: yourself from another device (Slack today, any channel that honours
#: `application/inbox_schema.py`) land here awaiting triage. Full corpus
#: citizens — enriched, embedded, mapped — but scoped OUT of every preference
#: query (all of which key on `library`), so an untriaged capture cannot move
#: Discovery. Owned by `application/paper_actions.py`; see docs/concepts/inbox.md.
INBOX_STATUS = "inbox"
LIBRARY_STATUS = "library"
DISMISSED_STATUS = "dismissed"
REMOVED_STATUS = "removed"

DEFAULT_LIBRARY_RATING = 3
DISLIKE_RATING = 1

# Identifiers that must never be stored as the empty string. The partial
# UNIQUE index on `papers.openalex_id` (WHERE openalex_id IS NOT NULL)
# treats "" as a value and a second blank insert collides. Same hazard
# for `doi` (case-insensitive lookup) and `semantic_scholar_id`.
_BLANKABLE_IDENTIFIERS = (
    "openalex_id",
    "doi",
    "semantic_scholar_id",
    "semantic_scholar_corpus_id",
)


def _action_root(db: sqlite3.Connection, paper_id: str) -> str | None:
    """Canonicalize a user-facing paper id; orphan components are inert."""
    return resolve_action_paper_id(db, paper_id)


def _normalize_paper_identifiers(kwargs: dict) -> None:
    """Coerce blank identifier kwargs to None and bare-form the DOI in place."""
    for key in _BLANKABLE_IDENTIFIERS:
        if key not in kwargs:
            continue
        val = kwargs[key]
        if val is None:
            continue
        stripped = str(val).strip()
        kwargs[key] = stripped or None
    if kwargs.get("doi"):
        kwargs["doi"] = normalize_doi(kwargs["doi"])


def _needs_enrichment(db: sqlite3.Connection, paper_id: str) -> bool:
    """True when a paper has not yet been resolved against OpenAlex.

    A paper needs enrichment when its `openalex_resolution_status` is
    unset or still pending AND it has no `publication_topics` rows —
    the two signals together catch both freshly-imported rows (no
    resolution attempt yet) and partially-enriched rows that lost
    topic/institution data.
    """
    try:
        row = db.execute(
            "SELECT openalex_resolution_status FROM papers WHERE id = ?",
            (paper_id,),
        ).fetchone()
    except sqlite3.OperationalError:
        return False
    if row is None:
        return False
    status = str((row["openalex_resolution_status"] if "openalex_resolution_status" in row.keys() else "") or "").strip().lower()
    if status == "openalex_resolved":
        return False
    try:
        topic_row = db.execute(
            "SELECT 1 FROM publication_topics WHERE paper_id = ? LIMIT 1",
            (paper_id,),
        ).fetchone()
    except sqlite3.OperationalError:
        topic_row = None
    return topic_row is None


def _schedule_paper_enrichment(paper_id: str, *, parent_job_id: str | None = None) -> None:
    """Queue an Activity-backed OpenAlex enrichment job for one paper.

    Dedupes via ``find_active_job`` so re-saving a paper doesn't enqueue
    the same job twice. When the scheduler isn't available (subprocesses
    that don't import ``alma.api.scheduler``) or queueing fails, the save
    stands and the failure is logged at error level. The job opens its own
    DB connection inside the runner to avoid sharing the caller's
    transaction with the scheduler thread.

    ``parent_job_id`` names the job that saved the paper (the online-save
    job, an import), so Activity nests this enrichment under it.
    """
    # Under pytest ``schedule_immediate`` runs the job inline, which would
    # make ``add_to_library`` call the real OpenAlex enrichment network
    # path for every save. Tests that care about enrichment must invoke
    # ``enrich_publication`` explicitly (with mocks) — everyone else gets
    # the fast library mutation without side effects.
    import os
    if os.environ.get("PYTEST_CURRENT_TEST"):
        return
    try:
        from alma.api.deps import open_db_connection
        from alma.api.scheduler import (
            find_active_job,
            schedule_immediate,
            set_job_status,
        )
        from alma.library.enrichment import enrich_publication
    except Exception as exc:
        logger.error("Library enrichment for %s not queued: scheduler unavailable (%s)", paper_id, exc)
        return

    operation_key = f"library.enrich:{paper_id}"
    try:
        if find_active_job(operation_key):
            return
    except Exception as exc:
        logger.error("Library enrichment for %s not queued: active-job check failed (%s)", paper_id, exc)
        return

    job_id = f"library_enrich_{uuid.uuid4().hex[:10]}"
    now = utcnow().isoformat()
    try:
        set_job_status(
            job_id,
            status="queued",
            operation_key=operation_key,
            trigger_source="library.add",
            started_at=now,
            message=f"Enriching paper {paper_id[:8]} via OpenAlex",
            processed=0,
            total=1,
            parent_job_id=parent_job_id,
        )
    except Exception as exc:
        logger.error("Library enrichment for %s not queued: status row failed (%s)", paper_id, exc)
        return

    def _runner():
        conn = None
        try:
            conn = open_db_connection()
            # `enrich_publication` commits its own writes in gated write
            # sections (resolved and not-resolved alike); nothing is left for
            # this runner to commit.
            summary = enrich_publication(paper_id, conn)
            set_job_status(
                job_id,
                status="completed",
                finished_at=utcnow().isoformat(),
                processed=1,
                total=1,
                message=(
                    "Enrichment complete"
                    if summary.get("enriched")
                    else f"Enrichment skipped: {summary.get('reason', 'unknown')}"
                ),
                result=summary,
            )
        except Exception as exc:
            logger.warning("Library enrichment runner failed for %s: %s", paper_id, exc)
            try:
                set_job_status(
                    job_id,
                    status="failed",
                    finished_at=utcnow().isoformat(),
                    message="Library enrichment failed",
                    error=str(exc),
                )
            except Exception as status_exc:
                logger.error("Library enrichment %s: failed status not recorded (%s)", job_id, status_exc)
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    try:
        schedule_immediate(job_id, _runner)
    except Exception as exc:
        logger.error("Library enrichment for %s not queued: schedule_immediate failed (%s)", paper_id, exc)


def _table_exists(db: sqlite3.Connection, table: str) -> bool:
    row = db.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        (table,),
    ).fetchone()
    return row is not None


# ============================================================================
# Paper CRUD
# ============================================================================

def get_paper(db: sqlite3.Connection, paper_id: str) -> dict | None:
    """Get a paper by ID."""
    row = db.execute("SELECT * FROM papers WHERE id = ?", (paper_id,)).fetchone()
    return dict(row) if row else None


def get_paper_by_semantic_scholar_id(db: sqlite3.Connection, semantic_scholar_id: str) -> dict | None:
    """Get a paper by Semantic Scholar paperId."""
    try:
        row = db.execute(
            "SELECT * FROM papers WHERE semantic_scholar_id = ?",
            (semantic_scholar_id,),
        ).fetchone()
    except sqlite3.OperationalError:
        return None
    return dict(row) if row else None


def find_paper_by_title(db: sqlite3.Connection, title: str) -> dict | None:
    """Find a paper by exact title match."""
    row = db.execute("SELECT * FROM papers WHERE title = ?", (title,)).fetchone()
    return dict(row) if row else None


def find_existing_paper_ids(db: sqlite3.Connection, items: list[dict]) -> list[str | None]:
    """Which of these are already a paper here? THE dedup resolver, batched, read-only.

    :func:`upsert_paper` matches in this order, and so does everything that asks
    before saving (Discovery's slate selection, Find & Add): a candidate both
    call "new" can then never be saved onto a paper already chosen.

    Each item is a mapping with any of ``openalex_id``, ``doi``, ``title``,
    ``year``, ``semantic_scholar_id``. Steps, each one query per chunk for the
    whole batch, asked only for the items still unmatched:

    1. the canonical triple (``core.utils.resolve_existing_paper_ids``:
       OpenAlex id, DOI, year + the stored title key);
    2. the Semantic Scholar paperId (index ``idx_papers_semantic_scholar_id``);
    3. for a year-less item only, the exact title (index ``idx_papers_title``;
       importer paths).

    Returns the matched row id per item (not its group root), ``None`` for new.
    The number of queries grows with the kinds of key asked, not with the
    number of items (7e measured 0.14-0.2 s per item when steps 2-3 and the
    title step ran per item at Pi scale).
    """
    from alma.core.utils import _chunks

    clean = []
    for item in items:
        ids = {key: item.get(key) for key in ("openalex_id", "doi", "title", "year", "semantic_scholar_id")}
        _normalize_paper_identifiers(ids)
        clean.append(ids)
    found = resolve_existing_paper_ids(db, clean)

    def _first_by(column_sql: str, wanted: set[str]) -> dict[str, str]:
        """``value -> id`` of the oldest row per value, one query per chunk."""
        by_value: dict[str, str] = {}
        for chunk in _chunks(sorted(wanted)):
            rows = db.execute(
                f"SELECT id, {column_sql} FROM papers WHERE {column_sql} IN "
                f"({','.join('?' * len(chunk))}) ORDER BY rowid",
                chunk,
            ).fetchall()
            for row in rows:
                by_value.setdefault(str(row[1]), str(row[0]))
        return by_value

    # Step 2: Semantic Scholar paperId.
    wanted = {ids["semantic_scholar_id"] for i, ids in enumerate(clean) if found[i] is None and ids["semantic_scholar_id"]}
    if wanted:
        by_s2 = _first_by("semantic_scholar_id", wanted)
        for i, ids in enumerate(clean):
            if found[i] is None and ids["semantic_scholar_id"]:
                found[i] = by_s2.get(str(ids["semantic_scholar_id"]))

    # Step 3: a year-less item's exact title.
    wanted = {ids["title"] for i, ids in enumerate(clean) if found[i] is None and ids["year"] is None and ids["title"]}
    if wanted:
        by_title = _first_by("title", wanted)
        for i, ids in enumerate(clean):
            if found[i] is None and ids["year"] is None and ids["title"]:
                found[i] = by_title.get(str(ids["title"]))
    return found


# Name connectives + particles that are NOT identifying — they recur across
# unrelated author strings ("and", "the", and the nobiliary particles
# "van/von/de/la…"), so counting them as overlap made "John Smith and Mary Jones"
# match "Alice and Bob" on the literal word "and" (44.9). Compared post-
# `normalize_title_key` (lowercased), so entries here are lowercase.
_AUTHOR_STOPWORDS = frozenset(
    {
        "and", "the",
        "van", "von", "der", "den", "de", "del", "della", "di", "da", "das", "dos",
        "la", "le", "el", "les", "du", "ten", "ter", "af", "av",
        "bin", "ibn", "al", "abu",
        "jr", "sr",
    }
)


def _author_tokens(authors: str | None) -> set[str]:
    text = str(authors or "").strip()
    if not text:
        return set()
    return {
        token
        for token in (normalize_title_key(part) for part in re.findall(r"[A-Za-z][A-Za-z'\-]{2,}", text))
        if len(token) >= 3 and token not in _AUTHOR_STOPWORDS
    }


def _authors_overlap(left: str | None, right: str | None) -> bool:
    """Do two author strings plausibly name a shared author?

    Weak single-token matching (44.9) let a shared given name — or the literal
    connective "and" in legacy strings — trigger a false duplicate. Require the
    evidence to be either a surname-like shared token (len >= 4, so an initial
    or a stray particle can't carry it alone) OR at least two shared tokens.
    "E. van Hove" vs "Emily van Hove" matches on `hove`; "John Smith and Mary
    Jones" vs "Alice and Bob" no longer matches on `and`.
    """
    shared = _author_tokens(left) & _author_tokens(right)
    if not shared:
        return False
    surname_like = any(len(token) >= 4 for token in shared)
    return surname_like or len(shared) >= 2


def find_library_duplicate_for_metadata(
    db: sqlite3.Connection,
    *,
    title: str | None,
    authors: str | None = None,
    year: int | None = None,
    doi: str | None = None,
    openalex_id: str | None = None,
    exclude_id: str | None = None,
) -> str | None:
    """Return an existing saved Library row matching paper metadata.

    The canonical identity check delegates to ``resolve_existing_paper_id``.
    A conservative title-only fallback is allowed only when author tokens also
    overlap, which catches staged imports without DOI/OpenAlex metadata while
    avoiding broad title-only merges.
    """
    duplicate_id = resolve_existing_paper_id(
        db,
        openalex_id=openalex_id,
        doi=doi,
        title=title,
        year=year,
        exclude_id=exclude_id,
        status=LIBRARY_STATUS,
    )
    if duplicate_id:
        root_id = resolve_action_paper_id(db, duplicate_id)
        if root_id:
            root = db.execute(
                "SELECT status FROM papers WHERE id = ?", (root_id,)
            ).fetchone()
            if root is not None and str(root["status"] or "") == LIBRARY_STATUS:
                return root_id

    title_key = normalize_title_key(title)
    if not title_key:
        return None

    exclude_clause = "AND id != ?" if exclude_id else ""
    params: list[object] = [LIBRARY_STATUS]
    if exclude_id:
        params.append(exclude_id)
    doi_norm = normalize_doi(doi)
    openalex_norm = str(openalex_id or "").strip()
    rows = db.execute(
        f"""
        SELECT id, title, year, authors, doi, openalex_id
        FROM papers
        WHERE status = ?
          {exclude_clause}
          AND {standalone_paper_sql('papers')}
          AND COALESCE(TRIM(title), '') <> ''
        LIMIT 5000
        """,
        tuple(params),
    ).fetchall()
    for row in rows:
        if normalize_title_key(row["title"]) != title_key:
            continue
        row_year = row["year"]
        if year is not None and row_year is not None and int(year) != int(row_year):
            continue
        row_openalex_id = str(row["openalex_id"] or "").strip()
        if openalex_norm and row_openalex_id and row_openalex_id != openalex_norm:
            continue
        row_doi = normalize_doi(row["doi"])
        if doi_norm and row_doi and row_doi.lower() != doi_norm.lower():
            continue
        if _authors_overlap(authors, row["authors"]):
            return str(row["id"])
    return None


def find_library_duplicate_for_paper(db: sqlite3.Connection, paper_id: str) -> str | None:
    """Return an existing saved Library row that duplicates ``paper_id``."""
    paper = get_paper(db, paper_id)
    if not paper:
        return None
    return find_library_duplicate_for_metadata(
        db,
        title=paper.get("title"),
        authors=paper.get("authors"),
        year=paper.get("year"),
        doi=paper.get("doi"),
        openalex_id=paper.get("openalex_id"),
        exclude_id=paper_id,
    )


def mark_duplicate_paper_ignored(
    db: sqlite3.Connection,
    paper_id: str,
    canonical_id: str,
    *,
    reason: str,
) -> bool:
    """Consolidate a duplicate into the journal-first group root."""
    result = absorb_paper_group(db, paper_id, canonical_id, reason=reason)
    return not result.get("skipped") or result.get("reason") == "already_merged"


def detach_paper_from_parent(db: sqlite3.Connection, paper_id: str) -> dict | None:
    """Promote a merged duplicate / part-of component back to a standalone paper.

    The single canonical "undo the subordination" op. A row is subordinate — and
    therefore hidden by ``standalone_paper_sql`` — when EITHER:
      * ``canonical_paper_id`` points at another row (a dedup / import-duplicate
        twin, surfaced under the parent as a "duplicate"), or
      * ``parent_paper_id`` / ``component_type`` is set (a part-of component:
        figure / SI / dataset / peer-review, surfaced as a "child").

    Clearing all three link columns in one place makes the row a first-class
    paper again (the "Not a duplicate" / "Not a child" user action). Idempotent:
    a row with no links returns ``detached=False``; a missing row returns
    ``None`` so the caller can raise 404.
    """
    row = db.execute(
        "SELECT canonical_paper_id, parent_paper_id, component_type FROM papers WHERE id = ?",
        (paper_id,),
    ).fetchone()
    if row is None:
        return None
    was_duplicate = bool(str(row["canonical_paper_id"] or "").strip())
    was_component = bool(str(row["parent_paper_id"] or "").strip()) or bool(
        str(row["component_type"] or "").strip()
    )
    if not (was_duplicate or was_component):
        return {"detached": False, "was_duplicate": False, "was_component": False}
    root_id = resolve_paper_root_id(db, paper_id, strict=False)
    db.execute(
        """
        UPDATE papers
        SET canonical_paper_id = NULL,
            parent_paper_id = NULL,
            component_type = NULL,
            updated_at = ?
        WHERE id = ?
        """,
        (utcnow().isoformat(), paper_id),
    )
    # The verdict is what makes the split hold: the next repair would find the
    # same DOI, title or suffix and undo it. State stays on the root (P8).
    record_paper_split(db, paper_id, root_id, kind="not_component" if was_component else "not_same")
    return {
        "detached": True,
        "was_duplicate": was_duplicate,
        "was_component": was_component,
        "root_id": root_id,
    }


def join_papers(db: sqlite3.Connection, paper_id: str, other_id: str) -> dict | None:
    """The user says these two are one work. ``None`` when either is missing.

    A verdict against the pair is taken back first. The group owner still picks
    the survivor, so a journal row wins over a preprint whichever was opened.
    """
    first = resolve_paper_root_id(db, paper_id, strict=False)
    second = resolve_paper_root_id(db, other_id, strict=False)
    if not get_paper(db, first) or not get_paper(db, second):
        return None
    if first == second:
        return {"joined": False, "root_id": first}
    remove_paper_split(db, first, second)
    remove_paper_split(db, paper_id, other_id)
    result = absorb_paper_group(db, second, first, reason="user_join")
    return {"joined": not result.get("skipped"), "root_id": str(result.get("root_id") or first)}


def list_paper_splits(db: sqlite3.Connection, paper_id: str) -> list[dict]:
    """Papers the user said are not this one. Pure read."""
    try:
        rows = db.execute(
            """
            SELECT p.id, p.title, p.doi, r.kind, r.created_at
            FROM paper_group_rejections r
            JOIN papers p ON p.id = CASE WHEN r.paper_id_lo = ? THEN r.paper_id_hi ELSE r.paper_id_lo END
            WHERE (r.paper_id_lo = ? OR r.paper_id_hi = ?) AND r.paper_id_lo <> r.paper_id_hi
            ORDER BY r.created_at DESC
            """,
            (paper_id, paper_id, paper_id),
        ).fetchall()
    except sqlite3.OperationalError:
        return []
    return [dict(row) for row in rows]


def resolve_library_save_target(db: sqlite3.Connection, paper_id: str) -> tuple[str, bool]:
    """Return the row that should receive a Library save.

    If ``paper_id`` duplicates an already-saved Library row, the incoming row is
    marked with ``canonical_paper_id`` and the existing Library row is returned.
    The boolean is True when the incoming row was ignored as a duplicate.
    """
    duplicate_id = find_library_duplicate_for_paper(db, paper_id)
    if not duplicate_id:
        return paper_id, False
    result = absorb_paper_group(
        db,
        paper_id,
        duplicate_id,
        reason=f"duplicate_library_save_ignored:{duplicate_id}",
    )
    root_id = str(result.get("root_id") or "").strip()
    if not root_id:
        root_id = resolve_paper_root_id(db, duplicate_id, strict=False)
    return root_id, True


def create_paper(db: sqlite3.Connection, **kwargs) -> str:
    """Insert a new paper. Returns the paper ID.

    Required: title
    Optional: all other paper fields
    """
    _normalize_paper_identifiers(kwargs)
    relation_parent_doi = kwargs.pop("relation_parent_doi", None)
    component_type = kwargs.get("component_type")
    parent_paper_id = kwargs.get("parent_paper_id")
    if not component_type:
        component_type, resolved_parent = resolve_component(
            db,
            doi=kwargs.get("doi"),
            work_type=kwargs.get("work_type"),
            relation_parent_doi=relation_parent_doi,
            title=kwargs.get("title"),
        )
        if component_type:
            kwargs["component_type"] = component_type
            kwargs["parent_paper_id"] = parent_paper_id or resolved_parent
            parent_paper_id = kwargs["parent_paper_id"]
    paper_id = kwargs.pop("id", None) or str(uuid.uuid4())
    kwargs.setdefault("status", TRACKED_STATUS)
    kwargs.setdefault("created_at", utcnow().isoformat())
    kwargs.setdefault("updated_at", utcnow().isoformat())

    # Serialize JSON fields
    for json_field in ("keywords", "sdgs", "counts_by_year"):
        val = kwargs.get(json_field)
        if val is not None and not isinstance(val, str):
            kwargs[json_field] = json.dumps(val)

    columns = ["id"] + list(kwargs.keys())
    placeholders = ", ".join(["?"] * len(columns))
    col_str = ", ".join(columns)
    values = [paper_id] + list(kwargs.values())

    db.execute(f"INSERT INTO papers ({col_str}) VALUES ({placeholders})", values)
    from alma.core.paper_updates import refresh_title_keys

    refresh_title_keys(db, [paper_id])  # the dedup title key, owner core.paper_updates
    settle_new_paper_group(
        db,
        paper_id,
        component_type=component_type,
        parent_paper_id=str(parent_paper_id) if parent_paper_id else None,
        doi=kwargs.get("doi"),
        reason="paper_create_component",
        is_new=True,
    )
    return paper_id


def _schedule_pending_hydration(
    db: sqlite3.Connection, paper_id: str, *, auto_schedule: bool = True
) -> None:
    """Enqueue a paper for cross-source metadata hydration.

    Cheap, no HTTP — writes a `pending` ledger row that the rehydration
    runner picks up on its next sweep. Wired into every canonical paper
    insert/upsert so the rehydration job never goes "stale": an added
    paper missing an abstract enters the candidate pool immediately.

    ``auto_schedule=False`` writes the ledger row WITHOUT spawning/checking a
    background sweep — for bulk callers (e.g. a discovery lens refresh staging
    110 papers) that fire ONE sweep after their loop instead of paying an
    ``operation_status`` scan per paper (the N+1 the feed path also avoids).
    """
    try:
        from alma.services.corpus_rehydrate import enqueue_pending_hydration

        enqueue_pending_hydration(db, paper_id, auto_schedule=auto_schedule)
    except Exception as exc:
        logger.debug("enqueue_pending_hydration skipped for %s: %s", paper_id, exc)


def upsert_paper(db: sqlite3.Connection, *, auto_schedule_hydration: bool = True, **kwargs) -> str:
    """Insert or update a paper. Deduplicates via the canonical triple
    (openalex_id → doi → year+normalized_title) plus a semantic_scholar_id
    side-channel and a year-less title fallback.

    Returns the paper ID (existing or new).
    """
    _normalize_paper_identifiers(kwargs)
    relation_parent_doi = kwargs.pop("relation_parent_doi", None)
    component_type = kwargs.get("component_type")
    parent_paper_id = kwargs.get("parent_paper_id")
    if not component_type:
        component_type, resolved_parent = resolve_component(
            db,
            doi=kwargs.get("doi"),
            work_type=kwargs.get("work_type"),
            relation_parent_doi=relation_parent_doi,
            title=kwargs.get("title"),
        )
        if component_type:
            kwargs["component_type"] = component_type
            kwargs["parent_paper_id"] = parent_paper_id or resolved_parent
            parent_paper_id = kwargs["parent_paper_id"]

    # One identity question, shared with every caller that asks before saving
    # (find_existing_paper_ids: canonical triple, then S2 paperId, then the
    # exact title for a year-less item).
    paper_id = find_existing_paper_ids(db, [kwargs])[0]
    existing = get_paper(db, paper_id) if paper_id else None

    if existing:
        paper_id = existing["id"]
        # Update non-null fields (don't overwrite existing data with None)
        updates = {}
        for key, val in kwargs.items():
            if val is not None and key not in ("id", "created_at"):
                # External upserts must not undo explicit membership decisions.
                if key == "status" and str(existing.get("status") or "").strip().lower() in {
                    LIBRARY_STATUS,
                    DISMISSED_STATUS,
                    REMOVED_STATUS,
                }:
                    continue
                # Serialize JSON fields
                if key in ("keywords", "sdgs", "counts_by_year") and not isinstance(val, str):
                    val = json.dumps(val)
                updates[key] = val

        if updates:
            if _should_invalidate_embedding(existing, updates):
                _invalidate_embedding_artifacts(db, paper_id)
            updates["updated_at"] = utcnow().isoformat()
            set_clause = ", ".join(f"{k} = ?" for k in updates.keys())
            db.execute(
                f"UPDATE papers SET {set_clause} WHERE id = ?",
                list(updates.values()) + [paper_id],
            )
        root_id = settle_new_paper_group(
            db,
            paper_id,
            component_type=component_type,
            parent_paper_id=str(parent_paper_id) if parent_paper_id else None,
            doi=kwargs.get("doi"),
            reason="paper_upsert_component",
        )
        if component_type:
            return root_id
        _schedule_pending_hydration(
            db, root_id, auto_schedule=auto_schedule_hydration
        )
        return root_id
    else:
        new_id = create_paper(db, **kwargs)
        if not component_type:
            new_id = resolve_paper_root_id(db, new_id, strict=False)
            _schedule_pending_hydration(
                db, new_id, auto_schedule=auto_schedule_hydration
            )
        return new_id


def update_paper(db: sqlite3.Connection, paper_id: str, **kwargs) -> bool:
    """Update specific fields of a paper. Returns True if found."""
    if not kwargs:
        return False

    paper_id = _action_root(db, paper_id) or ""
    if not paper_id:
        return False

    existing = get_paper(db, paper_id)
    if existing is None:
        return False

    # Serialize JSON fields
    for json_field in ("keywords", "sdgs", "counts_by_year"):
        val = kwargs.get(json_field)
        if val is not None and not isinstance(val, str):
            kwargs[json_field] = json.dumps(val)

    if _should_invalidate_embedding(existing, kwargs):
        _invalidate_embedding_artifacts(db, paper_id)

    kwargs["updated_at"] = utcnow().isoformat()
    set_clause = ", ".join(f"{k} = ?" for k in kwargs.keys())
    cursor = db.execute(
        f"UPDATE papers SET {set_clause} WHERE id = ?",
        list(kwargs.values()) + [paper_id],
    )
    if cursor.rowcount > 0 and any(
        key in kwargs
        for key in (
            "title",
            "abstract",
            "doi",
            "openalex_id",
            "semantic_scholar_id",
            "url",
            "journal",
            "publication_date",
            "year",
        )
    ):
        _schedule_pending_hydration(db, paper_id)
    return cursor.rowcount > 0


def _newest_first_preview(
    db: sqlite3.Connection,
    *,
    predicate: str,
    limit: int,
) -> dict:
    """Total + newest-added page of standalone papers matching ``predicate``.

    ``predicate`` is a parameterless SQL fragment over the ``p`` alias — the
    single shared shape behind every Home preview list, so the "what counts as
    newest" rule (added → created → publication date) is written once. The
    model has no per-state timestamp, making added/created time the only
    honest stable ordering signal.
    """
    where = f"{predicate} AND {standalone_paper_sql('p')}"
    total_row = db.execute(
        f"SELECT COUNT(*) AS c FROM papers p WHERE {where}"
    ).fetchone()
    rows = db.execute(
        f"""
        SELECT p.id, p.title, p.authors, p.year, p.journal, p.abstract, p.tldr,
               p.url, p.doi, p.status,
               COALESCE(p.added_at, p.created_at) AS added_at
        FROM papers p
        WHERE {where}
        ORDER BY COALESCE(p.added_at, p.created_at, p.publication_date, '') DESC
        LIMIT ?
        """,
        (max(1, min(int(limit), 50)),),
    ).fetchall()
    return {
        "total": int((total_row["c"] if total_row else 0) or 0),
        "items": [dict(row) for row in rows],
    }


def inbox_preview(db: sqlite3.Connection, *, limit: int = 10) -> dict:
    """Compact projection of the Inbox bucket (``status='inbox'``) for Home.

    The Inbox is a BUFFER, not a shelf: these are papers you sent yourself and
    have not triaged. Newest first, because a capture you made this morning is
    the one you are most likely to act on.

    Home renders this section only when the total is non-zero, so an empty Inbox
    disappears rather than nagging — a capture queue is a notification, not a
    chore list (I-22, "saved means saved").

    Items carry their capture provenance (`capture_channel`, `captured_at`), so
    a triage card can say where it came from — "I flicked this from Slack on the
    train" is most of the context you need to decide.

    **Ordered by CAPTURE time**, which is why this does not reuse
    `_newest_first_preview`. That helper orders by `added_at`, meaning *when the
    paper entered the corpus* — and a paper your Feed collected two years ago,
    which you re-sent yourself this morning, would sort to the bottom of the
    very queue it just joined. Every other preview genuinely wants added-order;
    the Inbox wants the order you acted in. Real difference, not duplication.

    A paper with no ledger row (promoted by some path other than a capture, or
    predating the ledger) keeps `None` on both fields and falls back to
    added-order — never a fabricated channel or timestamp.
    """
    from alma.api.helpers import table_exists

    has_ledger = table_exists(db, "inbox_messages")
    where = f"p.status = '{INBOX_STATUS}' AND {standalone_paper_sql('p')}"

    total_row = db.execute(
        f"SELECT COUNT(*) AS c FROM papers p WHERE {where}"
    ).fetchone()

    # Newest message per paper: re-sending a link you already sent is the same
    # capture, not two.
    capture_join = (
        """
        LEFT JOIN (
            SELECT paper_id,
                   MAX(received_at) AS received_at,
                   channel
            FROM inbox_messages
            WHERE paper_id IS NOT NULL
            GROUP BY paper_id
        ) cap ON cap.paper_id = p.id
        """
        if has_ledger
        else ""
    )
    capture_select = (
        "cap.channel AS capture_channel, cap.received_at AS captured_at"
        if has_ledger
        else "NULL AS capture_channel, NULL AS captured_at"
    )
    capture_order = "cap.received_at, " if has_ledger else ""

    rows = db.execute(
        f"""
        SELECT p.id, p.title, p.authors, p.year, p.journal, p.abstract, p.tldr,
               p.url, p.doi, p.status, p.rating, p.reading_status,
               COALESCE(p.added_at, p.created_at) AS added_at,
               {capture_select}
        FROM papers p
        {capture_join}
        WHERE {where}
        ORDER BY COALESCE(
            {capture_order}p.added_at, p.created_at, p.publication_date, ''
        ) DESC
        LIMIT ?
        """,
        (max(1, min(int(limit), 50)),),
    ).fetchall()

    return {
        "total": int((total_row["c"] if total_row else 0) or 0),
        "items": [dict(row) for row in rows],
    }


def reading_preview(db: sqlite3.Connection, *, limit: int = 3) -> dict:
    """Compact owner-consistent projection of the active Reading List.

    Reading state is orthogonal to Library membership (D2), so this deliberately
    does not require ``status='library'``. Ordering matches
    ``GET /library/reading-queue``.
    """
    return _newest_first_preview(
        db,
        predicate="p.reading_status = 'reading'",
        limit=limit,
    )


def _should_invalidate_embedding(existing: dict, updates: dict) -> bool:
    text_fields = ("title", "abstract")
    for field in text_fields:
        if field not in updates:
            continue
        old_val = str(existing.get(field) or "").strip()
        new_val = str(updates.get(field) or "").strip()
        if old_val != new_val:
            return True
    return False


def _invalidate_embedding_artifacts(db: sqlite3.Connection, paper_id: str) -> None:
    """Clear embedding-derived artifacts when source text changes."""
    try:
        db.execute("DELETE FROM publication_embeddings WHERE paper_id = ?", (paper_id,))
    except sqlite3.OperationalError:
        pass


def add_to_library(
    db: sqlite3.Connection,
    paper_id: str,
    rating: int = DEFAULT_LIBRARY_RATING,
    notes: str | None = None,
    added_from: str = "manual",
    default_reading_status: str | None = None,
    override_added_from: bool = False,
    parent_job_id: str | None = None,
) -> bool:
    """Move a paper to library status.

    ``parent_job_id`` is the background job doing this save, if any; the
    enrichment job this save schedules names it as its parent in Activity.

    ``added_from`` is preserved when the row already has a non-empty value, so
    callers don't accidentally clobber earlier provenance (e.g. a feed-tracked
    paper saved via a UI button should stay `feed`). Set ``override_added_from``
    when the current call represents a stronger user signal and should win —
    the canonical case is a BibTeX/Zotero import promoting a row that was
    previously auto-tracked from feed or discovery.

    ``added_at`` means when the paper was saved. The transition into the Library
    stamps this moment, replacing any ingest date Feed or an upsert left on the
    row; a paper already saved keeps its date, so a re-save, a Like or an import
    of a saved paper does not move it. Removing and saving again is a new save.
    """
    paper_id = _action_root(db, paper_id) or ""
    if not paper_id:
        return False
    now = utcnow().isoformat()
    added_from_clause = (
        "added_from = ?"
        if override_added_from
        else "added_from = CASE WHEN COALESCE(TRIM(added_from), '') = '' THEN ? ELSE added_from END"
    )
    updates = [
        f"status = '{LIBRARY_STATUS}'",
        "rating = CASE WHEN COALESCE(rating, 0) > ? THEN rating ELSE ? END",
        "notes = COALESCE(?, notes)",
        f"added_at = CASE WHEN status = '{LIBRARY_STATUS}' "
        "AND COALESCE(TRIM(added_at), '') <> '' THEN added_at ELSE ? END",
        added_from_clause,
        "updated_at = ?",
    ]
    params = [rating, rating, notes, now, added_from, now]
    # Save is a FULL event (ledger 106 step 1b): a LIGHT paper rejoins upkeep.
    # Before the status write (the Library trigger would otherwise flip the
    # tier silently, with no re-queue); the sweep is asked after every write.
    promoted = promote_to_full(db, [paper_id], reason="save", auto_schedule=False)
    cursor = db.execute(
        f"UPDATE papers SET {', '.join(updates)} WHERE id = ?",
        (*params, paper_id),
    )
    # A capture "to the reading list" (extension, Find & Add) also puts the
    # paper on the list — but never overrides a reading state it already has
    # (a `done` paper re-saved stays `done`). The write goes through the one
    # reading-state writer, which validates the value.
    if cursor.rowcount > 0 and default_reading_status is not None:
        current = db.execute(
            "SELECT reading_status FROM papers WHERE id = ?", (paper_id,)
        ).fetchone()
        if not str((current["reading_status"] if current else "") or "").strip():
            paper_actions.set_reading_status(db, paper_id, default_reading_status)
    # After every write above, so the after-commit sweep (like the enrichment
    # one below) never splits this function's writes on an ungated caller.
    if promoted:
        schedule_hydration_after_promotion(db, reason="save")
    if cursor.rowcount > 0 and _needs_enrichment(db, paper_id):
        from alma.core.db_write import run_after_gate_release

        # Both cases the hand-rolled branch used to cover are now the
        # primitive's job: inside a `run_write_unit` the scheduling defers past
        # the commit (scheduling through the scheduler's OWN connection while
        # we hold the writer lock is a same-thread self-deadlock — SQLite write
        # discipline rule #3); on a legacy non-unit caller (feed accept /
        # discovery lens save / importer) it commits `db` first, keeping the
        # commit-then-schedule contract so the enrichment job's independent
        # connection sees the latest row.
        run_after_gate_release(
            lambda pid=paper_id: _schedule_paper_enrichment(pid, parent_job_id=parent_job_id),
            conn=db,
            label="add_to_library",
        )
    return cursor.rowcount > 0


def dismiss_paper(db: sqlite3.Connection, paper_id: str) -> bool:
    """Globally hide a paper without changing the user's rating.

    Dismissal is visibility, not valence (D6 amended 2026-07-26). A prior
    explicit like/dislike remains an honest preference signal; an unrated
    paper stays unrated.
    """
    paper_id = _action_root(db, paper_id) or ""
    if not paper_id:
        return False
    now = utcnow().isoformat()
    cursor = db.execute(
        "UPDATE papers SET status = ?, updated_at = ? WHERE id = ?",
        (DISMISSED_STATUS, now, paper_id),
    )
    if cursor.rowcount > 0:
        # Cascade GC: this paper was the only "live" reason some of
        # its co-authors stayed `status='active'`. The cascade soft-
        # removes any author who has no other live attachment and
        # isn't followed. Audited via operation_logs.
        from alma.application.author_lifecycle import cascade_gc_for_paper

        cascade_gc_for_paper(db, paper_id, reason=f"paper {paper_id} dismissed")
    return cursor.rowcount > 0


def rate_paper(db: sqlite3.Connection, paper_id: str, rating: int) -> bool:
    """Set the rating an opinion names and leave membership untouched (D6)."""
    paper_id = _action_root(db, paper_id) or ""
    if not paper_id:
        return False
    now = utcnow().isoformat()
    cursor = db.execute(
        """
        UPDATE papers
        SET rating = ?,
            updated_at = ?
        WHERE id = ?
        """,
        (rating, now, paper_id),
    )
    return cursor.rowcount > 0


def soft_remove_from_library(db: sqlite3.Connection, paper_id: str) -> bool:
    """Remove from Library without deleting provenance."""
    paper_id = _action_root(db, paper_id) or ""
    if not paper_id:
        return False
    now = utcnow().isoformat()
    previous = paper_actions.state_before_action(db, paper_id)
    cursor = db.execute(
        """
        UPDATE papers
        SET status = ?,
            rating = ?,
            updated_at = ?
        WHERE id = ?
        """,
        (REMOVED_STATUS, DISLIKE_RATING, now, paper_id),
    )
    if cursor.rowcount:
        record_paper_feedback(
            db,
            paper_id,
            action="remove",
            rating=DISLIKE_RATING,
            source_surface="library",
            previous=previous,
        )
        # Same cascade logic as `dismiss_paper`: any co-author whose
        # only live attachment was this paper is now orphan and
        # gets soft-removed. Soft, audited, reversible.
        from alma.application.author_lifecycle import cascade_gc_for_paper

        cascade_gc_for_paper(db, paper_id, reason=f"paper {paper_id} removed from library")
    return cursor.rowcount > 0


def rating_signal_value(rating: int | None) -> int:
    """Map star rating to ranking signal."""
    value = int(rating or 0)
    if value >= 5:
        return 2
    if value >= 4:
        return 1
    if value in {1, 2}:
        return -1
    return 0


def undo_fields(previous: dict | None) -> dict[str, int | str | None]:
    """What an action's event records so that undoing it gives the old state back.

    A row with no date is stored as ``""``, because an event from before this
    field has no ``previous_added_at`` at all and must leave the date alone.
    """
    if previous is None:
        return {}
    return {
        "previous_rating": previous["rating"],
        "previous_added_at": previous["added_at"] or "",
        "previous_status": previous["status"],
    }


def record_paper_feedback(
    db: sqlite3.Connection,
    paper_id: str,
    *,
    action: str,
    rating: int | None = None,
    source_surface: str,
    recommendation_id: str | None = None,
    discovery_provenance: dict[str, str | int] | None = None,
    previous: dict | None = None,
) -> str | None:
    """Record a paper feedback event through the one feedback engine.

    Thin adapter over ``services.feedback_substrate.record_feedback`` — the single
    event-recording engine, shared with Feed — so every surface
    (Library / Discovery / onboarding / publications / Feed) writes the same
    ``paper_action`` event shape with consistent context enrichment.

    Keyed on ``paper_id`` (not a recommendation id), so the engine's
    recommendation-resolution and lens-signal paths early-return: surfaces that
    own those (Discovery's ``mark_recommendation_action``) keep recording them
    explicitly, so there is no double rec-update / double lens-signal. The
    engine does NOT commit — the caller owns the transaction (every caller runs
    inside a ``run_write_unit``). Returns the event id, or None when nothing
    was recorded.

    An action passes ``previous``, the state it replaced
    (``paper_actions.state_before_action``), so that ``undo_paper_feedback`` can
    restore it.
    """
    paper_id = _action_root(db, paper_id) or ""
    if not paper_id or not _table_exists(db, "feedback_events"):
        return None
    # Lazy import: a module-level ``application → services`` import would be a
    # cycle. Feed records through the same engine the same way.
    from alma.services.feedback_substrate import record_feedback

    return record_feedback(
        db,
        event_type="paper_action",
        entity_type="publication",
        entity_id=paper_id,
        value={
            "action": action,
            "rating": rating,
            "signal_value": rating_signal_value(rating),
            **undo_fields(previous),
        },
        context={
            "surface": source_surface,
            "paper_id": paper_id,
            "acted_at": utcnow().isoformat(),
            **({"recommendation_id": recommendation_id} if recommendation_id else {}),
            **(discovery_provenance or {}),
        },
    )


def sync_surface_resolution(
    db: sqlite3.Connection,
    paper_id: str,
    *,
    action: str,
    source_surface: str,
) -> None:
    """Reconcile membership/visibility across surfaces after a paper action.

    Preference actions never resolve a recommendation: Like/Love/Dislike must
    keep its card visible (D6). A surface-owned Dismiss is also local — Feed
    settles its own rows and Discovery settles one lens row. Only a generic
    corpus Dismiss is the global hide represented by ``papers.status``.
    """
    paper_id = _action_root(db, paper_id) or ""
    if not paper_id:
        return

    now = utcnow().isoformat()
    scoped_dismiss = action == "dismiss" and source_surface in {"feed", "discovery"}
    recommendation_action = None if scoped_dismiss else {
        "add": "save",
        "save": "save",
        "dismiss": "dismiss",
    }.get(action)
    feed_status = None if scoped_dismiss else {
        "add": "add",
        "save": "add",
        "like": "like",
        "love": "love",
        "dismiss": "dismissed",
        "dislike": "dislike",
    }.get(action)

    # A Save, Like or Love replaces a Dislike, so a row still showing that
    # Dislike takes the new state like an unresolved row does. Without this the
    # Feed button stays lit, and a stored `user_action='dislike'` keeps counting
    # in `_add_recommendation_signals` after the verdict has ended.
    replaces_dislike = action in {"add", "save", "like", "love"}
    if feed_status and _table_exists(db, "feed_items"):
        db.execute(
            f"""
            UPDATE feed_items
            SET status = ?
            WHERE paper_id = ?
              AND COALESCE(status, 'new') IN ('new'{", 'dislike'" if replaces_dislike else ""})
            """,
            (feed_status, paper_id),
        )

    if recommendation_action and _table_exists(db, "recommendations"):
        rec_rows = db.execute(
            """
            SELECT id, lens_id
            FROM recommendations
            WHERE paper_id = ?
              AND (user_action IS NULL OR TRIM(user_action) = '')
            """,
            (paper_id,),
        ).fetchall()
        if rec_rows:
            db.execute(
                """
                UPDATE recommendations
                SET user_action = ?, action_at = ?
                WHERE paper_id = ?
                  AND (user_action IS NULL OR TRIM(user_action) = '')
                """,
                (recommendation_action, now, paper_id),
            )
    if replaces_dislike and _table_exists(db, "recommendations"):
        # A Like leaves the card unresolved, a Save stamps it.
        db.execute(
            "UPDATE recommendations SET user_action = ?, action_at = ? "
            "WHERE paper_id = ? AND user_action = 'dislike'",
            (recommendation_action, now if recommendation_action else None, paper_id),
        )


# Which feedback actions belong to which toggle dimension. Used so an undo
# deletes only the signal events for the aspect being toggled off.
_SAVE_ACTIONS = ("add", "save")
_LEAVE_ACTIONS = ("remove", "dismiss")
_MEMBERSHIP_ACTIONS = (*_SAVE_ACTIONS, *_LEAVE_ACTIONS)
_RATING_ACTIONS = ("like", "love", "dislike", "rate")
_RATING_VERDICTS = ("like", "love", "dislike")
UNDO_ASPECTS = ("membership", "rating", "reading", "all", "last", "inbox")


def _delete_feedback_actions(
    db: sqlite3.Connection, paper_id: str, actions: tuple[str, ...]
) -> None:
    """Delete the paper's feedback events whose recorded action is in *actions*."""
    if not _table_exists(db, "feedback_events"):
        return
    placeholders = ", ".join("?" for _ in actions)
    db.execute(
        f"""
        DELETE FROM feedback_events
        WHERE entity_type IN ('publication', 'paper') AND entity_id = ?
          AND lower(COALESCE(json_extract(value, '$.action'), '')) IN ({placeholders})
        """,
        (paper_id, *actions),
    )


def _rating_before_save(db: sqlite3.Connection, paper_id: str) -> int | None:
    """The rating a Save replaced, or None when there is nothing of Save's to undo.

    Read from the feedback events, so call it before they are deleted. A
    Remove or Dismiss event ends a save cycle, so only the events after the last
    one count: an older cycle neither chooses the value nor blocks it. The first
    Save of the current cycle holds the rating from before it; a repeated Save
    would only report 3. None in three cases: this cycle has no Save; that Save
    is older than ``previous_rating``, so the old rating is lost; or the rating
    no longer is the one Save left, because the user rated the paper since.
    """
    if not _table_exists(db, "feedback_events"):
        return None
    actions = (*_MEMBERSHIP_ACTIONS, *_RATING_ACTIONS)
    placeholders = ", ".join("?" for _ in actions)
    events = db.execute(
        f"""
        SELECT lower(json_extract(value, '$.action')) AS action,
               json_extract(value, '$.rating') AS rating,
               json_extract(value, '$.previous_rating') AS previous_rating
        FROM feedback_events
        WHERE entity_type IN ('publication', 'paper') AND entity_id = ?
          AND lower(COALESCE(json_extract(value, '$.action'), '')) IN ({placeholders})
        ORDER BY rowid
        """,
        (paper_id, *actions),
    ).fetchall()
    cycle_start = max(
        (i + 1 for i, event in enumerate(events) if event["action"] in _LEAVE_ACTIONS),
        default=0,
    )
    events = events[cycle_start:]
    saves = [i for i, event in enumerate(events) if event["action"] in _SAVE_ACTIONS]
    if not saves or events[saves[0]]["previous_rating"] is None:
        return None
    if any(event["action"] in _RATING_ACTIONS for event in events[saves[0]:]):
        return None
    row = db.execute("SELECT rating FROM papers WHERE id = ?", (paper_id,)).fetchone()
    if row is None or row["rating"] != events[saves[-1]]["rating"]:
        return None
    return int(events[saves[0]]["previous_rating"])


def _added_at_before_save(db: sqlite3.Connection, paper_id: str) -> str | None:
    """The date the current save cycle's first Save replaced, or None if unknown.

    Same cycle rule as ``_rating_before_save``: a Remove or Dismiss ends a cycle,
    and the first Save after it holds the date from before saving. ``""`` means
    the row had no date. Read before the events are deleted.
    """
    if not _table_exists(db, "feedback_events"):
        return None
    actions = (*_SAVE_ACTIONS, *_LEAVE_ACTIONS)
    placeholders = ", ".join("?" for _ in actions)
    events = db.execute(
        f"""
        SELECT lower(json_extract(value, '$.action')) AS action,
               json_extract(value, '$.previous_added_at') AS previous_added_at
        FROM feedback_events
        WHERE entity_type IN ('publication', 'paper') AND entity_id = ?
          AND lower(COALESCE(json_extract(value, '$.action'), '')) IN ({placeholders})
        ORDER BY rowid
        """,
        (paper_id, *actions),
    ).fetchall()
    cycle_start = max(
        (i + 1 for i, event in enumerate(events) if event["action"] in _LEAVE_ACTIONS),
        default=0,
    )
    cycle = events[cycle_start:]
    return cycle[0]["previous_added_at"] if cycle else None


def _withdraw_surface_verdicts(db: sqlite3.Connection, paper_id: str) -> None:
    """Take a withdrawn Like/Love/Dislike off the rows that show it.

    Feed lights its buttons from `feed_items.status`, Discovery from
    `recommendations.user_action`, so clearing `papers.rating` alone leaves the
    button lit after a reload. A row settles to what is still true: saved when
    the paper stayed in the Library, otherwise back to untriaged, the same
    honest default `undo_feed_dismiss` uses.
    """
    status_row = db.execute("SELECT status FROM papers WHERE id = ?", (paper_id,)).fetchone()
    in_library = bool(status_row) and status_row["status"] == LIBRARY_STATUS
    placeholders = ",".join("?" for _ in _RATING_VERDICTS)
    if _table_exists(db, "feed_items"):
        db.execute(
            f"UPDATE feed_items SET status = ? WHERE paper_id = ? AND status IN ({placeholders})",
            ("add" if in_library else "new", paper_id, *_RATING_VERDICTS),
        )
    if _table_exists(db, "recommendations"):
        db.execute(
            "UPDATE recommendations SET user_action = ?, action_at = CASE WHEN ? THEN action_at END "
            f"WHERE paper_id = ? AND user_action IN ({placeholders})",
            ("save" if in_library else None, in_library, paper_id, *_RATING_VERDICTS),
        )


def clear_library_ratings(db: sqlite3.Connection, paper_ids: list[str]) -> int:
    """Set saved papers to no rating and take the verdict off their surface rows.

    The papers stay saved. Papers outside the Library are left alone. Returns the
    number cleared. Caller owns the transaction.
    """
    cleared = 0
    for paper_id in paper_ids:
        cursor = db.execute(
            "UPDATE papers SET rating = 0, updated_at = ? WHERE id = ? AND status = ?",
            (utcnow().isoformat(), paper_id, LIBRARY_STATUS),
        )
        if cursor.rowcount:
            _withdraw_surface_verdicts(db, paper_id)
            cleared += 1
    return cleared


def _undo_last_action(db: sqlite3.Connection, paper_id: str) -> None:
    """Reverse the paper's newest Save, verdict or Remove: the toast's Undo.

    The toggle aspects each clear one thing, which is not "take that back": a
    Like on a tracked paper also saved it, and an Inbox paper must return to the
    Inbox. The event records the state it replaced, so this restores exactly
    that, deletes the event and settles the surfaces to the restored state.
    """
    actions = (*_MEMBERSHIP_ACTIONS, *_RATING_ACTIONS)
    placeholders = ", ".join("?" for _ in actions)
    event = db.execute(
        f"""
        SELECT id, lower(json_extract(value, '$.action')) AS action,
               json_extract(value, '$.previous_rating') AS previous_rating,
               json_extract(value, '$.previous_added_at') AS previous_added_at,
               json_extract(value, '$.previous_status') AS previous_status
        FROM feedback_events
        WHERE entity_type IN ('publication', 'paper') AND entity_id = ?
          AND lower(COALESCE(json_extract(value, '$.action'), '')) IN ({placeholders})
        ORDER BY created_at DESC, rowid DESC
        LIMIT 1
        """,
        (paper_id, *actions),
    ).fetchone()
    if event is None or event["previous_status"] is None:
        raise ValueError("This paper has no action that can be undone")

    from alma.services.feedback_substrate import reinstate_dislikes_ended_by_save

    if event["action"] in _SAVE_ACTIONS:
        reinstate_dislikes_ended_by_save(db, paper_id)
    status = str(event["previous_status"])
    rating = int(event["previous_rating"] or 0)
    db.execute(
        "UPDATE papers SET status = ?, rating = ?, added_at = NULLIF(?, ''), updated_at = ? WHERE id = ?",
        (status, rating, event["previous_added_at"], utcnow().isoformat(), paper_id),
    )
    db.execute("DELETE FROM feedback_events WHERE id = ?", (event["id"],))

    _withdraw_surface_verdicts(db, paper_id)
    in_library = status == LIBRARY_STATUS
    if _table_exists(db, "feed_items"):
        resting = {5: "love", 4: "like", 2: "dislike", 1: "dislike"}.get(
            rating, "add" if in_library else "new"
        )
        db.execute(
            "UPDATE feed_items SET status = ? WHERE paper_id = ? "
            "AND COALESCE(status, 'new') IN ('new', 'add', 'like', 'love', 'dislike')",
            (resting, paper_id),
        )
    if _table_exists(db, "recommendations") and not in_library:
        db.execute(
            "UPDATE recommendations SET user_action = NULL, action_at = NULL "
            "WHERE paper_id = ? AND user_action = 'save'",
            (paper_id,),
        )
    if event["action"] == "remove":
        # The Remove's cascade collected co-authors left with no live paper. The
        # paper is live again, so they have their reason back.
        from alma.application.author_lifecycle import restore_authors_of_paper

        restore_authors_of_paper(db, paper_id)


def undo_paper_feedback(
    db: sqlite3.Connection, paper_id: str, aspect: str = "all"
) -> dict:
    """Reverse ONE dimension of a paper's user feedback — interaction + signal.

    Each action button is an independent toggle, so undo is scoped to the
    *aspect* being toggled off (the user's rule: "each button press must undo
    only what that button did"):

    - ``membership`` — Save/Saved/hidden: row back to ``tracked`` + delete
      membership events + reset feed/recommendation resolution. The rating
      goes back to what it was before the Save (see ``_rating_before_save``),
      and so does ``added_at``; a rating the user set separately and reading state are left untouched.
    - ``rating`` — Like / Love / Dislike: clear ``papers.rating`` + delete the
      like/love/dislike/rate signal events. Membership and reading are kept.
    - ``reading`` — Queue/Queued: clear ``papers.reading_status`` only.
    - ``all`` — full neutral (used by onboarding's full-clear path).
    - ``last`` — the toast's Undo: reverse the newest action, whatever it was
      (see ``_undo_last_action``).
    - ``inbox`` — the toast's Undo of ``defer``: back in the Inbox, no valence.

    A paper has ONE signal (Feed / Discovery / Library / onboarding all write
    ``feedback_events``, read back with no surface filter), so deleting the
    relevant events here clears it everywhere. ``preference_profiles`` is written
    only by Feed events and is not rebuilt, so an undone Feed verdict's delta
    stays there and decays; undoing a Save does give back the Dislikes it ended.
    Idempotent.
    """
    paper_id = _action_root(db, paper_id) or ""
    if not paper_id:
        raise ValueError("Paper is subordinate and has no actionable root")
    aspect = aspect if aspect in UNDO_ASPECTS else "all"
    now = utcnow().isoformat()

    if aspect == "last":
        _undo_last_action(db, paper_id)
    elif aspect == "inbox":
        paper_actions.restore_to_inbox(db, paper_id)

    if aspect in ("membership", "all"):
        status_row = db.execute("SELECT status FROM papers WHERE id = ?", (paper_id,)).fetchone()
        globally_hidden = bool(status_row) and status_row["status"] in (DISMISSED_STATUS, REMOVED_STATUS)
        rating_before_save = _rating_before_save(db, paper_id)
        if rating_before_save is not None:
            db.execute(
                "UPDATE papers SET rating = ?, updated_at = ? WHERE id = ?",
                (rating_before_save, now, paper_id),
            )
        from alma.services.feedback_substrate import reinstate_dislikes_ended_by_save

        reinstate_dislikes_ended_by_save(db, paper_id)
        added_at_before_save = _added_at_before_save(db, paper_id)
        if added_at_before_save is not None:
            db.execute(
                "UPDATE papers SET added_at = NULLIF(?, '') WHERE id = ? AND status = ?",
                (added_at_before_save, paper_id, LIBRARY_STATUS),
            )
        db.execute(
            f"UPDATE papers SET status = '{TRACKED_STATUS}', updated_at = ? "
            f"WHERE id = ? AND status IN (?, ?, ?)",
            (now, paper_id, LIBRARY_STATUS, DISMISSED_STATUS, REMOVED_STATUS),
        )
        _delete_feedback_actions(db, paper_id, _MEMBERSHIP_ACTIONS)
        # The save/global-hide resolved feed + recommendation rows; make them
        # actionable again now that the paper is no longer a member.
        if _table_exists(db, "feed_items"):
            # The Dislike the Save replaced is back, so its button lights again.
            resting = "dislike" if rating_before_save == DISLIKE_RATING else "new"
            db.execute("UPDATE feed_items SET status = ? WHERE paper_id = ?", (resting, paper_id))
        if _table_exists(db, "recommendations"):
            # Only what this membership set. A lens-local Dismiss belongs to
            # that lens (D6) and survives leaving the Library; a global hide
            # stamped its rows, so undoing the hide does clear them.
            scope = "" if aspect == "all" or globally_hidden else "AND user_action = 'save'"
            db.execute(
                "UPDATE recommendations SET user_action = NULL, action_at = NULL "
                f"WHERE paper_id = ? {scope}",
                (paper_id,),
            )

    if aspect in ("rating", "all"):
        db.execute(
            "UPDATE papers SET rating = 0, updated_at = ? WHERE id = ?",
            (now, paper_id),
        )
        _delete_feedback_actions(db, paper_id, _RATING_ACTIONS)
        _withdraw_surface_verdicts(db, paper_id)

    if aspect in ("reading", "all"):
        paper_actions.set_reading_status(db, paper_id, None)

    if aspect == "all":
        # Full clear: nuke any remaining events.
        if _table_exists(db, "feedback_events"):
            db.execute(
                "DELETE FROM feedback_events WHERE entity_type IN ('publication', 'paper') AND entity_id = ?",
                (paper_id,),
            )

    row = db.execute(
        "SELECT status, rating, reading_status FROM papers WHERE id = ?", (paper_id,)
    ).fetchone()
    return {
        "paper_id": paper_id,
        "aspect": aspect,
        "status": str(row["status"]) if row and row["status"] is not None else None,
        "rating": int(row["rating"]) if row and row["rating"] is not None else None,
        "reading_status": (
            str(row["reading_status"]) if row and row["reading_status"] is not None else ""
        ),
    }


PAPER_TRIAGE_ACTIONS = frozenset(
    {"add", "like", "love", "dislike", "dismiss", "defer", "undo"}
)


def apply_corpus_paper_feedback(
    db: sqlite3.Connection,
    paper_id: str,
    action: str,
    *,
    source_surface: str,
) -> dict:
    """Apply D6 triage to any corpus paper through one application primitive.

    Feed and Discovery own richer recommendation/feed-row mutations. Generic
    corpus surfaces (Map, paper details, onboarding) share this path so
    membership, rating, signal events, and cross-surface reconciliation cannot
    drift. The caller owns the write transaction.
    """

    root_id = _action_root(db, paper_id) or ""
    normalized_action = str(action or "").strip().lower()
    if normalized_action not in PAPER_TRIAGE_ACTIONS:
        raise ValueError(f"Unknown action: {normalized_action}")
    if not root_id or db.execute(
        "SELECT 1 FROM papers WHERE id = ? LIMIT 1",
        (root_id,),
    ).fetchone() is None:
        raise LookupError("Paper not found")

    if normalized_action == "undo":
        result = undo_paper_feedback(db, root_id)
        return {
            "paper_id": root_id,
            "action": "undo",
            "status": result.get("status"),
            "rating": result.get("rating"),
        }

    if normalized_action == "defer":
        # The Inbox X button: "I saw this, no action for it." Returns the paper
        # to `tracked` and writes NOTHING else — no rating, no feedback event,
        # and no `sync_surface_resolution`, because leaving the Inbox says
        # nothing to Feed or Discovery about the paper.
        #
        # Distinct from `dismiss` (the global hide) on purpose: deferring is not
        # a verdict, it is the absence of one. Returns early so it can never
        # pick up the reconciliation the other branches share.
        from alma.application.paper_actions import defer_from_inbox

        defer_from_inbox(db, root_id)
        row = db.execute(
            "SELECT status, rating FROM papers WHERE id = ?", (root_id,)
        ).fetchone()
        return {
            "paper_id": root_id,
            "action": "defer",
            "status": str(row["status"]) if row and row["status"] is not None else None,
            "rating": int(row["rating"]) if row and row["rating"] is not None else None,
        }

    if normalized_action in paper_actions.VALENCE_ACTIONS:
        # Membership + rating through the ONE owner of the rating contract.
        applied = paper_actions.apply_valence(
            db, root_id, normalized_action, added_from=source_surface
        )
        record_paper_feedback(
            db,
            root_id,
            action=normalized_action,
            rating=applied["rating"],
            source_surface=source_surface,
            previous=applied["previous"],
        )
    else:
        dismiss_paper(db, root_id)

    sync_surface_resolution(
        db,
        root_id,
        action=normalized_action,
        source_surface=source_surface,
    )
    row = db.execute(
        "SELECT status, rating FROM papers WHERE id = ?",
        (root_id,),
    ).fetchone()
    return {
        "paper_id": root_id,
        "action": normalized_action,
        "status": str(row["status"]) if row and row["status"] is not None else None,
        "rating": int(row["rating"]) if row and row["rating"] is not None else None,
    }


def list_papers(
    db: sqlite3.Connection,
    *,
    status: str | None = None,
    search: str | None = None,
    year: int | None = None,
    min_year: int | None = None,
    max_year: int | None = None,
    min_citations: int | None = None,
    order: str = "citations",
    limit: int = 100,
    offset: int = 0,
) -> list[dict]:
    """Query papers with filters."""
    parts = [f"SELECT * FROM papers WHERE {standalone_paper_sql('papers')}"]
    params: list = []

    if status:
        parts.append("AND status = ?")
        params.append(status)

    if search:
        parts.append("AND (title LIKE ? OR abstract LIKE ?)")
        pattern = f"%{search}%"
        params.extend([pattern, pattern])

    if year:
        parts.append("AND year = ?")
        params.append(year)
    if min_year:
        parts.append("AND year >= ?")
        params.append(min_year)
    if max_year:
        parts.append("AND year <= ?")
        params.append(max_year)
    if min_citations is not None:
        parts.append("AND cited_by_count >= ?")
        params.append(min_citations)

    ord_map = {
        "citations": "cited_by_count DESC, year DESC",
        "recent": "year DESC, cited_by_count DESC",
        "title": "title COLLATE NOCASE ASC",
        "added": "added_at DESC",
        "rating": "rating DESC, added_at DESC",
    }
    parts.append(f"ORDER BY {ord_map.get(order, ord_map['citations'])}")
    parts.append("LIMIT ? OFFSET ?")
    params.extend([limit, offset])

    rows = db.execute(" ".join(parts), params).fetchall()
    return [dict(r) for r in rows]


def get_library_papers(db: sqlite3.Connection, **kwargs) -> list[dict]:
    """Get papers in the library."""
    return list_papers(db, status="library", **kwargs)


# ============================================================================
# Collections
# ============================================================================

def create_collection(
    db: sqlite3.Connection, name: str, description: str | None = None, color: str = "#3B82F6"
) -> str:
    """Create a collection. Returns the collection ID."""
    coll_id = str(uuid.uuid4())
    now = utcnow().isoformat()
    db.execute(
        "INSERT INTO collections (id, name, description, color, created_at) VALUES (?, ?, ?, ?, ?)",
        (coll_id, name, description, color, now),
    )
    return coll_id


def find_or_create_collection(
    db: sqlite3.Connection,
    name: str,
    *,
    color: str = "#3B82F6",
    description: str | None = None,
) -> str:
    """Return the id of the collection named ``name``, creating it if absent.

    ``collections.name`` is UNIQUE, so a name maps to exactly one collection.
    This is the single public home for the "find-or-create by name" concept
    used by the importers and the online-search save path — callers must not
    hand-roll the SELECT-then-INSERT (it drifts and races).
    """
    clean = (name or "").strip()
    if not clean:
        raise ValueError("Collection name is required")
    row = db.execute("SELECT id FROM collections WHERE name = ?", (clean,)).fetchone()
    if row:
        return str(row["id"] if isinstance(row, sqlite3.Row) else row[0])
    return create_collection(db, clean, description=description, color=color)


def list_collections(db: sqlite3.Connection) -> list[dict]:
    """List collections with saved-paper counts and activity metrics.

    Counts only Library papers: a staged import can hold a ``collection_items``
    row before it is confirmed (deferred membership), and it must not inflate
    the badge count until it actually becomes a Library paper.

    Activity is based on the most recently added saved paper. Using the oldest
    item's age would label an actively updated collection stale while reporting
    a recent ``last_added_at`` beside it.
    """
    rows = db.execute(
        """SELECT c.*,
                  COUNT(p.id) AS item_count,
                  MAX(CASE WHEN p.id IS NOT NULL THEN ci.added_at END) AS last_added_at,
                  AVG(p.cited_by_count) AS avg_citations,
                  AVG(CASE WHEN p.rating > 0 THEN p.rating END) AS avg_rating,
                  CASE
                      WHEN MAX(CASE WHEN p.id IS NOT NULL THEN ci.added_at END) IS NULL
                          THEN NULL
                      WHEN julianday('now') - julianday(
                          MAX(CASE WHEN p.id IS NOT NULL THEN ci.added_at END)
                      ) < 7 THEN 'fresh'
                      WHEN julianday('now') - julianday(
                          MAX(CASE WHEN p.id IS NOT NULL THEN ci.added_at END)
                      ) < 30 THEN 'active'
                      WHEN julianday('now') - julianday(
                          MAX(CASE WHEN p.id IS NOT NULL THEN ci.added_at END)
                      ) < 90 THEN 'stale'
                      ELSE 'dormant'
                  END AS activity_status
           FROM collections c
           LEFT JOIN collection_items ci ON ci.collection_id = c.id
           LEFT JOIN papers p ON p.id = ci.paper_id AND p.status = ?
             AND """ + standalone_paper_sql("p") + """
           GROUP BY c.id
           ORDER BY c.created_at DESC""",
        (LIBRARY_STATUS,),
    ).fetchall()
    return [dict(r) for r in rows]


def insert_collection_item(
    db: sqlite3.Connection,
    collection_id: str,
    paper_id: str,
    *,
    now: str | None = None,
    ignore_existing: bool = True,
) -> bool:
    """Single source of truth for the ``collection_items`` INSERT.

    Returns True when a new row was actually inserted. This deliberately does
    NOT validate paper status — the importer adds staged (``tracked``) rows for
    deferred membership. With ``ignore_existing=False`` a duplicate
    raises ``sqlite3.IntegrityError`` (used by the single-add route to return a
    409). Every other collection_items insert in the codebase routes here so the
    column list lives in exactly one place.
    """
    stamp = now or utcnow().isoformat()
    verb = "INSERT OR IGNORE INTO" if ignore_existing else "INSERT INTO"
    cursor = db.execute(
        f"{verb} collection_items (collection_id, paper_id, added_at) VALUES (?, ?, ?)",
        (collection_id, paper_id, stamp),
    )
    return cursor.rowcount > 0


def save_paper_to_collections(
    db: sqlite3.Connection,
    paper_id: str,
    collection_ids: list[str],
    *,
    rating: int = DEFAULT_LIBRARY_RATING,
    added_from: str = "collection_add",
) -> list[str]:
    """Atomically promote one paper and file it into selected collections.

    Caller owns transaction. Every collection is validated before paper
    mutation, preventing partial saves when one selected id is stale.
    """
    paper_id = _action_root(db, paper_id) or ""
    if not paper_id:
        raise ValueError("Paper is subordinate and has no actionable root")
    ids = list(dict.fromkeys(str(value or "").strip() for value in collection_ids))
    ids = [value for value in ids if value]
    if not ids:
        raise ValueError("Choose at least one collection")
    paper = db.execute("SELECT rating FROM papers WHERE id = ?", (paper_id,)).fetchone()
    if not paper:
        raise ValueError("Paper not found")
    placeholders = ",".join("?" for _ in ids)
    found = {
        str(row["id"])
        for row in db.execute(
            f"SELECT id FROM collections WHERE id IN ({placeholders})", ids
        ).fetchall()
    }
    missing = [value for value in ids if value not in found]
    if missing:
        raise ValueError(f"Collection not found: {', '.join(missing)}")

    effective_rating = max(int(paper["rating"] or 0), int(rating or DEFAULT_LIBRARY_RATING), 3)
    add_to_library(db, paper_id, rating=effective_rating, added_from=added_from)
    for collection_id in ids:
        insert_collection_item(db, collection_id, paper_id)
    return ids


def add_papers_to_collection(
    db: sqlite3.Connection, collection_id: str, paper_ids: list[str]
) -> int:
    """Bulk-add saved Library papers to a collection. Returns count newly added.

    Silently skips papers that are not saved Library rows and papers already in
    the collection — the caller has already validated the collection exists.
    """
    ids = list(
        dict.fromkeys(
            root
            for pid in (paper_ids or [])
            if pid
            for root in [_action_root(db, pid)]
            if root
        )
    )
    if not ids:
        return 0
    placeholders = ",".join("?" for _ in ids)
    library_rows = db.execute(
        f"SELECT id FROM papers WHERE id IN ({placeholders}) AND status = ? "
        f"AND {standalone_paper_sql('papers')}",
        (*ids, LIBRARY_STATUS),
    ).fetchall()
    now = utcnow().isoformat()
    added = 0
    for row in library_rows:
        pid = str(row["id"] if isinstance(row, sqlite3.Row) else row[0])
        if insert_collection_item(db, collection_id, pid, now=now):
            added += 1
    return added


# ============================================================================
# Tags — the one owner of tag rows and tag assignments
# ============================================================================
#
# The Library's tag routes, the tag merge route and the auto tagger add-on
# write through these, so the five-tag limit and the Library-only rule (D5) are
# spelled once. Each writer runs inside the caller's write unit and commits
# nothing.

#: A paper holds at most this many tags.
MAX_TAGS_PER_PAPER = 5
DEFAULT_TAG_COLOR = "#6B7280"


class TagLimitError(ValueError):
    """The paper already holds ``MAX_TAGS_PER_PAPER`` tags."""


def require_library_paper(db: sqlite3.Connection, paper_id: str) -> str:
    """The standalone root of ``paper_id``, which must be a saved Library paper.

    Tags, collections and the other organisation primitives apply only to saved
    Library papers (D5). Raises ``LookupError`` when there is no such paper (or
    it is a subordinate row with no actionable root) and ``ValueError`` when it
    is not in the Library.
    """
    root_id = _action_root(db, paper_id)
    row = (
        db.execute("SELECT status FROM papers WHERE id = ?", (root_id,)).fetchone()
        if root_id
        else None
    )
    if row is None:
        raise LookupError("Paper not found")
    if str(row[0] or "") != LIBRARY_STATUS:
        raise ValueError("Only saved Library papers can use Library organization actions")
    return str(root_id)


def paper_tag_count(db: sqlite3.Connection, paper_id: str) -> int:
    """How many distinct tags ``paper_id`` holds."""
    row = db.execute(
        "SELECT COUNT(DISTINCT tag_id) FROM publication_tags WHERE paper_id = ?",
        (paper_id,),
    ).fetchone()
    return int((row[0] if row else 0) or 0)


def create_tag(db: sqlite3.Connection, name: str, color: str | None = DEFAULT_TAG_COLOR) -> str:
    """Create a tag row and return its id. Raises ``sqlite3.IntegrityError`` on a taken name."""
    tag_id = uuid.uuid4().hex
    db.execute("INSERT INTO tags (id, name, color) VALUES (?, ?, ?)", (tag_id, name, color))
    return tag_id


def find_or_create_tag(db: sqlite3.Connection, name: str, color: str | None = DEFAULT_TAG_COLOR) -> str:
    """The id of the tag named exactly ``name``, created when there is none."""
    row = db.execute("SELECT id FROM tags WHERE name = ?", (name,)).fetchone()
    return str(row[0]) if row else create_tag(db, name, color)


def assign_tag(db: sqlite3.Connection, paper_id: str, tag_id: str) -> bool:
    """Assign a tag to a paper: THE writer of ``publication_tags`` assignments.

    Returns False when the paper already holds the tag. Raises ``TagLimitError``
    when it already holds ``MAX_TAGS_PER_PAPER`` others, before writing. It does
    not check Library membership: a caller acting for the user resolves the
    paper with :func:`require_library_paper` first.
    """
    held = db.execute(
        "SELECT 1 FROM publication_tags WHERE paper_id = ? AND tag_id = ?",
        (paper_id, tag_id),
    ).fetchone()
    if held:
        return False
    if paper_tag_count(db, paper_id) >= MAX_TAGS_PER_PAPER:
        raise TagLimitError(f"Each paper may have at most {MAX_TAGS_PER_PAPER} tags")
    db.execute(
        "INSERT INTO publication_tags (paper_id, tag_id) VALUES (?, ?)",
        (paper_id, tag_id),
    )
    return True


def delete_tag(db: sqlite3.Connection, tag_id: str) -> bool:
    """Delete a tag and every assignment of it. Returns False when there is no such tag."""
    db.execute("DELETE FROM publication_tags WHERE tag_id = ?", (tag_id,))
    return db.execute("DELETE FROM tags WHERE id = ?", (tag_id,)).rowcount > 0


def merge_tags(
    db: sqlite3.Connection, source_tag_id: str, target_tag_id: str
) -> tuple[sqlite3.Row, sqlite3.Row]:
    """Fold the source tag into the target and delete the source.

    Every paper that held the source holds the target afterwards, once: a paper
    that held both keeps a single link. A merge swaps one tag for another on
    each paper, so no paper gains a tag and ``MAX_TAGS_PER_PAPER`` cannot be
    crossed; a paper at the limit is merged like any other. Present add-ons
    move their own rows (``addons.tag_merged``) inside the same unit, before
    the source row goes.

    Returns the ``(source, target)`` rows (``id``, ``name``). Raises
    ``ValueError`` when the ids are the same and ``LookupError`` when either
    tag is missing, both before writing.
    """
    if source_tag_id == target_tag_id:
        raise ValueError("source_tag_id and target_tag_id must differ")
    source = db.execute("SELECT id, name FROM tags WHERE id = ?", (source_tag_id,)).fetchone()
    target = db.execute("SELECT id, name FROM tags WHERE id = ?", (target_tag_id,)).fetchone()
    if source is None or target is None:
        raise LookupError("Source or target tag not found")

    # Give every holder of the source the target (the primary key drops the
    # link a paper already has), then take the source links away.
    db.execute(
        """
        INSERT OR IGNORE INTO publication_tags (paper_id, tag_id)
        SELECT paper_id, ?
        FROM publication_tags
        WHERE tag_id = ?
        """,
        (target_tag_id, source_tag_id),
    )
    db.execute("DELETE FROM publication_tags WHERE tag_id = ?", (source_tag_id,))
    addons.tag_merged(db, source, target)
    db.execute("DELETE FROM tags WHERE id = ?", (source_tag_id,))
    return source, target
