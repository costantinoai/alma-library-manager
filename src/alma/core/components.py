"""Paper component classification — the part-of model (2026-06-27).

A *component* is a sub-part of a paper that a metadata source (OpenAlex /
Crossref) indexes under its OWN DOI but which is NOT a paper to read on its
own:

  - ``figure``        — a figure image (PLOS ``…/journal.pbio.NNNN.g001``)
  - ``supplementary`` — a supporting-information file / table
                        (PLOS ``…​.s001`` / ``.t001``; OpenAlex
                        ``supplementary-materials`` / ``other`` / ``paratext``)
  - ``peer_review``   — a peer-review or author-response document
                        (eLife ``…​.sa0``; OpenAlex ``peer-review``)
  - ``dataset``       — a data / code / stimuli deposit (OpenAlex ``dataset``)
  - ``correction``    — a correction, erratum or retraction notice about a paper

Components stay in the corpus (provenance + discovery signal) but are hidden
from the Feed inbox and shown only inside their parent paper's popup. This
module is the single source of truth for "is this a paper, or a part of one?".

``classify_component`` is PURE (no DB, no network) so it can run at feed-ingest
time, where ``work_type`` may still be unhydrated and only the DOI is reliable.
``resolve_component`` layers the DB parent-row lookup on top so feed ingest and
the one-time backfill share one code path (DRY).

Distinct from ``papers.canonical_paper_id`` (dedup: "the same work indexed
twice"); this is *part-of*.
"""
from __future__ import annotations

import re
import sqlite3
from collections.abc import Callable
from contextlib import nullcontext

from alma.core.paper_groups import (
    absorb_paper_group,
    not_component_ids,
    purge_orphan_subordinate_state,
    resolve_paper_root_id,
)
from alma.core.sql_helpers import is_missing_table, standalone_paper_sql
from alma.core.utils import (
    clean_display_text,
    is_doi_shaped,
    normalize_doi,
    normalize_title_key,
    resolve_existing_paper_id,
)

# Component sub-types — also the persisted ``papers.component_type`` values.
COMPONENT_FIGURE = "figure"
COMPONENT_SUPPLEMENTARY = "supplementary"
COMPONENT_PEER_REVIEW = "peer_review"
COMPONENT_DATASET = "dataset"
COMPONENT_CORRECTION = "correction"


# Asserted by the bootstrap DDL. `link_orphan_components` runs once per ingested
# work inside a write section, and without this index it walks all of `papers`.
_ORPHAN_COMPONENT_WHERE = (
    "component_type IS NOT NULL AND parent_paper_id IS NULL AND doi IS NOT NULL"
)
ORPHAN_COMPONENT_INDEX_SQL = (
    "CREATE INDEX IF NOT EXISTS idx_papers_orphan_component ON papers(doi) "
    f"WHERE {_ORPHAN_COMPONENT_WHERE}"
)


def not_component_sql(alias: str = "p") -> str:
    """SQL predicate selecting standalone papers (NOT components).

    The single source of truth for the read-gate, shared by the Feed inbox and
    Discovery retrieval so a figure / SI / dataset never surfaces in either.
    ``alias`` is the ``papers`` table alias in the caller's query.
    """
    return f"COALESCE({alias}.component_type, '') = ''"

# DOI-suffix patterns: a component DOI is its parent's DOI plus a publisher
# suffix. These fire at ingest even before ``work_type`` is hydrated, and they
# yield the parent DOI deterministically (strip the suffix). ``.saN``
# (peer-review) is tried before ``.sN`` (supplementary); they don't actually
# overlap (``\.s\d`` needs a digit right after ``s``), but the order documents
# intent. Keep this list small and add publishers deliberately.
_SUFFIX_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"\.sa\d{1,4}$", re.I), COMPONENT_PEER_REVIEW),   # eLife author response
    (re.compile(r"\.g\d{1,4}$", re.I), COMPONENT_FIGURE),         # PLOS figure
    (re.compile(r"\.s\d{1,4}$", re.I), COMPONENT_SUPPLEMENTARY),  # PLOS supporting info
    (re.compile(r"\.t\d{1,4}$", re.I), COMPONENT_SUPPLEMENTARY),  # PLOS table
)

# OpenAlex ``type`` values that are never a standalone paper. Used when the DOI
# suffix doesn't match but the work type HAS been hydrated. ``other`` is left
# out on purpose: OpenAlex puts obituaries and real articles there, and an orphan
# component has no popup to come back from.
_WORK_TYPE_COMPONENT: dict[str, str] = {
    "dataset": COMPONENT_DATASET,
    "peer-review": COMPONENT_PEER_REVIEW,
    "supplementary-materials": COMPONENT_SUPPLEMENTARY,
    "paratext": COMPONENT_SUPPLEMENTARY,
    "erratum": COMPONENT_CORRECTION,
    "retraction": COMPONENT_CORRECTION,
}

# eLife reviewed-preprint DOIs carry a trailing version segment
# (``10.7554/elife.108223.2.sa0``); after stripping ``.sa0`` we drop a trailing
# ``.<n>`` so the parent resolves to the article DOI.
_TRAILING_VERSION_RE = re.compile(r"\.\d{1,3}$")


# "Correction to: X", "Corrigendum to “X”". The colon or quote is what tells it
# from a paper about correcting something.
_CORRECTION_TITLE_RE = re.compile(
    r"^\W*(?:correction|erratum|corrigendum|retraction(?: notice)?)(?: (?:to|for|of))?\s*[:\"“‘']\s*(.+)$",
    re.IGNORECASE,
)


def corrected_title(title: str | None) -> str | None:
    """The title a correction names, or ``None`` for an ordinary title."""
    match = _CORRECTION_TITLE_RE.match(str(title or "").strip())
    return match.group(1).strip(" \"”’'") if match else None


def classify_component(
    doi: str | None, work_type: str | None = None, title: str | None = None
) -> tuple[str | None, str | None]:
    """Classify a work as a paper or a component.

    Returns ``(component_type, parent_doi)``:
      - ``(None, None)`` — a normal, standalone paper.
      - ``(component_type, parent_doi)`` — a component. ``parent_doi`` is the
        derived parent DOI when the DOI-suffix heuristic applies, else ``None``
        (work-type-only signal: still a component, but the parent must be
        linked via a relation or left unlinked).

    PURE: no DB / network.
    """
    norm = normalize_doi(doi)
    if norm:
        for pattern, component_type in _SUFFIX_PATTERNS:
            if pattern.search(norm):
                parent_doi = pattern.sub("", norm)
                if component_type == COMPONENT_PEER_REVIEW:
                    parent_doi = _TRAILING_VERSION_RE.sub("", parent_doi)
                # Only trust the suffix when what's left is still a real DOI, so
                # a coincidental ``.s12`` tail on a genuine article DOI can't
                # misclassify it.
                if is_doi_shaped(parent_doi):
                    return component_type, parent_doi

    wt = (work_type or "").strip().lower()
    if wt in _WORK_TYPE_COMPONENT:
        return _WORK_TYPE_COMPONENT[wt], None

    if corrected_title(title):
        return COMPONENT_CORRECTION, None

    return None, None


def resolve_component(
    conn: sqlite3.Connection,
    *,
    doi: str | None,
    work_type: str | None = None,
    relation_parent_doi: str | None = None,
    title: str | None = None,
) -> tuple[str | None, str | None]:
    """Classify, then resolve the parent DOI to an existing ``papers.id``.

    Returns ``(component_type, parent_paper_id)``. ``component_type`` is set for
    every component (so the read-gate hides it regardless); ``parent_paper_id``
    is set only when the derived parent DOI is already a row in the corpus —
    otherwise it stays ``None`` (an orphan component, still hidden from the
    Feed). Shared by feed ingest and the one-time backfill.

    ``relation_parent_doi`` is the Phase-2 Crossref ``is-supplement-to`` signal
    (see ``alma.discovery.crossref.parent_doi_from_relation``): a third
    classification signal that both names a parent and — when nothing else
    classified the work — marks it ``supplementary``. This is what links
    standalone datasets (no derivable DOI suffix) to their paper.
    """
    component_type, parent_doi = classify_component(doi, work_type, title)
    rel_parent = normalize_doi(relation_parent_doi)
    if component_type is None and rel_parent:
        component_type = COMPONENT_SUPPLEMENTARY
    if component_type is None or _kept_as_paper(conn, doi):
        return None, None
    parent_doi = parent_doi or rel_parent
    parent_paper_id: str | None = None
    if component_type == COMPONENT_CORRECTION:
        return component_type, _corrected_paper_id(conn, title, doi=doi)
    if parent_doi:
        parent_paper_id = resolve_existing_paper_id(conn, doi=parent_doi)
        if parent_paper_id:
            parent_paper_id = resolve_paper_root_id(
                conn, parent_paper_id, strict=False
            )
            parent_row = conn.execute(
                "SELECT component_type FROM papers WHERE id = ?",
                (parent_paper_id,),
            ).fetchone()
            if parent_row is None or str(parent_row["component_type"] or "").strip():
                parent_paper_id = None
    return component_type, parent_paper_id


def _kept_as_paper(conn: sqlite3.Connection, doi: str | None) -> bool:
    """The user split this row out as a paper, so no classifier may take it back."""
    norm = normalize_doi(doi)
    if not norm:
        return False
    try:
        return conn.execute(
            "SELECT 1 FROM paper_group_rejections r JOIN papers p ON p.id = r.child_id "
            "WHERE r.kind = 'not_component' AND lower(p.doi) = lower(?) LIMIT 1",
            (norm,),
        ).fetchone() is not None
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
        return False


def _corrected_paper_id(conn: sqlite3.Connection, title: str | None, *, doi: str | None = None) -> str | None:
    """The one standalone paper a correction's title names, when it is in the corpus.

    "Correction to: <title>" names its article. A correction typed so by OpenAlex
    (`erratum`) often repeats the article's own title instead (Curr Opin Neurobiol
    2003, ledger 119): then that title is the name. The correction's own row
    (``doi``) is never its own article.
    """
    target = corrected_title(title) or str(title or "").strip()
    key = normalize_title_key(target)
    words = re.findall(r"[^\W\d_]{5,}", target or "")
    if not key or not words:
        return None
    own_doi = normalize_doi(doi) or ""
    rows = conn.execute(
        f"SELECT p.id, p.title FROM papers p WHERE {standalone_paper_sql('p')} AND p.title LIKE ? "
        "AND lower(COALESCE(p.doi, '')) != ?",
        (f"%{max(words, key=len)}%", own_doi.lower()),
    ).fetchall()
    matches = [str(row["id"]) for row in rows if normalize_title_key(row["title"]) == key]
    return matches[0] if len(matches) == 1 else None


def resolve_orphan_component_parent(
    conn: sqlite3.Connection, *, doi: str | None, work_type: str | None
) -> str | None:
    """The parent ``papers.id`` for an ALREADY-classified but unlinked component.

    ``None`` means this orphan is not linkable right now — its parent paper is not
    in the corpus (or the derived parent is itself a component). That is a terminal
    state, not pending work: a relation-linked component (a dataset, no parent in
    its own DOI) links on its own Crossref hydration pass instead.

    One rule, two callers: `backfill_components` LINKS with it and
    `count_linkable_orphan_components` COUNTS with it. They used to disagree — the
    count included every orphan component, so 76 permanently unlinkable rows kept
    the reconcile operation "ready" forever and it rescheduled itself on every
    maintenance cycle, repairing nothing each time (found 2026-07-28).
    """
    _, parent_paper_id = resolve_component(conn, doi=doi, work_type=work_type)
    return parent_paper_id


def count_linkable_orphan_components(conn: sqlite3.Connection) -> int:
    """Orphan components whose parent paper IS in the corpus — the actionable subset.

    Membership uses ``is_component_row``, the SAME predicate that raises the
    ``orphan_components`` defect in ``paper_group_defect_map``. It must not be a
    narrower SQL copy: this used to select ``component_type <> ''`` only, so a row
    typed a component by ``work_type`` alone (``component_type`` still NULL, e.g.
    a dataset awaiting its first backfill) was flagged as a defect but excluded
    from the linkable count — reported terminal while ``backfill_components``
    could in fact link it.
    """
    from alma.core.paper_groups import COMPONENT_WORK_TYPES, is_component_row
    from alma.core.paper_tiers import full_tier_sql

    # Same scope as the defect map (ingest row 6): an orphan has no target, so
    # it is in Health's universe only when it is FULL itself.
    tier = f" AND {full_tier_sql('')}"
    # SQL only PRUNES; `is_component_row` still decides. The prefilter is the two
    # ways a row can possibly be a component (a stamped `component_type`, or a
    # component work_type), so this stays a small read on a health hot path
    # instead of pulling every parentless paper in the corpus.
    placeholders = ",".join("?" for _ in COMPONENT_WORK_TYPES)
    try:
        rows = conn.execute(
            "SELECT doi, work_type, preprint_source, component_type FROM papers "
            "WHERE parent_paper_id IS NULL AND ("
            "COALESCE(TRIM(component_type), '') <> '' "
            f"OR LOWER(TRIM(COALESCE(work_type, ''))) IN ({placeholders})){tier}",
            sorted(COMPONENT_WORK_TYPES),
        ).fetchall()
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
        return 0
    return sum(
        1
        for row in rows
        if is_component_row(row)
        and resolve_orphan_component_parent(conn, doi=row["doi"], work_type=row["work_type"])
    )


def link_orphan_components(
    conn: sqlite3.Connection, *, parent_paper_id: str, parent_doi: str | None
) -> int:
    """Adopt unlinked DOI-suffix components of a just-upserted parent paper.

    Called when a paper that could be a parent enters the corpus, to catch the
    case where its figure / SI children were ingested FIRST (so they classified
    as components but had no parent row yet). Scans only the small orphan set
    (``component_type`` set, ``parent_paper_id`` NULL) and links those whose own
    DOI re-derives to this parent's DOI. Returns the number linked.

    Only suffix-derivable components are reconciled here (the child's DOI names
    its parent). Relation-linked components (datasets) are linked on their own
    Crossref hydration pass instead — they carry no parent pointer in their DOI.
    """
    parent_paper_id = resolve_paper_root_id(conn, parent_paper_id, strict=False)
    parent_row = conn.execute(
        "SELECT component_type FROM papers WHERE id = ?", (parent_paper_id,)
    ).fetchone()
    if parent_row is None or str(parent_row["component_type"] or "").strip():
        return 0
    pdoi = normalize_doi(parent_doi)
    if not pdoi:
        return 0
    # The DOI test runs in SQL: a child's DOI contains its parent's, so the usual
    # answer is no rows, and every row fetched is a round trip through the GIL
    # inside a write section. `classify_component` below still decides.
    rows = conn.execute(
        f"SELECT id, doi FROM papers WHERE {_ORPHAN_COMPONENT_WHERE} "
        "AND instr(lower(doi), ?) > 0",
        (f"{pdoi.lower()}.",),
    ).fetchall()
    linked = 0
    for row in rows:
        _, derived_parent = classify_component(row["doi"], None)
        if derived_parent and normalize_doi(derived_parent) == pdoi:
            result = absorb_paper_group(
                conn,
                str(row["id"]),
                parent_paper_id,
                reason="component_parent_link",
            )
            if not result.get("skipped"):
                linked += 1
    return linked


def backfill_components(
    conn: sqlite3.Connection, *, section=None, on_error: Callable[[str, Exception], None] | None = None,
    normalize: bool = True,
) -> dict:
    """One-time reconcile of existing rows into the part-of model.

    For every paper: (1) classify it (set ``component_type`` /
    ``parent_paper_id`` when still NULL — never churns an already-set value),
    (2) HTML-clean a legacy title that predates the write-layer
    ``clean_display_text``, and (3) enforce the inert-appendix invariant on the
    data itself — purge any vector / graph-cluster row belonging to a now-
    subordinate paper (a component just classified here, or a dedup twin merged
    earlier). Idempotent and safe to re-run.

    Caller owns the transaction — wrap in ``run_write_unit`` / ``write_section``
    (no commit here). Returns counts for logging/verification.
    """
    rows = conn.execute(
        "SELECT id, doi, work_type, title, parent_paper_id, component_type FROM papers"
    ).fetchall()
    classified = linked = cleaned = 0
    errors = 0
    kept_as_papers = not_component_ids(conn)
    scope = section or (lambda _name: nullcontext())
    for row in rows:
        sets: list[str] = []
        params: list[object] = []

        if str(row["id"]) in kept_as_papers:
            pass
        elif row["component_type"] is None:
            component_type, parent_paper_id = resolve_component(
                conn, doi=row["doi"], work_type=row["work_type"], title=row["title"]
            )
            if component_type is not None:
                sets.append("component_type = ?")
                params.append(component_type)
                if parent_paper_id and row["parent_paper_id"] is None:
                    sets.append("parent_paper_id = ?")
                    params.append(parent_paper_id)
        elif row["parent_paper_id"] is None:
            # Already classified but unlinked — a suffix-orphan whose parent may
            # have entered the corpus since. Re-derive the parent from its own
            # DOI and link if present (relation-orphans link on their rehydrate).
            parent_paper_id = resolve_orphan_component_parent(
                conn, doi=row["doi"], work_type=row["work_type"]
            )
            if parent_paper_id:
                sets.append("parent_paper_id = ?")
                params.append(parent_paper_id)

        title = row["title"]
        if title:
            cleaned_title = clean_display_text(title)
            if cleaned_title and cleaned_title != title:
                sets.append("title = ?")
                params.append(cleaned_title)

        if sets:
            params.append(row["id"])
            try:
                with scope("classify:" + str(row["id"])):
                    conn.execute(f"UPDATE papers SET {', '.join(sets)} WHERE id = ?", params)
                    current = conn.execute("SELECT component_type, parent_paper_id FROM papers WHERE id = ?", (row["id"],)).fetchone()
                    if current["component_type"]:
                        if current["parent_paper_id"]:
                            absorb_paper_group(conn, str(row["id"]), str(current["parent_paper_id"]), reason="component_reconcile")
                        else:
                            purge_orphan_subordinate_state(conn, str(row["id"]))
                classified += int("component_type = ?" in sets)
                linked += int("parent_paper_id = ?" in sets)
                cleaned += int("title = ?" in sets)
            except Exception as exc:
                if on_error is None:
                    raise
                errors += 1
                on_error(str(row["id"]), exc)

    if not normalize:
        return {"scanned": len(rows), "classified": classified, "linked": linked,
                "cleaned": cleaned, "errors": errors}

    # Normalize every relationship and strip all independent app state now —
    # not only vectors/clusters and not on a later maintenance run.
    subordinate_ids_sql = f"SELECT id FROM papers p WHERE NOT ({standalone_paper_sql('p')})"
    before_vectors = before_clusters = 0
    try:
        before_vectors = int(
            conn.execute(
                f"SELECT COUNT(*) FROM publication_embeddings WHERE paper_id IN ({subordinate_ids_sql})"
            ).fetchone()[0]
            or 0
        )
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
    try:
        before_clusters = int(
            conn.execute(
                f"SELECT COUNT(*) FROM publication_clusters WHERE paper_id IN ({subordinate_ids_sql})"
            ).fetchone()[0]
            or 0
        )
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
    cleaned_sidecars = reparented = 0
    subordinate_rows = conn.execute(
        "SELECT id, parent_paper_id, component_type FROM papers "
        "WHERE COALESCE(TRIM(component_type), '') <> ''"
    ).fetchall()
    for row in subordinate_rows:
        paper_id = str(row["id"])
        parent_id = str(row["parent_paper_id"] or "").strip()
        if parent_id:
            result = absorb_paper_group(
                conn, paper_id, parent_id, reason="component_reconcile"
            )
            cleaned_sidecars += int(result.get("cleaned_sidecars") or 0)
            reparented += int(result.get("reparented") or 0)
        else:
            cleaned_sidecars += purge_orphan_subordinate_state(conn, paper_id)
    version_rows = conn.execute(
        "SELECT id, canonical_paper_id FROM papers "
        "WHERE COALESCE(TRIM(canonical_paper_id), '') <> ''"
    ).fetchall()
    for row in version_rows:
        result = absorb_paper_group(
            conn,
            str(row["id"]),
            str(row["canonical_paper_id"]),
            reason="version_reconcile",
        )
        cleaned_sidecars += int(result.get("cleaned_sidecars") or 0)
        reparented += int(result.get("reparented") or 0)

    after_vectors = after_clusters = 0
    try:
        after_vectors = int(
            conn.execute(
                f"SELECT COUNT(*) FROM publication_embeddings WHERE paper_id IN ({subordinate_ids_sql})"
            ).fetchone()[0]
            or 0
        )
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
    try:
        after_clusters = int(
            conn.execute(
                f"SELECT COUNT(*) FROM publication_clusters WHERE paper_id IN ({subordinate_ids_sql})"
            ).fetchone()[0]
            or 0
        )
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise
    purged_vectors = max(0, before_vectors - after_vectors)
    purged_clusters = max(0, before_clusters - after_clusters)

    return {
        "scanned": len(rows),
        "classified": classified,
        "linked": linked,
        "cleaned": cleaned,
        "purged_vectors": purged_vectors,
        "purged_clusters": purged_clusters,
        "cleaned_sidecars": cleaned_sidecars,
        "reparented": reparented,
    }
