#!/usr/bin/env python3
"""Compare settings variants on copies of one ALMa database: ranking and Discovery quality side by side.

A *variant* is a set of environment variables, Discovery settings and data
transforms (see ``scripts/eval_settings.example.toml``). Every variant runs in
its own process on its own fresh copy of the source database, offline
(``ALMA_DISABLE_NETWORK=1``), and is measured three ways:

1. **Ranking quality** (Feed and Discovery share one scorer): the outcome
   evaluation (``application/discovery/outcome_eval.py``) replays your verdicts
   on a temporal holdout and reports AUC with a bootstrap interval, for the
   weights the variant has stored and for the built-in defaults, against two
   bars: a random corpus sample and the papers you rejected.
2. **Discovery quality**: the most recently added Library papers found outside
   ALMa are hidden in folds (every trace of your verdict on them is removed
   from the copy, and each fold is replayed as of its earliest save, so later
   saves and later feedback are hidden too), the Library lens is refreshed for
   real, and the report counts how many hidden works come back in its top K,
   with a Wilson interval, the mean reciprocal
   rank, the lane that found each one, how far each target got (returned by a
   retriever, staged pool, deck; the deck's edge positions are shuffled with one
   seed per fold shared by every variant), and a paired
   difference against the baseline variant (the first one) whose interval
   resamples groups of targets: import batches, or the manuscripts that cite
   them. The outcome AUC fits are reported as diagnostics only.
3. **Cost and footprint**: wall time per step, CPU and peak memory of each
   run, heavy libraries loaded, and vector coverage after the transforms.

Usage:
    .venv/bin/python scripts/eval_settings.py --db <backup>/scholar.db \\
        --variants scripts/eval_settings.example.toml --out <dir> [--folds 3] [--holdout 50] [--k 50]

Point ``--db`` at a backup, never at a live database: the source is opened
immutable and copied; it is refused while it has an un-checkpointed WAL.
Nothing is ever written to the source. Results: ``<out>/report.md`` and
``<out>/results.json``. Read the intervals: when two intervals overlap, the
data does not show a difference.
"""

from __future__ import annotations

import argparse
import copy
import json
import os
import pickle
import sqlite3
import subprocess
import sys
import time
import tomllib
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[1]
HEAVY_MODULES = ("onnxruntime", "umap", "numba")
# The tool owns these: they point a run at its own copy and keep it offline.
RESERVED_ENV = frozenset(
    {
        "DB_PATH",
        "DATA_DIR",
        "ALMA_SETTINGS_PATH",
        "ALMA_CONFIG_DIR",
        "ALMA_ENV",
        "ALMA_DISABLE_NETWORK",
    }
)
#: A kept paper counts as recent when it was published this long before the newest save.
RECENT_DAYS = 365
VARIANT_KEYS = frozenset({"name", "description", "env", "settings", "transforms"})
# The Library origins that count as ground truth: papers the owner found without
# ALMa (imports, onboarding, the browser extension, manual adds, phone adds via
# Slack). Every other origin is left out: papers ALMa showed before they were
# saved (Discovery, Feed, a followed author's works), papers ALMa ranked
# (online_search, Find & Add) and papers of unknown or empty origin. A setting
# judged on what ALMa already selects is fit on a biased sample and narrows it
# further (memory evaluation-avoid-exposure-loop), so the list names what is
# allowed and anything new stays out until it is added here.
FOUND_OUTSIDE_ALMA_ORIGINS = (
    "import",
    "onboarding",
    "browser_extension",
    "library_manual",
    "slack",
)


# ── data transforms ─────────────────────────────────────────────────────────
# A transform reshapes the COPY before measuring, to simulate a state the
# database is not in yet. Each returns counts for the report. Add one here.


def _drop_local_vectors(conn: sqlite3.Connection) -> dict[str, int]:
    """Delete locally computed vectors: what ranking looks like when only Semantic Scholar supplies them."""
    return {
        "vectors_removed": conn.execute(
            "DELETE FROM publication_embeddings WHERE source = 'local'"
        ).rowcount
    }


def _drop_frontier(conn: sqlite3.Connection) -> dict[str, int]:
    """Empty the external frontier: a corpus-only replay (ledger 130).

    Frontier rows keep no per-lead provenance, and their coupling counts can come
    from the owner's reference lists (the answer). The vector and lexical lanes
    read them too, so the primary benchmark removes them before any lane runs.
    The corpus (``papers``, vectors) is untouched: held-out works stay findable.
    """
    return {"frontier_rows_removed": conn.execute("DELETE FROM discovery_frontier").rowcount}


def _drop_preference_accumulator(conn: sqlite3.Connection) -> dict[str, int]:
    """Empty the preference accumulator, whose rows do not say which paper moved them.

    A hidden verdict may be in them, so the run refuses a copy that holds any
    (:func:`check_consumed_state`).
    """
    return {"accumulator_rows_removed": conn.execute("DELETE FROM preference_profiles").rowcount}


def _drop_calibration(conn: sqlite3.Connection) -> dict[str, int]:
    """Forget the stored scoring calibration, so the run fits its own on the masked Library.

    The stored one was fitted with the hidden papers in it, and the run refuses
    it (:func:`check_consumed_state`).
    """
    from alma.application.discovery.calibration import CALIBRATION_VIEW_KEY

    return {
        "calibrations_removed": conn.execute(
            "DELETE FROM materialized_views WHERE view_key = ?", (CALIBRATION_VIEW_KEY,)
        ).rowcount
    }


TRANSFORMS: dict[str, Callable[[sqlite3.Connection], dict[str, int]]] = {
    "drop_calibration": _drop_calibration,
    "drop_preference_accumulator": _drop_preference_accumulator,
    "drop_local_vectors": _drop_local_vectors,
    "drop_frontier": _drop_frontier,
}


# ── variants ────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class Variant:
    name: str
    description: str = ""
    env: dict[str, str] = field(default_factory=dict)
    settings: dict[str, str] = field(default_factory=dict)
    transforms: tuple[str, ...] = ()


def load_variants(path: Path) -> list[Variant]:
    """Parse and validate the variants file; ``[common]`` applies to every variant first."""
    raw = tomllib.loads(path.read_text(encoding="utf-8"))
    unknown_top = set(raw) - {"common", "variant"}
    if unknown_top:
        raise SystemExit(
            f"{path}: unknown top-level keys {sorted(unknown_top)} (allowed: common, variant)"
        )
    common = raw.get("common") or {}
    entries = raw.get("variant") or []
    if not entries:
        raise SystemExit(f"{path}: no [[variant]] entries")
    variants: list[Variant] = []
    for entry in entries:
        for block in (common, entry):
            extra = set(block) - VARIANT_KEYS
            if extra:
                raise SystemExit(
                    f"{path}: unknown keys {sorted(extra)} (allowed: {sorted(VARIANT_KEYS)})"
                )
        name = str(entry.get("name") or "").strip()
        if not name or not name.replace("_", "").replace("-", "").isalnum():
            raise SystemExit(
                f"{path}: every variant needs a name made of letters, digits, '_' or '-' (got {name!r})"
            )
        env = {**(common.get("env") or {}), **(entry.get("env") or {})}
        reserved = RESERVED_ENV & set(env)
        if reserved:
            raise SystemExit(f"{path}: variant {name}: env {sorted(reserved)} is set by the tool")
        transforms = tuple(common.get("transforms") or ()) + tuple(entry.get("transforms") or ())
        unknown_t = [t for t in transforms if t not in TRANSFORMS]
        if unknown_t:
            raise SystemExit(
                f"{path}: variant {name}: unknown transforms {unknown_t} (known: {sorted(TRANSFORMS)})"
            )
        variants.append(
            Variant(
                name=name,
                description=str(entry.get("description") or ""),
                env={str(k): str(v) for k, v in env.items()},
                settings={
                    str(k): str(v)
                    for k, v in {
                        **(common.get("settings") or {}),
                        **(entry.get("settings") or {}),
                    }.items()
                },
                transforms=transforms,
            )
        )
    names = [v.name for v in variants]
    if len(set(names)) != len(names):
        raise SystemExit(f"{path}: variant names must be unique ({names})")
    return variants


# ── work identity and hits ──────────────────────────────────────────────────


def work_key(
    openalex_id: str | None,
    doi: str | None,
    title: str | None,
    paper_id: str,
    year: int | str | None = None,
) -> str:
    """The identity of a work across database copies.

    OpenAlex id, else DOI, else normalised title plus year (two works with one
    title in different years are two works; a missing year stays out of the
    key), else the row id.
    """
    from alma.core.utils import normalize_doi, normalize_openalex_id, normalize_title_key

    if openalex_id and normalize_openalex_id(openalex_id):
        return "oa:" + normalize_openalex_id(openalex_id).upper()
    if doi and normalize_doi(doi):
        return "doi:" + str(normalize_doi(doi)).lower()
    if title and normalize_title_key(title):
        year_text = str(year).strip() if year is not None else ""
        return "t:" + normalize_title_key(title) + (f":{year_text}" if year_text else "")
    return "id:" + str(paper_id)


def held_out_hits(
    targets: list[Any],
    deck: list[Any],
    staged: list[Any],
    lane_candidates: dict[str, list[str]],
) -> list[dict[str, Any]]:
    """How far each target work got in one refresh: a work counts once, however many rows carry it.

    A target stored as two paper rows is one work, and a deck row of the same
    work under another id (a candidate the refresh added as a new row) finds it,
    so recall is found works over target works. Besides its deck rank, each
    work gets its stage: whether it was in the scored pool the refresh staged
    (``discovery_ranking_candidates``: merged, scored and cut to the staging
    size) and which retrievers returned it there. Before all of that: which retrievers returned it at all, before scoring
    and the staging cut (``found_by``).

    Parameters
    ----------
    targets : list of mappings
        Target papers with ``paper_id``, ``openalex_id``, ``doi``, ``title`` and ``year``.
    deck : list of mappings
        The deck in rank order, with the same fields plus ``source_type`` (the lane).
    staged : list of mappings
        The staged pool, with the target fields plus ``lanes`` (retriever ids
        of its retrieval hits).
    lane_candidates : dict[str, list[str]]
        Per retriever, the candidate keys it returned before the staging cut
        (the refresh's ``retrieval_summary["lane_candidates"]``). A target row
        is matched by its own candidate key (``candidate_dedup_key``).

    Returns
    -------
    list[dict[str, Any]]
        One entry per target work, in the order the works first appear among
        the targets: ``work`` (its key), ``found_by`` (retrievers, sorted),
        ``paper_ids`` (the target rows), ``rank`` (best rank in the deck,
        1-based, or ``None``), ``lane``, ``staged`` and ``lanes`` (sorted).
    """
    from alma.core.utils import candidate_dedup_key

    def key(r: Any) -> str:
        return work_key(r["openalex_id"], r["doi"], r["title"], r["paper_id"], year=r["year"])

    # The first (best) rank of each work in the deck, with the lane that put it there.
    first: dict[str, tuple[int, str | None]] = {}
    for rank, r in enumerate(deck, start=1):
        first.setdefault(key(r), (rank, r["source_type"]))
    # Per work in the staged pool: every retriever that returned it.
    pool: dict[str, dict[str, Any]] = {}
    for r in staged:
        entry = pool.setdefault(key(r), {"lanes": set()})
        entry["lanes"].update(r["lanes"])
    # Per candidate key: every retriever that returned it before the staging cut.
    retrievers_of: dict[str, set[str]] = {}
    for retriever, keys in lane_candidates.items():
        for candidate_key in keys:
            retrievers_of.setdefault(candidate_key, set()).add(retriever)
    # Group the target rows by work, keeping the order in which works first appear;
    # a work is found by a retriever that returned any of its rows.
    works: dict[str, list[str]] = {}
    found: dict[str, set[str]] = {}
    for r in targets:
        works.setdefault(key(r), []).append(r["paper_id"])
        found.setdefault(key(r), set()).update(retrievers_of.get(candidate_dedup_key(dict(r)), ()))
    out = []
    for w, ids in works.items():
        rank, lane = first.get(w, (None, None))
        in_pool = pool.get(w)
        out.append(
            {
                "work": w,
                "found_by": sorted(found[w]),
                "paper_ids": ids,
                "rank": rank,
                "lane": lane,
                "staged": in_pool is not None,
                "lanes": sorted(in_pool["lanes"]) if in_pool else [],
            }
        )
    return out


# ── source copy ─────────────────────────────────────────────────────────────


def copy_database(source: Path, target: Path) -> None:
    """Consistent copy of ``source`` without writing next to it (immutable read + backup API)."""
    wal = source.with_name(source.name + "-wal")
    if wal.exists() and wal.stat().st_size > 0:
        raise SystemExit(
            f"{source} has an un-checkpointed WAL ({wal.stat().st_size} bytes): it is live or was not closed. "
            "Point --db at a backup."
        )
    target.parent.mkdir(parents=True, exist_ok=True)
    src = sqlite3.connect(f"file:{source}?immutable=1", uri=True)
    dst = sqlite3.connect(target)
    try:
        src.backup(dst)
    finally:
        dst.close()
        src.close()


def holdout_folds(
    source: Path, folds: int, holdout: int, *, origin: str = "outside"
) -> list[dict[str, Any]]:
    """Library folds, each hidden as of its earliest save. Same for every variant.

    Fold f's targets are the eligible Library papers ranked f*N..(f+1)*N by most
    recent ``added_at``. Each fold is replayed as of its cut, the earliest
    ``added_at`` among its targets: every Library paper saved at or after the
    cut is hidden as well (it did not exist in the Library yet), whatever its
    origin, but only the targets are looked for. Times are compared at the
    second, the resolution of feedback event times, so a save in the cut's own
    second counts as later.

    Parameters
    ----------
    source : Path
        The source database, opened immutable.
    folds : int
        Number of folds.
    holdout : int
        Targets per fold.
    origin : str
        ``"outside"`` (default): only papers whose ``added_from`` is in
        ``FOUND_OUTSIDE_ALMA_ORIGINS``, the exposure-independent ground truth.
        ``"any"``: every Library paper, reported as conditional on ALMa's exposure.

    Returns
    -------
    list[dict[str, Any]]
        Per fold: ``targets`` (newest first), ``hide`` (targets plus later
        saves, sorted), ``cut`` (the earliest target ``added_at``),
        ``edges_from`` (empty: no citation edge is cut in a Library fold) and
        ``groups`` (per target, its import batch: ``"<added_from>:<day>"``).
        Papers one import saved share their fate (one source, one topic), so
        the paired interval resamples batches, not papers. There is no import
        job id on a paper, so a batch is one origin on one calendar day of
        ``added_at``.

    Raises
    ------
    SystemExit
        When the folds need more papers than are eligible, or a fold would hide
        more than half of the Library.
    """
    if origin not in ("outside", "any"):
        raise SystemExit(f"--holdout-origin must be 'outside' or 'any', got {origin!r}")
    conn = sqlite3.connect(f"file:{source}?immutable=1", uri=True)
    try:
        library = conn.execute("SELECT COUNT(*) FROM papers WHERE status = 'library'").fetchone()[0]
        where = ""
        params: tuple = ()
        if origin == "outside":
            where = f" AND added_from IN ({','.join('?' * len(FOUND_OUTSIDE_ALMA_ORIGINS))})"
            params = FOUND_OUTSIDE_ALMA_ORIGINS
        eligible = conn.execute(
            "SELECT id, added_at, COALESCE(added_from, ''), date(added_at) FROM papers "
            "WHERE status = 'library' AND COALESCE(TRIM(added_at), '') != ''"
            f"{where} ORDER BY added_at DESC, id",
            params,
        ).fetchall()
        need = folds * holdout
        if need > len(eligible) or need > library // 2:
            raise SystemExit(
                f"{folds} folds x {holdout} papers: {len(eligible)} eligible ({origin}) of {library} Library papers; "
                "a run may hide neither more than the eligible papers nor more than half of the Library"
            )
        plans: list[dict[str, Any]] = []
        for f in range(folds):
            block = eligible[f * holdout : (f + 1) * holdout]
            targets = [pid for pid, *_ in block]
            # The block is ordered newest first, so its last paper carries the cut.
            cut = block[-1][1]
            if conn.execute("SELECT datetime(?)", (cut,)).fetchone()[0] is None:
                raise SystemExit(
                    f"fold {f + 1}: added_at {cut!r} of {targets[-1]} is not a date SQLite can read"
                )
            later = [
                pid
                for pid, in conn.execute(
                    "SELECT id FROM papers WHERE status = 'library' AND datetime(added_at) >= datetime(?)",
                    (cut,),
                )
            ]
            hide = sorted(set(targets) | set(later))
            if len(hide) > library // 2:
                raise SystemExit(
                    f"fold {f + 1} as of {cut} would hide {len(hide)} of {library} Library papers "
                    f"({len(targets)} targets, {len(hide) - len(targets)} saved later); a run may not hide more "
                    "than half of the Library: use fewer folds or fewer papers per fold"
                )
            # One import batch is one origin on one day.
            groups = {pid: [f"{origin_}:{day}"] for pid, _, origin_, day in block}
            plans.append(
                {"targets": targets, "hide": hide, "cut": cut, "edges_from": [], "groups": groups}
            )
    finally:
        conn.close()
    return plans


def reference_fold(source: Path, owner_authors: list[str]) -> dict[str, Any]:
    """The works the owner cited in their own papers, as one fold (ledger 108 step 0 / 109 step 3).

    Exposure-independent ground truth: what the owner cited when writing,
    whatever ALMa showed. The owner's reference lists are the answer, so the
    replay removes them, and removes every verdict on the owner's papers and on
    every target, in the Library or not. The target papers themselves stay
    (their text and identity), since they must remain findable.

    Parameters
    ----------
    source : Path
        The source database, opened immutable.
    owner_authors : list[str]
        OpenAlex author ids of the owner (bare or as URLs).

    Returns
    -------
    dict[str, Any]
        ``targets``: papers here whose OpenAlex work is cited by an owner paper;
        ``hide``: the owner's papers and every target (sorted);
        ``edges_from``: the owner's papers, whose outgoing
        ``publication_references`` rows the replay deletes; ``cut``: ``None``
        (no as-of time); ``groups``: per target, the owner papers (manuscripts)
        that cite it, the unit the paired interval resamples (a work cited by
        several manuscripts belongs to each, with its weight split evenly);
        ``owner_papers`` and ``cited_works``: counts.

    Raises
    ------
    SystemExit
        Without an owner author, or when no paper here has one.
    """
    bare = sorted({a.strip().rsplit("/", 1)[-1].upper() for a in owner_authors if a.strip()})
    if not bare:
        raise SystemExit("--ground-truth references needs --owner-author <OpenAlex author id>")
    conn = sqlite3.connect(f"file:{source}?immutable=1", uri=True)
    try:
        spellings = bare + [f"https://openalex.org/{a}" for a in bare]
        own = sorted(
            r[0]
            for r in conn.execute(
                f"SELECT DISTINCT paper_id FROM publication_authors WHERE upper(openalex_id) IN ({','.join('?' * len(spellings))})",
                [x.upper() for x in spellings],
            )
        )
        if not own:
            raise SystemExit(f"no papers by {bare} in {source}")
        # `publication_references.referenced_work_id` is the number of the OpenAlex work
        # id (W123 -> 123), as `signal_projection` joins it.
        # Every cited work, with the owner papers that cite it.
        citing: dict[int, set[str]] = {}
        for owner, ref in conn.execute(
            f"SELECT paper_id, referenced_work_id FROM publication_references WHERE paper_id IN ({','.join('?' * len(own))})",
            own,
        ):
            if ref is not None:
                citing.setdefault(int(ref), set()).add(owner)
        targets: list[str] = []
        groups: dict[str, list[str]] = {}
        for pid, oa in conn.execute(
            "SELECT id, openalex_id FROM papers WHERE COALESCE(openalex_id, '') != '' ORDER BY id"
        ):
            work = str(oa).rsplit("/", 1)[-1]
            if (
                work[:1].upper() == "W"
                and work[1:].isdigit()
                and int(work[1:]) in citing
                and pid not in own
            ):
                targets.append(pid)
                groups[pid] = sorted(citing[int(work[1:])])
    finally:
        conn.close()
    return {
        "hide": sorted(set(own) | set(targets)),
        "targets": targets,
        "cut": None,
        "edges_from": own,
        "groups": groups,
        "owner_papers": len(own),
        "cited_works": len(citing),
    }


def recent_fold(source: Path) -> dict[str, Any]:
    """The recent papers the owner kept, as one fold: would the deck find them as new leads?

    The other two ground truths hold mostly old papers, which stay in the corpus
    with their citations. A new paper reaches Discovery as a lead: no citer yet,
    known only by its text, its authors and what it cites. So the replay hides
    these papers and puts them back as leads (:func:`_put_back_as_leads`), among
    the leads the database holds.

    Parameters
    ----------
    source : Path
        The source database, opened immutable.

    Returns
    -------
    dict[str, Any]
        A fold as :func:`holdout_folds` returns it, with ``as_leads`` true.
        ``targets`` are the Library papers published in the `RECENT_DAYS` before
        the newest save, not rated down and not found through Discovery itself
        (its own ranking chose those); ``groups`` their import batches.

    Raises
    ------
    SystemExit
        When there is none.
    """
    conn = sqlite3.connect(f"file:{source}?immutable=1", uri=True)
    try:
        rows = conn.execute(
            """
            SELECT id, COALESCE(added_from, ''), date(added_at) FROM papers
            WHERE status = 'library' AND NOT COALESCE(rating, 0) BETWEEN 1 AND 2
              AND COALESCE(added_from, '') != 'discovery'
              AND date(publication_date) >= (
                  SELECT date(MAX(added_at), ?) FROM papers WHERE status = 'library')
            ORDER BY id
            """,
            (f"-{RECENT_DAYS} days",),
        ).fetchall()
    finally:
        conn.close()
    if not rows:
        raise SystemExit(f"no Library paper published in the last {RECENT_DAYS} days in {source}")
    targets = [pid for pid, *_ in rows]
    return {
        "targets": targets,
        "hide": targets,
        "cut": None,
        "edges_from": [],
        "groups": {pid: [f"{origin}:{day}"] for pid, origin, day in rows},
        "as_leads": True,
    }


# ── child: one variant, one fold, one copy ──────────────────────────────────


def _hide_held_out(
    conn: sqlite3.Connection,
    ids: list[str],
    *,
    cut: str | None = None,
    edges_from: list[str] | tuple[str, ...] = (),
) -> dict[str, int]:
    """Remove every trace of your verdict on the held-out papers, so nothing about them can teach taste.

    The question is "would Discovery have surfaced this paper before you saved
    it", so the copy must look as if you never had: not in the Library, no
    rating, not on the reading list, no feedback event, no earlier
    recommendation or impression, no collection or tag (organisation exists
    only for Library papers, D5).

    Parameters
    ----------
    conn : sqlite3.Connection
        The run's own database copy, inside its write unit.
    ids : list[str]
        Paper ids to hide.
    cut : str or None
        The fold's as-of time (a Library fold): every feedback event created at
        or after it is deleted too, whatever it is about, since it had not
        happened yet. ``None`` keeps events on other entities.
    edges_from : list[str]
        Papers whose outgoing citation edges are the answer (the owner's papers
        in a reference replay): their ``publication_references`` rows are
        deleted, so no walk can reach a target through them.

    Returns
    -------
    dict[str, int]
        Rows changed or deleted per table, for the report; ``restored_as_of``
        counts the papers outside the hide whose verdict was put back as of the cut.

    Raises
    ------
    SystemExit
        When a later verdict on a paper outside the hide cannot be undone
        (see :func:`_restore_as_of_verdicts`).
    """
    # Before the later events are deleted: they are what records the earlier state.
    restored = _restore_as_of_verdicts(conn, set(ids), cut) if cut else 0
    marks = ",".join("?" for _ in ids)
    # A reading status is a verdict too, and the deck drops non-Library papers
    # that carry one, so a paper left on the reading list could never be found.
    counts = {
        "papers": conn.execute(
            f"UPDATE papers SET status = 'tracked', rating = 0, reading_status = NULL WHERE id IN ({marks})",
            ids,
        ).rowcount
    }
    # Feedback events go whatever their entity type: the signal projection reads
    # 'paper'-typed events as well as 'publication'-typed ones.
    for table, column in (
        ("feedback_events", "entity_id"),
        ("recommendations", "paper_id"),
        ("discovery_impressions", "paper_id"),
        ("collection_items", "paper_id"),
        ("publication_tags", "paper_id"),
    ):
        counts[table] = conn.execute(
            f"DELETE FROM {table} WHERE {column} IN ({marks})", ids
        ).rowcount
    # Event times are stored at the second, so the cut is compared at the second
    # too: an event in the cut's own second is treated as later.
    counts["feedback_events_after_cut"] = (
        conn.execute(
            "DELETE FROM feedback_events WHERE datetime(created_at) >= datetime(?)", (cut,)
        ).rowcount
        if cut
        else 0
    )
    counts["restored_as_of"] = restored
    edge_marks = ",".join("?" for _ in edges_from)
    counts["publication_references"] = (
        conn.execute(
            f"DELETE FROM publication_references WHERE paper_id IN ({edge_marks})", list(edges_from)
        ).rowcount
        if edges_from
        else 0
    )
    return counts


def _put_back_as_leads(conn: sqlite3.Connection, ids: list[str]) -> int:
    """Turn hidden papers into leads, as if ALMa had just found them.

    A lead keeps the text, authors, topics, reference list and vector of the
    paper; the paper row goes, with everything that hangs on it, so no citation
    edge or stored score of the paper is left.

    Parameters
    ----------
    conn : sqlite3.Connection
        The run's own copy, outside any write unit.
    ids : list[str]
        Paper ids, already hidden (:func:`_hide_held_out`).

    Returns
    -------
    int
        Leads written.
    """
    from alma.application.discovery.frontier import upsert_frontier_candidates
    from alma.application.discovery.retrieval._common import (
        LOCAL_PAPER_SELECT,
        candidate_dedup_key,
        local_paper_candidate,
    )
    from alma.core.db_write import run_write_unit
    from alma.discovery.similarity import get_active_embedding_model

    model = get_active_embedding_model(conn)
    marks = ",".join("?" for _ in ids)
    leads: dict[str, dict[str, Any]] = {}
    for row in conn.execute(f"SELECT {LOCAL_PAPER_SELECT} FROM papers WHERE id IN ({marks})", ids):
        lead = local_paper_candidate(row)
        paper_id = lead.pop("paper_id")
        lead["source_api"] = "openalex"
        lead["referenced_works"] = [
            f"W{work}"
            for work, in conn.execute(
                "SELECT referenced_work_id FROM publication_references WHERE paper_id = ?",
                (paper_id,),
            )
        ]
        lead["topics"] = [
            dict(topic)
            for topic in conn.execute(
                "SELECT term, score, domain, field, subfield FROM publication_topics WHERE paper_id = ?",
                (paper_id,),
            )
        ]
        leads[paper_id] = lead
    written = upsert_frontier_candidates(conn, list(leads.values()))

    def _vectors_and_rows() -> None:
        for paper_id, lead in leads.items():
            conn.execute(
                """
                UPDATE discovery_frontier SET (vector, vector_model) = (
                    SELECT embedding, model FROM publication_embeddings WHERE paper_id = ? AND model = ?)
                WHERE frontier_key = ?
                """,
                (paper_id, model, candidate_dedup_key(lead)),
            )
        conn.execute(f"DELETE FROM papers WHERE canonical_paper_id IN ({marks})", ids)
        conn.execute(f"DELETE FROM papers WHERE id IN ({marks})", ids)

    run_write_unit(conn, _vectors_and_rows, label="eval_settings.put_back_as_leads")
    return written


def _restore_as_of_verdicts(conn: sqlite3.Connection, hidden: set[str], cut: str) -> int:
    """Undo the verdicts given after the cut on papers outside the hide (ledger 130).

    Deleting the events after the cut leaves the state they wrote: a paper liked
    later keeps its stars and seeds taste the fold could not have known. Every
    ``paper_action`` event records the state it replaced, so:

    - a rating verdict (like, love, dislike) after the cut: the rating goes back
      to the ``previous_rating`` of the earliest one;
    - a removal after the cut: the paper is back in the Library when the
      removal's ``previous_added_at`` is before the cut, else an unsaved corpus
      work; its rating follows the rule above, so an earlier
      verdict is not overwritten by the removal;
    - an add or a save is membership, which the hide decides by ``added_at``: a
      paper saved after the cut is hidden already, and an add on a paper saved
      before the cut is a re-import (the Pi's rebuild wrote one for every Library
      paper on 2026-11-30, with the previous state "tracked, 0 stars"), not a
      verdict; its default rating is not a verdict either.

    Events are ordered by their second (``created_at``, the cut's resolution)
    and, within one second, by ``context_json.acted_at``. The log only reaches
    back to its first event: a verdict older than that left nothing to undo.

    Parameters
    ----------
    conn : sqlite3.Connection
        The run's copy, inside its write unit.
    hidden : set[str]
        Papers the hide resets itself.
    cut : str
        The fold's as-of time.

    Returns
    -------
    int
        Papers restored.

    Raises
    ------
    SystemExit
        When a later verdict has no previous state, or ties with another in its
        second whose order is lost and whose previous rating differs.
    """
    rows = conn.execute(
        "SELECT entity_id, value, context_json, datetime(created_at) AS second FROM feedback_events "
        "WHERE event_type = 'paper_action' AND entity_type IN ('publication', 'paper') "
        "AND datetime(created_at) >= datetime(?)",
        (cut,),
    ).fetchall()
    keys = ("previous_rating", "previous_status", "previous_added_at")
    by_paper: dict[str, list[tuple[str, str | None, dict]]] = {}
    unresolved: set[str] = set()
    for paper_id, value, context, second in rows:
        event = json.loads(value or "{}") or {}
        if paper_id in hidden or event.get("action") in ("add", "save"):
            continue
        if not all(k in event for k in keys):
            unresolved.add(paper_id)
            continue
        acted_at = (json.loads(context or "{}") or {}).get("acted_at")
        by_paper.setdefault(paper_id, []).append((second, acted_at, event))
    restored = 0
    for paper_id, events in by_paper.items():
        first_second = min(e[0] for e in events)
        tied = [e for e in events if e[0] == first_second]
        # Order inside the second is lost; only an agreement on the earlier rating settles it.
        if any(e[1] is None for e in tied) and len({e[2]["previous_rating"] for e in tied}) > 1:
            unresolved.add(paper_id)
            continue
        earliest = min(tied, key=lambda e: e[1] or "")[2]
        conn.execute(
            "UPDATE papers SET rating = ? WHERE id = ?",
            (int(earliest["previous_rating"] or 0), paper_id),
        )
        removals = sorted(
            (e for e in events if e[2].get("action") == "remove"), key=lambda e: (e[0], e[1] or "")
        )
        if removals:
            removal = removals[0][2]
            saved_at = removal["previous_added_at"] or None
            # In the Library at the cut only when saved before it (the fold's own masking rule);
            # saved after it, the paper is an unsaved corpus work as of the cut.
            in_library = (
                removal["previous_status"] == "library"
                and saved_at
                and conn.execute("SELECT datetime(?) < datetime(?)", (saved_at, cut)).fetchone()[0]
            )
            conn.execute(
                "UPDATE papers SET status = ?, added_at = ? WHERE id = ?",
                ("library", saved_at, paper_id) if in_library else ("tracked", None, paper_id),
            )
        restored += 1
    if unresolved:
        raise SystemExit(
            f"{len(unresolved)} later verdict(s) cannot be undone as of {cut} (no previous state, or tied "
            f"events whose order is lost), e.g. {sorted(unresolved)[:5]}"
        )
    return restored


def screen_prior_exposure(source: Path, plan: dict[str, Any]) -> dict[str, Any]:
    """Leave out of the scored set the Library targets ALMa showed before their save.

    A paper added from outside ALMa can still have been shown first. Read on the
    immutable source, before anything is hidden, per target WORK (every paper row
    of it): (a) an impression (``discovery_impressions.seen_at``) before the
    target's ``added_at``, (b) a deck row (``recommendations.created_at``) before
    it, (c) a Feed row (``feed_items.fetched_at``) before it. (a) and (b) leave
    the scored set; (c) is availability, not proof it was seen, so it stays and is
    counted. A target lands in the first bucket that applies. The hide is
    unchanged: an exposed target is still hidden, only not looked for.

    Parameters
    ----------
    source : Path
        The source database, opened immutable.
    plan : dict[str, Any]
        A Library fold from :func:`holdout_folds`.

    Returns
    -------
    dict[str, Any]
        The plan with ``targets`` narrowed and ``exposure`` (per bucket, the
        targets in it, in target order).
    """
    conn = sqlite3.connect(f"file:{source}?immutable=1", uri=True)
    try:
        rows = conn.execute(
            "SELECT id, openalex_id, doi, title, year, added_at FROM papers"
        ).fetchall()
        work_of = {r[0]: work_key(r[1], r[2], r[3], r[0], year=r[4]) for r in rows}
        added = {r[0]: r[5] for r in rows}
        wanted = {work_of[pid] for pid in plan["targets"]}
        ids_of: dict[str, list[str]] = {}
        for pid, work in work_of.items():
            if work in wanted:
                ids_of.setdefault(work, []).append(pid)
        checks = (
            ("impression", "discovery_impressions", "seen_at"),
            ("recommendation", "recommendations", "created_at"),
            ("feed", "feed_items", "fetched_at"),
        )
        exposure: dict[str, list[str]] = {name: [] for name, _, _ in checks}
        for pid in plan["targets"]:
            ids = ids_of[work_of[pid]]
            marks = ",".join("?" * len(ids))
            for name, table, column in checks:
                if conn.execute(
                    f"SELECT 1 FROM {table} WHERE paper_id IN ({marks}) "
                    f"AND datetime({column}) < datetime(?) LIMIT 1",
                    [*ids, added[pid]],
                ).fetchone():
                    exposure[name].append(pid)
                    break
    finally:
        conn.close()
    shown = set(exposure["impression"]) | set(exposure["recommendation"])
    return {
        **plan,
        "targets": [pid for pid in plan["targets"] if pid not in shown],
        "exposure": exposure,
    }


@contextmanager
def capture_slate_input(path: Path) -> Iterator[None]:
    """Save the exact input of the refresh's slate call to ``path`` (ledger 130 replay).

    Wraps ``alma.application.discovery.build_slate`` (the name the refresh calls)
    for the duration: the admitted pool in its serving order, deep-copied before
    the slate writes its selection onto the dicts, and the keyword arguments
    (limit, floor branches). The real function runs unchanged.

    Parameters
    ----------
    path : Path
        Pickle written at the call.
    """
    import alma.application.discovery as discovery

    real = discovery.build_slate

    def capturing(candidates: list[dict], **kwargs: Any) -> Any:
        pool = copy.deepcopy(list(candidates))
        for candidate in pool:
            candidate.pop("_selection", None)  # the slate's first step drops it too
        path.write_bytes(pickle.dumps({"pool": pool, "kwargs": kwargs}))
        return real(candidates, **kwargs)

    discovery.build_slate = capturing
    try:
        yield
    finally:
        discovery.build_slate = real


def check_consumed_state(conn: sqlite3.Connection, started: datetime) -> dict[str, Any]:
    """Fail when the refresh read state that may carry held-out evidence.

    The preference accumulator stores weights per author, topic and source with
    no record of which paper moved them, so a non-empty one may hold a hidden
    verdict. A stored calibration computed before the run was fitted on the
    unmasked Library. Both are checked after the refresh.

    Parameters
    ----------
    conn : sqlite3.Connection
        The run's copy.
    started : datetime
        When the refresh started (UTC; a naive value is read as UTC).

    Returns
    -------
    dict[str, Any]
        ``preference_profiles`` (rows) and ``calibration_computed_at`` (or None
        when the run scored uncalibrated).

    Raises
    ------
    SystemExit
        On either condition.
    """
    from alma.application.discovery.calibration import CALIBRATION_VIEW_KEY

    def as_utc(moment: datetime) -> datetime:
        return moment if moment.tzinfo else moment.replace(tzinfo=UTC)

    rows = conn.execute("SELECT COUNT(*) FROM preference_profiles").fetchone()[0]
    if rows:
        raise SystemExit(
            f"preference_profiles has {rows} rows: they carry no provenance per paper, so a hidden verdict may be in them"
        )
    row = conn.execute(
        "SELECT computed_at FROM materialized_views WHERE view_key = ?", (CALIBRATION_VIEW_KEY,)
    ).fetchone()
    computed = row[0] if row else None
    if computed and as_utc(datetime.fromisoformat(computed)) < as_utc(started):
        raise SystemExit(
            f"the scoring calibration ({computed}) predates the run ({started}): it was fitted on the unmasked Library"
        )
    return {"preference_profiles": rows, "calibration_computed_at": computed}


def refreshed_deck(conn: sqlite3.Connection, lens_id: str, refreshed: dict | None) -> sqlite3.Row:
    """The suggestion set this refresh wrote, never an older one.

    The refresh returns the id of the set it persisted; without seeds it returns
    early with no id, and the newest set in the copy is then a deck from before
    the hide.

    Parameters
    ----------
    conn : sqlite3.Connection
        The run's copy (``sqlite3.Row`` rows).
    lens_id : str
        The Library lens the run refreshed.
    refreshed : dict or None
        What ``refresh_lens_recommendations`` returned.

    Returns
    -------
    sqlite3.Row
        The set's row (``id``).

    Raises
    ------
    LookupError
        When the refresh named no set, or a set of another lens.
    """
    set_id = (refreshed or {}).get("suggestion_set_id")
    row = (
        conn.execute(
            "SELECT id FROM suggestion_sets WHERE id = ? AND lens_id = ?", (set_id, lens_id)
        ).fetchone()
        if set_id
        else None
    )
    if row is None:
        raise LookupError(
            "the refresh wrote no suggestion set of this lens: "
            + str((refreshed or {}).get("message") or set_id or "no set id returned")
        )
    return row


def _vector_coverage(conn: sqlite3.Connection, model: str) -> dict[str, dict[str, int]]:
    rows = conn.execute(
        """
        SELECT p.status AS status, COUNT(*) AS n,
               SUM(pe.source = 'semantic_scholar') AS s2, SUM(pe.source = 'local') AS local,
               SUM(pe.paper_id IS NULL) AS none
        FROM papers p
        LEFT JOIN publication_embeddings pe ON pe.paper_id = p.id AND pe.model = ?
        WHERE p.status IN ('library', 'tracked')
        GROUP BY p.status
        """,
        (model,),
    ).fetchall()
    return {r["status"]: {k: int(r[k] or 0) for k in ("n", "s2", "local", "none")} for r in rows}


def _outcome_headline(report: dict[str, Any]) -> dict[str, Any]:
    """The rows a reader needs from the outcome evaluation; the full dict is kept beside it."""
    if not report.get("ready"):
        return {"ready": False, "reason": report.get("reason") or report.get("message")}
    what_if, comparisons = report.get("what_if") or {}, report.get("comparisons") or {}
    out: dict[str, Any] = {"ready": True, "n": (report.get("fit") or {}).get("n")}
    for bar in ("random_corpus", "negative"):
        out[bar] = {
            "stored_weights": (comparisons.get(bar) or {}).get("full_score"),
            "default_weights": (what_if.get("shipped_defaults") or {}).get(bar),
            "content_only": (comparisons.get(bar) or {}).get("content_only"),
            "semantic_only": (what_if.get("semantic_only") or {}).get(bar),
        }
    return out


def library_lens_id(conn: sqlite3.Connection) -> str:
    """The id of the active Library lens, the one every evaluation refreshes.

    Raises
    ------
    SystemExit
        When the database has none.
    """
    row = conn.execute(
        "SELECT id FROM discovery_lenses WHERE context_type = 'library_global' AND is_active = 1 "
        "ORDER BY created_at LIMIT 1"
    ).fetchone()
    if row is None:
        raise SystemExit("no active Library lens (context_type 'library_global') in this database")
    return str(row[0])


def run_child(spec: dict[str, Any]) -> None:
    """Runs inside the variant's own process: env is already set, the database is a fresh copy."""
    from alma.api.deps import init_db_schema, open_db_connection
    from alma.application.discovery import refresh_lens_recommendations
    from alma.application.discovery.outcome_eval import evaluate_ranker_outcomes
    from alma.core.db_write import run_write_unit
    from alma.core.settings_helpers import upsert_discovery_setting
    from alma.core.time import utcnow
    from alma.discovery.defaults import DISCOVERY_SETTINGS_DEFAULTS
    from alma.discovery.similarity import get_active_embedding_model

    copy_path = Path(spec["copy"]).resolve()
    timings: dict[str, float] = {}
    init_db_schema()
    conn = open_db_connection()
    opened = Path(conn.execute("PRAGMA database_list").fetchone()[2]).resolve()
    if opened != copy_path:  # never measure, let alone write, anything but this run's copy
        raise SystemExit(f"opened {opened}, expected the copy {copy_path}")

    # 1. settings and transforms, through the one write path
    known = set(DISCOVERY_SETTINGS_DEFAULTS) | {
        r[0] for r in conn.execute("SELECT key FROM discovery_settings")
    }
    unknown = sorted(set(spec["settings"]) - known)
    if unknown:
        raise SystemExit(
            f"unknown Discovery settings {unknown}: not a default and not stored in this database"
        )

    def _prepare() -> dict[str, Any]:
        for key, value in spec["settings"].items():
            upsert_discovery_setting(conn, key, value)
        return {name: TRANSFORMS[name](conn) for name in spec["transforms"]}

    transforms = run_write_unit(conn, _prepare, label="eval_settings.prepare")
    model = get_active_embedding_model(conn)
    result: dict[str, Any] = {
        "transforms": transforms,
        "vector_coverage": _vector_coverage(conn, model),
    }

    # 2. ranking quality (once per variant: it has its own temporal holdout)
    if spec["outcome_eval"]:
        started = time.perf_counter()
        report = evaluate_ranker_outcomes(conn)
        timings["outcome_eval_s"] = round(time.perf_counter() - started, 1)
        result["outcome_eval"] = _outcome_headline(report)
        result["outcome_eval_full"] = report

    # 3. Discovery quality: hide the fold, refresh the Library lens, read what it shows
    held = list(spec["held_out"])
    # The papers to look for (the fold's targets), read while they are still papers.
    target_ids = list(spec["targets"])
    target_rows = {
        r["paper_id"]: r
        for r in conn.execute(
            f"SELECT id AS paper_id, openalex_id, doi, title, year FROM papers WHERE id IN ({','.join('?' * len(target_ids))})",
            target_ids,
        )
    }
    missing = sorted(set(target_ids) - set(target_rows))
    if missing:
        raise SystemExit(f"{len(missing)} targets are not in the copy, e.g. {missing[:5]}")
    result["hidden"] = (
        run_write_unit(
            conn,
            lambda: _hide_held_out(conn, held, cut=spec["cut"], edges_from=spec["edges_from"]),
            label="eval_settings.hide",
        )
        if held
        else {}
    )
    if spec["as_leads"]:
        result["put_back_as_leads"] = _put_back_as_leads(conn, held)
    # What the as-of cut removed beyond the targets themselves, for the report.
    result["as_of"] = (
        {
            "cut": spec["cut"],
            "later_papers": len(set(held) - set(spec["targets"])),
            "later_events": result["hidden"]["feedback_events_after_cut"],
        }
        if spec["cut"]
        else None
    )
    lens_id = library_lens_id(conn)
    run_dir = Path(spec["result"]).parent
    # The masked inputs as the refresh will find them, for native baselines and replays.
    frozen = sqlite3.connect(run_dir / "pre_refresh.db")
    conn.backup(frozen)
    frozen.close()
    refresh_started = utcnow()
    refreshed: dict | None = None
    started = time.perf_counter()
    try:
        with capture_slate_input(run_dir / "slate_input.pkl"):
            refreshed = refresh_lens_recommendations(
                conn,
                lens_id,
                trigger_source="script",
                limit=spec["k"],
                rebuild_branches=True,
            )
    except (
        Exception
    ) as exc:  # recorded per fold; the report shows it and leaves the fold out of Discovery
        import traceback

        result["lens_error"] = f"{type(exc).__name__}: {exc}"
        traceback.print_exc()
    timings["lens_refresh_s"] = round(time.perf_counter() - started, 1)
    result["consumed_state"] = check_consumed_state(conn, refresh_started)
    latest = None
    if "lens_error" not in result:
        try:
            latest = refreshed_deck(conn, lens_id, refreshed)
            # The replay reads this set and no other (the copy may hold older ones).
            result["suggestion_set_id"] = latest["id"]
        except LookupError as exc:  # recorded like a failed refresh: the fold is left out
            result["lens_error"] = str(exc)
    rows = (
        conn.execute(
            "SELECT r.paper_id, r.source_type, p.openalex_id, p.doi, p.title, p.year FROM recommendations r "
            "LEFT JOIN papers p ON p.id = r.paper_id WHERE r.suggestion_set_id = ? ORDER BY r.rank LIMIT ?",
            (latest["id"], spec["k"]),
        ).fetchall()
        if latest
        else []
    )
    result["top_k"] = [r["paper_id"] for r in rows]
    # Decks are compared by WORK: a candidate the refresh adds from outside the corpus gets a new paper id in every
    # run, so two identical decks compared by id looked half different (ledger 109: 23/50 by id, 46/50 by work).
    result["top_k_works"] = [
        work_key(r["openalex_id"], r["doi"], r["title"], r["paper_id"], year=r["year"])
        for r in rows
    ]
    staged: list[dict[str, Any]] = []
    lane_candidates: dict[str, list[str]] = {}
    result["slate_policy"] = None
    if latest:
        # The refresh's own accounting (why a slate is shorter than K, e.g. skipped_duplicate_at_save).
        summary = conn.execute(
            "SELECT retrieval_summary FROM suggestion_sets WHERE id = ?", (latest["id"],)
        ).fetchone()
        try:
            retrieval_summary = json.loads(summary[0] or "{}") or {}
        except (TypeError, ValueError):
            retrieval_summary = {}
        result["refresh_filters"] = retrieval_summary.get("filters")
        # What each retriever returned before scoring and the staging cut.
        lane_candidates = retrieval_summary.get("lane_candidates") or {}
        # The pool sizes around the staging cut, as the refresh stored them.
        diversity = retrieval_summary.get("diversity") or {}
        result["slate_policy"] = {
            name: diversity.get(name) for name in ("candidate_pool", "staged_pool")
        }
        # The staged pool (merged, scored, cut to the staging size) with the
        # retrievers that returned each candidate, for the lane-stage counts. A
        # row whose paper is gone has no identity to match a target and is left out.
        for r in conn.execute(
            "SELECT rc.paper_id, rc.retrieval_hits, p.openalex_id, p.doi, p.title, p.year "
            "FROM discovery_ranking_candidates rc JOIN papers p ON p.id = rc.paper_id "
            "WHERE rc.suggestion_set_id = ? ORDER BY rc.fused_rank",
            (latest["id"],),
        ):
            staged.append(
                {
                    **dict(r),
                    "lanes": sorted(
                        {hit["retriever_id"] for hit in json.loads(r["retrieval_hits"] or "[]")}
                    ),
                }
            )
    if spec.get("slate_metadata"):
        # What a rater sees: the lens as shown, in rank order, with the paper's own metadata.
        meta = (
            {
                r["id"]: dict(r)
                for r in conn.execute(
                    f"SELECT id, doi, openalex_id, title, year, journal, abstract FROM papers "
                    f"WHERE id IN ({','.join('?' * len(rows))})",
                    [r["paper_id"] for r in rows],
                )
            }
            if rows
            else {}
        )
        result["slate"] = [
            {
                **meta.get(r["paper_id"], {"id": r["paper_id"]}),
                "rank": i + 1,
                "lane": r["source_type"],
            }
            for i, r in enumerate(rows)
        ]
    # Counted by work.
    result["held_out"] = held_out_hits(
        [target_rows[pid] for pid in target_ids], rows, staged, lane_candidates
    )
    result["timings"] = timings
    result["heavy_modules_loaded"] = sorted(
        {m.split(".")[0] for m in sys.modules if m.split(".")[0] in HEAVY_MODULES}
    )
    Path(spec["result"]).write_text(json.dumps(result, indent=1, default=str), encoding="utf-8")


# ── parent: orchestrate, aggregate, report ──────────────────────────────────


def write_slate_candidates(
    out_dir: Path, strategy: str, slate: list[dict], lens: str = "library_global"
) -> Path:
    """One JSON line per slate paper, the shared rating-set format (tasks/rating_set, agreed with session 9a).

    The rating page hides strategy and rank from the rater; they are here so a rating
    attaches to every strategy that returned the paper.
    """
    path = out_dir / f"candidates_{strategy}.jsonl"
    with path.open("w", encoding="utf-8") as handle:
        for row in slate:
            handle.write(
                json.dumps(
                    {
                        "paper_id": row.get("id"),
                        "doi": row.get("doi"),
                        "openalex_id": row.get("openalex_id"),
                        "title": row.get("title"),
                        "year": row.get("year"),
                        "venue": row.get("journal"),
                        "abstract": (row.get("abstract") or "")[:300],
                        "strategy": strategy,
                        "rank": row["rank"],
                        "lens": lens,
                        "lane": row.get("lane"),
                    },
                    ensure_ascii=False,
                )
                + "\n"
            )
    return path


def isolated_env(run_dir: Path, copy_path: Path, extra: dict[str, str]) -> dict[str, str]:
    """The environment of one isolated child: its own copy and data folder, offline.

    Every child of an evaluation tool (a settings variant, a simulated user)
    runs ALMa on its own database copy with the network switched off, and
    imports this checkout's package before any other copy.

    Parameters
    ----------
    run_dir : Path
        The child's own folder (data folder and settings file).
    copy_path : Path
        The child's database copy.
    extra : dict[str, str]
        Further variables (a variant's ``env``); none of :data:`RESERVED_ENV`.

    Returns
    -------
    dict[str, str]
        The full environment.

    Raises
    ------
    SystemExit
        When ``extra`` sets a variable the tool owns.
    """
    reserved = RESERVED_ENV & set(extra)
    if reserved:
        raise SystemExit(f"env {sorted(reserved)} is set by the tool")
    return {
        **os.environ,
        **extra,
        "DB_PATH": str(copy_path),
        "DATA_DIR": str(run_dir),
        "ALMA_SETTINGS_PATH": str(run_dir / "settings.json"),
        "ALMA_DISABLE_NETWORK": "1",
        "PYTHONPATH": os.pathsep.join(
            filter(None, [str(REPO / "src"), os.environ.get("PYTHONPATH")])
        ),
    }


def run_isolated(script: Path, spec_path: Path, env: dict[str, str], label: str) -> dict[str, Any]:
    """Run ``script --child spec_path`` in its own process and measure its cost.

    The child's output goes to ``child.log`` beside the spec.

    Parameters
    ----------
    script : Path
        The tool script; it runs its child part on ``--child <spec>``.
    spec_path : Path
        The child's spec file.
    env : dict[str, str]
        From :func:`isolated_env`.
    label : str
        What the child is, for the failure message.

    Returns
    -------
    dict[str, Any]
        ``wall_s``, ``cpu_s`` and ``peak_rss_mb`` of the child.

    Raises
    ------
    SystemExit
        When the child exits with a non-zero code.
    """
    log_path = spec_path.with_name("child.log")
    started = time.perf_counter()
    with open(log_path, "w", encoding="utf-8") as log:
        proc = subprocess.Popen(
            [sys.executable, str(script), "--child", str(spec_path)],
            env=env,
            stdout=log,
            stderr=log,
        )
        _, status, usage = os.wait4(proc.pid, 0)
    wall = round(time.perf_counter() - started, 1)
    if os.waitstatus_to_exitcode(status) != 0:
        raise SystemExit(f"{label} failed; see {log_path}")
    return {
        "wall_s": wall,
        "cpu_s": round(usage.ru_utime + usage.ru_stime, 1),
        "peak_rss_mb": round(usage.ru_maxrss / 1024),
    }


def _run_one(variant: Variant, fold: int, plan: dict[str, Any], args, work: Path) -> dict[str, Any]:
    """Run one variant on one fold in its own process on its own copy, and read its result back.

    Parameters
    ----------
    variant : Variant
        The settings variant.
    fold : int
        Fold index (0-based); the outcome evaluation runs on fold 0 only.
    plan : dict[str, Any]
        The fold as ``holdout_folds`` or ``reference_fold`` returns it:
        ``hide``, ``targets``, ``cut``, ``edges_from``.
    args : argparse.Namespace
        The command-line arguments.
    work : Path
        Directory for the run's copy, spec, result and log.

    Returns
    -------
    dict[str, Any]
        The child's result plus its process cost.
    """
    run_dir = work / f"{variant.name}.fold{fold}"
    copy_path = run_dir / "scholar.db"
    copy_database(args.db, copy_path)
    spec = {
        "copy": str(copy_path),
        "settings": variant.settings,
        "transforms": list(variant.transforms),
        "outcome_eval": fold == 0 and not args.slates_only,
        "slate_metadata": bool(args.slates_only),
        "held_out": plan["hide"],
        "targets": plan["targets"],
        "cut": plan["cut"],
        "edges_from": plan["edges_from"],
        "as_leads": plan.get("as_leads", False),
        "groups": plan["groups"],
        "k": args.k,
        "result": str(run_dir / "result.json"),
    }
    (run_dir / "spec.json").write_text(json.dumps(spec), encoding="utf-8")
    process = run_isolated(
        Path(__file__),
        run_dir / "spec.json",
        isolated_env(run_dir, copy_path, variant.env),
        f"variant {variant.name} fold {fold}",
    )
    result = json.loads((run_dir / "result.json").read_text(encoding="utf-8"))
    result["process"] = process
    if result.get("lens_error"):
        print(
            f"    {variant.name} fold {fold}: lens refresh failed ({result['lens_error']}); copy kept at {copy_path}",
            file=sys.stderr,
            flush=True,
        )
    elif not args.keep_copies:
        copy_path.unlink()
        (run_dir / "pre_refresh.db").unlink()
    return result


def aggregate(
    variants: list[Variant], runs: dict[str, list[dict]], plans: list[dict[str, Any]], k: int
) -> dict[str, Any]:
    """Per variant: outcome headline, pooled held-out recall, lane stages, and the paired difference against the baseline.

    Parameters
    ----------
    variants : list[Variant]
        The variants; the first is the baseline.
    runs : dict[str, list[dict]]
        Per variant, one child result per fold.
    plans : list[dict[str, Any]]
        The fold plans, with ``groups`` (per target paper, the groups the
        paired interval resamples: manuscripts or import batches).
    k : int
        Deck size read back.

    Returns
    -------
    dict[str, Any]
        Baseline, folds used, failures, as-of cuts and per-variant summaries.
    """
    from alma.application.diagnostics_stats import paired_cluster_bootstrap, wilson_interval

    baseline = variants[0].name
    n_folds = len(runs[baseline])
    # Discovery compares variants on the SAME hidden papers, so a fold counts only
    # when its lens refresh worked for every variant.
    usable = [
        f for f in range(n_folds) if not any(runs[v.name][f].get("lens_error") for v in variants)
    ]
    failures = [
        {"variant": v.name, "fold": f, "error": runs[v.name][f]["lens_error"]}
        for v in variants
        for f in range(n_folds)
        if runs[v.name][f].get("lens_error")
    ]
    # The units of the paired comparison: the baseline's target works in the
    # usable folds, each with the groups of its paper rows.
    units = [(f, h["work"]) for f in usable for h in runs[baseline][f]["held_out"]]
    unit_groups = [
        sorted({g for pid in h["paper_ids"] for g in plans[f]["groups"][pid]})
        for f in usable
        for h in runs[baseline][f]["held_out"]
    ]
    summary: dict[str, Any] = {}
    hit_vectors: dict[str, list[int]] = {}
    for v in variants:
        all_folds = runs[v.name]
        folds = [all_folds[f] for f in usable]
        held = [h for run in folds for h in run["held_out"]]
        # Every variant must have looked for the same works in the same order.
        if [(f, h["work"]) for f in usable for h in all_folds[f]["held_out"]] != units:
            raise SystemExit(
                f"variant {v.name} was measured on other target works than the baseline"
            )
        hits = [h for h in held if h["rank"] is not None]
        hit_vectors[v.name] = [1 if h["rank"] is not None else 0 for h in held]
        lanes: dict[str, int] = {}
        for h in hits:
            lanes[h["lane"] or "?"] = lanes.get(h["lane"] or "?", 0) + 1
        # How far the targets got: staged pool, deck; and which
        # retrievers returned the staged ones (a work found by two counts in both).
        staged_by_lane: dict[str, int] = {}
        found_by_lane: dict[str, int] = {}
        for h in held:
            for lane in h["lanes"]:
                staged_by_lane[lane] = staged_by_lane.get(lane, 0) + 1
            for lane in h["found_by"]:
                found_by_lane[lane] = found_by_lane.get(lane, 0) + 1
        summary[v.name] = {
            "description": v.description,
            "env": v.env,
            "settings": v.settings,
            "transforms": list(v.transforms),
            "transform_counts": all_folds[0]["transforms"],
            "vector_coverage": all_folds[0]["vector_coverage"],
            "outcome_eval": all_folds[0].get("outcome_eval"),
            "held_out_n": len(held),
            "recall_hits": len(hits),
            "recall": round(len(hits) / max(1, len(held)), 4),
            "recall_ci95": [round(x, 4) for x in wilson_interval(len(hits), len(held))],
            "mrr": round(sum(1 / h["rank"] for h in hits) / max(1, len(held)), 4),
            "hits_by_lane": lanes,
            "stages": {
                "found": sum(bool(h["found_by"]) for h in held),
                "staged": sum(h["staged"] for h in held),
                "top_k": len(hits),
            },
            "found_by_lane": dict(sorted(found_by_lane.items())),
            "staged_by_lane": dict(sorted(staged_by_lane.items())),
            "timings": {
                "outcome_eval_s": all_folds[0]["timings"].get("outcome_eval_s"),
                "lens_refresh_s_mean": round(
                    sum(r["timings"]["lens_refresh_s"] for r in folds) / max(1, len(folds)), 1
                ),
            },
            "process_max": {
                "cpu_s": max(r["process"]["cpu_s"] for r in all_folds),
                "peak_rss_mb": max(r["process"]["peak_rss_mb"] for r in all_folds),
            },
            "heavy_modules_loaded": sorted(
                {m for r in all_folds for m in r["heavy_modules_loaded"]}
            ),
        }
    for v in variants:
        s = summary[v.name]
        # Paired over the same works, resampling their groups; no usable fold leaves nothing to compare.
        s["vs_baseline"] = (
            paired_cluster_bootstrap(hit_vectors[v.name], hit_vectors[baseline], unit_groups)
            if units
            else {"diff": None, "ci95": None, "groups": 0}
        )
        overlaps = [
            len(set(runs[v.name][f]["top_k_works"]) & set(runs[baseline][f]["top_k_works"]))
            for f in usable
        ]
        s["top_k_overlap_with_baseline"] = round(sum(overlaps) / max(1, len(overlaps)), 1)
    # The as-of cut is the same for every variant (it is computed from the source),
    # so the baseline's runs carry it for the report.
    as_of = [runs[baseline][f]["as_of"] for f in range(n_folds)]
    return {
        "baseline": baseline,
        "k": k,
        "folds_total": n_folds,
        "folds_used": usable,
        "failures": failures,
        "as_of": as_of,
        "groups": len({g for unit in unit_groups for g in unit}),
        "variants": summary,
    }


def _auc(cell: dict | None) -> str:
    if not cell or cell.get("auc") is None:
        return "n/a"
    lo, hi = cell.get("ci95") or (None, None)
    return f"{cell['auc']:.3f} [{lo:.3f}, {hi:.3f}]"


def _pct(part: int, whole: int) -> str:
    return f"{100 * part / whole:.0f}%" if whole else "n/a"


def render_report(meta: dict[str, Any], agg: dict[str, Any]) -> str:
    k, base, rows = agg["k"], agg["baseline"], agg["variants"]
    out = [
        "# Settings evaluation",
        "",
        f"Source: `{meta['db']}` · code `{meta['code']}` · {meta['finished']} · ground truth {meta.get('ground_truth', 'library')} · folds {meta['folds']}"
        + (
            f" x {meta['holdout']} held-out papers"
            if meta.get("ground_truth", "library") == "library"
            else ""
        )
        + f" · top {k}",
        "",
        "Read the intervals: two variants differ only where their intervals do not overlap (AUC), or where the",
        "paired difference interval excludes 0 (Discovery). AUC 0.5 is a coin flip. An interval that includes 0",
        "means the difference is NOT SHOWN, not that the variants are equal: with a few hits per hundred hidden",
        "papers only large differences can show. More folds, a larger --k or more ground truth narrow it.",
        "",
        "## Variants",
        "",
        "| variant | env | settings | transforms |",
        "|---|---|---|---|",
    ]
    for name, s in rows.items():
        env = ", ".join(f"{k_}={v}" for k_, v in s["env"].items()) or "–"
        settings = ", ".join(f"{k_}={v}" for k_, v in s["settings"].items()) or "–"
        out.append(
            f"| **{name}**{' (baseline)' if name == base else ''} | {env} | {settings} | {', '.join(s['transforms']) or '–'} |"
        )
    out += [
        "",
        "## Ranking diagnostics (outcome AUC fits: diagnostic only, never used to choose a setting)",
        "",
        "**Conditional on what ALMa showed and stored.** Kept, rejected and the corpus all come from what ALMa",
        "selected, and the split, the derived signals and the fit's own penalty come from the same data, so",
        "these AUCs describe the scorer and never choose a setting (Codex audit 124, finding 2). The Discovery",
        "section below is the exposure-independent measure.",
        "",
        "| variant | stored weights vs random | stored weights vs rejected | default weights vs random | default weights vs rejected | semantic only vs random |",
        "|---|---|---|---|---|---|",
    ]
    for name, s in rows.items():
        oe = s.get("outcome_eval") or {}
        if not oe.get("ready"):
            out.append(f"| {name} | not ready: {oe.get('reason')} | | | | |")
            continue
        r, n = oe["random_corpus"], oe["negative"]
        out.append(
            f"| {name} | {_auc(r['stored_weights'])} | {_auc(n['stored_weights'])} | {_auc(r['default_weights'])} | {_auc(n['default_weights'])} | {_auc(r['semantic_only'])} |"
        )
    first = next(
        (s["outcome_eval"] for s in rows.values() if (s.get("outcome_eval") or {}).get("ready")),
        None,
    )
    if first and first.get("n"):
        out.append(f"\nPapers judged: {first['n']}.")
    used = agg.get("folds_used", [])
    if meta.get("ground_truth") == "references":
        ref = meta.get("reference") or {}
        out += [
            "",
            f"## Discovery quality (works cited in the owner's own papers, found in the Library lens top {k})",
            "",
            f"Ground truth: {ref.get('targets')} papers here that the owner's {ref.get('owner_papers')} papers cite "
            f"({ref.get('cited_works')} cited works in all); hidden first: {ref.get('hide')} papers (the owner's "
            "own and every cited one, in the Library or not), and the owner's reference lists were deleted, so no saved "
            "verdict or citation edge points at the answer. Exposure-independent.",
            "",
        ]
    else:
        out += [
            "",
            f"## Discovery quality (held-out Library papers found again in the Library lens top {k})",
            *(
                [
                    "",
                    f"Ground truth: the papers kept from the {RECENT_DAYS} days before the newest save, removed from the "
                    "database and put back as new leads.",
                ]
                if meta.get("ground_truth") == "recent"
                else []
            ),
            "",
            f"Folds used: {len(used)} of {agg.get('folds_total', len(used))} (a fold counts when its refresh worked for every variant).",
            "Shown before their save and not looked for (hidden all the same), per fold: "
            + (
                "; ".join(
                    f"{e['impression']} by impression, {e['recommendation']} by deck row "
                    f"({e['feed']} scored targets were in the Feed first)"
                    for e in meta.get("exposure") or []
                )
                or "not screened"
            )
            + ".",
            "Hidden papers: "
            + (
                "Library papers added from outside ALMa (imports, onboarding, browser extension, manual and phone adds), "
                "the exposure-independent ground truth."
                if meta.get("holdout_origin", "outside") == "outside"
                else "any Library paper, including ones ALMa showed first (conditional on ALMa's exposure)."
            ),
            "Each fold is replayed as of its earliest save: Library papers saved later and feedback from then on",
            "are hidden too (they are not looked for).",
            "",
        ]
        for f, cut in enumerate(agg["as_of"]):
            if cut:
                out.append(
                    f"- Fold {f + 1}: as of {cut['cut']}, {cut['later_papers']} Library papers saved later and "
                    f"{cut['later_events']} feedback events from then on were hidden too."
                )
        out.append("")
    unit = (
        "manuscripts citing the work"
        if meta.get("ground_truth") == "references"
        else "import batches (one origin, one day)"
    )
    out += [
        f"Paired intervals (vs baseline) are bootstrapped over the same works resampling {agg['groups']} groups ({unit}):",
        "works that share a group share their fate, so they count as one piece of evidence. A work in several",
        "groups adds an equal share of its weight to each. Recall intervals (Wilson) treat works as independent.",
        "",
    ]
    for fail in agg.get("failures", []):
        out.append(
            f"- **{fail['variant']} fold {fail['fold'] + 1}: lens refresh failed** — `{fail['error']}`"
        )
    if agg.get("failures"):
        out.append("")
    out += [
        "| variant | found (works) | recall [95% CI] | MRR | vs baseline [95% CI] | found by lane | top-k overlap with baseline (same works) |",
        "|---|---|---|---|---|---|---|",
    ]
    for name, s in rows.items():
        lo, hi = s["recall_ci95"]
        vb = s["vs_baseline"]
        diff = (
            "–"
            if name == base or vb["diff"] is None
            else f"{vb['diff']:+.3f} [{vb['ci95'][0]:+.3f}, {vb['ci95'][1]:+.3f}]"
        )
        lanes = ", ".join(f"{lane} {n}" for lane, n in sorted(s["hits_by_lane"].items())) or "–"
        out.append(
            f"| {name} | {s['recall_hits']}/{s['held_out_n']} | {s['recall']:.3f} [{lo:.3f}, {hi:.3f}] | {s['mrr']:.4f} | {diff} | {lanes} | {s['top_k_overlap_with_baseline']}/{k} |"
        )
    out += [
        "",
        "### How far the targets got (lane stages)",
        "",
        "Found: returned by at least one retriever, before scoring and the staging cut. Staged: in the scored pool",
        "the refresh kept (merged, scored, cut to the staging size), with the retrievers that returned it.",
        "",
        "| variant | found by a lane | staged | in top k | found by retriever | staged by retriever |",
        "|---|---|---|---|---|---|",
    ]
    for name, s in rows.items():
        st, n = s["stages"], s["held_out_n"]
        by_lane = ", ".join(f"{lane} {count}" for lane, count in s["staged_by_lane"].items()) or "–"
        found_lane = (
            ", ".join(f"{lane} {count}" for lane, count in s["found_by_lane"].items()) or "–"
        )
        out.append(
            f"| {name} | {st['found']}/{n} | {st['staged']}/{n} | {st['top_k']}/{n} "
            f"| {found_lane} | {by_lane} |"
        )
    out += [
        "",
        "## Vectors, cost and footprint",
        "",
        "| variant | Library with vector | tracked with vector | outcome eval s | lens refresh s (mean) | CPU s (max run) | peak RSS MB | heavy libraries loaded |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for name, s in rows.items():
        cov = s["vector_coverage"]
        lib, trk = cov.get("library", {}), cov.get("tracked", {})
        out.append(
            f"| {name} | {_pct(lib.get('n', 0) - lib.get('none', 0), lib.get('n', 0))} | {_pct(trk.get('n', 0) - trk.get('none', 0), trk.get('n', 0))} "
            f"| {s['timings']['outcome_eval_s']} | {s['timings']['lens_refresh_s_mean']} | {s['process_max']['cpu_s']} | {s['process_max']['peak_rss_mb']} "
            f"| {', '.join(s['heavy_modules_loaded']) or 'none'} |"
        )
    out += [
        "",
        "## Limits",
        "",
        "- The outcome evaluation's own limits apply (`application/discovery/outcome_eval.py` docstring): offline papers carry",
        "  no retrieval evidence, feedback and preference read all-time events, positions were chosen by an earlier ranker.",
        "- The as-of replay hides later Library saves and later feedback events; other state written later (reading",
        "  list of papers outside the Library, the preference accumulator, the stored calibration, derived caches) stays.",
        "- 'Found by a lane' matches a target by its candidate key (DOI, else OpenAlex id, else title and year); a",
        "  lane that returned the work under another identity is not counted.",
        "- Timings come from this machine, one run at a time; compare them with each other, not with another host.",
        "- A transform simulates a state (for example months without local vectors); derived tables built",
        "  from the removed data (author centroids, calibration) are not rebuilt.",
        "",
    ]
    return "\n".join(out)


def _code_version() -> str:
    try:
        head = subprocess.run(
            ["git", "-C", str(REPO), "rev-parse", "--short", "HEAD"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        dirty = subprocess.run(
            ["git", "-C", str(REPO), "status", "--porcelain", "--untracked-files=no"],
            capture_output=True,
            text=True,
        ).stdout.strip()
        return f"{head}{'+dirty' if dirty else ''}"
    except Exception:
        return "unknown"


def main() -> None:
    # The parent reads this checkout's package, as the children do (PYTHONPATH in
    # `_run_one`), never another installed copy.
    sys.path.insert(0, str(REPO / "src"))
    if len(sys.argv) == 3 and sys.argv[1] == "--child":
        run_child(json.loads(Path(sys.argv[2]).read_text(encoding="utf-8")))
        return
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--db",
        type=Path,
        required=True,
        help="source database (a backup); opened immutable, never written",
    )
    parser.add_argument(
        "--variants",
        type=Path,
        required=True,
        help="TOML file of [[variant]] entries; the first is the baseline",
    )
    parser.add_argument(
        "--out", type=Path, required=True, help="directory for report.md and results.json"
    )
    parser.add_argument(
        "--folds", type=int, default=3, help="held-out folds (one lens refresh each per variant)"
    )
    parser.add_argument("--holdout", type=int, default=50, help="Library papers hidden per fold")
    parser.add_argument(
        "--holdout-origin",
        choices=("outside", "any"),
        default="outside",
        help="hidden papers: only those added from outside ALMa (default, exposure-independent) or any",
    )
    parser.add_argument(
        "--k", type=int, default=50, help="lens size read back (what the Library lens shows)"
    )
    parser.add_argument(
        "--work",
        type=Path,
        default=None,
        help="where the copies go (default ~/.cache/alma-eval-settings/<time>)",
    )
    parser.add_argument(
        "--keep-copies", action="store_true", help="keep each run's database copy for inspection"
    )
    parser.add_argument(
        "--slates-only",
        action="store_true",
        help="no evaluation: refresh the Library lens once per variant (nothing hidden) and write "
        "<out>/candidates_<prefix><variant>.jsonl for a blind rating set",
    )
    parser.add_argument(
        "--slate-prefix", default="discovery_", help="strategy name prefix for --slates-only files"
    )
    parser.add_argument(
        "--ground-truth",
        choices=("library", "references", "recent"),
        default="library",
        help="library: hidden Library papers (folds); references: the works cited in the owner's own "
        "papers, one fold (needs --owner-author); recent: the recent papers the owner kept, put back as "
        "new leads, one fold",
    )
    parser.add_argument(
        "--owner-author",
        action="append",
        default=[],
        help="OpenAlex author id of the owner (repeatable); used with --ground-truth references",
    )
    args = parser.parse_args()
    args.db = args.db.expanduser().resolve()
    if not args.db.is_file():
        raise SystemExit(f"no database at {args.db}")
    variants = load_variants(args.variants)
    reference = (
        reference_fold(args.db, args.owner_author) if args.ground_truth == "references" else None
    )
    if args.slates_only:
        folds: list[dict[str, Any]] = [
            {"hide": [], "targets": [], "cut": None, "edges_from": [], "groups": {}}
        ]
    elif reference is not None:
        folds = [reference]
        print(
            f"reference ground truth: {reference['owner_papers']} owner papers, {reference['cited_works']} cited works, "
            f"{len(reference['targets'])} of them here; hiding {len(reference['hide'])} papers "
            f"and the reference lists of {len(reference['edges_from'])}",
            file=sys.stderr,
        )
    else:
        folds = [
            screen_prior_exposure(args.db, plan)
            for plan in (
                [recent_fold(args.db)]
                if args.ground_truth == "recent"
                else holdout_folds(args.db, args.folds, args.holdout, origin=args.holdout_origin)
            )
        ]
        for f, plan in enumerate(folds):
            print(
                f"fold {f + 1}: {len(plan['targets'])} targets scored; shown before their save and left out: "
                f"{len(plan['exposure']['impression'])} by impression, {len(plan['exposure']['recommendation'])} "
                f"by deck row; {len(plan['exposure']['feed'])} were in the Feed first (kept)",
                file=sys.stderr,
            )
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    work = (args.work or Path.home() / ".cache" / "alma-eval-settings" / stamp).expanduser()
    args.out.mkdir(parents=True, exist_ok=True)
    runs: dict[str, list[dict]] = {}
    for variant in variants:
        runs[variant.name] = []
        for f, held in enumerate(folds):
            print(
                f"[{datetime.now():%H:%M:%S}] {variant.name}: fold {f + 1}/{len(folds)}",
                file=sys.stderr,
                flush=True,
            )
            runs[variant.name].append(_run_one(variant, f, held, args, work))
    if args.slates_only:
        for variant in variants:
            run = runs[variant.name][0]
            if run.get("lens_error"):
                raise SystemExit(
                    f"{variant.name}: lens refresh failed ({run['lens_error']}); no candidates written"
                )
            path = write_slate_candidates(
                args.out, f"{args.slate_prefix}{variant.name}", run["slate"]
            )
            print(f"{variant.name}: {len(run['slate'])} papers → {path}", file=sys.stderr)
        return
    meta = {
        "db": str(args.db),
        "code": _code_version(),
        "finished": datetime.now().isoformat(timespec="seconds"),
        "folds": len(folds),
        "holdout": args.holdout,
        "holdout_origin": args.holdout_origin,
        "variants_file": str(args.variants),
        "work": str(work),
        "ground_truth": args.ground_truth,
        "exposure": [
            {name: len(ids) for name, ids in plan["exposure"].items()}
            for plan in folds
            if "exposure" in plan
        ],
        **(
            {
                "reference": {
                    k_: (len(v) if isinstance(v, (list, dict)) else v)
                    for k_, v in reference.items()
                }
            }
            if reference
            else {}
        ),
    }
    agg = aggregate(variants, runs, folds, args.k)
    (args.out / "results.json").write_text(
        json.dumps({"meta": meta, **agg, "runs": runs}, indent=1, default=str), encoding="utf-8"
    )
    (args.out / "report.md").write_text(render_report(meta, agg), encoding="utf-8")
    print(f"report: {args.out / 'report.md'}", file=sys.stderr)


if __name__ == "__main__":
    main()
