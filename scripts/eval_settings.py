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
2. **Discovery quality**: the most recently added Library papers are hidden in
   folds (every trace of your verdict on them is removed from the copy), the
   Library lens is refreshed for real, and the report counts how many hidden
   papers come back in its top K, with a Wilson interval, the mean reciprocal
   rank, the lane that found each one, and a paired difference against the
   baseline variant (the first one).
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
import json
import math
import os
import random
import sqlite3
import subprocess
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import tomllib

REPO = Path(__file__).resolve().parents[1]
HEAVY_MODULES = ("torch", "transformers", "umap", "hdbscan", "numba")
# The tool owns these: they point a run at its own copy and keep it offline.
RESERVED_ENV = frozenset({
    "DB_PATH", "DATA_DIR", "ALMA_SETTINGS_PATH", "ALMA_CONFIG_DIR", "ALMA_ENV",
    "ALMA_DISABLE_NETWORK", "HF_HUB_OFFLINE", "TRANSFORMERS_OFFLINE",
})
VARIANT_KEYS = frozenset({"name", "description", "env", "settings", "transforms"})
# Library papers that ALMa itself showed before you saved them. They are NOT used
# as held-out ground truth by default: a setting judged on what ALMa already
# selects is fit on a biased sample and narrows it further (owner, 2026-11-07,
# memory evaluation-avoid-exposure-loop). Ground truth = papers you found
# without ALMa: imports, the browser extension, manual and phone adds.
# `online_search` (Find & Add) counts as outside: you chose to search, although
# ALMa ranked the results. This tuple is the ONE definition (other analyses
# import it, so the sets cannot drift).
SHOWN_BY_ALMA_ORIGINS = ("discovery", "discovery_save", "discovery_manual", "feed")
BOOTSTRAP_RESAMPLES = 2000
BOOTSTRAP_SEED = 7


# ── data transforms ─────────────────────────────────────────────────────────
# A transform reshapes the COPY before measuring, to simulate a state the
# database is not in yet. Each returns counts for the report. Add one here.

def _drop_local_vectors(conn: sqlite3.Connection) -> dict[str, int]:
    """Delete locally computed vectors: what light mode looks like once only Semantic Scholar supplies them."""
    return {"vectors_removed": conn.execute("DELETE FROM publication_embeddings WHERE source = 'local'").rowcount}


TRANSFORMS: dict[str, Callable[[sqlite3.Connection], dict[str, int]]] = {
    "drop_local_vectors": _drop_local_vectors,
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
        raise SystemExit(f"{path}: unknown top-level keys {sorted(unknown_top)} (allowed: common, variant)")
    common = raw.get("common") or {}
    entries = raw.get("variant") or []
    if not entries:
        raise SystemExit(f"{path}: no [[variant]] entries")
    variants: list[Variant] = []
    for entry in entries:
        for block in (common, entry):
            extra = set(block) - VARIANT_KEYS
            if extra:
                raise SystemExit(f"{path}: unknown keys {sorted(extra)} (allowed: {sorted(VARIANT_KEYS)})")
        name = str(entry.get("name") or "").strip()
        if not name or not name.replace("_", "").replace("-", "").isalnum():
            raise SystemExit(f"{path}: every variant needs a name made of letters, digits, '_' or '-' (got {name!r})")
        env = {**(common.get("env") or {}), **(entry.get("env") or {})}
        reserved = RESERVED_ENV & set(env)
        if reserved:
            raise SystemExit(f"{path}: variant {name}: env {sorted(reserved)} is set by the tool")
        transforms = tuple(common.get("transforms") or ()) + tuple(entry.get("transforms") or ())
        unknown_t = [t for t in transforms if t not in TRANSFORMS]
        if unknown_t:
            raise SystemExit(f"{path}: variant {name}: unknown transforms {unknown_t} (known: {sorted(TRANSFORMS)})")
        variants.append(Variant(
            name=name,
            description=str(entry.get("description") or ""),
            env={str(k): str(v) for k, v in env.items()},
            settings={str(k): str(v) for k, v in {**(common.get("settings") or {}), **(entry.get("settings") or {})}.items()},
            transforms=transforms,
        ))
    names = [v.name for v in variants]
    if len(set(names)) != len(names):
        raise SystemExit(f"{path}: variant names must be unique ({names})")
    return variants


# ── statistics ──────────────────────────────────────────────────────────────

def wilson_interval(hits: int, n: int, z: float = 1.96) -> tuple[float, float]:
    """95% Wilson score interval for a proportion; honest at small n and at 0 hits."""
    if n <= 0:
        return (0.0, 1.0)
    p = hits / n
    denom = 1 + z * z / n
    centre = (p + z * z / (2 * n)) / denom
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / denom
    return (max(0.0, centre - half), min(1.0, centre + half))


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


def paired_difference(a: list[int], b: list[int]) -> dict[str, Any]:
    """Recall difference a − b over the SAME held-out papers, with a paired bootstrap 95% interval."""
    n = len(a)
    if n == 0 or n != len(b):
        return {"diff": None, "ci95": None}
    rng = random.Random(BOOTSTRAP_SEED)
    diffs = []
    for _ in range(BOOTSTRAP_RESAMPLES):
        idx = [rng.randrange(n) for _ in range(n)]
        diffs.append(sum(a[i] - b[i] for i in idx) / n)
    diffs.sort()
    lo = diffs[int(0.025 * BOOTSTRAP_RESAMPLES)]
    hi = diffs[int(0.975 * BOOTSTRAP_RESAMPLES) - 1]
    return {"diff": round((sum(a) - sum(b)) / n, 4), "ci95": [round(lo, 4), round(hi, 4)]}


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


def holdout_folds(source: Path, folds: int, holdout: int, *, origin: str = "outside") -> list[list[str]]:
    """Fold f = the eligible Library papers ranked f*N..(f+1)*N by most recent ``added_at``. Same for every variant.

    ``origin="outside"`` (default): only papers added from outside ALMa (not in
    ``SHOWN_BY_ALMA_ORIGINS``), the exposure-independent ground truth.
    ``origin="any"``: every Library paper, reported as conditional on ALMa's exposure.
    """
    if origin not in ("outside", "any"):
        raise SystemExit(f"--holdout-origin must be 'outside' or 'any', got {origin!r}")
    conn = sqlite3.connect(f"file:{source}?immutable=1", uri=True)
    try:
        library = conn.execute("SELECT COUNT(*) FROM papers WHERE status = 'library'").fetchone()[0]
        where = ""
        params: tuple = ()
        if origin == "outside":
            where = f" AND COALESCE(added_from, '') NOT IN ({','.join('?' * len(SHOWN_BY_ALMA_ORIGINS))})"
            params = SHOWN_BY_ALMA_ORIGINS
        ids = [r[0] for r in conn.execute(
            "SELECT id FROM papers WHERE status = 'library' AND COALESCE(TRIM(added_at), '') != ''"
            f"{where} ORDER BY added_at DESC, id",
            params,
        )]
    finally:
        conn.close()
    need = folds * holdout
    if need > len(ids) or need > library // 2:
        raise SystemExit(
            f"{folds} folds x {holdout} papers: {len(ids)} eligible ({origin}) of {library} Library papers; "
            "a run may hide neither more than the eligible papers nor more than half of the Library"
        )
    return [ids[f * holdout:(f + 1) * holdout] for f in range(folds)]


def reference_fold(source: Path, owner_authors: list[str]) -> dict[str, list[str]]:
    """The works the owner cited in their own papers, as one fold (ledger 108 step 0 / 109 step 3).

    Exposure-independent ground truth: what the owner cited when writing, whatever
    ALMa showed. ``targets`` = papers here whose OpenAlex id is a work referenced by
    a paper with one of ``owner_authors`` (OpenAlex author ids). ``hide`` = the
    owner's own papers and the targets in the Library: their verdicts are removed,
    so neither the owner's reference lists (graph lane) nor the saved targets can
    point Discovery at the answer.
    """
    bare = sorted({a.strip().rsplit("/", 1)[-1].upper() for a in owner_authors if a.strip()})
    if not bare:
        raise SystemExit("--ground-truth references needs --owner-author <OpenAlex author id>")
    conn = sqlite3.connect(f"file:{source}?immutable=1", uri=True)
    try:
        spellings = bare + [f"https://openalex.org/{a}" for a in bare]
        own = [r[0] for r in conn.execute(
            f"SELECT DISTINCT paper_id FROM publication_authors WHERE upper(openalex_id) IN ({','.join('?' * len(spellings))})",
            [x.upper() for x in spellings],
        )]
        if not own:
            raise SystemExit(f"no papers by {bare} in {source}")
        # `publication_references.referenced_work_id` is the number of the OpenAlex work
        # id (W123 -> 123), as `signal_projection` joins it.
        refs = {int(r[0]) for r in conn.execute(
            f"SELECT DISTINCT referenced_work_id FROM publication_references WHERE paper_id IN ({','.join('?' * len(own))})", own
        ) if r[0] is not None}
        targets: list[str] = []
        library_targets: list[str] = []
        for pid, oa, status in conn.execute("SELECT id, openalex_id, status FROM papers WHERE COALESCE(openalex_id, '') != '' ORDER BY id"):
            work = str(oa).rsplit("/", 1)[-1]
            if work[:1].upper() == "W" and work[1:].isdigit() and int(work[1:]) in refs and pid not in own:
                targets.append(pid)
                if status == "library":
                    library_targets.append(pid)
        library_own = [pid for pid, in conn.execute(
            f"SELECT id FROM papers WHERE status = 'library' AND id IN ({','.join('?' * len(own))})", own
        )]
    finally:
        conn.close()
    return {"hide": sorted(set(library_own) | set(library_targets)), "targets": targets,
            "owner_papers": len(own), "cited_works": len(refs)}


# ── child: one variant, one fold, one copy ──────────────────────────────────

def _hide_held_out(conn: sqlite3.Connection, ids: list[str]) -> dict[str, int]:
    """Remove every trace of your verdict on the held-out papers, so nothing about them can teach taste.

    The question is "would Discovery have surfaced this paper before you saved
    it", so the copy must look as if you never had: not in the Library, no
    rating, no feedback event, no earlier recommendation or impression, no
    collection or tag (organisation exists only for Library papers, D5).
    """
    marks = ",".join("?" for _ in ids)
    counts = {"papers": conn.execute(f"UPDATE papers SET status = 'tracked', rating = 0 WHERE id IN ({marks})", ids).rowcount}
    for table, column, extra in (
        ("feedback_events", "entity_id", "AND entity_type = 'publication'"),
        ("recommendations", "paper_id", ""),
        ("discovery_impressions", "paper_id", ""),
        ("collection_items", "paper_id", ""),
        ("publication_tags", "paper_id", ""),
    ):
        counts[table] = conn.execute(f"DELETE FROM {table} WHERE {column} IN ({marks}) {extra}", ids).rowcount
    return counts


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


def run_child(spec: dict[str, Any]) -> None:
    """Runs inside the variant's own process: env is already set, the database is a fresh copy."""
    from alma.api.deps import init_db_schema, open_db_connection
    from alma.application.discovery import refresh_lens_recommendations
    from alma.application.discovery.lens_crud import upsert_setting
    from alma.application.discovery.outcome_eval import evaluate_ranker_outcomes
    from alma.core.compute_profile import compute_profile
    from alma.core.db_write import run_write_unit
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
    known = set(DISCOVERY_SETTINGS_DEFAULTS) | {r[0] for r in conn.execute("SELECT key FROM discovery_settings")}
    unknown = sorted(set(spec["settings"]) - known)
    if unknown:
        raise SystemExit(f"unknown Discovery settings {unknown}: not a default and not stored in this database")

    def _prepare() -> dict[str, Any]:
        for key, value in spec["settings"].items():
            upsert_setting(conn, key, value)
        return {name: TRANSFORMS[name](conn) for name in spec["transforms"]}

    transforms = run_write_unit(conn, _prepare, label="eval_settings.prepare")
    model = get_active_embedding_model(conn)
    result: dict[str, Any] = {
        "profile": compute_profile(conn),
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
    result["hidden"] = (
        run_write_unit(conn, lambda: _hide_held_out(conn, held), label="eval_settings.hide") if held else {}
    )
    lens = conn.execute(
        "SELECT id FROM discovery_lenses WHERE context_type = 'library_global' AND is_active = 1 ORDER BY created_at LIMIT 1"
    ).fetchone()
    if lens is None:
        raise SystemExit("no active Library lens (context_type 'library_global') in this database")
    started = time.perf_counter()
    try:
        refresh_lens_recommendations(conn, lens["id"], trigger_source="script", limit=spec["k"], rebuild_branches=True)
    except Exception as exc:  # recorded per fold; the report shows it and leaves the fold out of Discovery
        import traceback

        result["lens_error"] = f"{type(exc).__name__}: {exc}"
        traceback.print_exc()
    timings["lens_refresh_s"] = round(time.perf_counter() - started, 1)
    latest = None if "lens_error" in result else conn.execute(
        "SELECT id FROM suggestion_sets WHERE lens_id = ? ORDER BY created_at DESC, rowid DESC LIMIT 1", (lens["id"],)
    ).fetchone()
    rows = conn.execute(
        "SELECT r.paper_id, r.source_type, p.openalex_id, p.doi, p.title, p.year FROM recommendations r "
        "LEFT JOIN papers p ON p.id = r.paper_id WHERE r.suggestion_set_id = ? ORDER BY r.rank LIMIT ?",
        (latest["id"], spec["k"]),
    ).fetchall() if latest else []
    rank_of = {r["paper_id"]: (i + 1, r["source_type"]) for i, r in enumerate(rows)}
    result["top_k"] = [r["paper_id"] for r in rows]
    # Decks are compared by WORK: a candidate the refresh adds from outside the corpus gets a new paper id in every
    # run, so two identical decks compared by id looked half different (ledger 109: 23/50 by id, 46/50 by work).
    result["top_k_works"] = [
        work_key(r["openalex_id"], r["doi"], r["title"], r["paper_id"], year=r["year"]) for r in rows
    ]
    if latest:
        # The refresh's own accounting (why a slate is shorter than K, e.g. skipped_duplicate_at_save).
        summary = conn.execute("SELECT retrieval_summary FROM suggestion_sets WHERE id = ?", (latest["id"],)).fetchone()
        try:
            result["refresh_filters"] = (json.loads(summary[0] or "{}") or {}).get("filters")
        except (TypeError, ValueError):
            result["refresh_filters"] = None
    if spec.get("slate_metadata"):
        # What a rater sees: the lens as shown, in rank order, with the paper's own metadata.
        meta = {
            r["id"]: dict(r)
            for r in conn.execute(
                f"SELECT id, doi, openalex_id, title, year, journal, abstract FROM papers "
                f"WHERE id IN ({','.join('?' * len(rows))})",
                [r["paper_id"] for r in rows],
            )
        } if rows else {}
        result["slate"] = [
            {**meta.get(r["paper_id"], {"id": r["paper_id"]}), "rank": i + 1, "lane": r["source_type"]}
            for i, r in enumerate(rows)
        ]
    # The papers to look for: the hidden ones themselves, or a fold's own targets
    # (reference ground truth: the owner's cited works, most of them never hidden).
    result["held_out"] = [
        {"paper_id": pid, "rank": rank_of.get(pid, (None, None))[0], "lane": rank_of.get(pid, (None, None))[1]}
        for pid in (spec.get("targets") or held)
    ]
    result["timings"] = timings
    result["heavy_modules_loaded"] = sorted({m.split(".")[0] for m in sys.modules if m.split(".")[0] in HEAVY_MODULES})
    Path(spec["result"]).write_text(json.dumps(result, indent=1, default=str), encoding="utf-8")


# ── parent: orchestrate, aggregate, report ──────────────────────────────────

def write_slate_candidates(out_dir: Path, strategy: str, slate: list[dict], lens: str = "library_global") -> Path:
    """One JSON line per slate paper, the shared rating-set format (tasks/rating_set, agreed with session 9a).

    The rating page hides strategy and rank from the rater; they are here so a rating
    attaches to every strategy that returned the paper.
    """
    path = out_dir / f"candidates_{strategy}.jsonl"
    with path.open("w", encoding="utf-8") as handle:
        for row in slate:
            handle.write(json.dumps({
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
            }, ensure_ascii=False) + "\n")
    return path

def _run_one(variant: Variant, fold: int, held: list[str] | dict, args, work: Path) -> dict[str, Any]:
    targets = held.get("targets") if isinstance(held, dict) else None
    held = held["hide"] if isinstance(held, dict) else held
    run_dir = work / f"{variant.name}.fold{fold}"
    copy_path = run_dir / "scholar.db"
    copy_database(args.db, copy_path)
    spec = {
        "copy": str(copy_path),
        "settings": variant.settings,
        "transforms": list(variant.transforms),
        "outcome_eval": fold == 0 and not args.slates_only,
        "slate_metadata": bool(args.slates_only),
        "held_out": held,
        "targets": targets,
        "k": args.k,
        "result": str(run_dir / "result.json"),
    }
    (run_dir / "spec.json").write_text(json.dumps(spec), encoding="utf-8")
    env = {
        **os.environ,
        **variant.env,
        "DB_PATH": str(copy_path),
        "DATA_DIR": str(run_dir),
        "ALMA_SETTINGS_PATH": str(run_dir / "settings.json"),
        "ALMA_DISABLE_NETWORK": "1",
        # ALMA_DISABLE_NETWORK covers ALMa's own clients; the model hub needs its own switch.
        "HF_HUB_OFFLINE": "1",
        "TRANSFORMERS_OFFLINE": "1",
        "PYTHONPATH": os.pathsep.join(filter(None, [str(REPO / "src"), os.environ.get("PYTHONPATH")])),
    }
    started = time.perf_counter()
    with open(run_dir / "child.log", "w", encoding="utf-8") as log:
        proc = subprocess.Popen([sys.executable, __file__, "--child", str(run_dir / "spec.json")], env=env, stdout=log, stderr=log)
        _, status, usage = os.wait4(proc.pid, 0)
    wall = round(time.perf_counter() - started, 1)
    if os.waitstatus_to_exitcode(status) != 0:
        raise SystemExit(f"variant {variant.name} fold {fold} failed; see {run_dir / 'child.log'}")
    result = json.loads((run_dir / "result.json").read_text(encoding="utf-8"))
    result["process"] = {"wall_s": wall, "cpu_s": round(usage.ru_utime + usage.ru_stime, 1), "peak_rss_mb": round(usage.ru_maxrss / 1024)}
    if result.get("lens_error"):
        print(f"    {variant.name} fold {fold}: lens refresh failed ({result['lens_error']}); copy kept at {copy_path}",
              file=sys.stderr, flush=True)
    elif not args.keep_copies:
        copy_path.unlink()
    return result


def aggregate(variants: list[Variant], runs: dict[str, list[dict]], k: int) -> dict[str, Any]:
    """Per variant: outcome headline, pooled held-out recall, paired difference and overlap against the baseline."""
    baseline = variants[0].name
    n_folds = len(runs[baseline])
    # Discovery compares variants on the SAME hidden papers, so a fold counts only
    # when its lens refresh worked for every variant.
    usable = [f for f in range(n_folds) if not any(runs[v.name][f].get("lens_error") for v in variants)]
    failures = [
        {"variant": v.name, "fold": f, "error": runs[v.name][f]["lens_error"]}
        for v in variants for f in range(n_folds) if runs[v.name][f].get("lens_error")
    ]
    summary: dict[str, Any] = {}
    hit_vectors: dict[str, list[int]] = {}
    for v in variants:
        all_folds = runs[v.name]
        folds = [all_folds[f] for f in usable]
        held = [h for run in folds for h in run["held_out"]]
        hits = [h for h in held if h["rank"] is not None]
        hit_vectors[v.name] = [1 if h["rank"] is not None else 0 for h in held]
        lanes: dict[str, int] = {}
        for h in hits:
            lanes[h["lane"] or "?"] = lanes.get(h["lane"] or "?", 0) + 1
        summary[v.name] = {
            "description": v.description,
            "env": v.env, "settings": v.settings, "transforms": list(v.transforms),
            "profile": all_folds[0]["profile"],
            "transform_counts": all_folds[0]["transforms"],
            "vector_coverage": all_folds[0]["vector_coverage"],
            "outcome_eval": all_folds[0].get("outcome_eval"),
            "held_out_n": len(held),
            "recall_hits": len(hits),
            "recall": round(len(hits) / max(1, len(held)), 4),
            "recall_ci95": [round(x, 4) for x in wilson_interval(len(hits), len(held))],
            "mrr": round(sum(1 / h["rank"] for h in hits) / max(1, len(held)), 4),
            "hits_by_lane": lanes,
            "timings": {
                "outcome_eval_s": all_folds[0]["timings"].get("outcome_eval_s"),
                "lens_refresh_s_mean": round(sum(r["timings"]["lens_refresh_s"] for r in folds) / max(1, len(folds)), 1),
            },
            "process_max": {
                "cpu_s": max(r["process"]["cpu_s"] for r in all_folds),
                "peak_rss_mb": max(r["process"]["peak_rss_mb"] for r in all_folds),
            },
            "heavy_modules_loaded": sorted({m for r in all_folds for m in r["heavy_modules_loaded"]}),
        }
    for v in variants:
        s = summary[v.name]
        s["vs_baseline"] = paired_difference(hit_vectors[v.name], hit_vectors[baseline])
        overlaps = [len(set(runs[v.name][f]["top_k_works"]) & set(runs[baseline][f]["top_k_works"])) for f in usable]
        s["top_k_overlap_with_baseline"] = round(sum(overlaps) / max(1, len(overlaps)), 1)
    return {"baseline": baseline, "k": k, "folds_total": n_folds, "folds_used": usable, "failures": failures,
            "variants": summary}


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
        f"Source: `{meta['db']}` · code `{meta['code']}` · {meta['finished']} · ground truth {meta.get('ground_truth', 'library')} · folds {meta['folds']}" + (f" x {meta['holdout']} held-out papers" if meta.get("ground_truth", "library") == "library" else "") + f" · top {k}",
        "",
        "Read the intervals: two variants differ only where their intervals do not overlap (AUC), or where the",
        "paired difference interval excludes 0 (Discovery). AUC 0.5 is a coin flip. An interval that includes 0",
        "means the difference is NOT SHOWN, not that the variants are equal: with a few hits per hundred hidden",
        "papers only large differences can show. More folds, a larger --k or more ground truth narrow it.",
        "",
        "## Variants",
        "",
        "| variant | profile | env | settings | transforms |",
        "|---|---|---|---|---|",
    ]
    for name, s in rows.items():
        env = ", ".join(f"{k_}={v}" for k_, v in s["env"].items()) or "–"
        settings = ", ".join(f"{k_}={v}" for k_, v in s["settings"].items()) or "–"
        out.append(f"| **{name}**{' (baseline)' if name == base else ''} | {s['profile']} | {env} | {settings} | {', '.join(s['transforms']) or '–'} |")
    out += ["", "## Ranking quality (outcome evaluation; Feed and Discovery share this scorer)", "",
            "**Conditional on what ALMa showed and stored.** Kept, rejected and the corpus all come from what ALMa",
            "selected, so these AUCs never decide a setting alone; the Discovery section below is the",
            "exposure-independent measure.", "",
            "| variant | stored weights vs random | stored weights vs rejected | default weights vs random | default weights vs rejected | semantic only vs random |",
            "|---|---|---|---|---|---|"]
    for name, s in rows.items():
        oe = s.get("outcome_eval") or {}
        if not oe.get("ready"):
            out.append(f"| {name} | not ready: {oe.get('reason')} | | | | |")
            continue
        r, n = oe["random_corpus"], oe["negative"]
        out.append(f"| {name} | {_auc(r['stored_weights'])} | {_auc(n['stored_weights'])} | {_auc(r['default_weights'])} | {_auc(n['default_weights'])} | {_auc(r['semantic_only'])} |")
    first = next((s["outcome_eval"] for s in rows.values() if (s.get("outcome_eval") or {}).get("ready")), None)
    if first and first.get("n"):
        out.append(f"\nPapers judged: {first['n']}.")
    used = agg.get("folds_used", [])
    if meta.get("ground_truth") == "references":
        ref = meta.get("reference") or {}
        out += ["", f"## Discovery quality (works cited in the owner's own papers, found in the Library lens top {k})", "",
                f"Ground truth: {ref.get('targets')} papers here that the owner's {ref.get('owner_papers')} papers cite "
                f"({ref.get('cited_works')} cited works in all); hidden first: {ref.get('hide')} Library papers (the owner's "
                "own and the cited ones), so no saved verdict or reference list points at the answer. Exposure-independent.", ""]
    else:
        out += ["", f"## Discovery quality (held-out Library papers found again in the Library lens top {k})", "",
                f"Folds used: {len(used)} of {agg.get('folds_total', len(used))} (a fold counts when its refresh worked for every variant).",
                "Hidden papers: " + (
                    "Library papers added from outside ALMa (imports, browser extension, manual and phone adds), "
                    "the exposure-independent ground truth." if meta.get("holdout_origin", "outside") == "outside"
                    else "any Library paper, including ones ALMa showed first (conditional on ALMa's exposure)."
                ), ""]
    for fail in agg.get("failures", []):
        out.append(f"- **{fail['variant']} fold {fail['fold'] + 1}: lens refresh failed** — `{fail['error']}`")
    if agg.get("failures"):
        out.append("")
    out += [
            "| variant | found | recall [95% CI] | MRR | vs baseline [95% CI] | found by lane | top-k overlap with baseline (same works) |",
            "|---|---|---|---|---|---|---|"]
    for name, s in rows.items():
        lo, hi = s["recall_ci95"]
        vb = s["vs_baseline"]
        diff = "–" if name == base or vb["diff"] is None else f"{vb['diff']:+.3f} [{vb['ci95'][0]:+.3f}, {vb['ci95'][1]:+.3f}]"
        lanes = ", ".join(f"{lane} {n}" for lane, n in sorted(s["hits_by_lane"].items())) or "–"
        out.append(f"| {name} | {s['recall_hits']}/{s['held_out_n']} | {s['recall']:.3f} [{lo:.3f}, {hi:.3f}] | {s['mrr']:.4f} | {diff} | {lanes} | {s['top_k_overlap_with_baseline']}/{k} |")
    out += ["", "## Vectors, cost and footprint", "",
            "| variant | Library with vector | tracked with vector | outcome eval s | lens refresh s (mean) | CPU s (max run) | peak RSS MB | heavy libraries loaded |",
            "|---|---|---|---|---|---|---|---|"]
    for name, s in rows.items():
        cov = s["vector_coverage"]
        lib, trk = cov.get("library", {}), cov.get("tracked", {})
        out.append(
            f"| {name} | {_pct(lib.get('n', 0) - lib.get('none', 0), lib.get('n', 0))} | {_pct(trk.get('n', 0) - trk.get('none', 0), trk.get('n', 0))} "
            f"| {s['timings']['outcome_eval_s']} | {s['timings']['lens_refresh_s_mean']} | {s['process_max']['cpu_s']} | {s['process_max']['peak_rss_mb']} "
            f"| {', '.join(s['heavy_modules_loaded']) or 'none'} |"
        )
    out += ["", "## Limits", "",
            "- The outcome evaluation's own limits apply (`application/discovery/outcome_eval.py` docstring): offline papers carry",
            "  no retrieval evidence, feedback and preference read all-time events, positions were chosen by an earlier ranker.",
            "- Held-out papers are hidden one fold at a time; papers you saved later than a fold stay in the Library while it runs.",
            "- Timings come from this machine, one run at a time; compare them with each other, not with another host.",
            "- A transform simulates a state (for example light mode after months without local vectors); derived tables built",
            "  from the removed data (author centroids, calibration) are not rebuilt.", ""]
    return "\n".join(out)


def _code_version() -> str:
    try:
        head = subprocess.run(["git", "-C", str(REPO), "rev-parse", "--short", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()
        dirty = subprocess.run(["git", "-C", str(REPO), "status", "--porcelain", "--untracked-files=no"], capture_output=True, text=True).stdout.strip()
        return f"{head}{'+dirty' if dirty else ''}"
    except Exception:
        return "unknown"


def main() -> None:
    if len(sys.argv) == 3 and sys.argv[1] == "--child":
        run_child(json.loads(Path(sys.argv[2]).read_text(encoding="utf-8")))
        return
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--db", type=Path, required=True, help="source database (a backup); opened immutable, never written")
    parser.add_argument("--variants", type=Path, required=True, help="TOML file of [[variant]] entries; the first is the baseline")
    parser.add_argument("--out", type=Path, required=True, help="directory for report.md and results.json")
    parser.add_argument("--folds", type=int, default=3, help="held-out folds (one lens refresh each per variant)")
    parser.add_argument("--holdout", type=int, default=50, help="Library papers hidden per fold")
    parser.add_argument("--holdout-origin", choices=("outside", "any"), default="outside",
                        help="hidden papers: only those added from outside ALMa (default, exposure-independent) or any")
    parser.add_argument("--k", type=int, default=50, help="lens size read back (what the Library lens shows)")
    parser.add_argument("--work", type=Path, default=None, help="where the copies go (default ~/.cache/alma-eval-settings/<time>)")
    parser.add_argument("--keep-copies", action="store_true", help="keep each run's database copy for inspection")
    parser.add_argument("--slates-only", action="store_true",
                        help="no evaluation: refresh the Library lens once per variant (nothing hidden) and write "
                             "<out>/candidates_<prefix><variant>.jsonl for a blind rating set")
    parser.add_argument("--slate-prefix", default="discovery_", help="strategy name prefix for --slates-only files")
    parser.add_argument("--ground-truth", choices=("library", "references"), default="library",
                        help="library: hidden Library papers (folds); references: the works cited in the owner's own "
                             "papers, one fold (needs --owner-author)")
    parser.add_argument("--owner-author", action="append", default=[],
                        help="OpenAlex author id of the owner (repeatable); used with --ground-truth references")
    args = parser.parse_args()
    args.db = args.db.expanduser().resolve()
    if not args.db.is_file():
        raise SystemExit(f"no database at {args.db}")
    variants = load_variants(args.variants)
    reference = reference_fold(args.db, args.owner_author) if args.ground_truth == "references" else None
    if args.slates_only:
        folds: list = [[]]
    elif reference is not None:
        folds = [reference]
        print(f"reference ground truth: {reference['owner_papers']} owner papers, {reference['cited_works']} cited works, "
              f"{len(reference['targets'])} of them here; hiding {len(reference['hide'])} Library papers", file=sys.stderr)
    else:
        folds = holdout_folds(args.db, args.folds, args.holdout, origin=args.holdout_origin)
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    work = (args.work or Path.home() / ".cache" / "alma-eval-settings" / stamp).expanduser()
    args.out.mkdir(parents=True, exist_ok=True)
    runs: dict[str, list[dict]] = {}
    for variant in variants:
        runs[variant.name] = []
        for f, held in enumerate(folds):
            print(f"[{datetime.now():%H:%M:%S}] {variant.name}: fold {f + 1}/{len(folds)}", file=sys.stderr, flush=True)
            runs[variant.name].append(_run_one(variant, f, held, args, work))
    if args.slates_only:
        for variant in variants:
            run = runs[variant.name][0]
            if run.get("lens_error"):
                raise SystemExit(f"{variant.name}: lens refresh failed ({run['lens_error']}); no candidates written")
            path = write_slate_candidates(args.out, f"{args.slate_prefix}{variant.name}", run["slate"])
            print(f"{variant.name}: {len(run['slate'])} papers → {path}", file=sys.stderr)
        return
    meta = {"db": str(args.db), "code": _code_version(), "finished": datetime.now().isoformat(timespec="seconds"),
            "folds": len(folds), "holdout": args.holdout, "holdout_origin": args.holdout_origin, "variants_file": str(args.variants), "work": str(work),
            "ground_truth": args.ground_truth,
            **({"reference": {k_: (len(v) if isinstance(v, list) else v) for k_, v in reference.items()}} if reference else {})}
    agg = aggregate(variants, runs, args.k)
    (args.out / "results.json").write_text(json.dumps({"meta": meta, **agg, "runs": runs}, indent=1, default=str), encoding="utf-8")
    (args.out / "report.md").write_text(render_report(meta, agg), encoding="utf-8")
    print(f"report: {args.out / 'report.md'}", file=sys.stderr)


if __name__ == "__main__":
    main()
