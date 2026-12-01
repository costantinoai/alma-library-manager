"""Dependency injection for FastAPI routes.

This module provides reusable dependencies for database connections,
plugin registry access, authentication, and other shared resources.

IMPORTANT: All path resolution is delegated to alma.config module.
Do not add hardcoded paths here.

The codebase uses a **single** unified database (scholar.db).
The canonical dependency is ``get_db()``.

Schema initialisation is performed **once** at startup via
``init_db_schema()``, called from the FastAPI lifespan handler.
``get_db()`` is a lightweight per-request connection provider that
does no DDL work, eliminating lock contention with background jobs.

v3 Schema: UUID-based papers table, discovery lenses, feed items,
Clean reset — no migration code.
"""

import logging
import os
import sqlite3
import stat
import threading
from collections.abc import Callable, Generator
from pathlib import Path

from fastapi import Depends, Header, HTTPException, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from alma.config import (
    get_data_dir,
    get_db_path,
)
from alma.core.migrations import apply_pending_migrations, stamp_schema_version
from alma.core.sqlite_config import SQLITE_CONNECT_TIMEOUT_S, apply_busy_timeout
from alma.discovery.defaults import DISCOVERY_SETTINGS_DEFAULTS
from alma.plugins.registry import PluginRegistry
from alma.plugins.registry import get_plugin_registry as runtime_plugins

logger = logging.getLogger(__name__)
_schema_init_lock = threading.Lock()
_schema_initialized = False
_schema_initialized_path: str | None = None


# Security
security = HTTPBearer(auto_error=False)


# Configuration helpers (now delegated to config module)
def _data_dir() -> str:
    """Get data directory path as string.

    DEPRECATED: Use alma.config.get_data_dir() directly.
    Kept for backward compatibility.
    """
    return str(get_data_dir())


def _db_path() -> str:
    """Get the unified database path as string."""
    return str(get_db_path())


def normalize_author_id(raw_id: str | None) -> str | None:
    """Normalize an OpenAlex author ID to bare canonical form (``A1234567890``).

    Delegates to the single canonical normalizer (43.4). This weak local copy
    used to only strip the two URL prefixes — no case-fold, no bare
    ``openalex.org/`` strip, no ``%3A`` repair — so an under-normalized id could
    reach ``POST /authors`` and later spawn a duplicate profile. Returns ``None``
    for empty/invalid input (this call site's strict contract).
    """
    from alma.core.utils import normalize_openalex_id

    return normalize_openalex_id(raw_id) or None


# API key for authentication (None or empty = no auth required)
_api_key_raw = os.getenv("API_KEY", "")
API_KEY = _api_key_raw.strip() if _api_key_raw else None


# ============================================================================
# Database Schema Initialisation (run once at startup)
# ============================================================================


def _detect_default_python_env() -> tuple[str, str]:
    """Pick a sensible default Python environment for AI dependencies.

    The Docker images bundle a fully-populated venv at ``/opt/venv``;
    when that's present, point the AI dependency resolver at it so the
    UI shows a green-light environment out of the box. Bare-metal
    source installs default to the repo-local ``.venv`` documented in
    the install guide, so Settings points at the same environment users
    create for torch / transformers / adapters.
    """
    docker_venv = "/opt/venv"
    if os.path.isfile(os.path.join(docker_venv, "bin", "python")):
        return ("venv", docker_venv)
    repo_root = Path(__file__).resolve().parents[3]
    return ("venv", str(repo_root / ".venv"))


_default_env_type, _default_env_path = _detect_default_python_env()


def default_ai_provider() -> str:
    """Environment-aware default for ``ai.provider``.

    Returns ``"local"`` when the local SPECTER2 stack (torch / transformers /
    adapters / numpy) is importable in this interpreter, else ``"none"``. Uses
    ``find_spec`` only — no heavy import. This makes local vector compute follow
    the environment so corpus coverage converges to the local ceiling on a
    torch-capable box, while torch-less deployments stay S2-only. See
    tasks/PRODUCT_DECISIONS.md D19 (task 47 Phase 9).

    ``ALMA_DEFAULT_AI_PROVIDER`` (``none`` or ``local``) forces the default
    regardless of the environment — an ops escape hatch (e.g. pin ``none`` on a
    torch-capable host) and what the test suite sets for deterministic,
    host-independent runs. Any other value is ignored.
    """
    override = os.environ.get("ALMA_DEFAULT_AI_PROVIDER", "").strip().lower()
    if override in ("none", "local"):
        return override
    from alma.ai.import_state import module_available

    if all(module_available(m) for m in ("adapters", "transformers", "torch", "numpy")):
        return "local"
    # No torch, but the converted SPECTER2 model of the lite image is there
    # (ledger 121): the small ONNX embedder is the local provider.
    from alma.discovery import onnx_embedder

    if onnx_embedder.model_present():
        return "local"
    return "none"


_DEFAULT_DISCOVERY_SETTINGS = dict(DISCOVERY_SETTINGS_DEFAULTS)
_DEFAULT_DISCOVERY_SETTINGS.update(
    {
        # ai.provider gates LOCAL embedding computation. Semantic Scholar's
        # pre-computed SPECTER2 vectors always get fetched for any paper with a
        # DOI/s2_id via the separate fetch_source layer (~55% corpus ceiling);
        # "local" additionally computes the residual locally within the same
        # SPECTER2 space (→ ~82%+). The default now FOLLOWS THE ENVIRONMENT:
        # "local" when the AI extras (torch/transformers/adapters) are
        # importable, else "none" (see default_ai_provider). This overrides the
        # historical opt-in "none" so corpus vector coverage converges without a
        # manual click on a torch-capable box — task 47 Phase 9,
        # tasks/PRODUCT_DECISIONS.md D19. Users can still set "none" in
        # Settings → AI & embeddings (a one-time migration won't re-flip it).
        "ai.provider": default_ai_provider(),
        "ai.python_env_type": _default_env_type,
        "ai.python_env_path": _default_env_path,
    }
)


def _safe_execute(conn: sqlite3.Connection, sql: str) -> None:
    try:
        conn.execute(sql)
    except sqlite3.OperationalError:
        logger.debug("Skipping schema statement: %s", sql, exc_info=True)


def _raise_unwritable_volume_error(path: Path, exc: OSError) -> "RuntimeError":
    """Actionable error when a sidecar can't be removed because its PARENT
    directory is unwritable (43.7).

    The docker-compose service runs as ``10001:10001``; a data/config volume
    first populated under the previous ``0:0`` (root) is root-owned, so the
    non-root process can't unlink the stale WAL/SHM sidecars — the bare OSError
    surfaces as an opaque "unable to open database file". Name the path and the
    one-time ownership fix instead.
    """
    return RuntimeError(
        "SQLite sidecar could not be removed — its data volume is owned by "
        "another user (a volume first created under root, now run as "
        "10001:10001). Fix the ownership once, then restart:\n"
        f"    docker compose run --user 0 --rm <service> chown -R 10001:10001 /data /config\n"
        f"Offending path: {_sidecar_details(path)} (parent dir: {path.parent})"
    )


def _sidecar_details(path: Path) -> str:
    try:
        st = path.stat()
    except OSError as exc:
        return f"{path} (stat failed: {exc})"
    return (
        f"{path} (uid={st.st_uid}, gid={st.st_gid}, "
        f"mode={stat.filemode(st.st_mode)}, size={st.st_size})"
    )


def _ensure_sqlite_sidecar_writable(path: Path) -> bool:
    """Return whether SQLite can open a sidecar for writing.

    A previous container/user may have left ``scholar.db-wal`` or
    ``scholar.db-shm`` with stale permissions. First try the harmless
    same-owner repair (add user read/write); if that is not allowed, the
    caller decides whether the sidecar is safe to recreate.
    """
    if not path.exists():
        return True

    def _append_open_ok() -> bool:
        try:
            with path.open("ab"):
                pass
            return True
        except OSError:
            return False

    if _append_open_ok():
        return True

    try:
        current = path.stat().st_mode
        path.chmod(current | stat.S_IRUSR | stat.S_IWUSR)
    except OSError:
        pass
    return _append_open_ok()


def _repair_stale_sqlite_sidecars(db_path: Path) -> None:
    """Repair stale WAL sidecars before opening the DB.

    ``-shm`` is a transient WAL index and can be recreated. A zero-byte
    ``-wal`` contains no frames and can also be recreated. A non-empty WAL
    may contain committed transactions that have not been checkpointed, so
    failing loudly is the only data-preserving automatic behavior.
    """
    if not db_path.exists():
        return

    wal_path = db_path.with_name(f"{db_path.name}-wal")
    shm_path = db_path.with_name(f"{db_path.name}-shm")

    if wal_path.exists() and not _ensure_sqlite_sidecar_writable(wal_path):
        try:
            wal_size = wal_path.stat().st_size
        except OSError as exc:
            raise RuntimeError(
                "SQLite WAL sidecar exists but is not writable and could not "
                f"be inspected: {_sidecar_details(wal_path)}"
            ) from exc
        if wal_size > 0:
            raise RuntimeError(
                "SQLite WAL sidecar is not writable and contains data, so ALMa "
                "will not delete it automatically. Stop all ALMa processes and "
                "fix the data-volume ownership before restarting: "
                f"{_sidecar_details(wal_path)}"
            )
        try:
            wal_path.unlink()
        except OSError as exc:
            raise _raise_unwritable_volume_error(wal_path, exc) from exc
        logger.warning(
            "Removed stale zero-byte SQLite WAL sidecar so SQLite can recreate it: %s",
            wal_path,
        )

    if shm_path.exists() and not _ensure_sqlite_sidecar_writable(shm_path):
        try:
            shm_path.unlink()
        except OSError as exc:
            raise _raise_unwritable_volume_error(shm_path, exc) from exc
        logger.warning(
            "Removed stale SQLite SHM sidecar so SQLite can recreate it: %s",
            shm_path,
        )


def init_db_schema() -> None:
    """Create all tables and seed defaults.

    Call this **once** during application startup (from the FastAPI lifespan
    handler).  This keeps heavy DDL work out of per-request ``get_db()``,
    eliminating SQLite lock contention with background jobs.

    v3 schema: clean reset with UUID-based papers, discovery lenses and feed
    items. An add-on's tables are not here: ``alma.core.addons`` creates them.
    """
    global _schema_initialized, _schema_initialized_path

    with _schema_init_lock:
        db_path = Path(_db_path())
        db_path_str = str(db_path)
        if _schema_initialized and _schema_initialized_path == db_path_str:
            return
        db_path.parent.mkdir(parents=True, exist_ok=True)
        _repair_stale_sqlite_sidecars(db_path)

        db = db_path_str
        conn = sqlite3.connect(db, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        try:
            # ---- SQLite performance pragmas ----
            # auto_vacuum=INCREMENTAL must be set BEFORE any tables are
            # created — its mode is locked once the file has content.
            # The scheduled `db_maintenance` job calls
            # `PRAGMA incremental_vacuum` daily to release freed pages.
            conn.execute("PRAGMA auto_vacuum=INCREMENTAL")
            conn.execute("PRAGMA journal_mode=WAL")
            apply_busy_timeout(conn)
            conn.execute("PRAGMA foreign_keys=ON")

            # Versioned migrations bring any pre-existing older DB to the
            # current shape BEFORE the bootstrap DDL below asserts indexes
            # (legacy identifier heals must precede the partial UNIQUE
            # indexes). Fresh DBs skip this entirely — the bootstrap DDL
            # creates the current shape and `stamp_schema_version` pins
            # PRAGMA user_version at the end. Every schema mutation lives
            # in alma.core.migrations; the DDL below is current-shape only.
            apply_pending_migrations(conn)

            # ==============================================================
            # CORE: Papers
            # ==============================================================
            from alma.core.paper_tiers import INGEST_TIER_COLUMN_DDL

            conn.execute(
                f"""CREATE TABLE IF NOT EXISTS papers (
                    id TEXT PRIMARY KEY,

                    -- Core bibliographic data
                    title TEXT NOT NULL,
                    -- Dedup key, `normalize_title_key(title)`; NULL = not keyed
                    -- yet. Owner: `alma.core.paper_updates` (migration 61).
                    title_key TEXT,
                    authors TEXT,
                    year INTEGER,
                    journal TEXT,
                    abstract TEXT,
                    url TEXT,
                    doi TEXT,
                    publication_date TEXT,

                    -- OpenAlex metadata
                    openalex_id TEXT,
                    -- Semantic Scholar identifiers
                    semantic_scholar_id TEXT,
                    semantic_scholar_corpus_id TEXT,
                    -- Other external ids OpenAlex gives (bare digits; pmcid
                    -- as PMC<digits>): S2 batch lookup keys for a work
                    -- without a DOI. Same DDL as migration 64.
                    pmid TEXT,
                    pmcid TEXT,
                    mag_id TEXT,
                    work_type TEXT,
                    language TEXT,
                    is_oa INTEGER DEFAULT 0,
                    oa_status TEXT,
                    oa_url TEXT,
                    is_retracted INTEGER DEFAULT 0,
                    fwci REAL,
                    cited_by_count INTEGER DEFAULT 0,
                    cited_by_percentile_min REAL,
                    cited_by_percentile_max REAL,
                    referenced_works_count INTEGER DEFAULT 0,

                    -- Bibliographic details
                    volume TEXT,
                    issue TEXT,
                    first_page TEXT,
                    last_page TEXT,
                    institutions_count INTEGER DEFAULT 0,
                    countries_count INTEGER DEFAULT 0,

                    -- JSON fields
                    keywords TEXT,
                    sdgs TEXT,
                    counts_by_year TEXT,

                    -- Status lifecycle: tracked | library | dismissed | removed
                    status TEXT NOT NULL DEFAULT 'tracked',

                    -- Reading lifecycle (D2: orthogonal to membership)
                    reading_status TEXT DEFAULT NULL,

                    -- S2 enrichments: tldr is a 1-2 sentence AI summary
                    -- (dense in CS + biomedicine); influential_citation_count
                    -- supplements raw cited_by_count in citation_quality.
                    tldr TEXT,
                    influential_citation_count INTEGER DEFAULT 0,

                    -- Preprint↔journal dedup (2026-04-24): the preprint row
                    -- points at its published journal twin and is filtered
                    -- out of Library + Discovery lists. NULL = canonical.
                    -- See alma.application.preprint_dedup.
                    canonical_paper_id TEXT,
                    preprint_source TEXT, -- arxiv / biorxiv / psyrxiv / osf / chemrxiv

                    -- Paper components (part-of, NOT dedup): a figure / SI file
                    -- / author-response / dataset points at its parent paper
                    -- and is hidden from the Feed list (shown in the paper
                    -- popup instead). NULL/NULL = a normal standalone paper.
                    -- See alma.core.components.
                    parent_paper_id TEXT,
                    component_type TEXT, -- figure | supplementary | peer_review | dataset

                    -- Library metadata (populated when status = 'library')
                    rating INTEGER DEFAULT 0,
                    notes TEXT,
                    added_at TEXT,
                    added_from TEXT,

                    -- Signal aggregation
                    global_signal_score REAL DEFAULT 0.0,

                    -- Ingest tier (ledger 106 step 1b, alma.core.paper_tiers):
                    -- 'full' = maintained, re-checked, counted by Health;
                    -- 'light' = fetched once, no upkeep, promoted on
                    -- follow / save / shown. Same DDL as migration 63.
                    ingest_tier {INGEST_TIER_COLUMN_DDL},

                    -- Resolution tracking (for imports)
                    openalex_resolution_status TEXT,
                    openalex_resolution_reason TEXT,
                    openalex_resolution_updated_at TEXT,

                    -- Provenance and ownership
                    author_id TEXT DEFAULT '',
                    source_id TEXT DEFAULT '',
                    fetched_at TEXT,
                    created_at TEXT DEFAULT (datetime('now')),
                    updated_at TEXT DEFAULT (datetime('now'))
                )"""
            )
            from alma.core.components import ORPHAN_COMPONENT_INDEX_SQL
            from alma.core.paper_groups import PREPRINT_YEAR_INDEX_SQL
            from alma.core.paper_tiers import TIER_DDL
            from alma.core.paper_updates import TITLE_KEY_DDL

            for idx_sql in [
                "CREATE INDEX IF NOT EXISTS idx_papers_status ON papers(status)",
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_papers_openalex_id ON papers(openalex_id) WHERE openalex_id IS NOT NULL",
                "CREATE INDEX IF NOT EXISTS idx_papers_semantic_scholar_id ON papers(semantic_scholar_id)",
                "CREATE INDEX IF NOT EXISTS idx_papers_doi ON papers(doi)",
                # Duplicate lookup matches DOIs case-insensitively
                # (`core.utils.resolve_existing_paper_ids`); without this
                # expression index every lookup scanned the whole table.
                "CREATE INDEX IF NOT EXISTS idx_papers_doi_lower ON papers(lower(doi))",
                "CREATE INDEX IF NOT EXISTS idx_papers_year ON papers(year DESC)",
                "CREATE INDEX IF NOT EXISTS idx_papers_title ON papers(title)",
                "CREATE INDEX IF NOT EXISTS idx_papers_added_at ON papers(added_at DESC)",
                "CREATE INDEX IF NOT EXISTS idx_papers_signal ON papers(global_signal_score DESC)",
                "CREATE INDEX IF NOT EXISTS idx_papers_resolution ON papers(openalex_resolution_status)",
                "CREATE INDEX IF NOT EXISTS idx_papers_canonical ON papers(canonical_paper_id) WHERE canonical_paper_id IS NOT NULL",
                "CREATE INDEX IF NOT EXISTS idx_papers_parent ON papers(parent_paper_id) WHERE parent_paper_id IS NOT NULL",
                ORPHAN_COMPONENT_INDEX_SQL,
                PREPRINT_YEAR_INDEX_SQL,
                # The dedup title key: its (title_key, year) index and the
                # trigger that clears a key when its title changes.
                *TITLE_KEY_DDL,
                # The LIGHT index and the trigger that keeps Library / Inbox
                # rows FULL (`alma.core.paper_tiers`).
                *TIER_DDL,
            ]:
                _safe_execute(conn, idx_sql)

            # The relationship pointers guard themselves: no self-link, no
            # pointer to a paper that is not there. One owner for the DDL,
            # shared with migration 42 (`core.paper_groups`).
            from alma.core.paper_groups import PAPER_GROUP_POINTER_DDL

            for trigger_sql in PAPER_GROUP_POINTER_DDL:
                _safe_execute(conn, trigger_sql)

            # ==============================================================
            # CORE: Authors
            # ==============================================================
            conn.execute(
                """CREATE TABLE IF NOT EXISTS authors (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    openalex_id TEXT,
                    orcid TEXT,
                    scholar_id TEXT,
                    affiliation TEXT,
                    citedby INTEGER DEFAULT 0,
                    h_index INTEGER DEFAULT 0,
                    interests TEXT,
                    url_picture TEXT,
                    works_count INTEGER DEFAULT 0,
                    last_fetched_at TEXT,
                    cited_by_year TEXT,
                    institutions TEXT,
                    email_domain TEXT,
                    added_at TEXT,

                    -- Author classification
                    author_type TEXT DEFAULT 'background',

                    -- Identity resolution (+ Phase D hierarchical-resolver
                    -- columns, 2026-04-24: method / confidence / evidence)
                    id_resolution_status TEXT,
                    id_resolution_reason TEXT,
                    id_resolution_updated_at TEXT,
                    id_resolution_method TEXT,
                    id_resolution_confidence REAL,
                    id_resolution_evidence TEXT,
                    semantic_scholar_id TEXT,

                    -- Soft-removal lifecycle (2026-04-26) — mirrors
                    -- papers.status (D3): 'removed' rows stay readable as
                    -- a negative signal but leave bulk refresh + the
                    -- canonical author list.
                    status TEXT DEFAULT 'active',

                    -- Stable dedup identity; values recomputed by
                    -- library/deduplication.ensure_stable_ids.
                    author_uid TEXT,

                    -- ORCID-dedup sweep freshness (2026-06-28): when the
                    -- ORCID sweep last scanned this author. NULL = never
                    -- swept = pending; drives the Health dedup card's
                    -- truthful pending count (migration 24).
                    orcid_swept_at TEXT
                )"""
            )

            # `is_owner`: onboarding marks the user's own author profile as
            # the "owner". Single-user app, so the partial unique index
            # enforces at most one owner row at the DB level. Used by
            # /onboarding for has_owner detection and the "this is you" badge.
            conn.execute(
                """CREATE TABLE IF NOT EXISTS followed_authors (
                    author_id TEXT PRIMARY KEY,
                    followed_at TEXT NOT NULL,
                    notify_new_papers INTEGER DEFAULT 1,
                    is_owner INTEGER NOT NULL DEFAULT 0
                )"""
            )
            _safe_execute(
                conn,
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_followed_authors_one_owner "
                "ON followed_authors(is_owner) WHERE is_owner = 1",
            )

            # Dedup review queue (migrations 25/26): the scan records mergeable
            # pairs here from TWO sources — `source` 'orcid' (shared ORCID) or
            # 'name' (name/initials heuristic) with a `confidence` tier; the Health
            # merge card counts + lists them; a row is consumed when merged.
            conn.execute(
                """CREATE TABLE IF NOT EXISTS author_merge_candidates (
                    id TEXT PRIMARY KEY,
                    primary_author_id TEXT NOT NULL,
                    alt_author_id TEXT NOT NULL,
                    alt_openalex_id TEXT,
                    shared_orcid TEXT,
                    papers_estimate INTEGER DEFAULT 0,
                    discovered_at TEXT,
                    source TEXT DEFAULT 'orcid',
                    confidence TEXT,
                    alt_name TEXT,
                    UNIQUE (primary_author_id, alt_author_id)
                )"""
            )
            from alma.core.paper_groups import (
                PAPER_GROUP_REJECTIONS_DDL,
                PAPER_RELATIONS_DDL,
                PAPER_RELATIONS_INDEX_DDL,
            )

            conn.execute(PAPER_GROUP_REJECTIONS_DDL)
            conn.execute(PAPER_RELATIONS_DDL)
            conn.execute(PAPER_RELATIONS_INDEX_DDL)
            from alma.core.author_identity import AUTHOR_MERGES_DDL, AUTHOR_MERGES_INDEX_DDL

            conn.execute(AUTHOR_MERGES_DDL)
            conn.execute(AUTHOR_MERGES_INDEX_DDL)

            # Rejected merge pairs (migration 26): a user "no, not the same person"
            # is permanent — every detector skips the unordered pair forever, so a
            # rejected suggestion is never resurfaced. Canonical lo/hi ordering
            # makes it direction-independent.
            conn.execute(
                """CREATE TABLE IF NOT EXISTS author_merge_rejections (
                    id TEXT PRIMARY KEY,
                    author_id_lo TEXT NOT NULL,
                    author_id_hi TEXT NOT NULL,
                    source TEXT,
                    reason TEXT,
                    rejected_at TEXT,
                    UNIQUE (author_id_lo, author_id_hi)
                )"""
            )

            # "Not a duplicate" verdicts for the suggestion rail (migration 27):
            # a suggested OpenAlex id the user said is NOT the followed author it
            # name-matched, so it returns to the normal follow rail.
            conn.execute(
                """CREATE TABLE IF NOT EXISTS author_suggestion_not_duplicate (
                    openalex_id TEXT PRIMARY KEY,
                    created_at TEXT
                )"""
            )

            # Terminal outcome of a suggested-author paper seed (migration 33):
            # `status='exhausted'` means OpenAlex holds fewer than two works for
            # them, so no repair can ever place them on the author map. The
            # `authors.unplaceable` health row reports these as `exhausted`
            # rather than counting them as outstanding work forever.
            conn.execute(
                """CREATE TABLE IF NOT EXISTS author_seed_status (
                    author_openalex_id TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    declared_works INTEGER,
                    local_papers INTEGER,
                    reason TEXT,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    updated_at TEXT
                )"""
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_author_seed_status_status "
                "ON author_seed_status(status)"
            )

            # Delivery ledger for the channel-agnostic Inbox (migration 34).
            # Records MESSAGES, never papers: a resolved capture is an ordinary
            # `papers` row at `status='inbox'`. Three jobs — idempotency for
            # at-least-once channel delivery (`UNIQUE(channel, external_id)`),
            # a durable home for messages that resolved to no paper, and the
            # poll cursor (`MAX(external_id)` per channel).
            conn.execute(
                """CREATE TABLE IF NOT EXISTS inbox_messages (
                    id TEXT PRIMARY KEY,
                    channel TEXT NOT NULL,
                    external_id TEXT NOT NULL,
                    received_at TEXT NOT NULL,
                    raw_text TEXT,
                    extracted_json TEXT NOT NULL DEFAULT '{}',
                    outcome TEXT NOT NULL,
                    paper_id TEXT REFERENCES papers(id) ON DELETE SET NULL,
                    error TEXT,
                    metadata_json TEXT NOT NULL DEFAULT '{}',
                    created_at TEXT NOT NULL,
                    archived_at TEXT,
                    retry_input TEXT,
                    updated_at TEXT,
                    UNIQUE(channel, external_id)
                )"""
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_inbox_messages_cursor "
                "ON inbox_messages(channel, external_id DESC)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_inbox_messages_outcome "
                "ON inbox_messages(outcome, received_at DESC)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_inbox_messages_attention "
                "ON inbox_messages(archived_at, outcome, received_at DESC)"
            )

            conn.execute(
                """CREATE TABLE IF NOT EXISTS author_enrichment_status (
                    author_id TEXT NOT NULL REFERENCES authors(id) ON DELETE CASCADE,
                    source TEXT NOT NULL,
                    purpose TEXT NOT NULL,
                    lookup_key TEXT NOT NULL DEFAULT '',
                    fields_key TEXT NOT NULL DEFAULT '',
                    status TEXT NOT NULL,
                    reason TEXT,
                    fields_requested_json TEXT,
                    fields_filled_json TEXT,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    last_attempt_at TEXT,
                    next_retry_at TEXT,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (author_id, source, purpose)
                )"""
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_author_enrichment_status_lookup "
                "ON author_enrichment_status(source, purpose, lookup_key, fields_key, status)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_author_enrichment_status_retry "
                "ON author_enrichment_status(source, purpose, status, next_retry_at)"
            )
            conn.execute(
                """CREATE TABLE IF NOT EXISTS author_affiliation_evidence (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    author_id TEXT NOT NULL REFERENCES authors(id) ON DELETE CASCADE,
                    source TEXT NOT NULL,
                    institution_openalex_id TEXT,
                    institution_ror TEXT,
                    institution_name TEXT NOT NULL,
                    role TEXT,
                    start_date TEXT NOT NULL DEFAULT '',
                    end_date TEXT,
                    is_current INTEGER DEFAULT 0,
                    evidence_url TEXT,
                    confidence REAL,
                    observed_at TEXT NOT NULL,
                    UNIQUE (author_id, source, institution_name, role, start_date)
                )"""
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_author_affiliation_evidence_author "
                "ON author_affiliation_evidence(author_id, is_current DESC, observed_at DESC)"
            )
            # Durable merge-conflict state (a merge that kept a conflicting hard
            # identifier). Bootstrapped here — not only lazily in author_merge —
            # so the health:authors fingerprint can safely COUNT it (H-3) on a
            # DB that has never run a merge. Mirrors author_merge.py's DDL.
            conn.execute(
                """CREATE TABLE IF NOT EXISTS author_merge_conflicts (
                    id TEXT PRIMARY KEY,
                    primary_author_id TEXT NOT NULL,
                    alt_openalex_id TEXT NOT NULL,
                    field TEXT NOT NULL,
                    primary_value TEXT,
                    alt_value TEXT,
                    status TEXT NOT NULL DEFAULT 'unresolved',
                    created_at TEXT NOT NULL,
                    resolved_at TEXT,
                    UNIQUE (primary_author_id, alt_openalex_id, field)
                )"""
            )

            # ==============================================================
            # FEED: Author-based inbox
            # ==============================================================
            conn.execute(
                """CREATE TABLE IF NOT EXISTS feed_items (
                    id TEXT PRIMARY KEY,
                    paper_id TEXT NOT NULL REFERENCES papers(id) ON DELETE CASCADE,
                    author_id TEXT NOT NULL,
                    monitor_id TEXT,
                    monitor_type TEXT,
                    monitor_label TEXT,
                    fetched_at TEXT DEFAULT (datetime('now')),
                    status TEXT NOT NULL DEFAULT 'new',
                    signal_value INTEGER DEFAULT 0,
                    score_breakdown TEXT DEFAULT NULL,
                    UNIQUE(paper_id, author_id)
                )"""
            )
            for idx_sql in [
                "CREATE INDEX IF NOT EXISTS idx_feed_status ON feed_items(status)",
                "CREATE INDEX IF NOT EXISTS idx_feed_fetched ON feed_items(fetched_at DESC)",
                "CREATE INDEX IF NOT EXISTS idx_feed_author ON feed_items(author_id)",
                "CREATE INDEX IF NOT EXISTS idx_feed_monitor ON feed_items(monitor_id)",
            ]:
                conn.execute(idx_sql)
            conn.execute(
                """CREATE TABLE IF NOT EXISTS feed_monitors (
                    id TEXT PRIMARY KEY,
                    monitor_type TEXT NOT NULL,
                    monitor_key TEXT NOT NULL,
                    label TEXT NOT NULL,
                    author_id TEXT,
                    config_json TEXT,
                    enabled INTEGER DEFAULT 1,
                    created_at TEXT DEFAULT (datetime('now')),
                    updated_at TEXT DEFAULT (datetime('now')),
                    last_checked_at TEXT,
                    last_success_at TEXT,
                    last_status TEXT,
                    last_error TEXT,
                    last_result_json TEXT,
                    position INTEGER NOT NULL DEFAULT 0
                )"""
            )
            for idx_sql in [
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_feed_monitors_type_key ON feed_monitors(monitor_type, monitor_key)",
                "CREATE INDEX IF NOT EXISTS idx_feed_monitors_author ON feed_monitors(author_id)",
                "CREATE INDEX IF NOT EXISTS idx_feed_monitors_enabled ON feed_monitors(enabled)",
            ]:
                conn.execute(idx_sql)

            # ==============================================================
            # DISCOVERY: Lenses + Suggestion Sets + Recommendations
            # ==============================================================
            conn.execute(
                """CREATE TABLE IF NOT EXISTS discovery_lenses (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    context_type TEXT NOT NULL,
                    context_config TEXT,
                    weights TEXT,
                    branch_controls TEXT,
                    branch_structure TEXT,
                    preference_profile TEXT,
                    created_at TEXT DEFAULT (datetime('now')),
                    last_refreshed_at TEXT,
                    is_active INTEGER DEFAULT 1,
                    position INTEGER NOT NULL DEFAULT 0
                )"""
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_lenses_type ON discovery_lenses(context_type)"
            )
            conn.execute(
                """CREATE TABLE IF NOT EXISTS discovery_branches (
                    id TEXT PRIMARY KEY,
                    lens_id TEXT NOT NULL REFERENCES discovery_lenses(id) ON DELETE CASCADE,
                    seed_ids TEXT NOT NULL,
                    joined_seeds TEXT NOT NULL DEFAULT '{}',
                    label TEXT NOT NULL,
                    state TEXT NOT NULL CHECK(state IN ('active', 'retired')),
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    retired_at TEXT,
                    retired_reason TEXT,
                    successor_ids TEXT NOT NULL DEFAULT '[]'
                )"""
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_discovery_branches_lens_state "
                "ON discovery_branches(lens_id, state)"
            )

            conn.execute(
                """CREATE TABLE IF NOT EXISTS suggestion_sets (
                    id TEXT PRIMARY KEY,
                    lens_id TEXT NOT NULL REFERENCES discovery_lenses(id) ON DELETE CASCADE,
                    context_type TEXT NOT NULL,
                    trigger_source TEXT NOT NULL,
                    retrieval_summary TEXT,
                    ranker_version TEXT,
                    created_at TEXT DEFAULT (datetime('now'))
                )"""
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_suggestion_sets_lens ON suggestion_sets(lens_id)"
            )

            conn.execute(
                # Provenance columns (source_* / branch_*) — keep in sync
                # with `_derive_recommendation_provenance` in
                # application/discovery (D-10); the legacy add-column path
                # lives in core/migrations.
                """CREATE TABLE IF NOT EXISTS recommendations (
                    id TEXT PRIMARY KEY,
                    suggestion_set_id TEXT REFERENCES suggestion_sets(id) ON DELETE CASCADE,
                    lens_id TEXT REFERENCES discovery_lenses(id) ON DELETE CASCADE,
                    paper_id TEXT NOT NULL REFERENCES papers(id) ON DELETE CASCADE,
                    rank INTEGER,
                    score REAL NOT NULL,
                    score_breakdown TEXT,
                    user_action TEXT,
                    action_at TEXT,
                    created_at TEXT DEFAULT (datetime('now')),
                    explanation TEXT,
                    source_type TEXT,
                    source_api TEXT,
                    source_key TEXT,
                    branch_id TEXT,
                    branch_label TEXT,
                    branch_mode TEXT
                )"""
            )
            for idx_sql in [
                "CREATE INDEX IF NOT EXISTS idx_recs_set ON recommendations(suggestion_set_id)",
                "CREATE INDEX IF NOT EXISTS idx_recs_lens ON recommendations(lens_id)",
                "CREATE INDEX IF NOT EXISTS idx_recs_paper ON recommendations(paper_id)",
                "CREATE INDEX IF NOT EXISTS idx_recs_action ON recommendations(user_action)",
                # Diagnostics aggregations: branch_quality groups by
                # (branch_id, source_type) to compute the source_mix in a
                # single query instead of N+1 per-branch sub-selects, and
                # source_quality groups by (source_type, source_api).
                "CREATE INDEX IF NOT EXISTS idx_recs_branch_source ON recommendations(branch_id, source_type)",
                "CREATE INDEX IF NOT EXISTS idx_recs_source_api ON recommendations(source_type, source_api)",
                # D-AUDIT-6: blocks duplicate (lens, paper, set) rows going
                # forward; legacy duplicates are removed by the
                # recommendations_hygiene migration before this asserts.
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_recs_lens_paper_set_unique "
                "ON recommendations(lens_id, paper_id, suggestion_set_id)",
            ]:
                conn.execute(idx_sql)

            conn.execute(
                """CREATE TABLE IF NOT EXISTS discovery_ranking_candidates (
                    id TEXT PRIMARY KEY,
                    suggestion_set_id TEXT NOT NULL REFERENCES suggestion_sets(id) ON DELETE CASCADE,
                    lens_id TEXT NOT NULL REFERENCES discovery_lenses(id) ON DELETE CASCADE,
                    candidate_key TEXT NOT NULL,
                    paper_id TEXT REFERENCES papers(id) ON DELETE SET NULL,
                    fused_rank INTEGER NOT NULL,
                    prior_score REAL NOT NULL,
                    shadow_score REAL,
                    reward_features TEXT NOT NULL DEFAULT '{}',
                    exposure_features TEXT NOT NULL DEFAULT '{}',
                    retrieval_hits TEXT NOT NULL DEFAULT '[]',
                    feature_schema_version TEXT NOT NULL,
                    feature_timestamp TEXT NOT NULL,
                    selected INTEGER NOT NULL DEFAULT 0,
                    exploration INTEGER NOT NULL DEFAULT 0,
                    inclusion_probability REAL,
                    position_probability REAL,
                    final_position INTEGER,
                    policy_version TEXT NOT NULL,
                    ranker_version TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    UNIQUE(suggestion_set_id, candidate_key)
                )"""
            )
            for idx_sql in [
                "CREATE INDEX IF NOT EXISTS idx_ranking_candidates_set ON discovery_ranking_candidates(suggestion_set_id, fused_rank)",
                "CREATE INDEX IF NOT EXISTS idx_ranking_candidates_paper ON discovery_ranking_candidates(paper_id, created_at)",
            ]:
                conn.execute(idx_sql)

            conn.execute(
                """CREATE TABLE IF NOT EXISTS discovery_impressions (
                    id TEXT PRIMARY KEY,
                    ranking_candidate_id TEXT REFERENCES discovery_ranking_candidates(id) ON DELETE SET NULL,
                    recommendation_id TEXT NOT NULL,
                    suggestion_set_id TEXT NOT NULL,
                    lens_id TEXT NOT NULL,
                    paper_id TEXT NOT NULL,
                    position INTEGER NOT NULL,
                    surface TEXT NOT NULL,
                    sort_mode TEXT NOT NULL,
                    seen_at TEXT NOT NULL,
                    UNIQUE(recommendation_id, surface)
                )"""
            )
            for idx_sql in [
                "CREATE INDEX IF NOT EXISTS idx_discovery_impressions_set ON discovery_impressions(suggestion_set_id, seen_at)",
                "CREATE INDEX IF NOT EXISTS idx_discovery_impressions_paper ON discovery_impressions(paper_id, seen_at)",
            ]:
                conn.execute(idx_sql)

            conn.execute(
                """CREATE TABLE IF NOT EXISTS discovery_frontier (
                    frontier_key TEXT PRIMARY KEY,
                    paper_id TEXT REFERENCES papers(id) ON DELETE SET NULL,
                    title TEXT NOT NULL,
                    authors TEXT,
                    doi TEXT,
                    openalex_id TEXT,
                    s2_id TEXT,
                    year INTEGER,
                    venue TEXT,
                    cited_by_count INTEGER NOT NULL DEFAULT 0,
                    coupling_count INTEGER NOT NULL DEFAULT 0,
                    metadata TEXT NOT NULL DEFAULT '{}',
                    vector BLOB,
                    vector_model TEXT,
                    field_provenance TEXT NOT NULL DEFAULT '{}',
                    first_seen_at TEXT NOT NULL,
                    last_seen_at TEXT NOT NULL,
                    expires_at TEXT,
                    terminal_at TEXT,
                    last_error TEXT
                )"""
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_discovery_frontier_expiry ON discovery_frontier(expires_at, last_seen_at)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_discovery_frontier_coupling ON discovery_frontier(coupling_count DESC, first_seen_at)"
            )
            # The citation-graph job asks, per reference of a taste paper, whether
            # the work is already a live frontier row (frontier.coupling_candidates).
            # Without this each lookup scanned the whole frontier: 132 s on the
            # 2026-11-01 prod copy (about 2 h before the taste-first rewrite), 0.25 s with it.
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_discovery_frontier_openalex ON discovery_frontier(openalex_id)"
            )
            conn.execute(
                """CREATE TABLE IF NOT EXISTS discovery_frontier_edges (
                    id TEXT PRIMARY KEY,
                    source_key TEXT NOT NULL,
                    destination_key TEXT NOT NULL,
                    relation TEXT NOT NULL,
                    source_api TEXT,
                    observed_at TEXT NOT NULL,
                    metadata_json TEXT NOT NULL DEFAULT '{}',
                    UNIQUE(source_key, destination_key, relation, source_api)
                )"""
            )
            for idx_sql in [
                "CREATE INDEX IF NOT EXISTS idx_frontier_edges_source ON discovery_frontier_edges(source_key, relation)",
                "CREATE INDEX IF NOT EXISTS idx_frontier_edges_destination ON discovery_frontier_edges(destination_key, relation)",
            ]:
                conn.execute(idx_sql)

            conn.execute(
                """CREATE TABLE IF NOT EXISTS lens_signals (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    lens_id TEXT NOT NULL REFERENCES discovery_lenses(id) ON DELETE CASCADE,
                    paper_id TEXT NOT NULL REFERENCES papers(id) ON DELETE CASCADE,
                    signal_value INTEGER NOT NULL,
                    source TEXT NOT NULL DEFAULT 'user',
                    created_at TEXT DEFAULT (datetime('now')),
                    UNIQUE(lens_id, paper_id, source)
                )"""
            )
            for idx_sql in [
                "CREATE INDEX IF NOT EXISTS idx_lens_signals_lens ON lens_signals(lens_id)",
                "CREATE INDEX IF NOT EXISTS idx_lens_signals_paper ON lens_signals(paper_id)",
            ]:
                conn.execute(idx_sql)

            # ==============================================================
            # LIBRARY: Collections + Tags
            # ==============================================================
            conn.execute(
                """CREATE TABLE IF NOT EXISTS collections (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL UNIQUE,
                    description TEXT,
                    color TEXT DEFAULT '#3B82F6',
                    created_at TEXT NOT NULL
                )"""
            )
            conn.execute(
                """CREATE TABLE IF NOT EXISTS collection_items (
                    collection_id TEXT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
                    paper_id TEXT NOT NULL REFERENCES papers(id) ON DELETE CASCADE,
                    added_at TEXT NOT NULL,
                    PRIMARY KEY (collection_id, paper_id)
                )"""
            )

            conn.execute(
                """CREATE TABLE IF NOT EXISTS tags (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL UNIQUE,
                    color TEXT DEFAULT '#6B7280'
                )"""
            )
            conn.execute(
                """CREATE TABLE IF NOT EXISTS publication_tags (
                    paper_id TEXT NOT NULL REFERENCES papers(id) ON DELETE CASCADE,
                    tag_id TEXT NOT NULL REFERENCES tags(id) ON DELETE CASCADE,
                    PRIMARY KEY (paper_id, tag_id)
                )"""
            )

            # ==============================================================
            # TOPICS: OpenAlex taxonomy
            # ==============================================================
            conn.execute(
                """CREATE TABLE IF NOT EXISTS topics (
                    topic_id TEXT PRIMARY KEY,
                    canonical_name TEXT NOT NULL,
                    normalized_name TEXT NOT NULL UNIQUE,
                    source TEXT DEFAULT 'auto',
                    created_at TEXT DEFAULT (datetime('now'))
                )"""
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_topics_normalized ON topics(normalized_name)"
            )

            conn.execute(
                """CREATE TABLE IF NOT EXISTS topic_aliases (
                    alias_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    topic_id TEXT NOT NULL REFERENCES topics(topic_id),
                    raw_term TEXT NOT NULL,
                    normalized_term TEXT NOT NULL,
                    source TEXT DEFAULT 'auto',
                    confidence REAL DEFAULT 1.0,
                    created_at TEXT DEFAULT (datetime('now')),
                    UNIQUE(normalized_term)
                )"""
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_topic_aliases_topic ON topic_aliases(topic_id)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_topic_aliases_normalized ON topic_aliases(normalized_term)"
            )

            conn.execute(
                """CREATE TABLE IF NOT EXISTS publication_topics (
                    paper_id TEXT NOT NULL REFERENCES papers(id) ON DELETE CASCADE,
                    term TEXT NOT NULL,
                    score REAL,
                    domain TEXT DEFAULT '',
                    field TEXT DEFAULT '',
                    subfield TEXT DEFAULT '',
                    topic_id TEXT,
                    PRIMARY KEY (paper_id, term)
                )"""
            )
            _safe_execute(
                conn,
                "CREATE INDEX IF NOT EXISTS idx_pub_topics_topic_id ON publication_topics(topic_id)",
            )

            # ==============================================================
            # AUTHORSHIP: Structured author data from OpenAlex
            # ==============================================================
            conn.execute(
                """CREATE TABLE IF NOT EXISTS publication_authors (
                    paper_id TEXT NOT NULL REFERENCES papers(id) ON DELETE CASCADE,
                    openalex_id TEXT NOT NULL,
                    display_name TEXT NOT NULL,
                    orcid TEXT DEFAULT '',
                    position TEXT DEFAULT '',
                    is_corresponding INTEGER DEFAULT 0,
                    institution TEXT DEFAULT '',
                    PRIMARY KEY (paper_id, openalex_id)
                )"""
            )
            # The PK (paper_id, openalex_id) covers paper-side lookups, but the
            # author-corpus joins key on openalex_id ALONE and case-folded:
            # get_followed_author_backfill_status and the author-suggestion
            # candidate fan-out both join
            #   papers ⋈ publication_authors ⋈ authors
            #     ON lower(a.openalex_id) = lower(pa.openalex_id)
            # openalex_id is the trailing PK column (not a usable left-prefix)
            # and the lower() wrap defeats the autoindex anyway, so without this
            # expression index every author triggers a full scan of all
            # publication_authors rows (N+1). On a 7.2k-paper / 33k-pa corpus
            # that made GET /authors ~1.3s and GET /authors/suggestions ~3.3s;
            # this single index drops them to ~120ms / ~0.8s.
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_pubauthors_oid_lower "
                "ON publication_authors(lower(openalex_id))"
            )

            conn.execute(
                """CREATE TABLE IF NOT EXISTS publication_institutions (
                    paper_id TEXT NOT NULL REFERENCES papers(id) ON DELETE CASCADE,
                    institution_id TEXT DEFAULT '',
                    institution_name TEXT DEFAULT '',
                    country_code TEXT DEFAULT ''
                )"""
            )
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS ux_pub_inst "
                "ON publication_institutions(paper_id, COALESCE(institution_id, institution_name))"
            )

            conn.execute(
                # OpenAlex work IDs are stored as the bare integer suffix
                # (e.g. ``W65738273`` → ``65738273``). The W-prefix is
                # restored at query time. Storing as INTEGER + WITHOUT
                # ROWID roughly halves on-disk size relative to
                # rowid+TEXT: WITHOUT ROWID merges the table and its
                # autoindex into a single B-tree (no duplication), and
                # an INTEGER referenced_work_id costs ~5 bytes versus
                # ~10 bytes for the W-prefixed string form.
                """CREATE TABLE IF NOT EXISTS publication_references (
                    paper_id TEXT NOT NULL REFERENCES papers(id) ON DELETE CASCADE,
                    referenced_work_id INTEGER NOT NULL,
                    PRIMARY KEY (paper_id, referenced_work_id)
                ) WITHOUT ROWID"""
            )
            # The PK is (paper_id, referenced_work_id) so paper-side
            # lookups use it directly. The corpus-overlap query in the
            # graph retrieval lane filters by referenced_work_id IN
            # (subquery), which without this index becomes O(N²) on a
            # 5k+ paper corpus with dense reference graphs.
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_publication_references_ref "
                "ON publication_references(referenced_work_id)"
            )

            # ==============================================================
            # AI/ML: Embeddings + Clustering
            # ==============================================================
            # The PK is (paper_id, model) so multiple embedding models can
            # coexist per paper (e.g. local SPECTER2 alongside another model
            # vectors). Read paths filter by the active model from
            # discovery_settings.embedding_model; switching models does not
            # destroy vectors produced under the previous model.
            conn.execute(
                """CREATE TABLE IF NOT EXISTS publication_embeddings (
                    paper_id TEXT NOT NULL REFERENCES papers(id) ON DELETE CASCADE,
                    embedding BLOB NOT NULL,
                    model TEXT NOT NULL,
                    source TEXT NOT NULL DEFAULT 'unknown',
                    created_at TEXT NOT NULL,
                    PRIMARY KEY (paper_id, model)
                )"""
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_publication_embeddings_model ON publication_embeddings(model)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_publication_embeddings_model_source "
                "ON publication_embeddings(model, source)"
            )

            conn.execute(
                """CREATE TABLE IF NOT EXISTS publication_embedding_fetch_status (
                    paper_id TEXT NOT NULL REFERENCES papers(id) ON DELETE CASCADE,
                    model TEXT NOT NULL,
                    source TEXT NOT NULL,
                    status TEXT NOT NULL,
                    reason TEXT,
                    lookup_key TEXT,
                    lookup_ids_json TEXT,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (paper_id, model, source)
                )"""
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_embedding_fetch_status_model "
                "ON publication_embedding_fetch_status(model, source, status)"
            )
            # When a paper's identifiers are rewritten (typically by a
            # corpus rehydration step that updates `doi` /
            # `semantic_scholar_id` from a fresh OpenAlex/S2/Crossref
            # response), drop any terminal `publication_embedding_fetch_status`
            # rows so the next S2 vector sweep retries the paper. The
            # terminal states (`unmatched`, `missing_vector`,
            # `lookup_error`, `bad_local_doi`) were tied to identifiers
            # that no longer apply. Trigger fires only on actual changes
            # — a rewrite to the same value is a no-op. Phase 2 of
            # `tasks/13_END_TO_END_HYDRATION_VECTOR_CHAIN.md`.
            conn.execute(
                """
                CREATE TRIGGER IF NOT EXISTS papers_clear_fetch_status_on_id_change
                AFTER UPDATE OF doi, semantic_scholar_id ON papers
                WHEN (
                    COALESCE(NULLIF(TRIM(NEW.doi), ''), '') !=
                        COALESCE(NULLIF(TRIM(OLD.doi), ''), '')
                    OR COALESCE(NULLIF(TRIM(NEW.semantic_scholar_id), ''), '') !=
                        COALESCE(NULLIF(TRIM(OLD.semantic_scholar_id), ''), '')
                )
                BEGIN
                    DELETE FROM publication_embedding_fetch_status
                    WHERE paper_id = NEW.id
                      AND status IN (
                          'unmatched',
                          'missing_vector',
                          'lookup_error',
                          'bad_local_doi'
                      );
                END
                """
            )

            # Substring (trigram) index of titles and authors for Discovery's
            # lexical lane, kept by triggers on every papers write
            # (`core/text_index.py`; existing papers are indexed once by a
            # background operation queued at start).
            from alma.core.text_index import install as install_text_index

            install_text_index(conn)

            conn.execute(
                """CREATE TABLE IF NOT EXISTS paper_enrichment_status (
                    paper_id TEXT NOT NULL REFERENCES papers(id) ON DELETE CASCADE,
                    source TEXT NOT NULL,
                    purpose TEXT NOT NULL,
                    lookup_key TEXT NOT NULL DEFAULT '',
                    fields_key TEXT NOT NULL DEFAULT '',
                    status TEXT NOT NULL,
                    reason TEXT,
                    fields_requested_json TEXT,
                    fields_filled_json TEXT,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    last_attempt_at TEXT,
                    next_retry_at TEXT,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (paper_id, source, purpose)
                )"""
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_paper_enrichment_status_lookup "
                "ON paper_enrichment_status(source, purpose, lookup_key, fields_key, status)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_paper_enrichment_status_retry "
                "ON paper_enrichment_status(source, purpose, status, next_retry_at)"
            )

            conn.execute(
                # Keyed by (paper_id, scope) so a Library layout and a Corpus
                # layout coexist per paper (I-1). Before this, a Corpus rebuild
                # (corpus ⊇ library) overwrote Library cluster assignments and a
                # Library GET served corpus-space positions/clusters.
                """CREATE TABLE IF NOT EXISTS publication_clusters (
                    paper_id TEXT NOT NULL REFERENCES papers(id) ON DELETE CASCADE,
                    scope TEXT NOT NULL DEFAULT 'library',
                    cluster_id INTEGER NOT NULL,
                    label TEXT DEFAULT '',
                    x REAL DEFAULT 0.5,
                    y REAL DEFAULT 0.5,
                    updated_at TEXT DEFAULT (datetime('now')),
                    -- How (x, y) were obtained: 'layout' (the UMAP fit) or
                    -- 'interpolated' (approximated between rebuilds). NULL only
                    -- on rows written before the column existed. See
                    -- alma.application.graph_substrate.PLACEMENT_*.
                    placement TEXT,
                    PRIMARY KEY (paper_id, scope)
                )"""
            )
            # Paper PDFs (task 81): stored file rows, per-source attempts and
            # user rejections. The DDL lives with its owner; migration 43 runs
            # the same statements for existing installs.
            from alma.application.pdfs.store import DDL as PDF_STORE_DDL

            for statement in PDF_STORE_DDL:
                conn.execute(statement)

            # ==============================================================
            # FEEDBACK + PREFERENCES
            # ==============================================================
            conn.execute(
                """CREATE TABLE IF NOT EXISTS feedback_events (
                    id TEXT PRIMARY KEY,
                    event_type TEXT NOT NULL,
                    entity_type TEXT NOT NULL,
                    entity_id TEXT NOT NULL,
                    value TEXT,
                    context_json TEXT,
                    created_at TEXT DEFAULT (datetime('now'))
                )"""
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_feedback_events_entity ON feedback_events(entity_type, entity_id)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_feedback_events_type ON feedback_events(event_type, created_at DESC)"
            )

            conn.execute(
                """CREATE TABLE IF NOT EXISTS preference_profiles (
                    entity_type TEXT NOT NULL,
                    entity_id TEXT NOT NULL,
                    affinity_weight REAL DEFAULT 0.0,
                    confidence REAL DEFAULT 0.0,
                    interaction_count INTEGER DEFAULT 0,
                    last_updated TEXT DEFAULT (datetime('now')),
                    PRIMARY KEY (entity_type, entity_id)
                )"""
            )

            # Signal Lab rounds (task 54, D20). The feature left main under
            # D25 and is preserved on `feature/signal-lab`; the TABLE stays so
            # the answers a user already gave survive, and so the append-only
            # migration ledger (m43) still has something to alter. Nothing in
            # this line reads it. See tasks/86_SIGNAL_LAB_EXTRACTION §6.
            conn.execute(
                """CREATE TABLE IF NOT EXISTS signal_lab_rounds (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    game_id TEXT NOT NULL,
                    region_id INTEGER,
                    pair_region_id INTEGER,
                    region_version INTEGER,
                    ring INTEGER,
                    policy_version INTEGER NOT NULL,
                    nonce TEXT,
                    shown_json TEXT NOT NULL,
                    answer_json TEXT,
                    skipped INTEGER DEFAULT 0,
                    reaction_ms INTEGER,
                    holdout INTEGER DEFAULT 0,
                    created_at TEXT DEFAULT (datetime('now'))
                )"""
            )
            signal_lab_columns = {
                str(row[1])
                for row in conn.execute("PRAGMA table_info(signal_lab_rounds)").fetchall()
            }
            if "nonce" not in signal_lab_columns:
                conn.execute("ALTER TABLE signal_lab_rounds ADD COLUMN nonce TEXT")
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_signal_lab_rounds_game "
                "ON signal_lab_rounds(game_id, created_at DESC)"
            )
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_signal_lab_rounds_nonce "
                "ON signal_lab_rounds(nonce) WHERE nonce IS NOT NULL"
            )

            # ==============================================================
            # SETTINGS + CACHING
            # ==============================================================
            conn.execute(
                """CREATE TABLE IF NOT EXISTS discovery_settings (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL,
                    updated_at TEXT DEFAULT (datetime('now'))
                )"""
            )
            for k, v in _DEFAULT_DISCOVERY_SETTINGS.items():
                conn.execute(
                    "INSERT OR IGNORE INTO discovery_settings (key, value) VALUES (?, ?)",
                    (k, v),
                )
            # Source installs used to inherit Docker's `/opt/venv`
            # default when settings were created in a container, then
            # later run from the clone. If `/opt/venv` is not present,
            # repoint that stale default to the source-install default
            # (`<repo>/.venv`) without disturbing explicit user choices.
            if _default_env_path != "/opt/venv" and not os.path.isfile("/opt/venv/bin/python"):
                conn.execute(
                    """
                    UPDATE discovery_settings
                    SET value = ?
                    WHERE key = 'ai.python_env_path'
                      AND value = '/opt/venv'
                    """,
                    (_default_env_path,),
                )
                conn.execute(
                    """
                    UPDATE discovery_settings
                    SET value = ?
                    WHERE key = 'ai.python_env_type'
                      AND EXISTS (
                          SELECT 1 FROM discovery_settings p
                          WHERE p.key = 'ai.python_env_path'
                            AND p.value = ?
                      )
                    """,
                    (_default_env_type, _default_env_path),
                )
            conn.execute(
                """CREATE TABLE IF NOT EXISTS graph_cache (
                    graph_type TEXT PRIMARY KEY,
                    data TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )"""
            )

            # Generalised cache for any expensive read view (Insights,
            # graphs, …). Lookup is keyed by the view name; the
            # `fingerprint` is a hash of the view's input state at the
            # time `payload` was computed. A GET serves `payload`
            # immediately; if the current fingerprint differs, the
            # route enqueues a background rebuild and returns the stale
            # payload so the user never blocks on recomputation. See
            # `alma.application.materialized_views` for the registry.
            conn.execute(
                """CREATE TABLE IF NOT EXISTS materialized_views (
                    view_key       TEXT PRIMARY KEY,
                    fingerprint    TEXT NOT NULL,
                    payload        TEXT NOT NULL,
                    computed_at    TEXT NOT NULL,
                    compute_ms     INTEGER,
                    build_status   TEXT NOT NULL DEFAULT 'ok',
                    build_error    TEXT,
                    rebuild_job_id TEXT
                )"""
            )

            # LLM-generated cluster labels, cached per cluster signature.
            # Signature = hash of sorted member IDs, so a relabel triggers
            # only when the cluster composition actually changes.
            conn.execute(
                """CREATE TABLE IF NOT EXISTS graph_cluster_labels (
                    graph_type TEXT NOT NULL,
                    scope TEXT NOT NULL,
                    cluster_signature TEXT NOT NULL,
                    label TEXT NOT NULL,
                    description TEXT DEFAULT '',
                    top_terms TEXT DEFAULT '[]',
                    model TEXT DEFAULT '',
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (graph_type, scope, cluster_signature)
                )"""
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_graph_cluster_labels_lookup "
                "ON graph_cluster_labels(graph_type, scope)"
            )

            conn.execute(
                """CREATE TABLE IF NOT EXISTS similarity_cache (
                    cache_key TEXT PRIMARY KEY,
                    paper_ids TEXT NOT NULL,
                    results TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    expires_at TEXT NOT NULL
                )"""
            )

            # T6b — cache for `/papers/{id}/prior-works` + `derivative-works`
            # S2 fallback. Keyed by (local paper_id, direction). 24 h
            # TTL is long enough that repeat dialog opens hit the cache
            # but short enough that newly-published citations eventually
            # surface. Payload is the full merged + deduped works list
            # so the read path doesn't need to re-merge on every hit.
            conn.execute(
                """CREATE TABLE IF NOT EXISTS paper_network_cache (
                    paper_id TEXT NOT NULL,
                    direction TEXT NOT NULL,
                    fetched_at TEXT NOT NULL,
                    expires_at TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    PRIMARY KEY (paper_id, direction)
                )"""
            )
            _safe_execute(
                conn,
                "CREATE INDEX IF NOT EXISTS idx_paper_network_cache_expires "
                "ON paper_network_cache(expires_at)",
            )

            # ==============================================================
            # OPERATIONS: Background jobs
            # ==============================================================
            conn.execute(
                """CREATE TABLE IF NOT EXISTS operation_status (
                    job_id TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    message TEXT,
                    error TEXT,
                    started_at TEXT,
                    finished_at TEXT,
                    updated_at TEXT NOT NULL,
                    processed INTEGER,
                    total INTEGER,
                    current_author TEXT,
                    operation_key TEXT,
                    trigger_source TEXT,
                    cancel_requested INTEGER DEFAULT 0,
                    result_json TEXT,
                    metadata_json TEXT
                )"""
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_operation_status_updated ON operation_status(updated_at DESC)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_operation_status_key_status ON operation_status(operation_key, status, updated_at DESC)"
            )

            conn.execute(
                """CREATE TABLE IF NOT EXISTS operation_logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    job_id TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    level TEXT NOT NULL,
                    step TEXT,
                    message TEXT NOT NULL,
                    data_json TEXT
                )"""
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_operation_logs_job_time ON operation_logs(job_id, timestamp DESC)"
            )

            # Outgoing-call ledger: one row per HTTP attempt to an outside
            # service, linked to its Activity job (`core.call_log`).
            from alma.core.call_log import SOURCE_CALLS_DDL

            for statement in SOURCE_CALLS_DDL:
                conn.execute(statement)

            # ==============================================================
            # CACHING: Library-derived artifact cache
            # ==============================================================
            conn.execute(
                """CREATE TABLE IF NOT EXISTS scoring_cache (
                    cache_key TEXT PRIMARY KEY,
                    cache_type TEXT NOT NULL,
                    fingerprint TEXT NOT NULL,
                    value_json TEXT,
                    value_blob BLOB,
                    created_at TEXT DEFAULT (datetime('now'))
                )"""
            )

            # D12 AUTH-SUG: corpus-wide per-author SPECTER2 centroid cache.
            # Populated by `author_backfill.refresh_author_works_and_vectors`
            # and maintained incrementally when new `publication_embeddings`
            # rows arrive. Centroid is over ALL of an author's papers (not
            # Library-scoped — see lesson "feature vectors should be built
            # from the widest available ground truth for that entity").
            conn.execute(
                """CREATE TABLE IF NOT EXISTS author_centroids (
                    author_openalex_id TEXT NOT NULL,
                    model              TEXT NOT NULL,
                    centroid_blob      BLOB NOT NULL,
                    paper_count        INTEGER NOT NULL,
                    updated_at         TEXT NOT NULL,
                    PRIMARY KEY (author_openalex_id, model)
                )"""
            )

            # D12 AUTH-SUG-3/4: TTL cache for network-backed author
            # suggestion buckets. One row per source, holding every
            # rotated seed's candidates until they expire.
            # `payload_json` is an already-scored + sorted candidate list
            # written by the refresh runners; `list_author_suggestions`
            # only reads it. Stale rows are served synchronously while a
            # background refresh recomputes (stale-cache synchronous).
            conn.execute(
                """CREATE TABLE IF NOT EXISTS author_suggestion_cache (
                    source       TEXT NOT NULL,
                    cache_key    TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    seed_count   INTEGER NOT NULL DEFAULT 0,
                    computed_at  TEXT NOT NULL,
                    expires_at   TEXT NOT NULL,
                    PRIMARY KEY (source, cache_key)
                )"""
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_author_suggestion_cache_expires "
                "ON author_suggestion_cache(source, expires_at)"
            )

            try:
                from alma.application.followed_authors import ensure_followed_author_contract

                ensure_followed_author_contract(conn)
            except Exception:
                logger.debug("followed_authors canonicalization skipped during init", exc_info=True)

            # Forward-only maintenance config migration. This runs at startup,
            # never from a GET: legacy enabled/daily_cap/batch_size keys are
            # split into validated auto/manual/request controls and destructive
            # auto-enable intent is forcibly disabled.
            try:
                from alma.services.maintenance import migrate_maintenance_config

                corrections = migrate_maintenance_config(conn)
                if corrections:
                    logger.warning(
                        "Corrected %d unsafe/invalid maintenance setting(s): %s",
                        len(corrections),
                        corrections,
                    )
            except Exception:
                logger.exception("maintenance config migration failed")
                raise

            # Forward-only walkthrough state migration: the old
            # `onboarding.completed` keys become walkthrough records. Their
            # presence is the trigger, so it runs once and needs no version.
            from alma.application.walkthroughs import migrate_walkthrough_state

            migrate_walkthrough_state(conn)

            # Pin PRAGMA user_version for fresh databases — the bootstrap
            # DDL above just created the current shape, so the legacy
            # migrations must never replay against it. No-op on DBs that
            # `apply_pending_migrations` already brought to HEAD.
            stamp_schema_version(conn)

            conn.commit()
            _schema_initialized = True
            _schema_initialized_path = db
            logger.info("Database schema initialised (WAL mode, %s)", db)

        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()


# ============================================================================
# Database Dependencies (lightweight per-request provider)
# ============================================================================


def open_db_connection() -> sqlite3.Connection:
    """Open one configured SQLite connection for app code.

    This is the ONE connection contract for every foreground request and
    background runner. SQLite is single-writer; these pragmas are what keep
    concurrent writers from failing with "database is locked":

    - ``journal_mode=WAL``  — readers never block the single writer. It is
      persisted in the DB header (set once at ``init_db_schema``), but we
      re-assert and *read it back* on every connection so a filesystem that
      silently refuses WAL (some network/overlay mounts) surfaces loudly
      instead of degrading to rollback-journal (which serialises readers
      against writers and is the classic Docker lock trap).
    - ``busy_timeout=30000`` — wait up to 30s for the writer instead of
      erroring immediately. Belt-and-suspenders foreground retry lives in
      ``alma.core.db_retry`` for the rare lock that outlives even this.
    - ``synchronous=NORMAL`` — safe under WAL and cuts fsyncs sharply, so
      each write transaction is held for less wall-clock time.
    """
    conn = sqlite3.connect(
        _db_path(),
        check_same_thread=False,
        timeout=SQLITE_CONNECT_TIMEOUT_S,
    )
    conn.row_factory = sqlite3.Row
    apply_busy_timeout(conn)
    mode = conn.execute("PRAGMA journal_mode=WAL").fetchone()
    resolved = (mode[0] if mode else "") or ""
    if resolved.lower() != "wal":
        # The DB file's filesystem refused WAL. Everything still works, but
        # writer/reader contention will be far worse — make it visible.
        logger.warning(
            "SQLite journal_mode is %r, not WAL — expect heavier lock "
            "contention. Check the data volume's filesystem.",
            resolved,
        )
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def get_db() -> Generator[sqlite3.Connection, None, None]:
    """Provide a database connection for a single request.

    Declared as a sync generator so FastAPI dispatches it through the anyio
    threadpool instead of the event loop. Every request hits this dependency,
    and the sync SQLite open / commit / close calls inside can block under
    writer-lock contention — running them on the event loop starves concurrent
    requests. The sync-def form is the forward-looking contract after the
    async-to-sync route conversion (see ``tasks/lessons.md`` — "Async route
    handlers must not call sync code directly").

    Schema must already be initialised via ``init_db_schema()`` at startup.
    This generator does **no** DDL work -- it only opens a connection, sets
    pragmas needed per-connection, yields it, and cleans up.
    """
    conn = open_db_connection()
    try:
        yield conn
        conn.commit()
    except Exception as e:
        conn.rollback()
        # Everything a route raises passes through here, including an
        # HTTPException for a plain 404. Only SQLite's own errors are database
        # errors; the app's exception handlers report the rest.
        if isinstance(e, sqlite3.Error):
            logger.error("Database error: %s", e)
        raise
    finally:
        conn.close()


# ============================================================================
# Channel Registry Dependency
# ============================================================================


def get_plugin_registry() -> PluginRegistry:
    """The runtime-plugin catalogue dependency."""
    return runtime_plugins()


# ============================================================================
# Add-on gate
# ============================================================================


def require_addon(addon_id: str) -> Callable[[], None]:
    """Route dependency: a switched-off add-on answers like a route that is gone.

    Same status and body as the app's catch-all, so nothing distinguishes a
    disabled route from one that never existed. Read per request, so the switch
    needs no restart.
    """
    from alma.core import addons

    def _gate() -> None:
        if not addons.is_enabled(addon_id):
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Not found")

    return _gate


# ============================================================================
# Authentication Dependencies
# ============================================================================


def verify_api_key(
    x_api_key: str | None = Header(None),
    credentials: HTTPAuthorizationCredentials | None = Depends(security),
) -> bool:
    """Verify API key from header or bearer token."""
    if API_KEY is None:
        return True

    if x_api_key and x_api_key == API_KEY:
        return True

    if credentials and credentials.credentials == API_KEY:
        return True

    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Invalid or missing API key",
        headers={"WWW-Authenticate": "Bearer"},
    )


def get_current_user(authenticated: bool = Depends(verify_api_key)) -> dict:
    """Get the current authenticated user."""
    return {"username": "api_user", "authenticated": authenticated}


# ============================================================================
# Optional Dependencies for Testing
# ============================================================================

