"""Versioned schema migrations — the ONLY place schema mutations live.

Forward-only contract (see CLAUDE.md → "Schema & config changes" and
``tasks/04_MIGRATION_CONSOLIDATION.md`` §A):

- General code assumes the CURRENT schema. No inline ``ALTER TABLE`` /
  ``ADD COLUMN`` / column-existence guards anywhere else.
- ``init_db_schema`` (``alma.api.deps``) owns the current-shape bootstrap
  DDL (``CREATE TABLE/INDEX IF NOT EXISTS``).
- This module owns the path FROM any older v0.x shape TO the current
  shape. It is the single greppable record of every schema change.

How it runs
-----------
``apply_pending_migrations(conn)`` is called once at startup from
``init_db_schema``, right after the connection pragmas and BEFORE the
bootstrap DDL asserts indexes — legacy identifier heals must run before
the partial UNIQUE indexes are (re-)created, otherwise
``CREATE UNIQUE INDEX`` raises ``IntegrityError`` on legacy duplicates.

The schema version is tracked via ``PRAGMA user_version`` (SQLite owns
the counter; no home-grown version table):

- A FRESH database (no ``papers`` table yet) skips every migration —
  the bootstrap DDL creates the current shape directly and
  ``stamp_schema_version`` pins ``user_version = SCHEMA_VERSION`` at the
  end of ``init_db_schema``.
- An EXISTING pre-versioning database sits at ``user_version = 0`` and
  runs every migration in order. Each migration is idempotent/guarded,
  because a v0.x DB may already carry any subset of these changes from
  the old scattered lazy ALTERs.
- Each migration commits individually and advances ``user_version`` as
  it lands; a failure aborts startup loudly and leaves ``user_version``
  at the last completed migration (re-running resumes from there).

Adding a migration
------------------
Append a ``(version, name, fn)`` entry to ``MIGRATIONS`` with the next
integer version, bump nothing else — ``SCHEMA_VERSION`` derives from the
list. Update the bootstrap DDL in ``init_db_schema`` in the same change
so fresh installs get the new shape directly.
"""

from __future__ import annotations

import json
import logging
import sqlite3
from collections.abc import Callable
from pathlib import Path

from alma.core.sql_helpers import table_exists
from alma.core.time import utcnow

logger = logging.getLogger("alma.core.migrations")


# ============================================================================
# Guarded helpers — ONLY for use inside migrations. General code must never
# need these: after startup the schema is guaranteed to be current.
# ============================================================================


def _table_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    # PRAGMA table_info returns no rows for a missing table; an error raises.
    rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
    return {str(row[1]) for row in rows}


def _add_columns(
    conn: sqlite3.Connection,
    table: str,
    columns: dict[str, str],
) -> None:
    """Add each missing column. Skips silently when the table is absent
    (bootstrap DDL will create it in its current shape)."""
    if not table_exists(conn, table):
        return
    existing = _table_columns(conn, table)
    for name, ddl in columns.items():
        if name in existing:
            continue
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {ddl}")


# ============================================================================
# Migrations — ported verbatim from the pre-consolidation lazy call sites
# (api/deps.py init_db_schema, api/routes/authors.py, application/*,
# library/*). Original rationale comments preserved where they matter.
# ============================================================================


def _m_0001_papers_columns(conn: sqlite3.Connection) -> None:
    """Bring ``papers`` to the current column set (pre-v1 lazy ALTERs)."""
    _add_columns(
        conn,
        "papers",
        {
            "semantic_scholar_id": "TEXT",
            "semantic_scholar_corpus_id": "TEXT",
            # Preprint↔journal dedup (2026-04-24): when the same work
            # exists as both a preprint and a published journal row, the
            # preprint points to the journal row here and gets filtered
            # out of Library + Discovery lists. NULL = canonical.
            "canonical_paper_id": "TEXT",
            "preprint_source": "TEXT",  # arxiv / biorxiv / psyrxiv / osf / chemrxiv
            "reading_status": "TEXT DEFAULT NULL",
            # S2 tldr: 1-2 sentence AI summary; dense in CS + biomed.
            "tldr": "TEXT",
            # S2's learned "this citation mattered" count.
            "influential_citation_count": "INTEGER DEFAULT 0",
        },
    )
def _m_0002_papers_status_relabels(conn: sqlite3.Connection) -> None:
    """One-shot lifecycle relabels (D2): candidate→tracked, legacy import
    promotion, disliked→tracked, queued→reading."""
    if not table_exists(conn, "papers"):
        return
    conn.execute("UPDATE papers SET status = 'tracked' WHERE status = 'candidate'")
    conn.execute(
        """
        UPDATE papers
        SET status = 'library',
            added_from = COALESCE(NULLIF(TRIM(added_from), ''), 'import'),
            added_at = COALESCE(added_at, fetched_at, datetime(?))
        WHERE status = 'tracked'
          AND (
            added_from = 'import'
            OR notes LIKE 'Imported from %'
          )
        """,
        (utcnow().isoformat(),),
    )
    conn.execute("UPDATE papers SET status = 'tracked' WHERE status = 'disliked'")
    # D2 (2026-04-26): collapse the `queued` reading-state into `reading`.
    conn.execute("UPDATE papers SET reading_status = 'reading' WHERE reading_status = 'queued'")


def _m_0003_papers_identifier_heals(conn: sqlite3.Connection) -> None:
    """Identifier heals that MUST precede the partial UNIQUE indexes.

    (1) Fold URL-form ``papers.openalex_id`` to bare form — three-step
    twin-safe normalization (null the URL-form value when a bare twin
    exists; dedupe URL-form rows sharing a bare id; normalize the rest).
    (2) Coerce blank ('' / whitespace) identifiers to NULL so the partial
    UNIQUE indexes can't collide on the empty string.
    """
    if not table_exists(conn, "papers"):
        return
    cols = _table_columns(conn, "papers")
    nulled_twin = conn.execute(
        """
        UPDATE papers SET openalex_id = NULL
        WHERE openalex_id LIKE 'https://openalex.org/%'
          AND EXISTS (
            SELECT 1 FROM papers p2
            WHERE p2.id != papers.id
              AND p2.openalex_id = SUBSTR(papers.openalex_id, 22)
          )
        """
    ).rowcount
    nulled_intra = conn.execute(
        """
        UPDATE papers SET openalex_id = NULL
        WHERE id IN (
          SELECT id FROM papers WHERE openalex_id LIKE 'https://openalex.org/%'
          EXCEPT
          SELECT MIN(id) FROM papers
           WHERE openalex_id LIKE 'https://openalex.org/%'
           GROUP BY SUBSTR(openalex_id, 22)
        )
        """
    ).rowcount
    normalized = conn.execute(
        "UPDATE papers "
        "SET openalex_id = SUBSTR(openalex_id, 22) "
        "WHERE openalex_id LIKE 'https://openalex.org/%'"
    ).rowcount
    total = nulled_twin + nulled_intra + normalized
    if total:
        logger.info(
            "papers.openalex_id URL heal: nulled_twin=%d, nulled_intra=%d, normalized=%d",
            nulled_twin,
            nulled_intra,
            normalized,
        )
    for col in ("openalex_id", "doi", "semantic_scholar_id"):
        if col in cols:
            conn.execute(
                f"UPDATE papers SET {col} = NULL WHERE {col} IS NOT NULL AND TRIM({col}) = ''"
            )


def _m_0004_authors_columns(conn: sqlite3.Connection) -> None:
    """Bring ``authors`` to the current column set.

    Folds together the four pre-consolidation lazy sources: the deps.py
    ensure block, routes/authors.py ``_ensure_author_resolution_columns``
    (which alone added ``status``), author_identity.py (Phase D resolver
    columns), and library/deduplication.py (``author_uid``).
    """
    _add_columns(
        conn,
        "authors",
        {
            "openalex_id": "TEXT",
            "orcid": "TEXT",
            "scholar_id": "TEXT",
            "affiliation": "TEXT",
            "citedby": "INTEGER DEFAULT 0",
            "h_index": "INTEGER DEFAULT 0",
            "interests": "TEXT",
            "url_picture": "TEXT",
            "works_count": "INTEGER DEFAULT 0",
            "last_fetched_at": "TEXT",
            "cited_by_year": "TEXT",
            "institutions": "TEXT",
            "email_domain": "TEXT",
            "added_at": "TEXT",
            "author_type": "TEXT DEFAULT 'background'",
            "id_resolution_status": "TEXT",
            "id_resolution_reason": "TEXT",
            "id_resolution_updated_at": "TEXT",
            # Phase D hierarchical-resolver columns (2026-04-24).
            "id_resolution_method": "TEXT",
            "id_resolution_confidence": "REAL",
            "id_resolution_evidence": "TEXT",
            "semantic_scholar_id": "TEXT",
            # Soft-removal lifecycle (2026-04-26) — mirrors papers.status
            # (D3): 'removed' rows stay readable as a negative signal but
            # are filtered out of bulk refresh and the canonical list.
            "status": "TEXT DEFAULT 'active'",
            # Stable dedup identity (library/deduplication.ensure_stable_ids
            # recomputes the VALUES; the column itself lives here).
            "author_uid": "TEXT",
        },
    )
    if table_exists(conn, "authors"):
        conn.execute("UPDATE authors SET status = 'active' WHERE status IS NULL")


def _m_0005_authors_openalex_id_normalization(conn: sqlite3.Connection) -> None:
    """Normalize ``authors.openalex_id`` to the canonical ``A…`` bare form.

    Three legacy drifts seen in real DBs as of 2026-04-24: (a) lowercase
    ``a…`` prefix, (b) ``3A…`` residue from a buggy ``%3A`` URL-decode
    pass, (c) URL-form ``https://openalex.org/A…``. Any of these makes
    ``fetch_author_profile`` 404 silently on every deep refresh.

    The partial UNIQUE index ``ux_authors_openalex_norm`` on
    ``lower(openalex_id)`` means a naive bulk UPDATE can collide with a
    twin row holding the canonical form — in that case the corrupt value
    is nulled so the row stays eligible for re-resolution.
    """
    if not table_exists(conn, "authors"):
        return
    if "openalex_id" not in _table_columns(conn, "authors"):
        return
    heals = {"url_form": 0, "triple_a": 0, "lower_a": 0, "collisions_nulled": 0}
    heals["url_form"] = conn.execute(
        "UPDATE authors SET openalex_id = SUBSTR(openalex_id, 22) "
        "WHERE openalex_id LIKE 'https://openalex.org/%' "
        "AND NOT EXISTS ("
        "  SELECT 1 FROM authors twin "
        "  WHERE lower(twin.openalex_id) = lower(SUBSTR(authors.openalex_id, 22)) "
        "  AND twin.id != authors.id"
        ")"
    ).rowcount
    heals["triple_a"] = conn.execute(
        "UPDATE authors SET openalex_id = SUBSTR(openalex_id, 3) "
        "WHERE openalex_id GLOB '3[Aa]*' "
        "AND NOT EXISTS ("
        "  SELECT 1 FROM authors twin "
        "  WHERE lower(twin.openalex_id) = lower(SUBSTR(authors.openalex_id, 3)) "
        "  AND twin.id != authors.id"
        ")"
    ).rowcount
    heals["collisions_nulled"] = conn.execute(
        "UPDATE authors SET openalex_id = NULL WHERE openalex_id GLOB '3[Aa]*'"
    ).rowcount
    heals["lower_a"] = conn.execute(
        "UPDATE authors SET openalex_id = 'A' || SUBSTR(openalex_id, 2) "
        "WHERE openalex_id LIKE 'a%' "
        "AND NOT EXISTS ("
        "  SELECT 1 FROM authors twin "
        "  WHERE lower(twin.openalex_id) = lower('A' || SUBSTR(authors.openalex_id, 2)) "
        "  AND twin.id != authors.id"
        ")"
    ).rowcount
    total = sum(heals.values())
    if total:
        logger.info("authors.openalex_id heal: %s (total %d rows touched)", heals, total)


def _m_0006_followed_authors_is_owner(conn: sqlite3.Connection) -> None:
    """Onboarding owner flag — at most one owner row (partial UNIQUE
    index asserted by the bootstrap DDL)."""
    _add_columns(
        conn,
        "followed_authors",
        {"is_owner": "INTEGER NOT NULL DEFAULT 0"},
    )


def _m_0007_enrichment_status_columns(conn: sqlite3.Connection) -> None:
    """Ledger-table column adds (paper + author enrichment status)."""
    shared = {
        "lookup_key": "TEXT NOT NULL DEFAULT ''",
        "fields_key": "TEXT NOT NULL DEFAULT ''",
        "reason": "TEXT",
        "fields_requested_json": "TEXT",
        "fields_filled_json": "TEXT",
        "attempts": "INTEGER NOT NULL DEFAULT 0",
        "last_attempt_at": "TEXT",
        "next_retry_at": "TEXT",
        "updated_at": "TEXT NOT NULL DEFAULT (datetime('now'))",
    }
    _add_columns(conn, "author_enrichment_status", shared)
    _add_columns(conn, "paper_enrichment_status", shared)


def _m_0008_affiliation_evidence_columns(conn: sqlite3.Connection) -> None:
    _add_columns(
        conn,
        "author_affiliation_evidence",
        {
            "institution_openalex_id": "TEXT",
            "institution_ror": "TEXT",
            "role": "TEXT",
            "start_date": "TEXT NOT NULL DEFAULT ''",
            "end_date": "TEXT",
            "is_current": "INTEGER DEFAULT 0",
            "evidence_url": "TEXT",
            "confidence": "REAL",
            "observed_at": "TEXT NOT NULL DEFAULT (datetime('now'))",
        },
    )


def _m_0009_feed_items(conn: sqlite3.Connection) -> None:
    """feed_items: score_breakdown + monitor provenance columns, plus the
    one-shot relabel of retired statuses back to the chronological inbox."""
    _add_columns(
        conn,
        "feed_items",
        {
            "score_breakdown": "TEXT DEFAULT NULL",
            "monitor_id": "TEXT",
            "monitor_type": "TEXT",
            "monitor_label": "TEXT",
        },
    )
    if table_exists(conn, "feed_items"):
        conn.execute(
            """
            UPDATE feed_items
            SET status = 'new'
            WHERE status IN ('deferred', 'discovery', 'signal_lab')
            """
        )


def _m_0010_lenses_branch_controls(conn: sqlite3.Connection) -> None:
    _add_columns(conn, "discovery_lenses", {"branch_controls": "TEXT"})


def _m_0011_recommendations_columns(conn: sqlite3.Connection) -> None:
    """recommendations: explanation + the six provenance columns (D-10 —
    this migration is the single source of truth for their existence;
    keep in sync with ``_derive_recommendation_provenance``), and drop
    the legacy ``query_plan_used_ai`` column (LLM planner removed
    2026-04; needs SQLite >= 3.35 for DROP COLUMN, hence the guard)."""
    _add_columns(
        conn,
        "recommendations",
        {
            "explanation": "TEXT",
            "source_type": "TEXT",
            "source_api": "TEXT",
            "source_key": "TEXT",
            "branch_id": "TEXT",
            "branch_label": "TEXT",
            "branch_mode": "TEXT",
        },
    )
    try:
        if "query_plan_used_ai" in _table_columns(conn, "recommendations"):
            conn.execute("ALTER TABLE recommendations DROP COLUMN query_plan_used_ai")
    except sqlite3.OperationalError:
        logger.warning(
            "Could not drop recommendations.query_plan_used_ai (SQLite < 3.35?); "
            "harmless leftover column",
        )


def _m_0012_recommendations_hygiene(conn: sqlite3.Connection) -> None:
    """D-AUDIT-6: delete FK-orphan recommendation rows and dedupe
    (lens_id, paper_id, suggestion_set_id) duplicates. The UNIQUE index
    that blocks the duplicate path forward is asserted by the bootstrap
    DDL right after migrations run."""
    if not table_exists(conn, "recommendations") or not table_exists(conn, "papers"):
        return
    orphans = conn.execute(
        "DELETE FROM recommendations WHERE paper_id NOT IN (SELECT id FROM papers)"
    ).rowcount
    if orphans:
        logger.info("recommendations heal: deleted %d orphan rows", orphans)
    dupes = conn.execute(
        """
        DELETE FROM recommendations
        WHERE id NOT IN (
            SELECT id FROM (
                SELECT id,
                       ROW_NUMBER() OVER (
                           PARTITION BY COALESCE(lens_id, ''),
                                        paper_id,
                                        COALESCE(suggestion_set_id, '')
                           ORDER BY COALESCE(action_at, created_at, '') DESC,
                                    created_at DESC,
                                    id
                       ) AS rn
                FROM recommendations
            )
            WHERE rn = 1
        )
        """
    ).rowcount
    if dupes:
        logger.info("recommendations heal: removed %d duplicate rows", dupes)


def _m_0013_publication_topics_columns(conn: sqlite3.Connection) -> None:
    _add_columns(
        conn,
        "publication_topics",
        {
            "domain": "TEXT DEFAULT ''",
            "field": "TEXT DEFAULT ''",
            "subfield": "TEXT DEFAULT ''",
            "topic_id": "TEXT",
        },
    )


def _m_0014_publication_embeddings_pk(conn: sqlite3.Connection) -> None:
    """publication_embeddings: add ``source`` and rebuild the legacy
    PRIMARY KEY (paper_id) → (paper_id, model) so multiple embedding
    models can coexist per paper. Preserves each legacy row under the
    model name already recorded against it."""
    if not table_exists(conn, "publication_embeddings"):
        return
    from alma.ai.embedding_sources import EMBEDDING_SOURCE_UNKNOWN

    _add_columns(
        conn,
        "publication_embeddings",
        {"source": "TEXT NOT NULL DEFAULT 'unknown'"},
    )
    pk_cols = [
        row[1]
        for row in conn.execute("PRAGMA table_info(publication_embeddings)")
        if row[5] > 0  # pk ordinal
    ]
    if pk_cols != ["paper_id"]:
        return
    logger.info("Migrating publication_embeddings PK from (paper_id) to (paper_id, model)")
    conn.execute("ALTER TABLE publication_embeddings RENAME TO publication_embeddings_legacy")
    conn.execute(
        """CREATE TABLE publication_embeddings (
            paper_id TEXT NOT NULL REFERENCES papers(id) ON DELETE CASCADE,
            embedding BLOB NOT NULL,
            model TEXT NOT NULL,
            source TEXT NOT NULL DEFAULT 'unknown',
            created_at TEXT NOT NULL,
            PRIMARY KEY (paper_id, model)
        )"""
    )
    conn.execute(
        """
        INSERT INTO publication_embeddings (paper_id, embedding, model, source, created_at)
        SELECT paper_id,
               embedding,
               NULLIF(TRIM(model), ''),
               ?,
               created_at
        FROM publication_embeddings_legacy
        WHERE NULLIF(TRIM(model), '') IS NOT NULL
        """,
        (EMBEDDING_SOURCE_UNKNOWN,),
    )
    conn.execute("DROP TABLE publication_embeddings_legacy")


def _m_0015_vector_blobs_float16(conn: sqlite3.Connection) -> None:
    """Re-encode legacy float32 vector blobs as float16 (canonical
    ``core.vector_blob.encode_vector`` form). A float32 row decodes as a
    phantom double-length float16 vector and crashes np.dot/np.stack."""
    from alma.core.vector_blob import migrate_blob_column_to_float16

    if table_exists(conn, "publication_embeddings"):
        try:
            migrate_blob_column_to_float16(
                conn,
                table="publication_embeddings",
                blob_col="embedding",
                key_cols=("paper_id",),
                model_col="model",
            )
        except Exception:
            logger.warning("publication_embeddings dtype migration skipped", exc_info=True)
    if table_exists(conn, "author_centroids"):
        try:
            migrate_blob_column_to_float16(
                conn,
                table="author_centroids",
                blob_col="centroid_blob",
                key_cols=("author_openalex_id", "model"),
                model_col="model",
            )
        except Exception:
            logger.warning("author_centroids dtype migration skipped", exc_info=True)


def _m_0016_feedback_events_mode_heal(conn: sqlite3.Connection) -> None:
    """Signal Lab consolidation (2026-04-24): stamp missing
    ``context.mode`` from event_type and rename retired mode values onto
    the consolidated surface (swipe / authors / topics / tier_sort /
    feed / library)."""
    if not table_exists(conn, "feedback_events"):
        return
    heals = 0
    missing_mode_map = {
        "swipe": "swipe",
        "triage_pick": "swipe",
        "author_pref": "authors",
        "topic_pref": "topics",
        "source_pref": "tier_sort",
        "method_match": "swipe",
        "abstract_highlight": "swipe",
        "feed_action": "feed",
        "rating": "library",
        "paper_action": "library",
        "tier_sort": "tier_sort",
    }
    for etype, mode in missing_mode_map.items():
        heals += conn.execute(
            """
            UPDATE feedback_events
            SET context_json = json_set(
                COALESCE(context_json, '{}'),
                '$.mode', ?
            )
            WHERE event_type = ?
              AND (
                    context_json IS NULL
                 OR COALESCE(json_extract(context_json, '$.mode'), '') = ''
              )
            """,
            (mode, etype),
        ).rowcount
    legacy_mode_rename = {
        "triage": "swipe",
        "author_duel": "authors",
        "method_match": "swipe",
        "source_sprint": "tier_sort",
        "abstract_highlight": "swipe",
    }
    for old, new in legacy_mode_rename.items():
        heals += conn.execute(
            """
            UPDATE feedback_events
            SET context_json = json_set(context_json, '$.mode', ?)
            WHERE json_extract(context_json, '$.mode') = ?
            """,
            (new, old),
        ).rowcount
    if heals:
        logger.info("feedback_events.mode heal: consolidated %d rows", heals)


def _m_0017_settings_legacy_cleanup(conn: sqlite3.Connection) -> None:
    """Drop retired LLM/Ollama settings keys and normalize removed
    embedding-provider options onto the canonical local/SPECTER2 path
    (LLM production exit, 2026-04)."""
    if not table_exists(conn, "discovery_settings"):
        return
    from alma.discovery.semantic_scholar import S2_SPECTER2_MODEL

    conn.execute(
        "UPDATE discovery_settings SET value = 'local' "
        "WHERE key = 'ai.provider' AND value = 'minilm'"
    )
    conn.execute(
        """
        UPDATE discovery_settings
        SET value = 'specter2-base'
        WHERE key = 'ai.local_model'
          AND value IN ('minilm-l6', 'bge-base', 'bge-large')
        """
    )
    conn.execute(
        """
        UPDATE discovery_settings
        SET value = ?
        WHERE key = 'embedding_model'
          AND value IN (
            'all-MiniLM-L6-v2',
            'BAAI/bge-base-en-v1.5',
            'BAAI/bge-large-en-v1.5'
          )
        """,
        (S2_SPECTER2_MODEL,),
    )
    for legacy_key in (
        "ai.llm_provider",
        "ai.llm_model",
        "ai.hf_llm_model",
        "ai.openai_llm_model",
        "ai.anthropic_model",
        "ai.auto_compute",
        "ai.ollama_url",
        "ai.ollama_model",
        "strategies.ai_query_planner",
    ):
        conn.execute("DELETE FROM discovery_settings WHERE key = ?", (legacy_key,))
    conn.execute(
        """
        UPDATE discovery_settings
        SET value = 'none'
        WHERE key = 'ai.provider'
          AND value NOT IN ('none', 'local', 'openai')
        """
    )


def _m_0018_gap_feedback_suggestion_bucket(conn: sqlite3.Connection) -> None:
    """Bucket attribution for outcome calibration (Phase 4 #3). The
    ``missing_author_feedback`` table is created lazily by
    ``application.gap_radar`` (its CREATE now includes the column);
    this covers pre-existing tables only."""
    _add_columns(conn, "missing_author_feedback", {"suggestion_bucket": "TEXT"})


def _m_0019_follow_state_heal(conn: sqlite3.Connection) -> None:
    """One-shot heal for drift between authors.author_type='followed' and
    the ``followed_authors`` table (canonical source of truth). Legacy
    import pipelines stamped 'followed' without inserting the follow row,
    leaving phantom-followed authors with no Feed monitor. Demote them,
    then mirror feed_monitors one last time."""
    if not table_exists(conn, "authors") or not table_exists(conn, "followed_authors"):
        return
    demoted = conn.execute(
        """
        UPDATE authors
        SET author_type = 'background'
        WHERE author_type = 'followed'
          AND id NOT IN (SELECT author_id FROM followed_authors)
        """
    ).rowcount
    if demoted:
        logger.info("follow-state heal: demoted %d phantom-followed authors", demoted)
    try:
        from alma.application.feed_monitors import sync_author_monitors

        sync_author_monitors(conn)
    except Exception:
        logger.warning("follow-state heal: monitor mirror sync skipped", exc_info=True)


def _m_0020_topic_aliases_legacy_shape(conn: sqlite3.Connection) -> None:
    """Rebuild a legacy two-column ``topic_aliases`` (alias_term,
    canonical_term) into the current topic_id-keyed shape, preserving the
    alias mappings. Ported from the old lazy
    ``topic_deduplication._migrate_legacy_aliases``."""
    if not table_exists(conn, "topic_aliases"):
        return
    cols = _table_columns(conn, "topic_aliases")
    if "alias_term" not in cols or "topic_id" in cols:
        return

    from alma.library.topic_deduplication import (
        _topic_id_from_normalized,
        normalize_topic,
    )

    old_rows = conn.execute("SELECT alias_term, canonical_term FROM topic_aliases").fetchall()
    conn.execute("DROP TABLE topic_aliases")
    conn.execute(
        """CREATE TABLE topic_aliases (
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
    migrated = 0
    for row in old_rows:
        raw = (row[0] or "").strip()
        canonical = (row[1] or "").strip()
        if not raw or not canonical:
            continue
        normalized = normalize_topic(raw)
        canonical_normalized = normalize_topic(canonical)
        topic_id = _topic_id_from_normalized(canonical_normalized)
        conn.execute(
            """INSERT OR IGNORE INTO topics
               (topic_id, canonical_name, normalized_name, source, created_at)
               VALUES (?, ?, ?, 'auto', ?)""",
            (topic_id, canonical, canonical_normalized, utcnow().isoformat()),
        )
        conn.execute(
            """INSERT OR IGNORE INTO topic_aliases
               (topic_id, raw_term, normalized_term, source, confidence, created_at)
               VALUES (?, ?, ?, 'auto', 1.0, ?)""",
            (topic_id, raw, normalized, utcnow().isoformat()),
        )
        migrated += 1
    if migrated:
        logger.info("topic_aliases legacy-shape rebuild: migrated %d aliases", migrated)


def _m_0021_publication_clusters_scope(conn: sqlite3.Connection) -> None:
    """Key the cluster-layout cache by graph SCOPE (I-1).

    PRIMARY KEY (paper_id) → (paper_id, scope) so a Library layout and a
    Corpus layout coexist per paper. Before this, a Corpus rebuild
    (corpus ⊇ library) overwrote Library cluster assignments, and a Library
    GET then served corpus-space positions/clusters. Existing rows ARE the
    Library layout, so they migrate under scope='library'.
    """
    if not table_exists(conn, "publication_clusters"):
        return
    if "scope" in _table_columns(conn, "publication_clusters"):
        return  # already current shape (fresh DB or re-run)
    logger.info("Migrating publication_clusters PK from (paper_id) to (paper_id, scope)")
    conn.execute("ALTER TABLE publication_clusters RENAME TO publication_clusters_legacy")
    conn.execute(
        """CREATE TABLE publication_clusters (
            paper_id TEXT NOT NULL REFERENCES papers(id) ON DELETE CASCADE,
            scope TEXT NOT NULL DEFAULT 'library',
            cluster_id INTEGER NOT NULL,
            label TEXT DEFAULT '',
            x REAL DEFAULT 0.5,
            y REAL DEFAULT 0.5,
            updated_at TEXT DEFAULT (datetime('now')),
            PRIMARY KEY (paper_id, scope)
        )"""
    )
    conn.execute(
        """
        INSERT INTO publication_clusters
            (paper_id, scope, cluster_id, label, x, y, updated_at)
        SELECT paper_id, 'library', cluster_id, label, x, y, updated_at
        FROM publication_clusters_legacy
        """
    )
    conn.execute("DROP TABLE publication_clusters_legacy")


def _m_0022_papers_component_columns(conn: sqlite3.Connection) -> None:
    """Paper components (parent/child, 2026-06-27): a figure / supporting-info
    file / author-response / dataset is a *part of* a paper, not a paper to
    read. ``component_type`` (figure | supplementary | peer_review | dataset)
    marks it; ``parent_paper_id`` links it to its parent row. Distinct from
    ``canonical_paper_id`` (dedup — "same work twice"); this is part-of. Both
    NULL for a normal paper. See alma.core.components."""
    _add_columns(
        conn,
        "papers",
        {
            "parent_paper_id": "TEXT",
            "component_type": "TEXT",
        },
    )


def _m_0023_influential_citation_count_heal(conn: sqlite3.Connection) -> None:
    """Heal legacy NULL ``influential_citation_count`` to its DDL default (0).

    The column is declared ``INTEGER DEFAULT 0`` and ``PaperResponse`` requires a
    non-null int, but a handful of legacy rows (papers never touched by the S2
    enrichment path) hold NULL — which 500s ``GET /papers/{id}/details`` (the
    popup). Forward-only: bring old data to the current contract once."""
    if not table_exists(conn, "papers"):
        return
    conn.execute(
        "UPDATE papers SET influential_citation_count = 0 WHERE influential_citation_count IS NULL"
    )


def _m_0024_authors_orcid_swept_at(conn: sqlite3.Connection) -> None:
    """ORCID-dedup sweep freshness marker (2026-06-28).

    The Health "Dedup authors by ORCID" card used to count *every* followed
    author with an OpenAlex id — the set the sweep WALKS — so its pending count
    equalled the whole followed list and never dropped after a run (running the
    sweep doesn't unfollow anyone). ``orcid_swept_at`` records when the sweep
    last scanned each author, so the card can count only authors NOT yet scanned
    (or stale) and fall to zero once everyone's been checked. NULL = never
    swept = pending — the correct default for both legacy and fresh rows, so no
    data heal is needed."""
    _add_columns(conn, "authors", {"orcid_swept_at": "TEXT"})


def _m_0025_author_merge_candidates(conn: sqlite3.Connection) -> None:
    """ORCID-dedup review queue (2026-06-28).

    The ORCID sweep no longer auto-merges. It SCANS (network discovery) and
    RECORDS each mergeable split-profile pair here as a pending candidate; the
    Health "Merge ORCID duplicates" card counts these (the truthful "N to merge"
    number — never the author total) and lists them for review before the user
    applies the destructive merge. A row is consumed (deleted) once its merge is
    applied. UNIQUE(primary,alt) keeps a re-scan idempotent.
    """
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS author_merge_candidates (
            id TEXT PRIMARY KEY,
            primary_author_id TEXT NOT NULL,
            alt_author_id TEXT NOT NULL,
            alt_openalex_id TEXT,
            shared_orcid TEXT,
            papers_estimate INTEGER DEFAULT 0,
            discovered_at TEXT,
            UNIQUE (primary_author_id, alt_author_id)
        )
        """
    )


def _m_0026_merge_candidate_source_and_rejections(conn: sqlite3.Connection) -> None:
    """Name-match dedup + a permanent reject system (2026-06-28).

    Duplicate detection now has TWO sources — authoritative ORCID and a
    name/initials heuristic ("E. van Hove" ≈ "Emily van Hove") — so each
    candidate carries its `source` + `confidence` for the review badge. And the
    user can REJECT a wrong suggestion: the unordered author pair goes into
    `author_merge_rejections` (canonical lo/hi ordering, permanent — no decay) and
    every detector skips a rejected pair forever, so it is never resurfaced."""
    _add_columns(
        conn,
        "author_merge_candidates",
        {
            # 'orcid' (shared ORCID, authoritative) | 'name' (name/initials match)
            "source": "TEXT DEFAULT 'orcid'",
            # 'high' | 'medium' | 'low' — only meaningful for source='name'
            "confidence": "TEXT",
        },
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS author_merge_rejections (
            id TEXT PRIMARY KEY,
            author_id_lo TEXT NOT NULL,
            author_id_hi TEXT NOT NULL,
            source TEXT,
            reason TEXT,
            rejected_at TEXT,
            UNIQUE (author_id_lo, author_id_hi)
        )
        """
    )


def _m_0027_suggestion_not_duplicate(conn: sqlite3.Connection) -> None:
    """ "Not a duplicate" verdicts for the suggestion rail (2026-06-28).

    When a suggested author is flagged as a possible name-duplicate of someone you
    follow but the user says "no, different person", we record the suggested
    OpenAlex id here. `_annotate_duplicate_suggestions` then stops flagging it, so
    it returns to the normal "follow a new author" rail instead of being
    suppressed entirely."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS author_suggestion_not_duplicate (
            openalex_id TEXT PRIMARY KEY,
            created_at TEXT
        )
        """
    )


def _m_0028_alerted_publications_channel(conn: sqlite3.Connection) -> None:
    """Per-channel alert dedup (2026-07-18, task 46 §3.1).

    `alerted_publications` gains a `channel` column with UNIQUE(alert_id,
    paper_id, channel): a paper delivered on Slack stays eligible for email
    until email actually receives it (previously one success on ANY channel
    marked the paper alerted for ALL channels forever).

    Rebuild (SQLite can't alter a UNIQUE constraint). Legacy rows are
    expanded to one row per channel the alert currently declares — those
    are the channels the historical send could have reached. Alerts with no
    channels (or deleted alerts) fall back to 'slack', the only sender that
    existed before email support, so their history can't re-fire."""
    if not table_exists(conn, "alerted_publications"):
        return
    cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(alerted_publications)")}
    if "channel" in cols:
        return

    import json as _json
    import uuid as _uuid

    conn.execute("ALTER TABLE alerted_publications RENAME TO alerted_publications_legacy")
    conn.execute(
        """
        CREATE TABLE alerted_publications (
            id TEXT PRIMARY KEY,
            alert_id TEXT NOT NULL REFERENCES alerts(id) ON DELETE CASCADE,
            paper_id TEXT NOT NULL,
            channel TEXT NOT NULL,
            alerted_at TEXT NOT NULL,
            UNIQUE(alert_id, paper_id, channel)
        )
        """
    )
    rows = conn.execute(
        """
        SELECT ap.id, ap.alert_id, ap.paper_id, ap.alerted_at, a.channels
        FROM alerted_publications_legacy ap
        LEFT JOIN alerts a ON a.id = ap.alert_id
        """
    ).fetchall()
    for row in rows:
        try:
            channels = _json.loads(row[4]) if row[4] else []
        except ValueError:
            # Unreadable legacy channels: the row moves with the default
            # channel below, and the warning names it.
            logger.warning("Legacy alert %s has unreadable channels JSON", row[1])
            channels = []
        channels = [str(c) for c in channels if str(c).strip()] or ["slack"]
        for i, channel in enumerate(channels):
            conn.execute(
                """
                INSERT OR IGNORE INTO alerted_publications (id, alert_id, paper_id, channel, alerted_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (row[0] if i == 0 else _uuid.uuid4().hex, row[1], row[2], channel, row[3]),
            )
    conn.execute("DROP TABLE alerted_publications_legacy")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_alerted_alert_paper ON alerted_publications(alert_id, paper_id)"
    )


def _m_0029_venue_monitor_source_id(conn: sqlite3.Connection) -> None:
    """Venue monitors match by OpenAlex source id (2026-07-24, task 47 Phase 1).

    Journal (venue) monitors historically matched by a quoted phrase search on
    the journal NAME — noisy for short names ("Cortex", "Brain"). They now
    require a resolved OpenAlex ``source_id`` in ``config_json``. A legacy
    name-only venue row cannot match under the new path, so mark it
    ``needs_resolution`` and disable it: Settings surfaces it with a "Re-link"
    action (Phase 2) instead of silently returning nothing.

    The venue-follow feature was API-only before this change, so real DBs carry
    zero venue rows — this migrator is written for correctness (dev/test DBs may
    differ) and is a no-op on production data.
    """
    import json as _json

    if not table_exists(conn, "feed_monitors"):
        return
    rows = conn.execute(
        "SELECT id, config_json FROM feed_monitors WHERE monitor_type = 'venue'"
    ).fetchall()
    for row in rows:
        try:
            config = _json.loads(row[1]) if row[1] else {}
        except ValueError:
            logger.warning("Venue monitor %s has unreadable config_json; resolving afresh", row[0])
            config = {}
        if not isinstance(config, dict):
            config = {}
        if str(config.get("source_id") or "").strip():
            continue  # already resolved — forward-only shape, leave it be
        config["needs_resolution"] = True
        conn.execute(
            "UPDATE feed_monitors SET config_json = ?, enabled = 0 WHERE id = ?",
            (_json.dumps(config, ensure_ascii=False), row[0]),
        )


def _m_0030_reorder_position(conn: sqlite3.Connection) -> None:
    """Persisted display order for feed monitors + discovery lenses (task 47).

    Users can drag to reorder followed journals (Feed → Journals) and lenses
    (Discovery). Both get an integer ``position``; existing rows are backfilled
    from their current newest-first order so nothing visibly moves on upgrade.
    """
    for table in ("feed_monitors", "discovery_lenses"):
        _add_columns(conn, table, {"position": "INTEGER NOT NULL DEFAULT 0"})
        if not table_exists(conn, table):
            continue
        rows = conn.execute(f"SELECT id FROM {table} ORDER BY created_at DESC, id ASC").fetchall()
        for idx, row in enumerate(rows):
            conn.execute(f"UPDATE {table} SET position = ? WHERE id = ?", (idx, row[0]))


def _m_0031_ai_provider_local_when_available(conn: sqlite3.Connection) -> None:
    """Auto-enable local SPECTER2 when the environment supports it (task 47 P9).

    The historical default was ``ai.provider='none'`` (S2 pre-computed vectors
    only, ~55% corpus ceiling). On a torch-capable box the free local residual
    fill lifts coverage to ~82%+ within the same SPECTER2 space, so the default
    now follows the environment. This one-time migration flips EXISTING DBs from
    the old ``none`` default to ``local`` when the AI extras are importable;
    fresh DBs already get the environment-aware default. Runs once (versioned),
    so a later explicit ``none`` chosen by the user sticks. See
    PRODUCT_DECISIONS.md D19.
    """
    import os

    from alma.ai.import_state import module_available

    if not table_exists(conn, "discovery_settings"):
        return
    # Respect the explicit ops/test override (matches deps._default_ai_provider).
    override = os.environ.get("ALMA_DEFAULT_AI_PROVIDER", "").strip().lower()
    if override in ("none", "local", "openai"):
        if override == "local":
            conn.execute(
                "UPDATE discovery_settings SET value = 'local' WHERE key = 'ai.provider' AND value = 'none'"
            )
        return
    if not all(module_available(m) for m in ("adapters", "transformers", "torch", "numpy")):
        return
    conn.execute(
        "UPDATE discovery_settings SET value = 'local' WHERE key = 'ai.provider' AND value = 'none'"
    )


def _m_0032_single_corpus_substrate(conn: sqlite3.Connection) -> None:
    """Task 50 M1 (50-G): ONE computed layout — the corpus substrate.

    ``publication_clusters`` used to carry two independently-fitted layouts
    (scope 'library' + 'corpus'). Library views now FILTER the corpus
    substrate, so persisted library-scope rows are dead data — and worse,
    a stale second vocabulary (their cluster ids/labels no longer match
    anything rendered). Forward-only: delete them; the corpus rows are
    untouched (rebuilt on their own cadence by graph-layout maintenance).
    """
    if not table_exists(conn, "publication_clusters"):
        return
    if "scope" not in _table_columns(conn, "publication_clusters"):
        return  # pre-#21 shape; #21 runs first and creates the scoped table
    conn.execute("DELETE FROM publication_clusters WHERE scope != 'corpus'")


def _m_0033_author_seed_status(conn: sqlite3.Connection) -> None:
    """Terminal outcome of a suggested-author paper seed (2026-07-26).

    The `author_seed_thin` repair lands an author's most-cited own papers so
    they clear `projections.MIN_AUTHOR_PUBLICATIONS` and gain a map position, sample
    titles, and a score. Some authors CANNOT clear it: OpenAlex genuinely holds
    fewer than two works for them (observed live — two suggested authors with
    exactly one work in the entire index). Without a record of that, the
    `authors.unplaceable` health row counts them forever and every repair run
    reports "Seeded 0 of N" — a gap that nags and never converges.

    So we record the attempt, exactly as `publication_embedding_fetch_status`
    does for papers S2 has no vector for: `status='exhausted'` means tried and
    terminal, and the health dimension reports it as `exhausted` rather than as
    outstanding work.
    """
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS author_seed_status (
            author_openalex_id TEXT PRIMARY KEY,
            status TEXT NOT NULL,
            declared_works INTEGER,
            local_papers INTEGER,
            reason TEXT,
            attempts INTEGER NOT NULL DEFAULT 0,
            updated_at TEXT
        )
        """
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_author_seed_status_status ON author_seed_status(status)"
    )


def _m_0034_inbox_messages(conn: sqlite3.Connection) -> None:
    """Delivery ledger for the channel-agnostic Inbox (2026-07-26).

    The Inbox lets you send a paper to ALMa from anywhere — Slack from your
    phone today, email or a share sheet later — and have it land in the corpus
    at `status='inbox'`, waiting for triage. This table records the MESSAGES,
    never the papers: a resolved capture is an ordinary `papers` row so
    enrichment, dedup, search and the map all see it at once.

    It exists for three jobs that nothing else can do:

    1. **Idempotency.** Channel delivery is at-least-once — polling twice, or
       crashing mid-batch, re-delivers. `UNIQUE(channel, external_id)` is what
       makes re-processing a no-op instead of a duplicate paper.
    2. **A home for failures.** A message that resolves to no paper has no
       `papers` row to hang off. Without a row here it would vanish silently,
       which is precisely what "no silent failures" forbids.
    3. **The poll cursor.** `MAX(external_id)` per channel is where the next
       fetch resumes, so the cursor is derived from durable state rather than
       kept in a settings blob that can drift out of sync with what was
       actually processed.

    `channel` + `external_id` are deliberately opaque TEXT: Slack's key is a
    message `ts`, email's is a `Message-ID`. The schema does not care.
    """
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS inbox_messages (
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
            UNIQUE(channel, external_id)
        )
        """
    )
    # The cursor read: "highest external_id I have processed for this channel".
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_inbox_messages_cursor "
        "ON inbox_messages(channel, external_id DESC)"
    )
    # The review read: "what failed and needs my attention", newest first.
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_inbox_messages_outcome "
        "ON inbox_messages(outcome, received_at DESC)"
    )


def _m_0035_cluster_placement_provenance(conn: sqlite3.Connection) -> None:
    """Coordinate provenance on the substrate (2026-07-27).

    ``publication_clusters.placement`` records HOW a row's (x, y) was obtained:
    ``'layout'`` (the UMAP fit) or ``'interpolated'`` (approximated between
    rebuilds from nearest placed neighbours). Until now the two were
    indistinguishable, so an approximation rendered as a computed fact.

    Deliberately NOT back-filled. Existing rows are a mix and nothing in the
    schema can tell them apart after the fact, so they stay NULL = "placed
    before provenance was tracked" — the same rule as
    ``tasks/lessons.md`` → "Don't fabricate missing timestamps". The next full
    layout rebuild stamps every row it writes for real.
    """
    if not table_exists(conn, "publication_clusters"):
        return
    _add_columns(conn, "publication_clusters", {"placement": "TEXT"})


def _finalize_discovery_observation_schema(conn: sqlite3.Connection) -> None:
    """Replace the short-lived draft frontier shape with the final contract.

    The observation work was exercised against the dev database before its
    frontier columns were finalized.  That database can therefore already be
    stamped at v36 while still carrying ``candidate_key`` / ``metadata_json``.
    Keep the repair in the migration layer: application code sees exactly one
    current schema and needs no column probes or compatibility branches.
    """
    _add_columns(
        conn,
        "discovery_impressions",
        {"sort_mode": "TEXT NOT NULL DEFAULT 'unknown'"},
    )

    columns = _table_columns(conn, "discovery_frontier")
    if not columns or "frontier_key" in columns:
        return
    if not {"candidate_key", "metadata_json"}.issubset(columns):
        raise RuntimeError(
            "Unsupported discovery_frontier schema: expected the v36 draft "
            "candidate_key/metadata_json columns"
        )

    legacy_table = "discovery_frontier_legacy_0037"
    if table_exists(conn, legacy_table):
        raise RuntimeError(f"Cannot finalize discovery_frontier: {legacy_table} already exists")

    # Index names are database-global. Drop the draft indexes before creating
    # the same canonical names on the replacement table.
    conn.execute("DROP INDEX IF EXISTS idx_discovery_frontier_expiry")
    conn.execute("DROP INDEX IF EXISTS idx_discovery_frontier_coupling")
    conn.execute(f"ALTER TABLE discovery_frontier RENAME TO {legacy_table}")
    conn.execute(
        """
        CREATE TABLE discovery_frontier (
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
        )
        """
    )
    conn.execute(
        f"""
        INSERT INTO discovery_frontier (
            frontier_key, paper_id, title, authors, doi, openalex_id, s2_id,
            year, venue, cited_by_count, coupling_count, metadata, vector,
            vector_model, field_provenance, first_seen_at, last_seen_at,
            expires_at, terminal_at, last_error
        )
        SELECT
            candidate_key,
            paper_id,
            COALESCE(json_extract(metadata_json, '$.title'), ''),
            json_extract(metadata_json, '$.authors'),
            json_extract(metadata_json, '$.doi'),
            json_extract(metadata_json, '$.openalex_id'),
            COALESCE(
                json_extract(metadata_json, '$.semantic_scholar_id'),
                json_extract(metadata_json, '$.s2_id')
            ),
            json_extract(metadata_json, '$.year'),
            COALESCE(
                json_extract(metadata_json, '$.venue'),
                json_extract(metadata_json, '$.journal')
            ),
            COALESCE(json_extract(metadata_json, '$.cited_by_count'), 0),
            COALESCE(json_extract(metadata_json, '$.coupling_count'), 0),
            metadata_json,
            vector,
            vector_model,
            field_provenance,
            first_seen_at,
            last_seen_at,
            expires_at,
            terminal_at,
            last_error
        FROM {legacy_table}
        """
    )
    conn.execute(f"DROP TABLE {legacy_table}")


def _m_0036_discovery_ranking_observations(conn: sqlite3.Connection) -> None:
    """Immutable v3 candidate, exposure, and reusable frontier substrate."""
    # A dev database may already carry the draft frontier table that preceded
    # this migration. Repair it before the canonical index DDL below runs.
    _finalize_discovery_observation_schema(conn)
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS discovery_ranking_candidates (
            id TEXT PRIMARY KEY,
            suggestion_set_id TEXT NOT NULL
                REFERENCES suggestion_sets(id) ON DELETE CASCADE,
            lens_id TEXT NOT NULL
                REFERENCES discovery_lenses(id) ON DELETE CASCADE,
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
        );
        CREATE INDEX IF NOT EXISTS idx_ranking_candidates_set
            ON discovery_ranking_candidates(suggestion_set_id, fused_rank);
        CREATE INDEX IF NOT EXISTS idx_ranking_candidates_paper
            ON discovery_ranking_candidates(paper_id, created_at);

        CREATE TABLE IF NOT EXISTS discovery_impressions (
            id TEXT PRIMARY KEY,
            ranking_candidate_id TEXT
                REFERENCES discovery_ranking_candidates(id) ON DELETE SET NULL,
            recommendation_id TEXT NOT NULL,
            suggestion_set_id TEXT NOT NULL,
            lens_id TEXT NOT NULL,
            paper_id TEXT NOT NULL,
            position INTEGER NOT NULL,
            surface TEXT NOT NULL,
            sort_mode TEXT NOT NULL,
            seen_at TEXT NOT NULL,
            UNIQUE(recommendation_id, surface)
        );
        CREATE INDEX IF NOT EXISTS idx_discovery_impressions_set
            ON discovery_impressions(suggestion_set_id, seen_at);
        CREATE INDEX IF NOT EXISTS idx_discovery_impressions_paper
            ON discovery_impressions(paper_id, seen_at);

        CREATE TABLE IF NOT EXISTS discovery_frontier (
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
        );
        CREATE INDEX IF NOT EXISTS idx_discovery_frontier_expiry
            ON discovery_frontier(expires_at, last_seen_at);
        CREATE INDEX IF NOT EXISTS idx_discovery_frontier_coupling
            ON discovery_frontier(coupling_count DESC, first_seen_at);

        CREATE TABLE IF NOT EXISTS discovery_frontier_edges (
            id TEXT PRIMARY KEY,
            source_key TEXT NOT NULL,
            destination_key TEXT NOT NULL,
            relation TEXT NOT NULL,
            source_api TEXT,
            observed_at TEXT NOT NULL,
            metadata_json TEXT NOT NULL DEFAULT '{}',
            UNIQUE(source_key, destination_key, relation, source_api)
        );
        CREATE INDEX IF NOT EXISTS idx_frontier_edges_source
            ON discovery_frontier_edges(source_key, relation);
        CREATE INDEX IF NOT EXISTS idx_frontier_edges_destination
            ON discovery_frontier_edges(destination_key, relation);
        """
    )
    # API/source identity is exposure metadata, never reward. Remove obsolete
    # per-provider relevance knobs instead of retaining dead compatibility keys.
    conn.execute(
        """
        DELETE FROM discovery_settings
        WHERE key IN (
            'sources.openalex.weight',
            'sources.semantic_scholar.weight',
            'sources.crossref.weight',
            'sources.arxiv.weight',
            'sources.biorxiv.weight',
            'weights.usefulness_boost',
            -- The external lane searches the local frontier now, so there
            -- is no scarce per-branch API budget left to floor.
            'branches.min_budget_per_branch'
        )
        """
    )


def _m_0037_finalize_discovery_observation_schema(conn: sqlite3.Connection) -> None:
    """Finalize any database already stamped with the draft v36 schema."""
    _finalize_discovery_observation_schema(conn)


def _m_0038_rename_paper_signal_feedback_weight(conn: sqlite3.Connection) -> None:
    """`paper_signal_weights.signal_lab` never had anything to do with Signal Lab.

    It is the composite paper-signal's net-decayed-feedback-events component,
    computed from `feedback_events` and read by author-suggestion seeding. The
    name invited exactly one mistake: tuning it expecting the Signal Lab game's
    influence to change, when the game never touched it. Renamed to
    `paper_signal_weights.feedback_events`.

    A stored value is carried across so a user's tuning survives; the old row is
    dropped so the forward-only reader has one key to look for, not two.
    """
    row = conn.execute(
        "SELECT value FROM discovery_settings WHERE key = 'paper_signal_weights.signal_lab'"
    ).fetchone()
    if row is not None:
        conn.execute(
            """
            INSERT INTO discovery_settings (key, value, updated_at)
            VALUES ('paper_signal_weights.feedback_events', ?, datetime(?))
            ON CONFLICT(key) DO UPDATE SET
                value = excluded.value, updated_at = excluded.updated_at
            """,
            (row[0], utcnow().isoformat()),
        )
    conn.execute("DELETE FROM discovery_settings WHERE key = 'paper_signal_weights.signal_lab'")


def _m_0039_author_works_fetch_ledger(conn: sqlite3.Connection) -> None:
    """Seed the author-works fetch ledger from existing centroids (2026-09-05).

    `author_works` used to derive "is this author pending?" from
    `author_centroids.updated_at`, making a DERIVED artifact the freshness clock
    for a NETWORK fetch. Because `refresh_author_centroid` deletes the centroid
    of an author with no usable vectors, those authors could never leave the
    pool and were re-fetched from OpenAlex on every single run, forever.

    The op now reads its own outcome ledger (`author_enrichment_status`, source
    `openalex`, purpose `works`). Without this migrator every existing install
    would show its entire author table as pending on first launch and re-fetch
    the lot — so we seed one settled row per author that HAS a centroid, dated
    at that centroid's `updated_at`. That timestamp is the best available
    evidence of when we last read OpenAlex for them, and it is recorded as such
    in `reason` rather than being passed off as a real fetch record.

    Authors with no centroid get no row and stay pending — which is correct:
    they are exactly the population the old predicate could never converge, and
    they should be fetched once and then settle.
    """
    tables = {
        str(row[0])
        for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
    }
    if not {"authors", "author_centroids", "author_enrichment_status"} <= tables:
        return
    conn.execute(
        """
        INSERT OR IGNORE INTO author_enrichment_status (
            author_id, source, purpose, lookup_key, fields_key, status, reason,
            fields_requested_json, fields_filled_json, attempts,
            last_attempt_at, next_retry_at, updated_at
        )
        SELECT a.id,
               'openalex',
               'works',
               lower(trim(a.openalex_id)),
               'openalex_author_works_v1',
               'already_complete',
               'seeded at migration from the author centroid timestamp; not a recorded fetch',
               '[]',
               '[]',
               0,
               ac.updated_at,
               NULL,
               ac.updated_at
        FROM authors a
        JOIN author_centroids ac
          ON ac.author_openalex_id = lower(trim(a.openalex_id))
        WHERE COALESCE(TRIM(a.openalex_id), '') <> ''
          AND COALESCE(ac.updated_at, '') <> ''
        GROUP BY a.id
        """
    )


def _m_0040_semantic_partition(conn: sqlite3.Connection) -> None:
    """Retired no-op (was: core-owned semantic partition tables, 2026-09-06).

    It created `semantic_partition_members` + state and seeded them from the
    map's `publication_clusters`, so that super-regions and the Signal Lab
    could exist without a map (D24). Both consumers have since left main — the
    map under D24, the Lab and the partition itself under D25 — so this
    migration has nothing left to build and its only remaining effect would be
    to create tables no code reads.

    It stays in the ledger because the ledger is append-only: numbers are never
    reused and entries are never removed, or a DB that already recorded 40
    would re-run a different migration under the same number. It is a no-op,
    not a deletion.

    Existing installs keep the tables they already have; `paper_groups` still
    purges their rows with the paper (they are in `_ALL_PAPER_SIDECAR_TABLES`),
    and every read of them is guarded for absence. Fresh installs never get
    them. To bring the partition back, recover it from `feature/signal-lab` and
    add a NEW migration — do not revive this one.
    """
    return


def _m_0041_fitted_default_signal_weights(conn: sqlite3.Connection) -> None:
    """Move untouched installs from the hand-picked default weights to the fitted ones (2026-09-18).

    Default weights are written into `discovery_settings` on first run, so
    changing the defaults in code reaches nobody who already has a database.
    An install whose nine stored weights are EXACTLY the previous defaults has
    never touched a slider; it moves to the new defaults. Any deviation means a
    deliberate choice and is left alone — a migrator must not overrule a user.
    """
    from alma.discovery.defaults import DEFAULT_SIGNAL_WEIGHTS

    previous = {
        "source_relevance": 0.15, "topic_score": 0.20, "text_similarity": 0.20,
        "author_affinity": 0.15, "journal_affinity": 0.05, "recency_boost": 0.10,
        "citation_quality": 0.05, "feedback_adj": 0.10, "preference_affinity": 0.10,
    }  # fmt: skip
    tables = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    if "discovery_settings" not in tables:
        return
    stored = {
        str(r[0])[len("weights."):]: r[1]
        for r in conn.execute("SELECT key, value FROM discovery_settings WHERE key LIKE 'weights.%'")
    }
    try:
        untouched = all(abs(float(stored[key]) - value) < 1e-9 for key, value in previous.items())
    except (KeyError, TypeError, ValueError):
        return  # missing or unparseable: not the old defaults
    if not untouched:
        return
    for key, value in DEFAULT_SIGNAL_WEIGHTS.items():
        conn.execute("UPDATE discovery_settings SET value = ? WHERE key = ?", (str(value), f"weights.{key}"))


def _m_0042_paper_group_pointer_guards(conn: sqlite3.Connection) -> None:
    """Let the schema refuse a self-link or a pointer to a missing paper (task 45).

    Until now nothing but application code stopped `papers.canonical_paper_id` /
    `parent_paper_id` naming the row itself or a paper that is not in the corpus,
    and both are silent: a self-link is an infinite walk without the resolver's
    cycle guard, and a dangling pointer hides a paper from every standalone read.

    SQLite cannot add a CHECK or a foreign key in place, so the rule is two
    triggers. Existing bad rows are NOT rewritten here — a migrator repairing
    data would hide the defect; Health counts them and Reconcile clears them.
    The update trigger only fires when a pointer changes, so those rows stay
    writable until then.
    """
    from alma.core.paper_groups import install_paper_group_pointer_guards

    tables = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    if "papers" not in tables:
        return
    install_paper_group_pointer_guards(conn)

def _m_0043_paper_pdfs(conn: sqlite3.Connection) -> None:
    """Paper PDF tables (task 81, 2026-09-19).

    ``paper_pdfs`` (one kept file per paper), ``paper_pdf_attempts`` (latest
    outcome per paper × source) and ``paper_pdf_rejections`` (files the user
    marked wrong). The statements are the owner's ``DDL`` — the same ones the
    bootstrap runs — so a migrated DB and a fresh one are identical. Additive
    and repeat-safe; no data to move.
    """
    from alma.application.pdfs.store import DDL

    for statement in DDL:
        conn.execute(statement)


def _m_0044_inbox_message_review(conn: sqlite3.Connection) -> None:
    """Keep failed captures reviewable without erasing their audit record."""
    _add_columns(
        conn,
        "inbox_messages",
        {
            "archived_at": "TEXT",
            "retry_input": "TEXT",
            "updated_at": "TEXT",
        },
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_inbox_messages_attention "
        "ON inbox_messages(archived_at, outcome, received_at DESC)"
    )


def _m_0045_discovery_lane_deadline(conn: sqlite3.Connection) -> None:
    """Give local retrieval one minute on installs still using old default.

    Preserve deliberate user tuning: only exact old default moves. Fresh
    databases receive 60 seconds from ``DISCOVERY_SETTINGS_DEFAULTS``.
    """
    if not table_exists(conn, "discovery_settings"):
        return
    conn.execute(
        "UPDATE discovery_settings SET value = '60' "
        "WHERE key = 'limits.lane_deadline_seconds' AND value = '30'"
    )


def _m_0062_discovery_lane_deadline_180(conn: sqlite3.Connection) -> None:
    """Give local retrieval three minutes on installs still using the 60 s default.

    On a Raspberry Pi under load the graph and offline-frontier lanes took 70-120 s
    and were dropped at 60 s, so the limit is longer: lanes are not dropped.
    Only the exact old default moves; a value the user chose stays. Fresh
    databases get 180 from ``DISCOVERY_SETTINGS_DEFAULTS``.
    """
    if not table_exists(conn, "discovery_settings"):
        return
    conn.execute(
        "UPDATE discovery_settings SET value = '180' "
        "WHERE key = 'limits.lane_deadline_seconds' AND value = '60'"
    )


def _m_0046_discovery_branch_identity(conn: sqlite3.Connection) -> None:
    """Give branches durable identities without guessing lineage from old recs.

    Existing recommendation IDs remain historical. The first refresh records
    complete seed sets for every current branch; future refreshes can then
    preserve a branch across small changes or retire it on ambiguous change.
    """
    conn.execute(
        """CREATE TABLE IF NOT EXISTS discovery_branches (
            id TEXT PRIMARY KEY,
            lens_id TEXT NOT NULL REFERENCES discovery_lenses(id) ON DELETE CASCADE,
            seed_ids TEXT NOT NULL,
            label TEXT NOT NULL,
            state TEXT NOT NULL CHECK(state IN ('active', 'retired')),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            retired_at TEXT
        )"""
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_discovery_branches_lens_state "
        "ON discovery_branches(lens_id, state)"
    )


def _review_legacy_dismiss_ratings(conn: sqlite3.Connection) -> dict[str, str | None]:
    """Judge every 1-star paper that carries a legacy Dismiss event.

    Returns paper id -> None when the rating came from that Dismiss and nothing
    else, or -> the reason it stays. Until the D6 amendment Dismiss stamped
    `rating=1` and wrote `{"action": "dismiss", "rating": 1}`; today's Dismiss
    writes neither, so that event is the proof. Everything that could mean the
    user spoke is doubt, and doubt keeps the rating: any other event on the
    paper or a row merged into it, a non-Dismiss recommendation or Feed action,
    a positive lens signal, a past Library membership (stars had no event before
    July 2026) or any status but `dismissed`.
    """

    def payload(raw: object) -> dict | None:
        try:
            value = json.loads(raw) if raw else None
        except (TypeError, ValueError):
            return None
        return value if isinstance(value, dict) else None

    if not table_exists(conn, "feedback_events"):
        return {}
    events: dict[str, list[tuple[str, object]]] = {}
    for entity_id, event_type, raw in conn.execute(
        "SELECT entity_id, event_type, value FROM feedback_events "
        "WHERE entity_type IN ('paper', 'publication')"
    ):
        events.setdefault(str(entity_id), []).append((str(event_type), raw))

    def legacy_dismiss(raw: object) -> bool:
        value = payload(raw) or {}
        return value.get("action") in {"dismiss", "dismissed"} and value.get("rating") == 1

    def other_event(paper_id: str) -> str | None:
        for event_type, raw in events.get(paper_id, []):
            if event_type == "external_link_click":
                continue  # interest in a link, never a rating
            value = payload(raw)
            if value is None:
                return f"unreadable {event_type} event"
            if value.get("action") not in {"dismiss", "dismissed"}:
                return f"{value.get('action') or event_type} event"
        return None

    def first_other(table: str, query: str, paper_id: str) -> object | None:
        if not table_exists(conn, table):
            return None
        row = conn.execute(query, (paper_id,)).fetchone()
        return row[0] if row else None

    review: dict[str, str | None] = {}
    for paper_id, status, added_at, canonical_id in conn.execute(
        "SELECT id, status, added_at, canonical_paper_id FROM papers WHERE rating = 1"
    ).fetchall():
        paper_id = str(paper_id)
        if not any(legacy_dismiss(raw) for _, raw in events.get(paper_id, [])):
            continue
        twins = [
            str(r[0])
            for r in conn.execute("SELECT id FROM papers WHERE canonical_paper_id = ?", (paper_id,))
        ]
        reason = next(filter(None, map(other_event, [paper_id, *twins])), None)
        if reason is None and status != "dismissed":
            reason = f"status is {status}"
        if reason is None and str(added_at or "").strip():
            reason = "was in the Library"
        if reason is None and canonical_id:
            reason = "merged into another paper"
        if reason is None:
            action = first_other(
                "recommendations",
                "SELECT user_action FROM recommendations WHERE paper_id = ? "
                "AND TRIM(COALESCE(user_action, '')) NOT IN ('', 'dismiss', 'dismissed')",
                paper_id,
            )
            reason = f"recommendation action {action}" if action else None
        if reason is None:
            state = first_other(
                "feed_items",
                "SELECT status FROM feed_items WHERE paper_id = ? "
                "AND COALESCE(status, 'new') NOT IN ('new', 'dismissed')",
                paper_id,
            )
            reason = f"feed action {state}" if state else None
        if reason is None:
            positive = first_other(
                "lens_signals",
                "SELECT signal_value FROM lens_signals WHERE paper_id = ? AND signal_value > 0",
                paper_id,
            )
            reason = "positive lens signal" if positive else None
        review[paper_id] = reason
    return review


def _m_0047_clear_legacy_dismiss_ratings(conn: sqlite3.Connection) -> None:
    """Clear `rating=1` where a legacy Dismiss is the only thing that wrote it (D92-13).

    Those ratings still sent dismissed papers to the S2 negative list and the
    outcome labels, against D6. Only `papers.rating` moves, back to the unrated
    0: membership, `updated_at`, events and lens signals stay, and a second run
    finds nothing left to clear.
    """
    review = _review_legacy_dismiss_ratings(conn)
    cleared = [(paper_id,) for paper_id, reason in review.items() if reason is None]
    if cleared:  # a very old papers table may have no rating column to name
        conn.executemany("UPDATE papers SET rating = 0 WHERE id = ? AND rating = 1", cleared)
    logger.info("Cleared %d legacy Dismiss ratings, kept %d", len(cleared), len(review) - len(cleared))


def _m_0048_drop_lens_max_seeds(conn: sqlite3.Connection) -> None:
    """Remove the seed cap's setting: a lens now seeds every member, so it means nothing."""
    if table_exists(conn, "discovery_settings"):
        conn.execute("DELETE FROM discovery_settings WHERE key = 'lens.max_seeds'")


def _m_0049_discovery_branch_structure(conn: sqlite3.Connection) -> None:
    """Make branch membership the stored truth a refresh keeps (D92-29).

    `discovery_branches.seed_ids` already holds each branch's members. It gains
    which of them joined after the last build, and why a retired branch ended.
    The lens records the structure itself, so existing rows count as one built
    structure and an ordinary refresh after this migration does not recluster.
    """
    if not table_exists(conn, "discovery_lenses"):
        return
    for table, columns in (
        ("discovery_lenses", {"branch_structure": "TEXT"}),
        (
            "discovery_branches",
            {
                "joined_seeds": "TEXT NOT NULL DEFAULT '{}'",
                "retired_reason": "TEXT",
                "successor_ids": "TEXT NOT NULL DEFAULT '[]'",
            },
        ),
    ):
        present = _table_columns(conn, table)
        for column, ddl in columns.items():
            if column not in present:
                conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {ddl}")

    active = conn.execute(
        "SELECT lens_id, seed_ids, updated_at FROM discovery_branches WHERE state = 'active'"
    ).fetchall()
    built: dict[str, dict] = {}
    for lens_id, seed_ids, updated_at in active:
        entry = built.setdefault(lens_id, {"seed_count": 0, "built_at": updated_at})
        entry["seed_count"] += len(json.loads(seed_ids))
        entry["built_at"] = max(entry["built_at"], updated_at)
    for lens_id, entry in built.items():
        row = conn.execute(
            "SELECT branch_controls FROM discovery_lenses WHERE id = ?", (lens_id,)
        ).fetchone()
        controls = json.loads(row[0]) if row and row[0] else {}
        conn.execute(
            "UPDATE discovery_lenses SET branch_structure = ? WHERE id = ?",
            (
                json.dumps(
                    {
                        "revision": 1,
                        "built_at": entry["built_at"],
                        "trigger": "migrated",
                        "resolution": float(controls.get("resolution") or 1.0),
                        "seed_count": entry["seed_count"],
                    }
                ),
                lens_id,
            ),
        )


def _m_0050_legacy_branch_controls(conn: sqlite3.Connection) -> None:
    """Give each pin, boost and mute from before schema 46 the branch it was set on.

    A released branch id was a hash of its seeds and no table held its members,
    so the first rebuild had nothing to map those ids from: every control stayed
    on an id no branch would ever have again. Two records still name the papers
    behind an id. The stored previews, which are what the Branch panel set the
    control from, list the branch's strongest seeds. The recommendations made
    under the id count once the user saved the paper, which makes it a seed.

    One active row per controlled id is all the first rebuild needs, so
    `plan_branch_lineage` carries each control by the one rule it already has. A
    control no record can place keeps a row with no members, so that rebuild
    reports it as dropped and Branch Studio shows it, instead of it vanishing.
    """
    if not table_exists(conn, "discovery_lenses"):
        return
    previewed: dict[tuple[str, str], dict] = {}
    if table_exists(conn, "materialized_views"):
        rows = conn.execute(
            "SELECT payload FROM materialized_views WHERE view_key LIKE 'discovery:branches:%'"
        ).fetchall()
        for (payload,) in rows:
            # A stored view is a cache: one unreadable row costs its evidence,
            # never the upgrade.
            try:
                preview = json.loads(payload or "{}")
            except ValueError:
                continue
            for branch in preview.get("branches") or []:
                entry = previewed.setdefault(
                    (preview.get("lens_id"), branch.get("id")),
                    {"label": branch.get("label"), "seeds": set()},
                )
                entry["seeds"].update(
                    str(seed["paper_id"])
                    for seed in branch.get("seed_context") or []
                    if seed.get("paper_id")
                )

    lenses = conn.execute(
        """
        SELECT id, branch_controls FROM discovery_lenses
        WHERE branch_structure IS NULL AND branch_controls IS NOT NULL
          AND id NOT IN (SELECT lens_id FROM discovery_branches)
        """
    ).fetchall()
    now = utcnow().isoformat()
    for lens_id, raw_controls in lenses:
        controls = json.loads(raw_controls) or {}
        branch_ids = {
            branch_id
            for key in ("pinned", "boosted", "muted")
            for branch_id in controls.get(key) or []
        }
        for branch_id in sorted(branch_ids):
            entry = previewed.get((lens_id, branch_id)) or {"label": None, "seeds": set()}
            saved = conn.execute(
                """
                SELECT r.paper_id, r.branch_label
                FROM recommendations r
                JOIN papers p ON p.id = r.paper_id AND p.status = 'library'
                WHERE r.lens_id = ? AND r.branch_id = ?
                """,
                (lens_id, branch_id),
            ).fetchall()
            label = entry["label"] or next((row[1] for row in saved if row[1]), "")
            conn.execute(
                """
                INSERT OR IGNORE INTO discovery_branches (
                    id, lens_id, seed_ids, label, state, created_at, updated_at
                ) VALUES (?, ?, ?, ?, 'active', ?, ?)
                """,
                (
                    branch_id,
                    lens_id,
                    json.dumps(sorted(entry["seeds"] | {str(row[0]) for row in saved})),
                    label,
                    now,
                    now,
                ),
            )


def _m_0051_periodic_feed_refresh_window(conn: sqlite3.Connection) -> None:
    """Close the window of the one row every scheduled Feed refresh shared.

    The fixed job id `periodic_feed_refresh` kept the `started_at` of its first
    run while `finished_at` moved on, so read as a fetch window it spans weeks and
    would put all of them into Feed's New list. Its real start is gone; the
    finish is the one known fact, and it keeps the row's "last refresh" true.
    """
    if not table_exists(conn, "operation_status"):
        return
    conn.execute(
        "UPDATE operation_status SET started_at = finished_at "
        "WHERE job_id = 'periodic_feed_refresh' AND finished_at IS NOT NULL"
    )


def _m_0052_drop_noop_discovery_settings(conn: sqlite3.Connection) -> None:
    """Delete stored discovery settings nothing reads any more.

    The strategy toggles and the listed limits fed only the legacy generator or
    no code at all; the ``graph.*`` and ``maintenance.*`` rows belong to the map
    and the cluster-label task that left this line. The stored
    ``discovery:channel_yield`` view goes with its module.
    """
    if table_exists(conn, "discovery_settings"):
        keys = (
            "citation_fabric.coupling_bonus_max",
            "citation_fabric.cocitation_bonus_max",
            "strategies.related_works",
            "strategies.topic_search",
            "strategies.followed_authors",
            "strategies.coauthor_network",
            "strategies.citation_chain",
            "strategies.semantic_scholar",
            "strategies.s2_recommend",
            "strategies.branch_explorer",
            "strategies.taste_topics",
            "strategies.taste_authors",
            "strategies.taste_venues",
            "strategies.recent_wins",
            "strategies.adaptive_channels",
            "limits.max_results",
            "limits.feedback_decay_days_full",
            "limits.feedback_decay_days_half",
            "limits.taste_topic_queries",
            "limits.taste_author_queries",
            "limits.taste_venue_queries",
            "limits.recent_win_queries",
        )
        placeholders = ",".join("?" for _ in keys)
        conn.execute(f"DELETE FROM discovery_settings WHERE key IN ({placeholders})", keys)
        conn.execute(
            """
            DELETE FROM discovery_settings
            WHERE key LIKE 'graph.layout_sig:%'
               OR key LIKE 'maintenance.graph_layouts.%'
               OR key LIKE 'maintenance.cluster_labels.%'
            """
        )
    if table_exists(conn, "materialized_views"):
        conn.execute("DELETE FROM materialized_views WHERE view_key = 'discovery:channel_yield'")


def _m_0053_followed_authors_are_active(conn: sqlite3.Connection) -> None:
    """Restore every followed author left soft-removed: follow wins.

    Following never cleared ``status='removed'``, and a removal never checked
    the follow, so an author could be both. Such a row was still refreshed by
    its Feed monitor while it dropped out of the active author views.
    """
    if table_exists(conn, "authors") and table_exists(conn, "followed_authors"):
        conn.execute(
            "UPDATE authors SET status = 'active' WHERE status = 'removed' "
            "AND id IN (SELECT author_id FROM followed_authors)"
        )


def _m_0054_retire_hosted_embedding_provider(conn: sqlite3.Connection) -> None:
    """Move an install off the OpenAI provider, which left this line.

    ``ai.provider`` falls back to the environment's default and ``embedding_model``
    returns to SPECTER2, the model Semantic Scholar keeps filling. The stored key
    goes: nothing reads it any more. Vectors of the old model stay as inert rows
    no reader selects; Settings' Delete inactive removes them. SPECTER2 rows are
    not touched.
    """
    if table_exists(conn, "discovery_settings"):
        conn.execute("DELETE FROM discovery_settings WHERE key = 'ai.openai_api_key'")
        row = conn.execute(
            "SELECT value FROM discovery_settings WHERE key = 'ai.provider'"
        ).fetchone()
        if row is not None and str(row[0] or "").strip().lower() not in ("none", "local"):
            from alma.api.deps import default_ai_provider

            conn.execute(
                "UPDATE discovery_settings SET value = ? WHERE key = 'ai.provider'",
                (default_ai_provider(),),
            )
        conn.execute(
            "UPDATE discovery_settings SET value = 'allenai/specter2_base' "
            "WHERE key = 'embedding_model' AND value <> 'allenai/specter2_base'"
        )

    from alma.core.secrets import delete_secret

    delete_secret("openai.api_key")


def _m_0055_phantom_followed_authors(conn: sqlite3.Connection) -> None:
    """Demote every author marked followed with no follow row, again.

    Migration 19 did this once, but the import writer kept leaning on the column
    default of 'followed', so the rows came back: 1,104 of 1,191 on a copy of
    prod. They took real-follow priority in author hydration. Existing databases
    keep the old default, because SQLite cannot change one in place; every writer
    now names the type (`tests/test_author_type_writers.py`).
    """
    if table_exists(conn, "authors") and table_exists(conn, "followed_authors"):
        demoted = conn.execute(
            """
            UPDATE authors
            SET author_type = 'background'
            WHERE author_type = 'followed'
              AND id NOT IN (SELECT author_id FROM followed_authors)
            """
        ).rowcount
        logger.info("phantom follows: demoted %d authors", demoted)


def _m_0056_author_merges(conn: sqlite3.Connection) -> None:
    """The ledger an author merge writes, and the name of a row-less candidate."""
    from alma.core.author_identity import AUTHOR_MERGES_DDL, AUTHOR_MERGES_INDEX_DDL

    conn.execute(AUTHOR_MERGES_DDL)
    conn.execute(AUTHOR_MERGES_INDEX_DDL)
    _add_columns(conn, "author_merge_candidates", {"alt_name": "TEXT"})


def _m_0057_paper_same_work(conn: sqlite3.Connection) -> None:
    """Splits that stay split, registered relations, and the widened preprint index."""
    from alma.core.paper_groups import (
        PAPER_GROUP_REJECTIONS_DDL,
        PAPER_RELATIONS_DDL,
        PAPER_RELATIONS_INDEX_DDL,
        PREPRINT_YEAR_INDEX_SQL,
    )

    conn.execute(PAPER_GROUP_REJECTIONS_DDL)
    conn.execute(PAPER_RELATIONS_DDL)
    conn.execute(PAPER_RELATIONS_INDEX_DDL)
    # SQLite uses a partial index only for a query that repeats its predicate.
    if conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = 'idx_papers_preprint_year'"
    ).fetchone():
        conn.execute("DROP INDEX idx_papers_preprint_year")
        conn.execute(PREPRINT_YEAR_INDEX_SQL)


def _m_0059_recency_default_005(conn: sqlite3.Connection) -> None:
    """Installs still on the built-in weights get the new Recency default, 0.05 (ledger 109, 2026-11-08).

    Default weights are written into `discovery_settings` on first run, so a new
    default in code reaches nobody who already has a database (see migration 41).
    Only an install whose nine stored weights are EXACTLY the previous defaults
    moves, and only its Recency weight; any other value is a choice the user made
    and is left alone.
    """
    previous = {
        "source_relevance": 0.14, "topic_score": 0.0, "text_similarity": 0.51,
        "author_affinity": 0.0, "journal_affinity": 0.05, "recency_boost": 0.0,
        "citation_quality": 0.12, "feedback_adj": 0.09, "preference_affinity": 0.09,
    }  # fmt: skip
    if not table_exists(conn, "discovery_settings"):
        return
    stored = {
        str(r[0])[len("weights."):]: r[1]
        for r in conn.execute("SELECT key, value FROM discovery_settings WHERE key LIKE 'weights.%'")
    }
    try:
        untouched = all(abs(float(stored[key]) - value) < 1e-9 for key, value in previous.items())
    except (KeyError, TypeError, ValueError):
        return  # missing or unparseable: not the previous defaults
    if untouched:
        conn.execute("UPDATE discovery_settings SET value = '0.05' WHERE key = 'weights.recency_boost'")


def _m_0058_hold_reconcile_for_the_repair(conn: sqlite3.Connection) -> None:
    """Deploying makes no bulk merge. A stored opt-in would outlive the new default.

    The wider same-work rules find hundreds of merges in an existing corpus. They
    run once, by hand, from `alma.services.merge_repairs`, after a backup. The
    Health page can opt back in afterwards.
    """
    if table_exists(conn, "discovery_settings"):
        conn.execute(
            "UPDATE discovery_settings SET value = 'false' "
            "WHERE key = 'maintenance.paper_group_reconcile.auto_enabled'"
        )


def _m_0060_source_calls(conn: sqlite3.Connection) -> None:
    """The outgoing-call ledger (ledger 106 item i, 2026-11-08).

    One row per HTTP attempt ALMa sends to an outside service, linked to its
    Activity job. The statements are the owner's DDL (``core.call_log``), the
    same ones the bootstrap runs, so a migrated database and a fresh one are
    identical. Additive and repeat-safe; no data to move.
    """
    from alma.core.call_log import SOURCE_CALLS_DDL

    for statement in SOURCE_CALLS_DDL:
        conn.execute(statement)


def _m_0061_papers_title_key(conn: sqlite3.Connection) -> None:
    """The stored dedup title key: ``papers.title_key``, its index and its trigger.

    The year + title step of the dedup ladder normalised every title of the
    candidate years on each call (402,811 calls for 37 upserts on the Pi-scale
    copy, ledger 106 step 5 / 7e). Every existing row is keyed here, in chunks,
    BEFORE the index is built (one index build instead of 69k index updates).
    Number 61: it lands before the tiers (ledger 117, 2026-11-27), which move to 62.
    """
    from alma.core.paper_updates import TITLE_KEY_DDL, refresh_title_keys

    if not table_exists(conn, "papers"):
        return
    _add_columns(conn, "papers", {"title_key": "TEXT"})
    if not {"title", "year"} <= _table_columns(conn, "papers"):
        return  # a partial legacy table: nothing to key, no column to index
    keyed = refresh_title_keys(conn)
    for statement in TITLE_KEY_DDL:
        conn.execute(statement)
    logger.info("papers.title_key: keyed %d existing papers", keyed)


def _m_0063_papers_ingest_tier(conn: sqlite3.Connection) -> None:
    """Two ingest tiers (ledger 106 step 1b): ``papers.ingest_tier`` + its LIGHT index.

    Every existing row lands FULL through the column default, so nothing
    changes on upgrade: rows become LIGHT only through the declared one-time
    operation or a LIGHT writer (``alma.core.paper_tiers``). Number 63: 61 is
    the title key and 62 the Discovery lane deadline.
    """
    from alma.core.paper_tiers import INGEST_TIER_COLUMN_DDL, TIER_DDL

    if not table_exists(conn, "papers"):
        return
    _add_columns(conn, "papers", {"ingest_tier": INGEST_TIER_COLUMN_DDL})
    if not {"id", "status"} <= _table_columns(conn, "papers"):
        return  # a partial legacy table: no id to index, no status to guard
    for statement in TIER_DDL:
        conn.execute(statement)


def _m_0064_papers_external_ids(conn: sqlite3.Connection) -> None:
    """``papers.pmid`` / ``pmcid`` / ``mag_id``: the S2-askable ids OpenAlex gives (118 row 32).

    A work without a DOI resolves on the Semantic Scholar batch by its PubMed,
    PMC or MAG id (`semantic_scholar.S2_LOOKUP_ORDER`) instead of one title
    match per paper. Existing rows stay NULL; the next OpenAlex fetch of a work
    fills them (fill-only, `ingest._merge_updates`). Number 64: 63 is the
    ingest tier.
    """
    if not table_exists(conn, "papers"):
        return
    _add_columns(conn, "papers", {"pmid": "TEXT", "pmcid": "TEXT", "mag_id": "TEXT"})


def _m_0065_drop_osf_components(conn: sqlite3.Connection) -> None:
    """Delete the OSF project folders and files ingested as papers (ledger 118).

    OpenAlex lists folders and files of OSF projects as "preprint" works with no
    DOI ("Manuscript", "Supplementary", "04_analysis"); a real OSF preprint
    always carries an OSF-minted DOI. Listing paths drop them since 0.25.2
    (`openalex.work_types.is_osf_component`); this removes the ones already
    stored: 235 of 7,695 papers of 62 followed authors on a fresh rebuild.

    Stored as: no DOI, and the source name (`papers.journal`) starts with "OSF "
    or the landing page (`papers.url`) is on osf.io. Only a paper nothing
    depends on goes (`application.authors._PAPER_IS_DISPOSABLE_SQL`, the check
    an unfollow uses): anything the user saved, rated, tagged or acted on stays.
    The delete cascades to the paper's own rows, as an unfollow's does.
    """
    needed = (
        "papers", "collection_items", "publication_tags", "paper_pdfs", "lens_signals",
        "inbox_messages", "recommendations", "feed_items", "feedback_events",
    )
    missing = [t for t in needed if not table_exists(conn, t)]
    if missing:
        logger.info("drop_osf_components: skipped, tables missing: %s", ", ".join(missing))
        return
    from alma.application.authors import _PAPER_IS_DISPOSABLE_SQL

    deleted = conn.execute(
        f"""
        DELETE FROM papers WHERE id IN (
            SELECT p.id FROM papers p
            WHERE COALESCE(TRIM(p.doi), '') = ''
              AND (
                  lower(TRIM(COALESCE(p.journal, ''))) LIKE 'osf %'
                  OR lower(COALESCE(p.url, '')) LIKE 'http%://osf.io/%'
                  OR lower(COALESCE(p.url, '')) LIKE 'http%://%.osf.io/%'
              )
              AND {_PAPER_IS_DISPOSABLE_SQL}
        )
        """
    ).rowcount
    logger.info("drop_osf_components: deleted %d OSF project components", deleted)


def _m_0066_ai_provider_local_on_lite_with_onnx(conn: sqlite3.Connection) -> None:
    """Turn the local embedder on once where the lite image now has one (ledger 121).

    Until this version a machine without torch stored ``ai.provider = 'none'``
    at its first start: there was nothing local to run. The lite image now
    carries SPECTER2 as an ONNX model, and a new database on it defaults to
    ``local`` (`deps.default_ai_provider`). This flips an EXISTING ``none`` to
    ``local`` when that model is present and the machine has no torch, as
    migration 31 did for torch machines (D19): the stored ``none`` was the old
    default there, not a choice. Runs once (versioned), so a ``none`` chosen
    afterwards in Settings sticks. ``ALMA_DEFAULT_AI_PROVIDER`` is respected.
    No schema change.
    """
    import os

    from alma.ai.import_state import module_available
    from alma.discovery import onnx_embedder

    if not table_exists(conn, "discovery_settings"):
        return
    override = os.environ.get("ALMA_DEFAULT_AI_PROVIDER", "").strip().lower()
    if override in ("none", "local"):
        if override == "local":
            conn.execute(
                "UPDATE discovery_settings SET value = 'local' WHERE key = 'ai.provider' AND value = 'none'"
            )
        return
    if all(module_available(m) for m in ("adapters", "transformers", "torch", "numpy")):
        return  # a torch machine: migration 31's case, and a 'none' there is a choice
    if not onnx_embedder.model_present():
        return
    conn.execute(
        "UPDATE discovery_settings SET value = 'local' WHERE key = 'ai.provider' AND value = 'none'"
    )


def _m_0067_s2_no_match_asked_again_once(conn: sqlite3.Connection) -> None:
    """Ask Semantic Scholar once more about every paper it "did not know" (ledger 120).

    Until this version the S2 metadata phase matched an answer by the `paperId`
    and DOI S2 returned, not by the id it had asked with. S2 answers a merged
    paper's old id under its new one and often returns no DOI, so the answer
    matched no paper and the paper was stored as unknown to S2: a final
    ``terminal_no_match`` row in the metadata ledger, plus an ``unmatched``
    vector row that is final for a paper older than a year
    (`s2_dispatch.S2_RECHECK_HORIZON_DAYS`). Such a paper kept no S2 vector and
    no S2 summary. A stored mark does not say whether it was right, so all of
    them go: with no ledger row the paper is due again under the ordinary rule
    (`s2_dispatch.s2_metadata_due_sql`), is asked in the usual batches (500 ids
    a request), and a paper S2 really does not know gets its mark back, this
    time from an answer matched by the asked id. The vector job's own
    ``unmatched`` rows stay: it always matched by the asked id. Runs once
    (versioned). No schema change.

    Historical: it ran on every install before re-arms were declared in
    Activity, and it writes no Activity row. A later contract change re-arms
    through a declared operation instead (`retry_policy.declare_rearm`, as
    `s2_dispatch.rearm_old_s2_fields` does), never through a migration like
    this one.
    """
    if not table_exists(conn, "paper_enrichment_status"):
        return
    suspects = """
        SELECT paper_id FROM paper_enrichment_status
        WHERE source = 'semantic_scholar' AND purpose = 'metadata'
          AND status = 'terminal_no_match'
    """
    if table_exists(conn, "publication_embedding_fetch_status"):
        conn.execute(
            f"""
            DELETE FROM publication_embedding_fetch_status
            WHERE source = 'semantic_scholar' AND status = 'unmatched'
              AND paper_id IN ({suspects})
            """
        )
    conn.execute(
        """
        DELETE FROM paper_enrichment_status
        WHERE source = 'semantic_scholar' AND purpose = 'metadata'
          AND status = 'terminal_no_match'
        """
    )


def _m_0068_local_vector_encoder(conn: sqlite3.Connection) -> None:
    """``publication_embeddings.encoder``: the encoder a local vector was computed with (ledger 129).

    The local writer (`embeddings.store_local_vectors`) stores it from now on;
    Semantic Scholar's rows carry none. Existing local rows stay NULL: they were
    made by an older encoder (torch, or the 8-bit ONNX model of the retired lite
    image), and the re-embedding operation (`embedding_chain.schedule_local_reencode`)
    computes each of them again once.
    """
    _add_columns(conn, "publication_embeddings", {"encoder": "TEXT"})


def _m_0069_drop_compute_profile_setting(conn: sqlite3.Connection) -> None:
    """Delete the stored compute profile (``compute.profile``): there is one profile now (ledger 129)."""
    if table_exists(conn, "discovery_settings"):
        conn.execute("DELETE FROM discovery_settings WHERE key = 'compute.profile'")


def _m_0070_max_branches_within_cap(conn: sqlite3.Connection) -> None:
    """Bring a stored Max Branches above 6 down to 6, the cap every branch build keeps.

    The setting accepted 2 to 12 while every branch build kept at most 6, so 7 to
    12 behaved as 6. The settings model now accepts 2 to 6 and the build reads
    the stored value as its ceiling; this keeps an older value valid and the
    number of branches it produced unchanged.
    """
    if not table_exists(conn, "discovery_settings"):
        return
    conn.execute(
        "UPDATE discovery_settings SET value = '6' "
        "WHERE key = 'branches.max_clusters' AND CAST(value AS INTEGER) > 6"
    )

def _m_0071_drop_dead_tables(conn: sqlite3.Connection) -> None:
    """Drop the tables and the column no code reads.

    - ``graph_cache``, ``graph_cluster_labels``: caches of the paper map, which
      is no longer built; ``materialized_views`` holds every cached view now.
    - ``lens_signals``: per-lens feedback rows; no scorer ever read them and
      their writers are gone. ``feedback_events`` keeps the record.
    - ``discovery_frontier_edges``: citation edges that nothing writes or reads.
    - ``discovery_ranking_candidates.shadow_score``: no shadow ranker writes it,
      so every new row stored NULL.

    Their indexes go with the tables. Each step is guarded, so a database that
    never had one of them skips it.
    """
    for table in ("graph_cache", "graph_cluster_labels", "lens_signals", "discovery_frontier_edges"):
        conn.execute(f"DROP TABLE IF EXISTS {table}")
    if "shadow_score" in _table_columns(conn, "discovery_ranking_candidates"):
        conn.execute("ALTER TABLE discovery_ranking_candidates DROP COLUMN shadow_score")


def _m_0072_papers_edited_fields(conn: sqlite3.Connection) -> None:
    """``papers.edited_fields``: the columns the user edited by hand (`core.paper_updates`).

    No source writes a listed column again. Existing rows stay NULL (no edit
    recorded): an edit made before this column existed is not known.
    """
    from alma.core.paper_updates import EDITED_FIELDS_COLUMN_DDL

    if not table_exists(conn, "papers"):
        return
    _add_columns(conn, "papers", {"edited_fields": EDITED_FIELDS_COLUMN_DDL})


def _m_0073_drop_settings_without_a_control(conn: sqlite3.Connection) -> None:
    """Delete the stored Discovery settings no control can set; each is a constant now.

    The paper-signal, candidate-author and author-suggestion weights, the
    author-suggestion cache age, the three Semantic Scholar bulk-search filters
    and the scoring calibration interval were read from ``discovery_settings``
    but no route or screen wrote them (a Reset stored their defaults). Their
    owners now hold them as named constants, so a stored row is dead.
    """
    if not table_exists(conn, "discovery_settings"):
        return
    conn.execute(
        """
        DELETE FROM discovery_settings
        WHERE key LIKE 'paper\\_signal\\_weights.%' ESCAPE '\\'
           OR key LIKE 'candidate\\_author\\_weights.%' ESCAPE '\\'
           OR key LIKE 'author\\_suggestion\\_weights.%' ESCAPE '\\'
           OR key IN (
               'author_suggestion_cache_ttl_hours',
               'sources.semantic_scholar.fields_of_study',
               'sources.semantic_scholar.publication_types',
               'sources.semantic_scholar.open_access_pdf',
               'schedule.scoring_calibration_interval_hours'
           )
        """
    )


def _m_0074_s2_requested_by_job_id(conn: sqlite3.Connection) -> None:
    """``paper_enrichment_status.requested_by_job_id``: the operation that asked for the row's work.

    The S2 dispatcher packs the papers of several operations into one request
    and writes one Activity child row under each of them (ledger 120 step 5).
    Existing rows stay NULL: who asked for them before this column is not known.
    """
    _add_columns(conn, "paper_enrichment_status", {"requested_by_job_id": "TEXT"})


def _m_0075_drop_s2_vector_request_batch_size(conn: sqlite3.Connection) -> None:
    """Delete the stored request size of the S2 vector repair; no control sets it now.

    Startup seeded ``maintenance.s2_vector.request_batch_size`` and the Health
    card let the user change it, but since the S2 dispatcher runs the repair
    (ledger 120 step 4) every request carries what the transport's caps allow
    and the run never read it. It was the only task with such a setting.
    """
    if not table_exists(conn, "discovery_settings"):
        return
    conn.execute(
        "DELETE FROM discovery_settings WHERE key = 'maintenance.s2_vector.request_batch_size'"
    )


def _m_0076_drop_health_snapshot_interval_setting(conn: sqlite3.Connection) -> None:
    """Delete the stored ``schedule.health_snapshot_interval_minutes``; no control sets it now.

    The Health snapshot cadence read it as a user override, but no route or
    screen ever wrote it. ``ALMA_HEALTH_SNAPSHOT_INTERVAL_MINUTES`` stays the
    one override, so a stored row is dead.
    """
    if not table_exists(conn, "discovery_settings"):
        return
    conn.execute(
        "DELETE FROM discovery_settings WHERE key = 'schedule.health_snapshot_interval_minutes'"
    )


def _m_0077_drop_monitor_search_knobs(conn: sqlite3.Connection) -> None:
    """Delete two per-monitor search knobs that only the API could set.

    A branch monitor's ``temperature`` and a preprint monitor's
    ``semantic_scholar_enabled`` had no control; the Feed search now uses the
    global ``monitor_defaults.search_temperature`` (with the branch floor) and
    ``sources.semantic_scholar.enabled``. Stored configs lose the two keys.
    """
    if not table_exists(conn, "feed_monitors"):
        return
    conn.execute("""UPDATE feed_monitors
           SET config_json = json_remove(config_json, '$.temperature', '$.semantic_scholar_enabled')
           WHERE json_valid(config_json)
             AND (json_type(config_json, '$.temperature') IS NOT NULL
                  OR json_type(config_json, '$.semantic_scholar_enabled') IS NOT NULL)""")


#: The learned ranking weights of each Discovery unit (ledger 132): one row per
#: lens and unit ('' = the lens's lens-wide cards). Migration 78 creates it and
#: migration 94 drops it with the learner.
DISCOVERY_WEIGHT_STATE_DDL = """CREATE TABLE IF NOT EXISTS discovery_weight_state (
    lens_id TEXT NOT NULL REFERENCES discovery_lenses(id) ON DELETE CASCADE,
    unit TEXT NOT NULL,
    generation INTEGER NOT NULL,
    baseline_key TEXT NOT NULL,
    offsets TEXT NOT NULL DEFAULT '{}',
    deployed_at TEXT,
    fit_evidence TEXT NOT NULL DEFAULT '[]',
    candidate TEXT,
    evidence_since TEXT,
    checked_until TEXT,
    fit_works INTEGER NOT NULL DEFAULT 0,
    decision TEXT,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (lens_id, unit)
)"""


def _m_0078_discovery_weight_state(conn: sqlite3.Connection) -> None:
    """Add the durable state of the adaptive family-weight learner (ledger 132).

    A new table and nothing else: every unit starts with no row, which is the
    configured baseline, so existing decks and scores are unchanged.
    """
    conn.execute(DISCOVERY_WEIGHT_STATE_DDL)


def _m_0079_drop_branches_temperature(conn: sqlite3.Connection) -> None:
    """Delete the stored global ``branches.temperature``; the Recommendation Mode sets it now.

    The branch spread is the mode's (``mode_policy``), or a lens's own
    Temperature. A Reset used to store the old default, so the row may exist,
    and no code reads it.
    """
    if not table_exists(conn, "discovery_settings"):
        return
    conn.execute("DELETE FROM discovery_settings WHERE key = 'branches.temperature'")


def _m_0080_drop_branch_query_variants(conn: sqlite3.Connection) -> None:
    """Delete the stored ``branches.query_core_variants`` and ``query_explore_variants``.

    How many queries a branch writes is now the planner's own constant
    (``seed_profile.BRANCH_CORE_QUERIES``, ``BRANCH_EXPLORE_QUERIES``): the
    sliders went, and a stored value no code reads is removed.
    """
    if not table_exists(conn, "discovery_settings"):
        return
    conn.execute(
        "DELETE FROM discovery_settings "
        "WHERE key IN ('branches.query_core_variants', 'branches.query_explore_variants')"
    )


def _m_0081_feed_items_seen(conn: sqlite3.Connection) -> None:
    """``feed_items.seen_at`` and ``skip_checked_at``: Feed New is "not seen yet".

    A Feed paper leaves New only when its card has been on
    screen (``observations.record_impressions``), and a seen paper with no
    action is a skip, decided once at the next Feed visit (``skip_checked_at``).
    Before this, nothing recorded what was seen. The last Feed visit
    (``feed.last_seen_at``) is the best record there is: every row fetched by
    then was in the Feed the user last opened, so it is marked seen and its
    skip decided (no skip: it was never observed). Rows fetched after it stay
    New. Without a recorded visit nothing is marked.
    """
    from alma.application.feed import FEED_LAST_SEEN_KEY

    _add_columns(conn, "feed_items", {"seen_at": "TEXT", "skip_checked_at": "TEXT"})
    if not table_exists(conn, "feed_items") or not table_exists(conn, "discovery_settings"):
        return
    row = conn.execute(
        "SELECT value FROM discovery_settings WHERE key = ?", (FEED_LAST_SEEN_KEY,)
    ).fetchone()
    stamp = str((row[0] if row else "") or "").strip()
    if not stamp:
        return
    conn.execute(
        """
        UPDATE feed_items SET seen_at = ?, skip_checked_at = ?
        WHERE seen_at IS NULL
          AND substr(replace(fetched_at, ' ', 'T'), 1, 19) <= substr(replace(?, ' ', 'T'), 1, 19)
        """,
        (stamp, stamp, stamp),
    )


def _m_0082_drop_lens_temperature(conn: sqlite3.Connection) -> None:
    """Delete each lens's stored ``branch_controls.temperature``; the mode sets the spread.

    The global Recommendation Mode is the one control of how far Discovery
    wanders; no code reads a lens's value.
    """
    if not table_exists(conn, "discovery_lenses"):
        return
    conn.execute("""UPDATE discovery_lenses
           SET branch_controls = json_remove(branch_controls, '$.temperature')
           WHERE json_valid(branch_controls)
             AND json_type(branch_controls, '$.temperature') IS NOT NULL""")


def _m_0083_boost_into_pin(conn: sqlite3.Connection) -> None:
    """Turn each lens's boosted branches into pinned ones; Boost is gone.

    Boost was Pin one sort place lower: both kept a branch ahead of normal
    ones and out of auto-rotate and auto-mute, and neither added budget. A pin
    keeps that behaviour; only the order among the pinned branches changes. A
    muted branch stays muted, the same rule the controls normalisation applies.
    """
    if not table_exists(conn, "discovery_lenses"):
        return
    rows = conn.execute(
        """SELECT id, branch_controls FROM discovery_lenses
           WHERE json_valid(branch_controls)
             AND json_type(branch_controls, '$.boosted') IS NOT NULL"""
    ).fetchall()
    for lens_id, raw in rows:
        controls = json.loads(raw)
        boosted = controls.pop("boosted") or []
        muted = set(controls.get("muted") or [])
        pinned = list(controls.get("pinned") or [])
        controls["pinned"] = pinned + [
            branch_id for branch_id in dict.fromkeys(boosted)
            if branch_id not in muted and branch_id not in pinned
        ]
        conn.execute(
            "UPDATE discovery_lenses SET branch_controls = ? WHERE id = ?",
            (json.dumps(controls), lens_id),
        )


def _m_0084_drop_custom_directions(conn: sqlite3.Connection) -> None:
    """Delete each lens's stored ``branch_controls.custom_directions``; nothing makes one now.

    Adopted map regions came from the map, which left with D24, and the panel
    could only remove them. Their readers in
    vector and lexical retrieval went with them, so a stored value is dead.
    """
    if not table_exists(conn, "discovery_lenses"):
        return
    conn.execute("""UPDATE discovery_lenses
           SET branch_controls = json_remove(branch_controls, '$.custom_directions')
           WHERE json_valid(branch_controls)
             AND json_type(branch_controls, '$.custom_directions') IS NOT NULL""")


def _m_0085_drop_lens_preference_profile(conn: sqlite3.Connection) -> None:
    """Drop ``discovery_lenses.preference_profile``: no code reads or writes it (PL13).

    The preference profile lives in ``preference_profiles`` and the derived
    cache; this per-lens column was never filled.
    """
    if not table_exists(conn, "discovery_lenses"):
        return
    if "preference_profile" in _table_columns(conn, "discovery_lenses"):
        conn.execute("ALTER TABLE discovery_lenses DROP COLUMN preference_profile")


def _m_0086_drop_settings_made_constant(conn: sqlite3.Connection) -> None:
    """Delete eight stored Discovery settings; each is a constant in its owner now.

    Candidates per Discover-similar strategy,
    the recency window, the branch ceiling, the active branches per refresh,
    the monitor search temperature, the Semantic Scholar bulk switch, the
    citation graph interval and the similarity cache age. Their controls went,
    and a stored value no code reads is removed.
    """
    if not table_exists(conn, "discovery_settings"):
        return
    conn.execute(
        """DELETE FROM discovery_settings WHERE key IN (
               'limits.max_candidates_per_strategy',
               'limits.recency_window_years',
               'branches.max_clusters',
               'branches.max_active_for_retrieval',
               'monitor_defaults.search_temperature',
               'monitor_defaults.semantic_scholar_bulk',
               'schedule.graph_maintenance_interval_hours',
               'cache.similarity_ttl_hours'
           )"""
    )


def _m_0087_drop_core_source_switches(conn: sqlite3.Connection) -> None:
    """Delete the stored OpenAlex, Semantic Scholar and Crossref switches; they are always on.

    D27 amendment rule 3: the core sources have no on/off switch. External
    network access still stops every source.
    """
    if not table_exists(conn, "discovery_settings"):
        return
    conn.execute(
        """DELETE FROM discovery_settings WHERE key IN (
               'sources.openalex.enabled',
               'sources.semantic_scholar.enabled',
               'sources.crossref.enabled'
           )"""
    )


def _m_0088_drop_ai_python_env(conn: sqlite3.Connection) -> None:
    """Delete the stored ``ai.python_env_type`` and ``ai.python_env_path``.

    The AI imports come from the backend's own Python: the selector that put another interpreter's
    site-packages on ``sys.path`` is gone, and no code reads the two keys.
    """
    if not table_exists(conn, "discovery_settings"):
        return
    conn.execute(
        "DELETE FROM discovery_settings WHERE key IN ('ai.python_env_type', 'ai.python_env_path')"
    )


def _m_0089_drop_preprint_server_switches(conn: sqlite3.Connection) -> None:
    """Delete the stored arXiv and bioRxiv switches; "Include preprints" decides.

    One switch, ``monitor_defaults.include_preprints``, says whether the
    preprint servers are asked, by Feed monitors and Discovery alike; no code
    reads the two per-server keys.
    """
    if not table_exists(conn, "discovery_settings"):
        return
    conn.execute(
        "DELETE FROM discovery_settings "
        "WHERE key IN ('sources.arxiv.enabled', 'sources.biorxiv.enabled')"
    )


def _m_0090_auto_repair_master(conn: sqlite3.Connection) -> None:
    """Fold the per-task auto-repair switches into "Keep my data repaired".

    ``maintenance.auto_repair_enabled`` starts on when any task was on. A task
    whose stored ``maintenance.<key>.auto_enabled`` equals the master loses
    the row and follows the master; one that differs keeps it as its
    override, which beats the master.
    """
    if not table_exists(conn, "discovery_settings"):
        return
    rows = conn.execute(
        "SELECT key, value FROM discovery_settings "
        "WHERE key LIKE 'maintenance.%.auto_enabled'"
    ).fetchall()
    if not rows:
        return
    stored = {
        str(key): str(value or "").strip().lower() in {"1", "true", "yes", "on"}
        for key, value in rows
    }
    master = any(stored.values())
    conn.execute(
        """
        INSERT INTO discovery_settings (key, value, updated_at)
        VALUES ('maintenance.auto_repair_enabled', ?, datetime(?))
        ON CONFLICT(key) DO UPDATE SET
            value = excluded.value, updated_at = excluded.updated_at
        """,
        ("true" if master else "false", utcnow().isoformat()),
    )
    conn.executemany(
        "DELETE FROM discovery_settings WHERE key = ?",
        [(key,) for key, on in stored.items() if on == master],
    )


def _m_0091_drop_lane_deadline_setting(conn: sqlite3.Connection) -> None:
    """Delete the stored ``limits.lane_deadline_seconds``; the lane cap is a constant.

    ``discovery.LANE_DEADLINE_S`` (300 s) is the one value; no code reads the key.
    """
    if not table_exists(conn, "discovery_settings"):
        return
    conn.execute("DELETE FROM discovery_settings WHERE key = 'limits.lane_deadline_seconds'")


def _m_0092_drop_topic_author_weights(conn: sqlite3.Connection) -> None:
    """Delete the stored Topic and Author weights; the ranker has no such families.

    Both families sat at weight 0 by default and were removed from Discovery
    ranking (ranker v17), so a stored ``weights.topic_score`` or
    ``weights.author_affinity`` is a value no code reads.
    """
    if not table_exists(conn, "discovery_settings"):
        return
    conn.execute(
        "DELETE FROM discovery_settings "
        "WHERE key IN ('weights.topic_score', 'weights.author_affinity')"
    )


def _m_0093_drop_ranking_exploration_flag(conn: sqlite3.Connection) -> None:
    """Drop ``discovery_ranking_candidates.exploration``; no card is drawn at random.

    Every edge slot of a deck is ranked now (slate policy edge-share-fixed-v2),
    so the flag that marked a randomly drawn card would be 0 on every new row.
    An earlier draw stays readable from the row's ``inclusion_probability``
    (below 1 for a drawn card).
    """
    if "exploration" in _table_columns(conn, "discovery_ranking_candidates"):
        conn.execute("ALTER TABLE discovery_ranking_candidates DROP COLUMN exploration")


def _m_0094_drop_discovery_weight_state(conn: sqlite3.Connection) -> None:
    """Drop ``discovery_weight_state``; Discovery ranks with the configured weights only.

    The per-branch weight learner (ledger 132) is removed: in the simulator
    grid it never deployed a weight change, so every lens already ranked with
    the configured weights. Its table held the learner's own state and nothing
    else reads it. A database that never had it skips the step.
    """
    conn.execute("DROP TABLE IF EXISTS discovery_weight_state")


def _m_0095_drop_new_year_dates(conn: sqlite3.Connection) -> None:
    """Clear every stored ``YYYY-01-01`` publication day; the year stays in ``year``.

    Older writers rounded a year-only date up to 1 January, and a stored
    ``YYYY-01-01`` cannot tell that guess from a real 1 January. The current
    shape keeps a year-only date as ``year`` with no day, and the paper writer
    now keeps a stored day as a fact (`ingest._merge_updates`). So each of
    these days is cleared, its year kept when the row had none, and a source
    that states the day (1 January included) fills it in again.
    """
    conn.execute(
        "UPDATE papers SET year = COALESCE(year, CAST(substr(publication_date, 1, 4) AS INTEGER)), "
        "publication_date = NULL "
        "WHERE publication_date GLOB '[0-9][0-9][0-9][0-9]-01-01'"
    )


MIGRATIONS: list[tuple[int, str, Callable[[sqlite3.Connection], None]]] = [
    (1, "papers_columns", _m_0001_papers_columns),
    (2, "papers_status_relabels", _m_0002_papers_status_relabels),
    (3, "papers_identifier_heals", _m_0003_papers_identifier_heals),
    (4, "authors_columns", _m_0004_authors_columns),
    (5, "authors_openalex_id_normalization", _m_0005_authors_openalex_id_normalization),
    (6, "followed_authors_is_owner", _m_0006_followed_authors_is_owner),
    (7, "enrichment_status_columns", _m_0007_enrichment_status_columns),
    (8, "affiliation_evidence_columns", _m_0008_affiliation_evidence_columns),
    (9, "feed_items", _m_0009_feed_items),
    (10, "lenses_branch_controls", _m_0010_lenses_branch_controls),
    (11, "recommendations_columns", _m_0011_recommendations_columns),
    (12, "recommendations_hygiene", _m_0012_recommendations_hygiene),
    (13, "publication_topics_columns", _m_0013_publication_topics_columns),
    (14, "publication_embeddings_pk", _m_0014_publication_embeddings_pk),
    (15, "vector_blobs_float16", _m_0015_vector_blobs_float16),
    (16, "feedback_events_mode_heal", _m_0016_feedback_events_mode_heal),
    (17, "settings_legacy_cleanup", _m_0017_settings_legacy_cleanup),
    (18, "gap_feedback_suggestion_bucket", _m_0018_gap_feedback_suggestion_bucket),
    (19, "follow_state_heal", _m_0019_follow_state_heal),
    (20, "topic_aliases_legacy_shape", _m_0020_topic_aliases_legacy_shape),
    (21, "publication_clusters_scope", _m_0021_publication_clusters_scope),
    (22, "papers_component_columns", _m_0022_papers_component_columns),
    (23, "influential_citation_count_heal", _m_0023_influential_citation_count_heal),
    (24, "authors_orcid_swept_at", _m_0024_authors_orcid_swept_at),
    (25, "author_merge_candidates", _m_0025_author_merge_candidates),
    (26, "merge_candidate_source_and_rejections", _m_0026_merge_candidate_source_and_rejections),
    (27, "suggestion_not_duplicate", _m_0027_suggestion_not_duplicate),
    (28, "alerted_publications_channel", _m_0028_alerted_publications_channel),
    (29, "venue_monitor_source_id", _m_0029_venue_monitor_source_id),
    (30, "reorder_position", _m_0030_reorder_position),
    (31, "ai_provider_local_when_available", _m_0031_ai_provider_local_when_available),
    (32, "single_corpus_substrate", _m_0032_single_corpus_substrate),
    (33, "author_seed_status", _m_0033_author_seed_status),
    (34, "inbox_messages", _m_0034_inbox_messages),
    (35, "cluster_placement_provenance", _m_0035_cluster_placement_provenance),
    (36, "discovery_ranking_observations", _m_0036_discovery_ranking_observations),
    (37, "finalize_discovery_observation_schema", _m_0037_finalize_discovery_observation_schema),
    (38, "rename_paper_signal_feedback_weight", _m_0038_rename_paper_signal_feedback_weight),
    (39, "author_works_fetch_ledger", _m_0039_author_works_fetch_ledger),
    (40, "semantic_partition", _m_0040_semantic_partition),
    (41, "fitted_default_signal_weights", _m_0041_fitted_default_signal_weights),
    (42, "paper_group_pointer_guards", _m_0042_paper_group_pointer_guards),
    (43, "paper_pdfs", _m_0043_paper_pdfs),
    (44, "inbox_message_review", _m_0044_inbox_message_review),
    (45, "discovery_lane_deadline", _m_0045_discovery_lane_deadline),
    (46, "discovery_branch_identity", _m_0046_discovery_branch_identity),
    (47, "clear_legacy_dismiss_ratings", _m_0047_clear_legacy_dismiss_ratings),
    (48, "drop_lens_max_seeds", _m_0048_drop_lens_max_seeds),
    (49, "discovery_branch_structure", _m_0049_discovery_branch_structure),
    (50, "legacy_branch_controls", _m_0050_legacy_branch_controls),
    (51, "periodic_feed_refresh_window", _m_0051_periodic_feed_refresh_window),
    (52, "drop_noop_discovery_settings", _m_0052_drop_noop_discovery_settings),
    (53, "followed_authors_are_active", _m_0053_followed_authors_are_active),
    (54, "retire_hosted_embedding_provider", _m_0054_retire_hosted_embedding_provider),
    (55, "phantom_followed_authors", _m_0055_phantom_followed_authors),
    (56, "author_merges", _m_0056_author_merges),
    (57, "paper_same_work", _m_0057_paper_same_work),
    (58, "hold_reconcile_for_the_repair", _m_0058_hold_reconcile_for_the_repair),
    (59, "recency_default_005", _m_0059_recency_default_005),
    (60, "source_calls", _m_0060_source_calls),
    (61, "papers_title_key", _m_0061_papers_title_key),
    (62, "discovery_lane_deadline_180", _m_0062_discovery_lane_deadline_180),
    (63, "papers_ingest_tier", _m_0063_papers_ingest_tier),
    (64, "papers_external_ids", _m_0064_papers_external_ids),
    (65, "drop_osf_components", _m_0065_drop_osf_components),
    (66, "ai_provider_local_on_lite_with_onnx", _m_0066_ai_provider_local_on_lite_with_onnx),
    (67, "s2_no_match_asked_again_once", _m_0067_s2_no_match_asked_again_once),
    (68, "local_vector_encoder", _m_0068_local_vector_encoder),
    (69, "drop_compute_profile_setting", _m_0069_drop_compute_profile_setting),
    (70, "max_branches_within_cap", _m_0070_max_branches_within_cap),
    (71, "drop_dead_tables", _m_0071_drop_dead_tables),
    (72, "papers_edited_fields", _m_0072_papers_edited_fields),
    (73, "drop_settings_without_a_control", _m_0073_drop_settings_without_a_control),
    (74, "s2_requested_by_job_id", _m_0074_s2_requested_by_job_id),
    (75, "drop_s2_vector_request_batch_size", _m_0075_drop_s2_vector_request_batch_size),
    (76, "drop_health_snapshot_interval_setting", _m_0076_drop_health_snapshot_interval_setting),
    (77, "drop_monitor_search_knobs", _m_0077_drop_monitor_search_knobs),
    (78, "discovery_weight_state", _m_0078_discovery_weight_state),
    (79, "drop_branches_temperature", _m_0079_drop_branches_temperature),
    (80, "drop_branch_query_variants", _m_0080_drop_branch_query_variants),
    (81, "feed_items_seen", _m_0081_feed_items_seen),
    (82, "drop_lens_temperature", _m_0082_drop_lens_temperature),
    (83, "boost_into_pin", _m_0083_boost_into_pin),
    (84, "drop_custom_directions", _m_0084_drop_custom_directions),
    (85, "drop_lens_preference_profile", _m_0085_drop_lens_preference_profile),
    (86, "drop_settings_made_constant", _m_0086_drop_settings_made_constant),
    (87, "drop_core_source_switches", _m_0087_drop_core_source_switches),
    (88, "drop_ai_python_env", _m_0088_drop_ai_python_env),
    (89, "drop_preprint_server_switches", _m_0089_drop_preprint_server_switches),
    (90, "auto_repair_master", _m_0090_auto_repair_master),
    (91, "drop_lane_deadline_setting", _m_0091_drop_lane_deadline_setting),
    (92, "drop_topic_author_weights", _m_0092_drop_topic_author_weights),
    (93, "drop_ranking_exploration_flag", _m_0093_drop_ranking_exploration_flag),
    (94, "drop_discovery_weight_state", _m_0094_drop_discovery_weight_state),
    (95, "drop_new_year_dates", _m_0095_drop_new_year_dates),
]

#: The schema version a fully-migrated (or freshly-bootstrapped) DB carries.
SCHEMA_VERSION: int = MIGRATIONS[-1][0]


def _get_user_version(conn: sqlite3.Connection) -> int:
    return int(conn.execute("PRAGMA user_version").fetchone()[0])


class DatabaseNewerThanBuildError(RuntimeError):
    """The database was written by a newer ALMa. Startup stops here."""


def _refuse_if_newer(version: int, db_path: Path | str) -> None:
    """Stop before this build touches a schema it does not know."""
    if version <= SCHEMA_VERSION:
        return
    message = (
        f"ALMa did not start. The database at {db_path} uses schema {version}, but this "
        f"build only knows schema {SCHEMA_VERSION}, so a newer ALMa wrote it. Nothing was "
        "changed. Run the ALMa release that wrote it (or a newer one), or restore a backup "
        "taken with this release: docs/operations/backups.md."
    )
    logger.critical(message)
    raise DatabaseNewerThanBuildError(message)


def refuse_newer_database(db_path: Path) -> None:
    """Refuse a newer database through a read-only connection.

    Startup calls this before the settings migration, the first thing that
    would write. The read goes through SQLite and not the file header because
    a crash can leave the newest ``user_version`` only in the WAL.

    A file SQLite cannot read here is not this check's verdict: sidecar repair
    runs in ``init_db_schema``, which then opens it for real and repeats the
    check in ``apply_pending_migrations``.
    """
    if not db_path.exists():
        return
    try:
        conn = sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=ro", uri=True)
        try:
            version = _get_user_version(conn)
        finally:
            conn.close()
    except sqlite3.Error as exc:
        logger.info("Read-only schema check skipped for %s: %s", db_path, exc)
        return
    _refuse_if_newer(version, db_path)


#: ``PRAGMA application_id`` of a FRESH database while its bootstrap DDL runs
#: ("ALMB"). Set before the first table is created, cleared by the stamp. A file
#: that still carries it was cut short mid-bootstrap: it is a half-built
#: current-shape database, never an old one (118 defect 28).
_BOOTSTRAP_IN_PROGRESS_ID = 0x414C4D42


def _bootstrap_in_progress(conn: sqlite3.Connection) -> bool:
    return int(conn.execute("PRAGMA application_id").fetchone()[0]) == _BOOTSTRAP_IN_PROGRESS_ID


def stamp_schema_version(conn: sqlite3.Connection) -> None:
    """Pin ``user_version`` to ``SCHEMA_VERSION`` without running anything.

    Called at the end of ``init_db_schema`` so a FRESH database (whose
    bootstrap DDL just created the current shape) never replays the
    legacy migrations. No-op on an already-stamped DB. Also clears the
    bootstrap mark: the file is complete from here on.
    """
    if _get_user_version(conn) < SCHEMA_VERSION:
        conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
    if _bootstrap_in_progress(conn):
        conn.execute("PRAGMA application_id = 0")


def apply_pending_migrations(conn: sqlite3.Connection) -> None:
    """Run every migration above the DB's current ``user_version``.

    Call once at startup, before the bootstrap DDL asserts indexes.
    Fresh databases (no ``papers`` table) are skipped entirely — the
    bootstrap DDL creates the current shape and ``stamp_schema_version``
    pins the version afterwards. A fresh database is marked first
    (``_BOOTSTRAP_IN_PROGRESS_ID``): if the bootstrap is cut short, the next
    start finds the mark, skips the migrations again and lets the bootstrap
    DDL (idempotent) finish the file. Without the mark a half-built file,
    which has a ``papers`` table and no stamp, was read as an old database
    and every legacy migration replayed on it (118 defect 28).

    Each migration commits individually and advances ``user_version``;
    a failure raises (startup aborts loudly) and leaves the version at
    the last completed migration. A database newer than this build raises
    :class:`DatabaseNewerThanBuildError` before anything runs.
    """
    version = _get_user_version(conn)
    _refuse_if_newer(version, conn.execute("PRAGMA database_list").fetchone()[2])
    if version == SCHEMA_VERSION:
        return
    if _bootstrap_in_progress(conn):
        # A first start cut short: still a fresh database. Bootstrap DDL finishes it.
        logger.warning("Database bootstrap was interrupted earlier; completing it now")
        return
    if not table_exists(conn, "papers"):
        # Fresh database: nothing to migrate FROM. Bootstrap DDL owns it.
        # Marked before the first table exists, so a cut-short bootstrap is
        # recognised on the next start. No transaction is open here (nothing
        # has been written yet), so the pragma is stored at once and outlives
        # a crash or the caller's rollback (pinned by
        # `test_migration_interrupted_bootstrap`).
        conn.execute(f"PRAGMA application_id = {_BOOTSTRAP_IN_PROGRESS_ID}")
        return
    for mig_version, name, fn in MIGRATIONS:
        if mig_version <= version:
            continue
        logger.info("Applying schema migration %04d_%s", mig_version, name)
        try:
            fn(conn)
            conn.execute(f"PRAGMA user_version = {mig_version}")
            conn.commit()
        except Exception:
            conn.rollback()
            logger.error(
                "Schema migration %04d_%s FAILED; user_version stays at %d",
                mig_version,
                name,
                version,
            )
            raise
        version = mig_version
