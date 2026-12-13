"""Canonical topic identity and synonym deduplication.

Normalizes raw topic strings from OpenAlex into canonical forms, groups
synonyms together.  The deterministic pass (``plan_canonical_topics`` then
``apply_canonical_topics``) handles:

- Unicode NFKD normalisation + lowercase + punctuation stripping
- Acronym expansion via a built-in dictionary
- Exact-match grouping of normalized forms
"""

from __future__ import annotations

import hashlib
import logging
import re
import sqlite3
import unicodedata
from collections import defaultdict

from alma.core.sql_helpers import is_missing_table
from alma.core.time import utcnow

logger = logging.getLogger(__name__)

# ============================================================================
# Built-in acronym map (bidirectional)
# ============================================================================

_ACRONYM_MAP: dict[str, str] = {
    "nlp": "natural language processing",
    "ml": "machine learning",
    "dl": "deep learning",
    "cv": "computer vision",
    "rl": "reinforcement learning",
    "ai": "artificial intelligence",
    "nn": "neural network",
    "nns": "neural networks",
    "cnn": "convolutional neural network",
    "cnns": "convolutional neural networks",
    "rnn": "recurrent neural network",
    "rnns": "recurrent neural networks",
    "lstm": "long short term memory",
    "gan": "generative adversarial network",
    "gans": "generative adversarial networks",
    "llm": "large language model",
    "llms": "large language models",
    "iot": "internet of things",
    "hci": "human computer interaction",
    "ir": "information retrieval",
    "fmri": "functional magnetic resonance imaging",
    "eeg": "electroencephalography",
    "mri": "magnetic resonance imaging",
    "gwas": "genome wide association study",
    "pca": "principal component analysis",
    "svm": "support vector machine",
    "svms": "support vector machines",
    "gnn": "graph neural network",
    "gnns": "graph neural networks",
    "vae": "variational autoencoder",
    "vaes": "variational autoencoders",
    "nlg": "natural language generation",
    "nlu": "natural language understanding",
    "ner": "named entity recognition",
    "ocr": "optical character recognition",
    "bert": "bidirectional encoder representations from transformers",
    "gpt": "generative pre trained transformer",
}

# Build reverse map: full phrase -> acronym (for normalization)
_REVERSE_ACRONYM_MAP: dict[str, str] = {v: k for k, v in _ACRONYM_MAP.items()}


# ============================================================================
# Deterministic normalization
# ============================================================================


def normalize_topic(term: str) -> str:
    """Normalize a raw topic string to a canonical form.

    Steps:
    1. Unicode NFKD decomposition + strip combining characters
    2. Lowercase
    3. Strip punctuation (keep alphanumeric, spaces, hyphens)
    4. Collapse whitespace
    5. Normalize common separators (hyphens, underscores → spaces)
    6. Expand known acronyms to full form for grouping

    Args:
        term: Raw topic string from OpenAlex or user input.

    Returns:
        Normalized string suitable for exact-match grouping.
    """
    if not term:
        return ""

    # 1. Unicode NFKD + strip combining marks
    s = unicodedata.normalize("NFKD", term)
    s = "".join(c for c in s if not unicodedata.combining(c))

    # 2. Lowercase
    s = s.lower()

    # 3. Strip punctuation except hyphens and apostrophes (keep word structure)
    s = re.sub(r"[^\w\s\-]", " ", s)

    # 4. Normalize separators: hyphens and underscores to spaces
    s = s.replace("-", " ").replace("_", " ")

    # 5. Collapse whitespace
    s = " ".join(s.split()).strip()

    if not s:
        return ""

    # 6. Expand known acronyms if the entire string is an acronym
    if s in _ACRONYM_MAP:
        s = _ACRONYM_MAP[s]

    return s


def _topic_id_from_normalized(normalized: str) -> str:
    """Generate a stable topic_id from a normalized name."""
    h = hashlib.sha1(normalized.encode("utf-8")).hexdigest()[:16]
    return f"topic_{h}"


# ============================================================================
# Build canonical topics from existing data
# ============================================================================


def plan_canonical_topics(conn: sqlite3.Connection) -> dict[str, list[tuple]]:
    """Read what the deterministic dedup pass would change. Writes nothing.

    1. Reads every distinct ``term`` of ``publication_topics`` with the topic
       its rows link to now.
    2. Normalizes each term and groups terms by normalized form; the most
       common raw form is the canonical name.
    3. Compares each group with the stored ``topics`` and ``topic_aliases``
       rows and with the stored links, and keeps only what differs.

    The pass gathers here, outside any write unit, so a run with nothing to
    do never takes the writer; :func:`apply_canonical_topics` writes the plan.

    Returns
    -------
    dict
        ``topics``: ``(topic_id, canonical_name, normalized_name, is_new)``;
        ``aliases``: ``(topic_id, raw_term, normalized_term, is_new)``;
        ``links``: ``(topic_id, raw_term)`` for terms with a row not linked
        to its canonical topic. Empty lists when nothing would change.
    """
    from alma.core.sql_helpers import table_exists

    plan: dict[str, list[tuple]] = {"topics": [], "aliases": [], "links": []}
    # No topic table means nothing to normalize; any other read failure (a
    # locked database included) raises, so the run fails instead of reporting
    # "nothing to do".
    if not table_exists(conn, "publication_topics"):
        return plan
    rows = conn.execute(
        "SELECT term, topic_id, COUNT(*) AS cnt FROM publication_topics GROUP BY term, topic_id"
    ).fetchall()

    # Normalize and group: normalized_form -> {raw_term: count}, and the
    # topics each raw term's rows link to now (None = not linked).
    groups: dict[str, dict[str, int]] = defaultdict(dict)
    linked_to: dict[str, set] = defaultdict(set)
    for row in rows:
        raw = (row["term"] or "").strip()
        if not raw:
            continue
        normalized = normalize_topic(raw)
        if not normalized:
            continue
        groups[normalized][raw] = groups[normalized].get(raw, 0) + row["cnt"]
        linked_to[raw].add(row["topic_id"])

    stored_topics = {
        r["topic_id"]: (r["canonical_name"], r["normalized_name"])
        for r in conn.execute("SELECT topic_id, canonical_name, normalized_name FROM topics")
    }
    stored_aliases = {
        r["normalized_term"]: (r["topic_id"], r["raw_term"])
        for r in conn.execute("SELECT topic_id, raw_term, normalized_term FROM topic_aliases")
    }

    for normalized, raw_counts in groups.items():
        # Pick the most common raw form as canonical name
        canonical_name = max(raw_counts, key=lambda k: raw_counts[k])
        topic_id = _topic_id_from_normalized(normalized)
        stored = stored_topics.get(topic_id)
        if stored != (canonical_name, normalized):
            plan["topics"].append((topic_id, canonical_name, normalized, stored is None))

        # Every raw form of a group normalizes to the same alias key, so one
        # alias row per group holds; the last raw form in term order names it.
        alias_raw = list(raw_counts)[-1]
        stored_alias = stored_aliases.get(normalized)
        if stored_alias != (topic_id, alias_raw):
            plan["aliases"].append((topic_id, alias_raw, normalized, stored_alias is None))

        # Link the rows of each raw form that do not point at the topic yet.
        for raw_term in raw_counts:
            if linked_to[raw_term] != {topic_id}:
                plan["links"].append((topic_id, raw_term))
    return plan


def apply_canonical_topics(conn: sqlite3.Connection, plan: dict[str, list[tuple]]) -> dict:
    """Write a plan from :func:`plan_canonical_topics`: only the rows it names.

    The rows are written in short writer sections cut by time
    (`db_write.write_in_timed_sections`): topics first, then the aliases that
    point at them, then the links. An empty plan opens no section. Call it
    outside any write unit; the ``topics`` and ``topic_aliases`` tables come
    from the database bootstrap (the plan already read them).

    Returns
    -------
    dict
        Rows created, updated and linked; a created count is a row that did
        not exist before, never an upsert of an unchanged row.
        ``aliases_skipped`` counts the alias rows the database refused.
    """
    from alma.core.db_write import write_in_timed_sections

    now = utcnow().isoformat()
    counts = {"aliases_created": 0, "aliases_updated": 0, "aliases_skipped": 0, "links_updated": 0}

    def _write_topic(row: tuple) -> None:
        topic_id, canonical_name, normalized, _is_new = row
        conn.execute(
            """INSERT INTO topics (topic_id, canonical_name, normalized_name, source, created_at)
               VALUES (?, ?, ?, 'auto', ?)
               ON CONFLICT(topic_id) DO UPDATE SET
                   canonical_name = excluded.canonical_name,
                   normalized_name = excluded.normalized_name""",
            (topic_id, canonical_name, normalized, now),
        )

    def _write_alias(row: tuple) -> None:
        topic_id, raw_term, normalized, is_new = row
        try:
            conn.execute(
                """INSERT INTO topic_aliases
                   (topic_id, raw_term, normalized_term, source, confidence, created_at)
                   VALUES (?, ?, ?, 'auto', 1.0, ?)
                   ON CONFLICT(normalized_term) DO UPDATE SET
                       topic_id = excluded.topic_id,
                       raw_term = excluded.raw_term""",
                (topic_id, raw_term, normalized, now),
            )
        except sqlite3.IntegrityError as exc:
            # The rest of the plan still applies; the refused row is counted
            # in the result and named in the log.
            logger.warning("topic normalize: alias %r refused: %s", raw_term, exc)
            counts["aliases_skipped"] += 1
            return
        counts["aliases_created" if is_new else "aliases_updated"] += 1

    def _write_link(row: tuple) -> None:
        topic_id, raw_term = row
        updated = conn.execute(
            """UPDATE publication_topics SET topic_id = ?
               WHERE term = ? AND (topic_id IS NULL OR topic_id != ?)""",
            (topic_id, raw_term, topic_id),
        ).rowcount
        counts["links_updated"] += updated or 0

    write_in_timed_sections(conn, plan["topics"], _write_topic, label="topic normalize: topics")
    write_in_timed_sections(conn, plan["aliases"], _write_alias, label="topic normalize: aliases")
    write_in_timed_sections(conn, plan["links"], _write_link, label="topic normalize: links")

    topics_created = sum(1 for row in plan["topics"] if row[3])
    return {
        "topics_created": topics_created,
        "topics_updated": len(plan["topics"]) - topics_created,
        **counts,
    }


# Legacy two-column topic_aliases rebuild: moved to
# `core.migrations._m_0020_topic_aliases_legacy_shape`.


# ============================================================================
# Fuzzy similarity candidates
# ============================================================================


# ============================================================================
# AI-assisted dedup
# ============================================================================


# ============================================================================
# Merge operations
# ============================================================================


def ensure_topic(
    conn: sqlite3.Connection, topic_id: str, canonical: str, normalized: str, now: str
) -> None:
    """Create a manual topic row unless one with this id exists. The caller owns the unit.

    Parameters
    ----------
    conn : sqlite3.Connection
        Open connection, inside the caller's write.
    topic_id, canonical, normalized : str
        The topic's id, display name and normalised name.
    now : str
        ISO timestamp stamped as ``created_at``.
    """
    conn.execute(
        """INSERT OR IGNORE INTO topics (topic_id, canonical_name, normalized_name, source, created_at)
           VALUES (?, ?, ?, 'manual', ?)""",
        (topic_id, canonical, normalized, now),
    )


def add_topic_alias(
    conn: sqlite3.Connection, topic_id: str, raw_term: str, normalized: str, now: str
) -> None:
    """Record a manual alias of a topic unless the term is already an alias. The caller owns the unit.

    Parameters
    ----------
    conn : sqlite3.Connection
        Open connection, inside the caller's write.
    topic_id : str
        The topic the alias names.
    raw_term, normalized : str
        The alias as typed and normalised.
    now : str
        ISO timestamp stamped as ``created_at``.
    """
    conn.execute(
        """INSERT OR IGNORE INTO topic_aliases (topic_id, raw_term, normalized_term, source, confidence, created_at)
           VALUES (?, ?, ?, 'manual', 1.0, ?)""",
        (topic_id, raw_term, normalized, now),
    )


def link_unclaimed_terms(conn: sqlite3.Connection, topic_id: str, normalized: str) -> None:
    """Point the paper terms no topic claims yet, spelled ``normalized``, at a topic.

    Parameters
    ----------
    conn : sqlite3.Connection
        Open connection, inside the caller's write.
    topic_id : str
        The topic that claims the terms.
    normalized : str
        The normalised term, compared with each stored term lower-cased and trimmed.
    """
    conn.execute(
        "UPDATE publication_topics SET topic_id = ? WHERE topic_id IS NULL AND LOWER(TRIM(term)) = ?",
        (topic_id, normalized),
    )



def merge_topics(
    conn: sqlite3.Connection,
    keep_topic_id: str,
    merge_topic_id: str,
) -> dict:
    """Merge one canonical topic into another.

    Moves all aliases and publication_topics references from
    ``merge_topic_id`` to ``keep_topic_id``, then deletes the merged topic.

    Caller owns the transaction: this does NOT commit. Foreground routes
    wrap it in ``run_write_unit`` (SQLite write discipline).

    Args:
        conn: Active SQLite connection.
        keep_topic_id: The topic to keep.
        merge_topic_id: The topic to merge into keep_topic_id.

    Returns:
        Summary dict.
    """
    _ensure_topic_tables(conn)

    # Verify both exist
    keep = conn.execute(
        "SELECT * FROM topics WHERE topic_id = ?", (keep_topic_id,)
    ).fetchone()
    merge = conn.execute(
        "SELECT * FROM topics WHERE topic_id = ?", (merge_topic_id,)
    ).fetchone()

    if not keep:
        return {"error": f"Topic {keep_topic_id} not found"}
    if not merge:
        return {"error": f"Topic {merge_topic_id} not found"}

    # Move aliases
    aliases_moved = conn.execute(
        "UPDATE topic_aliases SET topic_id = ? WHERE topic_id = ?",
        (keep_topic_id, merge_topic_id),
    ).rowcount or 0

    # Add the merged topic's canonical name as an alias
    merge_normalized = normalize_topic(merge["canonical_name"])
    try:
        conn.execute(
            """INSERT OR IGNORE INTO topic_aliases
               (topic_id, raw_term, normalized_term, source, confidence, created_at)
               VALUES (?, ?, ?, 'manual', 1.0, ?)""",
            (keep_topic_id, merge["canonical_name"], merge_normalized,
             utcnow().isoformat()),
        )
    except sqlite3.IntegrityError:
        pass

    # Move publication_topics references
    links_moved = conn.execute(
        "UPDATE publication_topics SET topic_id = ? WHERE topic_id = ?",
        (keep_topic_id, merge_topic_id),
    ).rowcount or 0

    # Delete the merged topic
    conn.execute("DELETE FROM topics WHERE topic_id = ?", (merge_topic_id,))

    # Caller owns the transaction (foreground routes wrap this in
    # `run_write_unit`; see SQLite write discipline). No commit here.
    return {
        "kept": keep_topic_id,
        "merged": merge_topic_id,
        "aliases_moved": aliases_moved,
        "links_moved": links_moved,
    }


# ============================================================================
# Lookup helper for enrichment pipeline
# ============================================================================


def resolve_topic_id(conn: sqlite3.Connection, raw_term: str) -> str | None:
    """Look up the canonical topic_id for a raw term.

    Checks the topic_aliases table for a matching normalized term.

    Args:
        conn: Active SQLite connection.
        raw_term: Raw topic string.

    Returns:
        The topic_id if found, None otherwise.
    """
    normalized = normalize_topic(raw_term)
    if not normalized:
        return None

    try:
        row = conn.execute(
            "SELECT topic_id FROM topic_aliases WHERE normalized_term = ?",
            (normalized,),
        ).fetchone()
        if row:
            return row["topic_id"]
    except sqlite3.OperationalError as exc:
        if not is_missing_table(exc):
            raise

    return None


# ============================================================================
# Schema helpers
# ============================================================================


def _ensure_topic_tables(conn: sqlite3.Connection) -> None:
    """Ensure the topics and topic_aliases tables exist with the new schema."""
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
    # `publication_topics.topic_id` (+ its index) is guaranteed by the
    # startup schema (bootstrap DDL + core.migrations).
