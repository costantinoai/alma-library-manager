"""The substring index of papers' titles and authors (SQLite FTS5, trigram).

Discovery's lexical lane used to read every unjudged paper's text and score it
in Python on each refresh. On a Raspberry Pi with 65k papers that took 97 s
against a 60 s lane limit (Pi run 2 of v0.25.2, ledger 113). With this index the
lane finds, per topic, the papers whose title or authors contain a topic word
and scores those with its own rule, and gets EXACTLY the scan's answer
(`retrieval/lexical.py` says why that holds and when it scans instead).

Why titles and authors, and why trigrams (Codex review of ledger 113):

- The lane's score is substring-based: a topic phrase inside a longer title word
  counts ("cortex" in "neocortex"), and its words are `normalize_text` runs of
  ASCII letters and digits ("βcatenin" holds the word "catenin"). A word index
  (unicode61) cannot find either; a trigram index finds every title or author
  string that contains a word as a substring, case-insensitively, which is a
  superset of every paper whose title or authors can score.
- A paper with no topic word in its title or authors scores at most 0.5, so the
  title and author columns decide every score above 0.5. Indexing abstracts too
  would grow a 69k-paper database by 329 MB (45 %); titles and authors cost
  45 MB (6 %). Measured on the Pi-scale copy, `tasks/113/evidence/`.

Shape:

- ``paper_title_index`` is a CONTENTLESS FTS5 table (``content=''``,
  ``contentless_delete=1``): the index only, not a second copy of the text.
- Its rowid is ``paper_title_index_map.doc``, an ``INTEGER PRIMARY KEY`` mapped
  to ``papers.id``. Not ``papers.rowid``: ``papers`` has a TEXT key, so a VACUUM
  (Library → compact database) may renumber its rowids.
- Pure-SQL triggers keep it in step with every write to ``papers``, from any
  writer. A contentless table accepts a duplicate rowid, so every trigger
  deletes before it inserts.
- Existing databases are filled once by :func:`build_missing`, chunked in short
  gated writes (a background operation in Activity, scheduled at start by
  :func:`schedule_build_if_needed`). Until every paper is mapped the lane scans.

Needs SQLite 3.45 or later (trigram ``remove_diacritics``); every ALMa image
ships 3.46. On an older engine the index is not created and the lane scans.
"""

from __future__ import annotations

import logging
import re
import sqlite3
from collections.abc import Callable

from alma.core.sql_helpers import is_missing_table

logger = logging.getLogger(__name__)

# `materialize`: a local, serial, DB-writer job (core/job_policy.py), not
# Discovery's user-product namespace with its network budget.
TEXT_INDEX_OPERATION_KEY = "materialize.text_index.build"

#: Shortest word the trigram index can look up; a shorter topic word scans.
MIN_TOKEN_CHARS = 3

_MIN_SQLITE = (3, 45, 0)

TEXT_INDEX_DDL: tuple[str, ...] = (
    """CREATE TABLE IF NOT EXISTS paper_title_index_map (
        doc INTEGER PRIMARY KEY,
        paper_id TEXT NOT NULL UNIQUE
    )""",
    """CREATE VIRTUAL TABLE IF NOT EXISTS paper_title_index USING fts5(
        title, authors,
        content='', contentless_delete=1,
        tokenize='trigram case_sensitive 0 remove_diacritics 1'
    )""",
    """CREATE TRIGGER IF NOT EXISTS papers_title_index_insert
        AFTER INSERT ON papers
        BEGIN
            INSERT OR IGNORE INTO paper_title_index_map (paper_id) VALUES (NEW.id);
            DELETE FROM paper_title_index
             WHERE rowid = (SELECT doc FROM paper_title_index_map WHERE paper_id = NEW.id);
            INSERT INTO paper_title_index (rowid, title, authors)
            SELECT doc, NEW.title, NEW.authors
              FROM paper_title_index_map WHERE paper_id = NEW.id;
        END""",
    """CREATE TRIGGER IF NOT EXISTS papers_title_index_update
        AFTER UPDATE OF id, title, authors ON papers
        WHEN NEW.id IS NOT OLD.id
          OR NEW.title IS NOT OLD.title
          OR NEW.authors IS NOT OLD.authors
        BEGIN
            DELETE FROM paper_title_index
             WHERE rowid = (SELECT doc FROM paper_title_index_map WHERE paper_id = OLD.id);
            UPDATE paper_title_index_map SET paper_id = NEW.id WHERE paper_id = OLD.id;
            INSERT OR IGNORE INTO paper_title_index_map (paper_id) VALUES (NEW.id);
            INSERT INTO paper_title_index (rowid, title, authors)
            SELECT doc, NEW.title, NEW.authors
              FROM paper_title_index_map WHERE paper_id = NEW.id;
        END""",
    """CREATE TRIGGER IF NOT EXISTS papers_title_index_delete
        AFTER DELETE ON papers
        BEGIN
            DELETE FROM paper_title_index
             WHERE rowid = (SELECT doc FROM paper_title_index_map WHERE paper_id = OLD.id);
            DELETE FROM paper_title_index_map WHERE paper_id = OLD.id;
        END""",
)


def supported() -> bool:
    """True when this SQLite can build the index (trigram with remove_diacritics)."""
    return sqlite3.sqlite_version_info >= _MIN_SQLITE


def install(conn: sqlite3.Connection) -> None:
    """Create the index, its map and the triggers. Idempotent; schema bootstrap only."""
    if not supported():
        logger.warning(
            "SQLite %s is older than %s: no title index; Discovery's lexical lane scans",
            sqlite3.sqlite_version,
            ".".join(map(str, _MIN_SQLITE)),
        )
        return
    for statement in TEXT_INDEX_DDL:
        conn.execute(statement)


def unindexed_count(conn: sqlite3.Connection) -> int:
    """Papers without an index entry yet (0 once the one-time build is done)."""
    row = conn.execute(
        "SELECT COUNT(*) FROM papers p "
        "WHERE NOT EXISTS (SELECT 1 FROM paper_title_index_map m WHERE m.paper_id = p.id)"
    ).fetchone()
    return int(row[0] or 0)


def is_ready(conn: sqlite3.Connection) -> bool:
    """True when every paper is in the index, so the index can stand in for a scan."""
    try:
        return unindexed_count(conn) == 0
    except sqlite3.OperationalError as exc:  # no index: an old SQLite, or before the bootstrap
        if not is_missing_table(exc):
            raise
        return False


def build_missing(
    conn: sqlite3.Connection,
    *,
    chunk: int = 500,
    on_chunk: Callable[[int, int], None] | None = None,
    should_stop: Callable[[], bool] | None = None,
) -> int:
    """Index every paper not yet mapped, ``chunk`` papers per short gated write.

    500 papers hold the writer about 0.15 s in a 2-CPU container (69k papers
    took 20 s in 2,000-paper chunks): short enough for a Pi's other writers.

    Resumable and idempotent: each chunk maps papers that have no map row yet and
    indexes exactly those docs, so a crash or restart continues where it stopped
    and nothing is indexed twice. Concurrent writers are safe: the triggers cover
    every paper written meanwhile, and a chunk's transaction sees them mapped.
    Returns the number of papers indexed by this call.
    """
    from alma.core.db_write import write_section

    total = unindexed_count(conn)
    done = 0
    while True:
        if should_stop is not None and should_stop():
            break
        with write_section(conn, label="title index build"):
            docs = [
                int(row[0])
                for row in conn.execute(
                    """
                    INSERT INTO paper_title_index_map (paper_id)
                    SELECT p.id FROM papers p
                    WHERE NOT EXISTS (SELECT 1 FROM paper_title_index_map m WHERE m.paper_id = p.id)
                    ORDER BY p.rowid
                    LIMIT ?
                    RETURNING doc
                    """,
                    (max(1, int(chunk)),),
                ).fetchall()
            ]
            if docs:
                marks = ",".join("?" * len(docs))
                conn.execute(
                    f"""
                    INSERT INTO paper_title_index (rowid, title, authors)
                    SELECT m.doc, p.title, p.authors
                      FROM paper_title_index_map m JOIN papers p ON p.id = m.paper_id
                     WHERE m.doc IN ({marks})
                    """,
                    docs,
                )
        if not docs:
            break
        done += len(docs)
        if on_chunk is not None:
            on_chunk(done, total)
    return done


_TOKEN = re.compile(r"^[a-z0-9]+$")


def title_author_matches(conn: sqlite3.Connection, tokens: list[str]) -> list[str] | None:
    """Ids of the papers whose title or authors contain ANY of ``tokens`` as a substring.

    Case-insensitive. ``None`` when a token cannot be looked up (shorter than
    :data:`MIN_TOKEN_CHARS`, or not a `normalize_text` word): the caller scans.
    Tokens are quoted, so none can be read as FTS5 syntax.
    """
    clean = sorted({t for t in tokens if t})
    if not clean or any(len(t) < MIN_TOKEN_CHARS or not _TOKEN.match(t) for t in clean):
        return None
    rows = conn.execute(
        """
        SELECT m.paper_id
          FROM paper_title_index f
          JOIN paper_title_index_map m ON m.doc = f.rowid
         WHERE paper_title_index MATCH ?
        """,
        (" OR ".join(f'"{t}"' for t in clean),),
    ).fetchall()
    return [str(row[0]) for row in rows]


def run_build(job_id: str) -> dict:
    """Background operation: fill the index for an existing database, logged in Activity."""
    from alma.api.deps import open_db_connection
    from alma.api.scheduler import add_job_log, is_cancellation_requested, set_job_status
    from alma.core.time import utcnow

    conn = open_db_connection()
    try:
        total = unindexed_count(conn)
        set_job_status(
            job_id,
            status="running",
            operation_key=TEXT_INDEX_OPERATION_KEY,
            started_at=utcnow().isoformat(),
            message=f"Building the title index for {total} papers (one time)",
            total=total,
            processed=0,
        )

        def progress(done: int, of: int) -> None:
            set_job_status(job_id, status="running", processed=done, total=of)
            add_job_log(job_id, f"Indexed {done} of {of} papers", step="text_index.chunk")

        done = build_missing(
            conn, on_chunk=progress, should_stop=lambda: is_cancellation_requested(job_id)
        )
        left = unindexed_count(conn)
        result = {"indexed": done, "left": left}
        set_job_status(
            job_id,
            status="completed" if left == 0 else "failed",
            finished_at=utcnow().isoformat(),
            processed=done,
            total=total,
            message=(
                f"Title index built: {done} papers"
                if left == 0
                else f"Title index stopped with {left} papers left; it resumes at the next start"
            ),
            result=result,
        )
        return result
    finally:
        conn.close()


def schedule_build_if_needed() -> bool:
    """Queue :func:`run_build` once at start when papers are missing from the index."""
    import uuid

    from alma.api.deps import open_db_connection
    from alma.api.scheduler import schedule_immediate, set_job_status

    if not supported():
        return False
    conn = open_db_connection()
    try:
        missing = unindexed_count(conn)
    finally:
        conn.close()
    if missing == 0:
        return False
    # One Activity row per build: a finished row cannot go back to running.
    job_id = f"text_index_build_{uuid.uuid4().hex[:10]}"
    set_job_status(
        job_id,
        status="queued",
        operation_key=TEXT_INDEX_OPERATION_KEY,
        trigger_source="system",
        message=f"Title index: {missing} papers to index (one time)",
    )
    return schedule_immediate(job_id, run_build, job_id)
