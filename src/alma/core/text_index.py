"""The full-text index of papers' title, authors and abstract (SQLite FTS5).

Discovery's lexical lane used to read every unjudged paper's text and score it
in Python on each refresh. On a Raspberry Pi with 65k papers that took 97 s
against a 60 s lane limit (Pi run 2 of v0.25.2, ledger 113). With this index
the lane asks SQLite for the best candidates per topic (bm25) and scores only
those with its own rule.

Shape, and why:

- ``paper_text_fts`` is a CONTENTLESS FTS5 table (``content=''``,
  ``contentless_delete=1``): it stores the index, not a second copy of the text.
- Its rowid is ``paper_text_fts_map.doc``, an ``INTEGER PRIMARY KEY`` mapped to
  ``papers.id``. Not ``papers.rowid``: ``papers`` has a TEXT key, so a VACUUM
  (Library → compact database) may renumber its rowids, and an index keyed on
  them would silently point at other papers.
- Pure-SQL triggers keep it in step with every write to ``papers``, from any
  writer, with nothing for the writer to do. A contentless table accepts a
  duplicate rowid without error, so every trigger deletes before it inserts.
- Existing databases are filled once by :func:`build_missing`, chunked in short
  gated writes (a background operation in Activity, scheduled at start by
  :func:`schedule_build_if_needed`). Until every paper is mapped the lexical
  lane scans as before and says so.

Tokens: ``unicode61 remove_diacritics 2`` (``naïve`` → ``naive``). The lane's
own tokens come from ``normalize_text`` (ASCII letters and digits); the index
only proposes candidates and the lane's exact score decides, so a token the two
split differently can only cost a candidate, never change a score.
"""

from __future__ import annotations

import logging
import re
import sqlite3
from collections.abc import Callable

logger = logging.getLogger(__name__)

# `materialize`: a local, serial, DB-writer job (core/job_policy.py), not
# Discovery's user-product namespace with its network budget.
TEXT_INDEX_OPERATION_KEY = "materialize.text_index.build"

# bm25 column weights: title and authors count as in the lane's own score
# (full weight), the abstract half.
_BM25 = "bm25(paper_text_fts, 1.0, 1.0, 0.5)"

TEXT_INDEX_DDL: tuple[str, ...] = (
    """CREATE TABLE IF NOT EXISTS paper_text_fts_map (
        doc INTEGER PRIMARY KEY,
        paper_id TEXT NOT NULL UNIQUE
    )""",
    """CREATE VIRTUAL TABLE IF NOT EXISTS paper_text_fts USING fts5(
        title, authors, abstract,
        content='', contentless_delete=1,
        tokenize='unicode61 remove_diacritics 2'
    )""",
    """CREATE TRIGGER IF NOT EXISTS papers_text_fts_insert
        AFTER INSERT ON papers
        BEGIN
            INSERT OR IGNORE INTO paper_text_fts_map (paper_id) VALUES (NEW.id);
            DELETE FROM paper_text_fts
             WHERE rowid = (SELECT doc FROM paper_text_fts_map WHERE paper_id = NEW.id);
            INSERT INTO paper_text_fts (rowid, title, authors, abstract)
            SELECT doc, NEW.title, NEW.authors, NEW.abstract
              FROM paper_text_fts_map WHERE paper_id = NEW.id;
        END""",
    """CREATE TRIGGER IF NOT EXISTS papers_text_fts_update
        AFTER UPDATE OF id, title, authors, abstract ON papers
        WHEN NEW.id IS NOT OLD.id
          OR NEW.title IS NOT OLD.title
          OR NEW.authors IS NOT OLD.authors
          OR NEW.abstract IS NOT OLD.abstract
        BEGIN
            DELETE FROM paper_text_fts
             WHERE rowid = (SELECT doc FROM paper_text_fts_map WHERE paper_id = OLD.id);
            UPDATE paper_text_fts_map SET paper_id = NEW.id WHERE paper_id = OLD.id;
            INSERT OR IGNORE INTO paper_text_fts_map (paper_id) VALUES (NEW.id);
            INSERT INTO paper_text_fts (rowid, title, authors, abstract)
            SELECT doc, NEW.title, NEW.authors, NEW.abstract
              FROM paper_text_fts_map WHERE paper_id = NEW.id;
        END""",
    """CREATE TRIGGER IF NOT EXISTS papers_text_fts_delete
        AFTER DELETE ON papers
        BEGIN
            DELETE FROM paper_text_fts
             WHERE rowid = (SELECT doc FROM paper_text_fts_map WHERE paper_id = OLD.id);
            DELETE FROM paper_text_fts_map WHERE paper_id = OLD.id;
        END""",
)


def install(conn: sqlite3.Connection) -> None:
    """Create the index, its map and the triggers. Idempotent; schema bootstrap only."""
    for statement in TEXT_INDEX_DDL:
        conn.execute(statement)


def unindexed_count(conn: sqlite3.Connection) -> int:
    """Papers without an index entry yet (0 once the one-time build is done)."""
    row = conn.execute(
        "SELECT COUNT(*) FROM papers p "
        "WHERE NOT EXISTS (SELECT 1 FROM paper_text_fts_map m WHERE m.paper_id = p.id)"
    ).fetchone()
    return int(row[0] or 0)


def is_ready(conn: sqlite3.Connection) -> bool:
    """True when every paper is in the index, so the index can stand in for a scan."""
    try:
        return unindexed_count(conn) == 0
    except sqlite3.OperationalError:  # tables missing: a database the bootstrap has not seen
        return False


def build_missing(
    conn: sqlite3.Connection,
    *,
    chunk: int = 2000,
    on_chunk: Callable[[int, int], None] | None = None,
    should_stop: Callable[[], bool] | None = None,
) -> int:
    """Index every paper not yet mapped, ``chunk`` papers per short gated write.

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
        with write_section(conn, label="text index build"):
            docs = [
                int(row[0])
                for row in conn.execute(
                    """
                    INSERT INTO paper_text_fts_map (paper_id)
                    SELECT p.id FROM papers p
                    WHERE NOT EXISTS (SELECT 1 FROM paper_text_fts_map m WHERE m.paper_id = p.id)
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
                    INSERT INTO paper_text_fts (rowid, title, authors, abstract)
                    SELECT m.doc, p.title, p.authors, p.abstract
                      FROM paper_text_fts_map m JOIN papers p ON p.id = m.paper_id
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


def match_expression(tokens: list[str]) -> str | None:
    """An FTS5 query matching a document that holds ANY of ``tokens``.

    The tokens are the lane's own (``normalize_text``: ASCII letters and digits),
    each quoted, so no token can be read as FTS5 syntax.
    """
    clean = sorted({t for t in tokens if _TOKEN.match(t or "")})
    if not clean:
        return None
    return " OR ".join(f'"{t}"' for t in clean)


def candidate_paper_ids(
    conn: sqlite3.Connection, tokens: list[str], *, limit: int, where_sql: str = ""
) -> list[str]:
    """The ``limit`` best-matching paper ids for ``tokens`` (bm25), best first.

    ``where_sql`` filters on the paper (alias ``p``) BEFORE the limit, so the
    candidates are the best among the papers the caller may use.
    """
    expression = match_expression(tokens)
    if expression is None:
        return []
    rows = conn.execute(
        f"""
        SELECT m.paper_id
          FROM paper_text_fts f
          JOIN paper_text_fts_map m ON m.doc = f.rowid
          JOIN papers p ON p.id = m.paper_id
         WHERE paper_text_fts MATCH ? {('AND ' + where_sql) if where_sql else ''}
         ORDER BY {_BM25}
         LIMIT ?
        """,
        (expression, max(1, int(limit))),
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
            message=f"Building the text index for {total} papers (one time)",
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
                f"Text index built: {done} papers"
                if left == 0
                else f"Text index stopped with {left} papers left; it resumes at the next start"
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
        message=f"Text index: {missing} papers to index (one time)",
    )
    return schedule_immediate(job_id, run_build, job_id)
