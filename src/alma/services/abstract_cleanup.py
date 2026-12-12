"""One-time operation: strip the leading "Abstract" label from stored abstracts.

The paper writer strips the label at ingest (`core.utils.clean_abstract`).
Abstracts stored before that keep it, and so does the SPECTER2 text of their
local vector. This operation, queued once at start while any stored abstract
still carries the label, runs as one background job in Activity:

1. read the labelled abstracts (a plain read, no write lock);
2. write each cleaned abstract in short write units, guarded on the text read
   and on the hand-edit mark at the write (`core.paper_updates`), so an
   abstract the user edited by hand, even after the read, is never written;
3. mark each changed paper's LOCAL vector due (``encoder = NULL``, the "made
   from another text or encoder" state of `embeddings.local_reencode_due_sql`)
   in the same unit; a Semantic Scholar vector is never touched;
4. queue the local re-encode for exactly those papers
   (`embedding_chain.schedule_local_reencode`) as a child job.

Self-limiting: once no stored abstract carries the label, nothing is queued.
"""

from __future__ import annotations

import logging
import sqlite3
from typing import Any

from alma.ai.embedding_sources import EMBEDDING_SOURCE_LOCAL
from alma.core.db_write import run_write_unit
from alma.core.paper_updates import hand_edited_columns, not_hand_edited_sql
from alma.core.time import utcnow
from alma.core.utils import clean_abstract

logger = logging.getLogger(__name__)

OPERATION_KEY = "papers.abstract_label_strip"
#: Papers written per write unit: each unit stays short (golden rule 1).
_CHUNK = 500
#: The SQL pre-filter; `clean_abstract` decides on each row it returns.
_CANDIDATES_SQL = (
    "SELECT id, abstract, edited_fields FROM papers WHERE LTRIM(abstract) LIKE 'abstract%'"
)


def _labelled(conn: sqlite3.Connection) -> list[tuple[str, str, str]]:
    """``(paper id, stored abstract, cleaned abstract)`` of each stored abstract to strip."""
    out = []
    for row in conn.execute(_CANDIDATES_SQL).fetchall():
        if "abstract" in hand_edited_columns(row):
            continue
        cleaned = clean_abstract(row["abstract"])
        if cleaned != row["abstract"]:
            out.append((str(row["id"]), row["abstract"], cleaned))
    return out


def labelled_abstract_count(conn: sqlite3.Connection) -> int:
    """Stored abstracts that still carry the label (hand edits excluded)."""
    return len(_labelled(conn))


def _write_chunk(
    conn: sqlite3.Connection, chunk: list[tuple[str, str, str]]
) -> tuple[int, list[str]]:
    """Write one chunk: the cleaned abstracts, then mark the changed papers' local vectors due.

    Returns ``(abstracts written, ids of the papers whose local vector is now due)``.
    """
    now = utcnow().isoformat()
    # Guarded on the text read and on the hand-edit mark as it is now: a row
    # edited since the read keeps its abstract.
    update_sql = (
        "UPDATE papers SET abstract = ?, updated_at = ? WHERE id = ? AND abstract = ? "
        f"AND {not_hand_edited_sql('abstract')}"
    )
    changed = [
        paper_id
        for paper_id, stored, cleaned in chunk
        if conn.execute(update_sql, (cleaned, now, paper_id, stored)).rowcount
    ]
    if not changed:
        return 0, []
    due = conn.execute(
        f"UPDATE publication_embeddings SET encoder = NULL "
        f"WHERE source = ? AND paper_id IN ({','.join('?' * len(changed))}) RETURNING paper_id",
        (EMBEDDING_SOURCE_LOCAL, *changed),
    ).fetchall()
    return len(changed), [str(row[0]) for row in due]


def strip_stored_abstract_labels(conn: sqlite3.Connection, *, job_id: str) -> dict[str, Any]:
    """The body of the operation, on the job's own connection. Returns its counts."""
    from alma.api.scheduler import add_job_log
    from alma.services.embedding_chain import schedule_local_reencode

    rows = _labelled(conn)
    add_job_log(job_id, f"{len(rows)} stored abstract(s) carry the label", step="selected")
    stripped = 0
    due: list[str] = []
    for start in range(0, len(rows), _CHUNK):
        chunk = rows[start : start + _CHUNK]
        written, chunk_due = run_write_unit(
            conn, lambda chunk=chunk: _write_chunk(conn, chunk), label=OPERATION_KEY
        )
        stripped += written
        due += chunk_due
    add_job_log(
        job_id,
        f"Stripped the label from {stripped} abstract(s); {len(due)} local vector(s) to re-embed; "
        f"{len(rows) - stripped} changed since the read and left for the next start",
        step="stripped",
        data={"stripped": stripped, "local_vectors_due": len(due)},
    )
    jobs: list[str] = []
    if due:
        reencode = schedule_local_reencode(
            conn, trigger_reason="abstract_label_strip", parent_job_id=job_id, target_paper_ids=due
        )
        jobs = list(reencode.get("scheduled_jobs") or [])
        add_job_log(
            job_id,
            (
                f"Local re-encode queued: {', '.join(jobs)}"
                if jobs
                else f"Local re-encode not queued ({reencode.get('skipped')}); "
                "the local fill check starts it once local SPECTER2 runs"
            ),
            step="reencode",
            data={"scheduled_jobs": jobs, "skipped": reencode.get("skipped")},
        )
    return {"stripped": stripped, "local_vectors_due": len(due), "reencode_jobs": jobs}


def _run(job_id: str) -> dict[str, Any]:
    """The background job: lifecycle row plus the body."""
    from alma.api.deps import open_db_connection
    from alma.api.scheduler import set_job_status

    conn = open_db_connection()
    try:
        set_job_status(
            job_id, status="running", operation_key=OPERATION_KEY, started_at=utcnow().isoformat(),
            message="Stripping the \"Abstract\" label from stored abstracts (one time)",
        )  # fmt: skip
        result = strip_stored_abstract_labels(conn, job_id=job_id)
        set_job_status(
            job_id, status="completed", finished_at=utcnow().isoformat(), result=result,
            message=f"Stripped the \"Abstract\" label from {result['stripped']} abstract(s); "
            f"{result['local_vectors_due']} local vector(s) queued for re-embedding",
        )  # fmt: skip
        return result
    finally:
        conn.close()


def schedule_if_needed() -> str | None:
    """Queue the operation once at start while a stored abstract carries the label. Returns the job id."""
    import uuid

    from alma.api.deps import open_db_connection
    from alma.api.scheduler import schedule_immediate, set_job_status

    conn = open_db_connection()
    try:
        pending = labelled_abstract_count(conn)
    finally:
        conn.close()
    if pending == 0:
        return None
    job_id = f"abstract_label_strip_{uuid.uuid4().hex[:10]}"
    set_job_status(
        job_id,
        status="queued",
        operation_key=OPERATION_KEY,
        trigger_source="system",
        message=f"Abstract label: {pending} stored abstract(s) to clean (one time)",
    )
    schedule_immediate(job_id, _run, job_id)
    return job_id
