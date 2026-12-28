"""Local vectors for the Discovery leads Semantic Scholar has nothing for.

The heaviest part of a candidate's score compares its SPECTER2 vector with the
Library. A new paper often has none at Semantic Scholar (S2) for weeks, so its
lead gets one here, from its title and abstract, with the encoder ALMa uses for
papers. S2 is always asked first: a lead qualifies only once S2 has answered
without a vector, or when it has no id S2 takes.

Leads come after papers: the 15-minute local fill check starts this job only
when no paper waits for a vector (`scheduler.local_fill_check_periodic`). A job
runs for one slice at most and gives way to the user, and on a CPU to S2 work.
`LEADS_PER_DAY` bounds the total. The leads and their vectors live in
`discovery_frontier`, which `application.discovery.frontier` owns.
"""

from __future__ import annotations

import logging
import sqlite3
from datetime import timedelta
from time import monotonic

from alma.core.db_write import write_section
from alma.core.time import utcnow

logger = logging.getLogger(__name__)

OPERATION_KEY = "embeddings.local_lead_fill"
#: One text takes about 5 s on a Raspberry Pi 4, so this is 25 minutes a day there.
LEADS_PER_DAY = 300


def leads_left_today(conn: sqlite3.Connection) -> int:
    """How many more leads may be embedded, counted from the jobs of the last 24 hours."""
    done = conn.execute(
        "SELECT COALESCE(SUM(processed), 0) FROM operation_status WHERE operation_key = ? AND started_at >= ?",
        (OPERATION_KEY, (utcnow() - timedelta(days=1)).isoformat()),
    ).fetchone()[0]
    return max(0, LEADS_PER_DAY - int(done))


def schedule_lead_fill(conn: sqlite3.Connection, *, trigger_reason: str) -> str | None:
    """Start the job when local SPECTER2 is on, leads wait and today's number is not used up.

    Returns its job id, or ``None`` when there is nothing to do.
    """
    from alma.ai.providers import get_active_provider
    from alma.api.scheduler import follow_on_trigger
    from alma.application.discovery.frontier import leads_without_s2_vector
    from alma.core.job_envelope import schedule_with_envelope

    left = leads_left_today(conn)
    if not left or get_active_provider(conn) is None or not leads_without_s2_vector(conn, limit=1):
        return None
    return schedule_with_envelope(
        operation_key=OPERATION_KEY,
        job_id_prefix="auto_local_leads",
        trigger_source=follow_on_trigger(trigger_reason, parent_trigger_source=None),
        queued_message=f"Local vectors for new Discovery leads queued (up to {left} today)",
        runner_factory=lambda job_id: lambda: run_lead_fill(job_id),
    )


def run_lead_fill(job_id: str) -> None:
    """Embed one slice of the waiting leads, the newest papers first.

    The encoder runs outside any write; each vector is stored in its own short
    section. A text that fails is counted and logged, and the next lead goes on.
    """
    from alma.ai.providers import get_active_provider
    from alma.api.deps import open_db_connection
    from alma.api.scheduler import (
        add_job_log,
        get_job_trigger_source,
        is_cancellation_requested,
        make_background_cancel_check,
        set_job_status,
    )
    from alma.application.discovery.frontier import leads_without_s2_vector, store_local_lead_vector
    from alma.services.embeddings import FILL_SLICE_SECONDS, prepare_publication_embedding_text
    from alma.services.s2_dispatch import dispatch_busy

    conn = open_db_connection()
    try:
        provider = get_active_provider(conn)
        if provider is None:
            set_job_status(
                job_id,
                status="failed",
                finished_at=utcnow().isoformat(),
                message="No active embedding provider available",
            )
            return
        leads = leads_without_s2_vector(conn, limit=max(1, leads_left_today(conn)))
        runtime = provider.preflight()
        add_job_log(job_id, f"{len(leads)} leads to embed", step="local_lead_fill", data=runtime)

        yielded: dict[str, str] = {}
        must_stop = make_background_cancel_check(
            conn,
            job_id,
            OPERATION_KEY,
            is_cancellation_requested,
            trigger_source=get_job_trigger_source(job_id),
            sink=yielded,
            budget_source=None,
            min_interval_s=0.0,
        )
        started = monotonic()
        processed = stored = failed = 0
        for lead in leads:
            on_cpu_beside_s2 = runtime.get("device") != "cuda" and dispatch_busy()
            if must_stop() or on_cpu_beside_s2 or monotonic() - started >= FILL_SLICE_SECONDS:
                break
            key = str(lead["frontier_key"])
            text = prepare_publication_embedding_text(lead["title"], lead["abstract"])
            try:
                vector = provider.embed([text])[0]
                with write_section(conn, label="local lead vector"):
                    stored += store_local_lead_vector(conn, key, vector, model=provider.model_name)
            except Exception as exc:
                failed += 1
                add_job_log(
                    job_id, f"{type(exc).__name__} for lead {key}: {exc}", level="ERROR", step="embed_error"
                )
            processed += 1
            # The daily number is counted from this field, so it is kept current.
            set_job_status(
                job_id,
                status="running",
                processed=processed,
                total=len(leads),
                message=f"Embedded {processed}/{len(leads)} leads",
            )

        left = len(leads) - processed
        message = f"{stored} leads got a local vector"
        message += f"; {failed} failed" if failed else ""
        message += f"; {left} left for the next run" if left else ""
        set_job_status(
            job_id,
            status="cancelled" if is_cancellation_requested(job_id) else "completed",
            processed=processed,
            total=len(leads),
            errors=failed,
            message=message,
            result={
                "stored": stored,
                "failed": failed,
                "left": left,
                "yield_reason": yielded.get("reason", ""),
            },
            finished_at=utcnow().isoformat(),
        )
    finally:
        conn.close()
