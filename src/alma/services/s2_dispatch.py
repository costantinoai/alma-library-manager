"""Which stored papers Semantic Scholar (S2) is asked about, and when.

One owner for the rule (ledger 120 step 1). The vector job, the Health count,
the Health list and the AI status read these predicates; none spells its own
SQL. The request clock is the S2 row of the metadata ledger
(`paper_enrichment_status.next_retry_at`): the vector ledger
(`publication_embedding_fetch_status`) records outcomes only and has no clock.

State of one paper for an S2 vector, read from stored data:

==============  ==============================================================
state           stored as
==============  ==============================================================
no channel      no S2 id and no DOI: S2 cannot be asked
has vector      an S2-sourced row in `publication_embeddings` for the S2 model
final           a fetch-status row for the CURRENT lookup key with a status in
                `S2_VECTOR_FINAL_STATUSES`; asked again only when the key
                changes (the ids of the paper changed)
waiting         a gap whose S2 clock is running (S2 refused a moment ago)
due             a gap with no clock running: never asked, an `error` row whose
                clock has passed, or a deferred row stored without a clock
==============  ==============================================================

``gap`` = waiting + due = what Health shows as fetchable. ``due`` = what a
fetch run asks now. Every predicate takes the alias of the `papers` table and
is combined by the caller with its own universe (`maintained_paper_sql`).

This module imports the two ledgers' owners; they read it lazily inside their
selectors.
"""

from __future__ import annotations

from alma.ai.embedding_sources import EMBEDDING_SOURCE_SEMANTIC_SCHOLAR
from alma.discovery.semantic_scholar import S2_SPECTER2_MODEL
from alma.services.corpus_rehydrate import RETRYABLE_STATUS, S2_FIELDS_KEY, s2_retry_clock_sql
from alma.services.s2_vectors import TERMINAL_FETCH_STATUSES

S2_VECTOR_FINAL_STATUSES: tuple[str, ...] = tuple(sorted(TERMINAL_FETCH_STATUSES))


def _sql_list(values: tuple[str, ...]) -> str:
    """Code constants as a SQL list; never used for values read from data."""
    return ", ".join(f"'{value}'" for value in values)


def s2_lookup_key_sql(alias: str = "p") -> str:
    """The stored `lookup_key` of a paper: ``<s2 id>|<doi>``, lower-cased."""
    return (
        f"lower(trim(COALESCE({alias}.semantic_scholar_id, ''))) || '|' || "
        f"lower(trim(COALESCE({alias}.doi, '')))"
    )


def s2_channel_sql(alias: str = "p") -> str:
    """The paper has an id S2 can be asked with (S2 id or DOI)."""
    return (
        f"(COALESCE(NULLIF(TRIM({alias}.semantic_scholar_id), ''), '') != '' "
        f"OR COALESCE(NULLIF(TRIM({alias}.doi), ''), '') != '')"
    )


def s2_vector_stored_sql(alias: str = "p") -> str:
    """The paper has its S2-sourced vector. A local vector does not count: S2's replaces it."""
    return f"""EXISTS (
        SELECT 1 FROM publication_embeddings s2pe
        WHERE s2pe.paper_id = {alias}.id
          AND s2pe.model = '{S2_SPECTER2_MODEL}'
          AND s2pe.source = '{EMBEDDING_SOURCE_SEMANTIC_SCHOLAR}'
    )"""


def s2_vector_final_sql(alias: str = "p") -> str:
    """S2 gave a final answer without a vector for the paper's current ids."""
    return f"""EXISTS (
        SELECT 1 FROM publication_embedding_fetch_status s2fs
        WHERE s2fs.paper_id = {alias}.id
          AND s2fs.model = '{S2_SPECTER2_MODEL}'
          AND s2fs.source = '{EMBEDDING_SOURCE_SEMANTIC_SCHOLAR}'
          AND s2fs.lookup_key = {s2_lookup_key_sql(alias)}
          AND COALESCE(s2fs.status, '') IN ({_sql_list(S2_VECTOR_FINAL_STATUSES)})
    )"""


def s2_vector_gap_sql(alias: str = "p") -> str:
    """S2 may still give this paper a vector: waiting papers included."""
    return (
        f"({s2_channel_sql(alias)} AND NOT {s2_vector_stored_sql(alias)} "
        f"AND NOT {s2_vector_final_sql(alias)})"
    )


def s2_vector_waiting_sql(alias: str = "p") -> str:
    """A gap whose S2 clock is running."""
    return f"({s2_vector_gap_sql(alias)} AND {s2_retry_clock_sql(alias)})"


def s2_vector_due_sql(alias: str = "p") -> str:
    """A gap S2 is asked about now."""
    return f"({s2_vector_gap_sql(alias)} AND NOT {s2_retry_clock_sql(alias)})"


def s2_metadata_due_sql(ledger_alias: str = "es", alias: str = "p") -> str:
    """The S2 metadata row of a paper is due now. Takes ONE bound value: the time.

    ``ledger_alias`` is the caller's LEFT JOIN of `paper_enrichment_status` on
    the S2 source and the metadata purpose. Due: no row yet; the row was
    written for other ids or another field set; enqueued; deferred or
    "unchanged" with a clock that has passed or was never stored (rows of
    older versions); or a status this version does not know.
    """
    es = ledger_alias
    return f"""(
        {es}.paper_id IS NULL
        OR COALESCE({es}.lookup_key, '') != {s2_lookup_key_sql(alias)}
        OR COALESCE({es}.fields_key, '') != '{S2_FIELDS_KEY}'
        OR COALESCE({es}.status, '') IN ('pending', 'queued')
        OR (
            {es}.status IN ('{RETRYABLE_STATUS}', 'unchanged')
            AND ({es}.next_retry_at IS NULL OR {es}.next_retry_at <= ?)
        )
        OR COALESCE({es}.status, '') NOT IN (
            'enriched', 'unchanged', 'terminal_no_match',
            '{RETRYABLE_STATUS}', 'pending', 'queued'
        )
    )"""
