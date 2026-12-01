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
asked again     like final, but S2 said "not found" (any paper: S2's DOI lookup
later           failed for papers it has always known, 2026-12-01), or "no
                vector" for a recent paper (S2 indexes new papers weeks after
                OpenAlex). "Not found" is asked again every
                `S2_NOT_FOUND_RECHECK_DAYS`, "no vector" every
                `S2_RECHECK_INTERVAL_DAYS` and only while the paper is younger than
                `S2_RECHECK_HORIZON_DAYS`. Derived from the row's `updated_at`
                and the paper's `publication_date`: no stored clock. Until the interval has
                passed the paper is NOT an open gap (S2 has nothing to give
                now) and not final either; Health names it apart.
waiting         an open gap whose S2 clock is running (S2 refused a moment ago)
due             an open gap with no clock running: never asked, an `error` row
                whose clock has passed, a deferred row stored without a clock,
                or a recent paper whose recheck interval has passed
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
from alma.services.corpus_rehydrate import (
    METADATA_PURPOSE,
    RETRYABLE_STATUS,
    S2_FIELDS_KEY,
    S2_SOURCE,
    s2_retry_clock_sql,
)
from alma.services.s2_vectors import TERMINAL_FETCH_STATUSES

S2_VECTOR_FINAL_STATUSES: tuple[str, ...] = tuple(sorted(TERMINAL_FETCH_STATUSES))
# Answers that can change with time. "Not found" at any age: S2's own lookup
# fails at times (2026-12-01: "not found" for a Nature 2015 DOI). "No vector"
# only for a recent paper: S2 indexes new papers late, old ones stay as they are.
# A malformed DOI or a lookup S2 rejects does not change with time.
S2_RECHECK_ANY_AGE_STATUSES: tuple[str, ...] = ("unmatched",)
S2_RECHECK_RECENT_STATUSES: tuple[str, ...] = ("missing_vector",)
S2_RECHECK_INTERVAL_DAYS = 30
# "Not found" is asked again sooner: S2's own lookup fails for days at a time
# (2026-12-01), and the cost is small (500 papers a request). Owner 2026-12-01:
# S2 where possible, nothing waits on it for a month.
S2_NOT_FOUND_RECHECK_DAYS = 7
S2_RECHECK_HORIZON_DAYS = 365

_SQL_NOW = "strftime('%Y-%m-%dT%H:%M:%f', 'now')"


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
    """The paper has an id S2 can be asked with (S2 id, DOI, PubMed, PMC or MAG id)."""
    columns = ("semantic_scholar_id", "doi", "pmid", "pmcid", "mag_id")
    return "(" + " OR ".join(f"COALESCE(NULLIF(TRIM({alias}.{c}), ''), '') != ''" for c in columns) + ")"


def s2_vector_stored_sql(alias: str = "p") -> str:
    """The paper has its S2-sourced vector. A local vector does not count: S2's replaces it."""
    return f"""EXISTS (
        SELECT 1 FROM publication_embeddings s2pe
        WHERE s2pe.paper_id = {alias}.id
          AND s2pe.model = '{S2_SPECTER2_MODEL}'
          AND s2pe.source = '{EMBEDDING_SOURCE_SEMANTIC_SCHOLAR}'
    )"""


def _answer_row_sql(alias: str, statuses: tuple[str, ...], *, older_than_days: int | None = None) -> str:
    """EXISTS: an S2 answer without a vector for the paper's current ids."""
    age = ""
    if older_than_days is not None:
        age = (
            "AND s2fs.updated_at <= "
            f"strftime('%Y-%m-%dT%H:%M:%f', 'now', '-{int(older_than_days)} days')"
        )
    return f"""EXISTS (
        SELECT 1 FROM publication_embedding_fetch_status s2fs
        WHERE s2fs.paper_id = {alias}.id
          AND s2fs.model = '{S2_SPECTER2_MODEL}'
          AND s2fs.source = '{EMBEDDING_SOURCE_SEMANTIC_SCHOLAR}'
          AND s2fs.lookup_key = {s2_lookup_key_sql(alias)}
          AND COALESCE(s2fs.status, '') IN ({_sql_list(statuses)})
          {age}
    )"""


def _recent_paper_sql(alias: str = "p") -> str:
    """Published inside the recheck horizon. No publication date: not recent."""
    return f"COALESCE({alias}.publication_date, '') >= date('now', '-{S2_RECHECK_HORIZON_DAYS} days')"


def _recheck_answer_sql(alias: str, *, older_than_days: int | None = None) -> str:
    """An answer that is asked again: "not found" at any age, "no vector" while recent.

    ``older_than_days`` set (any value) = only those whose own interval has passed:
    `S2_NOT_FOUND_RECHECK_DAYS` for "not found", `S2_RECHECK_INTERVAL_DAYS` for "no vector".
    """
    due = older_than_days is not None
    any_age = _answer_row_sql(
        alias, S2_RECHECK_ANY_AGE_STATUSES, older_than_days=S2_NOT_FOUND_RECHECK_DAYS if due else None
    )
    recent = _answer_row_sql(
        alias, S2_RECHECK_RECENT_STATUSES, older_than_days=S2_RECHECK_INTERVAL_DAYS if due else None
    )
    return f"({any_age} OR ({_recent_paper_sql(alias)} AND {recent}))"


def s2_vector_recheck_sql(alias: str = "p") -> str:
    """S2 answered without a vector, and the answer can change: asked again later, not final."""
    return _recheck_answer_sql(alias)


def s2_vector_recheck_due_sql(alias: str = "p") -> str:
    """A recheck whose interval has passed since the last answer."""
    return _recheck_answer_sql(alias, older_than_days=S2_NOT_FOUND_RECHECK_DAYS)


def s2_vector_recheck_waiting_sql(alias: str = "p") -> str:
    """A recent paper S2 had nothing for, whose next ask is not due yet."""
    return f"({s2_vector_recheck_sql(alias)} AND NOT {s2_vector_recheck_due_sql(alias)})"


def s2_vector_final_sql(alias: str = "p") -> str:
    """S2 gave a final answer without a vector for the paper's current ids."""
    return f"({_answer_row_sql(alias, S2_VECTOR_FINAL_STATUSES)} AND NOT {s2_vector_recheck_sql(alias)})"


def s2_vector_gap_sql(alias: str = "p") -> str:
    """An open gap: S2 can be asked for this paper's vector, now or when its clock ends.

    A recent paper that is only asked again later is not in it: S2 has answered
    and has nothing to give until the next ask.
    """
    return (
        f"({s2_channel_sql(alias)} AND NOT {s2_vector_stored_sql(alias)} "
        f"AND NOT {s2_vector_final_sql(alias)} AND NOT {s2_vector_recheck_waiting_sql(alias)})"
    )


def s2_vector_waiting_sql(alias: str = "p") -> str:
    """An open gap whose S2 clock is running."""
    return f"({s2_vector_gap_sql(alias)} AND {s2_retry_clock_sql(alias)})"


def s2_vector_due_sql(alias: str = "p") -> str:
    """An open gap S2 is asked about now."""
    return f"({s2_vector_gap_sql(alias)} AND NOT {s2_retry_clock_sql(alias)})"


def s2_vector_asked_again_later_sql(alias: str = "p") -> str:
    """No S2 vector, and the only thing left is the next scheduled ask (Health's note)."""
    return (
        f"({s2_channel_sql(alias)} AND NOT {s2_vector_stored_sql(alias)} "
        f"AND {s2_vector_recheck_waiting_sql(alias)})"
    )


def s2_passed_clocks_sql() -> str:
    """Two scalar subqueries for Health's fingerprint: S2 clocks and rechecks that have passed.

    Time passing changes no row, so a fingerprint built from row counts and
    `updated_at` alone keeps serving "waiting" after the wait is over.
    """
    return f"""(SELECT COUNT(*) FROM paper_enrichment_status
        WHERE source = '{S2_SOURCE}' AND purpose = '{METADATA_PURPOSE}'
          AND next_retry_at IS NOT NULL AND next_retry_at <= {_SQL_NOW}),
      (SELECT COUNT(*) FROM papers s2rp WHERE {s2_vector_recheck_due_sql('s2rp')})"""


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
