"""Feed rows: the Feed's time window, when a stored score is stale, and row clean-up.

The rules the Feed, its monitors and the Library share about ``feed_items``
rows, kept apart from the Feed use-cases (``application.feed``) so that the
monitor and Library modules can reach them without importing the Feed, which
imports both of them. This module imports none of the three.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Iterable
from datetime import timedelta

from alma.core.paper_groups import self_upload_sql
from alma.core.sql_helpers import table_exists
from alma.core.time import utcnow

#: How far back the Feed shows a paper, in days: by its publication date, else
#: by when a monitor first fetched it. The list route, Home and the stale-score
#: rescore read this one number.
FEED_INBOX_DAYS = 60

#: The Feed's sources as its page names them, each with the monitor types behind
#: it. The empty type is a followed author's row from before monitors had types.
FEED_SOURCES: dict[str, tuple[str, ...]] = {
    "authors": ("author", ""),
    "keywords": ("query", "topic", "preprint", "branch"),
    "journals": ("venue",),
}


_KEYWORD_TYPES_SQL = ", ".join(f"'{name}'" for name in FEED_SOURCES["keywords"])

#: Below this score (0-100) a paper that only a keyword rule brought is a weak
#: match: the word is there, the subject usually is not. In 24 such papers of one
#: Feed, all ten at 40 or more were on the rule's subject and one of the
#: fourteen below was (2027-01-02).
WEAK_KEYWORD_SCORE = 40


def feed_sources_sql(sources: Iterable[str]) -> str:
    """A Feed row (``fi``, its monitor ``fm``) that one of these `FEED_SOURCES` brought."""
    types = ", ".join(f"'{name}'" for source in sources for name in FEED_SOURCES[source])
    return f"COALESCE(fm.monitor_type, fi.monitor_type, '') IN ({types})"


def keyword_self_upload_sql(item_alias: str = "fi", paper_alias: str = "p") -> str:
    """A self-uploaded file that a keyword rule brought: the Feed does not show it.

    A rule matches any text, and sites like Zenodo take any file: of 167 papers
    that two rules had brought, 66 were such uploads (Pi, 2027-01-02). The same
    file from a followed author is shown: the author is why it is there.
    """
    return (
        f"(COALESCE({item_alias}.monitor_type, '') IN ({_KEYWORD_TYPES_SQL}) "
        f"AND {self_upload_sql(paper_alias)})"
    )


def weak_keyword_match_sql(item_alias: str = "fi") -> str:
    """A keyword rule's row that scores below `WEAK_KEYWORD_SCORE`; 0 is not scored yet."""
    return (
        f"(COALESCE({item_alias}.monitor_type, '') IN ({_KEYWORD_TYPES_SQL}) "
        f"AND {item_alias}.signal_value > 0 AND {item_alias}.signal_value < {WEAK_KEYWORD_SCORE})"
    )


# What a stored Feed score was computed with, read from its own breakdown
# (`ranker.apply_repaired_prior` stamps both). NULL for an unscored row or one
# whose breakdown is not JSON.
_SCORED_RANKER_SQL = (
    "(CASE WHEN json_valid(fi.score_breakdown) "
    "THEN json_extract(fi.score_breakdown, '$.ranker_version') END)"
)
_SCORED_CALIBRATION_SQL = (
    "(CASE WHEN json_valid(fi.score_breakdown) "
    "THEN json_extract(fi.score_breakdown, '$.explanation.calibration.version') END)"
)
# A stored score measured without the paper's own vector: the scoring pass ran
# before the vector was stored, or none exists (`measure_candidate` writes
# `candidate_embedding_ready`). False only for a JSON breakdown that says so.
_SCORED_WITHOUT_VECTOR_SQL = (
    "(CASE WHEN json_valid(fi.score_breakdown) "
    "THEN json_extract(fi.score_breakdown, '$.candidate_embedding_ready') END) = 0"
)


def _vector_arrived_sql() -> str:
    """A Feed row scored without its paper's vector, whose vector of the active
    model is stored now. One ``?``: the active embedding model."""
    return (
        f"({_SCORED_WITHOUT_VECTOR_SQL} AND EXISTS (SELECT 1 FROM publication_embeddings pe "
        "WHERE pe.paper_id = fi.paper_id AND pe.model = ?))"
    )


def feed_view_cutoff(days: int = FEED_INBOX_DAYS) -> str:
    """The oldest timestamp still in the Feed's view (see :func:`_in_view_sql`)."""
    return (utcnow() - timedelta(days=int(days))).isoformat()


def _in_view_sql(paper_alias: str = "p", item_alias: str = "fi") -> str:
    """The Feed's time window as SQL, one ``?`` for :func:`feed_view_cutoff`.

    By publication date when known, else by when the monitor first saw the
    paper. Deliberately no year-only fallback: stamping papers with YYYY-01-01
    corrupts chronological filters for every paper without a full date.
    """
    return f"COALESCE(NULLIF({paper_alias}.publication_date, ''), {item_alias}.fetched_at) >= ?"


def clear_feed_items_for_monitor(db: sqlite3.Connection, monitor_id: str) -> int:
    """Delete the unjudged feed rows owned by one monitor definition.

    A row the user judged is their record, not the monitor's: it stays when the
    monitor, or the author behind it, goes away.
    """
    if not table_exists(db, "feed_items"):
        return 0
    cursor = db.execute(
        "DELETE FROM feed_items WHERE COALESCE(monitor_id, '') = ? AND status = 'new'",
        (str(monitor_id or "").strip(),),
    )
    return int(cursor.rowcount or 0)


def unscore_stale_feed_rows(db: sqlite3.Connection, paper_id: str) -> None:
    """Unscore a paper's new Feed rows whose stored score is not current.

    Every writer that returns Feed rows to ``new`` calls this after its status
    write: Undo of a Dismiss, a withdrawn or undone verdict, a paper leaving
    the Library, a twin merge. A row outside ``new`` (dismissed, liked, saved)
    is out of the stale rescore's reach (`feed.stale_feed_scores` reads new
    rows), so it may come back with the score of an older ranker or
    calibration, or one measured before its vector was stored, after the last
    rescore left nothing stale; the rescore would then skip it
    (`feed.request_stale_feed_rescore`). Such a row is unscored instead
    (``signal_value = 0``), and the next Feed scoring pass
    (`feed.score_feed_items`, run by every refresh) scores it. Staleness is
    the one rule, :func:`_stale_score_sql`. The caller owns the transaction.

    Parameters
    ----------
    db : sqlite3.Connection
        Open connection, inside the caller's write.
    paper_id : str
        The paper whose Feed rows were just returned to ``new``.
    """
    versions = feed_score_versions(db)
    db.execute(
        f"""UPDATE feed_items SET signal_value = 0
            WHERE id IN (
                SELECT fi.id FROM feed_items fi
                JOIN papers p ON p.id = fi.paper_id
                WHERE fi.paper_id = ? AND fi.status = 'new'
                  AND fi.signal_value <> 0 AND {_stale_score_sql()}
            )""",
        (paper_id, *_stale_score_params(versions)),
    )


def feed_score_versions(db: sqlite3.Connection) -> dict[str, str | None]:
    """The ranker and calibration versions a Feed score computed now would carry,
    and the embedding model whose vectors it would read.

    Pure read. The calibration is the STORED one (`load_calibration`), which is
    what a scoring pass reads: comparing against the code's
    `CALIBRATION_VERSION` while its rebuild is still running would select every
    item on every pass and stamp the old version again each time.
    """
    from alma.application.discovery.calibration import load_calibration
    from alma.application.discovery.ranker import RANKER_VERSION
    from alma.discovery.similarity import get_active_embedding_model

    generation = load_calibration(db).generation or {}
    return {
        "ranker_version": RANKER_VERSION,
        "calibration_version": generation.get("version"),
        "embedding_model": get_active_embedding_model(db),
    }


def _stale_score_sql() -> str:
    """A Feed row in view whose stored score names another ranker or calibration
    version, or was measured without the paper's vector that is stored now.
    Four ``?`` (:func:`_stale_score_params`); ``IS NOT`` is NULL-safe, so an
    uncalibrated score is current while the install is uncalibrated."""
    return (
        f"({_in_view_sql()} AND ({_SCORED_RANKER_SQL} IS NOT ? "
        f"OR {_SCORED_CALIBRATION_SQL} IS NOT ? OR {_vector_arrived_sql()}))"
    )


def _stale_score_params(
    versions: dict[str, str | None],
) -> tuple[str, str | None, str | None, str | None]:
    """The four values for :func:`_stale_score_sql`: view cutoff, ranker, calibration, model."""
    return (
        feed_view_cutoff(),
        versions["ranker_version"],
        versions["calibration_version"],
        versions["embedding_model"],
    )
