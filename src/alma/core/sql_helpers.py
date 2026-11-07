"""Shared SQL fragment builders.

Recurring `COALESCE(...)` patterns that lived in 6+ route / application
files. Centralizing them means a calibration change (e.g. changing the
year-only fallback away from the lossy ``YYYY-01-01`` and toward
``COALESCE(publication_date, fetched_at)``) is one diff away from
shipping everywhere.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable

from alma.core.components import not_component_sql

#: Membership in a list of any length: `WHERE id {IN_ID_LIST}`, bound to `id_list(ids)`.
IN_ID_LIST = "IN (SELECT value FROM json_each(?))"


def id_list(ids: Iterable[str | int]) -> str:
    """One bound parameter holding a whole list, for `IN_ID_LIST`.

    A placeholder per id stops at SQLite's variable limit, which is 32,766 in a
    default build. Chunking would avoid that only for a plain lookup: a query
    that counts, excludes or orders across the list has to see all of it at once.
    """
    return json.dumps(list(ids))


def paper_date_sort_expr(alias: str = "", *, added_at_fallback: bool = False) -> str:
    """SQL expression that orders papers by publication date with a year fallback.

    Returns ``COALESCE({prefix}publication_date, printf('%04d-01-01',
    COALESCE({prefix}year, 0)), {tail})`` where ``prefix`` is the optional
    table alias (e.g. ``'p.'``).

    The empty-string sentinel is intentional: SQLite's ASC sort puts
    empty strings before any populated date, which keeps "no date at
    all" rows at the bottom in DESC order. The ``YYYY-01-01`` fallback
    is the same year-only convention `tasks/lessons.md` ("Don't
    fabricate missing timestamps") allows for *display ordering* but
    forbids in storage.

    ``added_at_fallback`` swaps the bare ``''`` sentinel for
    ``COALESCE({prefix}added_at, {prefix}created_at, '')`` so a paper with
    neither publication_date nor year still sorts by when it entered the
    library — what the author-papers and publications "recent" sorts want
    (both append a ``cited_by_count`` tiebreak of their own). Requires the
    aliased table to carry ``added_at``/``created_at`` (the ``papers`` table).

    Use this everywhere a paper list needs a stable date sort. Do not
    inline the SQL — six sites used to drift.
    """
    prefix = f"{alias}." if alias and not alias.endswith(".") else alias
    tail = f"COALESCE({prefix}added_at, {prefix}created_at, '')" if added_at_fallback else "''"
    return (
        f"COALESCE({prefix}publication_date, "
        f"printf('%04d-01-01', COALESCE({prefix}year, 0)), {tail})"
    )


def canonical_paper_filter(alias: str = "p", *, leading_and: bool = False) -> str:
    """SQL predicate selecting CANONICAL papers — those that are NOT a merged-away
    duplicate of another row.

    A paper whose ``canonical_paper_id`` points at another paper is an alias
    (preprint↔journal dedup; see ``alma.application.preprint_dedup``), not a
    distinct work. The corpus "universe" for coverage / health / dedup counts is
    canonical papers ONLY, so a metric's numerator, denominator, fingerprint, and
    affected-items drilldown must all share THIS predicate — otherwise the headline
    counts aliases the drilldown can't show, and they fail to reconcile (Health
    H-1). ``alias`` is the ``papers`` table alias; ``leading_and=True`` prepends
    ``" AND "`` for appending onto an existing ``WHERE``.
    """
    clause = f"COALESCE({alias}.canonical_paper_id, '') = ''"
    return f" AND {clause}" if leading_and else clause


def standalone_paper_sql(alias: str = "p", *, leading_and: bool = False) -> str:
    """SQL predicate selecting FIRST-CLASS papers — rows that are neither a
    dedup twin nor a part-of component.

    A row is *subordinate* (an inert appendix, not a paper to embed / count /
    graph / let influence taste) when EITHER:
      - ``canonical_paper_id`` points at another row — a preprint↔journal dedup
        twin merged upward (``alma.application.preprint_dedup``); or
      - ``component_type`` is set — a figure / supplementary / dataset /
        peer-review part-of (``alma.core.components``).

    This is the SINGLE read-gate for every surface that must see only real
    papers: embedding-candidate selection, health/coverage counts, graph node
    sets, cluster centroids, the discovery taste-centroid, and the feedback
    signal corpus. It composes ``canonical_paper_filter`` + ``not_component_sql``
    so the two-column check is defined once and never hand-rolled inline.

    Per the Health H-1 rule (see ``canonical_paper_filter``), a metric that uses
    this predicate must use it for its numerator, denominator, fingerprint, AND
    affected-items drilldown together, or the headline counts won't reconcile.

    ``alias`` is the ``papers`` table alias; ``leading_and=True`` prepends
    ``" AND "`` for appending onto an existing ``WHERE``.
    """
    clause = (
        f"{canonical_paper_filter(alias)} "
        f"AND COALESCE({alias}.parent_paper_id, '') = '' "
        f"AND {not_component_sql(alias)}"
    )
    return f" AND {clause}" if leading_and else clause


#: The stars from which a rating is praise (`paper_actions.ACTION_RATINGS`: like, love).
POSITIVE_RATING = 4


def taste_paper_sql(alias: str = "p") -> str:
    """SQL predicate for the papers that teach ALMa what you like.

    A saved paper, or any paper you rated up without saving it. Like and Love
    change no membership (D6), so a query keyed on ``status = 'library'`` alone
    would make those buttons a lie. An untriaged capture has no rating, so the
    Inbox still cannot move Discovery on its own (D13). A paper you hid or
    removed stopped teaching whatever its rating says.
    """
    p = f"{alias}." if alias else ""
    return (
        f"({p}status = 'library' OR (COALESCE({p}rating, 0) >= {POSITIVE_RATING} "
        f"AND COALESCE({p}status, '') NOT IN ('dismissed', 'removed')))"
    )


def taste_papers_cte(name: str = "taste_papers", *, where: str = "", columns: str = "") -> str:
    """A ``WITH`` entry holding the standalone taste papers, built FIRST.

    ``name AS MATERIALIZED (SELECT p.id AS id[, columns] FROM papers p WHERE
    taste AND standalone [AND where])``. Join it to the references with
    ``FROM name CROSS JOIN publication_references pr ON pr.paper_id = name.id``.

    Why: SQLite cannot estimate the ``OR`` in :func:`taste_paper_sql`, so a
    plain ``publication_references JOIN papers`` scanned every reference
    (510k rows on the owner's corpus) and probed ``papers`` once per row.
    Materializing the few hundred taste papers and forcing them to the outer
    loop (``CROSS JOIN`` fixes the order) probes the references by primary key:
    0.88 s → 0.07 s for the same rows (task 100). ``ANALYZE`` does not help:
    the predicate stays unestimable.
    """
    selected = "p.id AS id" + (f", {columns}" if columns else "")
    extra = f" AND ({where})" if where else ""
    return (
        f"{name} AS MATERIALIZED (SELECT {selected} FROM papers p "
        f"WHERE {taste_paper_sql('p')} AND {standalone_paper_sql('p')}{extra})"
    )


#: One cheap read per source of "what you told ALMa", each guarded on its own.
#: Rowid and rating sums, not timestamps: a save, removal or rating moves them
#: whether or not its writer stamped `updated_at`. The weighted sums tell WHICH
#: row changed, so swapping one rating for another does not cancel out.
_TASTE_FINGERPRINT_QUERIES = (
    f"SELECT COUNT(*), TOTAL(rowid), TOTAL(COALESCE(rating, 0)), "
    f"TOTAL(rowid * COALESCE(rating, 0)) FROM papers p "
    f"WHERE {taste_paper_sql('p')} OR COALESCE(p.rating, 0) > 0",
    "SELECT COUNT(*), MAX(rowid) FROM feedback_events",
    "SELECT COUNT(*), TOTAL(rowid), TOTAL(rowid * length(user_action)) "
    "FROM recommendations WHERE user_action IS NOT NULL",
    "SELECT MAX(action_at) FROM recommendations",
    "SELECT COUNT(*), MAX(rowid) FROM missing_author_feedback",
    "SELECT COUNT(*), MAX(rowid) FROM followed_authors",
    "SELECT value FROM discovery_settings WHERE key = 'embedding_model'",
)


#: How long a cache of a taste-derived value may lag what the fingerprint does
#: not see: background corpus growth (new co-authors, references, vectors) and
#: the time decay of feedback. Taste changes invalidate at once.
TASTE_CACHE_TTL_S = 15 * 60


def taste_state_fingerprint(conn: sqlite3.Connection) -> tuple:
    """A cheap fingerprint of the user's taste state, for caches derived from it.

    The ONE definition of "your ratings, Library, feedback and follows changed",
    so every cache of a taste-derived value (the author-signal context, the
    projected feedback signals) invalidates on the same events. It does not
    cover background corpus growth or time decay: a cache pairs it with a TTL.
    A table that does not exist yet reads as ``None``.
    """
    parts: list[object] = []
    for sql in _TASTE_FINGERPRINT_QUERIES:
        try:
            parts.append(tuple(conn.execute(sql).fetchone() or ()))
        except sqlite3.OperationalError:
            parts.append(None)
    return tuple(parts)


def unjudged_candidate_sql(alias: str = "p") -> str:
    """SQL predicate for papers Discovery may still propose.

    Not saved, not hidden, and not already rated up: a paper you Liked is a
    verdict given, and proposing it again would have its own signal lift it.
    """
    p = f"{alias}." if alias else ""
    return (
        f"COALESCE({p}status, '') NOT IN ('library', 'dismissed', 'removed') "
        f"AND COALESCE({p}rating, 0) < {POSITIVE_RATING}"
    )


def standalone_paper_sql_for_db(
    conn: sqlite3.Connection,
    alias: str = "p",
    *,
    table: str = "papers",
    leading_and: bool = False,
) -> str:
    """Schema-aware standalone predicate.

    Production databases have the relationship columns used by
    :func:`standalone_paper_sql`. A few focused unit tests build deliberately
    minimal ``papers`` tables; in those contexts there is no child axis to
    filter, so every row is treated as standalone.
    """
    try:
        columns = {str(row[1]) for row in conn.execute(f"PRAGMA table_info({table})")}
    except sqlite3.OperationalError:
        columns = set()
    required = {"canonical_paper_id", "parent_paper_id", "component_type"}
    clause = standalone_paper_sql(alias) if required.issubset(columns) else "1=1"
    return f" AND {clause}" if leading_and else clause
