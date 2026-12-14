"""Shared SQL fragment builders.

Recurring `COALESCE(...)` patterns that lived in 6+ route / application
files. Centralizing them means a calibration change (e.g. changing the
year-only fallback away from the lossy ``YYYY-01-01`` and toward
``COALESCE(publication_date, fetched_at)``) is one diff away from
shipping everywhere.
"""

from __future__ import annotations

import functools
import inspect
import json
import sqlite3
from collections.abc import Callable, Iterable, Mapping
from typing import Any

#: Membership in a list of any length: `WHERE id {IN_ID_LIST}`, bound to `id_list(ids)`.
IN_ID_LIST = "IN (SELECT value FROM json_each(?))"


def table_exists(db: sqlite3.Connection, table: str) -> bool:
    """Whether a table of this name exists in the connected database.

    The one owner of the check: optional tables (add-ons, late migrations,
    partial test schemas) are probed through it before they are read.
    """
    row = db.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        (table,),
    ).fetchone()
    return row is not None


def is_missing_table(exc: sqlite3.Error) -> bool:
    """Whether a failed read failed only because a table does not exist.

    The one failure that may read as "no rows": an optional table (an add-on, a
    late migration, a partial test schema) that is not there yet. Every other
    SQLite error (a locked or busy database, a malformed query, a disk error)
    means the store could not answer, so the caller re-raises it instead of
    reading it as an empty result.
    """
    return "no such table" in str(exc).lower()


def paper_row(conn: sqlite3.Connection, paper_id: str) -> sqlite3.Row | None:
    """The full ``papers`` row with this id, or None when there is none.

    The one read of a single paper by id; a read that adds a condition (a
    membership, a status) writes its own query.
    """
    return conn.execute("SELECT * FROM papers WHERE id = ?", (paper_id,)).fetchone()


def author_row(conn: sqlite3.Connection, author_id: str) -> sqlite3.Row | None:
    """The full ``authors`` row with this id, or None when there is none."""
    return conn.execute("SELECT * FROM authors WHERE id = ?", (author_id,)).fetchone()


def row_value(row: Mapping[str, Any] | sqlite3.Row, key: str) -> Any:
    """The row's ``key`` column, or None when the row does not hold it.

    A query that did not select the column, or a dict without the key, reads as
    None: ``sqlite3.Row`` raises IndexError for an unknown name and a dict
    raises KeyError.
    """
    try:
        return row[key]
    except (KeyError, IndexError):
        return None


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
    # Local import: `core.components` and `core.paper_groups` import this
    # module at load time, so it keeps no load-time alma import of its own.
    from alma.core.components import not_component_sql

    clause = (
        f"{canonical_paper_filter(alias)} "
        f"AND COALESCE({alias}.parent_paper_id, '') = '' "
        f"AND {not_component_sql(alias)}"
    )
    return f" AND {clause}" if leading_and else clause


def standalone_citer_sql(column: str) -> str:
    """SQL predicate keeping only citation rows written by a first-class paper.

    A subordinate row (a preprint twin merged into its journal version, a
    figure or supplement) repeats its parent's reference list, so counting it
    would count the same citing work twice in direct-reference support,
    co-citation and coupling (D15). The subquery names the few subordinate
    rows, not the many first-class ones: SQLite then keeps its index plan on
    the references (measured on the owner's corpus, 481k references: 0.2 s
    with this form, 52 s with ``IN (first-class papers)``).

    Parameters
    ----------
    column : str
        The column holding the citing paper id, e.g. ``"pr.paper_id"``.

    Returns
    -------
    str
        The predicate, without a leading ``AND``.
    """
    return f"{column} NOT IN (SELECT sp.id FROM papers sp WHERE NOT ({standalone_paper_sql('sp')}))"


#: The stars from which a rating is praise (`paper_actions.ACTION_RATINGS`: like, love).
POSITIVE_RATING = 4


def not_rejected_sql(alias: str = "p") -> str:
    """SQL predicate for papers you have not hidden or removed.

    A dismissed or removed paper is an explicit rejection (D3): it teaches
    nothing positive and is never proposed again, whatever its rating says.

    Parameters
    ----------
    alias : str
        The ``papers`` table alias; empty for an unaliased table.

    Returns
    -------
    str
        The predicate, without a leading ``AND``.
    """
    p = f"{alias}." if alias else ""
    return f"COALESCE({p}status, '') NOT IN ('dismissed', 'removed')"


def preference_evidence_sql(alias: str = "p") -> str:
    """SQL predicate for papers whose content may shape your preferences.

    Not rejected, and not an untriaged capture: an Inbox paper is scoped out of
    every preference query (D28) until you judge it. A 4-5 rating is such a
    judgement (D6), so a rated-up Inbox paper counts.

    Parameters
    ----------
    alias : str
        The ``papers`` table alias; empty for an unaliased table.

    Returns
    -------
    str
        The predicate, without a leading ``AND``.
    """
    p = f"{alias}." if alias else ""
    return (
        f"({not_rejected_sql(alias)} AND NOT (COALESCE({p}status, '') = 'inbox' "
        f"AND COALESCE({p}rating, 0) < {POSITIVE_RATING}))"
    )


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
        f"AND {not_rejected_sql(alias)}))"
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
_PAPER_TASTE_QUERY = (
    f"SELECT COUNT(*), TOTAL(rowid), TOTAL(COALESCE(rating, 0)), "
    f"TOTAL(rowid * COALESCE(rating, 0)), "
    f"TOTAL(CASE WHEN {taste_paper_sql('p')} THEN rowid ELSE 0 END) "
    f"FROM papers p WHERE {taste_paper_sql('p')} OR COALESCE(p.rating, 0) > 0"
)
_AUTHOR_FEEDBACK_QUERIES = (
    "SELECT COUNT(*), MAX(rowid), MAX(created_at) FROM missing_author_feedback",
    """SELECT json_group_array(json_array(author_id, openalex_id, name))
       FROM (
           SELECT fa.author_id, a.openalex_id, a.name
           FROM followed_authors fa LEFT JOIN authors a ON a.id = fa.author_id
           ORDER BY fa.author_id
       )""",
)
_EMBEDDING_MODEL_QUERY = "SELECT value FROM discovery_settings WHERE key = 'embedding_model'"


@functools.cache
def _taste_fingerprint_queries() -> tuple[str, ...]:
    """The reads of :func:`taste_state_fingerprint`, built once.

    Feedback events count only when they are verdicts: an engagement event
    (a paper opened, a link clicked) feeds no taste-derived value, so it
    must not invalidate one. The verdict predicate lives with the event
    vocabulary in ``services.feedback_substrate``, which imports this module,
    so it is read here at first use.

    Returns
    -------
    tuple of str
        One SQL query per source of taste.
    """
    from alma.services.feedback_substrate import verdict_event_sql

    return (
        _PAPER_TASTE_QUERY,
        f"SELECT COUNT(*), MAX(rowid) FROM feedback_events WHERE {verdict_event_sql()}",
        "SELECT COUNT(*), TOTAL(rowid), TOTAL(rowid * length(user_action)) "
        "FROM recommendations WHERE user_action IS NOT NULL",
        "SELECT MAX(action_at) FROM recommendations",
        *_AUTHOR_FEEDBACK_QUERIES,
        _EMBEDDING_MODEL_QUERY,
    )


#: How long a cache of a taste-derived value may lag what its fingerprint does
#: not see: the time decay of feedback (half-lives of 120 days and more, so six
#: hours move a decayed signal by less than 0.2 %) and rows rewritten in place.
#: A taste change invalidates at once; corpus growth is served late while the
#: background job rebuilds (`cached_taste_value`). It was 15 minutes, which made almost every lens refresh on a Raspberry Pi
#: rebuild the author-signal context from cold: 78.6 s there, 6-8 s on a laptop
#: (Pi run 3, 2026-11-08).
TASTE_CACHE_TTL_S = 6 * 60 * 60

#: Tables the taste-derived values read beyond the taste tables (co-authors,
#: vectors, author centroids, topics, tags). A new row moves the table's
#: MAX(rowid): one index lookup each, cheap enough for every cache read.
#: `publication_references` is left out on purpose: it is a WITHOUT ROWID table,
#: so it has no growth marker, and counting its rows (510k on a 69k-paper copy,
#: 8 ms on a laptop, far more on a Pi's SD card) on every cache read costs more
#: than it saves. References arrive in background backfills; their effect on
#: the graph-neighbourhood signals is bounded by TASTE_CACHE_TTL_S.
_CORPUS_GROWTH_TABLES = (
    "papers",
    "publication_authors",
    "publication_embeddings",
    "author_centroids",
    "authors",
    "publication_topics",
    "publication_tags",
)


def taste_state_fingerprint(conn: sqlite3.Connection) -> tuple:
    """A cheap fingerprint of the user's taste state, for caches derived from it.

    The ONE definition of "your ratings, Library, feedback and follows changed",
    so every cache of a taste-derived value (the author-signal context, the
    projected feedback signals) invalidates on the same events. It does not
    cover background corpus growth or time decay: a cache pairs it with a TTL.
    A table that does not exist yet reads as ``None``.
    """
    return _read_taste_fingerprint(conn, _taste_fingerprint_queries())


def paper_taste_fingerprint(conn: sqlite3.Connection) -> tuple:
    """Taste inputs for stable author affinity: paper membership, ratings and model."""
    return _read_taste_fingerprint(conn, (_PAPER_TASTE_QUERY, _EMBEDDING_MODEL_QUERY))


def author_feedback_fingerprint(conn: sqlite3.Connection) -> tuple:
    """Taste inputs for follow and missing-author feedback projections."""
    return _read_taste_fingerprint(conn, _AUTHOR_FEEDBACK_QUERIES)


def _read_taste_fingerprint(conn: sqlite3.Connection, queries: tuple[str, ...]) -> tuple:
    parts: list[object] = []
    for sql in queries:
        try:
            parts.append(tuple(conn.execute(sql).fetchone() or ()))
        except sqlite3.OperationalError as exc:
            # A table that does not exist yet fingerprints as None; any other
            # store error raises, so no cache is kept on a read that failed.
            if not is_missing_table(exc):
                raise
            parts.append(None)
    return tuple(parts)


def taste_inputs_stamp(conn: sqlite3.Connection) -> tuple[tuple, tuple]:
    """``(taste, corpus)`` fingerprints for a job that WRITES a taste-derived value.

    The cached values go through :func:`cached_taste_value`; a writer of a
    stored taste-derived column (the Library signal job,
    ``paper_signal.refresh_library_signal``) reads the same two fingerprints
    here to decide whether its inputs moved, so "what counts as a taste change"
    keeps one definition.
    """
    return taste_state_fingerprint(conn), corpus_growth_fingerprint(conn)


def corpus_growth_fingerprint(conn: sqlite3.Connection) -> tuple:
    """MAX(rowid) of every corpus table a taste-derived value reads.

    Moves when the corpus grows (a Feed refresh, an import, new references or
    vectors), not when a row is enriched in place. A table that does not exist
    yet reads as ``None``.
    """
    parts: list[object] = []
    for table in _CORPUS_GROWTH_TABLES:
        try:
            parts.append(conn.execute(f"SELECT MAX(rowid) FROM {table}").fetchone()[0])
        except sqlite3.OperationalError as exc:
            # A table that does not exist yet fingerprints as None; any other
            # store error raises, so no cache is kept on a read that failed.
            if not is_missing_table(exc):
                raise
            parts.append(None)
    return tuple(parts)


#: Who rebuilds the taste caches in the background when a read found one older
#: than the corpus (the scheduler registers its warm job at start). None in a
#: process without a scheduler: a stale read then rebuilds in place.
_taste_warm_requester: Callable[[], None] | None = None


def set_taste_warm_requester(requester: Callable[[], None] | None) -> None:
    """Register the callable that has the taste caches rebuilt in the background."""
    global _taste_warm_requester
    _taste_warm_requester = requester


def cached_taste_value(
    conn: sqlite3.Connection,
    name: str,
    build,
    *,
    key: tuple = (),
    inputs_stamp=None,
    taste_stamp=taste_state_fingerprint,
    heavy: bool = False,
):
    """The one way to cache a value derived from the user's taste and the corpus.

    Process-wide (``core.derived_cache.DERIVED``), one build at a time. ``key``
    separates variants of one value (a limit, a walk's parameters) and is what
    the value is built from: ``build(conn, *key)``. The author-signal context,
    the discovery author affinity, the projected paper signals, the
    personalised PageRank walks and the author suggestion rails all go through
    here, so they invalidate on the same events: a **taste change**
    (:func:`taste_state_fingerprint`: ratings, Library, feedback, follows),
    **corpus growth** (:func:`corpus_growth_fingerprint`), ``inputs_stamp(conn)``
    (what the value reads beyond taste and growth) and ``TASTE_CACHE_TTL_S``.

    Once a value was built, a read returns it at once even when one of these
    moved (stale-while-revalidate): the cache records the value for the
    background job (``author_signal.warm_taste_caches``), which rebuilds every
    value a read was served stale, whoever read it, once per value. Only the
    first read of a value never built builds it. A caller that must see your
    own last action (a refresh that stores rankings) reads inside
    ``DERIVED.fresh()``: a taste change or an ended TTL then rebuilds in that
    read, and only corpus growth and ``inputs_stamp`` are served late. In a
    process without the background job (no scheduler), every read rebuilds
    what moved.

    ``build`` and ``inputs_stamp`` take the connection they run on and close
    over nothing (checked here, so misuse fails on the first read). A builder
    that reads only part of taste may supply the corresponding taste_stamp,
    with the same connection-free contract. The job re-reads the value on its
    own connection with the same functions. A
    function holding the stale read's request connection would reuse a
    connection that is closed by then or owned by another thread.

    ``heavy`` is accepted and unused; it goes when its last callers
    (`author_signal`) stop passing it.
    """
    from alma.core.derived_cache import DERIVED, Revalidation, database_key

    _require_connection_free(build, name, "build")
    if inputs_stamp is not None:
        _require_connection_free(inputs_stamp, name, "inputs_stamp")
    _require_connection_free(taste_stamp, name, "taste_stamp")
    database = database_key(conn)
    requester = _taste_warm_requester
    return DERIVED.get(
        (name, *key, database),
        fingerprint=lambda: taste_stamp(conn),
        soft_fingerprint=lambda: (corpus_growth_fingerprint(conn), inputs_stamp(conn) if inputs_stamp else None),
        revalidate=None
        if requester is None
        else Revalidation(
            database=database,
            rebuild=functools.partial(_reread_taste_value, name, build, key, inputs_stamp, taste_stamp),
            request=requester,
        ),
        build=lambda: build(conn, *key),
        ttl_s=TASTE_CACHE_TTL_S,
    )


def _reread_taste_value(name: str, build, key: tuple, inputs_stamp, taste_stamp, conn: sqlite3.Connection):
    """Read one taste value again on ``conn`` (the warm job's): its rebuild when it is stale."""
    return cached_taste_value(conn, name, build, key=key, inputs_stamp=inputs_stamp, taste_stamp=taste_stamp)


def _require_connection_free(func, name: str, role: str) -> None:
    """Refuse a taste-value function that carries state of its own (see `cached_taste_value`).

    A plain function (``def`` or ``lambda``) that closes over nothing and has no
    connection as a default value: everything it needs comes in its arguments.
    A closure, a ``functools.partial`` or a bound method could hold the request
    connection the background rebuild must not reuse.
    """
    defaults = (
        (*(func.__defaults__ or ()), *((func.__kwdefaults__ or {}).values())) if inspect.isfunction(func) else ()
    )
    if (
        not inspect.isfunction(func)
        or func.__closure__
        or any(isinstance(value, sqlite3.Connection) for value in defaults)
    ):
        raise TypeError(
            f"cached taste value {name!r}: {role} must be a plain function of the connection "
            f"(and the key) that closes over nothing; got {func!r}"
        )


def unjudged_candidate_sql(alias: str = "p") -> str:
    """SQL predicate for papers Discovery may still propose.

    Not saved, not hidden, and not already rated up: a paper you Liked is a
    verdict given, and proposing it again would have its own signal lift it.
    """
    p = f"{alias}." if alias else ""
    return (
        f"COALESCE({p}status, '') <> 'library' AND {not_rejected_sql(alias)} "
        f"AND COALESCE({p}rating, 0) < {POSITIVE_RATING}"
    )


def admissible_candidate_sql(alias: str = "p", *, collection_lens: bool) -> str:
    """SQL predicate for papers a lens deck may show, by their own lifecycle state.

    The ONE deck admission rule, applied by every lane before its LIMIT or
    slice so a budget slot never goes to a paper the deck would drop, and read
    by the deck's own admission loop through :func:`is_admissible_candidate`
    (task 127 finding 5). A rejected paper is never shown (D3). A collection
    lens keeps Library papers, so you can file them into its collection; a
    paper outside the Library is shown only while it is unjudged: not on the
    reading list and not rated up (D6). Every other lens shows only unjudged
    papers outside the Library. Membership of the lens's own collection is a
    per-lens join and stays in the admission loop.

    Parameters
    ----------
    alias : str
        The ``papers`` table alias; empty for an unaliased table.
    collection_lens : bool
        True for a collection lens.

    Returns
    -------
    str
        The predicate, without a leading ``AND``.
    """
    p = f"{alias}." if alias else ""
    # Unjudged: no reading-list state and no 4-5 rating.
    unjudged = (
        f"COALESCE(TRIM({p}reading_status), '') = '' "
        f"AND COALESCE({p}rating, 0) < {POSITIVE_RATING}"
    )
    if collection_lens:
        return (
            f"({not_rejected_sql(alias)} "
            f"AND (COALESCE({p}status, '') = 'library' OR ({unjudged})))"
        )
    return f"({unjudged_candidate_sql(alias)} AND {unjudged})"


def is_admissible_candidate(
    status: str | None,
    rating: int | None,
    reading_status: str | None,
    *,
    collection_lens: bool,
) -> bool:
    """The rule of :func:`admissible_candidate_sql` for one row already read.

    Parameters
    ----------
    status : str or None
        The paper's ``status``.
    rating : int or None
        The paper's ``rating``.
    reading_status : str or None
        The paper's ``reading_status``.
    collection_lens : bool
        True for a collection lens.

    Returns
    -------
    bool
        True when the deck may show the paper.
    """
    # Same reading of NULL as the SQL: COALESCE to '' and 0.
    state = status or ""
    if state in ("dismissed", "removed"):
        return False
    unjudged = not (reading_status or "").strip() and int(rating or 0) < POSITIVE_RATING
    if collection_lens:
        return state == "library" or unjudged
    return state != "library" and unjudged


def inadmissible_paper_ids_sql(*, collection_lens: bool) -> str:
    """Subquery naming the papers no lane may spend a slot on.

    Rows the deck would drop (:func:`admissible_candidate_sql`) and
    subordinate rows (:func:`standalone_paper_sql`). Lanes exclude with
    ``column NOT IN (...)``: the excluded rows are the few Library, judged and
    subordinate ones, so SQLite keeps its index plan on the large tables (the
    lesson of :func:`standalone_citer_sql`).

    Parameters
    ----------
    collection_lens : bool
        True for a collection lens.

    Returns
    -------
    str
        A ``SELECT`` of paper ids, without parentheses.
    """
    return (
        "SELECT xp.id FROM papers xp WHERE NOT ("
        f"{admissible_candidate_sql('xp', collection_lens=collection_lens)} "
        f"AND {standalone_paper_sql('xp')})"
    )


def inadmissible_work_ids_sql(*, collection_lens: bool) -> str:
    """Subquery naming, as integer OpenAlex work ids, the corpus works no lane may propose.

    The same rows as :func:`inadmissible_paper_ids_sql`, keyed the way
    ``publication_references.referenced_work_id`` stores a work (``W123`` is
    ``123``). A work with no corpus row is not named: it may still be a
    frontier lead.

    Parameters
    ----------
    collection_lens : bool
        True for a collection lens.

    Returns
    -------
    str
        A ``SELECT`` of integer work ids, without parentheses.
    """
    return (
        "SELECT CAST(SUBSTR(xw.openalex_id, 2) AS INTEGER) FROM papers xw "
        "WHERE xw.openalex_id GLOB 'W[0-9]*' AND NOT ("
        f"{admissible_candidate_sql('xw', collection_lens=collection_lens)} "
        f"AND {standalone_paper_sql('xw')})"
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
    # PRAGMA table_info lists no columns for a table that does not exist, so
    # the only error left is a store that cannot answer, and that raises.
    columns = {str(row[1]) for row in conn.execute(f"PRAGMA table_info({table})")}
    required = {"canonical_paper_id", "parent_paper_id", "component_type"}
    clause = standalone_paper_sql(alias) if required.issubset(columns) else "1=1"
    return f" AND {clause}" if leading_and else clause
