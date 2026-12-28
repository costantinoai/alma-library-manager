"""Process-local cache for values derived from the database: one build at a time.

Some inputs are expensive to derive and identical for every caller until the
data behind them changes: the author-signal context and the projected feedback
signals behind every preference profile cost seconds on a laptop and minutes
on a Raspberry Pi, and search, feed scoring, lens refresh and the Authors page
each rebuilt them per request, sometimes two at the same time (task 100).

:class:`DerivedCache` keeps one value per key and rebuilds it only when

- its **fingerprint** changes: a cheap read the caller supplies that moves
  whenever the data the value depends on moves, or
- its **TTL** ends: a bound on staleness for the inputs a fingerprint does not
  cover (time decay, background enrichment).

A caller that passes a :class:`Revalidation` (someone rebuilds in the
background) gets **stale-while-revalidate**: once a value was built, a read
returns it at once whatever moved, records the key with its revalidation and
wakes the background job, which calls :meth:`DerivedCache.rebuild_pending` on
its own connection. That rebuilds exactly the values reads were served stale,
inside :meth:`DerivedCache.strict`, once per key however many reads asked. The
cache's record is the one list of what needs a rebuild: the job keeps no list
of its own that could miss a value. Only a value never built is built by the
read itself. Without a revalidation, a read rebuilds in place.

Three read modes:

- the default, above: any value already built is served;
- :meth:`DerivedCache.fresh`: for a caller that must see the latest taste (a
  refresh that stores rankings): a change of the **fingerprint** or an ended
  TTL rebuilds in the read; a change of the **soft fingerprint** alone (inputs
  whose change can be served late, such as corpus growth) is still served
  stale. Every build reads its own inputs this way;
- :meth:`DerivedCache.strict`: any change rebuilds (the background job).

Builds are **single-flight**: while one thread builds a key, every other caller
of that key waits for that build and then takes its result, instead of
starting a second copy of the same work.

It never writes and holds no database lock: ``fingerprint`` and ``build`` are
reads on the caller's own connection. The cache lives in memory, so a restart
starts cold, which is correct: nothing here is a source of truth.
"""

from __future__ import annotations

import contextlib
import contextvars
import logging
import threading
import time
from collections.abc import Callable, Hashable, Iterator
from dataclasses import dataclass
from typing import Any, Generic, TypeVar

from alma.core import make_way

logger = logging.getLogger(__name__)

#: A build slower than this logs who waited for it and why it ran (117: the
#: Authors page opened slowly while jobs ran; the log names the reason).
_SLOW_BUILD_LOG_S = 1.0

T = TypeVar("T")

#: True inside :meth:`DerivedCache.strict`: no value is served stale.
_STRICT: contextvars.ContextVar[bool] = contextvars.ContextVar("derived_cache_strict", default=False)
#: True inside :meth:`DerivedCache.fresh` and inside every build: a moved
#: fingerprint or an ended TTL rebuilds; only a soft change is served stale.
_FRESH: contextvars.ContextVar[bool] = contextvars.ContextVar("derived_cache_fresh", default=False)


@dataclass(frozen=True)
class Revalidation:
    """How a value served stale is rebuilt later, by the background job.

    ``database`` is the database the stale read used (:func:`database_key`);
    only a job reading that database rebuilds it. ``rebuild(conn)`` re-reads
    the value on the JOB's connection: it takes the connection as its argument
    and holds none of its own, so the request connection the stale read used
    (closed by then, or owned by another thread) is never touched again.
    ``request()`` wakes the background job.
    """

    database: str
    rebuild: Callable[[Any], object]
    request: Callable[[], None]


@dataclass
class _Entry(Generic[T]):
    fingerprint: Hashable
    soft: Hashable
    built_at: float
    value: T


class DerivedCache:
    """One cached value per key, rebuilt on a fingerprint change or after a TTL."""

    def __init__(self) -> None:
        self._entries: dict[Hashable, _Entry[Any]] = {}
        #: Keys a read was served stale, with how to rebuild each (see `get`).
        self._pending: dict[Hashable, Revalidation] = {}
        self._locks: dict[Hashable, threading.Lock] = {}
        self._guard = threading.Lock()
        self.builds = 0  # how many builds ran; read by tests and diagnostics

    def _lock_for(self, key: Hashable) -> threading.Lock:
        with self._guard:
            lock = self._locks.get(key)
            if lock is None:
                lock = self._locks[key] = threading.Lock()
            return lock

    def _why_build(self, key: Hashable, fingerprint: Hashable, soft: Hashable, ttl_s: float) -> str:
        """Why ``key`` is being built: no value yet, expired, or which fingerprint part moved."""
        entry = self._entries.get(key)
        if entry is None:
            return "no value yet"
        if entry.fingerprint != fingerprint:
            if isinstance(fingerprint, tuple) and isinstance(entry.fingerprint, tuple):
                moved = [i for i, (a, b) in enumerate(zip(entry.fingerprint, fingerprint)) if a != b]
                return f"hard fingerprint moved (parts {moved})"
            return "hard fingerprint moved"
        if time.monotonic() - entry.built_at >= ttl_s:
            return "expired"
        if entry.soft != soft:
            return "soft fingerprint moved (strict read)"
        return "unknown"

    def _fresh(self, key: Hashable, fingerprint: Hashable, ttl_s: float) -> _Entry[Any] | None:
        entry = self._entries.get(key)
        if entry is None or entry.fingerprint != fingerprint:
            return None
        if time.monotonic() - entry.built_at >= ttl_s:
            return None
        return entry

    def get(
        self,
        key: Hashable,
        *,
        fingerprint: Callable[[], Hashable],
        build: Callable[[], T],
        ttl_s: float,
        soft_fingerprint: Callable[[], Hashable] | None = None,
        revalidate: Revalidation | None = None,
    ) -> T:
        """Return the value for ``key``, building it at most once at a time.

        ``fingerprint`` (and ``soft_fingerprint``) run on every call and must be
        cheap. ``build`` runs only on a miss, under the key's lock; a caller
        that waited on that lock re-checks and takes the value the other thread
        just built.

        With ``revalidate`` and outside :meth:`strict`, a value already built is
        returned without waiting when it is stale (any change; inside
        :meth:`fresh`, only a soft change): the key is recorded with
        ``revalidate`` (what :meth:`rebuild_pending` rebuilds) and
        ``revalidate.request()`` wakes the background job. A value is served
        stale only with its rebuild recorded.
        """
        current = fingerprint()
        soft = soft_fingerprint() if soft_fingerprint is not None else None
        entry = self._fresh(key, current, ttl_s)
        if entry is not None and entry.soft == soft:
            return entry.value
        if revalidate is not None and not _STRICT.get():
            # Serve the value already built and leave the rebuild to the background
            # job. A fresh read takes it only when just the soft part moved; a value
            # never built falls through and is built here.
            built = self._entries.get(key)
            if built is not None and (entry is not None or not _FRESH.get()):
                with self._guard:
                    self._pending[key] = revalidate
                revalidate.request()
                return built.value
        asked = time.monotonic()
        with self._lock_for(key):
            # Taste may have moved while this caller queued behind a slow
            # build. Use the state it can read now, never the queued stamp.
            current = fingerprint()
            soft = soft_fingerprint() if soft_fingerprint is not None else None
            entry = self._fresh(key, current, ttl_s)
            if entry is not None and entry.soft == soft:
                return entry.value
            reason = self._why_build(key, current, soft, ttl_s)
            started = time.monotonic()
            # A read may take an old value only for what it reads itself: inside
            # a build, nested reads are fresh, or the new value would be built
            # from stale inputs and stored as current.
            fresh_token = _FRESH.set(True)
            try:
                value = build()
            finally:
                _FRESH.reset(fresh_token)
            self.builds += 1
            took = time.monotonic() - started
            if took > _SLOW_BUILD_LOG_S:
                logger.warning(
                    "derived value %s built in %.0fms on thread %s (waited %.0fms for its lock): %s",
                    key[0] if isinstance(key, tuple) and key else key,
                    took * 1000,
                    threading.current_thread().name,
                    (started - asked) * 1000,
                    reason,
                )
            with self._guard:
                self._entries[key] = _Entry(fingerprint=current, soft=soft, built_at=time.monotonic(), value=value)
                # Rebuilt here: a background rebuild asked for earlier is done.
                self._pending.pop(key, None)
            return value

    def rebuild_pending(self, conn, *, passes: int = 2) -> int:
        """Rebuild, on ``conn``, every value of its database a read was served stale.

        The background job a stale read woke calls this with its OWN
        connection. Each recorded value is re-read inside :meth:`strict`, so a
        stale one is rebuilt; one rebuilt in the meantime costs only its
        fingerprints. Returns how many builds ran.

        A read served stale while this runs is recorded like any other. The
        scheduler drops the wake-up such a read sends to a job that is still
        running (``max_instances=1``), so a second pass takes what arrived
        during the first (release audit 7d, n9). What arrives after that stays
        recorded for the job's next run. A rebuild that raises is logged at
        WARNING and stays recorded: its old value is still served, and the next
        run retries it. The others still run, then the first failure is raised
        so the job ends ``failed``.
        """
        database = database_key(conn)
        before = self.builds
        failed: dict[Hashable, BaseException] = {}
        for _ in range(max(1, int(passes))):
            with self._guard:
                todo = [key for key, r in self._pending.items() if r.database == database and key not in failed]
            if not todo:
                break
            with self.strict():
                for key in todo:
                    # The job may stop here for a lens refresh: what is not rebuilt
                    # yet is still recorded.
                    make_way.stop_point()
                    # Take ownership of the record: a read served stale from now on
                    # records its key again, for the next pass or run.
                    with self._guard:
                        revalidation = self._pending.pop(key, None)
                    if revalidation is None:  # a read rebuilt it meanwhile
                        continue
                    try:
                        revalidation.rebuild(conn)
                    except Exception as exc:  # re-raised below, after the others ran
                        logger.warning(
                            "cached value %s could not be rebuilt; its old value is served "
                            "until a later run: %s",
                            key[0] if isinstance(key, tuple) and key else key,
                            exc,
                        )
                        failed[key] = exc
                        with self._guard:
                            self._pending.setdefault(key, revalidation)
        if failed:
            first = next(iter(failed.values()))
            raise RuntimeError(
                f"{len(failed)} cached value(s) could not be rebuilt: "
                + ", ".join(str(key[0] if isinstance(key, tuple) and key else key) for key in failed)
            ) from first
        return self.builds - before

    @staticmethod
    @contextlib.contextmanager
    def strict() -> Iterator[None]:
        """Within this block every ``get`` rebuilds on any change, soft or not.

        The background rebuild a stale read asked for runs here, so it replaces
        the stale value instead of reading it back.
        """
        token = _STRICT.set(True)
        try:
            yield
        finally:
            _STRICT.reset(token)

    @staticmethod
    @contextlib.contextmanager
    def fresh() -> Iterator[None]:
        """Within this block a moved fingerprint or an ended TTL rebuilds in the read.

        For a caller that must see the latest taste, such as a refresh that
        stores rankings: your own last action counts in it. Corpus growth (the
        soft fingerprint) is still served stale and rebuilt in the background.
        Also usable as a decorator. :meth:`strict` overrides it.
        """
        token = _FRESH.set(True)
        try:
            yield
        finally:
            _FRESH.reset(token)

    def built_at(self, key: Hashable) -> float | None:
        """When the value under ``key`` was last built (monotonic), or None.

        A stamp for a reader that copies the value elsewhere (Health counts the
        suggestion rail): when the stamp moves, its copy is stale.
        """
        with self._guard:
            entry = self._entries.get(key)
        return entry.built_at if entry is not None else None

    def invalidate(self, key: Hashable) -> None:
        """Forget one value: the next ``get`` rebuilds it (an explicit recheck)."""
        with self._guard:
            self._entries.pop(key, None)
            self._pending.pop(key, None)

    def clear(self) -> None:
        """Forget every value (tests, or after a restore swapped the database)."""
        with self._guard:
            self._entries.clear()
            self._pending.clear()


def database_key(conn) -> str:
    """The file behind ``conn``'s main database: part of every cache key.

    One process can hold several databases (tests, a restore that swaps the
    file), and a value derived from one must never answer for another.
    """
    for row in conn.execute("PRAGMA database_list").fetchall():
        if str(row[1]) == "main" and row[2]:
            return str(row[2])
    # An in-memory database belongs to its one connection.
    return f":memory:#{id(conn)}"


#: The one process-wide instance. Keys are ``(name, database_key(conn))``.
DERIVED = DerivedCache()
