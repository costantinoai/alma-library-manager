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

A caller may split off a **soft fingerprint**: inputs whose change can be
served late (the taste caches use it for background corpus growth). When only
the soft part moved and the caller passes a :class:`Revalidation`, the current
value is returned at once (stale-while-revalidate): the cache records the key
with its revalidation and wakes the background job, which calls
:meth:`DerivedCache.rebuild_pending` on its own connection. That rebuilds
exactly the values reads were served stale, inside :meth:`DerivedCache.strict`,
where a soft change rebuilds like any other. The cache's record is the one list
of what needs a rebuild: the job keeps no list of its own that could miss a
value (release audit 7d, N1: PPR walks and suggestion rails at other limits
were served stale for up to 6 h). Without a revalidation (no one to rebuild in
the background) a soft change rebuilds in place.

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

logger = logging.getLogger(__name__)

#: A build slower than this logs who waited for it and why it ran (117: the
#: Authors page opened slowly while jobs ran; the log names the reason).
_SLOW_BUILD_LOG_S = 1.0

T = TypeVar("T")

#: True inside :meth:`DerivedCache.strict`: no value is served stale.
_STRICT: contextvars.ContextVar[bool] = contextvars.ContextVar("derived_cache_strict", default=False)
#: True inside :meth:`DerivedCache.page_read`: any value already built is served,
#: whatever moved, and its rebuild goes to the background job.
_PAGE_READ: contextvars.ContextVar[bool] = contextvars.ContextVar("derived_cache_page_read", default=False)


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
        rebuild_budget_s: float | None = None,
    ) -> T:
        """Return the value for ``key``, building it at most once at a time.

        ``fingerprint`` (and ``soft_fingerprint``) run on every call and must be
        cheap. ``build`` runs only on a miss, under the key's lock; a caller
        that waited on that lock re-checks and takes the value the other thread
        just built. When only ``soft_fingerprint`` moved, ``revalidate`` is
        given and this is not a :meth:`strict` read, the current value is
        returned without waiting: the key is recorded with ``revalidate`` (what
        :meth:`rebuild_pending` rebuilds) and ``revalidate.request()`` wakes the
        background job. A value is served stale only with its rebuild recorded.
        """
        current = fingerprint()
        soft = soft_fingerprint() if soft_fingerprint is not None else None
        entry = self._fresh(key, current, ttl_s)
        if entry is None and rebuild_budget_s and revalidate is not None:
            # Rebuild budget (light mode, heavy values): a value built less than
            # `rebuild_budget_s` ago is served after a taste change, also to the
            # warm job, and stays recorded until the budget has passed. On a
            # Raspberry Pi each rebuild took 1-5 min and every rating started one
            # (117 Pi runs 4-5).
            built = self._entries.get(key)
            if built is not None and time.monotonic() - built.built_at < rebuild_budget_s:
                with self._guard:
                    self._pending[key] = revalidate
                if not _STRICT.get():
                    revalidate.request()
                return built.value
        if entry is None and revalidate is not None and _PAGE_READ.get() and not _STRICT.get():
            # A page read takes the value already built, even after a taste change or
            # its TTL: rebuilding it here kept the Authors page 1-5 min on a Pi (117
            # run 3). The background job rebuilds it; only a first build waits.
            built = self._entries.get(key)
            if built is not None:
                with self._guard:
                    self._pending[key] = revalidate
                revalidate.request()
                return built.value
        if entry is not None:
            if entry.soft == soft:
                return entry.value
            if revalidate is not None and not _STRICT.get():
                with self._guard:
                    self._pending[key] = revalidate
                revalidate.request()
                return entry.value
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
            # A page read may take an old value only for what it reads itself:
            # inside a build, nested reads rebuild what moved, or the new value
            # would be built from stale inputs and stored as current.
            page_token = _PAGE_READ.set(False)
            try:
                value = build()
            finally:
                _PAGE_READ.reset(page_token)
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
        recorded for the job's next run. A rebuild that raises stays recorded
        too (retried on the next run, never served as current); the others
        still run, then the first failure is raised so the job ends ``failed``.
        """
        database = database_key(conn)
        before = self.builds
        failed: dict[Hashable, BaseException] = {}
        for _ in range(max(1, int(passes))):
            # Take ownership of this database's records: a read served stale
            # from now on records its key again, for the next pass or run.
            with self._guard:
                todo = [
                    (key, self._pending.pop(key))
                    for key in list(self._pending)
                    if self._pending[key].database == database and key not in failed
                ]
            if not todo:
                break
            with self.strict():
                for key, revalidation in todo:
                    try:
                        revalidation.rebuild(conn)
                    except Exception as exc:  # noqa: BLE001 - re-raised after the others ran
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
    def page_read() -> Iterator[None]:
        """Within this block a value already built is served whatever moved.

        For page reads (the Authors page): a taste change or an expired TTL
        asks the background job for the rebuild instead of building in the
        request. Refreshes and scoring stay outside it, so your own action still
        counts in the next refresh. Ignored inside :meth:`strict`.
        """
        token = _PAGE_READ.set(True)
        try:
            yield
        finally:
            _PAGE_READ.reset(token)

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
