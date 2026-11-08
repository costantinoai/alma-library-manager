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
the soft part moved and the caller passes ``on_stale``, the current value is
returned at once and ``on_stale()`` asks for a rebuild in the background
(stale-while-revalidate). That rebuild runs inside :meth:`DerivedCache.strict`,
where a soft change rebuilds like any other. Without ``on_stale`` (no one to
rebuild in the background) a soft change rebuilds in place.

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
import threading
import time
from collections.abc import Callable, Hashable, Iterator
from dataclasses import dataclass
from typing import Any, Generic, TypeVar

T = TypeVar("T")

#: True inside :meth:`DerivedCache.strict`: no value is served stale.
_STRICT: contextvars.ContextVar[bool] = contextvars.ContextVar("derived_cache_strict", default=False)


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
        self._locks: dict[Hashable, threading.Lock] = {}
        self._guard = threading.Lock()
        self.builds = 0  # how many builds ran; read by tests and diagnostics

    def _lock_for(self, key: Hashable) -> threading.Lock:
        with self._guard:
            lock = self._locks.get(key)
            if lock is None:
                lock = self._locks[key] = threading.Lock()
            return lock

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
        on_stale: Callable[[], None] | None = None,
    ) -> T:
        """Return the value for ``key``, building it at most once at a time.

        ``fingerprint`` (and ``soft_fingerprint``) run on every call and must be
        cheap. ``build`` runs only on a miss, under the key's lock; a caller
        that waited on that lock re-checks and takes the value the other thread
        just built. When only ``soft_fingerprint`` moved, ``on_stale`` is given
        and this is not a :meth:`strict` read, the current value is returned
        without waiting and ``on_stale()`` is called to have it rebuilt in the
        background.
        """
        current = fingerprint()
        soft = soft_fingerprint() if soft_fingerprint is not None else None
        entry = self._fresh(key, current, ttl_s)
        if entry is not None:
            if entry.soft == soft:
                return entry.value
            if on_stale is not None and not _STRICT.get():
                on_stale()
                return entry.value
        with self._lock_for(key):
            entry = self._fresh(key, current, ttl_s)
            if entry is not None and entry.soft == soft:
                return entry.value
            value = build()
            self.builds += 1
            self._entries[key] = _Entry(fingerprint=current, soft=soft, built_at=time.monotonic(), value=value)
            return value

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

    def invalidate(self, key: Hashable) -> None:
        """Forget one value: the next ``get`` rebuilds it (an explicit recheck)."""
        with self._guard:
            self._entries.pop(key, None)

    def clear(self) -> None:
        """Forget every value (tests, or after a restore swapped the database)."""
        with self._guard:
            self._entries.clear()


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
