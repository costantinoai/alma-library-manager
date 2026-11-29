"""Pacing and rate signals per (source, API key), shared by every ALMa process here.

One key is one budget at the provider, whichever caller spends it: a Feed lane,
an import, the ingest of an author's history, a CLI script in another process.
So the next free request slot, the cooldown the provider asked for and its last
rate signal live in ONE small JSON file per (source, key fingerprint), under
:func:`pacing_dir`. Every read or change holds an exclusive ``fcntl`` lock on
that file, and a thread lock beside it. A lock is held for a read and a write,
never for a wait: the caller sleeps after it is released, under its own
deadline, and never inside a database transaction (the transport holds none).

The only user is ``core.http_sources.SourceHttpClient``: it reserves a slot
before every attempt (:meth:`KeyPacer.reserve`) and reports what the provider
said about its limits (:meth:`KeyPacer.note_signal`). So one 429 slows every
caller of that key, in this process and in the others on this machine.

The key itself is never stored: a fingerprint is the first 8 hex digits of the
SHA-256 of the credentials a request carried, or ``nokey``.

When the directory cannot be written, a pacer keeps its state in memory and
logs one error: pacing still holds inside this process, and the log says that
other processes no longer see it.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import tempfile
import threading
import time
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import requests

try:  # POSIX; elsewhere the pacing holds per process only
    import fcntl
except ImportError:  # pragma: no cover - Windows
    fcntl = None  # type: ignore[assignment]

logger = logging.getLogger(__name__)

#: Point every ALMa process that shares a key at one directory.
PACING_DIR_ENV = "ALMA_PACING_DIR"
NO_KEY = "nokey"

_locks: dict[str, threading.Lock] = {}
_memory: dict[str, dict[str, Any]] = {}
_registry_lock = threading.Lock()


class ProviderCoolingDownError(requests.exceptions.HTTPError):
    """The provider asked this key to pause longer than a request may wait.

    Raised BEFORE a request is sent: nothing left, so no call-ledger row. It is
    an ``HTTPError`` whose ``response`` is a stand-in 429 that carries the
    remaining wait as ``Retry-After``, so every caller reads it the way it
    reads the provider's own 429: rate limited, ask again after the clock
    (``fetch_outcome.failure_kind`` says ``rate_limited``).
    """

    def __init__(self, message: str = "", *args: Any, retry_after_seconds: float | None = None, **kwargs: Any) -> None:
        response = kwargs.pop("response", None)
        if response is None and retry_after_seconds is not None:
            response = requests.Response()
            response.status_code = 429
            response.reason = "Cooling down (no request sent)"
            response._content = b""
            response.headers["Retry-After"] = str(max(1, int(retry_after_seconds + 0.999)))
        super().__init__(message, *args, response=response, **kwargs)
        self.retry_after_seconds = retry_after_seconds


def pacing_dir() -> Path:
    """Where the pacing files live: ``$ALMA_PACING_DIR``, else one per user on this machine."""
    raw = os.getenv(PACING_DIR_ENV, "").strip()
    if raw:
        return Path(raw)
    uid = os.getuid() if hasattr(os, "getuid") else "user"
    return Path(tempfile.gettempdir()) / f"alma-pacing-{uid}"


def key_fingerprint(credentials: Iterable[str]) -> str:
    """``sha256(credentials)[:8]`` of what a request sent as its key, or ``nokey``."""
    values = sorted({str(c) for c in credentials if c})
    if not values:
        return NO_KEY
    return hashlib.sha256("\n".join(values).encode("utf-8")).hexdigest()[:8]


def _num(state: dict[str, Any], name: str) -> float:
    try:
        return float(state.get(name) or 0.0)
    except (TypeError, ValueError):
        return 0.0


class KeyPacer:
    """The shared next slot, cooldown and last signal of one (source, key)."""

    def __init__(self, source: str, fingerprint: str, directory: Path | None = None) -> None:
        self.source = source
        self.fingerprint = fingerprint
        self.path = (directory or pacing_dir()) / f"{source}.{fingerprint}.json"
        with _registry_lock:
            self._lock = _locks.setdefault(str(self.path), threading.Lock())

    @contextmanager
    def _state(self) -> Iterator[dict[str, Any]]:
        """The state under both locks; what the block leaves is written back."""
        with self._lock:
            key = str(self.path)
            if key in _memory:
                yield _memory[key]
                return
            try:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                handle = open(self.path, "a+", encoding="utf-8")
            except OSError as exc:
                logger.error(
                    "Provider pacing for %s cannot use %s (%s): pacing holds in this process only",
                    self.source, self.path, exc,
                )
                _memory[key] = {}
                yield _memory[key]
                return
            with handle:
                if fcntl is not None:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
                try:
                    handle.seek(0)
                    raw = handle.read()
                    try:
                        state = json.loads(raw) if raw.strip() else {}
                    except ValueError:
                        logger.warning("Provider pacing file %s was unreadable; starting it again", self.path)
                        state = {}
                    if not isinstance(state, dict):
                        state = {}
                    before = json.dumps(state, sort_keys=True)
                    yield state
                    if json.dumps(state, sort_keys=True) != before:
                        handle.seek(0)
                        handle.truncate()
                        handle.write(json.dumps(state, separators=(",", ":")))
                        handle.flush()
                finally:
                    if fcntl is not None:
                        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

    def reserve(
        self,
        interval: float,
        *,
        budget: float | None = None,
        max_cooldown: float | None = None,
        daily_cap: int | None = None,
    ) -> float:
        """Take the next slot for this key; return how long to wait for it (sleep AFTER this returns).

        The slot is the later of now, the key's next free slot and any cooldown
        the provider asked for. Inside a floor window (a 429 with no
        Retry-After) the step to the following slot is at least the floor.

        Three explicit refusals, all before a slot is taken (the queue does not
        move): a cooldown longer than ``max_cooldown`` raises
        :class:`ProviderCoolingDownError`; a slot that comes after the caller's
        remaining ``budget`` raises ``HttpDeadlineExceededError``; with
        ``daily_cap``, the request past that many slots this UTC day raises
        :class:`ProviderCoolingDownError` with the wait until the next UTC
        midnight, and the key cools down until then (``cooling_down`` is True),
        so every caller of the key, in any process here, is refused unsent.
        """
        from alma.core.http_deadline import HttpDeadlineExceededError

        capped_for: float | None = None
        with self._state() as state:
            now = time.time()
            if daily_cap is not None:
                # One read and one change under the lock: two callers at the
                # cap cannot both pass it.
                day = time.strftime("%Y-%m-%d", time.gmtime(now))
                if state.get("day") != day:
                    state["day"] = day
                    state["day_count"] = 0
                if int(state.get("day_count") or 0) >= int(daily_cap):
                    capped_for = 86400.0 - (now % 86400.0)  # to the next 00:00 UTC
                    state["cooldown_until"] = max(_num(state, "cooldown_until"), now + capped_for)
            if capped_for is None:
                cooldown_until = _num(state, "cooldown_until")
                if max_cooldown is not None and cooldown_until - now > max_cooldown:
                    wait = cooldown_until - now
                    raise ProviderCoolingDownError(
                        f"{self.source} asked for a pause of {wait:.0f} s more on this key; nothing was sent",
                        retry_after_seconds=wait,
                    )
                slot = max(now, _num(state, "next_at"), cooldown_until)
                if budget is not None and slot - now >= budget:
                    raise HttpDeadlineExceededError(f"{self.source}: the next request slot comes after the deadline")
                step = max(0.0, float(interval))
                if _num(state, "floor_until") > now:
                    step = max(step, _num(state, "floor_seconds"))
                state["next_at"] = slot + step
                if daily_cap is not None:
                    state["day_count"] = int(state.get("day_count") or 0) + 1
        if capped_for is not None:
            # Raised after the state block, so the cooldown set above is written.
            raise ProviderCoolingDownError(
                f"{self.source}: {daily_cap} requests sent today (UTC) on this key, the daily cap; "
                "nothing was sent",
                retry_after_seconds=capped_for,
            )
        return max(0.0, slot - now)

    def note_signal(
        self,
        *,
        status: int | None,
        retry_after_seconds: float | None = None,
        floor_seconds: float = 0.0,
        floor_window_seconds: float = 0.0,
    ) -> None:
        """Record a rate signal and the pause every caller of this key must keep.

        ``retry_after_seconds`` (the provider's ``Retry-After``): no request on
        this key before then. Otherwise ``floor_seconds`` for
        ``floor_window_seconds`` (a 429 with no Retry-After, as Semantic Scholar
        sends): the next request waits at least the floor, and requests stay at
        least the floor apart for the window.
        """
        from alma.core.time import utcnow_iso

        with self._state() as state:
            now = time.time()
            if retry_after_seconds is not None and retry_after_seconds > 0:
                state["cooldown_until"] = max(_num(state, "cooldown_until"), now + float(retry_after_seconds))
            elif floor_seconds > 0 and floor_window_seconds > 0:
                state["floor_seconds"] = float(floor_seconds)
                state["floor_until"] = max(_num(state, "floor_until"), now + float(floor_window_seconds))
                state["next_at"] = max(_num(state, "next_at"), now + float(floor_seconds))
            state["signal"] = {
                "at": utcnow_iso(),
                "status": status,
                "retry_after_seconds": retry_after_seconds,
            }
            state["signals"] = int(state.get("signals") or 0) + 1

    def snapshot(self) -> dict[str, Any]:
        """The current state, read under the lock: next slot, cooldown, floor, last signal."""
        with self._state() as state:
            return dict(state)

    def cooling_down(self) -> bool:
        """True while a provider-asked cooldown or a 429 floor is in force on this key."""
        state = self.snapshot()
        now = time.time()
        return _num(state, "cooldown_until") > now or _num(state, "floor_until") > now

