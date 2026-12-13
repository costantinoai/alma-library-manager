"""WAL checkpoints on their own thread, never inside a writer's commit.

Why (117 item 5e, Pi run 2, 2026-11-28): with SQLite's default
``wal_autocheckpoint`` the commit that pushes the WAL past 1000 pages copies the
whole WAL back into the database file and syncs it, inside that commit. On the
Pi's disk this took 3-12 s, and the commit runs while its thread holds the
process writer gate, so every save waited behind it (a like took 12.5 s; the
holder's stack sat at ``conn.commit()`` in ``db_write``).

The contract: while this thread runs, every new ALMa connection sets
``wal_autocheckpoint=0`` (:func:`alma.core.sqlite_config.apply_busy_timeout`),
so no commit checkpoints. This thread runs a PASSIVE checkpoint on its own connection every
:data:`CHECKPOINT_INTERVAL_S`. PASSIVE takes no write lock and never waits:
writers keep appending to the WAL while it copies the frames before them, and
it never holds the writer gate. ``journal_size_limit`` bounds the WAL file once
it restarts. The app lifespan starts and stops it, as it does the call-log
flusher. A process without this thread (a CLI script, a test) keeps SQLite's
own auto-checkpoint. A pass that leaves many frames for a long stretch (a long
read pins the WAL) is logged.
"""

from __future__ import annotations

import logging
import sqlite3
import threading
import time

from alma.core.sqlite_config import SQLITE_CONNECT_TIMEOUT_S, apply_busy_timeout

logger = logging.getLogger(__name__)

#: How often the checkpointer copies the WAL back. Short, so each pass is small.
CHECKPOINT_INTERVAL_S = 2.0
#: A pass slower than this is logged with its page counts (the disk is the cost).
_SLOW_PASS_LOG_S = 1.0

#: Frames left un-copied after a pass, for this many passes in a row, means a
#: long read pins the WAL (it cannot restart and grows): logged once per streak.
_STALL_FRAMES = 20_000
_STALL_PASSES = 30

_thread: threading.Thread | None = None
_stop: threading.Event | None = None
_lock = threading.Lock()


def checkpoint_once(conn: sqlite3.Connection) -> tuple[int, int, int]:
    """One PASSIVE checkpoint: ``(busy, wal_frames, checkpointed_frames)``."""
    row = conn.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
    return (int(row[0]), int(row[1]), int(row[2])) if row else (0, 0, 0)


def start_checkpointer() -> None:
    """Start the checkpointer (idempotent). The app lifespan calls this.

    The database path is fixed when it starts, so a thread that outlives its app
    (a test client) never checkpoints another database. Each thread has its own
    stop event: a thread whose stop timed out still stops, and never runs beside
    the next one (release audit 2026-11-28).
    """
    global _thread, _stop
    from alma.config import get_db_path
    from alma.core.sqlite_config import set_checkpointer_running

    with _lock:
        if _thread is not None and _thread.is_alive():
            return
        _stop = threading.Event()
        _thread = threading.Thread(
            target=_loop, args=(str(get_db_path()), _stop), name="alma-wal-checkpointer", daemon=True
        )
        set_checkpointer_running(True)
        _thread.start()


def stop_checkpointer(timeout: float = 5.0) -> None:
    """Stop after one last pass. The app lifespan calls this on shutdown."""
    global _thread, _stop
    from alma.core.sqlite_config import set_checkpointer_running

    with _lock:
        thread, stop = _thread, _stop
        _thread, _stop = None, None
        set_checkpointer_running(False)
    if thread is None or stop is None:
        return
    stop.set()
    thread.join(timeout=timeout)


def _loop(db_path: str, stop: threading.Event) -> None:
    conn: sqlite3.Connection | None = None
    stalled = 0
    while True:
        stopping = stop.wait(CHECKPOINT_INTERVAL_S)
        try:
            if conn is None:
                conn = sqlite3.connect(db_path, check_same_thread=False, timeout=SQLITE_CONNECT_TIMEOUT_S)
                apply_busy_timeout(conn)
            started = time.monotonic()
            busy, frames, done = checkpoint_once(conn)
            took = time.monotonic() - started
            if took > _SLOW_PASS_LOG_S:
                logger.warning(
                    "WAL checkpoint took %.0fms (%d of %d frames, busy=%d), off the writer gate",
                    took * 1000,
                    done,
                    frames,
                    busy,
                )
            stalled = stalled + 1 if frames - done > _STALL_FRAMES else 0
            if stalled == _STALL_PASSES:
                logger.warning(
                    "WAL checkpoint cannot keep up: %d of %d frames left for %d passes; a long "
                    "read pins the WAL, which grows until it ends",
                    frames - done,
                    frames,
                    stalled,
                )
        except Exception:
            logger.warning("WAL checkpoint pass failed", exc_info=True)
            if conn is not None:
                try:
                    conn.close()
                except sqlite3.Error as exc:
                    # The pass already failed and is logged; the next pass opens
                    # a fresh connection.
                    logger.warning("WAL checkpointer could not close its connection: %s", exc)
                conn = None
        if stopping:
            break
    if conn is not None:
        conn.close()
