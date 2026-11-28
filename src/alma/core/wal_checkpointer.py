"""WAL checkpoints on their own thread, never inside a writer's commit.

Why (117 item 5e, Pi run 2, 2026-11-28): with SQLite's default
``wal_autocheckpoint`` the commit that pushes the WAL past 1000 pages copies the
whole WAL back into the database file and syncs it, inside that commit. On the
Pi's disk this took 3-12 s, and the commit runs while its thread holds the
process writer gate, so every save waited behind it (a like took 12.5 s; the
holder's stack sat at ``conn.commit()`` in ``db_write``).

The contract: every ALMa connection sets ``wal_autocheckpoint=0``
(:func:`alma.core.sqlite_config.apply_busy_timeout`), so no commit
checkpoints. This thread runs a PASSIVE checkpoint on its own connection every
:data:`CHECKPOINT_INTERVAL_S`. PASSIVE takes no write lock and never waits:
writers keep appending to the WAL while it copies the frames before them, and
it never holds the writer gate. ``journal_size_limit`` bounds the WAL file once
it restarts. The app lifespan starts and stops it, as it does the call-log
flusher. A process without this thread (a CLI script, a test) still
checkpoints when its last connection closes.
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

_stop = threading.Event()
_thread: threading.Thread | None = None
_lock = threading.Lock()


def checkpoint_once(conn: sqlite3.Connection) -> tuple[int, int, int]:
    """One PASSIVE checkpoint: ``(busy, wal_frames, checkpointed_frames)``."""
    row = conn.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
    return (int(row[0]), int(row[1]), int(row[2])) if row else (0, 0, 0)


def start_checkpointer() -> None:
    """Start the checkpointer (idempotent). The app lifespan calls this.

    The database path is fixed when it starts, so a thread that outlives its app
    (a test client) never checkpoints another database.
    """
    global _thread
    from alma.config import get_db_path

    with _lock:
        if _thread is not None and _thread.is_alive():
            return
        _stop.clear()
        _thread = threading.Thread(
            target=_loop, args=(str(get_db_path()),), name="alma-wal-checkpointer", daemon=True
        )
        _thread.start()


def stop_checkpointer(timeout: float = 5.0) -> None:
    """Stop after one last pass. The app lifespan calls this on shutdown."""
    global _thread
    with _lock:
        thread = _thread
        _thread = None
    if thread is None:
        return
    _stop.set()
    thread.join(timeout=timeout)


def _loop(db_path: str) -> None:
    conn: sqlite3.Connection | None = None
    while True:
        stopping = _stop.wait(CHECKPOINT_INTERVAL_S)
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
        except Exception:
            logger.warning("WAL checkpoint pass failed", exc_info=True)
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
                conn = None
        if stopping:
            break
    if conn is not None:
        conn.close()
