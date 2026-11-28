"""One SQLite connection contract: busy timeout and WAL checkpoints, in one place.

Why this module exists — ``busy_timeout`` had drifted to two different values
across the codebase (5 s on the scheduler's Activity connection, 30 s
everywhere else). That inconsistency was not cosmetic: it decided how long a
writer would tolerate a lock before giving up, so the *same* contention
produced a dropped Activity row on one connection and a patient wait on
another.

The contract, post-2026-07-26 audit:

* **Intra-process contention is handled by the writer gate**, not by
  ``busy_timeout`` — see :mod:`alma.core.db_write`. Every writer in the
  process, Activity rows included, serializes through one mutex and then takes
  the SQLite write lock uncontended. A correctly-gated writer should therefore
  never observe SQLITE_BUSY at all.
* ``busy_timeout`` is the **cross-process belt** only (CLI scripts, a second
  uvicorn worker, an external sqlite3 shell). Because it should never fire in
  normal operation, it is set generously and *identically* everywhere: a
  timeout that fires is a bug report, not a tuning knob. A short timeout only
  converts "wait a moment" into "silently lose the row".

* **No commit checkpoints the WAL.** ``wal_autocheckpoint=0`` on every
  connection; :mod:`alma.core.wal_checkpointer` checkpoints on its own thread,
  off the writer gate (117 item 5e: a commit that crossed the 1000-page mark
  copied the WAL back inside the gate, 3-12 s on the Pi). ``journal_size_limit``
  bounds the WAL file.

Use :func:`apply_busy_timeout` on every connection ALMa opens, and
:data:`SQLITE_CONNECT_TIMEOUT_S` as the ``sqlite3.connect(timeout=...)``
argument so the driver-level and pragma-level budgets agree.
"""

from __future__ import annotations

import sqlite3

# The single value. See the module docstring for why it is uniform and long.
SQLITE_BUSY_TIMEOUT_MS = 30_000

# `sqlite3.connect(timeout=...)` is the same budget expressed in seconds; the
# driver uses it to set busy_timeout itself, so keeping them in sync avoids one
# connection having two different answers to "how long do I wait".
SQLITE_CONNECT_TIMEOUT_S = SQLITE_BUSY_TIMEOUT_MS / 1000.0

# The WAL file is cut back to this size when it restarts (bytes).
SQLITE_JOURNAL_SIZE_LIMIT = 64 * 1024 * 1024

# True while `alma.core.wal_checkpointer` runs in this process. Only then do new
# connections hand checkpoints to it; a CLI script or test without it keeps
# SQLite's own auto-checkpoint (release audit 2026-11-28).
_CHECKPOINTER_RUNNING = False


def set_checkpointer_running(running: bool) -> None:
    """Called by the checkpointer when it starts and stops."""
    global _CHECKPOINTER_RUNNING
    _CHECKPOINTER_RUNNING = running


def apply_busy_timeout(conn: sqlite3.Connection) -> sqlite3.Connection:
    """Set the connection contract on ``conn`` and return it.

    The canonical ``busy_timeout``, and, while the checkpointer runs, no
    checkpoint inside a commit (``wal_autocheckpoint=0``;
    :mod:`alma.core.wal_checkpointer` does it).
    """
    conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS}")
    if _CHECKPOINTER_RUNNING:
        conn.execute("PRAGMA wal_autocheckpoint=0")
    conn.execute(f"PRAGMA journal_size_limit={SQLITE_JOURNAL_SIZE_LIMIT}")
    return conn
