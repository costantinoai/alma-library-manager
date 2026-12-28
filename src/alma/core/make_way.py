"""Heavy background rebuilds make way for a lens refresh and run once after the last one.

A lens refresh asks for work when it ends: the taste caches, the evaluation of
the ranker, sometimes the scoring calibration. Run beside a refresh, that work
takes the processor from it, and a second refresh changes what the work reads
before it is done: such a refresh took 42 s instead of 9.

So a refresh has the right of way from the moment it asks for its turn
(:func:`refresh_running`). Work that makes way runs in :func:`run_making_way`:
it starts only when no refresh is running, stops at its next
:func:`stop_point` when one begins, and starts again after the last one. What it
stored before it stopped stays. Its Activity job stays open meanwhile, so the
request of the second refresh joins it instead of starting another.

A paused job waits only for refreshes that already run on their own threads, so
the two cannot wait for each other. The state is in this process's memory: one
server process runs the refreshes and the work.
"""

from __future__ import annotations

import contextlib
import contextvars
import logging
import threading
from collections.abc import Callable, Iterator
from typing import TypeVar

logger = logging.getLogger(__name__)

T = TypeVar("T")

#: Guards ``_refreshes`` and wakes paused work when it reaches zero.
_quiet = threading.Condition()
#: Refreshes running or waiting for their turn.
_refreshes = 0
#: True in work that makes way. A refresh runs some of the same functions, and a
#: stop point there must not stop it.
_MAKES_WAY: contextvars.ContextVar[bool] = contextvars.ContextVar("makes_way", default=False)


class MadeWay(BaseException):
    """Background work stopped for a refresh; :func:`run_making_way` starts it again.

    Not an ``Exception``: a loop that logs a failed item and goes on must not
    take the stop for one.
    """


@contextlib.contextmanager
def refresh_running() -> Iterator[None]:
    """Give the refresh in this block the right of way, whether it succeeds or fails."""
    global _refreshes
    with _quiet:
        _refreshes += 1
    try:
        yield
    finally:
        with _quiet:
            _refreshes -= 1
            if not _refreshes:
                _quiet.notify_all()


def is_refresh_running() -> bool:
    """Whether a refresh runs or waits for its turn."""
    return _refreshes > 0


def stop_point() -> None:
    """Where background work can stop: between two steps, with nothing half written."""
    if _refreshes and _MAKES_WAY.get():
        raise MadeWay()


def _report_pause() -> None:
    """Say in the job's Activity row why it does not move."""
    from alma.api.scheduler import add_job_log
    from alma.core.call_log import current_job_id

    job_id = current_job_id()
    if job_id:
        add_job_log(job_id, "Waiting for a lens refresh to end, then starting again", step="make_way")


def run_making_way(work: Callable[[], T]) -> T:
    """Run ``work`` while no refresh runs; stop it for one and start it again after the last.

    ``work`` must be safe to start again from the beginning.
    """
    while True:
        if is_refresh_running():
            _report_pause()
            with _quiet:
                _quiet.wait_for(lambda: not _refreshes)
        token = _MAKES_WAY.set(True)
        try:
            return work()
        except MadeWay:
            logger.info("background work stopped for a lens refresh; it starts again after it ends")
        finally:
            _MAKES_WAY.reset(token)
