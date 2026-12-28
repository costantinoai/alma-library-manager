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

Work waits only for refreshes on other threads: a job that runs inside a
refresh's own thread is part of that refresh, and waiting for it would never
end. Such a refresh already runs, so the two cannot wait for each other. The
state is in this process's memory: one server process runs the refreshes and the
work.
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

#: Guards ``_refreshes`` and wakes paused work when it is empty.
_quiet = threading.Condition()
#: Each refresh that runs or waits for its turn, with the thread it is on.
_refreshes: dict[object, int] = {}
#: Seconds between two looks of paused work, so that a Stop from Activity reaches it.
_WAIT_STEP_S = 1.0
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
    token = object()
    try:
        with _quiet:
            _refreshes[token] = threading.get_ident()
        yield
    finally:
        with _quiet:
            _refreshes.pop(token, None)
            if not _refreshes:
                _quiet.notify_all()


def is_refresh_running() -> bool:
    """Whether a refresh runs, or waits for its turn, on another thread than this one."""
    return any(thread != threading.get_ident() for thread in list(_refreshes.values()))


def stop_point() -> None:
    """Where background work can stop: between two steps, with nothing half written."""
    if _MAKES_WAY.get() and is_refresh_running():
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
                while is_refresh_running():
                    _quiet.wait(_WAIT_STEP_S)
        token = _MAKES_WAY.set(True)
        try:
            return work()
        except MadeWay:
            logger.info("background work stopped for a lens refresh; it starts again after it ends")
        finally:
            _MAKES_WAY.reset(token)
