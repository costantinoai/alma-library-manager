"""How often each periodic background job runs: one table, one reader.

Every periodic job used to read its own interval its own way (a hard-coded
``IntervalTrigger(minutes=5)``, an env var here, a settings key there). On a
small machine the cadence IS the CPU budget, so it gets one owner (task 100):

- :data:`CADENCES` lists each job's default interval, its ops override (an env
  var, which wins) and its user override (a ``discovery_settings`` key).
- :func:`interval_for` is the only reader. The scheduler registers jobs with it
  and re-reads it when a setting changes.

``0`` means "never on a timer": the job then runs only on demand.
"""

from __future__ import annotations

import logging
import os
import sqlite3
from dataclasses import dataclass
from typing import Literal

from alma.discovery.defaults import DISCOVERY_SETTINGS_DEFAULTS

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Cadence:
    """The interval policy of one periodic job."""

    unit: Literal["minutes", "hours"]
    #: Default interval.
    default: int
    #: Ops override, read from the environment; wins over everything.
    env: str | None = None
    #: User override, a ``discovery_settings`` key.
    setting: str | None = None
    #: Smallest interval accepted from an override (0 stays "off").
    minimum: int = 1


CADENCES: dict[str, Cadence] = {
    # Health snapshots: the periodic floor that forces a full rebuild. Changes
    # are picked up sooner by the coalesced refresh after mutations and job
    # ends (`health_snapshots.request_refresh`). It was 5 minutes, hard-coded:
    # 16 s of full-library counts on a laptop, minutes on a Pi, every 5 minutes.
    "health_snapshot_periodic": Cadence(
        unit="minutes",
        default=30,
        env="ALMA_HEALTH_SNAPSHOT_INTERVAL_MINUTES",
        minimum=5,
    ),
    # Re-arms pending hydration sweeps (network + DB).
    "hydration_drain": Cadence(
        unit="minutes", default=15, env="ALMA_HYDRATION_DRAIN_INTERVAL_MINUTES",
    ),
    # Starts the local vector fill, then the re-embedding of vectors from an older
    # encoder, when papers can be embedded here (a local count; the work itself
    # gives way to the owner). Every restart cancels a running fill, so the check
    # comes back soon (ledger 123).
    "local_fill_check": Cadence(
        unit="minutes", default=15, env="ALMA_LOCAL_FILL_CHECK_INTERVAL_MINUTES",
    ),
    # TTL probe for the author-suggestion network caches (idle-gated).
    "refresh_author_suggestions": Cadence(
        unit="hours", default=6, env="ALMA_AUTHOR_SUGGESTION_REFRESH_INTERVAL_HOURS",
    ),
    # The idle healer: one opted-in Health task per tick.
    "maintenance_repair": Cadence(
        unit="hours", default=1, env="ALMA_IDLE_MAINTENANCE_INTERVAL_HOURS",
    ),
    # Phone → Inbox capture poll (Slack). 0 turns it off.
    "inbox_capture_sweep": Cadence(
        unit="minutes", default=5, env="INBOX_SWEEP_INTERVAL_MINUTES",
    ),
    # Ranking calibration and outcome fit: numpy sampling + scipy fit over the corpus.
    "scoring_calibration_refresh": Cadence(unit="hours", default=12),
    # Reference backfill, frontier coupling and S2 vectors (network + DB).
    "maintain_citation_graph": Cadence(
        unit="hours",
        default=int(DISCOVERY_SETTINGS_DEFAULTS["schedule.graph_maintenance_interval_hours"]),
        setting="schedule.graph_maintenance_interval_hours",
    ),
    # Rebuilds the cached author and feedback signals after your library, ratings or the corpus changed, so a lens
    # refresh does not build them cold (78.6 s on a Pi). A read-only check when nothing changed.
    "warm_taste_caches": Cadence(unit="minutes", default=10),
    # Library signal score: a cheap fingerprint read each tick, a rescore only when
    # the taste moved (or the corpus grew, at most every 15 min). Local only.
    "library_signal_refresh": Cadence(unit="minutes", default=1),
}


def _parse(raw: object, *, minimum: int) -> int | None:
    """An override value as an interval: ``None`` when unusable, 0 = off."""
    try:
        value = int(float(str(raw).strip()))
    except (TypeError, ValueError):
        return None
    if value <= 0:
        return 0
    return max(minimum, value)


def _read_setting(conn: sqlite3.Connection | None, key: str) -> str | None:
    if conn is not None:
        row = conn.execute("SELECT value FROM discovery_settings WHERE key = ?", (key,)).fetchone()
        return None if row is None else str(row[0])
    from alma.api.deps import open_db_connection

    own = open_db_connection()
    try:
        return _read_setting(own, key)
    finally:
        own.close()


def interval_for(job_id: str, conn: sqlite3.Connection | None = None) -> int:
    """The interval of ``job_id`` in its :class:`Cadence` unit (0 = off).

    Order: the env var (ops, taken as given), then the setting (user), then
    the default. An unusable override is logged and ignored, never fatal.
    """
    cadence = CADENCES[job_id]
    if cadence.env:
        raw_env = os.getenv(cadence.env)
        if raw_env not in (None, ""):
            parsed = _parse(raw_env, minimum=cadence.minimum)
            if parsed is not None:
                return parsed
            logger.warning("Ignoring %s=%r: not an integer interval", cadence.env, raw_env)
    if cadence.setting:
        try:
            raw_setting = _read_setting(conn, cadence.setting)
        except sqlite3.Error:
            logger.debug("Cadence setting %s unreadable", cadence.setting, exc_info=True)
            raw_setting = None
        if raw_setting not in (None, ""):
            parsed = _parse(raw_setting, minimum=cadence.minimum)
            if parsed is not None:
                return parsed
            logger.warning("Ignoring setting %s=%r: not an integer interval", cadence.setting, raw_setting)
    return cadence.default
