"""The compute profile, ``full`` or ``light``, and the one place that decides it.

``light`` is for small machines (a Raspberry Pi) and for anyone who wants the
CPU quiet: no AI computation at all (no local SPECTER2, no torch import), no
heavy optional computation (UMAP/HDBSCAN branch clustering, the vector
retrieval lane, inline model fits), and background jobs on a slower cadence
(``services.background_cadence``). The core keeps working: Feed, Library,
imports, Find & add (ranked by query relevance, personal fit from metadata,
lexical, author, topic, citation and STORED vectors), Discovery through its
lexical, topic, author, citation and external lanes, Authors, alerts,
Activity, Health. Semantic Scholar's pre-computed vectors are still fetched
and used: that is network, not compute.

Who decides, in order:

1. ``ALMA_COMPUTE_PROFILE`` (ops). Wins both ways. Unset in the ``-lite``
   Docker image (``ALMA_VARIANT=lite``), the image itself decides ``light``:
   it ships no torch and no clustering stack, so nothing else could run.
2. The stored choice, ``discovery_settings`` key ``compute.profile``, set by
   the Settings toggle.
3. ``full``.

Every gate asks :func:`is_light`. No other module reads the env var or the key
(``tests/test_compute_profile_one_owner.py``).
"""

from __future__ import annotations

import logging
import os
import sqlite3
from dataclasses import dataclass
from typing import Literal

logger = logging.getLogger(__name__)

Profile = Literal["full", "light"]
PROFILES: tuple[Profile, ...] = ("full", "light")
COMPUTE_PROFILE_ENV = "ALMA_COMPUTE_PROFILE"
COMPUTE_PROFILE_SETTING = "compute.profile"
#: Set by the Dockerfile; ``lite`` images always run light.
IMAGE_VARIANT_ENV = "ALMA_VARIANT"
DEFAULT_PROFILE: Profile = "full"


class LightModeError(RuntimeError):
    """Raised where AI or heavy computation was about to start in light mode."""


def _env_profile() -> Profile | None:
    """The server's decision, if it made one: the lite image, else the env var.

    The -lite image ships no AI or clustering libraries, so it is light whatever
    ``ALMA_COMPUTE_PROFILE`` says: "full" there would show AI controls and Health
    gaps the image can never fill.
    """
    raw = str(os.getenv(COMPUTE_PROFILE_ENV, "")).strip().lower()
    if str(os.getenv(IMAGE_VARIANT_ENV, "")).strip().lower() == "lite":
        if raw == "full":
            logger.warning("Ignoring %s=full: the lite image has no AI libraries and always runs light", COMPUTE_PROFILE_ENV)
        return "light"
    if not raw:
        return None
    if raw in PROFILES:
        return raw  # type: ignore[return-value]
    logger.warning("Ignoring %s=%r: expected 'full' or 'light'", COMPUTE_PROFILE_ENV, raw)
    return None


def _stored_profile(conn: sqlite3.Connection | None) -> Profile:
    """The Settings choice; ``full`` when unset or unreadable."""
    if conn is None:
        from alma.api.deps import open_db_connection

        own = open_db_connection()
        try:
            return _stored_profile(own)
        finally:
            own.close()
    try:
        row = conn.execute(
            "SELECT value FROM discovery_settings WHERE key = ?", (COMPUTE_PROFILE_SETTING,)
        ).fetchone()
    except sqlite3.Error:
        return DEFAULT_PROFILE
    value = str(row[0]).strip().lower() if row else ""
    return value if value in PROFILES else DEFAULT_PROFILE  # type: ignore[return-value]


def compute_profile(conn: sqlite3.Connection | None = None) -> Profile:
    """The profile in force. With the env var set, no database read at all."""
    return _env_profile() or _stored_profile(conn)


def is_light(conn: sqlite3.Connection | None = None) -> bool:
    """True when no AI and no heavy computation may run."""
    return compute_profile(conn) == "light"


def profile_fingerprint(conn: sqlite3.Connection | None = None) -> str:
    """The effective profile, for a stored artifact's fingerprint (``View.fingerprint_extra``).

    A persisted view whose content depends on the profile must key on THIS, not
    on the stored setting: the -lite image and ``ALMA_COMPUTE_PROFILE`` decide
    by env while the stored value stays put, and a view keyed on the setting
    would survive an image switch as "current".
    """
    return f"compute_profile={compute_profile(conn)}"


@dataclass(frozen=True, slots=True)
class ComputeProfileStatus:
    profile: Profile
    stored: Profile
    forced_by_env: bool

    def to_wire(self) -> dict[str, object]:
        return {"profile": self.profile, "stored": self.stored, "forced_by_env": self.forced_by_env}


def compute_profile_status(conn: sqlite3.Connection | None = None) -> ComputeProfileStatus:
    """Effective and stored profile, and whether the server's env decides."""
    stored = _stored_profile(conn)
    env = _env_profile()
    return ComputeProfileStatus(profile=env or stored, stored=stored, forced_by_env=env is not None)


def store_compute_profile(conn: sqlite3.Connection, profile: str) -> None:
    """Write the Settings choice in one short write unit.

    The caller applies the consequences (job cadence, caches) after this
    returns, never inside the unit.
    """
    from alma.application.discovery.lens_crud import upsert_setting
    from alma.core.db_write import run_write_unit

    value = str(profile or "").strip().lower()
    if value not in PROFILES:
        raise ValueError(f"compute profile must be one of {PROFILES}, got {profile!r}")
    run_write_unit(
        conn,
        lambda: upsert_setting(conn, COMPUTE_PROFILE_SETTING, value),
        label="compute_profile_update",
    )
