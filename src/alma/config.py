"""Centralized configuration management for Scholar Bot.

This module provides the single source of truth for all configuration paths
and settings. All other modules MUST import from here rather than defining
their own hardcoded paths.

Configuration priority (highest to lowest):
1. Environment variables (e.g., DB_PATH)
2. settings.json file (with relative paths)
3. Defaults (./data directory)

Key principles:
- All paths in settings.json MUST be relative to the project root
- No hardcoded absolute paths anywhere in the codebase
- This module resolves relative paths to absolute paths at runtime
- When settings are updated via UI, only settings.json is modified
- A single unified database (scholar.db) replaces the old split
  authors.db + publications.db layout.
"""

import errno
import json
import logging
import os
import shutil
import tempfile
import threading
from functools import lru_cache
from pathlib import Path
from typing import Any

import platformdirs

logger = logging.getLogger(__name__)

# Errors that mean "this path cannot be renamed over", not "the disk failed".
_IN_PLACE_WRITE_ERRNOS = frozenset({errno.EBUSY, errno.EACCES, errno.EPERM, errno.EROFS})
# One writer at a time for the read-modify-write of settings.json.
_SETTINGS_WRITE_LOCK = threading.RLock()

# `.env` is loaded at the BOTTOM of this module (see `_load_env_files`),
# after the path-resolution helpers it depends on are defined. It reads
# the OS-standard config dir's `.env` first, then falls back to a
# project-root `.env` for backward compatibility. Loading eagerly at
# config-import time means every `os.getenv(...)` downstream sees the
# secrets the user saved through the Settings UI.

# Project root is discovered from settings.json when present, otherwise
# from other repo-root markers so a missing settings file does not break
# bootstrap.
_PROJECT_ROOT: Path | None = None
_PROJECT_ROOT_MARKERS = ("settings.json", "pyproject.toml", "docker-compose.yml", ".git")

#: ``from_year`` value for "every year": the full history (OpenAlex backend).
FROM_YEAR_ALL = "all"

DEFAULT_SETTINGS: dict[str, Any] = {
    # Forward-only settings schema. Startup runs the matching migrator and
    # validator before any plugin can be consumed.
    "settings_schema_version": 8,
    "plugins.slack.enabled": False,
    # Paper-PDF sources (task 81). Open-access finding is on for a new install
    # (owner decision 2026-12-13, ASK-8: free, legal sources; onboarding shows
    # the choice). An upgrade keeps what a profile stored. The OpenAlex-content
    # option spends credits and stays off; the shadow libraries are a separate,
    # explicit opt-in.
    "plugins.open_access.enabled": True,
    "plugins.open_access.use_openalex_content": False,
    "plugins.shadow_libraries.enabled": False,
    "plugins.shadow_libraries.scihub_mirrors": "",
    "plugins.shadow_libraries.annas_archive_domains": "",
    # One enforced switch for every outbound transport. Environment may force
    # this off with ALMA_DISABLE_NETWORK=1, but cannot force it on.
    "network_access_enabled": True,
    # NOTE: the database location is not a setting. It is a computed path
    # (DB_PATH env → get_data_dir()/scholar.db), so a fresh install resolves
    # to the OS-standard data dir rather than a CWD-relative ./data.
    # OpenAlex is the primary source: open citation graph, polite-pool
    # rate limits, no scraping, no auth wall. The legacy "scholar"
    # backend (Google Scholar via the `scholarly` package) is kept as
    # an option for users who explicitly opt in, but it must never be
    # the first-run default — it is the wrong shape for a public
    # testing release.
    "backend": "openalex",
    "openalex_email": None,
    # How far back author fetches go: None = the current year, an int = that
    # year onward, FROM_YEAR_ALL = the full history (OpenAlex backend only).
    "from_year": None,
    "slack_channel": None,
    # Inbound capture channel for the Inbox (D13). None = capture OFF.
    # Separate FIELD from `slack_channel` (outbound alerts) because they are
    # opposite directions, not because they must differ: the poller skips any
    # message with a `bot_id`, so pointing both at one channel is safe. A
    # dedicated channel is simply nicer — digests bury the links you send.
    "slack_inbox_channel": None,
    # Google Scholar scraping is opt-in and OFF by default everywhere (D14):
    # auto AND manual scrape both default False, alongside the openalex backend
    # default above. Scholar serves abstracts/identity some venues hide, but it
    # is brittle/impolite, so the user must deliberately enable it in Settings.
    "id_resolution_scholar_scrape_auto_enabled": False,
    "id_resolution_scholar_scrape_manual_enabled": False,
}


def _looks_like_project_root(candidate: Path) -> bool:
    return any((candidate / marker).exists() for marker in _PROJECT_ROOT_MARKERS)


def _write_settings_file(settings_path: Path, settings: dict[str, Any]) -> None:
    """Replace ``settings.json`` whole: a crash leaves the old file or the new one.

    The file holds every add-on and plugin switch, so a half-written one would
    fail startup. The new content goes to a temporary file in the same directory
    (same filesystem, so ``os.replace`` is one rename) and is synced before the
    rename. ``settings.json`` may be a symlink; the link stays and its target is
    replaced.

    A single file bind-mounted into a container cannot be renamed over (EBUSY),
    and its parent directory may not be writable at all. There the only possible
    write is in place, so that path falls back to it, loudly. Any other error
    propagates to the caller.
    """
    target = Path(os.path.realpath(settings_path))
    payload = json.dumps(settings, indent=2) + "\n"
    tmp_name: str | None = None
    try:
        fd, tmp_name = tempfile.mkstemp(dir=target.parent, prefix=f".{target.name}.", suffix=".tmp")
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(payload)
            f.flush()
            os.fsync(f.fileno())
        if target.exists():
            shutil.copymode(target, tmp_name)
        os.replace(tmp_name, target)
        tmp_name = None
    except OSError as exc:
        if exc.errno not in _IN_PLACE_WRITE_ERRNOS:
            raise
        logger.warning(
            "Cannot replace %s atomically (%s); writing it in place, so a crash "
            "during this write could damage the file",
            target,
            exc,
        )
        with open(target, "w", encoding="utf-8") as f:
            f.write(payload)
    finally:
        if tmp_name is not None:
            Path(tmp_name).unlink(missing_ok=True)


def _write_default_settings_file(settings_path: Path) -> bool:
    """Write defaults to ``settings_path``. Returns False if the file
    isn't writable from this process (typical for a Docker bind-mount
    of a host file owned by a different uid) — the caller falls back
    to in-memory defaults so the app boots regardless.
    """
    try:
        settings_path.parent.mkdir(parents=True, exist_ok=True)
        _write_settings_file(settings_path, DEFAULT_SETTINGS)
        return True
    except (PermissionError, OSError) as exc:
        logger.warning(
            "Could not write default settings to %s (%s) — using "
            "in-memory defaults; Settings UI changes will not persist "
            "until the file is writable",
            settings_path,
            exc,
        )
        return False


def _find_project_root() -> Path:
    """Find the project root by looking for repo-root markers.

    Searches from current working directory upwards until a known
    project marker is found. Falls back to the module's source-tree root,
    then finally to the current working directory.
    """
    global _PROJECT_ROOT
    if _PROJECT_ROOT is not None:
        return _PROJECT_ROOT

    current = Path.cwd()
    for parent in [current] + list(current.parents):
        if _looks_like_project_root(parent):
            _PROJECT_ROOT = parent
            logger.debug(f"Found project root at: {_PROJECT_ROOT}")
            return _PROJECT_ROOT

    module_candidate = Path(__file__).resolve().parents[2]
    if _looks_like_project_root(module_candidate):
        _PROJECT_ROOT = module_candidate
        logger.debug(f"Fell back to module project root at: {_PROJECT_ROOT}")
        return _PROJECT_ROOT

    _PROJECT_ROOT = current
    logger.warning(
        f"Project root markers not found, using current directory as root: {_PROJECT_ROOT}"
    )
    return _PROJECT_ROOT


def get_project_root() -> Path:
    """Get the project root directory.

    Returns:
        Path: Absolute path to the project root
    """
    return _find_project_root()


def get_settings_path() -> Path:
    """Get the path to settings.json.

    Priority:
      1. ``ALMA_SETTINGS_PATH`` env var. Useful in containers where the
         project root is read-only (no bind-mount of settings.json) but
         the data volume is writable — point this at e.g.
         ``/app/data/settings.json``.
      2. ``settings.json`` in the OS-standard config dir (see
         ``get_config_dir``). Docker pins ``ALMA_SETTINGS_PATH`` so it
         keeps using ``/app/data/settings.json``.

    Returns:
        Path: Absolute path to settings.json
    """
    env_path = os.getenv("ALMA_SETTINGS_PATH")
    if env_path:
        # Absolute paths are the documented form here (the env var
        # exists precisely to point at writable locations outside the
        # project root, e.g. /app/data/settings.json in containers),
        # so don't route them through _resolve_path — that helper's
        # "paths should be relative" warning is meant for settings
        # values like ``database``, not for this escape hatch.
        candidate = Path(env_path)
        if candidate.is_absolute():
            candidate.parent.mkdir(parents=True, exist_ok=True)
            return candidate
        return _resolve_path(env_path)
    return get_config_dir() / "settings.json"


def ensure_settings_file() -> Path:
    """Create a default settings.json when it is missing or blank.

    Returns:
        Path: Absolute path to settings.json
    """
    settings_path = get_settings_path()
    if not settings_path.exists():
        _write_default_settings_file(settings_path)
        logger.info("Created default settings file at %s", settings_path)
        return settings_path

    try:
        raw = settings_path.read_text(encoding="utf-8")
    except Exception as exc:
        logger.warning("Failed reading settings file %s: %s", settings_path, exc)
        return settings_path

    if not raw.strip():
        _write_default_settings_file(settings_path)
        logger.info("Replaced blank settings file at %s with defaults", settings_path)

    return settings_path


@lru_cache(maxsize=1)
def _load_settings() -> dict[str, Any]:
    """Load settings from settings.json with caching.

    Returns:
        Dict containing settings, or empty dict if file doesn't exist
    """
    settings_path = ensure_settings_file()

    try:
        with open(settings_path, encoding="utf-8") as f:
            settings = json.load(f)
        logger.debug(f"Loaded settings from {settings_path}")
        return settings
    except Exception as e:
        logger.error(f"Failed to load settings from {settings_path}: {e}")
        return {}


def reload_settings():
    """Clear the settings cache to force reload on next access.

    Call this after modifying settings.json via the API.
    """
    _load_settings.cache_clear()
    logger.debug("Settings cache cleared")


def get_setting(key: str, default: Any = None) -> Any:
    """Get a setting value by key.

    Args:
        key: Setting key to retrieve
        default: Default value if key doesn't exist

    Returns:
        Setting value or default
    """
    settings = _load_settings()
    return settings.get(key, default)


def _resolve_path(relative_path: str, ensure_parent: bool = True) -> Path:
    """Resolve a relative path to an absolute path.

    Args:
        relative_path: Relative path (e.g., './data/authors.db')
        ensure_parent: If True, ensure parent directory exists

    Returns:
        Path: Absolute path
    """
    if not relative_path:
        raise ValueError("Path cannot be empty")

    path = Path(relative_path)

    # If already absolute, return as-is (but log a warning)
    if path.is_absolute():
        logger.warning(f"Path is absolute, should be relative: {relative_path}")
        return path

    # Resolve relative to project root
    absolute_path = get_project_root() / path

    # Ensure parent directory exists
    if ensure_parent:
        absolute_path.parent.mkdir(parents=True, exist_ok=True)

    return absolute_path


# ---------------------------------------------------------------------------
# OS-standard location resolution (XDG on Linux, ~/Library on macOS,
# %LOCALAPPDATA% / %APPDATA% on Windows) via platformdirs.
#
# Profiles isolate environments: the default ``prod`` profile uses the
# canonical app namespace ("alma"); any other profile (e.g. ALMA_ENV=dev)
# uses a sibling namespace ("alma-dev") so a dev server never reads or
# writes production data/config. Docker pins the concrete dirs via
# DATA_DIR / ALMA_CONFIG_DIR / ALMA_SETTINGS_PATH, so containers keep their
# /app/data layout regardless of the OS-standard defaults below.
# ---------------------------------------------------------------------------

_APP_NAME = "alma"


def get_env_profile() -> str:
    """Active runtime profile, lowercased. ``prod`` (default) or another
    namespace such as ``dev`` (set via the ``ALMA_ENV`` env var)."""
    return (os.getenv("ALMA_ENV") or "prod").strip().lower() or "prod"


def _app_namespace() -> str:
    """platformdirs application name for the active profile.
    ``prod`` → ``alma``; anything else → ``alma-<profile>`` (e.g. ``alma-dev``).
    """
    profile = get_env_profile()
    return _APP_NAME if profile == "prod" else f"{_APP_NAME}-{profile}"


def _abs_env_dir(raw: str) -> Path:
    """Resolve an env-var directory override to an absolute path.
    Relative values resolve against the current working directory."""
    path = Path(raw).expanduser()
    if not path.is_absolute():
        path = Path.cwd() / path
    return path


def get_config_dir(create: bool = True) -> Path:
    """Directory for user config — ``.env`` and (by default) ``settings.json``.

    Priority:
    1. ``ALMA_CONFIG_DIR`` environment variable (Docker sets this to ``/app``).
    2. OS-standard per-user config dir for the active profile
       (e.g. ``~/.config/alma`` on Linux, ``~/Library/Application Support/alma``
       on macOS, ``%APPDATA%\\alma`` on Windows).

    Args:
        create: When True (default) ensure the directory exists.
    """
    env_dir = os.getenv("ALMA_CONFIG_DIR")
    if env_dir:
        path = _abs_env_dir(env_dir)
    else:
        path = Path(platformdirs.user_config_dir(_app_namespace()))
    if create:
        path.mkdir(parents=True, exist_ok=True)
    return path


def get_env_file_path() -> Path:
    """Canonical ``.env`` path (inside the config dir). This is the file the
    Settings-UI key-rotation flow writes to."""
    return get_config_dir() / ".env"


def get_data_dir(create: bool = True) -> Path:
    """Get the data directory where databases and caches are stored.

    Priority:
    1. ``DATA_DIR`` environment variable (Docker pins this to ``/app/data``).
    2. OS-standard per-user data dir for the active profile
       (e.g. ``~/.local/share/alma`` on Linux, ``~/Library/Application
       Support/alma`` on macOS, ``%LOCALAPPDATA%\\alma`` on Windows).

    Args:
        create: When True (default) ensure the directory exists.

    Returns:
        Path: Absolute path to data directory
    """
    env_dir = os.getenv("DATA_DIR")
    if env_dir:
        path = _abs_env_dir(env_dir)
    else:
        path = Path(platformdirs.user_data_dir(_app_namespace()))
    if create:
        path.mkdir(parents=True, exist_ok=True)
    return path


def get_db_path() -> Path:
    """Get the path to the unified scholar database.

    Priority:
    1. DB_PATH environment variable
    2. Default: {data_dir}/scholar.db

    Returns:
        Path: Absolute path to scholar.db
    """
    # Environment variable override
    env_path = os.getenv("DB_PATH")
    if env_path:
        return _resolve_path(env_path)

    # Default
    return get_data_dir() / "scholar.db"


def get_pdf_store_dir() -> Path:
    """Directory holding the paper PDFs ALMa keeps (``<db dir>/pdfs``).

    Anchored to the DATABASE's directory, not ``get_data_dir()``: the files
    and the ``paper_pdfs`` rows that point at them must always travel
    together — a ``DB_PATH`` override (tests, a relocated library) moves both.
    In Docker this is ``/app/data/pdfs`` on the data volume. Not created here.
    """
    return get_db_path().parent / "pdfs"


def update_settings(updates: dict[str, Any]) -> None:
    """Update settings.json with new values.

    This is the ONLY function that should modify settings.json.

    Args:
        updates: Dictionary of settings to update
    """
    # Read, change and write as one step, so a Settings save and an add-on
    # switch landing together cannot lose each other's keys.
    with _SETTINGS_WRITE_LOCK:
        settings_path = ensure_settings_file()
        try:
            with open(settings_path, encoding="utf-8") as f:
                settings = json.load(f)
        except Exception:
            settings = {}

        settings.update(updates)
        _write_settings_file(settings_path, settings)

        # Clear cache to force reload
        reload_settings()
    logger.info(f"Updated settings: {list(updates.keys())}")


def delete_settings_keys(keys: list[str]) -> None:
    """Delete keys from settings.json if they exist."""
    if not keys:
        return
    with _SETTINGS_WRITE_LOCK:
        settings_path = ensure_settings_file()
        try:
            with open(settings_path, encoding="utf-8") as f:
                settings = json.load(f)
        except Exception:
            settings = {}
        removed: list[str] = []
        for key in keys:
            if key in settings:
                settings.pop(key, None)
                removed.append(key)
        if removed:
            _write_settings_file(settings_path, settings)
            reload_settings()
            logger.info("Deleted settings keys: %s", removed)


def migrate_settings_schema() -> None:
    """Upgrade settings.json to the current forward-only schema.

    Version 1 introduces explicit external-integration activation. Version 2
    adds global outbound-network policy. Existing installs migrate enabled so
    upgrading does not silently change connectivity. Version 3 adds the
    paper-PDF source plugins, OFF — a new capability is never switched on by
    an upgrade. Version 4 removes Email delivery, which left this line (kept on
    the branch ``feature/email-addon`` for a future add-on): its switch, its
    server fields and its stored password go, so no credential outlives the
    code that could show or delete it. Version 5 removes ``api_call_delay``, a
    setting no code read. Version 6 removes ``database``: ``DB_PATH`` is the one
    override of the database location. A stored value naming the database ALMa
    opens anyway is deleted; one naming another file stops startup with the
    ``DB_PATH`` to set, so an upgrade never opens a different, empty database.
    Version 7 folds ``fetch_full_history`` into ``from_year``: a stored ``true``
    becomes ``from_year: "all"``, and the key is deleted. Version 8 deletes
    ``id_resolution_semantic_scholar_enabled``: the identity lookup always asks
    Semantic Scholar for the author id (settings audit 2026-12-13, S5).
    """
    raw = get_all_settings()
    try:
        version = int(raw.get("settings_schema_version", 0))
    except (TypeError, ValueError):
        version = 0
    if version > int(DEFAULT_SETTINGS["settings_schema_version"]):
        raise RuntimeError(f"settings.json was written by a newer ALMa version (schema {version})")
    if version == 0:
        # Saved credentials are not consent: a plugin is active only because
        # someone switched it on. Pre-schema profiles therefore arrive with
        # every integration OFF, their configuration intact, waiting in
        # Settings → Plugins. (Profiles already at schema 1+ keep whatever
        # they were set to — an upgrade never switches your alerts off.)
        update_settings(
            {
                "settings_schema_version": 1,
                "plugins.slack.enabled": False,
                "plugins.email.enabled": False,
            }
        )
        # An unfinished pre-schema implementation used these keys locally.
        # Migration removes them; runtime never reads both shapes.
        delete_settings_keys(
            [
                "plugin_signal_lab_enabled",
                "plugins.signal_lab.enabled",
                "plugin_slack_enabled",
                "plugin_email_enabled",
            ]
        )
        version = 1
    if version == 1:
        update_settings(
            {
                "settings_schema_version": 2,
                "network_access_enabled": True,
            }
        )
        version = 2
    if version == 2:
        update_settings(
            {
                "settings_schema_version": 3,
                "plugins.open_access.enabled": False,
                "plugins.shadow_libraries.enabled": False,
            }
        )
        version = 3
    if version == 3:
        from alma.core.secrets import delete_secret, get_secret, secret_store_readable

        delete_settings_keys(
            [
                "plugins.email.enabled",
                "smtp_host",
                "smtp_port",
                "smtp_username",
                "smtp_from",
                "smtp_to",
                "smtp_use_tls",
                # The plaintext password of a profile older than the secret store.
                "smtp_password",
            ]
        )
        delete_secret("smtp.password")
        if not secret_store_readable():
            raise RuntimeError(
                "settings schema 3->4 migration: the secret store could not be read, so the SMTP "
                "password cannot be confirmed deleted; fix or remove secrets.json and restart"
            )
        if get_secret("smtp.password") is not None:
            raise RuntimeError(
                "settings schema 3->4 migration: SMTP password is still in the secret store after deletion"
            )
        update_settings({"settings_schema_version": 4})
        version = 4
    if version == 4:
        delete_settings_keys(["api_call_delay"])
        update_settings({"settings_schema_version": 5})
        version = 5
    if version == 5:
        stored_db = raw.get("database")
        if stored_db:
            named = _resolve_path(str(stored_db), ensure_parent=False).resolve()
            current = get_db_path().resolve()
            if named != current:
                raise RuntimeError(
                    "settings schema 5->6 migration: settings.json names the database "
                    f"{named}, but ALMa now opens {current}; the `database` setting is "
                    f"gone. Set DB_PATH={named} (or move the file to {current}) and restart"
                )
        delete_settings_keys(["database"])
        update_settings({"settings_schema_version": 6})
        version = 6
    if version == 6:
        if raw.get("fetch_full_history") is True:
            update_settings({"from_year": FROM_YEAR_ALL})
        else:
            # The old reader took int(value) and read anything else as the
            # current year (None); the stored value becomes what it read.
            stored_year = raw.get("from_year")
            try:
                read_year = None if stored_year is None else int(stored_year)
            except (TypeError, ValueError):
                logger.warning(
                    "settings v7: from_year %r was read as the current year", stored_year
                )
                read_year = None
            if read_year != stored_year or isinstance(stored_year, bool):
                update_settings({"from_year": read_year})
        delete_settings_keys(["fetch_full_history"])
        update_settings({"settings_schema_version": 7})
        version = 7
    if version == 7:
        delete_settings_keys(["id_resolution_semantic_scholar_enabled"])
        update_settings({"settings_schema_version": 8})


def activation_setting_key(plugin_id: str) -> str:
    """Canonical flat settings key for runtime activation."""
    return f"plugins.{plugin_id}.enabled"


def plugin_activation_keys() -> list[str]:
    """Every ``plugins.<id>.enabled`` key the current schema defines."""
    return [
        key
        for key in DEFAULT_SETTINGS
        if key.startswith("plugins.") and key.endswith(".enabled") and key.count(".") == 2
    ]


def validate_settings_schema() -> None:
    """Fail startup when canonical plugin activation is absent or malformed.

    The key list comes from ``DEFAULT_SETTINGS`` — the schema — and NOT from
    the plugin registry: the validator must only demand keys a migrator has
    actually written, or shipping a new plugin would fail startup on every
    existing profile before its migrator ever ran.
    """
    raw = get_all_settings()
    expected = int(DEFAULT_SETTINGS["settings_schema_version"])
    if raw.get("settings_schema_version") != expected:
        raise RuntimeError(
            "settings.json schema migration incomplete: "
            f"expected {expected}, got {raw.get('settings_schema_version')!r}"
        )
    for key in plugin_activation_keys():
        if not isinstance(raw.get(key), bool):
            raise RuntimeError(f"settings.json key {key!r} must be boolean")
    if not isinstance(raw.get("network_access_enabled"), bool):
        raise RuntimeError("settings.json key 'network_access_enabled' must be boolean")
    from_year = raw.get("from_year")
    if not (
        from_year is None
        or from_year == FROM_YEAR_ALL
        or (isinstance(from_year, int) and not isinstance(from_year, bool))
    ):
        raise RuntimeError(
            f"settings.json key 'from_year' must be null, a year or {FROM_YEAR_ALL!r}, "
            f"got {from_year!r}"
        )


def get_backend() -> str:
    """Get the configured backend (scholar or openalex).

    Returns:
        str: Backend name, defaults to 'openalex'
    """
    return get_setting("backend", "openalex").lower()


def get_fetch_year() -> int | None:
    """The first publication year author fetches ask for; None for the full history.

    The one reader of ``from_year`` (validated by ``validate_settings_schema``):
    None is the current year, an int is that year, and ``FROM_YEAR_ALL`` is the
    full history on the OpenAlex backend. The Scholar backend has no full
    history fetch, so there it is the current year.

    Returns:
        int: Year to fetch from (inclusive), or None for full history.
    """
    from alma.core.time import localnow

    year = get_setting("from_year")
    if year == FROM_YEAR_ALL:
        return None if get_backend() == "openalex" else localnow().year
    return year if year is not None else localnow().year


def get_openalex_email() -> str | None:
    """Get the OpenAlex API email for polite pool access.

    Priority:
    1. OPENALEX_EMAIL environment variable
    2. openalex_email setting from settings.json

    Returns:
        str or None: Email address or None
    """
    env_email = os.getenv("OPENALEX_EMAIL")
    if env_email:
        return env_email

    return get_setting("openalex_email")


def get_openalex_api_key() -> str | None:
    """Get the OpenAlex API key.

    Resolution order:
      1. `OPENALEX_API_KEY` env var (populated from `.env` at startup
         via `dotenv.load_dotenv`, or injected by `docker --env-file` /
         compose `env_file:`). Used by tests and any host install with
         a writable `.env`.
      2. `data/secrets.json` via the namespaced secret store. This is
         the canonical persistence path for Docker named-volume
         installs where `/app/.env` lives in the read-only image layer
         and can't be rotated through the Settings UI.

    The Settings UI rotation flow writes to BOTH (best-effort `.env`,
    always secret store), so a rotation made via the UI takes effect
    immediately and survives restart regardless of deployment shape.
    """

    raw = os.getenv("OPENALEX_API_KEY")
    if raw and raw.strip():
        return raw.strip()

    try:
        from alma.core.secrets import SECRET_OPENALEX_API_KEY, get_secret

        stored = get_secret(SECRET_OPENALEX_API_KEY)
        return stored if stored else None
    except Exception:
        return None


def get_contact_email() -> str | None:
    """Get the best contact email for third-party API identification."""
    for env_key in ("ALMA_CONTACT_EMAIL", "CONTACT_EMAIL", "CROSSREF_MAILTO", "OPENALEX_EMAIL"):
        raw = os.getenv(env_key)
        if raw and raw.strip():
            return raw.strip()

    for setting_key in ("contact_email", "crossref_mailto", "openalex_email"):
        raw = get_setting(setting_key)
        if raw and str(raw).strip():
            return str(raw).strip()

    return None


def get_app_user_agent() -> str:
    """Return the default ALMa user agent used for upstream API calls."""
    explicit = os.getenv("ALMA_USER_AGENT") or get_setting("user_agent")
    if explicit and str(explicit).strip():
        return str(explicit).strip()

    email = get_contact_email()
    if email:
        return f"ALMa/3.0 ({email})"
    return "ALMa/3.0"


def get_crossref_mailto() -> str | None:
    """Get the Crossref mailto contact parameter."""
    raw = os.getenv("CROSSREF_MAILTO")
    if raw and raw.strip():
        return raw.strip()
    value = get_setting("crossref_mailto")
    if value and str(value).strip():
        return str(value).strip()
    return get_contact_email()


def get_semantic_scholar_api_key() -> str | None:
    """Get the Semantic Scholar API key, if configured."""
    env_key = os.getenv("SEMANTIC_SCHOLAR_API_KEY")
    if env_key:
        return env_key
    try:
        from alma.core.secrets import SECRET_SEMANTIC_SCHOLAR_API_KEY, get_secret

        return get_secret(SECRET_SEMANTIC_SCHOLAR_API_KEY)
    except Exception:
        return None


def get_slack_token() -> str | None:
    """Get the Slack Bot User OAuth Token.

    Priority:
    1. SLACK_TOKEN environment variable
    2. unified secret store

    Returns:
        str or None: Slack bot token or None if not configured
    """
    token = os.getenv("SLACK_TOKEN") or os.getenv("SLACK_API_TOKEN")
    if token:
        return token
    try:
        from alma.core.secrets import SECRET_SLACK_BOT_TOKEN, get_secret

        return get_secret(SECRET_SLACK_BOT_TOKEN)
    except Exception:
        return None


def get_slack_channel() -> str | None:
    """Get the default Slack channel for notifications.

    Priority:
    1. SLACK_CHANNEL environment variable
    2. slack_channel setting from settings.json

    Returns:
        str or None: Slack channel name or None if not configured
    """
    channel = os.getenv("SLACK_CHANNEL") or os.getenv("SLACK_DEFAULT_CHANNEL")
    if channel:
        return channel

    channel = get_setting("slack_channel")
    if channel:
        return channel

    return None


# Expose a dict-like interface for backward compatibility
def get_all_settings() -> dict[str, Any]:
    """Get all settings as a dictionary.

    Returns:
        Dict containing all settings
    """
    return _load_settings().copy()


def _load_env_files() -> None:
    """Load ``.env`` into the process environment at config-import time.

    Reads the OS-standard config-dir ``.env`` first (the canonical
    location, see ``get_env_file_path``), then a project-root ``.env`` as a
    backward-compatible fallback (older installs kept it next to the code).
    ``override=False`` so real shell / ``docker --env-file`` values win.
    Failures are demoted to a warning — env vars injected by the runtime
    still apply. Uses ``create=False`` so merely importing config does not
    materialise the config dir.
    """
    try:
        from dotenv import load_dotenv as _load_dotenv
    except ImportError:
        logger.debug("python-dotenv not installed — skipping .env load")
        return

    candidates: list[Path] = []
    try:
        candidates.append(get_config_dir(create=False) / ".env")
    except Exception as exc:  # pragma: no cover - defensive
        logger.debug("Could not resolve config-dir .env path: %s", exc)
    # Backward-compat: a `.env` next to the project root (pre-relocation).
    candidates.append(Path(__file__).resolve().parent.parent.parent / ".env")

    seen: set[Path] = set()
    for env_path in candidates:
        if env_path in seen:
            continue
        seen.add(env_path)
        if not env_path.exists():
            continue
        try:
            _load_dotenv(env_path, override=False)
            logger.debug("Loaded .env from %s", env_path)
        except (PermissionError, OSError, UnicodeDecodeError) as exc:
            logger.warning(
                "Could not load .env at %s (%s) — using environment vars only",
                env_path,
                exc,
            )


_load_env_files()
