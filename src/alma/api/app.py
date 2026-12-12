"""FastAPI application for ALMa REST API.

This module provides the main FastAPI application with all routes,
middleware, exception handlers, and OpenAPI documentation.
"""

import logging
import os
import sqlite3
import sys
import time
import uuid
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException, Request, Response, status
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from alma.api.compression import MediaAwareGZipMiddleware
from alma.api.deps import get_plugin_registry, open_db_connection, require_addon
from alma.api.models import HealthResponse, StatisticsResponse, VersionResponse
from alma.api.origin_guard import (
    OriginGuardMiddleware,
    allowed_origins,
)
from alma.api.routes import authors_router, papers_router, plugins_router
from alma.api.routes.activity import router as activity_router
from alma.api.routes.addons import router as addons_router
from alma.api.routes.ai import router as ai_router
from alma.api.routes.backup import router as backup_router
from alma.api.routes.bootstrap import router as bootstrap_router
from alma.api.routes.discovery import router as discovery_router
from alma.api.routes.extension import router as extension_router
from alma.api.routes.feed import router as feed_router
from alma.api.routes.feedback import router as feedback_router
from alma.api.routes.health import router as health_router
from alma.api.routes.home import router as home_router
from alma.api.routes.imports import router as imports_router
from alma.api.routes.inbox import router as inbox_router
from alma.api.routes.insights import router as insights_router
from alma.api.routes.lenses import router as lenses_router
from alma.api.routes.library import router as library_router
from alma.api.routes.library_mgmt import router as library_mgmt_router
from alma.api.routes.logs import install_log_handler
from alma.api.routes.logs import router as logs_router
from alma.api.routes.onboarding import router as onboarding_router
from alma.api.routes.reports import router as reports_router
from alma.api.routes.search import router as search_router
from alma.api.routes.settings import router as settings_router
from alma.api.routes.tags import router as tags_router
from alma.api.scheduler import (
    record_scheduler_start_failure,
    record_startup_task_failure,
    scheduler_readiness,
    setup_scheduler,
    shutdown_scheduler,
)
from alma.application.materialized_views import MaterializedViewReadError
from alma.config import get_db_path
from alma.core import addons
from alma.core.call_log import egress_down
from alma.core.fetch_outcome import SourceRequestError
from alma.core.logging import setup_logging
from alma.core.network_policy import ExternalAccessError
from alma.core.sql_helpers import standalone_paper_sql
from alma.version import get_app_version

logger = logging.getLogger(__name__)

# Application metadata. API_VERSION is the HTTP contract version (hand-bumped on
# breaking API changes); APP_VERSION tracks the release and derives from the
# single source of truth in pyproject.toml — see alma.version.
API_VERSION = "1.0.0"
APP_VERSION = get_app_version()
START_TIME = time.time()


# ============================================================================
# Lifespan Management
# ============================================================================


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan manager.

    Handles startup and shutdown events.
    """
    # Startup
    # Configure the root console handler first. Under uvicorn (Docker CMD / dev
    # runner) the __main__ block below never runs, so without this the root
    # logger has no stream handler; once install_log_handler() attaches the
    # ring buffer, Python's lastResort stderr fallback is suppressed and every
    # app log (including general_exception_handler's traceback) would vanish
    # from the console. setup_logging() before install keeps both: console + ring.
    setup_logging()
    logger.info(f"Starting ALMa API v{API_VERSION}")

    # Install the in-memory ring-buffer log handler for the /logs endpoint
    install_log_handler()

    # Validate storage locations and migrate any legacy ./data before the DB
    # is opened at its canonical (OS-standard / Docker-pinned) path. No-op in
    # Docker (DATA_DIR=/app/data is already the data) and on an existing
    # install; only acts when legacy data is found at the old location.
    try:
        from alma.core.storage_migration import validate_and_migrate_storage

        validate_and_migrate_storage()
    except Exception as e:
        # A halt (StorageMigrationHalt) is deliberately fatal — surface it.
        logger.error("Storage validation failed: %s", e)
        raise

    # A database from a newer ALMa stops startup here, before the first write.
    from alma.config import migrate_settings_schema, validate_settings_schema
    from alma.core.migrations import refuse_newer_database

    refuse_newer_database(get_db_path())

    # Upgrade and validate the forward-only settings schema before any optional
    # subsystem can read activation/configuration.
    migrate_settings_schema()
    validate_settings_schema()
    # A malformed egress proxy must stop startup, not route around the proxy;
    # an environment proxy that no source reads is named once in the log.
    from alma.core.http_sources import check_egress_route

    check_egress_route()

    # Initialise database schema ONCE (all DDL, seeds).
    # This keeps per-request get_db() lightweight and avoids lock contention.
    from alma.api.deps import init_db_schema

    init_db_schema()

    # Outgoing-call ledger: the one writer of `source_calls`, on its own thread.
    from alma.core.call_log import start_flusher

    start_flusher()

    # WAL checkpoints on their own thread, never inside a commit that holds the
    # writer gate (117 item 5e).
    from alma.core.wal_checkpointer import start_checkpointer

    start_checkpointer()

    from alma.api.routes.backup import clear_stale_export_snapshots

    clear_stale_export_snapshots(get_db_path())

    # First-run switches and add-on schema, after core bootstrap so an add-on
    # may rely on core tables, before the scheduler reads the switches.
    addon_conn = open_db_connection()
    try:
        addons.startup(addon_conn)
    finally:
        addon_conn.close()

    logger.info(
        "Integration plugins: %s",
        ", ".join(get_plugin_registry().ids()),
    )

    # Start the scheduler and register its periodic jobs. A failure keeps the
    # process up, so the Library and the logs stay reachable, and reads as 503
    # on /api/v1/health. Exiting would only turn it into a restart loop.
    try:
        setup_scheduler()
    except Exception as e:
        logger.error("Failed to start scheduler: %s", e, exc_info=True)
        record_scheduler_start_failure(e)

    # Persisted Health snapshots are served at once; the ONE start-up rebuild
    # behind them (the periodic floor when it is due, else the fingerprint-gated
    # refresh) is chosen and queued by `setup_scheduler`, never here as well.

    # One-time fill of the title index for papers that predate it (a
    # background operation in Activity; the triggers keep it current after).
    try:
        from alma.core.text_index import schedule_build_if_needed

        schedule_build_if_needed()
    except Exception as e:
        logger.warning(f"Failed to queue the title index build: {e}")
        record_startup_task_failure("title_index_build", "the title index build", e)

    # One-time strip of the "Abstract" label from stored abstracts (a background
    # operation in Activity; the paper writer strips it at ingest after that).
    try:
        from alma.services.abstract_cleanup import schedule_if_needed

        schedule_if_needed()
    except Exception as e:
        logger.warning(f"Failed to queue the abstract label strip: {e}")
        record_startup_task_failure("abstract_label_strip", "the abstract label strip", e)

    # One-time check of papers with stacked author rows (owner rule 6): queued
    # while any awaits a verdict, only when network work may start on its own.
    try:
        from alma.services.maintenance import schedule_authorship_check_if_needed

        schedule_authorship_check_if_needed()
    except Exception as e:
        logger.error(f"Failed to queue the authorship check: {e}", exc_info=True)
        record_startup_task_failure("authorship_check", "the stacked-authorship check", e)

    yield

    # Shutdown
    logger.info("Shutting down ALMa API")
    try:
        shutdown_scheduler()
    except Exception as e:
        logger.warning(f"Scheduler shutdown error: {e}")
    # After the scheduler, so the last calls its jobs made are written too.
    from alma.core.call_log import stop_flusher

    stop_flusher()
    from alma.core.wal_checkpointer import stop_checkpointer

    stop_checkpointer()


# ============================================================================
# FastAPI Application
# ============================================================================

app = FastAPI(
    title="ALMa API",
    description="""
    REST API for ALMa — Another Library Manager.

    This API provides endpoints for:
    - **Authors**: Manage monitored authors
    - **Papers**: Query and filter papers
    - **Plugins**: Configure messaging platform plugins
    - **System**: Health checks and statistics

    ## Authentication

    The API supports optional authentication via API key:
    - Set the `API_KEY` environment variable to enable authentication
    - Provide the key via `X-API-Key` header or `Bearer` token
    - If no `API_KEY` is set, all requests are allowed (the normal mode)
    - The web app sends no key, so setting `API_KEY` breaks the browser UI

    ## Cross-site requests

    Whatever the `API_KEY` setting, a browser page on another origin cannot change
    data: unsafe methods from it get `403`. A request whose `Host` is not `localhost`,
    an IP address or a listed address also gets `403`, on every method, which stops
    DNS rebinding. List your own address in `ALMA_ALLOWED_ORIGINS`. Requests without
    an `Origin` header (curl, scripts) pass once their `Host` is known.

    ## Rate Limiting

    Rate limiting will be implemented in a future version.

    ## Examples

    ### List all authors
    ```bash
    curl http://localhost:8000/api/v1/authors
    ```

    ### Add a new author
    ```bash
    curl -X POST http://localhost:8000/api/v1/authors \\
         -H "Content-Type: application/json" \\
         -d '{"scholar_id": "abc123xyz"}'
    ```

    ### Query papers
    ```bash
    curl "http://localhost:8000/api/v1/papers?min_year=2023&min_citations=10"
    ```

    ### Configure a plugin
    ```bash
    curl -X PUT http://localhost:8000/api/v1/plugins/slack/config \\
         -H "Content-Type: application/json" \\
         -d '{"config": {"api_token": "replace-with-real-slack-token", "channel": "#general"}}'
    ```
    """,
    version=API_VERSION,
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
    openapi_url="/openapi.json",
    contact={
        "name": "ALMa",
        "url": "https://github.com/costantinoai/alma-library-manager",
    },
    license_info={
        "name": "CC BY-NC 4.0",
        "url": "https://creativecommons.org/licenses/by-nc/4.0/",
    },
)


# ============================================================================
# Middleware
# ============================================================================

# One list decides which pages may read responses (CORS), which may send writes,
# and which names this server answers to (the origin guard added below, after the
# request logger). A malformed entry stops startup here, before any migration.
ALLOWED_ORIGINS = allowed_origins()

app.add_middleware(
    CORSMiddleware,
    # Listed origins only. Extensions are deliberately absent: the connector
    # fetches from its popup and background pages, and host_permissions exempt
    # those from CORS. An origin regex here added one thing only: any extension
    # with NO permissions could read the whole library. Their writes stay allowed
    # in the origin guard.
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# gzip keeps large JSON payloads compact. Served files (PDFs) and 206 range
# answers pass through uncompressed — see `alma.api.compression`.
app.add_middleware(MediaAwareGZipMiddleware, minimum_size=1024, compresslevel=5)


# No page may frame ALMa: with no login, a framed Reset button is one lured click
# from firing, and the origin guard cannot help because the frame is same-origin.
# The CSP names this directive only, so nothing else about the app or Swagger
# changes. Stored PDFs open as a top-level page (new tab), never in a frame.
SECURITY_HEADERS = {
    "X-Frame-Options": "DENY",
    "Content-Security-Policy": "frame-ancestors 'none'",
    "X-Content-Type-Options": "nosniff",
}


# Request logging middleware
@app.middleware("http")
async def log_requests(request: Request, call_next):
    """Log all incoming requests."""
    start_time = time.time()
    request_id = request.headers.get("X-Request-ID") or str(uuid.uuid4())

    # Idle-gating clock (task 37 A): stamp the in-memory "last user activity" time
    # for any user-initiated request, skipping background status polls. In-memory
    # only — never a DB write, so this is safe on a GET. Background
    # health/maintenance ops defer until this goes idle.
    #
    # Two skip signals (41.1): the app-wide GET /activity poll is excluded by
    # path, and any request carrying `X-Alma-Poll: 1` is a timer-driven refetch
    # from an open tab (feed/discovery/status polling) — NOT user presence. Using
    # the header instead of a path allow-list means real navigation to those same
    # endpoints still counts, so an open-but-untouched tab no longer pins the app
    # "active" and starves background enrichment.
    from alma.core.user_activity import is_user_activity_path, touch_user_activity

    if not request.headers.get("X-Alma-Poll") and is_user_activity_path(request.url.path):
        touch_user_activity()

    # Process request. Outgoing calls made while serving it are logged under
    # this request in the outgoing-call ledger (`core.call_log`); a job it
    # starts logs its own calls under its job id.
    from alma.core.call_log import request_scope

    with request_scope(request.method, request.url.path):
        response = await call_next(request)

    # Health assessment is precomputed, never rebuilt by a GET. Successful
    # mutations debounce one background refresh through the shared coordinator;
    # terminal Activity jobs trigger the same coordinator in scheduler.py.
    if response.status_code < 400:
        try:
            from alma.services.health_snapshots import (
                mutation_may_change_health,
                request_refresh,
            )

            if mutation_may_change_health(request.method, request.url.path):
                request_refresh(delay_seconds=2)
        except Exception:
            logger.debug("Health snapshot mutation refresh unavailable", exc_info=True)

    # Log request details
    process_time = time.time() - start_time
    logger.info(
        f"{request.method} {request.url.path} "
        f"status={response.status_code} "
        f"duration={process_time:.3f}s "
        f"request_id={request_id}"
    )

    # Add custom header
    response.headers["X-Process-Time"] = str(process_time)
    response.headers["X-Request-ID"] = request_id
    for name, value in SECURITY_HEADERS.items():
        response.headers.setdefault(name, value)

    return response


# Added last so it runs first: a refused request reaches no route, no activity
# clock and no health refresh. CORS does not stop a request being sent; this does.
app.add_middleware(OriginGuardMiddleware, origins=ALLOWED_ORIGINS)


# ============================================================================
# Exception Handlers
# ============================================================================


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    """Handle validation errors.

    ``exc.errors()`` is not JSON-ready: a body that is not valid JSON comes back
    as raw bytes under ``input``, and a validator's error is an exception object
    under ``ctx``. The bytes decode leniently because they are whatever the
    client sent, so a bad body can never turn this 422 into a 500.
    """
    logger.warning(f"Validation error: {exc}")
    return JSONResponse(
        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
        content={
            "error": "ValidationError",
            "message": "Request validation failed",
            "detail": jsonable_encoder(
                exc.errors(),
                custom_encoder={bytes: lambda raw: raw.decode("utf-8", "replace")},
            ),
        },
    )


@app.exception_handler(sqlite3.OperationalError)
async def sqlite_lock_exception_handler(request: Request, exc: sqlite3.OperationalError):
    """Surface transient SQLite write-lock contention as retryable (503).

    A "database is locked/busy" that escapes ``run_with_lock_retry`` /
    ``run_write_unit`` is a *transient* condition — the client should retry,
    not show a fatal error. 503 + ``Retry-After`` is the truthful status;
    the frontend api layer retries these automatically. Every other
    OperationalError (corruption, readonly, schema) is a real bug and falls
    through to the generic 500 path.
    """
    from alma.core.db_retry import is_transient_lock_error

    if is_transient_lock_error(exc):
        logger.warning(
            f"Transient SQLite lock escaped retries on "
            f"{request.method} {request.url.path} — returning 503"
        )
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            headers={"Retry-After": "1"},
            content={
                "error": "DatabaseBusy",
                "message": "Database briefly locked — retry",
                "detail": "Database briefly locked — retry",
            },
        )
    return await general_exception_handler(request, exc)


@app.exception_handler(MaterializedViewReadError)
async def materialized_view_read_exception_handler(
    request: Request, exc: MaterializedViewReadError
):
    """A stored view that cannot be READ is unavailable (503), never empty.

    One handler rather than a try/except per route, so every consumer of the
    materialized-view layer is truthful by default — including the ones nobody
    remembered to wrap. Previously these reads returned a cache miss, and the
    routes dutifully answered "not built yet" (202) or served an empty payload,
    which is the app asserting something it does not know.
    """
    logger.error(
        f"Stored view {exc.view_key!r} unreadable on "
        f"{request.method} {request.url.path}: {exc.cause}"
    )
    return JSONResponse(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        headers={"Retry-After": "5"},
        content={
            "error": "StoredViewUnavailable",
            "message": exc.message,
            "detail": f"{exc.recovery} Cause: {exc.cause}",
        },
    )


@app.exception_handler(ExternalAccessError)
async def external_access_exception_handler(request: Request, exc: ExternalAccessError):
    """The network switch is off or a provider quota is spent: nothing was sent.

    409, not 5xx: the server did not fail — the app's own state (a Settings
    switch, a spent daily quota) conflicts with the request, and the message
    says how to change it. Not 503 either: the frontend retries every 503, and
    retrying cannot turn a switch back on.
    """
    logger.info(
        f"External access blocked on {request.method} {request.url.path}: {exc}"
    )
    return JSONResponse(
        status_code=status.HTTP_409_CONFLICT,
        content={
            "error": type(exc).__name__,
            "message": str(exc),
            "detail": str(exc),
        },
    )


@app.exception_handler(SourceRequestError)
async def source_request_exception_handler(request: Request, exc: SourceRequestError):
    """A provider request failed (outage, rate limit, malformed answer): 502.

    One handler instead of a try/except per route (ledger 106 step 6a). The
    lookups raise instead of answering "not found", so a route asking OpenAlex,
    ORCID, Semantic Scholar or Crossref in the request says the provider failed
    and names it. 502, not 503: the frontend retries every 503 at once (that is
    the SQLite lock contract), and hammering a provider that just said "slow
    down" makes it worse. Nothing was written, so the user can simply try again.
    """
    logger.warning(f"Provider request failed on {request.method} {request.url.path}: {exc}")
    headers = {"Retry-After": "600"} if exc.rate_limited else None
    return JSONResponse(
        status_code=status.HTTP_502_BAD_GATEWAY,
        headers=headers,
        content={
            "error": "SourceUnavailable",
            "message": f"{exc.source} is unavailable right now. Nothing was changed, try again later.",
            "detail": str(exc),
        },
    )


@app.exception_handler(Exception)
async def general_exception_handler(request: Request, exc: Exception):
    """Handle uncaught exceptions."""
    logger.error(f"Unhandled exception: {exc}", exc_info=True)
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={
            "error": "InternalServerError",
            "message": "An unexpected error occurred",
            "detail": None,
        },
    )


# ============================================================================
# Root Routes
# ============================================================================


@app.get("/api")
async def api_root():
    """API root endpoint."""
    return {
        "name": "ALMa API",
        "version": API_VERSION,
        "status": "operational",
        "documentation": "/docs",
        "endpoints": {
            "health": "/api/v1/health",
            "version": "/api/v1/version",
            "authors": "/api/v1/authors",
            "papers": "/api/v1/papers",
            "plugins": "/api/v1/plugins",
            "stats": "/api/v1/stats",
        },
    }


# ============================================================================
# System Routes
# ============================================================================


@app.get(
    "/api/v1/health",
    response_model=HealthResponse,
    summary="Health check",
    description=(
        "Readiness of this process. 503 means the database or the required "
        "scheduler failed, or the newest outgoing calls all failed to connect "
        "(egress down). Nothing is sent to a provider to answer this."
    ),
    responses={
        503: {
            "model": HealthResponse,
            "description": "Database or scheduler failed, or egress down",
        }
    },
    tags=["system"],
)
def health_check(response: Response):
    """Report whether this process can do its job.

    Docker and the deploy script act on the status code. It is 503 for a
    local failure (database, scheduler) and when ALMa cannot reach out at all:
    the newest outgoing calls, to any provider, all failed to connect (an
    egress proxy that is stopped, no route, no DNS). That comes from
    the outgoing-call ledger (`core.call_log.egress_down`), never from a call
    made here, and one answer from any provider, even a 429 or a 503, keeps it
    200: a provider that is down or slow does not mark ALMa unhealthy.

    Runs as a sync handler so the SQLite probe goes through the anyio
    threadpool instead of the event loop. A blocked event loop would make
    health checks lie about the rest of the system being responsive.
    """
    # The file check comes first because connecting would create a missing
    # database, and reading `papers` proves this is ALMa's database: `SELECT 1`
    # succeeds on an empty file and never touches the disk.
    database_ok = True
    egress_outage = None
    try:
        if not get_db_path().is_file():
            raise FileNotFoundError(get_db_path())
        db = open_db_connection()
        try:
            db.execute("SELECT 1 FROM papers LIMIT 1").fetchone()
            # Whether the newest outgoing calls all failed to connect: read
            # from the call log, no request is sent.
            egress_outage = egress_down(db)
        finally:
            db.close()
    except Exception as e:
        logger.error(f"Database health check failed: {e}")
        database_ok = False

    scheduler = scheduler_readiness()
    # The body says since when and why, for `docker inspect` and the deploy script.
    egress_detail = None
    if egress_outage is not None:
        egress_detail = (
            f"The last {egress_outage['calls']} outgoing calls "
            f"({', '.join(egress_outage['sources'])}, {egress_outage['since']} to "
            f"{egress_outage['last_at']} UTC) all failed to connect: {egress_outage['cause']}"
        )
    healthy = database_ok and scheduler != "failed" and egress_outage is None
    service_status = "healthy" if healthy else "unhealthy"
    if not healthy:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE

    uptime = time.time() - START_TIME

    return HealthResponse(
        status=service_status,
        # The release version (pyproject-derived), not the HTTP contract
        # version — "which build is running" is what a health probe answers.
        # The contract version stays available at /api/v1/version.
        version=APP_VERSION,
        uptime_seconds=uptime,
        database_ok=database_ok,
        scheduler=scheduler,
        egress="down" if egress_outage is not None else "ok",
        egress_detail=egress_detail,
    )


@app.get(
    "/api/v1/version",
    response_model=VersionResponse,
    summary="Version information",
    description="Get version information for the API and application.",
    tags=["system"],
)
async def version_info():
    """Get version information.

    Returns:
        VersionResponse: Version details

    Example:
        ```bash
        curl http://localhost:8000/api/v1/version
        ```
    """
    return VersionResponse(
        api_version=API_VERSION,
        app_version=APP_VERSION,
        python_version=f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}",
    )


@app.get(
    "/api/v1/stats",
    response_model=StatisticsResponse,
    summary="Overall statistics",
    description="Get aggregate statistics about the system.",
    tags=["system"],
)
def get_statistics():
    """Get overall system statistics.

    Sync handler: the aggregate COUNTs go through the anyio threadpool so they
    do not block the event loop under concurrent load.
    """
    try:
        # Get all counts from the unified DB
        db = open_db_connection()
        try:
            cursor = db.execute("SELECT COUNT(*) as count FROM authors")
            total_authors = cursor.fetchone()["count"]

            # Works, not rows: a version absorbed into its published paper and a
            # component of one are the same work, and counting them again makes
            # the headline figure disagree with every list it summarises.
            cursor = db.execute(
                f"SELECT COUNT(*) as count FROM papers p WHERE {standalone_paper_sql('p')}"
            )
            total_publications = cursor.fetchone()["count"]

            cursor = db.execute(
                "SELECT COALESCE(SUM(cited_by_count), 0) as total FROM papers p "
                f"WHERE {standalone_paper_sql('p')}"
            )
            total_citations = cursor.fetchone()["total"] or 0
        finally:
            db.close()

        # Delivery-channel stats: how many are actually CONFIGURED. The old
        # count keyed on whether a plugin instance happened to be cached in the
        # process, so it read 0 until something sent a message.
        registry = get_plugin_registry()
        configured_plugins = len(
            [entry for entry in registry.describe_all() if entry["configured"]]
        )

        return StatisticsResponse(
            total_authors=total_authors,
            total_publications=total_publications,
            total_citations=int(total_citations),
            active_jobs=0,  # TODO: Implement jobs
            configured_plugins=configured_plugins,
        )

    except Exception as e:
        logger.error(f"Error retrieving statistics: {e}")
        return StatisticsResponse(
            total_authors=0,
            total_publications=0,
            total_citations=0,
            active_jobs=0,
            configured_plugins=0,
        )


# ============================================================================
# API Routes
# ============================================================================

# Mount API routers with v1 prefix
app.include_router(authors_router, prefix="/api/v1")
app.include_router(papers_router, prefix="/api/v1")
app.include_router(plugins_router, prefix="/api/v1")
app.include_router(settings_router, prefix="/api/v1")
app.include_router(library_router, prefix="/api/v1/library", tags=["library"])
app.include_router(imports_router, prefix="/api/v1/library", tags=["library-import"])
app.include_router(discovery_router, prefix="/api/v1/discovery", tags=["discovery"])
app.include_router(feed_router, prefix="/api/v1/feed", tags=["feed"])
app.include_router(lenses_router, prefix="/api/v1/lenses", tags=["discovery-lenses"])
app.include_router(insights_router, prefix="/api/v1/insights", tags=["insights"])
app.include_router(health_router, prefix="/api/v1/health", tags=["health"])
app.include_router(library_mgmt_router, prefix="/api/v1/library-mgmt", tags=["library-management"])
app.include_router(logs_router, prefix="/api/v1/logs", tags=["logs"])
app.include_router(activity_router, prefix="/api/v1/activity", tags=["activity"])
app.include_router(ai_router, prefix="/api/v1/ai", tags=["ai"])
app.include_router(tags_router, prefix="/api/v1/tags", tags=["tags"])
app.include_router(feedback_router, prefix="/api/v1/feedback", tags=["feedback"])
app.include_router(search_router, prefix="/api/v1", tags=["search"])
app.include_router(backup_router, prefix="/api/v1", tags=["backup"])
app.include_router(reports_router, prefix="/api/v1/reports", tags=["reports"])
app.include_router(home_router, prefix="/api/v1/home", tags=["home"])
app.include_router(bootstrap_router, prefix="/api/v1", tags=["bootstrap"])
app.include_router(extension_router, prefix="/api/v1/extension", tags=["extension"])
app.include_router(inbox_router, prefix="/api/v1/inbox", tags=["inbox"])
app.include_router(onboarding_router, prefix="/api/v1", tags=["onboarding"])
app.include_router(addons_router, prefix="/api/v1")

# Every add-on router is always mounted, behind a gate answering 404 while the
# add-on is off. Runs before the frontend catch-all below.
for _addon in addons.present():
    for _router, _prefix, _tags in _addon.routers():
        app.include_router(
            _router,
            prefix=_prefix,
            tags=list(_tags),
            dependencies=[Depends(require_addon(_addon.id))],
        )

# ============================================================================
# React Frontend (Production Build)
# ============================================================================

# Resolve the frontend dist directory (development layout or Docker layout)
_frontend_dist = os.path.join(os.path.dirname(__file__), "../../../frontend/dist")
if not os.path.exists(_frontend_dist):
    _frontend_dist = "/app/frontend/dist"

if os.path.exists(_frontend_dist):
    # Serve static assets (JS, CSS, images) under /assets
    _assets_dir = os.path.join(_frontend_dist, "assets")
    if os.path.exists(_assets_dir):
        app.mount("/assets", StaticFiles(directory=_assets_dir), name="frontend-assets")

    # Catch-all: serve real dist files when they exist, else 404.
    #
    # The SPA uses hash-based client routing (`#/feed`, `#/library`,
    # ...), so the HTTP path is always `/` for in-app navigation —
    # the route lives in the URL fragment, which never reaches the
    # server. That means a defensive fallback to index.html for
    # arbitrary unknown paths has no legitimate consumer: the only
    # things that hit it are (a) external clients probing wrong
    # paths and (b) frontend bugs calling an unprefixed API path,
    # both of which would silently receive `text/html` and log as
    # 200 OK — masking the bug and bloating the access log. We
    # 404 those paths instead so misuse is visible.
    #
    # Vite puts frontend/public/ files at the root of dist
    # (favicon.svg, manifest.webmanifest, mask-icon.svg, brand/,
    # ...), so resolving by file existence covers every public
    # asset uniformly without per-prefix mounts.
    #
    # Path-traversal guard: rebuild the requested path under
    # _frontend_dist with realpath and verify it stays inside.
    # These files keep their name across releases, so a browser must revalidate
    # them. Left to its own heuristic, Safari kept an old index.html after an
    # upgrade and ran the old bundle against the new API.
    _REVALIDATE = {"Cache-Control": "no-cache"}

    @app.get("/{full_path:path}")
    async def serve_frontend(full_path: str):
        """Serve a real dist file if it exists, else 404."""
        if full_path.startswith(("api/", "docs", "redoc", "openapi", "static")):
            raise HTTPException(status_code=404, detail="Not found")

        if not full_path:
            index_path = os.path.join(_frontend_dist, "index.html")
            if os.path.exists(index_path):
                return FileResponse(index_path, headers=_REVALIDATE)
            raise HTTPException(status_code=404, detail="Frontend not built")

        candidate = os.path.realpath(os.path.join(_frontend_dist, full_path))
        dist_root = os.path.realpath(_frontend_dist)
        if candidate.startswith(dist_root + os.sep) and os.path.isfile(candidate):
            return FileResponse(candidate, headers=_REVALIDATE)

        raise HTTPException(status_code=404, detail="Not found")

    logger.info("React frontend mounted from %s", _frontend_dist)


# ============================================================================
# Main Entry Point
# ============================================================================

if __name__ == "__main__":
    import uvicorn

    # Configure logging
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
    )

    # Run server
    uvicorn.run(
        "app:app",
        host=os.getenv("API_HOST", "0.0.0.0"),
        port=int(os.getenv("API_PORT", 8000)),
        reload=os.getenv("DEBUG", "false").lower() == "true",
        log_level="info",
    )
