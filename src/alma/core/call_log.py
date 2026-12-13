"""The outgoing-call ledger: one row per HTTP attempt ALMa sends outside.

Owner's rule (ledger 106 item i, 2026-11-08): every call ALMa makes to a source
is logged, linked to the Activity job that made it, with the response and
whether an API key was sent and accepted. "We need to know what is reaching
out."

What this module owns, in the order a call meets it:

1. **Who is calling** — :func:`job_scope` / :func:`request_scope` bind the
   caller (an Activity job, an HTTP request, or neither) to a context variable.
   The scheduler, ``OperationRunner`` and the request middleware set it;
   ``core.concurrency.bounded_thread_pool`` carries it into worker threads.
2. **The record** — :func:`record_attempt` is called by the one transport,
   ``core.http_sources.SourceHttpClient._send`` (OpenAlex included), once per
   attempt, and by the hooks ``core.http_sources`` puts on the clients a
   third-party SDK owns (Google Scholar, Zotero, Slack, the Hugging Face hub),
   once per response. It builds a
   ~300-byte row and appends it to an in-memory queue. It never touches the
   database and never blocks the call: the queue is bounded and drops its
   OLDEST row when full, counting every drop.
3. **The write** — :func:`flush` drains the queue into ``source_calls`` on its
   own connection through :func:`alma.core.db_write.write_section`. A daemon
   flusher (:func:`start_flusher` / :func:`stop_flusher`, run by the app
   lifespan) calls it every few seconds; tests call it directly. A flush asked
   for by a thread that holds the writer gate does nothing: the rows wait for
   the flusher, so a call log can never open a nested write unit or hold the
   write lock across a request.
4. **Retention** — :func:`prune_source_calls` deletes rows older than
   :data:`SOURCE_CALL_RETENTION_DAYS`, from the housekeeping pass.
5. **Reads** — :func:`list_job_calls` and :func:`job_call_summary` back the
   Activity API; :func:`egress_down` tells Health and Connections that no
   outgoing call has connected lately.

What a row never holds: a key, a token, a contact email. Credential-like query
parameters are stripped from the endpoint, and every value that was sent as a
credential is scrubbed from the error text and the failure excerpt.
"""

from __future__ import annotations

import contextvars
import logging
import sqlite3
import threading
import time
from collections import deque
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import timedelta
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit

from alma.core.redaction import redact_sensitive_text
from alma.core.time import utcnow

logger = logging.getLogger(__name__)

# --- Schema ------------------------------------------------------------------

SOURCE_CALLS_DDL: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS source_calls (
        id INTEGER PRIMARY KEY,
        at TEXT NOT NULL,
        job_id TEXT,
        caller TEXT NOT NULL,
        request_path TEXT,
        source TEXT NOT NULL,
        method TEXT NOT NULL,
        host TEXT,
        endpoint TEXT NOT NULL,
        attempt INTEGER NOT NULL,
        status INTEGER,
        error TEXT,
        latency_ms INTEGER NOT NULL,
        response_bytes INTEGER,
        retry_after TEXT,
        key_sent INTEGER NOT NULL DEFAULT 0,
        key_accepted INTEGER,
        excerpt TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_source_calls_job ON source_calls(job_id)",
    "CREATE INDEX IF NOT EXISTS idx_source_calls_source_at ON source_calls(source, at)",
)

#: Rows older than this are deleted by the housekeeping pass.
SOURCE_CALL_RETENTION_DAYS = 14
#: A failed call keeps at most this much of its response body.
EXCERPT_MAX_BYTES = 2048
#: The queue holds at most this many unwritten rows; beyond it the oldest go.
MAX_PENDING_ROWS = 5000
#: How often the flusher drains the queue.
FLUSH_INTERVAL_SECONDS = 2.0
_FLUSH_BATCH_ROWS = 500
_PRUNE_CHUNK_ROWS = 5000
_ENDPOINT_MAX_CHARS = 500
_ERROR_MAX_CHARS = 300

# Names whose VALUE is a credential: a header, a query parameter or a form field.
_KEY_HEADERS = frozenset({"x-api-key", "authorization", "api-key", "x-api-token", "zotero-api-key"})
_KEY_FIELDS = frozenset({"api_key", "apikey", "key", "token", "access_token", "member_key"})
# Identity, not a credential: never in the endpoint, never in the excerpt, but
# sending it is not "a key was used".
_CONTACT_FIELDS = frozenset({"mailto", "email"})


# --- 1. Who is calling ---------------------------------------------------------


@dataclass(frozen=True)
class CallOrigin:
    """What a call is made for: an Activity job, an HTTP request, or neither."""

    caller: str  # "job" | "request" | "other"
    job_id: str | None = None
    request_path: str | None = None


_NO_ORIGIN = CallOrigin(caller="other")
_ORIGIN: contextvars.ContextVar[CallOrigin] = contextvars.ContextVar(
    "alma_call_origin", default=_NO_ORIGIN
)


@contextmanager
def job_scope(job_id: str | None) -> Iterator[None]:
    """Attribute every outgoing call made inside the block to Activity job ``job_id``.

    Nests: an operation run inside a job owns its own calls, and the outer job
    takes over again when it ends. A blank id leaves the current origin alone.
    """
    if not job_id:
        yield
        return
    token = _ORIGIN.set(CallOrigin(caller="job", job_id=str(job_id)))
    try:
        yield
    finally:
        _ORIGIN.reset(token)


@contextmanager
def request_scope(method: str, path: str) -> Iterator[None]:
    """Attribute calls made while serving an HTTP request to that request."""
    token = _ORIGIN.set(CallOrigin(caller="request", request_path=f"{method.upper()} {path}"[:200]))
    try:
        yield
    finally:
        _ORIGIN.reset(token)


def current_origin() -> CallOrigin:
    """The caller of an outgoing call made now, on this thread."""
    return _ORIGIN.get()


def current_job_id() -> str | None:
    """The Activity job this thread is working for, or None."""
    return _ORIGIN.get().job_id


def bind_origin(origin: CallOrigin) -> None:
    """Set ``origin`` on a worker thread that a job or a request started.

    Context variables do not cross a thread boundary on their own, so a pool
    initializer (``core.concurrency.bounded_thread_pool``) captures
    :func:`current_origin` where the pool is built and calls this in each worker.
    """
    _ORIGIN.set(origin)


# --- 2. The record -------------------------------------------------------------

_queue_lock = threading.Lock()
_pending: deque[tuple] = deque()
_stats = {"recorded": 0, "written": 0, "dropped": 0}
_dropped_unreported = 0


def record_attempt(
    *,
    source: str,
    method: str,
    url: str,
    params: Any = None,
    headers: Mapping[str, Any] | None = None,
    data: Any = None,
    attempt: int,
    started: float,
    response: Any = None,
    error: BaseException | None = None,
    body_read: bool = True,
    hold: bool = False,
    answer_error: str | None = None,
    key_rejected: bool = False,
) -> HeldAttempt | None:
    """Queue one row for one attempt. Called by the transports and their SDK hooks, never by a source.

    ``started`` is the ``time.monotonic()`` taken just before the request was
    sent; ``attempt`` is 1 for the first try. ``response`` is the answer (any
    status) or None when ``error`` (a timeout, a refused connection) ended the
    attempt. ``body_read`` is False for a streamed response: its body belongs
    to the caller, so the size comes from ``Content-Length`` and no excerpt is
    taken.

    ``answer_error`` names an error a provider answered inside a 2xx body
    (Slack's ``ok: false``): the row is a failed call with that error and its
    excerpt; ``key_rejected`` says the error was a refused credential, so a
    sent key reads as not accepted.

    ``hold=True`` (a streamed response the transport itself reads next, such as
    a guarded non-streamed request) builds the row but does not queue it: the
    returned :class:`HeldAttempt` goes to :func:`release_attempt` once the body
    is read, so a failed call still keeps its excerpt. The caller releases it
    in a ``finally``.

    Never raises and never blocks: a logging fault must not fail the call it
    describes, so it is reported at WARNING and the call goes on.
    """
    try:
        row = _build_row(
            source=source, method=method, url=url, params=params, headers=headers, data=data,
            attempt=attempt, started=started, response=response, error=error, body_read=body_read,
            answer_error=answer_error, key_rejected=key_rejected,
        )
        held = (
            HeldAttempt(row=list(row), secrets=_credentials(params, headers, data)[1])
            if hold
            else None
        )
    except Exception:
        logger.warning("Outgoing-call log could not describe a %s call", source, exc_info=True)
        return None
    if held is not None:
        return held
    _queue_row(row)
    return None


@dataclass
class HeldAttempt:
    """A built row waiting for its body (see ``record_attempt(hold=True)``)."""

    row: list[Any]
    secrets: list[str]
    released: bool = False


def release_attempt(held: HeldAttempt | None, body: bytes | None = None) -> None:
    """Queue a held row, with the size and failure excerpt of ``body`` when read.

    ``body`` is the response body the transport read after the attempt was
    recorded; None when it was not read (the caller streams it, or the read
    failed), and the row keeps what ``record_attempt`` knew. The excerpt is
    taken and redacted by the same :func:`_excerpt` as a body read at once.
    Releasing twice queues once. Never raises.
    """
    if held is None or held.released:
        return
    held.released = True
    try:
        if body is not None:
            held.row[_ROW_RESPONSE_BYTES] = len(body)
            status = held.row[_ROW_STATUS]
            if status is None or not 200 <= status < 300:
                held.row[_ROW_EXCERPT] = _excerpt(body, held.secrets) or None
    except Exception:
        logger.warning("Outgoing-call log could not attach a response body", exc_info=True)
    _queue_row(tuple(held.row))


def _queue_row(row: tuple) -> None:
    _enqueue(row)
    if len(_pending) >= _FLUSH_BATCH_ROWS:
        _wake.set()


def _enqueue(row: tuple) -> None:
    global _dropped_unreported
    with _queue_lock:
        if len(_pending) >= MAX_PENDING_ROWS:
            # The database is slower than the calls. Keep the newest rows and
            # count the loss; the HTTP call must never wait for the log.
            _pending.popleft()
            _stats["dropped"] += 1
            _dropped_unreported += 1
        _pending.append(row)
        _stats["recorded"] += 1


def stats() -> dict[str, int]:
    """Counters since the process started: recorded, written, dropped, pending."""
    with _queue_lock:
        return {**_stats, "pending": len(_pending)}


def _build_row(
    *,
    source: str,
    method: str,
    url: str,
    params: Any,
    headers: Mapping[str, Any] | None,
    data: Any,
    attempt: int,
    started: float,
    response: Any,
    error: BaseException | None,
    body_read: bool,
    answer_error: str | None = None,
    key_rejected: bool = False,
) -> tuple:
    latency_ms = max(0, int(round((time.monotonic() - started) * 1000)))
    key_sent, secrets = _credentials(params, headers, data)
    host, endpoint = _endpoint(url, params, secrets)
    status: int | None = None
    response_bytes: int | None = None
    retry_after: str | None = None
    excerpt: str | None = None
    error_text: str | None = None
    if response is not None:
        status = int(getattr(response, "status_code", 0) or 0) or None
        response_headers = getattr(response, "headers", None) or {}
        retry_after = _header(response_headers, "retry-after")
        if retry_after:
            retry_after = retry_after[:64]
        if body_read:
            body = _body(response)
            response_bytes = len(body) if body is not None else None
            if status is None or not 200 <= status < 300 or answer_error:
                excerpt = (
                    (_excerpt(body, secrets) or None)
                    if body is not None
                    else "(the response body could not be read)"
                )
        else:
            length = _header(response_headers, "content-length")
            response_bytes = int(length) if length and length.isdigit() else None
        if status is None or not 200 <= status < 300:
            error_text = f"HTTP {status}" if status else "HTTP (no status)"
        elif answer_error:
            error_text = _scrub(str(answer_error), secrets)[:_ERROR_MAX_CHARS]
    elif error is not None:
        error_text = _scrub(f"{type(error).__name__}: {error}", secrets)[:_ERROR_MAX_CHARS]
    key_accepted: int | None = None
    if key_sent and status is not None:
        if status in (401, 403) or key_rejected:
            key_accepted = 0
        elif 200 <= status < 300:
            key_accepted = 1
    origin = current_origin()
    # Keep the _ROW_* indexes below in step with this order.
    return (
        utcnow().isoformat(),
        origin.job_id,
        origin.caller,
        origin.request_path,
        str(source or "unknown")[:64],
        str(method or "GET").upper()[:10],
        host,
        endpoint,
        max(1, int(attempt)),
        status,
        error_text,
        latency_ms,
        response_bytes,
        retry_after,
        1 if key_sent else 0,
        key_accepted,
        excerpt,
    )


# Positions in a row tuple that :func:`release_attempt` fills in.
_ROW_STATUS = 9
_ROW_RESPONSE_BYTES = 12
_ROW_EXCERPT = 16


def _header(headers: Mapping[str, Any], name: str) -> str | None:
    value = headers.get(name)
    return str(value).strip() if value else None


def _items(value: Any) -> list[tuple[str, Any]]:
    """Name/value pairs of a params or form mapping (dict, pairs, or neither)."""
    if isinstance(value, Mapping):
        return [(str(k), v) for k, v in value.items()]
    if isinstance(value, (list, tuple)):
        return [(str(pair[0]), pair[1]) for pair in value if isinstance(pair, (list, tuple)) and len(pair) == 2]
    return []


def _credentials(params: Any, headers: Mapping[str, Any] | None, data: Any) -> tuple[bool, list[str]]:
    """Whether a credential was sent, and every value that must never be stored."""
    key_sent = False
    secrets: list[str] = []
    for name, value in (headers or {}).items():
        if str(name).lower() in _KEY_HEADERS and value:
            key_sent = True
            text = str(value)
            secrets.append(text)
            scheme, _, token = text.partition(" ")
            if token and scheme.lower() in ("bearer", "token", "basic"):
                secrets.append(token)
    for name, value in _items(params) + _items(data):
        lowered = name.lower()
        if lowered in _KEY_FIELDS and value not in (None, ""):
            key_sent = True
            secrets.append(str(value))
        elif lowered in _CONTACT_FIELDS and value not in (None, ""):
            secrets.append(str(value))
    # Longest first, so a token is never left behind by a shorter match inside it.
    return key_sent, sorted({s for s in secrets if len(s) >= 3}, key=len, reverse=True)


def sent_credentials(params: Any, headers: Mapping[str, Any] | None, data: Any = None) -> list[str]:
    """Every value a request carries as a key or a contact (what pacing keys on; never stored)."""
    return _credentials(params, headers, data)[1]


def _scrub(text: str, secrets: list[str]) -> str:
    for secret in secrets:
        text = text.replace(secret, "[REDACTED]")
    return redact_sensitive_text(text)


def _endpoint(url: str, params: Any, secrets: list[str]) -> tuple[str | None, str]:
    """``(host, path?query)`` with every credential and contact parameter removed."""
    parts = urlsplit(str(url or ""))
    pairs = parse_qsl(parts.query, keep_blank_values=True) + [
        (name, item)
        for name, value in _items(params)
        for item in (value if isinstance(value, (list, tuple)) else [value])
        if item is not None
    ]
    kept = [
        (name, str(value))
        for name, value in pairs
        if name.lower() not in _KEY_FIELDS and name.lower() not in _CONTACT_FIELDS
    ]
    endpoint = parts.path or "/"
    if kept:
        endpoint = f"{endpoint}?{urlencode(kept)}"
    return (parts.hostname or None), _scrub(endpoint, secrets)[:_ENDPOINT_MAX_CHARS]


def _body(response: Any) -> bytes | None:
    """The body of an already-read response, or None when it cannot be read."""
    try:
        content = response.content
    except Exception:
        return None
    if isinstance(content, str):
        return content.encode("utf-8", "replace")
    if isinstance(content, (bytes, bytearray)):
        return bytes(content)
    return None


def _excerpt(body: bytes, secrets: list[str]) -> str:
    text = body[:EXCERPT_MAX_BYTES].decode("utf-8", "replace")
    return _scrub(text, secrets)[:EXCERPT_MAX_BYTES]


# --- 3. The write --------------------------------------------------------------

_INSERT_SQL = """
    INSERT INTO source_calls (
        at, job_id, caller, request_path, source, method, host, endpoint, attempt,
        status, error, latency_ms, response_bytes, retry_after, key_sent,
        key_accepted, excerpt
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""
# One flush at a time, so rows reach the table in the order they were queued.
_flush_lock = threading.Lock()


def flush(*, db_path: str | None = None) -> int:
    """Write every queued row to ``source_calls``; return how many were written.

    Runs on its own connection inside :func:`write_section`. Called from a
    thread that holds the writer gate (inside a write unit) it writes nothing
    and returns 0: the rows stay queued for the flusher, because a second
    write unit on this thread would be a nested unit.

    A batch that cannot be written (no table, a locked database) is counted as
    dropped and logged at WARNING; the queue is never re-filled with it, so a
    missing table cannot grow memory without bound.
    """
    from alma.core.db_write import gate_held_by_current_thread

    if gate_held_by_current_thread():
        return 0
    written = 0
    with _flush_lock:
        while True:
            batch, dropped = _take_batch()
            if dropped:
                logger.warning(
                    "Outgoing-call log dropped %d row(s): the queue was full (%d rows)",
                    dropped,
                    MAX_PENDING_ROWS,
                )
            if not batch:
                return written
            try:
                _write_batch(batch, db_path)
            except Exception:
                with _queue_lock:
                    _stats["dropped"] += len(batch)
                logger.warning("Outgoing-call log could not write %d row(s)", len(batch), exc_info=True)
                return written
            written += len(batch)
            with _queue_lock:
                _stats["written"] += len(batch)


def _take_batch() -> tuple[list[tuple], int]:
    global _dropped_unreported
    with _queue_lock:
        count = min(_FLUSH_BATCH_ROWS, len(_pending))
        batch = [_pending.popleft() for _ in range(count)]
        dropped, _dropped_unreported = _dropped_unreported, 0
    return batch, dropped


def _write_batch(batch: list[tuple], db_path: str | None) -> None:
    from alma.config import get_db_path
    from alma.core.database import connect_scholar_db
    from alma.core.db_write import write_section

    conn = connect_scholar_db(str(db_path or get_db_path()))
    try:
        with write_section(conn, label="source_calls flush"):
            conn.executemany(_INSERT_SQL, batch)
    finally:
        conn.close()


_wake = threading.Event()
_stop = threading.Event()
_flusher: threading.Thread | None = None
_flusher_lock = threading.Lock()


def start_flusher() -> None:
    """Start the background flusher (idempotent). The app lifespan calls this.

    The database path is fixed when the flusher starts, so a flusher that
    outlives its app (a test client) never writes into another database.
    """
    global _flusher
    from alma.config import get_db_path

    with _flusher_lock:
        if _flusher is not None and _flusher.is_alive():
            return
        db_path = str(get_db_path())
        _stop.clear()
        _flusher = threading.Thread(
            target=_flusher_loop, args=(db_path,), name="alma-call-log-flusher", daemon=True
        )
        _flusher.start()


def stop_flusher(timeout: float = 5.0) -> None:
    """Stop the flusher after one last flush. The app lifespan calls this on shutdown."""
    global _flusher
    with _flusher_lock:
        thread = _flusher
        _flusher = None
    if thread is None:
        return
    _stop.set()
    _wake.set()
    thread.join(timeout=timeout)


def _flusher_loop(db_path: str) -> None:
    while not _stop.is_set():
        _wake.wait(FLUSH_INTERVAL_SECONDS)
        _wake.clear()
        _flush_quietly(db_path)
    _flush_quietly(db_path)  # the rows queued while the last pass ran


def _flush_quietly(db_path: str) -> None:
    try:
        flush(db_path=db_path)
    except Exception:
        logger.warning("Outgoing-call flusher pass failed", exc_info=True)


# --- 4. Retention --------------------------------------------------------------


def prune_source_calls(conn: sqlite3.Connection, *, older_than_days: int = SOURCE_CALL_RETENTION_DAYS) -> int:
    """Delete ``source_calls`` rows older than ``older_than_days``; return the count.

    Chunked, each chunk its own short :func:`write_section`, so a large backlog
    never holds the write lock for long. Ids grow with time, so the oldest rows
    are the first ids the inner select meets.
    """
    from alma.core.db_write import write_section

    cutoff = (utcnow() - timedelta(days=max(1, int(older_than_days)))).isoformat()
    deleted = 0
    while True:
        with write_section(conn, label="source_calls prune"):
            cur = conn.execute(
                "DELETE FROM source_calls WHERE id IN ("
                "SELECT id FROM source_calls WHERE at < ? ORDER BY id LIMIT ?)",
                (cutoff, _PRUNE_CHUNK_ROWS),
            )
            count = max(0, int(cur.rowcount or 0))
        deleted += count
        if count < _PRUNE_CHUNK_ROWS:
            return deleted


# --- 5. Reads ------------------------------------------------------------------

_ROW_COLUMNS = (
    "id, at, job_id, caller, request_path, source, method, host, endpoint, attempt, status, "
    "error, latency_ms, response_bytes, retry_after, key_sent, key_accepted, excerpt"
)


def _row_dict(row: sqlite3.Row) -> dict[str, Any]:
    out = dict(row)
    out["key_sent"] = bool(out.get("key_sent"))
    accepted = out.get("key_accepted")
    out["key_accepted"] = None if accepted is None else bool(accepted)
    return out


def list_job_calls(
    conn: sqlite3.Connection,
    job_id: str,
    *,
    limit: int = 100,
    after_id: int | None = None,
) -> tuple[list[dict[str, Any]], int | None, bool]:
    """One page of a job's calls, oldest first: ``(rows, next_after_id, has_more)``."""
    safe_limit = max(1, min(int(limit), 500))
    rows = conn.execute(
        f"SELECT {_ROW_COLUMNS} FROM source_calls WHERE job_id = ? AND id > ? ORDER BY id LIMIT ?",
        (job_id, int(after_id or 0), safe_limit + 1),
    ).fetchall()
    has_more = len(rows) > safe_limit
    page = [_row_dict(row) for row in rows[:safe_limit]]
    next_after = page[-1]["id"] if has_more and page else None
    return page, next_after, has_more


def job_call_summary(conn: sqlite3.Connection, job_id: str) -> list[dict[str, Any]]:
    """Per-source counts for one job: calls, failures, retries, 429s, keys, time, bytes."""
    rows = conn.execute(
        """
        SELECT source,
               COUNT(*) AS calls,
               SUM(CASE WHEN status BETWEEN 200 AND 299 AND error IS NULL THEN 0 ELSE 1 END) AS failed,
               SUM(CASE WHEN attempt > 1 THEN 1 ELSE 0 END) AS retries,
               SUM(CASE WHEN status = 429 THEN 1 ELSE 0 END) AS rate_limited,
               SUM(key_sent) AS key_sent,
               SUM(CASE WHEN key_accepted = 0 THEN 1 ELSE 0 END) AS key_rejected,
               SUM(latency_ms) AS total_ms,
               SUM(COALESCE(response_bytes, 0)) AS response_bytes
          FROM source_calls
         WHERE job_id = ?
         GROUP BY source
         ORDER BY calls DESC, source
        """,
        (job_id,),
    ).fetchall()
    return [{key: (row[key] if key == "source" else int(row[key] or 0)) for key in row.keys()} for row in rows]


#: When ALMa reads as unable to reach any provider, which turns the container
#: health check and the connection status red. The evidence is the calls ALMa already made, never a
#: probe of its own: down when the newest ``EGRESS_DOWN_CALLS`` outgoing calls
#: to a built-in provider (``http_sources.BUILT_IN_SOURCES``) all failed to
#: connect (no answer at all) and were all sent in the last
#: ``EGRESS_DOWN_WINDOW``. Calls of plugins and SDK clients are left out: a
#: plugin may try hosts that are often blocked (Sci-Hub mirrors), and their
#: failures say nothing about whether ALMa reaches its providers. Five calls
#: keep one dropped connection from turning it red; fifteen minutes keep an
#: outage that has ended from reading as current when ALMa makes no call for a
#: while. One answer among them, even a 429 or a 503, means the network
#: reaches out, and it is not down.
EGRESS_DOWN_CALLS = 5
EGRESS_DOWN_WINDOW = timedelta(minutes=15)

# Error texts of an attempt that never reached a provider, each with the
# fixed cause it reports. Each entry is a group of markers that must all be in
# the stored ``Class: message`` text, lower case; first match wins, so the
# narrow entries come first. Three causes are refusals, answered at once by
# a closed port or a proxy rule, which a second attempt meets again
# (``REFUSAL_CAUSES``): a proxy that refused the connection (stopped), a proxy
# that denied the host (its CONNECT answered 403) and a host that refused it.
# The other causes may pass: a proxy that could not reach the host (its
# CONNECT answered 502 or 503), a name that did not resolve, no route, a
# connection that could not be made in time or failed without saying why. A
# read timeout, a TLS failure or an HTTP status are answers or partial
# answers, not a missing route out, so they are not here. Only the cause
# leaves this module: the raw text can carry a request URL with its query,
# and Health answers without authentication.
_CONNECTION_FAILURE_CAUSES = (
    (("proxyerror", "connection refused"), "proxy refused"),
    (("tunnel connection failed: 403",), "proxy denied the host"),
    (("connect tunnel failed, response 403",), "proxy denied the host"),
    (("tunnel connection failed",), "proxy could not connect"),
    (("connect tunnel failed",), "proxy could not connect"),
    (("proxyerror",), "proxy failed"),
    (("connection refused",), "connection refused"),
    (("name resolution",), "DNS failure"),
    (("nameresolutionerror",), "DNS failure"),
    (("name or service not known",), "DNS failure"),
    (("could not resolve",), "DNS failure"),
    (("getaddrinfo",), "DNS failure"),
    (("network is unreachable",), "network unreachable"),
    (("no route to host",), "host unreachable"),
    (("connecttimeout",), "connect timeout"),
    (("failed to establish a new connection",), "connection failed"),
    (("failed to connect",), "connection failed"),
    (("connecterror",), "connection failed"),
    (("clientconnectorerror",), "connection failed"),
)

#: The causes that are refusals: not worth a retry (``http_sources.is_connection_refusal``).
REFUSAL_CAUSES = frozenset({"proxy refused", "proxy denied the host", "connection refused"})


def connection_failure_cause(error: str | None) -> str | None:
    """The fixed cause when a row's ``error`` says the attempt never connected, else None."""
    text = str(error or "").lower()
    return next(
        (cause for markers, cause in _CONNECTION_FAILURE_CAUSES if all(m in text for m in markers)),
        None,
    )


def egress_down(conn: sqlite3.Connection) -> dict[str, Any] | None:
    """The outage, when no outgoing call to a built-in provider has connected lately; else None.

    Reads the newest :data:`EGRESS_DOWN_CALLS` rows by id of the built-in
    sources (``http_sources.BUILT_IN_SOURCES``; plugin and SDK calls are not
    evidence). Down needs all of them without a status, with an error
    :func:`connection_failure_cause` names, and sent within
    :data:`EGRESS_DOWN_WINDOW`. Returns how many calls, the time of the oldest
    and newest, the sources, and the cause of the newest failure.
    """
    # Imported here: http_sources imports this module.
    from alma.core.http_sources import BUILT_IN_SOURCES

    sources = sorted(BUILT_IN_SOURCES)
    marks = ",".join("?" for _ in sources)
    rows = conn.execute(
        f"SELECT at, source, status, error FROM source_calls WHERE source IN ({marks}) "
        "ORDER BY id DESC LIMIT ?",
        (*sources, EGRESS_DOWN_CALLS),
    ).fetchall()
    if len(rows) < EGRESS_DOWN_CALLS:
        return None
    # Stored times are naive-UTC ISO text (`utcnow().isoformat()`), so they compare as text.
    cutoff = (utcnow() - EGRESS_DOWN_WINDOW).isoformat()
    causes = []
    for at, _source, status, error in rows:
        cause = connection_failure_cause(error)
        if status is not None or cause is None or str(at) < cutoff:
            return None
        causes.append(cause)
    newest_at, oldest_at = rows[0][0], rows[-1][0]
    return {
        "calls": len(rows),
        "since": oldest_at,
        "last_at": newest_at,
        "sources": sorted({str(source) for _at, source, _status, _error in rows}),
        "cause": causes[0],
    }
