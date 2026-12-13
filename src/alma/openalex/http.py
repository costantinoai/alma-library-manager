"""OpenAlex's adapter on the one source transport (``core.http_sources``).

The ``openalex`` ``SourceHttpClient`` sends every request: network switch,
credit-pool gate, pacing, retries, ``X-RateLimit-*`` reading and the
outgoing-call log. This module keeps what is OpenAlex's own: the key header,
response caches, the per-page clamp and the pricing classes.

As of Feb 2026, OpenAlex requires an API key for all requests (the polite
pool based on ``mailto`` has been discontinued).  A free key gets 10,000
credits/day (``X-RateLimit-Limit``, read live on 2026-09-19; resets at 00:00
UTC), shared by every process that uses the key.  Singleton GETs (e.g.
``/works/{id}``) cost 0 credits; list requests cost 1 credit each; ``?search=``
requests cost ``SEARCH_COST_CREDITS``.

Usage::

    from alma.openalex.http import get_client

    client = get_client()
    resp = client.get("/works", params={"filter": "author.id:A123"})
    work = client.get_singleton("W12345")

Operation-scoped caching::

    client = get_client()
    with client.operation_cache("enrichment-run-42") as op:
        # All responses within this block are cached for the operation
        # duration.  Negative results (404s) are also cached to avoid
        # re-querying known failures.
        resp = client.get("/works/doi:10.1234/example")
        # ... later, same URL is served from the operation cache.
    # Cache is automatically cleared when the block exits.
    print(op.summary())  # human-readable API-usage summary
"""

from __future__ import annotations

import contextlib
import dataclasses
import json
import logging
import os
import re
import threading
import time
from typing import Any, Literal
from urllib.parse import urlsplit

import requests
from requests.structures import CaseInsensitiveDict

from alma.config import get_openalex_api_key, get_openalex_email
from alma.core.fetch_outcome import TRANSPORT_FAILURES
from alma.core.http_sources import (
    RETRYABLE_STATUSES,
    SourceHttpClient,
    get_active_source_diagnostics,
    get_source_http_client,
    is_provider_answer,
    provider_retry_after_seconds,
)
from alma.core.network_policy import ExternalAccessError
from alma.core.provider_pacing import ProviderCoolingDownError
from alma.core.redaction import redact_sensitive_text

logger = logging.getLogger(__name__)

BASE_URL = "https://api.openalex.org"
_UNSET = object()

# Pacing, retries, backoff and the low-credit warning belong to the transport:
# the ``openalex`` policy in ``core/http_sources.py``.

# Response cache configuration (best-effort in-process cache).
_CACHE_TTL_SECONDS = 300
_CACHE_MAX_ENTRIES = 1024
_CACHEABLE_STATUSES = frozenset({200, 404})

# OpenAlex per-page hard maximum (Feb-2026 API: was 200, now 100). Enforced
# centrally in `get()` so no caller can trip a 400 with a stale clamp.
_MAX_PER_PAGE = 100

# Cost classes under the Feb-2026 usage-based pricing. Singleton entity GETs
# are free and unlimited; list+filter costs $0.10/1k; search costs $1.00/1k;
# a cached full-text file (content.openalex.org PDF / GROBID XML) costs $0.01.
_CLASS_COSTS_USD = {"singleton": 0.0, "list": 0.0001, "search": 0.001, "content": 0.01}

# Credit units (the X-RateLimit headers count the $0.0001 list-call unit; the
# daily $1.00 free budget is 10,000 units) charged per `?search` call. Budget
# gates sizing a search-heavy run MUST multiply their planned call count by
# this — comparing raw paper counts against unit-denominated remaining credits
# understates the need 10× (2026-07-04 onboarding e2e finding).
SEARCH_COST_CREDITS = 10

# Same unit table keyed by cost class, for the drained-pool fail-fast: a 429
# whose remaining credits can't cover THIS call's class cannot succeed on any
# backoff within the run (the pool refills at the daily reset). Singleton GETs
# are free — their 429s are per-second bursts and take the normal backoff.
CONTENT_COST_CREDITS = 100  # $0.01 in $0.0001 units

_CLASS_COST_CREDITS = {
    "singleton": 0,
    "list": 1,
    "search": SEARCH_COST_CREDITS,
    "content": CONTENT_COST_CREDITS,
}

# The full-text content host serves files, not JSON.
CONTENT_BASE_URL = "https://content.openalex.org"

# Anything under an entity collection path is a singleton GET — note `.+`
# not `[^/]+`: DOI-form ids (`/works/doi:10.1234/abc`) contain slashes.
_SINGLETON_PATH_RE = re.compile(
    r"^/(works|authors|sources|institutions|topics|publishers|funders|concepts|keywords)/.+"
)
# A content-host file: `/works/W123.pdf` or `/works/W123.grobid-xml`.
_CONTENT_PATH_RE = re.compile(r"^/works/W\d+\.(pdf|grobid-xml)$", re.IGNORECASE)


def _sanitized_exception(exc: requests.RequestException) -> requests.RequestException:
    """Return an exception of the same type whose text holds no credential.

    The key no longer rides the URL, so this is the belt: callers log and store
    `str(exc)` at hundreds of sites, and this is the one place all of them pass
    through. Raise it `from None`, or the original prints along with any traceback.
    """
    clean = redact_sensitive_text(str(exc))
    try:
        return type(exc)(clean, response=exc.response)
    except TypeError:  # a subclass with its own signature
        return requests.RequestException(clean, response=exc.response)


def classify_request(path: str, params: dict[str, Any] | None = None) -> str:
    """Return the OpenAlex cost class of a request: ``singleton`` (free,
    unlimited), ``search`` ($1.00/1k — 10× list), ``list`` ($0.10/1k) or
    ``content`` ($0.01 per cached full-text file).

    ONE canonical classifier — budget gates, usage snapshots, and fallback
    logic must all route through this instead of re-deriving URL shapes.
    """
    p = params or {}
    if str(p.get("search") or "").strip():
        return "search"
    clean = path if path.startswith("/") else f"/{path}"
    clean = clean.split("?", 1)[0].rstrip("/")
    if _CONTENT_PATH_RE.match(clean):
        return "content"
    if _SINGLETON_PATH_RE.match(clean) and not str(p.get("filter") or "").strip():
        return "singleton"
    return "list"


def request_credit_cost(path: str, params: dict[str, Any] | None = None) -> int | None:
    """Credits one request costs (``X-RateLimit`` units); None for the ``/rate-limit`` probe.

    The transport's credit-pool gate reads this (``SourcePolicy.request_cost``):
    a priced request (a free singleton included, as before) passes the quota
    gate; the probe that reads the pool stays outside it.
    """
    clean = path if path.startswith("/") else f"/{path}"
    if clean.rstrip("/") == "/rate-limit":
        return None
    return _CLASS_COST_CREDITS.get(classify_request(clean, params), 1)


@dataclasses.dataclass
class OperationStats:
    """Tracks API-usage statistics for a single logical operation.

    Created automatically by :meth:`OpenAlexClient.operation_cache` and
    populated as requests flow through the client.  Call :meth:`summary` for
    a human-readable one-liner, or read the fields directly.
    """

    name: str = ""
    calls_total: int = 0
    calls_saved_by_cache: int = 0
    calls_saved_by_negative_cache: int = 0
    retry_count: int = 0
    rate_limited_events: int = 0
    batch_requests: int = 0
    batch_items: int = 0

    def summary(self) -> str:
        """Return a concise human-readable summary."""
        parts = [
            f"op={self.name}" if self.name else "op=<unnamed>",
            f"calls={self.calls_total}",
            f"cache_saved={self.calls_saved_by_cache}",
            f"neg_cache_saved={self.calls_saved_by_negative_cache}",
            f"retries={self.retry_count}",
            f"rate_limited={self.rate_limited_events}",
        ]
        if self.batch_requests:
            parts.append(f"batches={self.batch_requests}({self.batch_items} items)")
        return ", ".join(parts)


#: What one single-work request got (see `WorkLookup`).
WorkLookupOutcome = Literal[
    "found", "not_found", "invalid_id", "refused", "throttled", "not_sent", "failed", "malformed"
]


@dataclasses.dataclass(frozen=True)
class WorkLookup:
    """The answer to one ``/works/<id>`` request, as exactly one outcome.

    - ``found``: a 200 whose body is a JSON object, in ``work``.
    - ``not_found``: 404, OpenAlex does not know the id.
    - ``invalid_id``: 400 or 414, OpenAlex rejected the id itself.
    - ``refused``: another status OpenAlex answered without a retry (401/403:
      the key; 410 ...).
    - ``throttled``: 429 after the transport's retries, or a cooldown that sent
      nothing; ``retry_after_seconds`` is when OpenAlex said to ask again.
    - ``not_sent``: ALMa did not send it (network switched off, quota reserve).
    - ``failed``: 5xx after the retries, or no answer (transport error, timeout).
    - ``malformed``: a 200 whose body is not a JSON object.

    ``response`` is the HTTP answer when there was one, so a caller can seed
    the cache under the work's other id. ``error`` is the exception that says
    what went wrong, for every outcome but ``found`` and ``not_found``. Each
    caller decides what each outcome means for it.
    """

    outcome: WorkLookupOutcome
    work: dict[str, Any] | None = None
    response: requests.Response | None = None
    status_code: int | None = None
    retry_after_seconds: float | None = None
    error: BaseException | None = None


def _note_answer(resp: requests.Response) -> None:
    """Tell the active diagnostics scope that OpenAlex answered, cached or not.

    OpenAlex keeps its own request statistics, so it adds only this to the
    scope, and nothing to the per-source summary Feed reports.
    """
    diagnostics = get_active_source_diagnostics()
    if diagnostics is not None and is_provider_answer(resp.status_code):
        diagnostics.mark_answered()


class OpenAlexClient:
    """OpenAlex on the one source transport: what is OpenAlex's own, nothing else.

    Every request is sent by the ``openalex`` :class:`~alma.core.http_sources.SourceHttpClient`
    (``core/http_sources.py``), which owns the network switch, the credit-pool
    gate, pacing, retries and backoff, the drained-pool fail-fast, the
    ``X-RateLimit-*`` reading and the outgoing-call log. This adapter keeps the
    OpenAlex-only parts: the key header, the response caches, the per-page
    clamp, the pricing classes and the usage figures built on them.

    Parameters
    ----------
    api_key : str or None
        OpenAlex API key.  When omitted, read from settings/env.  When passed
        explicitly as ``None``, disable API-key auth for this instance.
    mailto : str or None
        Contact email (still accepted but no longer the primary auth).
    """

    def __init__(
        self,
        api_key: str | None | object = _UNSET,
        mailto: str | None = None,
    ) -> None:
        self._api_key = _resolve_api_key() if api_key is _UNSET else api_key
        self._mailto = mailto or get_openalex_email()

        # Guards the counters below against lost updates when several fetch
        # workers update them concurrently.
        self._stats_lock = threading.Lock()
        self._calls_saved_by_cache: int = 0
        # Upstream calls by cost class (cache hits excluded) — backs the
        # per-class spend estimate in the usage snapshot / ApiBudgetCard.
        self._class_counts: dict[str, int] = {"singleton": 0, "list": 0, "search": 0, "content": 0}
        self._cache_lock = threading.RLock()
        # key -> (expires_at, status_code, headers, content, url, reason, encoding)
        self._response_cache: dict[
            str,
            tuple[float, int, dict[str, str], bytes, str, str, str | None],
        ] = {}

        # Operation-scoped cache (active only inside `operation_cache()` block)
        self._op_cache: dict[str, tuple[int, dict[str, str], bytes, str, str, str | None]] | None = None
        self._op_negative_cache: set[str] | None = None
        self._op_stats: OperationStats | None = None

    @staticmethod
    def _transport() -> SourceHttpClient:
        """The one OpenAlex transport (shared by every adapter instance)."""
        return get_source_http_client("openalex")

    # ------------------------------------------------------------------
    # Operation-scoped cache
    # ------------------------------------------------------------------

    @contextlib.contextmanager
    def operation_cache(self, name: str = ""):
        """Context manager that enables a per-operation request cache.

        While active, every response (including 404s / negative results)
        is cached in memory.  Duplicate requests within the same operation
        are served from this cache instead of hitting the network.

        The cache is automatically discarded when the block exits.

        Yields an :class:`OperationStats` instance that accumulates
        usage counters for the duration of the operation.

        Example::

            with client.operation_cache("enrich-batch") as stats:
                client.get("/works/doi:10.1234/foo")
                client.get("/works/doi:10.1234/foo")   # served from cache
            print(stats.summary())
        """
        stats = OperationStats(name=name)
        usage_before = self._transport().usage()
        prev_cache = self._op_cache
        prev_neg = self._op_negative_cache
        prev_stats = self._op_stats
        self._op_cache = {}
        self._op_negative_cache = set()
        self._op_stats = stats
        try:
            yield stats
        finally:
            usage_after = self._transport().usage()
            stats.retry_count += usage_after["retries"] - usage_before["retries"]
            stats.rate_limited_events += usage_after["rate_limited"] - usage_before["rate_limited"]
            self._op_cache = prev_cache
            self._op_negative_cache = prev_neg
            self._op_stats = prev_stats
            if stats.calls_total > 0:
                logger.info("Operation cache [%s]: %s", name, stats.summary())

    def _op_cache_get(self, key: str) -> requests.Response | None:
        """Serve from the operation-scoped cache if active and key present."""
        if self._op_cache is None:
            return None
        if key in self._op_negative_cache:
            # Negative-cache hit: we know this URL returned 404 earlier.
            if self._op_stats:
                self._op_stats.calls_saved_by_negative_cache += 1
            resp = requests.Response()
            resp.status_code = 404
            resp._content = b""
            resp.headers = CaseInsensitiveDict({})
            resp.url = key
            resp.reason = "Not Found (negative cache)"
            resp.encoding = None
            return resp
        entry = self._op_cache.get(key)
        if entry is None:
            return None
        status_code, headers, content, url, reason, encoding = entry
        if self._op_stats:
            self._op_stats.calls_saved_by_cache += 1
        resp = requests.Response()
        resp.status_code = int(status_code)
        resp._content = content
        resp.headers = CaseInsensitiveDict(headers or {})
        resp.url = url
        resp.reason = reason
        resp.encoding = encoding
        return resp

    def _op_cache_put(self, key: str, resp: requests.Response, *, fallback_url: str) -> None:
        """Store a response in the operation-scoped cache if active."""
        if self._op_cache is None:
            return
        status_code = int(getattr(resp, "status_code", 0) or 0)
        if status_code == 404:
            self._op_negative_cache.add(key)
            return
        if status_code not in _CACHEABLE_STATUSES:
            return
        headers = dict(getattr(resp, "headers", {}) or {})
        content_raw = getattr(resp, "content", b"")
        if isinstance(content_raw, str):
            content = content_raw.encode("utf-8")
        elif isinstance(content_raw, (bytes, bytearray)):
            content = bytes(content_raw)
        else:
            content = b""
        url = str(getattr(resp, "url", "") or fallback_url)
        reason = str(getattr(resp, "reason", "") or "")
        encoding = getattr(resp, "encoding", None)
        self._op_cache[key] = (status_code, headers, content, url, reason, encoding)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def get(
        self,
        path: str,
        params: dict[str, Any] | None = None,
        timeout: float = 20,
    ) -> requests.Response:
        """Send a GET request to the OpenAlex API.

        ``path`` is appended to ``BASE_URL`` (e.g. ``"/works"``).  Auth
        parameters are injected automatically.  Retries on 429 / 5xx with
        exponential backoff + jitter.
        """
        url = f"{BASE_URL}{path}" if path.startswith("/") else f"{BASE_URL}/{path}"
        merged = dict(params) if params else {}
        # Central per-page clamp: the API maximum dropped 200 → 100 with the
        # Feb-2026 pricing release; enforcing here fixes every caller at once.
        for key in ("per-page", "per_page"):
            if key in merged:
                try:
                    merged[key] = max(1, min(int(merged[key]), _MAX_PER_PAGE))
                except (TypeError, ValueError):
                    pass
        return self._request_with_retry(url, merged, timeout)

    def get_singleton(
        self,
        work_id: str,
        select: str | None = None,
        timeout: float = 20,
    ) -> dict[str, Any] | None:
        """Fetch a single work by ID (0 credits).

        Returns parsed JSON dict, or ``None`` on 404; raises the error of any
        other outcome of :meth:`lookup_work`.
        """
        lookup = self.lookup_work(work_id, select=select, timeout=timeout)
        if lookup.outcome == "found":
            return lookup.work
        if lookup.outcome == "not_found":
            return None
        raise lookup.error

    def lookup_work(
        self,
        work_id: str,
        *,
        select: str | None = None,
        timeout: float = 20,
    ) -> WorkLookup:
        """THE single-work request (``/works/W…`` or ``/works/doi:…``, 0 credits), as a named outcome.

        Never raises for a provider answer or a transport failure: each ends in
        one `WorkLookup` outcome, so a caller cannot read an outage as a miss.
        A fault in ALMa itself still raises.
        """
        path = f"/works/{work_id}"
        params: dict[str, Any] = {"select": select} if select else {}
        try:
            resp = self.get(path, params=params, timeout=timeout)
        except ExternalAccessError as exc:
            return WorkLookup("not_sent", error=exc)
        except requests.exceptions.HTTPError as exc:
            # A status left after the transport's retries (or its cooldown's stand-in 429).
            answer = exc.response
            status = getattr(answer, "status_code", None)
            if status == 429:
                retry = provider_retry_after_seconds("openalex", answer)
                return WorkLookup(
                    "throttled", status_code=429, retry_after_seconds=retry, error=exc
                )
            return WorkLookup("failed", status_code=status, error=exc)
        except TRANSPORT_FAILURES as exc:
            return WorkLookup("failed", error=exc)

        status = resp.status_code
        if status == 404:
            return WorkLookup("not_found", response=resp, status_code=404)
        if status != 200:
            error = requests.exceptions.HTTPError(
                f"OpenAlex returned {status} for {path}", response=resp
            )
            outcome: WorkLookupOutcome = "invalid_id" if status in (400, 414) else "refused"
            return WorkLookup(outcome, response=resp, status_code=status, error=error)
        try:
            work = resp.json()
        except ValueError as exc:
            return WorkLookup("malformed", response=resp, status_code=200, error=exc)
        if not isinstance(work, dict):
            error = ValueError(f"OpenAlex answered {path} with a {type(work).__name__}, not a work")
            return WorkLookup("malformed", response=resp, status_code=200, error=error)
        return WorkLookup("found", work=work, response=resp, status_code=200)

    def download_content(
        self,
        work_id: str,
        *,
        fmt: str = "pdf",
        timeout: float = 60,
    ) -> requests.Response:
        """Stream one cached full-text file of a work from the content host.

        OpenAlex keeps copies of open-access full texts (``has_content.pdf`` /
        ``content_urls.pdf`` on the work). Each download is a paid ``content``
        call ($0.01) and needs an API key, so it passes the same quota gate,
        pricing counters, retries and network switch as every OpenAlex call —
        but is never cached (it is a file, not a reusable JSON answer).

        Returns the STREAMED response; the caller reads it under its own byte
        cap and must ``close()`` it. A non-retryable status (401 without a valid
        key, 404 without content) comes back as-is for the caller to classify.
        Raises ``ValueError`` without an API key, and ``HTTPError`` when
        retries are exhausted.
        """
        if not self._api_key:
            raise ValueError("OpenAlex full-text downloads need an OpenAlex API key")
        wid = str(work_id or "").strip().rsplit("/", 1)[-1]
        if not re.fullmatch(r"W\d+", wid, flags=re.IGNORECASE):
            raise ValueError(f"Not an OpenAlex work id: {work_id!r}")
        ext = {"pdf": "pdf", "grobid_xml": "grobid-xml"}[fmt]
        url = f"{CONTENT_BASE_URL}/works/{wid.upper()}.{ext}"
        return self._request_with_retry(url, {}, timeout, stream=True, cache=False)

    def seed_cache(
        self,
        path: str,
        params: dict[str, Any] | None,
        resp: requests.Response,
    ) -> None:
        """Store *resp* in the response cache as if fetched via ``get(path, params)``.

        Lets a caller that resolved a resource by ONE identifier make the same
        response servable under the resource's OTHER identifier (e.g. a work
        fetched by DOI seeded under its ``/works/W…`` URL), so an immediately
        following resolve by the sibling id is a cache hit instead of a second
        upstream round-trip. Honors the cache's normal TTL, eviction, and
        cacheable-status rules.
        """
        url = f"{BASE_URL}{path}" if path.startswith("/") else f"{BASE_URL}/{path}"
        key = self._cache_key(url, params)
        self._store_cached_response(key, resp, fallback_url=url)
        self._op_cache_put(key, resp, fallback_url=url)

    def get_rate_limit_status(self, timeout: float = 10) -> dict[str, Any] | None:
        """Return authoritative rate-limit status from OpenAlex ``/rate-limit``.

        Requires a configured API key. Returns ``None`` if unavailable.
        Always bypasses the response cache to return fresh data.
        """
        if not self._api_key:
            return None
        try:
            # Bypass the cache so the values are live; one attempt, through the
            # transport's network switch and credit gate (the probe costs none).
            resp = self._probe_rate_limit(timeout)
            if resp.status_code != 200:
                return None
            data = resp.json() or {}
            if isinstance(data, dict):
                return data
            return None
        except Exception as exc:
            # A probe of the transport (network switch, credit gate, HTTP, JSON):
            # its failure set is open. None means "unknown", said in the log.
            logger.warning("OpenAlex rate-limit probe failed: %s", exc)
            return None

    def probe_credentials(self, timeout: float = 8) -> dict[str, Any]:
        """Live check of the configured OpenAlex API key.

        Mirrors the Semantic Scholar status contract consumed by
        Settings → Connections (``configured`` / ``valid`` / ``detail``),
        so the OpenAlex card can render the same connection pill:

          - ``configured=False`` — no API key set.
          - ``valid=True``       — OpenAlex accepted the key (200).
          - ``valid=False``      — OpenAlex rejected the key (401 / 403).
          - ``valid=None``       — probe could not complete, was rate limited
                                   (429 says nothing about the key) or
                                   returned an unexpected status.

        Probes ``/rate-limit`` directly (bypasses the response cache, like
        :meth:`get_rate_limit_status`) so a manual re-check always re-probes
        with the current key.
        """
        if not self._api_key:
            return {"configured": False, "valid": None, "detail": "No API key set."}
        try:
            resp = self._probe_rate_limit(timeout)
        except Exception as exc:
            return {
                "configured": True,
                "valid": None,
                "detail": f"Could not reach OpenAlex ({exc.__class__.__name__}).",
            }
        if resp.status_code == 200:
            return {"configured": True, "valid": True, "detail": "Key accepted."}
        if resp.status_code == 429:
            return {
                "configured": True,
                "valid": None,
                "detail": "OpenAlex is rate limiting, so it said nothing about the key.",
            }
        if resp.status_code in (401, 403):
            return {
                "configured": True,
                "valid": False,
                "detail": f"OpenAlex refused the key (HTTP {resp.status_code}).",
            }
        return {
            "configured": True,
            "valid": None,
            "detail": f"Unexpected OpenAlex response ({resp.status_code}).",
        }

    # ------------------------------------------------------------------
    # Auth helpers
    # ------------------------------------------------------------------

    def _auth_headers(self) -> dict[str, str]:
        """Return the headers that carry the API key, on every OpenAlex host.

        Header, never query string: `requests` quotes the full URL in every
        exception and in `raise_for_status()`, so a key in the URL reaches logs,
        Activity, the Inbox table and backups on the first DNS outage. OpenAlex
        documents both forms as identical; on 2026-10-31 a fake key sent this way
        got "Invalid or missing API key" from api.openalex.org (including
        /rate-limit) and content.openalex.org, the reply a fake `api_key=` gets,
        while no key at all got a different one. `requests` drops this header if
        a redirect leaves the host.

        The ``mailto``/polite-pool parameter was discontinued by OpenAlex on
        2026-02-13 and is now ignored server-side — we no longer send it (the
        configured contact email still feeds the Crossref polite pool + the
        User-Agent elsewhere). The API key is the sole identity mechanism.
        """
        return {"Authorization": f"Bearer {self._api_key}"} if self._api_key else {}

    def _probe_rate_limit(self, timeout: float) -> requests.Response:
        """GET ``/rate-limit`` once: no cache, no retry, the transport's gates."""
        return self._transport().get(
            "/rate-limit", headers=self._auth_headers(), timeout=timeout, max_retries=0
        )

    # ------------------------------------------------------------------
    # The request path
    # ------------------------------------------------------------------

    def _count_call(self, url: str, params: dict[str, Any]) -> None:
        """One upstream call per logical request, under its pricing class."""
        cost_class = classify_request(urlsplit(url).path, params)
        if self._op_stats:
            self._op_stats.calls_total += 1
        with self._stats_lock:
            self._class_counts[cost_class] = self._class_counts.get(cost_class, 0) + 1

    def _request_with_retry(
        self,
        url: str,
        params: dict[str, Any],
        timeout: float,
        *,
        stream: bool = False,
        cache: bool = True,
    ) -> requests.Response:
        """Serve from a cache, or send through the transport and cache the answer.

        The transport retries 429 / 5xx with backoff (honouring Retry-After)
        and stops at once when the daily pool cannot cover the request. A
        retryable status left after that raises ``HTTPError``, as it always
        has; a transport failure raises with its text cleaned of credentials.

        ``cache=False`` bypasses both response caches (read and write) — for
        file downloads, which are neither reusable nor small. ``stream=True``
        returns before the body is read (the caller owns ``close()``).
        """
        cache_key = self._cache_key(url, params)

        if cache:
            # 1) Check operation-scoped cache first (tighter scope, no TTL)
            op_cached = self._op_cache_get(cache_key)
            if op_cached is not None:
                _note_answer(op_cached)
                return op_cached

            # 2) Check persistent response cache
            cached = self._get_cached_response(cache_key)
            if cached is not None:
                _note_answer(cached)
                return cached

        try:
            resp = self._transport().get(
                url, params=params, headers=self._auth_headers(), timeout=timeout, stream=stream
            )
        except (ExternalAccessError, ProviderCoolingDownError):
            raise  # refused or paused before sending: nothing went out, nothing to count
        except requests.RequestException as exc:
            self._count_call(url, params)
            raise _sanitized_exception(exc) from None
        self._count_call(url, params)

        if resp.status_code in RETRYABLE_STATUSES:
            if stream:
                resp.close()
            raise requests.exceptions.HTTPError(
                f"OpenAlex returned {resp.status_code} after its retries: {url}",
                response=resp,
            )
        if cache:
            self._store_cached_response(cache_key, resp, fallback_url=url)
            self._op_cache_put(cache_key, resp, fallback_url=url)
        return resp

    @staticmethod
    def _cache_key(url: str, params: dict[str, Any]) -> str:
        """Build a stable cache key from URL and query params."""
        items = params or {}
        try:
            serialized = json.dumps(items, sort_keys=True, separators=(",", ":"), default=str)
        except (TypeError, ValueError):  # keys of mixed types, or a cycle
            serialized = str(sorted(items.items()))
        return f"{url}?{serialized}"

    def _get_cached_response(self, key: str) -> requests.Response | None:
        """Return a cached response if present and unexpired."""
        now = time.time()
        with self._cache_lock:
            entry = self._response_cache.get(key)
            if not entry:
                return None
            expires_at, status_code, headers, content, url, reason, encoding = entry
            if expires_at <= now:
                self._response_cache.pop(key, None)
                return None
            self._calls_saved_by_cache += 1
        resp = requests.Response()
        resp.status_code = int(status_code)
        resp._content = content if isinstance(content, bytes) else bytes(content or b"")
        resp.headers = CaseInsensitiveDict(headers or {})
        resp.url = url
        resp.reason = reason
        resp.encoding = encoding
        return resp

    def _store_cached_response(
        self, key: str, resp: requests.Response, *, fallback_url: str
    ) -> None:
        """Store a cacheable response snapshot."""
        status_code = int(getattr(resp, "status_code", 0) or 0)
        if status_code not in _CACHEABLE_STATUSES or _CACHE_TTL_SECONDS <= 0:
            return
        headers = dict(getattr(resp, "headers", {}) or {})
        content_raw = getattr(resp, "content", b"")
        if isinstance(content_raw, str):
            content = content_raw.encode("utf-8")
        elif isinstance(content_raw, (bytes, bytearray)):
            content = bytes(content_raw)
        else:
            content = b""
        url = str(getattr(resp, "url", "") or fallback_url)
        reason = str(getattr(resp, "reason", "") or "")
        encoding = getattr(resp, "encoding", None)
        expires_at = time.time() + float(_CACHE_TTL_SECONDS)

        with self._cache_lock:
            self._response_cache[key] = (
                expires_at,
                status_code,
                headers,
                content,
                url,
                reason,
                encoding,
            )
            if len(self._response_cache) > _CACHE_MAX_ENTRIES:
                # Remove up to 10% oldest/expired entries to keep memory bounded.
                items = sorted(self._response_cache.items(), key=lambda kv: kv[1][0])
                trim = max(1, _CACHE_MAX_ENTRIES // 10)
                for stale_key, _entry in items[:trim]:
                    self._response_cache.pop(stale_key, None)

    # ------------------------------------------------------------------
    # Introspection
    # ------------------------------------------------------------------

    @property
    def rate_limit(self) -> int | None:
        """Total credit budget in the current window, or ``None`` if unknown."""
        return self._transport().rate_limit_state()["limit"]

    @property
    def rate_remaining(self) -> int | None:
        """Credits remaining in the current window, or ``None`` if unknown."""
        return self._transport().rate_limit_state()["remaining"]

    @property
    def credits_used(self) -> int | None:
        """Credits used in the current window (limit − remaining), or ``None`` if unknown."""
        state = self._transport().rate_limit_state()
        if state["limit"] is None or state["remaining"] is None:
            return None
        return state["limit"] - state["remaining"]

    @property
    def rate_reset(self) -> str | None:
        """Raw ``X-RateLimit-Reset`` string from the last response, or ``None``."""
        return self._transport().rate_limit_state()["reset"]

    @property
    def request_count(self) -> int:
        """Responses OpenAlex sent this process."""
        return self._transport().usage()["responses"]

    @property
    def retry_count(self) -> int:
        """Retries the transport made to OpenAlex this process."""
        return self._transport().usage()["retries"]

    @property
    def rate_limited_events(self) -> int:
        """429 answers from OpenAlex this process."""
        return self._transport().usage()["rate_limited"]

    @property
    def calls_saved_by_cache(self) -> int:
        """Number of upstream API calls avoided due to local response cache."""
        return self._calls_saved_by_cache

    @property
    def class_counts(self) -> dict[str, int]:
        """Upstream calls by pricing class since process start."""
        with self._stats_lock:
            return dict(self._class_counts)

    @property
    def estimated_spend_usd(self) -> float:
        """Estimated $ spent this process, from per-class call counts."""
        with self._stats_lock:
            return round(
                sum(
                    count * _CLASS_COSTS_USD.get(cls, 0.0)
                    for cls, count in self._class_counts.items()
                ),
                4,
            )

    def budget_drained(self, reserve: int = 0) -> bool:
        """True when the server-reported remaining credits are known and at or
        below *reserve*. Singleton requests stay free regardless — callers use
        this to decide when to flip known-ID fetches to the singleton path."""
        remaining = self.rate_remaining
        return remaining is not None and remaining <= max(0, int(reserve))

    def credits_summary(self) -> str:
        """Return a human-readable credit usage summary."""
        def _v(x: Any) -> str:
            return str(x) if x is not None else "?"
        return (
            f"{_v(self.credits_used)} credits used, "
            f"{_v(self.rate_remaining)} remaining "
            f"(limit {_v(self.rate_limit)}, {self.request_count} requests, "
            f"{self.retry_count} retries, {self.rate_limited_events} rate-limited, "
            f"{self._calls_saved_by_cache} cache-saved)"
        )


# ----------------------------------------------------------------------
# Module-level singleton
# ----------------------------------------------------------------------

_client: OpenAlexClient | None = None
_client_lock = threading.Lock()


def get_client() -> OpenAlexClient:
    """Return (or lazily create) the module-level ``OpenAlexClient`` singleton.

    Thread-safe.  The session is reused across calls for connection pooling.
    """
    global _client
    if _client is not None:
        return _client
    with _client_lock:
        # Double-check after acquiring lock
        if _client is None:
            _client = OpenAlexClient()
            logger.debug("OpenAlexClient singleton initialized")
        return _client


def reset_client() -> None:
    """Discard the current singleton so the next :func:`get_client` call
    picks up fresh settings (e.g. after API key change in Settings page)."""
    global _client
    with _client_lock:
        _client = None
    logger.debug("OpenAlexClient singleton reset")


# ----------------------------------------------------------------------
# Internal helpers
# ----------------------------------------------------------------------


def _resolve_api_key() -> str | None:
    """Read the OpenAlex API key from environment or settings.

    Priority:
    1. ``OPENALEX_API_KEY`` environment variable
    2. OpenAlex key from the unified secret store
    """
    env_key = os.getenv("OPENALEX_API_KEY")
    if env_key:
        return env_key
    return get_openalex_api_key()
