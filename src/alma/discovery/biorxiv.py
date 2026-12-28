"""bioRxiv discovery source adapter."""

from __future__ import annotations

import logging
import re
from collections import defaultdict
from collections.abc import Callable
from datetime import timedelta
from threading import Lock
from time import monotonic

from alma.core.fetch_outcome import SourceRequestError, request_json
from alma.core.http_sources import get_source_http_client
from alma.core.time import utcnow, year_from_date_text
from alma.core.utils import normalize_doi

logger = logging.getLogger(__name__)

# bioRxiv has NO keyword search (date range, DOI and category only), so every
# keyword monitor and lane pulls the SAME recent dates and filters locally. The
# raw window is cached per (server, first day, pages) for a short time, so all
# callers of one refresh share one pull.
_WINDOW_CACHE: dict[tuple[str, str, int], tuple[float, list[dict], bool]] = {}
_WINDOW_CACHE_TTL_S = 300.0
#: One pull per window at a time: monitors run in parallel, and each would
#: otherwise read the same pages.
_WINDOW_LOCKS: defaultdict[tuple[str, str, int], Lock] = defaultdict(Lock)
#: Pages of one pull, 30 entries each. About 160 entries arrive a day, so the
#: long pull holds a week and takes about a minute; the short one holds the
#: newest two days, for callers that wait for the answer.
_WINDOW_MAX_PAGES = 40
_WINDOW_SHORT_PAGES = 10

_STOPWORDS = {
    "the",
    "and",
    "for",
    "with",
    "from",
    "into",
    "this",
    "that",
    "using",
    "study",
    "analysis",
    "based",
}


def _query_terms(query: str) -> list[str]:
    parts = re.findall(r"[a-z0-9]+", (query or "").lower())
    return [part for part in parts if len(part) >= 3 and part not in _STOPWORDS]


def _lexical_score(query: str, item: dict) -> float:
    terms = _query_terms(query)
    if not terms:
        return 0.0
    haystack = " ".join(
        [
            str(item.get("title") or ""),
            str(item.get("abstract") or ""),
            str(item.get("category") or ""),
        ]
    ).lower()
    matches = sum(1 for term in terms if term in haystack)
    if matches <= 0:
        return 0.0
    return min(1.0, matches / max(2, len(terms)))


def _entry_to_candidate(entry: dict, score: float, *, server: str) -> dict | None:
    title = (entry.get("title") or "").strip()
    if not title:
        return None

    preprint_doi_raw = (entry.get("doi") or "").strip()
    preprint_doi = normalize_doi(preprint_doi_raw) or preprint_doi_raw
    published_doi_raw = (entry.get("published") or "").strip()
    published_doi = normalize_doi(published_doi_raw) or published_doi_raw
    if published_doi.upper() in {"NA", "N/A"}:
        published_doi = ""

    version = (entry.get("version") or "").strip() or "1"
    url = ""
    if preprint_doi:
        url = f"https://www.biorxiv.org/content/{preprint_doi}v{version}"

    year = year_from_date_text(entry.get("date"))
    server_label = "bioRxiv" if server == "biorxiv" else "medRxiv"

    candidate = {
        "title": title,
        "authors": (entry.get("authors") or "").strip(),
        "year": year,
        "publication_date": str(entry.get("date") or "").strip() or None,
        "journal": server_label,
        "doi": preprint_doi,
        "preprint_doi": preprint_doi,
        "published_doi": published_doi or None,
        "canonical_doi": published_doi or preprint_doi or None,
        "url": url,
        "cited_by_count": 0,
        "abstract": (entry.get("abstract") or "").strip(),
        "score": round(float(score), 4),
        "source_api": server,
        "preprint_source": server,
        "source_type": "preprint_lane",
        "category": (entry.get("category") or "").strip(),
    }
    return candidate


def _extract_published_record(entry: dict) -> dict[str, str | None]:
    published_doi = normalize_doi(
        str(
            entry.get("published_doi")
            or entry.get("published")
            or entry.get("publishedArticleDoi")
            or ""
        ).strip()
    )
    journal = (
        str(
            entry.get("published_journal")
            or entry.get("publishedJournal")
            or entry.get("journal")
            or ""
        ).strip()
        or None
    )
    published_date = (
        str(
            entry.get("published_date")
            or entry.get("publishedDate")
            or entry.get("publication_date")
            or entry.get("date")
            or ""
        ).strip()
        or None
    )
    return {
        "published_doi": published_doi or None,
        "published_journal": journal,
        "published_date": published_date,
    }


def _lookup_published_record(preprint_doi: str, *, server: str) -> dict[str, str | None]:
    normalized = normalize_doi(preprint_doi)
    if not normalized:
        return {}
    try:
        resp = get_source_http_client("biorxiv").get(
            f"/pubs/{server}/{normalized}/na/json",
            timeout=20,
        )
        if resp.status_code != 200:
            return {}
        entries = (resp.json() or {}).get("collection") or []
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            parsed = _extract_published_record(entry)
            if parsed.get("published_doi") or parsed.get("published_journal"):
                return parsed
    except Exception as exc:
        logger.debug("bioRxiv pubs lookup failed for %s: %s", normalized, exc)
    return {}


def fetch_abstract_by_doi(doi: str, *, server: str | None = None) -> str:
    """Return the abstract for a known bioRxiv/medRxiv preprint DOI.

    The structured-API recovery path for task 05: when a paywalled paper's
    OA mirror is a `10.1101/*` preprint, bioRxiv's `/details` endpoint serves
    the abstract unconditionally (no paywall, no HTML scraping). When *server*
    is unknown both share the `10.1101` registrant, so we try `biorxiv` then
    `medrxiv`. A DOI can carry several versions; we take the latest non-empty
    abstract. Returns "" when the DOI is unknown or carries no abstract.
    """
    normalized = normalize_doi(doi)
    if not normalized:
        return ""
    servers = [server] if server else ["biorxiv", "medrxiv"]
    for srv in servers:
        try:
            resp = get_source_http_client("biorxiv").get(
                f"/details/{srv}/{normalized}/na/json",
                timeout=20,
            )
            if resp.status_code != 200:
                continue
            entries = (resp.json() or {}).get("collection") or []
        except Exception as exc:
            logger.debug("bioRxiv details lookup failed for %s: %s", normalized, exc)
            continue
        abstract = ""
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            candidate = str(entry.get("abstract") or "").strip()
            if candidate:
                abstract = candidate  # keep the latest version's abstract
        if abstract:
            return abstract
    return ""


def reconcile_published_versions(
    candidates: list[dict],
    *,
    server: str = "biorxiv",
    limit: int = 5,
) -> list[dict]:
    """Enrich top preprints with authoritative published-version metadata."""
    if not candidates:
        return candidates
    out: list[dict] = []
    remaining = max(0, int(limit))
    for candidate in candidates:
        enriched = dict(candidate)
        if remaining > 0 and enriched.get("preprint_doi"):
            published = _lookup_published_record(str(enriched.get("preprint_doi") or ""), server=server)
            if published:
                published_doi = normalize_doi(str(published.get("published_doi") or "").strip())
                if published_doi:
                    enriched["published_doi"] = published_doi
                    enriched["canonical_doi"] = published_doi
                published_journal = published.get("published_journal")
                if published_journal:
                    enriched["published_journal"] = published_journal
                published_date = published.get("published_date")
                if published_date:
                    enriched["published_date"] = published_date
                    enriched["publication_date"] = published_date
            remaining -= 1
        out.append(enriched)
    return out


def _fetch_recent_window(
    server: str, since: str, *, max_pages: int, on_cap: Callable[[], None] | None = None
) -> list[dict]:
    """The entries posted since a day, newest first, at most ``max_pages`` pages of them.

    bioRxiv lists a window from its oldest day to its newest, so the pages are
    read from the end. When the window is longer than ``max_pages``, the oldest
    entries are left out, which is logged and told to ``on_cap``.

    Only a COMPLETE pull is cached. A failed page (transport error, timeout,
    non-200, a body without a ``collection`` list) raises `SourceRequestError`
    and caches nothing, so the next caller asks again instead of reading an
    outage as "no entries" (ledger 106 item 3c). Network-off and quota refusals
    propagate unchanged.
    """
    key = (server, since, max_pages)
    with _WINDOW_LOCKS[key]:
        cached = _WINDOW_CACHE.get(key)
        if cached is None or monotonic() - cached[0] >= _WINDOW_CACHE_TTL_S:
            cached = (monotonic(), *_pull_window(server, since, max_pages=max_pages))
            _WINDOW_CACHE[key] = cached
    _, entries, capped = cached
    if capped and on_cap is not None:
        on_cap()
    return entries


def _pull_window(server: str, since: str, *, max_pages: int) -> tuple[list[dict], bool]:
    """Read the window's pages: the entries, newest first, and whether the cap cut it."""
    # The first page says how many entries the window holds and how many a page has.
    page, total = _window_page(server, since, 0)
    size = len(page)
    first = max(0, total - max_pages * size)
    # That page is part of the answer only when the window is read from its start.
    entries = [] if first else page
    for start in range(first or size, total, size or 1):
        entries += _window_page(server, since, start)[0]
    if first:
        logger.warning(
            "bioRxiv window since %s: safety cap reached, %d of %d entries read",
            since,
            len(entries),
            total,
        )
    return entries[::-1], first > 0


def _window_page(server: str, since: str, start: int) -> tuple[list[dict], int]:
    """One page of the window since a day, from entry ``start``, and the window's length."""
    what = f"bioRxiv {server} window since {since} from entry {start}"
    body = request_json(
        get_source_http_client("biorxiv"),
        f"/details/{server}/{since}/{utcnow().date().isoformat()}/{start}/json",
        source="biorxiv",
        what=what,
        timeout=20,
        miss_statuses=(),
    )
    messages = body.get("messages") if isinstance(body, dict) else None
    message = (
        messages[0]
        if isinstance(messages, list) and messages and isinstance(messages[0], dict)
        else {}
    )
    page = body.get("collection") if isinstance(body, dict) else None
    status = str(message.get("status") or "")
    # A refused request answers 200 with the reason in the message and no entries.
    if not page and status and status != "ok" and not status.lower().startswith("no posts"):
        raise SourceRequestError(f"{what}: {status}", source="biorxiv")
    if not isinstance(page, list) and not status:
        raise SourceRequestError(f"{what} has no collection list", source="biorxiv")
    entries = [entry for entry in page or [] if isinstance(entry, dict)]
    return entries, int(message.get("total") or len(entries))


def search_works(
    query: str,
    *,
    limit: int = 20,
    from_year: int | None = None,
    published_since: str | None = None,
    server: str = "biorxiv",
    on_cap: Callable[[], None] | None = None,
) -> list[dict]:
    """Search recent bioRxiv entries by local lexical reranking.

    With ``published_since`` (a day) the whole window from that day is read, up
    to a safety cap. Without it, a caller waits for the answer: the newest two
    days or so. The window is shared across callers (`_fetch_recent_window`);
    this function only re-ranks it for `query`, so N monitors cost one pull.

    ``[]`` only when the window answered and nothing in it matches. A failed
    window fetch raises `SourceRequestError` (see `_fetch_recent_window`).
    """
    query = (query or "").strip()
    if not query:
        return []

    if published_since:
        entries = _fetch_recent_window(
            server, published_since, max_pages=_WINDOW_MAX_PAGES, on_cap=on_cap
        )
    else:
        month_ago = (utcnow() - timedelta(days=30)).date().isoformat()
        entries = _fetch_recent_window(server, month_ago, max_pages=_WINDOW_SHORT_PAGES)
    out: list[tuple[float, dict]] = []
    seen_keys: set[str] = set()
    for entry in entries:
        score = _lexical_score(query, entry)
        if score <= 0.0:
            continue
        candidate = _entry_to_candidate(entry, score, server=server)
        if not candidate:
            continue
        year = candidate.get("year")
        if from_year and isinstance(year, int) and year < from_year:
            continue
        dedupe_key = str(candidate.get("canonical_doi") or candidate.get("doi") or candidate.get("url") or "")
        if dedupe_key in seen_keys:
            continue
        seen_keys.add(dedupe_key)
        out.append((score, candidate))

    out.sort(key=lambda item: item[0], reverse=True)
    top = [candidate for _, candidate in out[: max(1, limit)]]
    return reconcile_published_versions(top, server=server, limit=min(5, len(top)))
