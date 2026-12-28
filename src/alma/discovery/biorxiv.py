"""bioRxiv discovery source adapter."""

from __future__ import annotations

import logging
from collections.abc import Callable

from alma.core.http_sources import get_source_http_client
from alma.core.utils import normalize_doi
from alma.discovery import europe_pmc

logger = logging.getLogger(__name__)

#: The server's name in Europe PMC.
_PUBLISHER = "bioRxiv"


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


def search_works(query: str, *, limit: int = 20, from_year: int | None = None) -> list[dict]:
    """bioRxiv's best matches for a free-text query, through Europe PMC.

    bioRxiv itself has no keyword search. Its listing by date answers with 30
    entries in 15 to 28 s and some 200 arrive a day, so reading it never ended
    within a search. Europe PMC indexes every bioRxiv preprint, about a week
    after it is posted, and searches them in one request. Raises as
    `europe_pmc.search_works` does.
    """
    return _as_preprints(europe_pmc.search_works(query, limit=limit, from_year=from_year, publisher=_PUBLISHER))


def search_new_works(
    query: str,
    *,
    published_since: str,
    limit: int = 1000,
    on_cap: Callable[[], None] | None = None,
) -> list[dict]:
    """Every bioRxiv preprint since a date that matches ``query``; see `europe_pmc.search_new_works`."""
    return _as_preprints(
        europe_pmc.search_new_works(
            query, published_since=published_since, limit=limit, on_cap=on_cap, publisher=_PUBLISHER
        )
    )


def _as_preprints(candidates: list[dict]) -> list[dict]:
    """Europe PMC's records under the name of the server that holds the preprint."""
    return [{**candidate, "journal": _PUBLISHER, "source_api": "biorxiv"} for candidate in candidates]
