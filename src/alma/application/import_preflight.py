"""Preflight forecasts for local library imports.

The importers still own parsing and persistence. This module only inspects the
normalized records before a background import is queued so the UI can show the
likely enrichment cost up front.
"""

from __future__ import annotations

import math
import sqlite3
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from alma.application import library as library_app
from alma.core.fetch_outcome import SourceRequestError
from alma.core.network_policy import ExternalAccessError
from alma.core.redaction import redact_sensitive_text
from alma.library import importer
from alma.services.eta import detect_auth, estimate_eta


@dataclass(frozen=True)
class ParsedImportRecords:
    """Normalized import records plus non-fatal parser errors."""

    records: list[dict[str, Any]]
    errors: list[str]
    # Canonical-identity collapses dropped during parsing (Zotero RDF only).
    # Surfaced so silent parse-time data loss can't hide (40.1).
    parse_duplicates: int = 0


def parse_bibtex_records(content: str) -> ParsedImportRecords:
    """Parse BibTeX into the same normalized shape used by `import_bibtex`."""
    import bibtexparser

    try:
        if hasattr(bibtexparser, "parse"):
            library = bibtexparser.parse(content)
            entries = library.entries
        else:
            library = bibtexparser.loads(content)
            entries = library.entries
    except Exception as exc:
        return ParsedImportRecords([], [f"BibTeX parse error: {exc}"])

    records: list[dict[str, Any]] = []
    errors: list[str] = []
    for entry in entries:
        norm = importer._normalize_bibtex_entry(entry)  # parser's canonical normalizer
        if not norm.get("title"):
            errors.append(f"Entry missing title: {entry.get('key', '?')}")
            continue
        records.append(norm)
    return ParsedImportRecords(records, errors)


def parse_zotero_rdf_records(content: str) -> ParsedImportRecords:
    """Parse Zotero RDF into the same normalized shape used by `import_zotero_rdf`."""
    try:
        records, parse_duplicates = importer._parse_zotero_rdf(content)
        return ParsedImportRecords(records, [], parse_duplicates=parse_duplicates)
    except Exception as exc:
        return ParsedImportRecords([], [f"Zotero RDF parse error: {exc}"])


def fetch_zotero_records(
    library_id: str,
    api_key: str,
    *,
    library_type: str = "user",
    collection_key: str | None = None,
) -> ParsedImportRecords:
    """Fetch Zotero items and normalize them without writing Library rows.

    A library that did not answer raises ``SourceRequestError`` (a 502 naming
    Zotero), never an empty preview: "0 records" would read as an empty library.
    """
    try:
        zot = importer.zotero_client(library_id, library_type, api_key)
        if collection_key:
            items = zot.collection_items(collection_key, itemType="-attachment -note")
        else:
            items = zot.everything(zot.items(itemType="-attachment -note"))
    except ExternalAccessError:
        raise
    except Exception as exc:
        # The message may quote the request; the key never leaves this function.
        detail = redact_sensitive_text(str(exc))
        if api_key:
            detail = detail.replace(api_key, "***")
        raise SourceRequestError(f"Zotero fetch failed: {detail}", source="zotero") from exc

    records: list[dict[str, Any]] = []
    errors: list[str] = []
    for item in items:
        norm = importer._normalize_zotero_item(item)
        if not norm.get("title"):
            errors.append(f"Zotero item missing title (key={item.get('key', '?')})")
            continue
        records.append(norm)
    return ParsedImportRecords(records, errors)


def summarize_records(
    conn: sqlite3.Connection,
    records: Iterable[dict[str, Any]],
    *,
    source: str,
    errors: Iterable[str] = (),
    parse_duplicates: int = 0,
) -> dict[str, Any]:
    """Return identifier, duplicate, and likely-enrichment counts for records."""
    rows = list(records)
    error_list = list(errors)
    total = len(rows) + len(error_list)
    valid = len(rows)
    with_doi = 0
    with_url_only = 0
    title_search_needed = 0
    with_abstract = 0
    rich_metadata = 0
    existing_matches = 0
    existing_already_in_library = 0
    existing_promotable = 0
    likely_new_rows = 0

    for row in rows:
        title = str(row.get("title") or "").strip()
        doi = str(row.get("doi") or "").strip()
        url = str(row.get("url") or "").strip()
        abstract = str(row.get("abstract") or "").strip()
        authors = str(row.get("authors") or "").strip()
        year = row.get("year")

        if doi:
            with_doi += 1
        elif url:
            with_url_only += 1
        if not doi:
            title_search_needed += 1
        if abstract:
            with_abstract += 1
        if doi and abstract and authors and year:
            rich_metadata += 1

        existing = library_app.find_existing_paper_root(conn, doi=doi, title=title, year=year)
        if existing:
            existing_matches += 1
            # An existing row is only truly *skipped* if it is already a saved
            # Library paper. A tracked/dismissed match is PROMOTED into the
            # Library on import (counted as "imported"), so it must not inflate
            # the forecasted skip count — this is what made the preflight
            # forecast (8 matches) disagree with the result (3 skipped).
            status_row = conn.execute(
                "SELECT status FROM papers WHERE id = ?", (existing,)
            ).fetchone()
            status = str((status_row["status"] if status_row else "") or "").strip().lower()
            if status == "library":
                existing_already_in_library += 1
            else:
                existing_promotable += 1
        else:
            likely_new_rows += 1

    # OpenAlex can batch DOI-bearing records, while title-only resolution is
    # one search-style request per record. This is intentionally a forecast, not
    # a promise: import promotion/dedup can shrink the actual queue.
    openalex_requests = math.ceil(with_doi / 50) + title_search_needed if valid else 0
    s2_vector_candidates = with_doi
    openalex_authed, s2_authed = detect_auth()
    from alma.core.provider_quota import forecast_openalex_quota

    quota = forecast_openalex_quota(
        list_requests=math.ceil(with_doi / 50) if valid else 0,
        search_requests=title_search_needed if valid else 0,
    )

    return {
        "source": source,
        "total_entries": total,
        "valid_entries": valid,
        "parse_errors": len(error_list),
        "errors": error_list[:20],
        "identifiers": {
            "doi": with_doi,
            "url_only": with_url_only,
            "title_search_needed": title_search_needed,
        },
        "metadata": {
            "with_abstract": with_abstract,
            "rich_enough_to_skip_most_hydration": rich_metadata,
        },
        "dedup": {
            "existing_matches": existing_matches,
            # Of the existing matches: how many will be SKIPPED (already saved to
            # Library) vs PROMOTED into the Library (tracked/other → imported).
            # The forecasted "skipped" is `already_in_library`, not the total.
            "already_in_library": existing_already_in_library,
            "promotable_to_library": existing_promotable,
            "likely_new_rows": likely_new_rows,
            # Records collapsed at parse time (Zotero RDF resource aliases /
            # shared containers). Non-zero means the source file carried
            # duplicate identities — surfaced, never silently dropped (40.1).
            "parse_duplicates": parse_duplicates,
        },
        "likely_source_calls": {
            "openalex": openalex_requests,
            "semantic_scholar_title_search": title_search_needed,
            "semantic_scholar_vector_batch_candidates": s2_vector_candidates,
        },
        "quota": quota.to_wire(),
        "eta": {
            "openalex": estimate_eta(
                "corpus_metadata",
                with_doi,
                openalex_authed=openalex_authed,
                s2_authed=s2_authed,
            ),
            "title_resolution": estimate_eta(
                "title_resolution",
                title_search_needed,
                openalex_authed=openalex_authed,
                s2_authed=s2_authed,
            ),
            "s2_vector": estimate_eta(
                "s2_vector",
                s2_vector_candidates,
                openalex_authed=openalex_authed,
                s2_authed=s2_authed,
            ),
        },
    }
