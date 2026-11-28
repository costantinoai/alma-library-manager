"""Backend-agnostic fetch facade.

Routes calls to either Google Scholar (existing) or OpenAlex (new) based on
centralized configuration.

IMPORTANT: All configuration access goes through alma.config module.
"""

from __future__ import annotations

import importlib
import sys
from datetime import datetime

from alma.config import (
    get_all_settings,
    get_backend,
    get_fetch_year,
)
from alma.core.database import _init_authors_db
from alma.openalex.client import fetch_works_for_author


def _backend() -> str:
    """Get configured backend.

    DEPRECATED: Use alma.config.get_backend() directly.
    """
    return get_backend()


def _settings() -> dict:
    """Get all settings.

    DEPRECATED: Use alma.config.get_all_settings() directly.
    """
    return get_all_settings()


def fetch_publications_by_id(
    author_id: str,
    output_folder: str | None = None,
    args=None,
    from_year: int | None = None,
    exclude_not_cited_papers: bool = False,
):
    # Use centralized config for default data directory
    if output_folder is None:
        from alma.config import get_data_dir
        output_folder = str(get_data_dir())
    if _backend() == "scholar":
        # Prefer an existing test stub if present; otherwise import normally
        mod = sys.modules.get("alma.core.fetcher") or importlib.import_module("alma.core.fetcher")
        try:
            fy = from_year if from_year is not None else datetime.now().year
            return mod.fetch_publications_by_id(
                author_id,
                output_folder=output_folder,
                args=args,
                from_year=fy,
                exclude_not_cited_papers=exclude_not_cited_papers,
            )
        finally:
            # Keep potential test stub for subsequent calls within the same test
            pass

    # OpenAlex path
    # For scholar backend, default to current year if from_year is None
    if _backend() == "scholar" and from_year is None:
        from_year = datetime.now().year
    authors_db_path = f"{output_folder}/scholar.db"
    conn = _init_authors_db(authors_db_path)
    try:
        row = conn.execute("SELECT name, openalex_id FROM authors WHERE id=?", (author_id,)).fetchone()
    finally:
        conn.close()
    if not row:
        return []
    name, existing_oa = row
    # Determine from_year for OpenAlex (full history if enabled)
    # If caller didn't specify, use centralized setting; otherwise keep explicit value
    if from_year is None:
        from_year = get_fetch_year()
    # Identity is the identity ladder's job (application/author_identity.py),
    # which the caller ran before reaching this fallback: without a stored
    # OpenAlex id there is nothing to fetch here (this path used to run the
    # resolver a second time and write the answer with a raw commit).
    openalex_id = existing_oa
    if not openalex_id:
        return []
    works = fetch_works_for_author(openalex_id, from_year)
    # Persist using the publications DB located under the output folder
    # Skip persistence when running in preview mode (test_fetching=True)
    test_fetching = getattr(args, "test_fetching", False)
    if not test_fetching:
        # Fetched above; stored now through THE paper writer on this function's
        # own connection, in one gated section (author links come from the
        # works' authorships).
        from alma.application.ingest import IngestItem, persist
        from alma.core.database import connect_scholar_db
        from alma.core.db_write import write_section

        conn = connect_scholar_db(f"{output_folder}/scholar.db")
        try:
            with write_section(conn, label="author refresh: store OpenAlex works"):
                persist(
                    conn,
                    [IngestItem(work=w, key=str(w.get("openalex_id") or ""), source="openalex") for w in works],
                    tier="full",
                    origin="author_works",
                    path="author_refresh",
                )
        finally:
            conn.close()
    # Optionally filter by citations if requested
    if exclude_not_cited_papers:
        works = [w for w in works if (w.get("num_citations") or 0) > 0]
    return works
