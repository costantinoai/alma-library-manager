#!/usr/bin/env python3
"""Google Scholar fetcher module.

IMPORTANT: All path resolution uses alma.config module.
Do not add hardcoded paths here.

@author: costantino_ai
"""

import logging
import os
import sqlite3

from alma.config import get_data_dir
from alma.core.author_identity import canonical_author_oid
from alma.core.database import (
    clean_pubs,
    ensure_output_folder,
)
from alma.core.sql_helpers import is_missing_table
from alma.core.sqlite_config import SQLITE_CONNECT_TIMEOUT_S, apply_busy_timeout
from alma.core.time import utcnow

logger = logging.getLogger(__name__)

DB_NAME = "scholar.db"

# Default directory of the cache database: the data dir of the centralized config.
DEFAULT_DB_DIR = str(get_data_dir())


def get_scholarly_client():
    """Return the one :mod:`scholarly` client (``core.scholar_access``).

    Raises when the network switch is off or the client cannot be used, so a
    Scholar refresh fails loudly instead of returning nothing. Every page it
    reads goes through the shared transport (pacing, retries, call ledger).
    """
    from alma.core.scholar_access import scholarly_for_publications

    return scholarly_for_publications()


def _init_db(db_path: str) -> sqlite3.Connection:
    """Ensure the SQLite database and table exist.

    Args:
        db_path: Location of the SQLite database file.

    Returns:
        sqlite3.Connection: Open connection to the database.
    """

    conn = sqlite3.connect(db_path, timeout=SQLITE_CONNECT_TIMEOUT_S)
    conn.row_factory = sqlite3.Row
    # Wait for the single SQLite writer rather than erroring instantly under
    # contention (mirrors alma.api.deps.open_db_connection).
    apply_busy_timeout(conn)
    conn.execute(
        """CREATE TABLE IF NOT EXISTS papers (
                id TEXT PRIMARY KEY,
                title TEXT,
                year INTEGER,
                abstract TEXT,
                url TEXT,
                cited_by_count INTEGER
            )"""
    )
    return conn


def fetch_publication_details(pub):
    """Populate a publication dictionary with details from Google Scholar.

    The pages are read by the shared transport, which owns pacing and retries
    (``core.scholar_access``). A failure is not retried here and not swallowed:
    it raises (``ScholarBlockedError`` when Scholar refused the page,
    ``SourceRequestError`` for any other failed request).

    Args:
        pub: The publication skeleton returned by :mod:`scholarly`.

    Returns:
        dict: The enriched publication dictionary.
    """
    logger.debug("Fetching details for publication %s.", pub["bib"]["title"])
    return get_scholarly_client().fill(pub)


def fetch_author_details(author_id):
    """Retrieve the publications of a Google Scholar profile.

    Like :func:`fetch_publication_details`, a failed request raises: a
    profile that could not be read is a failed refresh, never an author with
    no publications.

    Args:
        author_id: Google Scholar identifier of the author.

    Returns:
        list: Publications listed on the author's profile.
    """
    client = get_scholarly_client()
    author = client.fill(client.search_author_id(author_id))
    return author["publications"]


def load_cache(author_id, output_folder=DEFAULT_DB_DIR):
    """Load cached publications for an author from the SQLite database.

    Args:
        author_id: Google Scholar identifier for the author.
        output_folder: Directory where the cache database is stored.

    Returns:
        list: Publications previously cached for the author.
    """

    db_path = os.path.join(output_folder, DB_NAME)
    conn = _init_db(db_path)
    try:
        cursor = conn.execute(
            """SELECT p.title, p.year, p.abstract, p.url, p.cited_by_count
               FROM papers p
               JOIN publication_authors pa ON pa.paper_id = p.id
               WHERE pa.openalex_id = ?""",
            (author_id,),
        )
        rows = cursor.fetchall()
        cached = [
            {
                "bib": {"title": title, "pub_year": str(year), "abstract": abstract},
                "pub_url": url,
                "num_citations": cited_by_count,
            }
            for title, year, abstract, url, cited_by_count in rows
        ]
        return cached
    except sqlite3.OperationalError as exc:
        # A database the refresh never wrote to has no author links yet: an
        # empty cache. Any other database error is not hidden.
        if not is_missing_table(exc):
            raise
        return []
    finally:
        conn.close()


def get_pubs_to_fetch(author_pubs, cached_pubs, from_year, args):
    """
    Determines the publications that need to be fetched based on cached data and the specified year.

    Returns:
    - list: List of publications to fetch.
    """
    test_fetching = getattr(args, "test_fetching", False)
    if test_fetching:
        logging.warning(
            f"--test_fetching flag True. Loading only cached papers < {str(from_year)}"
        )

    # Extract titles from cached publications, only titles before from_year if test_fetching is True
    cached_titles = (
        [pub["bib"]["title"] for pub in cached_pubs]
        if not test_fetching
        else [
            pub["bib"]["title"]
            for pub in cached_pubs
            if "pub_year" in pub["bib"].keys()
            and int(pub["bib"]["pub_year"]) < int(from_year)
        ]
    )

    if getattr(args, "update_cache", False):
        # Do not filter pubs. If this is True, it means we want to update the cache. So we fetch
        # all the author's pubs for the last year
        logger.info(
            "--update_cache flag True. Re-fetching author's pubs and generating new cache."
        )
        pubs_to_fetch = [
            item
            for item in author_pubs
            if "pub_year" in item["bib"].keys()
            and int(item["bib"]["pub_year"]) >= int(from_year)
        ]
    else:
        # Filter out publications to fetch based on title and year, only titles >= from_year if test_fetching == True
        pubs_to_fetch = [
            item
            for item in author_pubs
            if not any(
                item["bib"]["title"].split(" …")[0] in title for title in cached_titles
            )  # this handles the titles that are cut with ' …'
            # if item["bib"]["title"] not in cached_titles # this was wrong.. longer titles get cut with ' …' so they get loaded again every time if we use this
            and "pub_year" in item["bib"].keys()
            and int(item["bib"]["pub_year"]) >= int(from_year)
        ]

    return pubs_to_fetch


def fetch_selected_pubs(pubs_to_fetch):
    """Fetch the details of the selected publications, one after another.

    The transport sends one Scholar page at a time at its own pace, so the
    pages are asked for in order; the first failure raises and ends the run.

    Args:
        pubs_to_fetch: Publications to enrich.

    Returns:
        list: The fetched publications.
    """
    if not pubs_to_fetch:
        logger.debug("No new publications. Skipping..")
        return []
    return [fetch_publication_details(pub) for pub in pubs_to_fetch]


def save_updated_cache(
    fetched_pubs, cached_pubs, author_id, output_folder=DEFAULT_DB_DIR, args=None
):
    """Persist fetched publications to the SQLite cache.

    Parameters:
    - fetched_pubs (list): List of newly fetched publications.
    - cached_pubs (list): Unused; retained for backward compatibility.
    - output_folder (str, optional): Directory where the cache database is stored.
      Defaults to ``DEFAULT_DB_DIR``.
    - args (argparse.Namespace, optional): Object with the ``update_cache`` flag.
    """

    db_path = os.path.join(output_folder, DB_NAME)
    conn = _init_db(db_path)
    # Ensure publication_authors junction table exists for author associations
    conn.execute(
        """CREATE TABLE IF NOT EXISTS publication_authors (
                paper_id TEXT NOT NULL,
                openalex_id TEXT NOT NULL,
                display_name TEXT NOT NULL DEFAULT '',
                orcid TEXT DEFAULT '',
                position TEXT DEFAULT '',
                PRIMARY KEY (paper_id, openalex_id)
            )"""
    )
    logger.debug(f"Updating cache for author {author_id}.")
    try:
        # `update_cache` only widens WHICH publications are re-fetched (see
        # `fetch_publications_by_id`). Writing is always add-or-fill: a refresh
        # never deletes papers or their author links (D3). The old block here
        # deleted every paper linked to the author, Library papers included,
        # and swallowed any error.
        from alma.application.ingest import IngestItem, persist
        from alma.core.db_write import write_in_timed_sections
        from alma.services.corpus_rehydrate import schedule_pending_hydration_sweep

        fetched_iso = utcnow().strftime('%Y-%m-%dT%H:%M:%SZ')
        hydration_ids: set[str] = set()

        def _payload(pub: dict) -> dict | None:
            """A Scholar publication in THE paper writer's vocabulary (no ids: Scholar has none)."""
            bib = pub.get("bib") or {}
            title = (bib.get("title") or "").strip()
            if not title:
                return None
            return {
                "title": title,
                "year": bib.get("pub_year"),
                "abstract": bib.get("abstract"),
                "url": (pub.get("pub_url") or "").strip(),
                "cited_by_count": pub.get("num_citations"),
                "publication_date": bib.get("pub_date") or bib.get("date"),
            }

        payloads = [p for p in (_payload(pub) for pub in fetched_pubs) if p is not None]
        author_oid = canonical_author_oid(conn, author_id)

        def _write_one(payload: dict) -> None:
            # Dedup (canonical triple; Scholar gives no ids, so year + title),
            # fill-only merge or insert, group settle: all THE writer's.
            outcome = persist(
                conn,
                [IngestItem(work=payload, source="scholar", new_row={"fetched_at": fetched_iso})],
                tier="full",
                origin="scholar",
                path="scholar_refresh",
                sweep=False,
            )
            [result] = outcome.results
            hydration_ids.update(outcome.hydration_ids)
            if result.root_id is None or result.component:
                return
            conn.execute(
                """INSERT OR IGNORE INTO publication_authors (paper_id, openalex_id, display_name)
                   VALUES (?, ?, '')""",
                (result.root_id, author_oid),
            )

        # Gathered above (network); written now in gated sections cut by time.
        write_in_timed_sections(conn, payloads, _write_one, label="scholar refresh papers")
        # The papers are in the hydration ledger (the writer enqueued them);
        # ONE sweep for the run, after every section committed.
        if hydration_ids:
            schedule_pending_hydration_sweep(reason="paper_insert")
    finally:
        conn.close()


def fetch_publications_by_id(
    author_id,
    output_folder=DEFAULT_DB_DIR,
    args=None,
    from_year=2023,
    exclude_not_cited_papers=False,
):
    """
    Fetches and caches publications of a specific author using their Google Scholar ID.

    Parameters:
    - author_id (str): Google Scholar ID of the author.
    - output_folder (str, optional): Directory where the fetched publications will be cached.
      Defaults to ``DEFAULT_DB_DIR``.
    - from_year (int, optional): Limit publications to this year. Defaults to 2023.
    - exclude_not_cited_papers (bool, optional): If True, only return papers that have been cited. Defaults to False.

    Returns:
    - list: A list of publications, filtered and processed based on given parameters.

    Raises:
    - ScholarBlockedError: Google Scholar refused a page (HTTP 403 or a captcha).
    - SourceRequestError: Any other failed Scholar request.
    - NetworkAccessDisabledError: Outbound network is switched off.

    How it works:
    1. Check if the output folder exists. If not, it creates it.
    2. Fetch author details from Google Scholar.
    3. Load cached publications if available.
    4. Filter out already cached publications.
    5. Fetch details of the new publications in parallel.
    6. Cache the updated list of publications to a temporary folder.
    7. Process the fetched list based on parameters (e.g., year, citations).

    Note:
    - The 'scholarly' library parses the pages; the shared transport reads them
      (``core.scholar_access``), paced and retried there.
    - Google Scholar may refuse pages after many requests; the run then raises
      ``ScholarBlockedError`` and stores nothing.
    """
    # Ensure the cache directory exists
    ensure_output_folder(output_folder)

    # Load cached publications first
    cached_pubs = load_cache(author_id, output_folder)

    # Read the author's profile; a page Scholar refused raises (ScholarBlockedError)
    author_pubs = fetch_author_details(author_id)

    # Determine which publications need to be fetched
    pubs_to_fetch = get_pubs_to_fetch(author_pubs, cached_pubs, from_year, args)

    # Fetch the details of the publications not cached yet, one page at a time
    fetched_pubs = fetch_selected_pubs(pubs_to_fetch)

    # Save to the cache unless this is a preview run (`test_fetching`)
    test_fetching = getattr(args, "test_fetching", False)
    if not test_fetching:
        save_updated_cache(fetched_pubs, cached_pubs, author_id, output_folder, args)

    # Clean and return the publications
    return clean_pubs(fetched_pubs, from_year, exclude_not_cited_papers)

