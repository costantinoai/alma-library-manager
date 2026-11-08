#!/usr/bin/env python3
"""TEST-ONLY. Seed two Library rows of one work into an isolated e2e ALMa database.

``frontend/e2e/paper-group-repair.spec.mjs`` needs a published paper and its
preprint saved as two separate Library rows, which is the state the paper-group
repair exists to merge. No API creates that state any more: a second save of the
same title and year resolves to the first row, and ingest folds a preprint into
its journal paper. So the spec writes the two rows straight into the database of
the instance it drives, and every user action after that goes through the API.

This is not app code. It is not a route, the Docker image never contains it (it
copies only ``frontend/dist``), and it imports nothing from ALMa, so it runs
under any ``python3``. It refuses to write unless:

* ``--db`` names the database file (there is no default path);
* ``--profile``, the instance's profile from ``GET /extension/ping``, is not
  ``prod``;
* ``--fingerprint``, the ``db_fingerprint`` from the same ping, equals the
  sha256 of this file's real path (first 12 hex characters, as
  ``api/routes/extension.py::_instance_identity`` computes it), so the rows
  land in the database of the server under test and nowhere else;
* no row already carries either DOI.

Prints ``{"published_id": ..., "preprint_id": ...}`` on stdout.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import sys
import uuid
from datetime import datetime, timezone

#: Same value as ``alma.core.sqlite_config.SQLITE_BUSY_TIMEOUT_MS``: the server
#: is running and may hold the write lock for a moment.
BUSY_TIMEOUT_MS = 30_000


class SeedRefusedError(RuntimeError):
    """The target is not an isolated e2e database this helper may write."""


def db_fingerprint(db_path: str) -> str:
    """The instance identity ALMa reports for ``db_path`` (``/extension/ping``)."""
    return hashlib.sha256(os.path.realpath(db_path).encode("utf-8")).hexdigest()[:12]


def check_target(db_path: str, *, profile: str, fingerprint: str) -> None:
    """Raise ``SeedRefusedError`` unless ``db_path`` is the non-prod instance's database."""
    if not db_path:
        raise SeedRefusedError("--db is required; there is no default database")
    if (profile or "").strip().lower() in {"", "prod"}:
        raise SeedRefusedError(f"instance profile is {profile!r}; seed only an isolated (non-prod) instance")
    if not os.path.isfile(db_path):
        raise SeedRefusedError(f"{db_path} does not exist")
    actual = db_fingerprint(db_path)
    if actual != (fingerprint or "").strip():
        raise SeedRefusedError(
            f"{db_path} (fingerprint {actual}) is not the database behind the instance "
            f"(fingerprint {fingerprint!r})"
        )


def seed_library_versions(
    db_path: str, *, title: str, year: int, published_doi: str, preprint_doi: str
) -> dict[str, str]:
    """Write the published row and the preprint row, both in the Library, in one transaction."""
    now = datetime.now(timezone.utc).isoformat()
    rows = {
        "published_id": (str(uuid.uuid4()), published_doi),
        "preprint_id": (str(uuid.uuid4()), preprint_doi),
    }
    conn = sqlite3.connect(db_path, timeout=BUSY_TIMEOUT_MS / 1000, isolation_level=None)
    try:
        conn.execute(f"PRAGMA busy_timeout = {BUSY_TIMEOUT_MS}")
        conn.execute("BEGIN IMMEDIATE")
        try:
            taken = conn.execute(
                "SELECT doi FROM papers WHERE LOWER(doi) IN (LOWER(?), LOWER(?))",
                (published_doi, preprint_doi),
            ).fetchall()
            if taken:
                raise SeedRefusedError(f"a paper already has DOI {taken[0][0]}")
            for paper_id, doi in rows.values():
                conn.execute(
                    "INSERT INTO papers "
                    "(id, title, year, doi, status, added_at, added_from, created_at, updated_at) "
                    "VALUES (?, ?, ?, ?, 'library', ?, 'manual', ?, ?)",
                    (paper_id, title, year, doi, now, now, now),
                )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
    finally:
        conn.close()
    return {key: paper_id for key, (paper_id, _doi) in rows.items()}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--db", required=True, help="the e2e instance's scholar.db")
    parser.add_argument("--profile", required=True, help="instance.profile from /extension/ping")
    parser.add_argument("--fingerprint", required=True, help="instance.db_fingerprint from /extension/ping")
    parser.add_argument("--title", required=True)
    parser.add_argument("--year", required=True, type=int)
    parser.add_argument("--published-doi", required=True)
    parser.add_argument("--preprint-doi", required=True)
    args = parser.parse_args(argv)
    try:
        check_target(args.db, profile=args.profile, fingerprint=args.fingerprint)
        ids = seed_library_versions(
            args.db,
            title=args.title,
            year=args.year,
            published_doi=args.published_doi,
            preprint_doi=args.preprint_doi,
        )
    except SeedRefusedError as exc:
        print(f"seed_library_versions: refused: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(ids))
    return 0


if __name__ == "__main__":
    sys.exit(main())
