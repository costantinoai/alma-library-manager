"""Bootstrap endpoint — single API call for initial frontend page load."""

import logging
import sqlite3

from fastapi import APIRouter, Depends

from alma.api.deps import get_current_user, get_db
from alma.application import discovery as discovery_app
from alma.application import feed as feed_app
from alma.core import addons
from alma.core.sql_helpers import standalone_paper_sql
from alma.version import get_app_version

logger = logging.getLogger(__name__)

router = APIRouter(
    tags=["bootstrap"],
    dependencies=[Depends(get_current_user)],
    responses={401: {"description": "Unauthorized"}},
)


@router.get(
    "/bootstrap",
    summary="Bootstrap data for frontend",
    description="Returns summary stats, library counts, and settings needed for the initial page load in a single request.",
)
def get_bootstrap(
    db: sqlite3.Connection = Depends(get_db),
    user: dict = Depends(get_current_user),
):
    """Counts for the first page load. A count that failed fails the request
    (every table is part of the schema): a zero would read as "0 new"."""

    # Library counts
    total_papers = db.execute(
        f"SELECT COUNT(*) AS c FROM papers WHERE status = 'library' AND {standalone_paper_sql('papers')}"
    ).fetchone()["c"]

    total_candidates = db.execute(
        f"SELECT COUNT(*) AS c FROM papers WHERE status = 'tracked' AND {standalone_paper_sql('papers')}"
    ).fetchone()["c"]

    total_authors = db.execute(
        "SELECT COUNT(*) AS c FROM authors"
    ).fetchone()["c"]

    followed_authors = db.execute("SELECT COUNT(*) AS c FROM followed_authors").fetchone()["c"]
    total_collections = db.execute("SELECT COUNT(*) AS c FROM collections").fetchone()["c"]
    total_tags = db.execute("SELECT COUNT(*) AS c FROM tags").fetchone()["c"]

    # Feed badge count — papers fetched in the latest completed refresh OR the
    # rolling last 24 hours. The Feed list and card pills share this predicate.
    feed_unread = feed_app.count_new_feed_items(db)

    # Active lenses count
    active_lenses = db.execute(
        "SELECT COUNT(*) AS c FROM discovery_lenses WHERE is_active = 1"
    ).fetchone()["c"]

    # Discovery badge: recommendations created by latest successful refresh.
    pending_recs = db.execute(f"""
        SELECT COUNT(*) AS c
        FROM recommendations r
        JOIN papers p ON p.id = r.paper_id
        WHERE r.user_action IS NULL
          AND {standalone_paper_sql('p')}
        """).fetchone()["c"]
    new_recs = discovery_app.count_new_discovery_recommendations(db)

    has_owner = (
        db.execute("SELECT COUNT(*) AS c FROM followed_authors WHERE is_owner = 1").fetchone()["c"]
        > 0
    )

    return {
        "library": {
            "papers": total_papers,
            "candidates": total_candidates,
            "authors": total_authors,
            "followed_authors": followed_authors,
            "collections": total_collections,
            "tags": total_tags,
        },
        "feed": {
            "unread": feed_unread,
        },
        "discovery": {
            "active_lenses": active_lenses,
            "pending_recommendations": pending_recs,
            "new_recommendations": new_recs,
        },
        "addons": addons.bootstrap_state(db),
        "app": {
            "version": get_app_version(),
        },
        "onboarding": {
            "has_owner": has_owner,
        },
    }
