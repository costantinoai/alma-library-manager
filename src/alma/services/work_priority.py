"""In which order background work reaches the papers.

Owner's rule (2026-11-30): "Library and rated papers, then the Feed window, then
the rest". One owner, read by every background selector that cannot do
everything at once (the local embedding fill; the Semantic Scholar dispatcher,
ledger 120): on a small machine the first hundred papers are the ones the owner
looks at.
"""

from __future__ import annotations

from alma.application.paper_actions import LIBRARY_STATUS


def paper_priority_tier_sql(alias: str = "p") -> str:
    """SQL for a paper's tier, lower first. Takes ONE bound value: `priority_tier_params()`.

    0. the owner's own papers: in the Library, on the reading list, or rated
       (liked, loved or disliked: a negative rating steers ranking as much as a
       positive one);
    1. in the Feed's window (`feed_rows._in_view_sql`): what the Feed shows now;
    2. the rest.
    """
    from alma.application.feed_rows import _in_view_sql

    return f"""(CASE
        WHEN {alias}.status = '{LIBRARY_STATUS}'
          OR COALESCE({alias}.rating, 0) != 0
          OR COALESCE(NULLIF(TRIM({alias}.reading_status), ''), '') != '' THEN 0
        WHEN EXISTS (
            SELECT 1 FROM feed_items wpfi
            WHERE wpfi.paper_id = {alias}.id AND {_in_view_sql(alias, 'wpfi')}
        ) THEN 1
        ELSE 2 END)"""


def priority_tier_params() -> list[str]:
    """The bound value of :func:`paper_priority_tier_sql`: the Feed window's cutoff."""
    from alma.application.feed_rows import feed_view_cutoff

    return [feed_view_cutoff()]
