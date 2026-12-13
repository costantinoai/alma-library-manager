"""Google Scholar identifier helpers (pure: no network).

A Google Scholar id is read from a URL or a bare token. The only source the
app asks for one is the person's own ORCID record (its researcher links, read
by ``core.author_record.author_from_orcid``; ledger 106 step 6e): the Semantic
Scholar author search and the separate ORCID ``/person`` fetch that lived here
found none and were removed.
"""

from __future__ import annotations

import logging
import re
from urllib.parse import parse_qs, urlparse

from alma.core.utils import (  # noqa: F401  (normalize_orcid re-exported for back-compat)
    normalize_orcid,
)

logger = logging.getLogger(__name__)

_SCHOLAR_ID_RE = re.compile(r"^[A-Za-z0-9_-]{8,20}$")


def scholar_url_for_id(scholar_id: str | None) -> str | None:
    sid = (scholar_id or "").strip()
    if not sid:
        return None
    return f"https://scholar.google.com/citations?user={sid}"


def extract_scholar_id(value: str | None) -> str | None:
    """Extract a Google Scholar profile ID from raw value or URL."""
    raw = (value or "").strip()
    if not raw:
        return None

    # Direct candidate (ID-like token)
    if _SCHOLAR_ID_RE.match(raw):
        return raw

    try:
        parsed = urlparse(raw)
        if parsed.netloc and "scholar.google." in parsed.netloc.lower():
            query = parse_qs(parsed.query or "")
            user_values = query.get("user") or []
            if user_values:
                sid = (user_values[0] or "").strip()
                if _SCHOLAR_ID_RE.match(sid):
                    return sid
    except ValueError:
        # urlparse refuses the text (a broken IPv6 host): the regex below
        # still reads a `user=` id out of it.
        logger.debug("Scholar URL %r does not parse; trying the query pattern", raw)

    # Query-fragment fallback
    m = re.search(r"(?:[?&]user=)([A-Za-z0-9_-]{8,20})", raw)
    if m:
        sid = m.group(1)
        if _SCHOLAR_ID_RE.match(sid):
            return sid

    return None
