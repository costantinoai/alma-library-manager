"""ORCID public API adapter: the one ORCID record fetch, read into an `AuthorRecord`."""

from __future__ import annotations

import logging

from alma.core.author_record import AuthorRecord, author_from_orcid
from alma.core.fetch_outcome import SourceRequestError, request_json
from alma.core.http_sources import get_source_http_client
from alma.core.utils import normalize_orcid, utcnow_iso

logger = logging.getLogger(__name__)


def fetch_record_by_orcid(orcid: str) -> AuthorRecord | None:
    """One public ORCID record, read into an `AuthorRecord` (``core.author_record.author_from_orcid``).

    None when the ORCID is malformed or ORCID has no such record (404). A
    failed request (transport error, any other status, a body that is not a
    JSON object) raises `SourceRequestError` (ledger 106 step 6a): author
    hydration used to stamp an outage `orcid_record_not_found`.
    """
    normalized = normalize_orcid(orcid or "")
    if not normalized:
        return None
    payload = request_json(
        get_source_http_client("orcid"),
        f"/{normalized}/record",
        source="orcid",
        what=f"ORCID record {normalized}",
        timeout=25,
    )
    if payload is None:
        return None
    if not isinstance(payload, dict):
        raise SourceRequestError(f"ORCID record {normalized}: answer is not an object", source="orcid")
    return author_from_orcid(payload, orcid=normalized, observed_at=utcnow_iso())
