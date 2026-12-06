"""Fetch candidate papers from the Semantic Scholar Graph API."""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from alma.ai.embedding_sources import EMBEDDING_SOURCE_SEMANTIC_SCHOLAR
from alma.core.fetch_outcome import (
    IdentifierFetchOutcome,  # re-exported: callers import it from here
    SourceRequestError,
    request_json,
)
from alma.core.http_sources import get_source_http_client
from alma.core.network_policy import ExternalAccessError
from alma.core.scoring_math import query_match_score, query_tokens, rank_score
from alma.core.time import utcnow
from alma.core.utils import normalize_doi
from alma.core.vector_blob import VectorRefusedError, encode_vector, validate_vector

logger = logging.getLogger(__name__)

S2_SPECTER2_MODEL = "allenai/specter2_base"

FIELDS = (
    "paperId,corpusId,title,authors,year,journal,externalIds,citationCount,"
    "influentialCitationCount,tldr,"
    "abstract,url,publicationDate,embedding.specter_v2,"
    # Ledger 106 step 4: one /paper/batch call carries the metadata a paper
    # without OpenAlex needs (+~680 B/row, ~3.6% with the vector; measured live
    # 2026-11-07 on 40 Library papers). All six verified live on batch, search,
    # match, bulk and both recommendation endpoints. NOT `textAvailability`:
    # bulk and both recommendation endpoints answer 400 for it, and nothing
    # reads it (S2's empty abstract is already final for S2 in the record).
    "openAccessPdf,publicationTypes,venue,publicationVenue,s2FieldsOfStudy,referenceCount"
)
# No `aliases`: S2 removed that author field in May 2024 and answers any request
# that names it with HTTP 400 "Unrecognized or unsupported fields: [aliases]"
# (verified live 2026-11-06). Asking for it failed every author batch for 2.5 years.
AUTHOR_FIELDS = "authorId,name,affiliations,homepage,url,externalIds,paperCount,citationCount,hIndex"

# --- Endpoint → allowed fields contract (task 61 F8) -------------------------
# S2 does NOT accept the same `fields` set everywhere, and asking for an
# unsupported one is a hard HTTP 400, not a silent drop. Two shipped lanes died
# this way: `/paper/search/bulk` 400'd on the full list (fixed 2026-06-01 with a
# subtractive `_BULK_UNSUPPORTED_FIELDS` patch), and then `POST
# /recommendations/v1/papers` 400'd on exactly the same two fields because
# nobody added a *second* subtractive patch — that lane has returned `[]` since
# inception.
#
# A subtractive patch on a global list fails open: a new endpoint silently
# inherits every field, including ones it rejects. This registry is additive
# instead — an endpoint declares what it allows, and `project_fields` intersects.
# A new endpoint with no entry raises rather than guessing.
#
# All rows verified live 2026-07-27 against the configured key:
#   POST /paper/batch                     full set            -> 200
#   GET  /paper/search  /search/match     full set            -> 200
#   GET  /paper/search/bulk               tldr|embedding      -> 400
#   POST /recommendations/v1/papers       tldr|embedding      -> 400, reduced -> 200
#   GET  /recommendations/.../forpaper/*  tldr|embedding      -> 400, reduced -> 200
# Re-verified 2026-11-07 (ledger 106 step 4) for the six fields added to FIELDS:
# 200 with values on all six endpoints above. `textAvailability` -> 400 on bulk
# and both recommendation endpoints (kept out of FIELDS). forpaper returns
# `publicationVenue` as a bare id string, the others as an object.
#
# TRAP, and the reason this needs a registry rather than a probe: the field
# error only fires when the query actually MATCHES something. `GET /forpaper`
# with the full field set returns a clean `200 {"recommendedPapers": []}` on
# `from=recent` (which is empty for older seeds) and a hard 400 on
# `from=all-cs`. An endpoint can therefore look field-compatible right up
# until it starts returning results.
_ALL_PAPER_FIELDS = frozenset(FIELDS.split(","))
_NO_TLDR_OR_VECTOR = _ALL_PAPER_FIELDS - {"tldr", "embedding.specter_v2"}

#: Endpoint key -> fields that endpoint accepts. Keys are stable internal
#: labels, not URLs, so a path change does not silently orphan a row.
ENDPOINT_FIELDS: dict[str, frozenset[str]] = {
    "paper.batch": _ALL_PAPER_FIELDS,
    "paper.search": _ALL_PAPER_FIELDS,
    "paper.search.match": _ALL_PAPER_FIELDS,
    # Bulk cannot return nested data and rejects tldr + the vector.
    "paper.search.bulk": _NO_TLDR_OR_VECTOR,
    # Neither recommendation endpoint returns tldr or the vector. Candidates
    # from these lanes are hydrated by a follow-on `/paper/batch` if a vector
    # is needed.
    "recommendations.papers": _NO_TLDR_OR_VECTOR,
    # `forpaper` also serves venue and author subfields (live 200, 2026-11-07);
    # the author-network lane reads them.
    "recommendations.forpaper": _NO_TLDR_OR_VECTOR | {"venue", "authors.authorId", "authors.name"},
    "author.batch": frozenset(AUTHOR_FIELDS.split(",")),
    # Single-paper lookup, used for the open-access PDF link only.
    "paper.single": frozenset({"title", "year", "externalIds", "isOpenAccess", "openAccessPdf"}),
}


class SemanticScholarFieldError(ValueError):
    """Raised when a caller asks an endpoint for a field it does not accept."""


def project_fields(endpoint: str, requested: str | None = None) -> str:
    """Return the `fields` string ``endpoint`` accepts, preserving caller order.

    ``requested`` defaults to the full paper field set (or `AUTHOR_FIELDS` for
    author endpoints). Anything the endpoint does not support is dropped and
    logged at DEBUG — dropping is correct because the alternative is a 400 that
    takes the whole lane down, and every caller is asking for a superset it can
    live without.

    An unknown ``endpoint`` raises: that is a programming error, and failing
    loudly here is the entire point of the registry.
    """
    allowed = ENDPOINT_FIELDS.get(endpoint)
    if allowed is None:
        raise SemanticScholarFieldError(
            f"Unknown Semantic Scholar endpoint {endpoint!r}; add it to ENDPOINT_FIELDS"
        )
    default = AUTHOR_FIELDS if endpoint.startswith("author.") else FIELDS
    wanted = [f.strip() for f in str(requested or default).split(",") if f.strip()]
    kept = [f for f in wanted if f in allowed]
    dropped = [f for f in wanted if f not in allowed]
    if dropped:
        logger.debug(
            "Dropping %d field(s) unsupported by %s: %s",
            len(dropped),
            endpoint,
            ",".join(dropped),
        )
    return ",".join(kept)


# A 4xx that is not 429 is a CONTRACT violation, not congestion. It must never
# be swallowed by `if resp.status_code != 200: return []` — that idiom is what
# hid the recommendations 400 for the lifetime of the lane (`CLAUDE.md` → "No
# silent failures").
_FIELD_CONTRACT_MARKER = "unrecognized or unsupported fields"


def _response_detail(resp: Any) -> str:
    try:
        return str(resp.json())[:300]
    except Exception:
        return (getattr(resp, "text", "") or "")[:300]


# `POST /paper/batch` answers 400 with this text when it knows NONE of the ids
# sent. Checked against the live API (2026-11-30): two well-formed unknown DOIs
# get it; one unknown plus one known get 200 with a null row.
_NO_KNOWN_PAPER_IDS_MARKER = "no valid paper ids given"


def is_no_known_paper_ids_error(resp: Any) -> bool:
    """True when S2 answered a paper batch with "none of these ids is known".

    The verdict covers every id of the request, like a null row for each: all
    are "not found", in the one call already made. Reading it as "one id may be
    bad" split the batch down to single ids, up to 2k-1 calls for k unknown
    papers (118 defect 38).
    """
    status = getattr(resp, "status_code", None)
    return status == 400 and _NO_KNOWN_PAPER_IDS_MARKER in _response_detail(resp).lower()


def is_field_contract_error(resp: Any) -> bool:
    """True when S2 rejected the REQUEST's field list, not the ids in it.

    S2 names the offending field in a 400 ("Unrecognized or unsupported fields:
    [aliases]"). That is ALMa's bug: every id in the call would have failed the
    same way, so none of them may be recorded as a bad or missing id.
    """
    status = getattr(resp, "status_code", None)
    return status == 400 and _FIELD_CONTRACT_MARKER in _response_detail(resp).lower()


def log_contract_error(endpoint: str, resp: Any, *, context: str = "") -> None:
    """Log a non-retryable 4xx so a broken contract is visible.

    A field-contract error is ALMa asking for something S2 no longer serves, so
    it logs at ERROR; any other 4xx (a bad id, a bad parameter) at WARNING.
    """
    status = getattr(resp, "status_code", None)
    if status is None or not (400 <= int(status) < 500) or int(status) == 429:
        return
    level = logging.ERROR if is_field_contract_error(resp) else logging.WARNING
    logger.log(
        level,
        "Semantic Scholar CONTRACT ERROR HTTP %s on %s%s: %s",
        status,
        endpoint,
        f" ({context})" if context else "",
        _response_detail(resp),
    )


class SemanticScholarBatchError(SourceRequestError):
    """Raised when a strict Semantic Scholar request fails (retryable, never a miss)."""

    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message, source="semantic_scholar", status_code=status_code)


# --- THE S2 lookup id of a paper (ledger 118 row 32) -------------------------
# One owner for "which id do we send S2 for this paper, in which spelling".
# S2 resolves a paper by any of these forms on `/paper/batch` and `/paper/{id}`
# (graph/v1/swagger.json, read 2026-11-06: `CorpusId:<id>`, `DOI:<doi>`,
# `ARXIV:<id>`, `MAG:<id>` e.g. `MAG:112218234`, `PMID:<id>` e.g.
# `PMID:19872477`, `PMCID:<id>` e.g. `PMCID:2323736`, without the PMC prefix).
# The title match (`/paper/search/match`, one request per paper, ~1 RPS) is
# the last resort for a paper with none of them: the batch answers 500 ids
# per request. Namespaces are the ingest record's (`PaperRecord.ids`).
#: ``(namespace, S2 prefix)`` in preference order: the S2 paperId, then the
#: published identifiers (DOI > arXiv > PubMed > PMC > MAG), then the corpus id.
S2_LOOKUP_ORDER: tuple[tuple[str, str], ...] = (
    ("s2", ""),
    ("doi", "DOI:"),
    ("arxiv", "ARXIV:"),
    ("pmid", "PMID:"),
    ("pmcid", "PMCID:"),
    ("mag", "MAG:"),
    ("corpus_id", "CorpusId:"),
)
_S2_LOOKUP_PREFIXES = tuple(prefix for _, prefix in S2_LOOKUP_ORDER if prefix) + ("CorpusID:",)


def s2_lookup_id(namespace: str, value: Any) -> str | None:
    """The S2 lookup id for one identifier (``DOI:10.x/y``, ``PMCID:2323736``), or None.

    Each value is read through its normaliser; a malformed one (a DOI failing
    `validate_doi_shape`, a non-numeric PubMed id) is None, never sent: it
    would only cost a guaranteed 400 or 404.
    """
    from alma.core.utils import (
        canonical_lookup_doi,
        normalize_mag_id,
        normalize_pmcid,
        normalize_pmid,
        validate_doi_shape,
    )

    text = str(value or "").strip()
    if not text:
        return None
    if namespace == "s2":
        return text
    if namespace == "doi":
        doi = canonical_lookup_doi(text) or ""
        return f"DOI:{doi}" if doi and validate_doi_shape(doi) else None
    if namespace == "arxiv":
        return f"ARXIV:{text}"
    if namespace == "pmid":
        pmid = normalize_pmid(text)
        return f"PMID:{pmid}" if pmid else None
    if namespace == "pmcid":
        pmcid = normalize_pmcid(text)
        return f"PMCID:{pmcid[3:]}" if pmcid else None
    if namespace == "mag":
        mag = normalize_mag_id(text)
        return f"MAG:{mag}" if mag else None
    if namespace == "corpus_id":
        return f"CorpusId:{text}" if text.isdigit() else None
    raise ValueError(f"no S2 lookup form for namespace {namespace!r}")


def s2_lookup_ids(ids: Any, *, namespaces: tuple[str, ...] | None = None) -> list[str]:
    """Every S2 lookup id ``ids`` (a namespace → value mapping) yields, best first.

    ``namespaces`` limits the forms (a caller whose ledger keys on the S2 id and
    DOI only). Order is `S2_LOOKUP_ORDER`; duplicates drop.
    """
    out: list[str] = []
    for namespace, _prefix in S2_LOOKUP_ORDER:
        if namespaces is not None and namespace not in namespaces:
            continue
        lookup = s2_lookup_id(namespace, (ids or {}).get(namespace))
        if lookup:
            out.append(lookup)
    return list(dict.fromkeys(out))


def best_s2_lookup_id(ids: Any) -> str | None:
    """The one S2 lookup id to send for a paper (`S2_LOOKUP_ORDER`), or None."""
    found = s2_lookup_ids(ids)
    return found[0] if found else None


def s2_lookup_namespaces(row: Any) -> dict[str, str]:
    """A stored ``papers`` row's identifiers in lookup namespaces (missing columns skipped)."""
    out: dict[str, str] = {}
    keys = set(row.keys()) if hasattr(row, "keys") else set()
    for namespace, column in (
        ("s2", "semantic_scholar_id"),
        ("doi", "doi"),
        ("pmid", "pmid"),
        ("pmcid", "pmcid"),
        ("mag", "mag_id"),
        ("corpus_id", "semantic_scholar_corpus_id"),
    ):
        if column in keys and str(row[column] or "").strip():
            out[namespace] = str(row[column]).strip()
    return out


def strip_s2_lookup_prefix(identifier: str) -> str:
    """The bare value of an S2 lookup id (``DOI:10.x/y`` → ``10.x/y``); a paperId unchanged."""
    text = str(identifier or "").strip()
    for prefix in _S2_LOOKUP_PREFIXES:
        if text.upper().startswith(prefix.upper()):
            return text[len(prefix):]
    return text


# --- Payload + identifier budgeting (task 61 F7) -----------------------------
# `/paper/batch` enforces THREE independent caps on one response (verbatim from
# graph/v1/swagger.json): "Can only process 500 paper ids at a time. Can only
# return up to 10 MB of data at a time. Can only return up to 9999 citations at
# a time."
#
# The id cap and the byte cap are NOT interchangeable, and conflating them is
# how the UI batch slider came to lie: one paper contributes up to two lookup
# ids (S2 id + DOI), so a "500 papers" setting emits 1000 ids and is silently
# re-chunked into two requests. Budget on both, independently.
S2_MAX_PAPER_BATCH_IDS = 500
S2_MAX_AUTHOR_BATCH_IDS = 1000  # spec: "Can only process 1,000 author ids at a time."
S2_MAX_RESPONSE_BYTES = 10 * 1024 * 1024
#: Leave headroom — bytes/row varies with abstract length, and hitting the cap
#: costs a full retry at 1 req/s.
S2_RESPONSE_SAFETY_FRACTION = 0.75

#: Measured 2026-07-27 against the live API with the full `FIELDS` set: 5 ids
#: returned 94,496 bytes = 18,899 B/row, dominated by the 768-d vector. Broken
#: into components so a narrower projection gets a correspondingly larger batch
#: instead of paying the vector's cost when it did not ask for one.
_FIELD_BYTE_COST = {
    "embedding.specter_v2": 15_500,
    "abstract": 1_800,
    "tldr": 400,
    "authors": 700,
    "externalIds": 200,
    "journal": 120,
    # measured 2026-11-07, 40 Library papers (mean, rounded up)
    "publicationVenue": 300,
    "s2FieldsOfStudy": 200,
    "openAccessPdf": 120,
    "publicationTypes": 50,
    "venue": 40,
    "referenceCount": 25,
}
_BASE_ROW_BYTES = 400


def estimated_bytes_per_row(fields: str | None) -> int:
    """Approximate response bytes for one paper row under ``fields``.

    Deliberately an estimate, not a guarantee: abstract length varies widely, so
    the caller pairs this with `S2_RESPONSE_SAFETY_FRACTION` and a split-on-size
    fallback. Returning a constant here (the previous behaviour) is what made
    the 500-id setting land at 9.4 MB — 94% of the hard cap.
    """
    requested = {f.strip() for f in str(fields or FIELDS).split(",") if f.strip()}
    return _BASE_ROW_BYTES + sum(cost for name, cost in _FIELD_BYTE_COST.items() if name in requested)


@dataclass(frozen=True)
class BatchPlan:
    """How a batch of lookup ids will actually be issued.

    Exposed so `services/eta.py` can *read* the transport's plan instead of
    reimplementing chunk math — the two disagreeing is what let the ETA quote a
    request count the runner never used.
    """

    id_count: int
    chunk_size: int
    request_count: int
    bytes_per_row: int
    limited_by: str  # "ids" | "bytes" | "caller"


def plan_paper_batch(
    id_count: int,
    *,
    fields: str | None = None,
    batch_size: int | None = None,
    max_ids: int = S2_MAX_PAPER_BATCH_IDS,
) -> BatchPlan:
    """Declare the chunking for ``id_count`` lookup ids at ``fields``."""
    per_row = estimated_bytes_per_row(fields)
    byte_limited = max(1, int((S2_MAX_RESPONSE_BYTES * S2_RESPONSE_SAFETY_FRACTION) // max(1, per_row)))
    chunk = min(max_ids, byte_limited)
    limited_by = "ids" if chunk == max_ids else "bytes"
    if batch_size is not None:
        requested = max(1, int(batch_size))
        if requested < chunk:
            chunk, limited_by = requested, "caller"
        else:
            chunk = min(chunk, requested)
    count = max(0, int(id_count))
    return BatchPlan(
        id_count=count,
        chunk_size=chunk,
        request_count=(count + chunk - 1) // chunk if count else 0,
        bytes_per_row=per_row,
        limited_by=limited_by,
    )


def _chunked(items: list[str], size: int) -> list[list[str]]:
    return [items[idx:idx + size] for idx in range(0, len(items), size)]


def _is_response_too_large(resp: Any) -> bool:
    """True when the API refused because the response would exceed 10 MB."""
    status = getattr(resp, "status_code", None)
    if status == 413:
        return True
    if status != 400:
        return False
    try:
        detail = str(resp.json()).lower()
    except Exception:
        detail = (getattr(resp, "text", "") or "").lower()
    return "10 mb" in detail or "too large" in detail or "response size" in detail


def specter2_vector_admission(paper: dict) -> tuple[list[float] | None, str | None]:
    """Read the SPECTER2 vector of a Semantic Scholar paper record and check it.

    The one reader of the vector's place in an S2 record. A caller that must
    tell "S2 sent no vector" from "S2 sent a vector we refuse" (the vector
    job's fetch status) uses this; the others use
    :func:`extract_specter2_vector`.

    Parameters
    ----------
    paper : dict
        One S2 paper record, with the vector under ``embedding`` (``vector``
        or ``specter_v2``) or under the flat key ``embedding.specter_v2``.

    Returns
    -------
    tuple of (list of float or None, str or None)
        ``(vector, None)`` for a usable vector; ``(None, None)`` when the
        record has no vector; ``(None, reason)`` when
        `vector_blob.validate_vector` refuses it (wrong dimension, non-finite,
        zero norm).
    """
    # The vector sits under one of three shapes of the record.
    embedding = paper.get("embedding")
    raw: Any = None
    if isinstance(embedding, dict):
        raw = embedding.get("vector") or embedding.get("specter_v2")
    if raw is None:
        raw = paper.get("embedding.specter_v2")
    if isinstance(raw, dict):
        raw = raw.get("vector")
    if not isinstance(raw, list) or not raw:
        return None, None
    # The one admission check: a vector no reader can use is not passed on.
    try:
        validate_vector(raw, model=S2_SPECTER2_MODEL)
    except VectorRefusedError as exc:
        return None, exc.reason
    return [float(value) for value in raw], None


def extract_specter2_vector(paper: dict) -> list[float] | None:
    """Return the usable SPECTER2 vector of a Semantic Scholar paper record.

    Parameters
    ----------
    paper : dict
        One S2 paper record; see :func:`specter2_vector_admission`.

    Returns
    -------
    list of float or None
        The vector, or ``None`` when the record has none or the one it has is
        refused by `vector_blob.validate_vector` (wrong dimension, non-finite,
        zero norm); a refusal is logged with its reason.
    """
    vector, refusal = specter2_vector_admission(paper)
    if refusal is not None:
        logger.warning("S2 vector of %s refused: %s", paper.get("paperId") or "?", refusal)
    return vector


def upsert_specter2_vector(
    conn: sqlite3.Connection,
    paper_id: str,
    vector: list[float],
    *,
    source: str = EMBEDDING_SOURCE_SEMANTIC_SCHOLAR,
    created_at: str | None = None,
) -> bool:
    """Store a SPECTER2 vector using canonical source-priority semantics.

    Remote S2 vectors are the authoritative rows for
    ``S2_SPECTER2_MODEL``. They overwrite local/provider fallbacks for
    the same paper+model, but an existing S2-sourced row is left intact
    to avoid redundant rewrites during repeated sweeps.

    Parameters
    ----------
    conn : sqlite3.Connection
        Connection inside the caller's write unit.
    paper_id : str
        The paper the vector belongs to.
    vector : list of float
        The SPECTER2 vector.
    source : str
        Provenance stored with the row.
    created_at : str or None
        Timestamp stored with the row; now when ``None``.

    Returns
    -------
    bool
        ``True`` when a row was written. ``False`` when an S2 row is already
        stored, or when `vector_blob.validate_vector` refused the vector
        (logged with the reason; no row is written).
    """
    # The one admission check: a refused vector leaves no row, and says why.
    try:
        blob = encode_vector(vector, model=S2_SPECTER2_MODEL)
    except VectorRefusedError as exc:
        logger.warning("SPECTER2 vector for %s not stored: %s", paper_id, exc.reason)
        return False
    cursor = conn.execute(
        """
        INSERT INTO publication_embeddings
            (paper_id, embedding, model, source, created_at)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(paper_id, model) DO UPDATE SET
            embedding  = excluded.embedding,
            source     = excluded.source,
            created_at = excluded.created_at,
            -- An S2 vector is no local encoder's: a replaced local row loses its mark.
            encoder    = NULL
        WHERE publication_embeddings.source != ?
        """,
        (
            paper_id,
            blob,
            S2_SPECTER2_MODEL,
            source,
            created_at or utcnow().isoformat(),
            source,
        ),
    )
    return cursor.rowcount > 0


def fetch_papers_batch(
    paper_ids: list[str],
    *,
    fields: str = FIELDS,
    batch_size: int | None = None,
    raise_on_error: bool = False,
) -> dict[str, dict]:
    """Fetch multiple Semantic Scholar papers by lookup id, keyed by `paperId`.

    Thin adapter over `fetch_vectors_for_identifiers` — the chunking, the
    10 MB split and the terminal/retryable classification all live in that one
    primitive. ``batch_size=None`` lets the transport size the request from the
    field projection's byte cost.
    """
    normalized_ids = [str(item or "").strip() for item in paper_ids if str(item or "").strip()]
    if not normalized_ids:
        return {}

    outcome = fetch_vectors_for_identifiers(
        normalized_ids,
        batch_size=batch_size,
        fields=fields,
    )
    if raise_on_error and outcome.retryable_ids:
        # Retryable failures must reach the caller as retryable, so a sweep
        # leaves those papers eligible instead of stamping a permanent miss.
        # 429 only when S2 said "slow down": the caller's retry clock
        # (`retry_policy.source_error_retry`) depends on it.
        raise SemanticScholarBatchError(
            f"Semantic Scholar paper batch deferred for {len(outcome.retryable_ids)} ids",
            status_code=429 if outcome.rate_limited_ids else None,
        )
    if raise_on_error and outcome.terminal_ids and not outcome.rows_by_requested_id:
        raise SemanticScholarBatchError(
            f"Semantic Scholar paper batch rejected {len(outcome.terminal_ids)} ids",
            status_code=400,
        )
    # Historical shape: keyed by the RETURNED paperId, `_requested_id` stamped.
    return {
        str(row.get("paperId") or "").strip(): row
        for row in outcome.rows_by_requested_id.values()
        if str(row.get("paperId") or "").strip()
    }


def _resilient_batch(
    path: str,
    ids: list[str],
    *,
    fields: str,
    chunk_size: int,
    timeout: float,
    decorate_row: Callable[[dict], dict] | None = None,
) -> IdentifierFetchOutcome:
    """THE resilient S2 batch loop: split, classify, never confuse failure with absence.

    Shared by `/paper/batch` and `/author/batch`, so both get the same rules
    (`CLAUDE.md` → "fix the primitive"; the author copy once swallowed every
    failure and its caller stamped "not found"):

    - 200: a row is a hit; a ``null`` row is "not found" (terminal for that id).
    - Field-contract 400 (S2 names a field it does not serve): the request is
      wrong, not the ids. Every id stays retryable, the fetch stops, ERROR log.
    - 401/403: the key is refused. Every remaining id stays retryable, the fetch
      stops.
    - 429, 5xx, transport errors: retryable.
    - Oversized response: split; the ids are fine.
    - 400 "No valid paper ids given": S2 knows none of the ids; all are "not
      found", no split (`is_no_known_paper_ids_error`).
    - Any other 4xx may be one bad id: split down to single ids; a single id that
      still fails is terminal.

    Rows are keyed by the id the CALLER passed; ``decorate_row`` may enrich each
    row (the paper path attaches the SPECTER2 vector).
    """
    deduped = list(dict.fromkeys(str(item or "").strip() for item in ids if str(item or "").strip()))
    if not deduped:
        return IdentifierFetchOutcome({}, frozenset(), frozenset(), 0)

    client = get_source_http_client("semantic_scholar")
    rows: dict[str, dict] = {}
    terminal: set[str] = set()
    not_found: set[str] = set()
    retryable: set[str] = set()
    rate_limited: set[str] = set()
    requests_made = 0
    stopped = False  # auth refused or field contract broken: nothing else can succeed
    stop_reason: str | None = None

    def _run(chunk: list[str]) -> None:
        nonlocal requests_made, stopped, stop_reason
        if stopped:
            retryable.update(chunk)
            return
        try:
            resp = client.post(path, params={"fields": fields}, json={"ids": chunk}, timeout=timeout)
            requests_made += 1
        except Exception as exc:  # transport error — always retryable
            logger.debug("S2 batch %s transport error for %d ids: %s", path, len(chunk), exc)
            retryable.update(chunk)
            return

        if resp.status_code == 200:
            try:
                payload = resp.json()
            except Exception:
                payload = None
            # S2 answers a batch with a JSON list in request order, one entry per
            # id: an object, or null when it has no such paper/author. Only that
            # explicit null is "not found". A short list, a non-list body or a
            # non-object entry is a broken answer, so those ids stay retryable
            # (a short answer once became a permanent author no-match).
            if not isinstance(payload, list):
                logger.error(
                    "Semantic Scholar %s answered 200 without a list for %d ids; left retryable",
                    path,
                    len(chunk),
                )
                retryable.update(chunk)
                return
            if len(payload) != len(chunk):
                logger.error(
                    "Semantic Scholar %s answered %d entries for %d ids; unanswered ids left retryable",
                    path,
                    len(payload),
                    len(chunk),
                )
            for idx, requested_id in enumerate(chunk):
                entry = payload[idx] if idx < len(payload) else ...
                if entry is None:
                    not_found.add(requested_id)
                    terminal.add(requested_id)
                elif isinstance(entry, dict):
                    enriched = dict(entry)
                    enriched["_requested_id"] = requested_id
                    rows[requested_id] = decorate_row(enriched) if decorate_row else enriched
                else:  # missing position or an unexpected entry type
                    retryable.add(requested_id)
            return

        status = int(resp.status_code)
        if is_field_contract_error(resp):
            stopped = True
            stop_reason = "field_contract"
            retryable.update(chunk)
            log_contract_error(path, resp, context=f"{len(chunk)} ids; all left retryable")
            return
        if status in (401, 403):
            stopped = True
            stop_reason = "access_refused"
            retryable.update(chunk)
            logger.warning(
                "Semantic Scholar batch access failed (HTTP %d) on %s; check API key/access. "
                "Remaining lookups deferred; eligibility preserved.",
                status,
                path,
            )
            return

        # Oversized response: the ids are fine, split regardless of size.
        if _is_response_too_large(resp) and len(chunk) > 1:
            midpoint = max(1, len(chunk) // 2)
            _run(chunk[:midpoint])
            _run(chunk[midpoint:])
            return

        if status == 429 or status >= 500:
            retryable.update(chunk)
            if status == 429:
                rate_limited.update(chunk)
            return

        # S2 knows none of these ids: the answer a null row gives, for all of them.
        if is_no_known_paper_ids_error(resp):
            not_found.update(chunk)
            terminal.update(chunk)
            return

        # Remaining client errors may be identifier-specific. Isolate the id.
        if len(chunk) > 1:
            midpoint = max(1, len(chunk) // 2)
            _run(chunk[:midpoint])
            _run(chunk[midpoint:])
            return
        log_contract_error(path, resp, context=f"id={chunk[0]!r}")
        terminal.update(chunk)

    for chunk in _chunked(deduped, max(1, int(chunk_size))):
        _run(chunk)

    return IdentifierFetchOutcome(
        rows_by_requested_id=rows,
        terminal_ids=frozenset(terminal),
        retryable_ids=frozenset(retryable),
        request_count=requests_made,
        not_found_ids=frozenset(not_found),
        rate_limited_ids=frozenset(rate_limited & retryable),
        stopped=stop_reason,
    )


def fetch_authors_batch(
    author_ids: list[str],
    *,
    fields: str = AUTHOR_FIELDS,
    batch_size: int | None = None,
) -> IdentifierFetchOutcome:
    """Fetch Semantic Scholar authors by authorId through the resilient batch loop.

    ``batch_size=None`` uses the endpoint's documented 1,000-id maximum (author
    rows carry no vector, so the 10 MB cap does not bind). The outcome separates
    hits, "not found" and retryable failures; a caller must never read a missing
    row as "not found" unless the id is in ``not_found_ids``.
    """
    chunk_size = max(1, min(int(batch_size or S2_MAX_AUTHOR_BATCH_IDS), S2_MAX_AUTHOR_BATCH_IDS))
    return _resilient_batch(
        "/author/batch",
        author_ids,
        fields=project_fields("author.batch", fields),
        chunk_size=chunk_size,
        timeout=20,
    )


def _attach_specter2_vector(row: dict) -> dict:
    vector = extract_specter2_vector(row)
    if vector:
        row["specter2_embedding"] = vector
        row["specter2_model"] = S2_SPECTER2_MODEL
    return row


def fetch_vectors_for_identifiers(
    identifiers: list[str],
    *,
    batch_size: int = 400,
    fields: str | None = None,
) -> IdentifierFetchOutcome:
    """Batch-fetch papers by lookup identifier through the resilient batch loop.

    THE single batched-paper primitive (task 62 §4.2): `services/s2_vectors` and
    the Discovery scoring seam both call this. ``identifiers`` accept any S2
    lookup form: a bare `paperId`, `DOI:10.x/y`, `CorpusId:n`, `ARXIV:id`,
    `PMID:`, `PMCID:`. Every row carries `_requested_id`, and the SPECTER2
    vector as `specter2_embedding` / `specter2_model` when S2 has one. The
    chunk size comes from `plan_paper_batch` (ids AND the 10 MB response cap).
    """
    projected = project_fields("paper.batch", fields)
    count = len({str(item or "").strip() for item in identifiers if str(item or "").strip()})
    plan = plan_paper_batch(max(1, count), fields=projected, batch_size=batch_size)
    return _resilient_batch(
        "/paper/batch",
        identifiers,
        fields=projected,
        chunk_size=plan.chunk_size,
        timeout=30,
        decorate_row=_attach_specter2_vector,
    )

def fetch_open_access_pdf(paper_id: str) -> dict | None:
    """S2's ``openAccessPdf`` (``{url, status, license}``) for ONE paper, or None.

    ``paper_id`` is an S2 lookup id (``DOI:…``, ``ARXIV:…``, ``CorpusId:…`` or
    a paperId). S2's link is often empty or a landing page, so callers treat
    it as one low-priority candidate. A 404 is "unknown paper"; any other
    failure raises for the caller to record.
    """
    fields = project_fields("paper.single", "openAccessPdf,isOpenAccess")
    resp = get_source_http_client("semantic_scholar").get(
        f"/paper/{paper_id}", params={"fields": fields}, timeout=20
    )
    if resp.status_code == 404:
        return None
    if resp.status_code != 200:
        log_contract_error("paper.single", resp, context=paper_id)
        resp.raise_for_status()
    pdf = (resp.json() or {}).get("openAccessPdf") or {}
    return pdf if str(pdf.get("url") or "").strip() else None


def match_paper_by_title(title: str, *, fields: str | None = None) -> dict | None:
    """Closest title match via `GET /paper/search/match`, or ``None`` on a miss.

    Returns the **raw** S2 row — `externalIds` and `authors[].authorId` intact —
    because `application/author_identity` matches on author ids that ALMa's
    normalized candidate shape flattens away. Callers normalize; the transport
    must not (task 62 §4.2).

    Contract notes, all verified live 2026-07-27:

    * the response envelope is ``{"data": [row]}``, not a bare object;
    * ``matchScore`` is returned automatically, is **unbounded** (131.8 on an
      exact title, not a 0–1 probability) and CANNOT be requested in `fields`
      (doing so is a 400). Callers keep their own Jaccard/year validation;
    * a miss is **HTTP 404** with ``{"error": "Title match not found"}``, which
      is a normal outcome here and deliberately not logged as a contract error.

    ``None`` means S2 answered and has no such paper: the documented 404, or a
    valid answer with no row. Every other outcome raises
    `SemanticScholarBatchError` (a `SourceRequestError`; ``status_code`` 429 when
    rate-limited, the HTTP status on other errors, ``None`` for a transport
    error or a malformed answer), so a caller cannot mistake an outage for "no
    such paper" and stamp a permanent `terminal_no_match` (ledger 106 step 2c).
    Network-off and quota refusals propagate unchanged.
    """
    query = (title or "").strip()
    if not query:
        return None
    projected = project_fields("paper.search.match", fields)
    try:
        resp = get_source_http_client("semantic_scholar").get(
            "/paper/search/match",
            params={"query": query, "fields": projected},
            timeout=15,
        )
    except ExternalAccessError:
        raise  # network off / quota: stop the operation, not a per-paper outcome
    except Exception as exc:
        raise SemanticScholarBatchError(
            f"Semantic Scholar /paper/search/match failed for {query[:60]!r}: {exc}"
        ) from exc

    if resp.status_code == 429:
        raise SemanticScholarBatchError(
            f"Semantic Scholar /paper/search/match rate-limited for {query[:60]!r}",
            status_code=429,
        )
    if resp.status_code == 404:
        return None  # documented miss, not an error
    if resp.status_code != 200:
        log_contract_error("/paper/search/match", resp, context=f"query={query[:60]!r}")
        raise SemanticScholarBatchError(
            f"Semantic Scholar /paper/search/match HTTP {resp.status_code} for {query[:60]!r}",
            status_code=resp.status_code,
        )
    try:
        payload = resp.json()
    except ValueError as exc:
        raise SemanticScholarBatchError(
            f"Semantic Scholar /paper/search/match sent malformed JSON for {query[:60]!r}"
        ) from exc
    rows = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(rows, list):
        raise SemanticScholarBatchError(
            f"Semantic Scholar /paper/search/match answer has no data list for {query[:60]!r}"
        )
    row = rows[0] if rows else None
    return row if isinstance(row, dict) else None


def _match_view(paper: dict) -> dict[str, str]:
    """Flatten a raw S2 row to the text fields `query_match_score` reads."""
    authors = ", ".join(
        (a.get("name") or "").strip()
        for a in (paper.get("authors") or [])
        if isinstance(a, dict) and (a.get("name") or "").strip()
    )
    return {
        "title": str(paper.get("title") or ""),
        "authors": authors,
        "abstract": str(paper.get("abstract") or ""),
    }


def s2_to_candidate(paper: dict, score: float = 0.5) -> dict | None:
    """Convert a Semantic Scholar paper dict to the ALMa candidate format.

    Returns ``None`` when the paper lacks a title (skip silently).
    """
    title = (paper.get("title") or "").strip()
    if not title:
        return None

    authors_list = paper.get("authors") or []
    authors = ", ".join(
        (a.get("name") or "").strip()
        for a in authors_list
        if (a.get("name") or "").strip()
    )

    ext_ids: dict = paper.get("externalIds") or {}
    doi_raw = ext_ids.get("DOI") or ""
    doi = normalize_doi(doi_raw) or doi_raw

    url = (paper.get("url") or "").strip()
    if not url and doi:
        url = f"https://doi.org/{doi}"

    journal_obj = paper.get("journal")
    journal = ""
    if isinstance(journal_obj, dict):
        journal = (journal_obj.get("name") or "").strip()

    # S2 `tldr` is a 1-2 sentence AI summary (dense coverage in CS +
    # biomed, sparse elsewhere). Returned as `{model, text}`; we only
    # persist the text.
    tldr_obj = paper.get("tldr")
    tldr_text = ""
    if isinstance(tldr_obj, dict):
        tldr_text = (tldr_obj.get("text") or "").strip()

    influential = paper.get("influentialCitationCount")
    try:
        influential_count = int(influential) if influential is not None else 0
    except (TypeError, ValueError):
        influential_count = 0

    return {
        "semantic_scholar_id": (paper.get("paperId") or "").strip(),
        "semantic_scholar_corpus_id": str(paper.get("corpusId") or "").strip(),
        "specter2_embedding": extract_specter2_vector(paper),
        "specter2_model": S2_SPECTER2_MODEL,
        "title": title,
        "authors": authors,
        "year": paper.get("year"),
        "publication_date": (paper.get("publicationDate") or "").strip() or None,
        "journal": journal,
        "doi": doi,
        "url": url,
        "cited_by_count": paper.get("citationCount") or 0,
        "influential_citation_count": influential_count,
        "tldr": tldr_text,
        "abstract": (paper.get("abstract") or "").strip(),
        "score": round(float(score), 4),
    }


# ------------------------------------------------------------------
# Public retrieval functions
# ------------------------------------------------------------------


def search_papers(
    query: str,
    limit: int = 20,
    *,
    raise_on_rate_limit: bool = False,
    max_retries: int | None = None,
) -> list[dict]:
    """Search Semantic Scholar by free-text query.

    Args:
        query: Search string (typically topic keywords).
        limit: Maximum number of results.
        raise_on_rate_limit: Obsolete; kept so existing callers still bind.
            Every failed request raises now (ledger 106 item 3c), a 429 as
            ``SemanticScholarBatchError(status_code=429)``.
        max_retries: Per-call override of the shared client's retry
            budget. Interactive surfaces racing a lane deadline (Find &
            Add) pass a small value so congestion fails fast instead of
            sitting in the background-job backoff chain.

    Returns:
        List of candidate dicts ready for ``_merge_candidate``. ``[]`` only
        when the query was empty or S2 answered with no match.

    Raises:
        SemanticScholarBatchError: (a `SourceRequestError`) the request failed:
            transport error, timeout, a non-200 status (``status_code`` 429
            when rate-limited) or a malformed body. Never read as "no results".
        ExternalAccessError: network off / quota spent, unchanged.
    """
    del raise_on_rate_limit  # every failure raises; see the docstring
    if not (query or "").strip():
        return []

    body = _search_request(
        "/paper/search",
        params={
            "query": query.strip(),
            # Spec: `limit` must be <= 100, and the endpoint returns at most
            # 1,000 relevance-ranked results in total across pagination.
            "limit": min(limit, 100),
            "fields": project_fields("paper.search"),
        },
        query=query,
        timeout=15,
        max_retries=max_retries,
    )
    results: list[dict] = []
    total = max(len(body), 1)
    for i, p in enumerate(body):
        score = rank_score(i, total)
        candidate = s2_to_candidate(p, score=score)
        if candidate:
            results.append(candidate)
    return results


def _search_request(endpoint: str, *, params: dict[str, Any], query: str, **kwargs: Any) -> list[dict]:
    """One S2 search GET; returns the answer's ``data`` rows, or raises.

    Shared by `search_papers` and `search_papers_bulk`. A transport error, a
    timeout, a non-200 status (logged as a contract error) or a body without a
    ``data`` list raises `SemanticScholarBatchError` (``status_code`` 429 when
    rate-limited). A valid answer with no rows is ``[]``. Network-off and
    quota refusals propagate unchanged.
    """
    try:
        body = request_json(
            get_source_http_client("semantic_scholar"),
            endpoint,
            source="semantic_scholar",
            what=f"Semantic Scholar {endpoint} for {query[:60]!r}",
            params=params,
            miss_statuses=(),
            on_error_response=lambda resp: log_contract_error(endpoint, resp, context=f"query={query[:60]!r}"),
            **kwargs,
        )
    except SemanticScholarBatchError:
        raise
    except SourceRequestError as exc:
        # Re-typed so S2 callers keep catching the one S2 error class.
        raise SemanticScholarBatchError(str(exc), status_code=exc.status_code) from exc
    rows = body.get("data") if isinstance(body, dict) else None
    if not isinstance(rows, list):
        raise SemanticScholarBatchError(f"Semantic Scholar {endpoint} answer has no data list for {query[:60]!r}")
    return [row for row in rows if isinstance(row, dict)]


def search_papers_bulk(
    query: str,
    *,
    limit: int = 20,
    from_year: int | None = None,
    fields_of_study: list[str] | None = None,
    publication_types: list[str] | None = None,
    open_access_pdf: bool = False,
) -> list[dict]:
    """Search Semantic Scholar using the bulk search endpoint.

    This path is intended for monitor refreshes and other non-interactive
    workflows where we want fewer singleton search calls and broader result
    slices than the interactive search API.

    Optional server-side filters (T12, 2026-04-25) — pass-throughs to S2's
    `/paper/search/bulk` endpoint so the external source returns a tighter
    slice and the downstream scoring loop doesn't waste work on obviously
    off-topic candidates:

    * ``fields_of_study`` — list of S2 top-level field names
      (e.g. ``["Computer Science", "Mathematics"]``).  Joined with commas.
    * ``publication_types`` — list of S2 publication types
      (e.g. ``["JournalArticle", "Review"]``).  Joined with commas.
    * ``open_access_pdf`` — when True, restrict to papers with an
      accessible open-access PDF.  Flag-only parameter (no value).

    All three are no-ops when left at their default (None / False), so
    existing callers see no change.

    A failed search request raises `SemanticScholarBatchError` (see
    `_search_request`); ``[]`` means S2 answered with no match. Network-off
    and quota refusals propagate unchanged.
    """
    if not (query or "").strip():
        return []

    params: dict[str, Any] = {
        "query": query.strip(),
        # NOTE: `/paper/search/bulk` has NO `limit` and NO `offset` parameter —
        # verified live 2026-07-27 (`?limit=5` still returned 1,000 rows). It
        # always returns up to 1,000 plus a continuation `token`. Sending
        # `limit` was a no-op that made the call site believe it controlled the
        # slice size. Do not reintroduce it.
        #
        # It also has no relevance ordering: `sort` accepts only paperId,
        # publicationDate and citationCount, and DEFAULTS to `paperId:asc` —
        # a sha hash. That default made this lane return the 1,000
        # lowest-paperId matches out of millions, deterministically, so a
        # keyword monitor surfaced the same papers forever.
        #
        # `publicationDate:desc` makes the pool mean "newest matching work",
        # which is what a Feed/monitor lane is for (task 62 §4.3). Relevance is
        # then reconstructed locally by `query_match_score`. Deliberate
        # trade-off: the spec says records with an undefined sort value sort
        # LAST, so date-less papers fall outside the 1,000-row window. That is
        # accepted for THIS lane only — general Discovery uses `/paper/search`.
        "sort": "publicationDate:desc",
        # Bulk rejects tldr / embedding.specter_v2 (400). Request the supported
        # subset; the `/paper/batch` pass below fills the rest.
        "fields": project_fields("paper.search.bulk"),
    }
    # Push the year filter SERVER-side. This used to be applied in Python after
    # downloading all 1,000 rows, so an old-corpus query could spend its entire
    # pool on papers that were then discarded locally.
    if from_year is not None:
        try:
            params["year"] = f"{int(from_year)}-"
        except (TypeError, ValueError):
            pass
    # Only emit filter params when non-empty so the URL stays short in
    # the common "no filter" case.  S2 rejects requests that send
    # `fieldsOfStudy=` (empty) outright.
    fos = [str(f).strip() for f in (fields_of_study or []) if str(f).strip()]
    if fos:
        params["fieldsOfStudy"] = ",".join(fos)
    pts = [str(p).strip() for p in (publication_types or []) if str(p).strip()]
    if pts:
        params["publicationTypes"] = ",".join(pts)
    if open_access_pdf:
        params["openAccessPdf"] = ""

    papers = _search_request("/paper/search/bulk", params=params, query=query, timeout=20)
    if not papers:
        return []

    # The pool arrives in publication-date order, which is NOT relevance.
    # Reconstruct relevance locally from the text bulk already returned
    # (title/abstract/authors are in BULK_FIELDS, so this is free) and keep
    # the best matches — instead of taking the head of a date-sorted list.
    query_norm, tokens = query_tokens(query)
    ranked = sorted(
        papers,
        key=lambda row: query_match_score(query_norm, tokens, _match_view(row)),
        reverse=True,
    )

    # Hydrate ONLY the slice we intend to return, in one `/paper/batch`.
    # That call is what carries `tldr` and the SPECTER2 vector, which bulk
    # cannot return at all — and hydrating at retrieval is what keeps the
    # scorer from seeing a vector-less candidate (task 61 F2). Hydration is
    # enrichment: an id the batch could not serve keeps its bulk row (the
    # search itself answered), and the hydration sweep fills it later.
    keep = max(1, int(limit))
    shortlist = ranked[: min(len(ranked), max(keep, keep * 2))]
    hydrated_by_id = fetch_papers_batch(
        [str(row.get("paperId") or "").strip() for row in shortlist],
        fields=FIELDS,
    )

    out: list[dict] = []
    total = max(len(shortlist), 1)
    for i, paper in enumerate(shortlist):
        paper_id = str(paper.get("paperId") or "").strip()
        if paper_id and paper_id in hydrated_by_id:
            paper = hydrated_by_id[paper_id]
        # Server-side `year` already applied; this is a belt-and-braces
        # guard for rows whose year disagrees with publicationDate.
        if from_year is not None:
            year = paper.get("year")
            try:
                if year is not None and int(year) < int(from_year):
                    continue
            except (TypeError, ValueError):
                pass
        candidate = s2_to_candidate(paper, score=rank_score(i, total))
        if candidate:
            out.append(candidate)
    return out[:keep]


def fetch_related_papers(doi: str, limit: int = 20) -> list[dict]:
    """Fetch papers that cite or are referenced by a paper identified by DOI.

    First resolves the DOI to a Semantic Scholar paper ID, then fetches
    both references and citations, merging them into one list.

    Args:
        doi: Bare DOI string (e.g. ``10.1234/example``).
        limit: Maximum total results (split between references and citations).

    Returns:
        List of candidate dicts.
    """
    doi = (doi or "").strip()
    if not doi:
        return []

    # `/paper/{paper_id}` and its sub-resources accept `DOI:<doi>` directly
    # (spec: "The following types of IDs are supported: <sha>, CorpusId:<id>,
    # DOI:<doi>, ARXIV:<id>, ..."), so the separate resolve call this function
    # used to make was pure waste — one of S2's 1 req/s slots per seed, fanned
    # out across every seed DOI in the graph lane.
    seed_ref = s2_lookup_id("doi", doi)
    if not seed_ref:
        return []
    half_limit = max(limit // 2, 5)
    relation_items: list[tuple[str, float]] = []
    client = get_source_http_client("semantic_scholar")

    # Fetch reference/citation paper IDs first, then hydrate with one batch call.
    for relation_name, path, key in (
        ("references", f"/paper/{seed_ref}/references", "citedPaper"),
        ("citations", f"/paper/{seed_ref}/citations", "citingPaper"),
    ):
        try:
            resp = client.get(
                path,
                # Spec cap on citations/references is 1,000, not 100.
                params={"fields": "paperId", "limit": min(half_limit, 1000)},
                timeout=15,
            )
            if resp.status_code != 200:
                continue
            rows = (resp.json() or {}).get("data") or []
            total = max(len(rows), 1)
            for idx, entry in enumerate(rows):
                paper = entry.get(key) or {}
                candidate_id = str((paper or {}).get("paperId") or "").strip()
                if not candidate_id:
                    continue
                score = rank_score(idx, total)
                relation_items.append((candidate_id, score))
        except Exception as exc:
            logger.debug("Semantic Scholar %s fetch failed: %s", relation_name, exc)

    if not relation_items:
        return []

    hydrated = fetch_papers_batch([paper_id for paper_id, _ in relation_items], fields=FIELDS)
    results: list[dict] = []
    seen: set[str] = set()
    for candidate_id, score in relation_items:
        paper = hydrated.get(candidate_id)
        if not paper or candidate_id in seen:
            continue
        seen.add(candidate_id)
        candidate = s2_to_candidate(paper, score=score)
        if candidate:
            results.append(candidate)
    return results[: max(1, limit)]


#: Pools accepted by `GET /recommendations/v1/papers/forpaper/{id}`, named for
#: what they actually hold. Measured on the owner's Library (ledger 104 item 8,
#: 2026-11-07, 10 CS-field + 10 non-CS seeds, `tasks/104/evidence/`):
#: - `all-cs`: all years, but Computer Science papers ONLY (99-100% CS-tagged,
#:   median year 2021). Still earns its calls for a computational-neuroscience
#:   Library: it re-found 18 (CS seeds) and 14 (non-CS seeds) Library papers per
#:   10 seeds, 74-79% of results new to the corpus.
#: - `recent`: all fields, newest work only (median year 2026, 92% new; it can
#:   answer an empty list for an older seed). The API default.
#: Every caller names its pool: there is no default, so a lane can never again
#: claim "all-time" while asking for CS-only work, or silently get `recent`.
#: The POST endpoint has no `from` parameter (recommendations/v1/swagger.json).
RECOMMENDATION_POOL_CS_ALL_YEARS = "all-cs"
RECOMMENDATION_POOL_RECENT = "recent"
RECOMMENDATION_POOLS = (RECOMMENDATION_POOL_CS_ALL_YEARS, RECOMMENDATION_POOL_RECENT)

# Semantic Scholar's hard limit on each seed list of a recommendations request.
# Measured 2026-10-30: 100 passes and 101 answers 400 "Maximum 100 papers in input
# lists". The swagger states no limit. The two lists are counted separately.
RECOMMEND_MAX_SEEDS = 100

_FORPAPER_URL = "https://api.semanticscholar.org/recommendations/v1/papers/forpaper/{}"


def fetch_recommended_papers(
    seed_id: str,
    *,
    pool: str,
    fields: str = FIELDS,
    limit: int = 20,
) -> list[dict]:
    """Raw rows from `GET /recommendations/v1/papers/forpaper/{seed}`: THE one caller.

    ``seed_id`` may be a bare paperId, `DOI:{doi}`, a bare DOI, `CorpusID:{id}` or
    any other S2 identifier form. ``pool`` is required (see the pool constants).
    Fields go through the endpoint registry. Outcomes:
    - 200: the rows (possibly empty: the pool has nothing for this seed);
    - 400/404: S2 cannot use this seed; logged as a contract error, returns [];
    - anything else (429, 5xx, transport): raises, so the caller can count it and
      keep its rotation window instead of treating an outage as "no neighbours".
    """
    if pool not in RECOMMENDATION_POOLS:
        raise SemanticScholarFieldError(f"Unknown recommendations pool {pool!r}")
    seed = (seed_id or "").strip()
    if not seed:
        return []
    resp = get_source_http_client("semantic_scholar").get(
        _FORPAPER_URL.format(seed),
        params={
            "fields": project_fields("recommendations.forpaper", fields),
            "limit": max(1, min(int(limit or 20), 100)),
            "from": pool,
        },
        timeout=15,
    )
    if resp.status_code in (400, 404):
        log_contract_error("/recommendations/v1/papers/forpaper", resp, context=f"seed={seed} pool={pool}")
        return []
    if resp.status_code != 200:
        raise RuntimeError(f"S2 recommendations HTTP {resp.status_code} for {seed} (pool {pool})")
    return (resp.json() or {}).get("recommendedPapers") or []


def recommend_for_paper(
    seed_id: str,
    *,
    pool: str,
    limit: int = 20,
    fields: str = FIELDS,
) -> list[dict]:
    """Related papers for one seed as ALMa candidate dicts (same shape as `search_papers`).

    A thin adapter over `fetch_recommended_papers`; the caller names the pool.
    A failed call is logged and answers no candidates.
    """
    try:
        papers = fetch_recommended_papers(seed_id, pool=pool, fields=fields, limit=limit)
    except SemanticScholarFieldError:
        raise
    except Exception as exc:
        logger.warning("Semantic Scholar recommend-for-paper failed: %s", exc)
        return []

    results: list[dict] = []
    total = max(len(papers), 1)
    for idx, paper in enumerate(papers):
        score = rank_score(idx, total)
        candidate = s2_to_candidate(paper, score=score)
        if candidate:
            results.append(candidate)
    return results


def recommend_from_seeds(
    positive_ids: list[str],
    negative_ids: list[str],
    *,
    limit: int = 50,
    fields: str = FIELDS,
) -> list[dict]:
    """Call S2 `POST /recommendations/v1/papers` with positive + negative seeds.

    Each seed id may be a bare S2 `paperId`, a `DOI:{doi}` string, a
    `CorpusID:{id}` string, or any other identifier form the S2
    recommendations API accepts (ArXiv:, PMID:, PMCID:, etc.). Each list
    is capped at ``RECOMMEND_MAX_SEEDS``.

    The recommendations endpoint lives at a different host path than
    the rest of the graph API (`/recommendations/v1/papers` rather than
    `/graph/v1/...`), so we use the full URL to bypass the shared
    client's base-URL join.

    Returns a list of candidate dicts ready for the discovery engine's
    merge pipeline.
    """

    pos = [str(item).strip() for item in (positive_ids or []) if str(item).strip()]
    neg = [str(item).strip() for item in (negative_ids or []) if str(item).strip()]
    if not pos:
        return []

    body = {
        "positivePaperIds": list(dict.fromkeys(pos))[:RECOMMEND_MAX_SEEDS],
        "negativePaperIds": list(dict.fromkeys(neg))[:RECOMMEND_MAX_SEEDS],
    }
    client = get_source_http_client("semantic_scholar")
    try:
        resp = client.post(
            "https://api.semanticscholar.org/recommendations/v1/papers",
            params={
                # This endpoint REJECTS `tldr` and `embedding.specter_v2` with a
                # hard 400 — unlike the GET /forpaper sibling, which accepts
                # both. Sending the global FIELDS here made every call 400, and
                # `if resp.status_code != 200: return []` hid it: this lane has
                # returned zero results for its entire life (0 rows in 233).
                "fields": project_fields("recommendations.papers", fields),
                "limit": max(1, min(int(limit or 50), 500)),
            },
            json=body,
            timeout=30,
        )
        if resp.status_code != 200:
            log_contract_error(
                "/recommendations/v1/papers", resp, context=f"pos={len(pos)} neg={len(neg)}"
            )
            logger.debug(
                "Semantic Scholar recommend-from-seeds HTTP %d (pos=%d neg=%d)",
                resp.status_code,
                len(pos),
                len(neg),
            )
            return []
        papers = (resp.json() or {}).get("recommendedPapers") or []
    except Exception as exc:
        logger.warning("Semantic Scholar recommend-from-seeds failed: %s", exc)
        return []

    results: list[dict] = []
    total = max(len(papers), 1)
    for idx, paper in enumerate(papers):
        # Rank-based descending score (same convention as search_papers);
        # downstream ranker re-ranks on the family prior anyway.
        score = rank_score(idx, total)
        candidate = s2_to_candidate(paper, score=score)
        if candidate:
            results.append(candidate)
    return results
