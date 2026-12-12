"""One ingest procedure for papers: the record and the source adapters (ledger 106).

Every path that brings a paper into ALMa (Feed, Discovery, imports, Library
add, Inbox capture, author works, references) will go through ONE procedure in
three phases, so a paper is complete for its tier at insert and upkeep is
limited to the late fields sources really publish later:

1. ``resolve``: network only, batched, no DB transaction open (golden rule 1).
   Turns identifiers into :class:`PaperRecord` values through the identity
   bridges (DOI → OpenAlex → S2, S2 → DOI → OpenAlex once), each step ending in
   found / not found / retryable.
2. ``persist``: DB only, inside the caller's write unit (``core/db_write.py``),
   one dedup ladder (``library.find_existing_paper_ids``), one column map,
   field precedence, provenance and per-field outcomes.
3. ``after_commit``: schedules only true residue as a child operation
   (``parent_job_id``, ``trigger_source="ingest:<path>"``), logged in Activity.

This module holds what every phase shares: the record and its per-field
*presence*. A source answer distinguishes four states, and ALMa used to
collapse them, which is why so much "maintenance" re-asked for data the first
answer had already settled (``reviews/ingestion_health_2026-11-06``):

- ``NOT_REQUESTED``: the projection did not ask; says nothing.
- ``ABSENT``: asked and answered "none" (a real, final answer for now).
- ``PRESENT``: asked and answered with a value.
- ``INCOMPLETE``: asked, but the answer is partial (e.g. no references while
  the source advertises some): retry, never treat as final.

The adapters read RAW provider payloads, reusing the existing parsers for
values (abstract decoding, DOI and OpenAlex id normalisation, the SPECTER2
vector extractor), and add only the presence and provenance layer. The
``resolve`` / ``persist`` / ``after_commit`` phases land with ledger 106 steps
2-5 and 7, after the 0.25.2 rebase for the parts that touch the light branch.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, TypeVar

from alma.core.records import (  # noqa: F401  (re-exported: the record vocabulary lives in core)
    Field,
    Presence,
    Provenance,
    _blank,
    _field,
    _top_level,
)
from alma.core.time import PartialDate, partial_date_from_text
from alma.core.utils import (
    normalize_doi,
    normalize_mag_id,
    normalize_openalex_id,
    normalize_pmcid,
    normalize_pmid,
)
from alma.core.vector_blob import VectorRefusedError, validate_vector

T = TypeVar("T")
logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Authorship:
    """One contributor in source order. ``ids`` are namespaced (openalex, orcid, s2)."""

    name: str
    position: int  # 0-based, in the source's order
    role: str  # "first", "middle", "last" (as the source states, else by position)
    ids: dict[str, str] = field(default_factory=dict)
    institutions: tuple[str, ...] = ()


@dataclass(frozen=True)
class Vector:
    """A validated SPECTER2 vector: right size, finite, non-zero."""

    values: tuple[float, ...]
    model: str


@dataclass(frozen=True)
class OpenAccess:
    """A source's open-access statement: stated flag, status and link.

    ``status`` uses OpenAlex's words (gold, green, hybrid, bronze, diamond,
    closed; "" when not given); ``url`` is the best open copy ("" when none).
    """

    is_oa: bool
    status: str = ""
    url: str = ""


@dataclass
class PaperRecord:
    """What one source said about one paper, field by field.

    ``ids`` keeps every identifier exactly as delivered (normalised spelling
    only; a DOI version stem is a separate hypothesis, never a replacement).
    Citation counts are a provider observation with a time, not a max.
    ``raw`` is the provider row as delivered: the writers that predate
    ``persist`` (step 5) still read fields the record does not carry yet
    (``OPENALEX_NOT_CARRIED_YET``) from it, so nobody fetches the paper twice.
    It is not part of the record's equality.
    """

    source: str
    raw: dict[str, Any] | None = field(default=None, repr=False, compare=False)
    ids: dict[str, str] = field(default_factory=dict)
    title: Field[str] = field(default_factory=Field)
    published: Field[PartialDate] = field(default_factory=Field)
    abstract: Field[str] = field(default_factory=Field)
    authorships: Field[tuple[Authorship, ...]] = field(default_factory=Field)
    venue: Field[str] = field(default_factory=Field)
    work_type: Field[str] = field(default_factory=Field)
    language: Field[str] = field(default_factory=Field)
    topics: Field[tuple[str, ...]] = field(default_factory=Field)
    references: Field[tuple[str, ...]] = field(default_factory=Field)
    reference_count: Field[int] = field(default_factory=Field)
    citations: Field[int] = field(default_factory=Field)
    influential_citations: Field[int] = field(default_factory=Field)
    open_access: Field[OpenAccess] = field(default_factory=Field)
    retracted: Field[bool] = field(default_factory=Field)
    tldr: Field[str] = field(default_factory=Field)
    url: Field[str] = field(default_factory=Field)
    vector: Field[Vector] = field(default_factory=Field)


# ── shared helpers ────────────────────────────────────────────────────────────
def _role(position: int, total: int, stated: str | None = None) -> str:
    if stated in ("first", "middle", "last"):
        return stated
    if position == 0:
        return "first"
    return "last" if position == total - 1 else "middle"


def validated_vector(raw: Iterable[float] | None, *, model: str) -> Vector | None:
    """A :class:`Vector`, or ``None`` when the values are not a usable vector of ``model``.

    The check is `vector_blob.validate_vector`, the one admission check (the
    model's dimension from ``MODEL_DIMS``, finite, non-zero norm); a refusal is
    logged with its reason.
    """
    if raw is None:
        return None
    # Materialise once: ``raw`` may be a one-shot iterable.
    try:
        values = tuple(float(v) for v in raw)
    except (TypeError, ValueError) as exc:
        logger.warning("ingest vector refused: values are not numbers (%s)", exc)
        return None
    try:
        validate_vector(values, model=model)
    except VectorRefusedError as exc:
        logger.warning("ingest vector refused: %s", exc.reason)
        return None
    return Vector(values, model)


# ── OpenAlex ──────────────────────────────────────────────────────────────────
#: OpenAlex `select` fields the record reads, and the ones it does not carry
#: (with where `persist` stores them). The parity guard in `tests/test_ingest_records.py`
#: fails when a new projection field is added without a decision.
OPENALEX_READ = frozenset(
    {
        "id", "doi", "display_name", "publication_year", "publication_date", "abstract_inverted_index",
        "primary_location", "cited_by_count", "authorships", "topics", "type", "language", "open_access",
        "is_retracted", "referenced_works", "referenced_works_count", "concepts", "ids",
    }
)  # fmt: skip
#: Fields the record does not carry; THE writer (`persist`) stores each one
#: from the normalised work (`_column_values`), so no path drops them.
OPENALEX_NOT_CARRIED_YET = {
    "keywords": "papers.keywords (persist, from _normalize_work)",
    "cited_by_percentile_year": "papers.cited_by_percentile_min/max (persist)",
    "fwci": "papers.fwci (persist)",
    "counts_by_year": "papers.counts_by_year (persist)",
    "biblio": "papers.volume/issue/first_page/last_page (persist)",
    "sustainable_development_goals": "papers.sdgs (persist)",
    "institutions_distinct_count": "papers.institutions_count (persist)",
    "countries_distinct_count": "papers.countries_count (persist)",
}


def paper_from_openalex(
    raw: dict[str, Any], *, projection: Iterable[str], observed_at: str
) -> PaperRecord:
    """Read one raw OpenAlex work (``/works`` row) into a record.

    ``projection`` is the ``select`` list the request used: a field outside it
    is ``NOT_REQUESTED``, never "missing".
    """
    from alma.openalex.client import (
        AUTHORSHIPS_CAPPED_KEY,
        _decode_abstract,
        normalize_openalex_work_id,
        openalex_external_ids,
    )

    asked = _top_level(projection)
    work_id = normalize_openalex_work_id(str(raw.get("id") or ""))
    prov = Provenance("openalex", work_id or str(raw.get("doi") or ""), observed_at)
    rec = PaperRecord(source="openalex", raw=raw)
    if work_id:
        rec.ids["openalex"] = work_id
    if doi := normalize_doi(raw.get("doi")):
        rec.ids["doi"] = doi
    # The other ids OpenAlex knows (`ids`: pmid, pmcid, mag): the S2 batch
    # resolves a work without a DOI by them (`semantic_scholar.S2_LOOKUP_ORDER`).
    rec.ids.update(openalex_external_ids(raw.get("ids")))

    rec.title = _field(
        "display_name" in asked or "title" in asked, (raw.get("display_name") or "").strip(), prov
    )

    # Date: the day when OpenAlex states one, else the year alone.
    if "publication_date" in asked or "publication_year" in asked:
        found = partial_date_from_text(raw.get("publication_date"))
        if found is None and raw.get("publication_year"):
            found = PartialDate(int(raw["publication_year"]))
        rec.published = _field(True, found, prov)

    rec.abstract = _field(
        "abstract_inverted_index" in asked,
        _decode_abstract(raw.get("abstract_inverted_index")) or "",
        prov,
    )

    if "authorships" in asked:
        rows = [a for a in (raw.get("authorships") or []) if isinstance(a, dict)]
        people = []
        for i, a in enumerate(rows):
            author = a.get("author") or {}
            ids = {}
            if oa := normalize_openalex_id(str(author.get("id") or "")):
                ids["openalex"] = oa
            if orcid := str(author.get("orcid") or "").rsplit("/", 1)[-1]:
                ids["orcid"] = orcid
            people.append(
                Authorship(
                    name=(author.get("display_name") or a.get("raw_author_name") or "").strip(),
                    position=i,
                    role=_role(i, len(rows), a.get("author_position")),
                    ids=ids,
                    institutions=tuple(
                        (inst.get("display_name") or "").strip()
                        for inst in (a.get("institutions") or [])
                        if isinstance(inst, dict) and inst.get("display_name")
                    ),
                )
            )
        if raw.get(AUTHORSHIPS_CAPPED_KEY):
            # A list answer stopped at 100 authors and the single fetch that
            # completes it failed (`complete_capped_authorships`): partial, retry.
            rec.authorships = Field(Presence.INCOMPLETE, tuple(people), prov)
        else:
            rec.authorships = _field(True, tuple(people), prov)

    source = (
        ((raw.get("primary_location") or {}).get("source") or {})
        if isinstance(raw.get("primary_location"), dict)
        else {}
    )
    rec.venue = _field(
        "primary_location" in asked, (source.get("display_name") or "").strip(), prov
    )
    rec.work_type = _field("type" in asked, (raw.get("type") or "").strip(), prov)
    rec.language = _field("language" in asked, (raw.get("language") or "").strip(), prov)
    # Topics: `topics`, else the legacy `concepts` (the same fallback as `_normalize_work`).
    topic_rows = raw.get("topics") or raw.get("concepts") or []
    rec.topics = _field(
        "topics" in asked or "concepts" in asked,
        tuple(
            (t.get("display_name") or "").strip()
            for t in topic_rows
            if isinstance(t, dict) and t.get("display_name")
        ),
        prov,
    )

    # References: an empty list is a real "none" only when the advertised count is 0.
    if "referenced_works" in asked:
        refs = tuple(
            normalize_openalex_work_id(str(r)) for r in (raw.get("referenced_works") or []) if r
        )
        advertised = raw.get("referenced_works_count")
        if refs:
            rec.references = Field(Presence.PRESENT, refs, prov)
        elif isinstance(advertised, int) and advertised > 0:
            rec.references = Field(Presence.INCOMPLETE, (), prov)
        elif advertised == 0:
            rec.references = Field(Presence.PRESENT, (), prov)  # complete: no references
        else:
            rec.references = Field(Presence.ABSENT, None, prov)
    if "referenced_works_count" in asked and isinstance(raw.get("referenced_works_count"), int):
        rec.reference_count = Field(Presence.PRESENT, raw["referenced_works_count"], prov)

    if "cited_by_count" in asked and isinstance(raw.get("cited_by_count"), int):
        rec.citations = Field(Presence.PRESENT, raw["cited_by_count"], prov)
    oa = raw.get("open_access")
    if "open_access" in asked:
        rec.open_access = (
            Field(
                Presence.PRESENT,
                OpenAccess(
                    is_oa=bool(oa["is_oa"]),
                    status=str(oa.get("oa_status") or "").strip().lower(),
                    url=str(oa.get("oa_url") or "").strip(),
                ),
                prov,
            )
            if isinstance(oa, dict) and oa.get("is_oa") is not None
            else Field(Presence.ABSENT, None, prov)
        )
    if "is_retracted" in asked:
        flag = raw.get("is_retracted")
        rec.retracted = (
            Field(Presence.PRESENT, bool(flag), prov)
            if flag is not None
            else Field(Presence.ABSENT, None, prov)
        )
    return rec


# ── Semantic Scholar ──────────────────────────────────────────────────────────
#: S2 `externalIds` keys → ALMa id namespaces.
#: Every top-level field of S2 `FIELDS` that `paper_from_s2` reads. The guard
#: test fails when a field is added to the projection without a reader, which
#: is how inserts threw away payload fields before (audit C3).
S2_READ = frozenset(
    {
        "paperId", "corpusId", "externalIds", "title", "year", "publicationDate", "abstract",
        "authors", "journal", "venue", "publicationVenue", "publicationTypes", "s2FieldsOfStudy",
        "referenceCount", "citationCount", "influentialCitationCount", "tldr", "url",
        "openAccessPdf", "embedding",
    }
)

_S2_ID_NAMESPACES = {
    "DOI": "doi",
    "ArXiv": "arxiv",
    "PubMed": "pmid",
    "PubMedCentral": "pmcid",
    "MAG": "mag",
    "CorpusId": "corpus_id",
}
#: The ids an OpenAlex record lends the S2 id step (`resolve_identities` step 3).
_OPENALEX_S2_BRIDGE_IDS = frozenset({"pmid", "pmcid", "mag"})
#: Namespace → normaliser for a delivered id (one stored spelling per kind).
_ID_NORMALISERS = {
    "doi": normalize_doi,
    "pmid": normalize_pmid,
    "pmcid": normalize_pmcid,
    "mag": normalize_mag_id,
}


def paper_from_s2(
    row: dict[str, Any], *, projection: Iterable[str], observed_at: str
) -> PaperRecord:
    """Read one S2 ``/paper/batch`` (or ``/paper/{id}``) row into a record."""
    from alma.discovery.semantic_scholar import S2_SPECTER2_MODEL, extract_specter2_vector

    asked = _top_level(projection)
    s2_id = str(row.get("paperId") or "").strip()
    prov = Provenance("semantic_scholar", s2_id, observed_at)
    rec = PaperRecord(source="semantic_scholar", raw=row)
    if s2_id:
        rec.ids["s2"] = s2_id
    for key, namespace in _S2_ID_NAMESPACES.items():
        value = (
            (row.get("externalIds") or {}).get(key)
            if isinstance(row.get("externalIds"), dict)
            else None
        )
        if value is not None and str(value).strip():
            normalise = _ID_NORMALISERS.get(namespace)
            normalised = normalise(str(value)) if normalise else str(value).strip()
            if normalised:
                rec.ids[namespace] = normalised
    if row.get("corpusId") is not None:
        rec.ids.setdefault("corpus_id", str(row["corpusId"]))

    rec.title = _field("title" in asked, (row.get("title") or "").strip(), prov)
    if "publicationDate" in asked or "year" in asked:
        found = partial_date_from_text(row.get("publicationDate"))
        if found is None and row.get("year"):
            found = PartialDate(int(row["year"]))
        rec.published = _field(True, found, prov)
    rec.abstract = _field("abstract" in asked, (row.get("abstract") or "").strip(), prov)

    if "authors" in asked:
        rows = [a for a in (row.get("authors") or []) if isinstance(a, dict)]
        people = []
        for i, a in enumerate(rows):
            ids = {}
            if a.get("authorId"):
                ids["s2"] = str(a["authorId"])
            ext = a.get("externalIds") if isinstance(a.get("externalIds"), dict) else {}
            if ext.get("ORCID"):
                ids["orcid"] = str(ext["ORCID"])
            if ext.get("DBLP"):
                dblp = ext["DBLP"]
                ids["dblp"] = str(dblp[0] if isinstance(dblp, list) and dblp else dblp)
            people.append(
                Authorship(
                    name=(a.get("name") or "").strip(),
                    position=i,
                    role=_role(i, len(rows)),
                    ids=ids,
                )
            )
        rec.authorships = _field(True, tuple(people), prov)

    journal = row.get("journal") if isinstance(row.get("journal"), dict) else {}
    # `publicationVenue` is an object on batch/search/match but a bare id string
    # on /recommendations/forpaper (live 2026-11-07): only an object has a name.
    venue_obj = row.get("publicationVenue") if isinstance(row.get("publicationVenue"), dict) else {}
    rec.venue = _field(
        bool({"journal", "venue", "publicationVenue"} & asked),
        (venue_obj.get("name") or journal.get("name") or row.get("venue") or "").strip(),
        prov,
    )
    types = row.get("publicationTypes") if isinstance(row.get("publicationTypes"), list) else []
    rec.work_type = _field("publicationTypes" in asked, ",".join(str(t) for t in types), prov)
    rec.topics = _field(
        "s2FieldsOfStudy" in asked,
        tuple(
            str(f.get("category"))
            for f in (row.get("s2FieldsOfStudy") or [])
            if isinstance(f, dict) and f.get("category")
        ),
        prov,
    )
    if "referenceCount" in asked and isinstance(row.get("referenceCount"), int):
        rec.reference_count = Field(Presence.PRESENT, row["referenceCount"], prov)
    if "citationCount" in asked and isinstance(row.get("citationCount"), int):
        rec.citations = Field(Presence.PRESENT, row["citationCount"], prov)
    if "influentialCitationCount" in asked and isinstance(row.get("influentialCitationCount"), int):
        rec.influential_citations = Field(Presence.PRESENT, row["influentialCitationCount"], prov)
    tldr = row.get("tldr") if isinstance(row.get("tldr"), dict) else {}
    rec.tldr = _field("tldr" in asked, str(tldr.get("text") or "").strip(), prov)
    rec.url = _field("url" in asked, str(row.get("url") or "").strip(), prov)
    # Open access: a link is a statement; an empty link or "CLOSED" only says S2
    # has no open copy, which is not a "closed" claim (ledger 106 step 1 rule).
    if "openAccessPdf" in asked:
        pdf = row.get("openAccessPdf") if isinstance(row.get("openAccessPdf"), dict) else {}
        link = str(pdf.get("url") or "").strip()
        rec.open_access = (
            Field(
                Presence.PRESENT,
                OpenAccess(is_oa=True, status=str(pdf.get("status") or "").strip().lower(), url=link),
                prov,
            )
            if link
            else Field(Presence.ABSENT, None, prov)
        )

    # Vector: a missing one is a late field (S2 adds vectors months after
    # publication), recorded ABSENT with its time so the group-2 flag is due later.
    if "embedding" in asked:
        vector = validated_vector(extract_specter2_vector(row), model=S2_SPECTER2_MODEL)
        rec.vector = (
            Field(Presence.PRESENT, vector, prov) if vector else Field(Presence.ABSENT, None, prov)
        )
    return rec


# ── resolve: the identity bridges (step 2) ────────────────────────────────────
@dataclass
class PaperIntent:
    """What a caller knows before resolving: exact ids (namespaced) and its own handle.

    ``key`` is the caller's handle (a Feed item, an import row, a candidate),
    returned untouched. ``ids`` uses the record's namespaces: ``doi``,
    ``openalex``, ``s2``, ``arxiv``, ``pmid``, ``pmcid``, ``corpus_id``.
    ``title`` / ``year`` feed the title step only, for what no id resolved.
    """

    key: str
    ids: dict[str, str] = field(default_factory=dict)
    title: str = ""
    year: int | None = None


def intent_for_paper(row: Any) -> PaperIntent:
    """The intent for a stored ``papers`` row (a ``sqlite3.Row`` or dict), keyed by its id.

    The one place a stored paper becomes an intent. Ids: the row's DOI,
    OpenAlex id and S2 ids, plus the arXiv id its DOI, URL, title or venue
    names. A row without a DOI takes the bioRxiv DOI its text names (a real
    DOI, of the preprint). The arXiv DOI (``10.48550/arXiv.<id>``) is NOT put
    in ``ids["doi"]``: it is synthetic, built from the arXiv id, and asked by
    `resolve_identities` from ``ids["arxiv"]`` itself, so nothing downstream
    reads it as the paper's DOI. ``core.resolution`` owns both extractors.
    """
    from alma.core.resolution import extract_arxiv_id, extract_biorxiv_doi

    pub = dict(row)

    def text(name: str) -> str:
        return str(pub.get(name) or "").strip()

    from alma.discovery.semantic_scholar import s2_lookup_namespaces

    ids: dict[str, str] = {}
    if openalex_id := text("openalex_id"):
        ids["openalex"] = openalex_id
    # The S2-askable ids the row stores (S2 id, DOI, PubMed, PMC, MAG, corpus
    # id): one column map, `semantic_scholar.s2_lookup_namespaces`.
    for namespace, value in s2_lookup_namespaces(row).items():
        if namespace == "doi":
            value = normalize_doi(value) or ""
        if value:
            ids[namespace] = value
    named = " ".join(text(name) for name in ("doi", "url", "title", "journal"))
    if arxiv_id := extract_arxiv_id(named):
        ids["arxiv"] = arxiv_id
    if "doi" not in ids and (biorxiv := extract_biorxiv_doi(named)):
        ids["doi"] = biorxiv
    year = text("year")
    return PaperIntent(
        key=text("id"),
        ids=ids,
        title=text("title"),
        year=int(year) if year.isdigit() else None,
    )


@dataclass
class Resolution:
    """Everything the bridges learned about one intent, step by step.

    ``steps`` lists ``(step, outcome)`` in order, outcome one of ``found``,
    ``not_found``, ``rejected``, ``retryable``, ``skipped``. A branch that ends
    ``not_found`` or ``rejected`` stops (no guessing); ``retryable`` (the source
    failed or the budget ran out) and ``skipped`` (the caller paid for no
    OpenAlex title search, so OpenAlex never looked) keep the intent eligible.
    """

    intent: PaperIntent
    records: list[PaperRecord] = field(default_factory=list)
    steps: list[tuple[str, str]] = field(default_factory=list)
    #: ``(step, reason, retry_after)`` for a ``retryable`` step whose cause is
    #: known (a failed title request, a spent budget): the clock a writer stamps.
    failures: list[tuple[str, str, Any]] = field(default_factory=list)

    @property
    def status(self) -> str:
        """``found`` with any record; ``retryable`` if a source failed or was not asked; else ``not_found``.

        ``not_found`` means every source that could know the paper answered "no".
        """
        if self.records:
            return "found"
        return self._unsettled()

    def _unsettled(self) -> str:
        """``retryable`` while a step failed or was not asked, else ``not_found``."""
        if any(o in ("retryable", "skipped") for _, o in self.steps):
            return "retryable"
        return "not_found"

    def retry_reason(self) -> tuple[str, Any]:
        """``(reason, retry_after)`` for a ``retryable`` resolution: the first known failure.

        The clock is the longest of the known failures (a rate limit waits
        longer than a transient error); a step that failed without a known
        cause (an id lookup) reads ``retryable:<step>`` with the transient clock.
        """
        from alma.services.retry_policy import TRANSIENT_RETRY_AFTER

        if self.failures:
            return self.failures[0][1], max(retry for _, _, retry in self.failures)
        step = next((s for s, o in self.steps if o == "retryable"), "unknown")
        return f"retryable:{step}", TRANSIENT_RETRY_AFTER

    def record(self, source: str) -> PaperRecord | None:
        """The record ``source`` (``openalex``, ``semantic_scholar``) gave, or None."""
        return next((r for r in self.records if r.source == source), None)

    def status_for(self, source: str) -> str:
        """What the bridges settled about ``source``: ``found``, ``retryable`` or ``not_found``.

        ``found`` when ``source`` gave a record; ``retryable`` while any step
        failed or was not asked (another source may still bridge to it);
        ``not_found`` once every step answered.
        """
        if self.record(source) is not None:
            return "found"
        return self._unsettled()


class TitleSearchBudget:
    """The paid OpenAlex title searches one run may make, shared by all its workers.

    At most ``limit`` searches; :meth:`stop` (the first 429) ends the spending
    for the whole run. With ``credit_reserve`` each search first checks that
    OpenAlex's remaining credits stay above it
    (`openalex.http.OpenAlexClient.budget_drained`), so a background run never
    spends the user's reserve. Thread-safe: a run's worker pool passes the same
    object to every `resolve_identities` call.
    """

    def __init__(self, limit: int, *, credit_reserve: int | None = None) -> None:
        import threading

        self._lock = threading.Lock()
        self._remaining = max(0, int(limit))
        self.credit_reserve = credit_reserve
        self.calls = 0
        self.blocked = False

    def take(self) -> bool:
        """Claim one search; False when the budget is spent, stopped or the reserve reached."""
        if self.credit_reserve is not None:
            from alma.openalex.http import get_client

            if get_client().budget_drained(reserve=self.credit_reserve):
                return False
        with self._lock:
            if self.blocked or self._remaining <= 0:
                return False
            self._remaining -= 1
            self.calls += 1
            return True

    def stop(self) -> None:
        """No more paid searches this run (OpenAlex answered 429)."""
        with self._lock:
            self.blocked = True


#: Title orders `resolve_identities` takes.
TITLE_ORDERS = ("s2_first", "openalex_first")


def _outcome_of(requested: str, outcome) -> str:
    if requested in outcome.rows_by_requested_id:
        return "found"
    if requested in outcome.retryable_ids:
        return "retryable"
    if requested in outcome.not_found_ids:
        return "not_found"
    return "rejected" if requested in outcome.terminal_ids else "retryable"


def _title_candidate(
    intent: PaperIntent, title: str, year, doi: str | None
) -> tuple[str, float]:
    """Judge one title-search candidate: ``found``, ``not_found`` or ``rejected``.

    Acceptance is the title resolvers' one rule (`_accept_match`: token Jaccard
    ≥ 0.92, |Δyear| ≤ 1). An accepted candidate whose DOI contradicts a DOI the
    intent already had is ``rejected``: the ids already looked and missed, so a
    look-alike title with another DOI is a different paper, not a bridge. A
    preprint DOI never rejects (`_published_doi`): the published version of the
    same work carries another DOI.
    """
    from alma.services.title_resolution import _accept_match

    try:
        cand_year = int(year) if year is not None else None
    except (TypeError, ValueError):
        cand_year = None
    accepted, score = _accept_match(intent.title, intent.year, title or "", cand_year)
    if not accepted:
        return "not_found", score
    known = _published_doi(intent.ids.get("doi"))
    offered = normalize_doi(doi or "")
    if known and offered and known.lower() != offered.lower():
        return "rejected", score
    return "found", score


def _published_doi(doi: str | None) -> str | None:
    """``doi`` normalised when it may contradict a title match, else None.

    A preprint DOI (arXiv's ``10.48550/arXiv.*``, bioRxiv's and the other
    servers' prefixes, `core.paper_groups.classify_preprint_source`) names one
    version of a work whose published version has another DOI: it is a lookup
    candidate only, never part of the contradiction set.
    """
    from alma.core.paper_groups import classify_preprint_source

    normalized = normalize_doi(doi or "")
    if not normalized or classify_preprint_source(normalized) is not None:
        return None
    return normalized


def _title_judge(res: Resolution) -> PaperIntent | None:
    """What the OpenAlex title step searches and judges with, or None without a title.

    The caller's title and year; when the caller had no title, the S2 record's.
    The DOI a candidate may not contradict is the caller's published DOI, else
    the published DOI S2 revealed (OpenAlex was already asked for it and did not
    know it); a preprint DOI on either side contradicts nothing. A copy: the
    caller's intent stays untouched.
    """
    intent = res.intent
    s2 = res.record("semantic_scholar")
    title, year = intent.title.strip(), intent.year
    if not title and s2 is not None and s2.title.value:
        title = s2.title.value
        year = s2.published.value.year if s2.published.value else None
    if not title:
        return None
    ids = dict(intent.ids)
    s2_doi = _published_doi(s2.ids.get("doi")) if s2 is not None else None
    if s2_doi and not _published_doi(ids.get("doi")):
        ids["doi"] = s2_doi  # the S2-revealed published DOI wins over a preprint one
    return PaperIntent(intent.key, ids, title, year)


def resolve_identities(
    intents: list[PaperIntent],
    *,
    observed_at: str,
    title_search_budget: int | TitleSearchBudget,
    title_order: str = "s2_first",
    want_s2_record: bool = False,
) -> list[Resolution]:
    """Resolve intents through the identity bridges, network only (no DB).

    Order (fail-safe, each step's outcome recorded):

    1. OpenAlex by DOI (``filter=doi:``, misses re-asked once alone for
       redirects); an intent with an arXiv id and no DOI asks for the arXiv DOI
       (`core.resolution.arxiv_doi`, step ``openalex:arxiv_doi``) in the same
       request, without that DOI ever becoming the intent's DOI;
    2. OpenAlex by OpenAlex id for intents step 1 did not find;
    3. Semantic Scholar ``/paper/batch`` (full projection incl. the SPECTER2
       vector), by the best known id, then by the next alternate id only for an
       explicit miss (`semantic_scholar.S2_LOOKUP_ORDER`: S2 id, DOI, arXiv,
       PubMed, PMC, MAG, corpus id; the intent's ids and those its OpenAlex
       record carries);
    4. the return edge: a DOI that S2 revealed and OpenAlex was not asked for
       goes to OpenAlex once (a visited set prevents cycles);
    5. title, last, never after a failed id lookup (retried, never replaced
       by a weaker title guess):

       a. S2 ``/paper/search/match`` (free) for an intent with a title that the
          id steps left with no record (with ``want_s2_record``: with no S2
          record); a hit takes the return edge like step 4;
       b. OpenAlex ``/works?search`` (paid, while ``title_search_budget``
          lasts) for every intent that still has no OpenAlex record, including
          one S2 found without a DOI OpenAlex knows. It searches the intent's
          title, else the S2 record's. The budget is REQUIRED so no caller
          skips OpenAlex by accident: 0 records ``openalex:title skipped`` and
          a spent budget or a failed request records ``retryable``; either way
          the intent stays eligible for OpenAlex (`Resolution.status_for`),
          never ``not_found`` on S2's word alone. A `TitleSearchBudget` is
          shared by every call that holds it (a run's workers); an int is this
          call's own.

       ``title_order="openalex_first"`` runs b before a (a user waiting on a
       run with credits to spare: OpenAlex answers in a fraction of S2's
       second); S2's title match then skips an intent OpenAlex found by title,
       whose DOI reaches S2 by id in the hydration sweep's S2 phase.
       ``want_s2_record`` is for a caller that needs the S2 record itself (the
       title-resolution sweep: its vector).

    Cost per call, for ``n`` intents:

    - OpenAlex ids: up to 50 ids per ``/works`` request (one or two ids, or a
      drained credit budget, take the free singleton path), each batch miss
      re-asked once alone; the return edges add at most one such round each.
    - S2: one ``/paper/batch`` round per id form tried (the best id first, the
      next form only after an explicit miss, so at most seven rounds), each round
      cut by `plan_paper_batch` to fit the response cap: the full projection
      carries the 768-d SPECTER2 vector (about 20 kB a row), so a round of more
      than about 400 ids is several requests. Every caller pays for the vectors,
      Library enrichment included.
    - S2 title match: one request per titled intent the id steps left with no
      record, serial (S2 allows about one request a second per key).
    - OpenAlex title search: at most ``title_search_budget`` paid requests.
    """
    from alma.discovery.semantic_scholar import FIELDS as S2_FIELDS
    from alma.discovery.semantic_scholar import (
        fetch_vectors_for_identifiers,
        match_paper_by_title,
        project_fields,
    )
    from alma.openalex.client import (
        _WORKS_SELECT_FIELDS,
        fetch_works_outcome,
        search_works_by_title,
    )

    if title_order not in TITLE_ORDERS:
        raise ValueError(f"title_order {title_order!r} not in {TITLE_ORDERS}")
    oa_projection = _WORKS_SELECT_FIELDS.split(",")
    s2_projection = S2_FIELDS.split(",")
    results = [Resolution(intent) for intent in intents]
    asked_oa_doi: set[str] = set()  # the visited set for the return edge

    def has(res: Resolution, source: str) -> bool:
        return res.record(source) is not None

    def openalex_step(by: str, pairs: list[tuple[Resolution, str, str]]) -> None:
        """Ask OpenAlex once for every (intent, id, step) triple; intents sharing an id share the answer."""
        if not pairs:
            return

        def norm(value: str) -> str:
            return str(normalize_doi(value) or value).lower() if by == "doi" else str(value).upper()

        sent: dict[str, str] = {}  # normalised id -> the spelling sent
        for _, value, _step in pairs:
            sent.setdefault(norm(value), value)
        if by == "doi":
            asked_oa_doi.update(sent)
        outcome = fetch_works_outcome(list(sent.values()), by=by, rescue_misses=True)
        for res, value, step in pairs:
            requested = sent[norm(value)]
            res.steps.append((step, _outcome_of(requested, outcome)))
            if requested in outcome.rows_by_requested_id:
                res.records.append(
                    paper_from_openalex(
                        outcome.rows_by_requested_id[requested],
                        projection=oa_projection,
                        observed_at=observed_at,
                    )
                )

    # 1-2: OpenAlex by DOI (the arXiv DOI for an arXiv id without a DOI),
    # then by OpenAlex id for what step 1 did not find.
    from alma.core.resolution import arxiv_doi

    openalex_step(
        "doi",
        [
            (r, r.intent.ids["doi"], "openalex:doi")
            if r.intent.ids.get("doi")
            else (r, arxiv_doi(r.intent.ids["arxiv"]), "openalex:arxiv_doi")
            for r in results
            if r.intent.ids.get("doi") or r.intent.ids.get("arxiv")
        ],
    )
    openalex_step(
        "openalex_id",
        [
            (r, r.intent.ids["openalex"], "openalex:id")
            for r in results
            if r.intent.ids.get("openalex") and not has(r, "openalex")
        ],
    )

    # 3: S2 by id (`/paper/batch`), best id first; the next alternate only
    # after an explicit miss. The ids are the intent's plus the PubMed, PMC and
    # MAG ids an OpenAlex record of steps 1-2 revealed (`ids`,
    # `openalex_external_ids`): a work without a DOI then resolves in the batch
    # instead of one title match per paper (118 row 32). Only those three: a
    # DOI OpenAlex gave is not the intent's (the arXiv DOI is synthetic), and
    # the intent's own value wins a clash. Order and spelling: THE owner,
    # `semantic_scholar.s2_lookup_ids`.
    from alma.discovery.semantic_scholar import s2_lookup_ids

    def lookup_ids(res: Resolution) -> list[str]:
        known: dict[str, str] = {}
        for record in res.records:
            if record.source == "openalex":
                known.update({k: v for k, v in record.ids.items() if k in _OPENALEX_S2_BRIDGE_IDS})
        known.update(res.intent.ids)
        return s2_lookup_ids(known)

    candidates = [lookup_ids(res) for res in results]
    tried: dict[int, int] = {}  # result index -> how many of its lookup ids were sent
    pending = list(range(len(results)))
    while pending:
        asks: dict[str, list[int]] = {}
        for idx in pending:
            pos = tried.get(idx, 0)
            if pos < len(candidates[idx]):
                asks.setdefault(candidates[idx][pos], []).append(idx)
                tried[idx] = pos + 1
        if not asks:
            break
        outcome = fetch_vectors_for_identifiers(list(asks), fields=S2_FIELDS)
        pending = []
        for requested, indexes in asks.items():
            state = _outcome_of(requested, outcome)
            step = f"s2:{requested.split(':', 1)[0] if ':' in requested else 'paperId'}"
            for idx in indexes:
                results[idx].steps.append((step, state))
                if state == "found":
                    results[idx].records.append(
                        paper_from_s2(
                            outcome.rows_by_requested_id[requested],
                            projection=s2_projection,
                            observed_at=observed_at,
                        )
                    )
                elif state in ("not_found", "rejected"):
                    pending.append(idx)  # an explicit miss may try the next known id

    def return_edge(candidates: list[Resolution]) -> None:
        """A DOI S2 revealed that OpenAlex was never asked for goes there once."""
        edge: list[tuple[Resolution, str]] = []
        for res in candidates:
            if has(res, "openalex"):
                continue
            s2_doi = next(
                (
                    r.ids["doi"]
                    for r in res.records
                    if r.source == "semantic_scholar" and r.ids.get("doi")
                ),
                None,
            )
            if s2_doi and str(normalize_doi(s2_doi) or s2_doi).lower() not in asked_oa_doi:
                edge.append((res, s2_doi, "openalex:doi_from_s2"))
        openalex_step("doi", edge)

    # 4: the return edge for what the S2 id lookups found.
    return_edge(results)

    # 5: title, last, one request per intent (no batch endpoint exists), never
    # after a failed id lookup (retried instead, never replaced by a weaker
    # title guess); a failed title step of one source is no reason to skip the
    # other source.
    from alma.core.fetch_outcome import SourceRequestError
    from alma.services.retry_policy import rate_limited_retry_after, source_error_retry

    shared = title_search_budget if isinstance(title_search_budget, TitleSearchBudget) else None
    pays = shared is not None or int(title_search_budget) > 0
    own_budget = [0 if shared is not None else max(0, int(title_search_budget))]

    def failed_id_step(res: Resolution) -> bool:
        return any(outcome == "retryable" for step, outcome in res.steps if not step.endswith(":title"))

    def take_search() -> bool:
        if shared is not None:
            return shared.take()
        if own_budget[0] <= 0:
            return False
        own_budget[0] -= 1
        return True

    def stop_searches() -> None:
        if shared is not None:
            shared.stop()
        own_budget[0] = 0

    s2_match_projection = project_fields("paper.search.match").split(",")

    def s2_title_step() -> list[Resolution]:
        """5a: S2 title match (free) for what the earlier steps left without the record wanted."""
        asked = []
        for res in results:
            if not res.intent.title.strip() or failed_id_step(res) or has(res, "semantic_scholar"):
                continue
            if res.records and not want_s2_record:
                continue
            if ("openalex:title", "found") in res.steps:
                continue  # its DOI reaches S2 by id in the hydration sweep's S2 phase
            try:
                row = match_paper_by_title(res.intent.title)
                s2_state = "not_found"
            except SourceRequestError as exc:
                row, s2_state = None, "retryable"
                res.failures.append(("s2:title", *source_error_retry(exc)))
            if row is not None:
                doi = (row.get("externalIds") or {}).get("DOI")
                s2_state, _ = _title_candidate(res.intent, row.get("title"), row.get("year"), doi)
            res.steps.append(("s2:title", s2_state))
            if s2_state == "found":
                res.records.append(
                    paper_from_s2(row, projection=s2_match_projection, observed_at=observed_at)
                )
            asked.append(res)
        return asked

    def openalex_title_step() -> None:
        """5b: OpenAlex title search (paid, within the budget) for what has no OpenAlex record."""
        for res in results:
            if has(res, "openalex") or failed_id_step(res):
                continue
            judge = _title_judge(res)
            if judge is None:
                continue
            if not pays:
                res.steps.append(("openalex:title", "skipped"))  # caller pays for none
                continue
            if not take_search():
                res.steps.append(("openalex:title", "retryable"))  # budget spent: never asked
                # The run's budget ends on its own limit, on the credit reserve
                # or on a 429 (`TitleSearchBudget.stop`): the OpenAlex clock
                # waits for a spent daily pool's reset and is short otherwise.
                res.failures.append(
                    ("openalex:title", "fallback_budget_exhausted", rate_limited_retry_after("openalex"))
                )
                continue
            try:
                works = search_works_by_title(judge.title, per_page=5)
            except SourceRequestError as exc:
                res.steps.append(("openalex:title", "retryable"))
                res.failures.append(("openalex:title", *source_error_retry(exc)))
                if exc.rate_limited:
                    stop_searches()  # stop paying into 429s for the rest of the run
                continue
            judged = [
                (*_title_candidate(
                    judge,
                    work.get("display_name"),
                    work.get("publication_year"),
                    work.get("doi"),
                ), work)
                for work in works
            ]
            found = [(score, work) for state, score, work in judged if state == "found"]
            if found:
                best = max(found, key=lambda pair: pair[0])[1]
                res.steps.append(("openalex:title", "found"))
                res.records.append(
                    paper_from_openalex(best, projection=oa_projection, observed_at=observed_at)
                )
            elif any(state == "rejected" for state, _, _ in judged):
                res.steps.append(("openalex:title", "rejected"))
            else:
                res.steps.append(("openalex:title", "not_found"))

    if title_order == "openalex_first":
        openalex_title_step()
        return_edge(s2_title_step())
    else:
        return_edge(s2_title_step())  # a hit takes the return edge to OpenAlex
        openalex_title_step()
    return results


# ── persist: THE paper writer (step 5) ────────────────────────────────────────
#
# Every path that stores a paper hands its payload here: Feed monitors, the
# Discovery slate, imports, Find & Add, Inbox capture, author works and seeds,
# the Scholar fallback, Library enrichment, title resolution and follow-from-
# paper. One dedup ladder (`library.find_existing_paper_ids`, asked once per
# batch), one column map with one merge rule per column, one settle step, one
# sidecar writer, one hydration enqueue. The guard
# `tests/test_ingest_persist_one_writer.py` keeps every `INSERT INTO papers` in
# this module and every `added_from` set.
#
# The payload is the normalised-work vocabulary of `openalex.client._normalize_work`
# (the one OpenAlex normaliser) plus the aliases the candidate shapes use
# (`url` / `pub_url`, `cited_by_count` / `num_citations`, `work_type` / `type`,
# `published_journal`, `canonical_doi`, `parent_doi`) and the S2 extras
# (`semantic_scholar_id`, `semantic_scholar_corpus_id`, `tldr`,
# `influential_citation_count`). `IngestItem.from_resolution` turns a
# `Resolution` into one.

def job_id_of(ctx: Any) -> str | None:
    """The Activity job id of an operation context (``ActivityJobContext.job_id`` or
    ``OperationContext.operation_id``), the ``parent_job_id`` of what it schedules."""
    if ctx is None:
        return None
    return str(getattr(ctx, "job_id", None) or getattr(ctx, "operation_id", None) or "").strip() or None


#: Membership a NEW row may take (`papers.status`); an existing row's is never touched.
PERSIST_MEMBERSHIPS = frozenset({"tracked", "library"})

#: Columns OpenAlex is the authority for: a value OpenAlex states replaces the
#: stored one; any other source only fills a blank (step 5 design, merge table).
_OPENALEX_OWNED = (
    "is_oa", "oa_status", "oa_url", "fwci", "cited_by_percentile_min", "cited_by_percentile_max",
    "referenced_works_count", "institutions_count", "countries_count",
    "keywords", "sdgs", "counts_by_year",
)  # fmt: skip
_JSON_COLUMNS = frozenset({"keywords", "sdgs", "counts_by_year"})
#: Text columns filled when blank (never overwritten once set).
_FILL_COLUMNS = (
    "authors", "journal", "abstract", "url", "work_type", "language", "preprint_source", "tldr",
    "semantic_scholar_id", "semantic_scholar_corpus_id", "volume", "issue", "first_page", "last_page",
    "pmid", "pmcid", "mag_id",
)  # fmt: skip
#: Columns set only while NULL (structural facts and the legacy source key).
_FILL_NULL_COLUMNS = ("year", "component_type", "parent_paper_id", "source_id")
#: Counters: the larger observation wins.
_MAX_COLUMNS = ("cited_by_count", "influential_citation_count")
#: Columns a NEW row may take from the caller (`IngestItem.new_row`), never on a match.
_NEW_ROW_COLUMNS = frozenset(
    {
        "id", "added_at", "notes", "rating", "author_id", "fetched_at",
        "openalex_resolution_status", "openalex_resolution_reason", "openalex_resolution_updated_at",
    }
)  # fmt: skip


@dataclass
class IngestItem:
    """One paper handed to :func:`persist`.

    ``work`` is the payload (normalised-work vocabulary, see above). ``source``
    names whose answer it is: ``"openalex"`` makes the OpenAlex-owned columns
    authoritative; anything else only fills blanks. ``paper_id`` names a row the
    caller already owns (enrichment, title resolution): the payload is merged
    into it, with no dedup, no insert, no settle and no hydration enqueue (the
    caller runs that row's upkeep). ``new_row`` holds columns only a NEW row
    takes (``added_at``, ``notes``, ``rating``, ...). ``alias_dois`` are the
    DOIs the caller ASKED for: one the stored paper does not carry (OpenAlex
    answered a DOI with the work it merged it into, e.g. the journal version of
    a preprint) is kept as an alias of the root, so a later lookup by that DOI
    finds the same paper (owner decision 2026-11-29, ledger 118).
    """

    work: Mapping[str, Any]
    key: str = ""
    source: str = ""
    paper_id: str | None = None
    new_row: Mapping[str, Any] = field(default_factory=dict)
    alias_dois: tuple[str, ...] = ()

    @classmethod
    def from_resolution(cls, res: Resolution, *, paper_id: str | None = None) -> IngestItem | None:
        """The item for a resolved paper: its OpenAlex work, S2 ids and extras filling in.

        ``None`` when the bridges found no record. The OpenAlex record is read
        through the one normaliser (`_normalize_work` on the row the record
        keeps); the S2 record adds its ids, TLDR, influential count and fills
        what OpenAlex left blank.
        """
        from alma.openalex.client import _normalize_work

        oa, s2 = res.record("openalex"), res.record("semantic_scholar")
        if oa is None and s2 is None:
            return None
        work: dict[str, Any] = _normalize_work(oa.raw or {}) if oa is not None else {}
        if s2 is not None:
            for name, value in s2_payload(s2).items():
                if value not in (None, "", [], {}) and work.get(name) in (None, "", [], {}):
                    work[name] = value
        return cls(work=work, key=res.intent.key, source="openalex" if oa is not None else "semantic_scholar",
                   paper_id=paper_id)


def s2_payload(rec: PaperRecord) -> dict[str, Any]:
    """An S2 record in the persist vocabulary (ids, text, counts, TLDR, open copy)."""
    published = rec.published.value
    oa = rec.open_access.value
    return {
        "title": rec.title.value or "",
        "doi": rec.ids.get("doi") or "",
        "semantic_scholar_id": rec.ids.get("s2") or "",
        "semantic_scholar_corpus_id": rec.ids.get("corpus_id") or "",
        "pmid": rec.ids.get("pmid") or "",
        "pmcid": rec.ids.get("pmcid") or "",
        "mag_id": rec.ids.get("mag") or "",
        "abstract": rec.abstract.value or "",
        "authors": ", ".join(a.name for a in (rec.authorships.value or ()) if a.name),
        "year": published.year if published else None,
        "publication_date": published.iso_day() if published else None,
        "journal": rec.venue.value or "",
        "url": rec.url.value or "",
        "cited_by_count": rec.citations.value,
        "influential_citation_count": rec.influential_citations.value,
        "tldr": rec.tldr.value or "",
        "open_access": {"is_oa": True, "oa_status": oa.status, "oa_url": oa.url} if oa else {},
    }


def s2_work(row: Mapping[str, Any], *, projection: str | None = None) -> dict[str, Any]:
    """A raw S2 paper row (``/paper/batch``, ``/paper/search/match``) in the persist vocabulary.

    The one reader for callers that hold a raw S2 answer and merge it into a
    paper they own (the vector job, the hydration sweep's S2 phase). The
    ``projection`` is the ``fields`` string asked (default: the full
    `discovery.semantic_scholar.FIELDS`).
    """
    from alma.core.time import utcnow_iso
    from alma.discovery.semantic_scholar import FIELDS as S2_FIELDS

    record = paper_from_s2(
        dict(row), projection=(projection or S2_FIELDS).split(","), observed_at=utcnow_iso()
    )
    return s2_payload(record)


@dataclass
class PersistResult:
    """What :func:`persist` did with one item.

    ``action``: ``inserted`` (new row), ``matched`` (merged into an existing
    row), or ``skipped`` with ``reason``. ``paper_id`` is the row written;
    ``root_id`` its group root after settling (the paper a user action
    targets; a component's parent when known).
    """

    key: str
    action: str
    paper_id: str | None = None
    root_id: str | None = None
    reason: str = ""
    component: bool = False
    fields_filled: list[str] = field(default_factory=list)
    sidecars: dict[str, int] = field(default_factory=dict)

    @property
    def is_new(self) -> bool:
        return self.action == "inserted"


@dataclass
class PersistOutcome:
    """Every item's result, plus the totals a caller's Activity row logs."""

    path: str
    parent_job_id: str | None
    results: list[PersistResult] = field(default_factory=list)
    hydration_ids: list[str] = field(default_factory=list)

    def totals(self) -> dict[str, int]:
        """``inserted`` / ``matched`` / ``skipped`` / ``fields_filled`` / ``sidecars_refused``
        and ``skipped:<reason>`` counts."""
        out = {"inserted": 0, "matched": 0, "skipped": 0, "fields_filled": 0, "sidecars_refused": 0}
        for r in self.results:
            out[r.action] = out.get(r.action, 0) + 1
            out["fields_filled"] += len(r.fields_filled)
            if r.action == "skipped":
                out[f"skipped:{r.reason}"] = out.get(f"skipped:{r.reason}", 0) + 1
            # The sidecar writer refused this payload: it is another work than the paper.
            if r.sidecars.get("refused"):
                out["sidecars_refused"] += 1
        return out


def _text_of(value: Any) -> str:
    return str(value or "").strip() if not isinstance(value, (dict, list)) else ""


def _int_of(value: Any) -> int | None:
    try:
        return int(value) if value is not None and str(value).strip() != "" else None
    except (TypeError, ValueError):
        return None


def _float_of(value: Any) -> float | None:
    try:
        return float(value) if value is not None and str(value).strip() != "" else None
    except (TypeError, ValueError):
        return None


def publication_day(work: Mapping[str, Any]) -> str | None:
    """The payload's publication day (``YYYY-MM-DD``), or ``None``: never a made-up 1 January.

    ``2024-06`` or ``2024`` is a month or a year (`core.time.PartialDate`), so it
    gives no day; the year lives in its own column.
    """
    for key in ("publication_date", "published_date", "date"):
        found = partial_date_from_text(work.get(key))
        if found is not None and found.iso_day():
            return found.iso_day()
    return None


def _payload_year(work: Mapping[str, Any]) -> int | None:
    year = _int_of(work.get("year"))
    if year is not None:
        return year
    for key in ("publication_date", "published_date", "date"):
        found = partial_date_from_text(work.get(key))
        if found is not None:
            return found.year
    return None


def _column_values(work: Mapping[str, Any]) -> dict[str, Any]:
    """The payload as ``papers`` column values; ``None`` = the payload says nothing."""
    from alma.core.utils import clean_abstract, clean_display_text
    from alma.openalex.client import normalize_openalex_work_id

    def clean(value: Any) -> str:
        return clean_display_text(_text_of(value)).strip()

    def first(*names: str) -> Any:
        return next((work.get(n) for n in names if work.get(n) not in (None, "")), None)

    doi = normalize_doi(_text_of(first("doi"))) or normalize_doi(_text_of(work.get("canonical_doi")))
    # One stored spelling: a DOI is case-insensitive, OpenAlex sends it lower-case and
    # Semantic Scholar in the publisher's capitals; the twin lookup compares the stored text.
    doi = doi.lower() if doi else doi
    title = clean(work.get("title"))
    url = _text_of(first("pub_url", "url"))
    values: dict[str, Any] = {
        "title": title,
        "authors": clean(work.get("authors")),
        "journal": clean(first("journal", "published_journal")),
        "abstract": clean_abstract(clean(work.get("abstract"))),
        "url": url,
        "doi": doi or None,
        "openalex_id": normalize_openalex_work_id(_text_of(work.get("openalex_id"))) or None,
        "semantic_scholar_id": _text_of(work.get("semantic_scholar_id")) or None,
        "semantic_scholar_corpus_id": _text_of(work.get("semantic_scholar_corpus_id")) or None,
        "pmid": normalize_pmid(_text_of(work.get("pmid"))),
        "pmcid": normalize_pmcid(_text_of(work.get("pmcid"))),
        "mag_id": normalize_mag_id(_text_of(work.get("mag_id"))),
        "year": _payload_year(work),
        "publication_date": publication_day(work),
        "cited_by_count": _int_of(first("num_citations", "cited_by_count")),
        "influential_citation_count": _int_of(work.get("influential_citation_count")),
        "work_type": _text_of(first("work_type", "type")) or None,
        "language": _text_of(work.get("language")) or None,
        "tldr": clean(work.get("tldr")),
        "source_id": doi or url or title or None,
        "fwci": _float_of(work.get("fwci")),
        "referenced_works_count": _int_of(work.get("referenced_works_count")),
        "institutions_count": _int_of(work.get("institutions_distinct_count")),
        "countries_count": _int_of(work.get("countries_distinct_count")),
        "is_retracted": work.get("is_retracted") if isinstance(work.get("is_retracted"), bool) else None,
        # A merge-mode caller that classified the row itself (Crossref's
        # supplement relation); persist's insert branch classifies on its own.
        "component_type": _text_of(work.get("component_type")) or None,
        "parent_paper_id": _text_of(work.get("parent_paper_id")) or None,
    }
    oa = work.get("open_access")
    if isinstance(oa, dict) and "is_oa" in oa:
        values["is_oa"] = 1 if oa.get("is_oa") else 0
        values["oa_status"] = _text_of(oa.get("oa_status")) or None
        values["oa_url"] = _text_of(oa.get("oa_url")) or None
    pct = work.get("cited_by_percentile")
    if isinstance(pct, dict):
        values["cited_by_percentile_min"] = _float_of(pct.get("min"))
        values["cited_by_percentile_max"] = _float_of(pct.get("max"))
    biblio = work.get("biblio")
    if isinstance(biblio, dict):
        for name in ("volume", "issue", "first_page", "last_page"):
            values[name] = _text_of(biblio.get(name)) or None
    for name in _JSON_COLUMNS:
        value = work.get(name)
        values[name] = value if isinstance(value, list) and value else None
    return values


def _canon_json(value: Any) -> str:
    import json

    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


def _is_blank(value: Any) -> bool:
    return value is None or (isinstance(value, str) and not value.strip())


def _merge_updates(
    current: Mapping[str, Any], values: Mapping[str, Any], *, authoritative: bool
) -> tuple[dict[str, Any], list[str]]:
    """THE merge rule: which columns of ``current`` the payload ``values`` change.

    Returns ``(updates, labels)``; ``labels`` names each change for Activity
    (``retraction_cleared`` for a cleared retraction). ``current`` is the stored
    row (``{}`` for a new one). Rules (ledger 106 step 5 design, merge table):

    - title: filled when blank; replaced only by a fuller title or over a
      placeholder (`paper_groups.better_title`);
    - doi, openalex_id and the fill columns: filled when blank, never replaced;
    - year, component, parent, source key: set while NULL;
    - citation counters: the larger value;
    - publication date: a real day fills a blank and replaces a stored year-only
      or 1 January fallback; an incoming 1 January only fills a blank;
    - OpenAlex-owned columns (open access, FWCI, percentiles, counts, keywords,
      SDGs, counts by year): an OpenAlex answer replaces, any other source fills;
    - retraction: a stated ``True`` sets it; a stated ``False`` clears it only
      from OpenAlex; a missing value never touches it;
    - a column the user edited by hand (`paper_updates.hand_edited_columns`) is
      never written.
    """
    from alma.core.paper_groups import better_title
    from alma.core.paper_updates import hand_edited_columns

    updates: dict[str, Any] = {}
    labels: list[str] = []
    hand_edited = hand_edited_columns(current)

    def put(column: str, value: Any, label: str | None = None) -> None:
        if column in hand_edited:
            return
        updates[column] = value
        labels.append(label or column)

    title = values.get("title")
    if title:
        stored = current.get("title")
        if _is_blank(stored):
            put("title", title)
        elif stored != title and better_title(stored, title) == title:
            put("title", title)
    for column in ("doi", "openalex_id", *_FILL_COLUMNS):
        value = values.get(column)
        if not _is_blank(value) and _is_blank(current.get(column)):
            put(column, value)
    for column in _FILL_NULL_COLUMNS:
        value = values.get(column)
        if not _is_blank(value) and current.get(column) is None:
            put(column, value)
    for column in _MAX_COLUMNS:
        value = values.get(column)
        if value is not None and int(value) > int(current.get(column) or 0):
            put(column, int(value))
    day = values.get("publication_date")
    if day:
        stored = _text_of(current.get("publication_date"))
        stored_is_fallback = len(stored) == 4 or stored.endswith("-01-01")
        if not stored or (stored_is_fallback and not day.endswith("-01-01") and stored != day):
            put("publication_date", day)
    for column in _OPENALEX_OWNED:
        value = values.get(column)
        if value is None:
            continue
        stored = current.get(column)
        if column in _JSON_COLUMNS:
            text = _canon_json(value)
            if authoritative:
                try:
                    import json

                    same = bool(_text_of(stored)) and _canon_json(json.loads(stored)) == text
                except (TypeError, ValueError):
                    same = False
                if not same:
                    put(column, text)
            elif _is_blank(stored) or _text_of(stored) in ("[]", "{}"):
                put(column, text)
            continue
        if authoritative:
            if stored != value:
                put(column, value)
        elif _is_blank(stored) or (column == "is_oa" and not stored and value):
            put(column, value)
    retracted = values.get("is_retracted")
    if retracted is True and current.get("is_retracted") != 1:
        put("is_retracted", 1)
    elif retracted is False and authoritative and current.get("is_retracted"):
        put("is_retracted", 0, "retraction_cleared")
    elif retracted is False and authoritative and current.get("is_retracted") is None:
        put("is_retracted", 0)
    return updates, labels


def _sidecar_payload(work: Mapping[str, Any]) -> dict[str, Any]:
    """The payload's sidecar lists for `upsert_work_sidecars` (a list only where the payload has one)."""

    def listed(name: str) -> list | None:
        value = work.get(name)
        return value if isinstance(value, list) else None

    # An author list with no OpenAlex author id (an S2 or import list) cannot
    # be stored as authorships; passing it would only clear the stored list.
    people = listed("authorships")
    if people is not None and not any(isinstance(a, dict) and a.get("openalex_id") for a in people):
        people = None
    return {
        "topics": listed("topics"),
        "institutions": listed("institutions"),
        "authorships": people,
        "referenced_works": listed("referenced_works"),
        "authorships_incomplete": work.get("authorships_incomplete"),
    }


def _merge_row(
    conn, paper_id: str, values: Mapping[str, Any], *, authoritative: bool
) -> list[str]:
    """Merge ``values`` into stored row ``paper_id``. Returns the change labels.

    An OpenAlex id another row already owns is not copied (a twin not merged
    yet; the group settle collapses it); a UNIQUE clash on any identifier
    retries once without the identifiers, so one row never stops a batch.
    """
    import sqlite3

    from alma.core.paper_updates import refresh_title_keys
    from alma.core.time import utcnow_iso

    row = conn.execute("SELECT * FROM papers WHERE id = ?", (paper_id,)).fetchone()
    if row is None:
        return []
    updates, labels = _merge_updates(dict(row), values, authoritative=authoritative)
    oa = updates.get("openalex_id")
    if oa and conn.execute(
        "SELECT 1 FROM papers WHERE openalex_id = ? AND id <> ?", (oa, paper_id)
    ).fetchone():
        updates.pop("openalex_id")
        labels.remove("openalex_id")
    if not updates:
        return []
    now = utcnow_iso()

    def write(changes: dict[str, Any]) -> None:
        sets = {**changes, "fetched_at": now, "updated_at": now}
        conn.execute(
            f"UPDATE papers SET {', '.join(f'{c} = ?' for c in sets)} WHERE id = ?",
            (*sets.values(), paper_id),
        )

    try:
        write(updates)
    except sqlite3.IntegrityError as exc:
        logger.warning("persist: identifier clash on paper %s (%s); writing without identifiers", paper_id, exc)
        for column in ("doi", "openalex_id", "semantic_scholar_id", "semantic_scholar_corpus_id"):
            if column in updates:
                updates.pop(column)
                labels.remove(column)
        if not updates:
            return []
        write(updates)
    if "title" in updates:
        refresh_title_keys(conn, [paper_id])  # the trigger cleared the dedup key
    return labels


def _insert_row(
    conn, values: Mapping[str, Any], *, tier: str, origin: str, membership: str,
    new_row: Mapping[str, Any],
) -> str:
    """Insert one new ``papers`` row: every column the payload states, in one statement."""
    import uuid

    from alma.core.paper_updates import refresh_title_keys
    from alma.core.time import utcnow_iso

    updates, _ = _merge_updates({}, values, authoritative=True)
    now = utcnow_iso()
    columns: dict[str, Any] = {
        "id": str(new_row.get("id") or uuid.uuid4()),
        **updates,
        "created_at": now,
        "updated_at": now,
        "fetched_at": now,
        **{k: v for k, v in new_row.items() if k != "id"},
        "status": membership,
        "added_from": origin,
        "ingest_tier": tier,
    }
    conn.execute(
        f"INSERT INTO papers ({', '.join(columns)}) VALUES ({', '.join('?' * len(columns))})",
        tuple(columns.values()),
    )
    refresh_title_keys(conn, [columns["id"]])  # the dedup title key, owner core.paper_updates
    return columns["id"]


class _BatchIndex:
    """Rows this persist call inserted, by identity key: a later twin in the batch lands on them."""

    def __init__(self) -> None:
        self._by: dict[tuple, str] = {}

    @staticmethod
    def _keys(values: Mapping[str, Any]) -> list[tuple]:
        from alma.core.utils import normalize_title_key

        keys: list[tuple] = []
        if values.get("openalex_id"):
            keys.append(("oa", str(values["openalex_id"]).upper()))
        if values.get("doi"):
            keys.append(("doi", str(values["doi"]).lower()))
        if values.get("semantic_scholar_id"):
            keys.append(("s2", str(values["semantic_scholar_id"])))
        if values.get("title") and values.get("year") is not None:
            keys.append(("title", int(values["year"]), normalize_title_key(values["title"])))
        return keys

    def find(self, values: Mapping[str, Any]) -> str | None:
        return next((self._by[k] for k in self._keys(values) if k in self._by), None)

    def add(self, values: Mapping[str, Any], paper_id: str) -> None:
        for key in self._keys(values):
            self._by.setdefault(key, paper_id)


_SWEEPS = __import__("threading").local()


def _schedule_sweep(conn, paper_ids: list[str], *, path: str, parent_job_id: str | None) -> None:
    """ONE hydration sweep for what this unit enqueued, after its commit, nested under the caller's job.

    Ids from every persist call of one write unit and one path accumulate; the
    coalesced callback takes them all. Dropped with the unit on a rollback
    (`db_write._deferred_rewind`); the durable ``pending`` ledger rows are then
    still swept by ``drain_pending_hydration_periodic``.
    """
    from alma.core.db_write import run_after_gate_release

    pending: dict = getattr(_SWEEPS, "pending", None) or {}
    _SWEEPS.pending = pending
    key = (path, parent_job_id)
    pending.setdefault(key, set()).update(paper_ids)

    def fire() -> None:
        ids = sorted(pending.pop(key, set()))
        if not ids:
            return
        try:
            from alma.services.corpus_rehydrate import schedule_pending_hydration_sweep

            schedule_pending_hydration_sweep(
                reason=f"ingest:{path}", target_paper_ids=ids, parent_job_id=parent_job_id
            )
        except Exception as exc:  # noqa: BLE001 — the drain sweeps the durable ledger rows
            logger.warning("ingest %s: hydration sweep not scheduled (%s); the drain will pick the rows up", path, exc)

    run_after_gate_release(fire, conn=conn, label=f"ingest:{path}", coalesce_key=f"ingest:{path}:{parent_job_id}")


def persist(
    conn,
    items: Sequence[IngestItem],
    *,
    tier: str,
    origin: str,
    path: str,
    parent_job_id: str | None = None,
    membership: str = "tracked",
    sweep: bool = True,
    upkeep: bool = True,
) -> PersistOutcome:
    """Store resolved papers: THE paper writer. DB only, inside the caller's write unit.

    For each item, in order:

    1. identity: a known ``paper_id`` (merge mode), else the dedup ladder
       (`library.find_existing_paper_ids`, once for the whole batch), else a row
       this call inserted for an earlier twin in the batch;
    2. write: a match is merged (`_merge_updates`, one rule per column); a new
       paper is inserted with every column its payload states, ``status =
       membership``, ``added_from = origin`` (never NULL) and ``ingest_tier =
       tier`` (an existing row keeps its tier and membership: promotion
       belongs to `core.paper_tiers`' owners);
    3. settle: component classification, group settle (`settle_new_paper_group`),
       then the sidecars through `openalex.client.upsert_work_sidecars` for a
       standalone root;
    4. upkeep: the root is enqueued for hydration (`enqueue_pending_hydration`,
       which skips LIGHT rows), and with ``sweep`` ONE target-scoped sweep is
       scheduled after the commit, carrying ``parent_job_id`` so Activity nests
       it under the caller's job. A caller that schedules its own single sweep
       for a long loop passes ``sweep=False``; the ledger rows stay durable.
       ``upkeep=False`` skips both: a row held for the user's review (a staged
       import) is not enriched until it is confirmed.

    Merge-mode items (``paper_id`` set) do steps 2 and the sidecars only.
    Every item ends ``inserted``, ``matched`` or ``skipped`` with a reason
    (``no_title``, ``paper_not_found``); nothing is dropped silently.

    Raises ``RuntimeError`` outside a write unit (`core.db_write`): persist
    never opens one and never touches the network.
    """
    from alma.application.library import find_existing_paper_ids
    from alma.core.components import resolve_component
    from alma.core.db_write import gate_held_by_current_thread
    from alma.core.paper_groups import classify_preprint_source, settle_new_paper_group
    from alma.core.paper_tiers import TIERS
    from alma.openalex.client import upsert_work_sidecars
    from alma.services.corpus_rehydrate import enqueue_pending_hydration

    if not gate_held_by_current_thread():
        raise RuntimeError(f"persist({path}) must run inside a write unit (core.db_write)")
    if tier not in TIERS:
        raise ValueError(f"unknown ingest tier {tier!r}; expected one of {TIERS}")
    if not str(origin or "").strip():
        raise ValueError("persist needs an origin: added_from is never NULL")
    if membership not in PERSIST_MEMBERSHIPS:
        raise ValueError(f"membership {membership!r} not in {sorted(PERSIST_MEMBERSHIPS)}")
    for item in items:
        if bad := set(item.new_row) - _NEW_ROW_COLUMNS:
            raise ValueError(f"new_row columns not allowed: {sorted(bad)}")

    outcome = PersistOutcome(path=path, parent_job_id=parent_job_id)
    prepared = [(item, _column_values(item.work)) for item in items]
    probes = [
        {k: values.get(k) for k in ("openalex_id", "doi", "title", "year", "semantic_scholar_id")}
        for item, values in prepared
        if item.paper_id is None and values.get("title")
    ]
    answers = iter(find_existing_paper_ids(conn, probes) if probes else [])
    batch = _BatchIndex()
    hydrate: list[str] = []
    for item, values in prepared:
        authoritative = item.source == "openalex"
        if item.paper_id is not None:
            exists = conn.execute("SELECT 1 FROM papers WHERE id = ?", (item.paper_id,)).fetchone()
            if exists is None:
                outcome.results.append(PersistResult(item.key, "skipped", reason="paper_not_found"))
                continue
            filled = _merge_row(conn, item.paper_id, values, authoritative=authoritative)
            _record_alias_openalex_id(conn, item.paper_id, values.get("openalex_id"), path=path)
            result = PersistResult(item.key, "matched", item.paper_id, item.paper_id, fields_filled=filled)
            if "doi" in filled:
                # A DOI the row did not have is a new identity: the row may be a second
                # record of a paper already stored under that DOI (two OpenAlex records,
                # one found by its MAG id; ledger 123). Settle it as a new row is settled.
                result.root_id = settle_new_paper_group(
                    conn, item.paper_id, doi=None, reason=f"merge_doi:{path}", is_new=True
                )
            # A row that just folded into its twin is inert: its sidecars would be orphans.
            if result.root_id in (None, item.paper_id):
                result.sidecars = _write_sidecars(conn, upsert_work_sidecars, item.paper_id, item.work, result)
            outcome.results.append(result)
            continue
        if not values.get("title"):
            outcome.results.append(PersistResult(item.key, "skipped", reason="no_title"))
            continue
        existing = next(answers) or batch.find(values)

        component_type, parent_paper_id = resolve_component(
            conn,
            doi=values.get("doi"),
            work_type=values.get("work_type"),
            relation_parent_doi=_text_of(item.work.get("relation_parent_doi") or item.work.get("parent_doi")) or None,
            title=values["title"],
        )
        values = {
            **values,
            "component_type": component_type,
            "parent_paper_id": parent_paper_id,
            "preprint_source": classify_preprint_source(
                values.get("doi"),
                preprint_source=_text_of(item.work.get("preprint_source")) or None,
                work_type=values.get("work_type"),
                journal=values.get("journal"),
            ),
        }
        if existing:
            paper_id = str(existing)
            result = PersistResult(item.key, "matched", paper_id,
                                   fields_filled=_merge_row(conn, paper_id, values, authoritative=authoritative))
        else:
            paper_id = _insert_row(conn, values, tier=tier, origin=origin, membership=membership,
                                   new_row=item.new_row)
            batch.add(values, paper_id)
            result = PersistResult(item.key, "inserted", paper_id)

        stored = conn.execute(
            "SELECT doi, component_type, parent_paper_id FROM papers WHERE id = ?", (paper_id,)
        ).fetchone()
        if stored is not None and stored["component_type"]:
            # A figure / SI / dataset: absorbed into its parent or kept as an orphan; no sidecars, no upkeep.
            result.component = True
            result.root_id = settle_new_paper_group(
                conn, paper_id, component_type=str(stored["component_type"]),
                parent_paper_id=str(stored["parent_paper_id"] or "").strip() or None,
                reason=f"ingest_component:{path}",
            )
            outcome.results.append(result)
            continue
        root = settle_new_paper_group(conn, paper_id, doi=None, reason=f"ingest:{path}", is_new=result.is_new)
        result.root_id = root
        if item.alias_dois:
            _record_alias_dois(conn, root, item.alias_dois, path=path)
        _record_alias_openalex_id(conn, root, values.get("openalex_id"), path=path)
        # A re-delivered preprint describes the preprint: its sidecars must not
        # replace those of the published root it resolved to.
        if root == paper_id:
            result.sidecars = _write_sidecars(conn, upsert_work_sidecars, paper_id, item.work, result)
        if upkeep:
            if authoritative and item.work.get("projection_complete"):
                _stamp_openalex_fetched(conn, root, path=path)
            if enqueue_pending_hydration(conn, root, auto_schedule=False):
                hydrate.append(root)
        outcome.results.append(result)
    outcome.hydration_ids = list(dict.fromkeys(hydrate))
    # Sidecar refusals are the guard working (mostly OpenAlex sibling records
    # of another version of the paper), so the batch reports them once, as a
    # count; each pair of ids is at debug in the sidecar writer.
    refused = outcome.totals()["sidecars_refused"]
    if refused:
        logger.info(
            "Refused sidecars of %d OpenAlex work(s) that are not their paper's work (%s)",
            refused,
            path,
        )
    if sweep and outcome.hydration_ids:
        _schedule_sweep(conn, outcome.hydration_ids, path=path, parent_job_id=parent_job_id)
    # A stored paper that already holds a vector: every co-author has a centroid
    # after this unit, whatever wrote the vector or the list earlier (118 row 21).
    # A new vector or author list refreshes through its own writer's hook.
    roots = [r.root_id for r in outcome.results if r.root_id and not r.component]
    if roots:
        from alma.application.author_backfill import refresh_centroids_after_write

        refresh_centroids_after_write(conn, roots, missing_only=True)
    return outcome


#: `paper_relations.relation` of a DOI the user asked for that the stored paper does not carry.
DOI_ALIAS_RELATION = "alias"


def _record_alias_dois(conn, root_id: str, dois: Sequence[str], *, path: str) -> int:
    """Keep each asked-for DOI that is not the root's own DOI as an alias of the root.

    The one place an alias is written. Stored as a same-work relation
    (`core.paper_groups.record_paper_relations`, DOI work stem), so the group
    settle treats a later row with that DOI as the same work, and the dedup
    ladder (`core.utils.resolve_existing_paper_ids`) answers a lookup by it
    with this root. A DOI equal to the root's own (any version) is skipped.
    """
    from alma.core.paper_groups import record_paper_relations
    from alma.core.utils import doi_work_stem

    row = conn.execute("SELECT doi FROM papers WHERE id = ?", (root_id,)).fetchone()
    own = doi_work_stem(row["doi"] if row else None)
    aliases = [
        (DOI_ALIAS_RELATION, doi)
        for doi in dict.fromkeys(str(d or "").strip() for d in dois)
        if doi and doi_work_stem(doi) and doi_work_stem(doi) != own
    ]
    if not aliases:
        return 0
    return record_paper_relations(conn, root_id, aliases, source=f"asked:{path}")


def _record_alias_openalex_id(conn, paper_id: str, openalex_id: str | None, *, path: str) -> int:
    """Keep a delivered OpenAlex record that is not the paper's own as an alias of the paper.

    OpenAlex holds several records of one work (the journal article and its
    arXiv, OSF or eLife version, each with its own W id). A record that landed
    on a paper naming another W id is a sibling of it: stored as a relation
    (`core.paper_groups.OPENALEX_ALIAS_RELATION`), so the dedup ladder
    (`core.utils.resolve_existing_paper_ids`) answers a later lookup by that W
    id with this paper. A paper with no W id, or the same one, records nothing.
    """
    from alma.core.paper_groups import OPENALEX_ALIAS_RELATION, record_paper_relations
    from alma.core.utils import bare_openalex_work_id

    delivered = bare_openalex_work_id(openalex_id).upper()
    row = conn.execute("SELECT openalex_id FROM papers WHERE id = ?", (paper_id,)).fetchone()
    own = bare_openalex_work_id(row["openalex_id"] if row else None).upper()
    if not delivered or not own or delivered == own:
        return 0
    return record_paper_relations(
        conn, paper_id, [(OPENALEX_ALIAS_RELATION, delivered)], source=f"delivered:{path}"
    )


def _unchanged_sidecars(conn, paper_id: str, payload: dict[str, Any]) -> None:
    """Drop from ``payload`` each non-empty list the paper already holds as is.

    A re-delivery of the same work then writes nothing (step 5 acceptance:
    repeat delivery = zero writes) and reports no filled field, so a hydration
    run can still say ``unchanged``. An author list is kept whenever the
    paper's list is marked cut (it may complete it).
    """
    from alma.core.paper_field_state import authorships_incomplete
    from alma.openalex.client import _work_id_to_int

    def stored(sql: str) -> set:
        return {row[0] for row in conn.execute(sql, (paper_id,)).fetchall()}

    topics = payload.get("topics")
    if topics and {str(t.get("term") or "").strip() for t in topics if isinstance(t, dict)} == stored(
        "SELECT term FROM publication_topics WHERE paper_id = ?"
    ):
        payload["topics"] = None
    insts = payload.get("institutions")
    if insts and {
        str(i.get("id") or "").strip() or str(i.get("name") or "").strip() for i in insts if isinstance(i, dict)
    } == stored(
        "SELECT CASE WHEN COALESCE(institution_id, '') <> '' THEN institution_id ELSE institution_name END "
        "FROM publication_institutions WHERE paper_id = ?"
    ):
        payload["institutions"] = None
    people = payload.get("authorships")
    if (
        people
        and payload.get("authorships_incomplete") is not True
        and not authorships_incomplete(conn, paper_id)
        and {
            normalize_openalex_id(str(a.get("openalex_id") or "")).lower()
            for a in people
            if isinstance(a, dict)
        }
        == {
            str(v).lower()
            for v in stored("SELECT openalex_id FROM publication_authors WHERE paper_id = ?")
        }
    ):
        payload["authorships"] = None
    refs = payload.get("referenced_works")
    if refs and {_work_id_to_int(str(r)) for r in refs} - {None} == stored(
        "SELECT referenced_work_id FROM publication_references WHERE paper_id = ?"
    ):
        payload["referenced_works"] = None


def _stamp_openalex_fetched(conn, paper_id: str, *, path: str) -> None:
    """Record the OpenAlex metadata of a FULL paper as fetched: the payload was the whole projection.

    Without this, `enqueue_pending_hydration` queued the very request whose
    answer was just stored (118 row #1), and Health counted the paper's gaps
    as pending work. Written only when the ledger does not already hold this
    lookup as fetched (a re-delivery writes nothing); LIGHT papers keep no
    ledger rows (`core.paper_tiers`).
    """
    from alma.services.corpus_rehydrate import (
        METADATA_PURPOSE,
        OPENALEX_SOURCE,
        OPENALEX_WORKS_FIELDS_KEY,
        _upsert_enrichment_status,
        openalex_lookup_key,
    )

    row = conn.execute("SELECT openalex_id, ingest_tier FROM papers WHERE id = ?", (paper_id,)).fetchone()
    if row is None or row["ingest_tier"] != "full" or not row["openalex_id"]:
        return
    lookup = openalex_lookup_key(str(row["openalex_id"]))
    stamped = conn.execute(
        "SELECT 1 FROM paper_enrichment_status WHERE paper_id = ? AND source = ? AND purpose = ? "
        "AND lookup_key = ? AND fields_key = ? AND status IN ('enriched', 'unchanged')",
        (paper_id, OPENALEX_SOURCE, METADATA_PURPOSE, lookup, OPENALEX_WORKS_FIELDS_KEY),
    ).fetchone()
    if not stamped:
        _upsert_enrichment_status(conn, paper_id=paper_id, lookup_key=lookup, status="enriched",
                                  reason=f"ingest:{path}")


def _write_sidecars(conn, writer, paper_id: str, work: Mapping[str, Any], result: PersistResult) -> dict[str, int]:
    """The payload's sidecars through the one sidecar writer; filled ones join ``fields_filled``."""
    from alma.openalex.client import normalize_openalex_work_id

    payload = _sidecar_payload(work)
    _unchanged_sidecars(conn, paper_id, payload)
    summary = writer(
        conn,
        paper_id,
        work_id=normalize_openalex_work_id(_text_of(work.get("openalex_id"))) or None,
        referenced_works_count=_int_of(work.get("referenced_works_count")),
        **payload,
    )
    for name, count in summary.items():
        if name != "refused" and int(count or 0) > 0:
            result.fields_filled.append(f"sidecars.{name}")
    if summary.get("refused"):
        result.reason = "sidecars_refused"
    return summary


def merge_into_paper(
    conn, paper_id: str, work: Mapping[str, Any], *, path: str, source: str = "openalex"
) -> PersistResult:
    """Merge one payload into a row the caller owns: :func:`persist` in merge mode.

    For hydration, enrichment and title resolution, which already know the
    paper and run its upkeep themselves. ``result.fields_filled`` names every
    column and sidecar that changed (empty: nothing new).
    """
    [result] = persist(
        conn, [IngestItem(work=work, key=paper_id, source=source, paper_id=paper_id)],
        tier="full", origin=path, path=path,
    ).results
    return result


def write_count(result: PersistResult) -> int:
    """Rows a result wrote: one ``papers`` update when a column changed, plus each sidecar row."""
    columns = any(not name.startswith("sidecars.") for name in result.fields_filled)
    return int(columns) + sum(int(v or 0) for k, v in result.sidecars.items() if k != "refused")
