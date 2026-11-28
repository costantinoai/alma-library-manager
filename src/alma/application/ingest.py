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

import math
from collections.abc import Iterable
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
from alma.core.utils import normalize_doi

T = TypeVar("T")

#: SPECTER2 vectors (S2 `embedding.specter_v2` and the local encoder) are 768-d.
SPECTER2_DIM = 768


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
    """A :class:`Vector`, or ``None`` when the values are not a usable SPECTER2 vector."""
    if raw is None:
        return None
    try:
        values = tuple(float(v) for v in raw)
    except (TypeError, ValueError):
        return None
    if len(values) != SPECTER2_DIM or not all(math.isfinite(v) for v in values):
        return None
    if not any(values):
        return None
    return Vector(values, model)


# ── OpenAlex ──────────────────────────────────────────────────────────────────
#: OpenAlex `select` fields the record reads, and the ones it does not carry
#: YET (with where they are stored today). `persist` (step 5) must carry every
#: one of the second set; the parity guard in `tests/test_ingest_records.py`
#: fails when a new projection field is added without a decision.
OPENALEX_READ = frozenset(
    {
        "id", "doi", "display_name", "publication_year", "publication_date", "abstract_inverted_index",
        "primary_location", "cited_by_count", "authorships", "topics", "type", "language", "open_access",
        "is_retracted", "referenced_works", "referenced_works_count", "concepts",
    }
)  # fmt: skip
#: Checked in code 2026-11-07 (grep of every writer).
OPENALEX_NOT_CARRIED_YET = {
    "keywords": "stored by application/paper_metadata.py and library/enrichment.py",
    "cited_by_percentile_year": "stored by paper_metadata as cited_by_percentile_min/max",
    "fwci": "stored by paper_metadata",
    "counts_by_year": "stored by paper_metadata and library/enrichment.py",
    "biblio": "volume/issue/pages, stored by paper_metadata and library/enrichment.py",
    "sustainable_development_goals": "fetched, stored nowhere (only openalex/client.py names it): decide in step 5",
    "institutions_distinct_count": "stored by paper_metadata as institutions_count",
    "countries_distinct_count": "stored by paper_metadata and library/enrichment.py as countries_count",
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
        _normalize_openalex_author_id,
        normalize_openalex_work_id,
    )

    asked = _top_level(projection)
    work_id = normalize_openalex_work_id(str(raw.get("id") or ""))
    prov = Provenance("openalex", work_id or str(raw.get("doi") or ""), observed_at)
    rec = PaperRecord(source="openalex", raw=raw)
    if work_id:
        rec.ids["openalex"] = work_id
    if doi := normalize_doi(raw.get("doi")):
        rec.ids["doi"] = doi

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
            if oa := _normalize_openalex_author_id(str(author.get("id") or "")):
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
    "CorpusId": "corpus_id",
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
            rec.ids[namespace] = (
                normalize_doi(str(value)) if namespace == "doi" else str(value).strip()
            )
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

    ids: dict[str, str] = {}
    for namespace, column in (
        ("doi", "doi"),
        ("openalex", "openalex_id"),
        ("s2", "semantic_scholar_id"),
        ("corpus_id", "semantic_scholar_corpus_id"),
    ):
        value = normalize_doi(text(column)) if namespace == "doi" else text(column)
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


#: S2 lookup forms in preference order (the S2 id first when known).
_S2_LOOKUPS = (
    ("s2", ""),
    ("doi", "DOI:"),
    ("arxiv", "ARXIV:"),
    ("pmid", "PMID:"),
    ("pmcid", "PMCID:"),
    ("corpus_id", "CorpusId:"),
)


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
    intents: list[PaperIntent], *, observed_at: str, title_search_budget: int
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
       explicit miss;
    4. the return edge: a DOI that S2 revealed and OpenAlex was not asked for
       goes to OpenAlex once (a visited set prevents cycles);
    5. title, last, never after a failed id lookup (retried, never replaced
       by a weaker title guess):

       a. S2 ``/paper/search/match`` (free) for an intent with a title that the
          id steps left with no record; a hit takes the return edge like step 4;
       b. OpenAlex ``/works?search`` (paid, while ``title_search_budget``
          lasts) for every intent that still has no OpenAlex record, including
          one S2 found without a DOI OpenAlex knows. It searches the intent's
          title, else the S2 record's. The budget is REQUIRED so no caller
          skips OpenAlex by accident: 0 records ``openalex:title skipped`` and
          a spent budget or a failed request records ``retryable``; either way
          the intent stays eligible for OpenAlex (`Resolution.status_for`),
          never ``not_found`` on S2's word alone.

    Cost per call, for ``n`` intents:

    - OpenAlex ids: up to 50 ids per ``/works`` request (one or two ids, or a
      drained credit budget, take the free singleton path), each batch miss
      re-asked once alone; the return edges add at most one such round each.
    - S2: one ``/paper/batch`` round per id form tried (the best id first, the
      next form only after an explicit miss, so at most six rounds), each round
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

    # 3: S2, best id first; the next alternate only after an explicit miss.
    tried: dict[int, int] = {}  # result index -> position in _S2_LOOKUPS already tried
    pending = list(range(len(results)))
    while pending:
        asks: dict[str, list[int]] = {}
        for idx in pending:
            ids = results[idx].intent.ids
            for pos in range(tried.get(idx, -1) + 1, len(_S2_LOOKUPS)):
                namespace, prefix = _S2_LOOKUPS[pos]
                if ids.get(namespace):
                    asks.setdefault(f"{prefix}{ids[namespace]}", []).append(idx)
                    tried[idx] = pos
                    break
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

    # 5: title, last, one request per intent (no batch endpoint exists).
    from alma.core.fetch_outcome import SourceRequestError

    # 5a: S2 title match (free) for what the id steps left with no record and no failed step.
    s2_match_projection = project_fields("paper.search.match").split(",")
    by_title = [
        r for r in results
        if r.intent.title.strip() and not r.records
        and not any(outcome == "retryable" for _, outcome in r.steps)
    ]
    for res in by_title:
        try:
            row = match_paper_by_title(res.intent.title)
            s2_state = "not_found"
        except SourceRequestError:
            row, s2_state = None, "retryable"
        if row is not None:
            doi = (row.get("externalIds") or {}).get("DOI")
            s2_state, _ = _title_candidate(res.intent, row.get("title"), row.get("year"), doi)
        res.steps.append(("s2:title", s2_state))
        if s2_state == "found":
            res.records.append(
                paper_from_s2(row, projection=s2_match_projection, observed_at=observed_at)
            )
    # 5b: the return edge for what the S2 title match found.
    return_edge(by_title)

    # 5c: OpenAlex title search (paid, within the budget) for every intent that
    # still has no OpenAlex record, including one S2 found by id or by title
    # without a DOI OpenAlex knows. Never after a failed id lookup (retried
    # instead); a failed S2 title match is no reason to skip the other source.
    budget = max(0, int(title_search_budget))
    for res in results:
        if has(res, "openalex") or any(
            outcome == "retryable" for step, outcome in res.steps if step != "s2:title"
        ):
            continue
        judge = _title_judge(res)
        if judge is None:
            continue
        if title_search_budget <= 0:
            res.steps.append(("openalex:title", "skipped"))  # caller pays for none
            continue
        if budget == 0:
            res.steps.append(("openalex:title", "retryable"))  # budget spent: never asked
            continue
        budget -= 1
        try:
            works = search_works_by_title(judge.title, per_page=5)
        except SourceRequestError as exc:
            res.steps.append(("openalex:title", "retryable"))
            if exc.rate_limited:
                budget = 0  # stop paying into 429s for the rest of this call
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
    return results
