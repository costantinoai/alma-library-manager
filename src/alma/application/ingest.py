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
from enum import Enum
from typing import Any, Generic, TypeVar

from alma.core.time import PartialDate, partial_date_from_text
from alma.core.utils import normalize_doi

T = TypeVar("T")

#: SPECTER2 vectors (S2 `embedding.specter_v2` and the local encoder) are 768-d.
SPECTER2_DIM = 768


class Presence(str, Enum):
    """What a source said about one field (see the module docstring)."""

    NOT_REQUESTED = "not_requested"
    ABSENT = "absent"
    PRESENT = "present"
    INCOMPLETE = "incomplete"


@dataclass(frozen=True)
class Provenance:
    """Where a field value came from: enough to re-ask the same question."""

    source: str  # "openalex", "semantic_scholar", "crossref", ...
    lookup: str  # the identifier asked for, e.g. "doi:10.1/x" or "W123"
    observed_at: str  # ISO UTC time of the answer


@dataclass(frozen=True)
class Field(Generic[T]):
    """One field of a record: its presence state, value and provenance."""

    state: Presence = Presence.NOT_REQUESTED
    value: T | None = None
    provenance: Provenance | None = None

    @property
    def is_final(self) -> bool:
        """True when the source settled the field (a value, or a real "none")."""
        return self.state in (Presence.PRESENT, Presence.ABSENT)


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


@dataclass
class PaperRecord:
    """What one source said about one paper, field by field.

    ``ids`` keeps every identifier exactly as delivered (normalised spelling
    only; a DOI version stem is a separate hypothesis, never a replacement).
    Citation counts are a provider observation with a time, not a max.
    """

    source: str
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
    open_access: Field[bool] = field(default_factory=Field)
    retracted: Field[bool] = field(default_factory=Field)
    vector: Field[Vector] = field(default_factory=Field)


# ── shared helpers ────────────────────────────────────────────────────────────
def _blank(value: Any) -> bool:
    return value is None or (isinstance(value, (str, list, tuple, dict)) and not value)


def _field(asked: bool, value: Any, prov: Provenance) -> Field[Any]:
    """PRESENT with a value, ABSENT when asked and empty, NOT_REQUESTED otherwise."""
    if not asked:
        return Field()
    if _blank(value):
        return Field(Presence.ABSENT, None, prov)
    return Field(Presence.PRESENT, value, prov)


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


def _top_level(projection: Iterable[str]) -> frozenset[str]:
    """``"authors.name"`` and ``"embedding.specter_v2"`` ask for ``authors`` / ``embedding``."""
    return frozenset(name.split(".", 1)[0] for name in projection)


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
        _decode_abstract,
        _normalize_openalex_author_id,
        _normalize_openalex_work_id,
    )

    asked = _top_level(projection)
    work_id = _normalize_openalex_work_id(str(raw.get("id") or ""))
    prov = Provenance("openalex", work_id or str(raw.get("doi") or ""), observed_at)
    rec = PaperRecord(source="openalex")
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
            _normalize_openalex_work_id(str(r)) for r in (raw.get("referenced_works") or []) if r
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
            Field(Presence.PRESENT, bool(oa["is_oa"]), prov)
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
    rec = PaperRecord(source="semantic_scholar")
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
    rec.venue = _field(
        "journal" in asked or "venue" in asked,
        (journal.get("name") or row.get("venue") or "").strip(),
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
    if "isOpenAccess" in asked and row.get("isOpenAccess") is not None:
        rec.open_access = Field(Presence.PRESENT, bool(row["isOpenAccess"]), prov)

    # Vector: a missing one is a late field (S2 adds vectors months after
    # publication), recorded ABSENT with its time so the group-2 flag is due later.
    if "embedding" in asked:
        vector = validated_vector(extract_specter2_vector(row), model=S2_SPECTER2_MODEL)
        rec.vector = (
            Field(Presence.PRESENT, vector, prov) if vector else Field(Presence.ABSENT, None, prov)
        )
    return rec
