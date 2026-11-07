"""The author record: one provider-neutral profile, read the same way from every source.

Ledger 106 step 6b, the owner's rule: one ingesting route, DRY and centralised.
Before, OpenAlex alone had about nine author fetchers with three converters, and
the same fact had two names (``affiliation`` / ``institution``, ``citedby`` /
``cited_by_count``). Now every author answer becomes an :class:`AuthorRecord`
here, with the per-field presence the paper record uses (``core/records.py``):
a field the projection did not ask for says nothing, an empty answer is a real
"none", and a value carries where it came from.

One reader per provider: :func:`author_from_openalex`, :func:`author_from_s2`
(ORCID follows with the hydration lane). Each declares what it reads
(``OPENALEX_AUTHOR_READ``, ``S2_AUTHOR_READ``); a test keeps the projection and
the reader in step, so a field added to a projection without a reader fails.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

from alma.core.records import Field, Presence, Provenance, _field, _top_level
from alma.core.utils import normalize_openalex_id, normalize_orcid

OPENALEX = "openalex"
SEMANTIC_SCHOLAR = "semantic_scholar"

#: THE OpenAlex author projection: every OpenAlex author request asks for this.
OPENALEX_AUTHOR_SELECT = ",".join([
    "id", "display_name", "orcid", "ids",
    "last_known_institutions",  # where they are now
    "affiliations",             # institution history, with years
    "works_count", "cited_by_count",
    "summary_stats",            # h_index, i10_index
    "topics",                   # research topics
    "x_concepts",               # older concept tags, used when topics are empty
    "counts_by_year",           # citations per year
])
#: Top-level OpenAlex author fields the reader turns into record fields.
OPENALEX_AUTHOR_READ = frozenset(OPENALEX_AUTHOR_SELECT.split(","))

#: S2 author fields the reader turns into record fields, and the ones it does
#: not carry, each with the reason.
S2_AUTHOR_READ = frozenset(
    {"authorId", "name", "affiliations", "homepage", "externalIds", "paperCount", "citationCount", "hIndex"}
)
S2_AUTHOR_NOT_CARRIED = {"url": "the S2 page URL; built from authorId when needed"}

#: Topic names kept per author (OpenAlex lists many, ranked).
MAX_TOPICS = 10


@dataclass(frozen=True)
class AuthorInstitution:
    """One institution: its name, and what the source adds (country, type, ROR, years)."""

    name: str
    country_code: str = ""
    type: str = ""
    ror: str = ""
    years: tuple[int, ...] = ()

    def as_json(self) -> dict[str, Any]:
        """The one stored shape of an institution (``authors.institutions`` items)."""
        return {"name": self.name, "country_code": self.country_code, "type": self.type, "years": list(self.years)}


@dataclass
class AuthorRecord:
    """One author as one source answered. ``ids`` are namespaced: openalex, orcid, s2, dblp."""

    source: str
    ids: dict[str, str]
    name: Field[str] = field(default_factory=Field)
    current_institutions: Field[tuple[AuthorInstitution, ...]] = field(default_factory=Field)
    institution_history: Field[tuple[AuthorInstitution, ...]] = field(default_factory=Field)
    works_count: Field[int] = field(default_factory=Field)
    cited_by: Field[int] = field(default_factory=Field)
    h_index: Field[int] = field(default_factory=Field)
    i10_index: Field[int] = field(default_factory=Field)
    topics: Field[tuple[str, ...]] = field(default_factory=Field)
    cited_by_year: Field[dict[int, int]] = field(default_factory=Field)
    homepage: Field[str] = field(default_factory=Field)

    @property
    def affiliation(self) -> str:
        """The current institution's name, "" when the source named none."""
        insts = self.current_institutions.value if self.current_institutions.state is Presence.PRESENT else ()
        return insts[0].name if insts else ""

    def value(self, name: str) -> Any:
        """A field's value when the source answered with one, else None."""
        f: Field[Any] = getattr(self, name)
        return f.value if f.state is Presence.PRESENT else None


def _int(value: Any) -> int | None:
    try:
        return int(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def _institution(raw: Any, *, years: Iterable[Any] = ()) -> AuthorInstitution | None:
    if not isinstance(raw, dict):
        return None
    name = str(raw.get("display_name") or "").strip()
    if not name:
        return None
    return AuthorInstitution(
        name=name,
        country_code=str(raw.get("country_code") or "").strip().upper(),
        type=str(raw.get("type") or "").strip(),
        ror=str(raw.get("ror") or "").strip(),
        years=tuple(sorted({y for y in (_int(v) for v in years) if y is not None}, reverse=True)),
    )


# ── OpenAlex ──────────────────────────────────────────────────────────────────
def author_from_openalex(
    raw: dict[str, Any], *, observed_at: str, projection: Iterable[str] = OPENALEX_AUTHOR_READ
) -> AuthorRecord:
    """An OpenAlex ``/authors`` row as an :class:`AuthorRecord`."""
    asked = _top_level(projection)
    aid = normalize_openalex_id(str(raw.get("id") or ""))
    prov = Provenance(OPENALEX, aid, observed_at)
    ids: dict[str, str] = {}
    if aid:
        ids[OPENALEX] = aid
    orcid = normalize_orcid(str(raw.get("orcid") or (raw.get("ids") or {}).get("orcid") or ""))
    if orcid:
        ids["orcid"] = orcid

    current = tuple(
        inst for inst in (_institution(i) for i in (raw.get("last_known_institutions") or [])) if inst
    )
    history = tuple(
        inst
        for inst in (
            _institution(a.get("institution"), years=a.get("years") or ())
            for a in (raw.get("affiliations") or [])
            if isinstance(a, dict)
        )
        if inst
    )
    stats = raw.get("summary_stats") if isinstance(raw.get("summary_stats"), dict) else {}
    topic_names = [
        str(t.get("display_name") or "").strip() for t in (raw.get("topics") or []) if isinstance(t, dict)
    ]
    if not any(topic_names):  # authors without topics still carry the older concept tags
        topic_names = [
            str(c.get("display_name") or "").strip() for c in (raw.get("x_concepts") or []) if isinstance(c, dict)
        ]
    topics = tuple(dict.fromkeys(n for n in topic_names if n))[:MAX_TOPICS]
    per_year = {
        y: int(c.get("cited_by_count") or 0)
        for c in (raw.get("counts_by_year") or [])
        if isinstance(c, dict) and (y := _int(c.get("year"))) is not None
    }

    def counter(name: str, value: Any) -> Field[int]:
        # A count is a real answer even when it is 0; only a missing one is "none".
        return _field(name in asked, _int(value), prov)

    return AuthorRecord(
        source=OPENALEX,
        ids=ids,
        name=_field("display_name" in asked, str(raw.get("display_name") or "").strip(), prov),
        current_institutions=_field("last_known_institutions" in asked, current, prov),
        institution_history=_field("affiliations" in asked, history, prov),
        works_count=counter("works_count", raw.get("works_count")),
        cited_by=counter("cited_by_count", raw.get("cited_by_count")),
        h_index=counter("summary_stats", stats.get("h_index")),
        i10_index=counter("summary_stats", stats.get("i10_index")),
        topics=_field("topics" in asked or "x_concepts" in asked, topics, prov),
        cited_by_year=_field("counts_by_year" in asked, per_year, prov),
    )


# ── Semantic Scholar ──────────────────────────────────────────────────────────
def author_from_s2(
    raw: dict[str, Any], *, observed_at: str, projection: Iterable[str] = S2_AUTHOR_READ
) -> AuthorRecord:
    """An S2 ``/author`` row (batch or search) as an :class:`AuthorRecord`."""
    asked = _top_level(projection)
    sid = str(raw.get("authorId") or "").strip()
    prov = Provenance(SEMANTIC_SCHOLAR, sid, observed_at)
    ids: dict[str, str] = {}
    if sid:
        ids["s2"] = sid
    external = raw.get("externalIds") if isinstance(raw.get("externalIds"), dict) else {}
    orcid = normalize_orcid(str(external.get("ORCID") or ""))
    if orcid:
        ids["orcid"] = orcid
    dblp = external.get("DBLP")
    dblp = dblp[0] if isinstance(dblp, list) and dblp else dblp
    if isinstance(dblp, str) and dblp.strip():
        ids["dblp"] = dblp.strip()
    current = tuple(
        AuthorInstitution(name=str(a).strip()) for a in (raw.get("affiliations") or []) if str(a or "").strip()
    )

    def counter(name: str) -> Field[int]:
        return _field(name in asked, _int(raw.get(name)), prov)

    return AuthorRecord(
        source=SEMANTIC_SCHOLAR,
        ids=ids,
        name=_field("name" in asked, str(raw.get("name") or "").strip(), prov),
        current_institutions=_field("affiliations" in asked, current, prov),
        works_count=counter("paperCount"),
        cited_by=counter("citationCount"),
        h_index=counter("hIndex"),
        homepage=_field("homepage" in asked, str(raw.get("homepage") or "").strip(), prov),
    )
