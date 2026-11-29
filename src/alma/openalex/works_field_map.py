"""Where every field of the OpenAlex works projection lands (ledger 106 step 3).

Purpose: the contract the single ingest ``persist`` (ledger 106 step 5) must
honour. ALMa asks OpenAlex for ``_WORKS_SELECT_FIELDS`` on every works fetch
(`openalex/client.py`); each top-level field it pays for is either STORED
somewhere or DISCARDED with a written reason. Nothing is fetched to be thrown
away silently.

``WORKS_FIELD_MAP`` maps each selected field to one or more landings, each a
``(kind, target)`` pair:

- ``("column", "papers.<col>")``: a scalar or JSON column on ``papers``;
- ``("sidecar", "<table>")``: a per-paper side table (``publication_*``);
- ``("record", "<PaperRecord attribute>")``: carried only in the ingest record
  (``application/ingest.py``), not stored;
- ``("discard", "<reason>")``: fetched on purpose and dropped, with the reason.

The map is held by the code that stores every work: the normaliser
``openalex/client.py::_normalize_work`` (raw work → normalized dict), THE
paper writer ``application/ingest.py::persist`` (columns through
``_column_values`` / ``_merge_updates``) and the sidecar writer
``openalex/client.py::upsert_work_sidecars``. The comment on each entry names
the function that reads the field. ``tests/test_ingest_works_projection_parity.py``
runs every writer path on a full work and checks each landing.

How to add a field:

1. Add it to ``_WORKS_SELECT_FIELDS`` in ``openalex/client.py``.
2. Add an entry here naming where it lands (and the reading function), or a
   ``discard`` with the reason.
3. If a writer does not store it yet, list it under that writer in the test's
   ``PENDING``; the parity test fails until both are done.
"""

from __future__ import annotations

from typing import Literal

LandingKind = Literal["column", "sidecar", "record", "discard"]
Landing = tuple[LandingKind, str]

#: Every top-level field of ``_WORKS_SELECT_FIELDS`` → where its value lands.
WORKS_FIELD_MAP: dict[str, tuple[Landing, ...]] = {
    # _normalize_work "openalex_id" → ingest._merge_updates set_if_empty("openalex_id")
    "id": (("column", "papers.openalex_id"),),
    # _normalize_work _normalize_doi → ingest._merge_updates set_if_empty("doi")
    "doi": (("column", "papers.doi"),),
    # _normalize_work "title" → ingest._merge_updates set_if_empty("title")
    "display_name": (("column", "papers.title"),),
    # _normalize_work "year" → ingest._merge_updates (year when NULL)
    "publication_year": (("column", "papers.year"),),
    # _normalize_work "publication_date" → ingest._merge_updates (date, precision upgrade)
    "publication_date": (("column", "papers.publication_date"),),
    # _normalize_work _decode_abstract → ingest._merge_updates set_if_empty("abstract")
    "abstract_inverted_index": (("column", "papers.abstract"),),
    # _normalize_work: source.display_name → "journal", landing_page_url/pdf_url → "pub_url";
    # ingest._merge_updates set_if_empty("journal"/"url")
    "primary_location": (("column", "papers.journal"), ("column", "papers.url")),
    # _normalize_work "num_citations" → ingest._merge_updates (cited_by_count, max)
    "cited_by_count": (("column", "papers.cited_by_count"),),
    # _normalize_work: flat "authors", structured "authorships", flattened "institutions";
    # ingest._merge_updates set_if_empty("authors"); upsert_work_sidecars
    # (_upsert_authorships, _upsert_institutions)
    "authorships": (
        ("column", "papers.authors"),
        ("sidecar", "publication_authors"),
        ("sidecar", "publication_institutions"),
    ),
    # _normalize_work "topics" (term/score/domain/field/subfield) → upsert_work_sidecars _upsert_topics
    "topics": (("sidecar", "publication_topics"),),
    # _normalize_work: legacy fallback, read ONLY when `topics` is empty; its terms
    # then land the same way → upsert_work_sidecars _upsert_topics
    "concepts": (("sidecar", "publication_topics"),),
    # _normalize_work "type" → ingest._merge_updates set_if_empty("work_type")
    "type": (("column", "papers.work_type"),),
    # _normalize_work "language" → ingest._merge_updates set_if_empty("language")
    "language": (("column", "papers.language"),),
    # _normalize_work "open_access" ({} when absent) → ingest._merge_updates is_oa/oa_status/oa_url
    "open_access": (
        ("column", "papers.is_oa"),
        ("column", "papers.oa_status"),
        ("column", "papers.oa_url"),
    ),
    # _normalize_work "is_retracted" (None when absent) → ingest._merge_updates is_retracted
    "is_retracted": (("column", "papers.is_retracted"),),
    # _normalize_work "cited_by_percentile" {min,max} → ingest._merge_updates
    "cited_by_percentile_year": (
        ("column", "papers.cited_by_percentile_min"),
        ("column", "papers.cited_by_percentile_max"),
    ),
    # _normalize_work "fwci" → ingest._merge_updates set_if_diff("fwci")
    "fwci": (("column", "papers.fwci"),),
    # _normalize_work "counts_by_year" → ingest._merge_updates (JSON column)
    "counts_by_year": (("column", "papers.counts_by_year"),),
    # _normalize_work "keywords" (list of strings) → ingest._merge_updates (JSON column)
    "keywords": (("column", "papers.keywords"),),
    # _normalize_work "referenced_works" (W ids) → upsert_work_sidecars _upsert_referenced_works
    "referenced_works": (("sidecar", "publication_references"),),
    # _normalize_work "referenced_works_count" → ingest._merge_updates set_if_diff
    "referenced_works_count": (("column", "papers.referenced_works_count"),),
    # _normalize_work "biblio" → ingest._merge_updates volume/issue/first_page/last_page
    "biblio": (
        ("column", "papers.volume"),
        ("column", "papers.issue"),
        ("column", "papers.first_page"),
        ("column", "papers.last_page"),
    ),
    # _normalize_work "sdgs" (display_name + score) → ingest._merge_updates (JSON column)
    "sustainable_development_goals": (("column", "papers.sdgs"),),
    # _normalize_work "institutions_distinct_count" → ingest._merge_updates institutions_count
    "institutions_distinct_count": (("column", "papers.institutions_count"),),
    # _normalize_work "countries_distinct_count" → ingest._merge_updates countries_count
    "countries_distinct_count": (("column", "papers.countries_count"),),
    # openalex_external_ids (pmid / pmcid / mag) → _normalize_work "pmid"/"pmcid"/"mag_id"
    # → ingest._merge_updates set_if_empty; paper_from_openalex → record ids, which
    # resolve_identities sends to the S2 batch (118 row 32). ids.doi / ids.openalex
    # repeat the top-level doi / id.
    "ids": (
        ("column", "papers.pmid"),
        ("column", "papers.pmcid"),
        ("column", "papers.mag_id"),
        ("record", "ids"),
    ),
}


def landings(field: str, kind: LandingKind) -> list[str]:
    """The targets of one kind that ``field`` lands in (empty when none)."""
    return [target for k, target in WORKS_FIELD_MAP.get(field, ()) if k == kind]
