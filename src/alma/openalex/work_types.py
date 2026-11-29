"""Which OpenAlex work types ALMa ingests: the ONE owner of that decision.

Every OpenAlex ``/works`` request that LISTS works ALMa has not named yet (an
author's works, a journal's works, the works citing or related to a paper, a
discovery search) asks OpenAlex to return only these types, with the filter
built here (``type:a|b|c``, an OR within one filter). Filtering on the server
saves the calls a client-side filter would spend paging through works it then
drops: one followed author held 2,828 works of which 2,695 were ``dataset``
records (OpenAlex check, 2026-11-29). It also counts right: ``meta.count`` of a
filtered list is the number of works of an ingested type, not of every record.

Lookups of an item already named (by OpenAlex id, by DOI, or the title search
that resolves an imported paper) are not filtered: the user asked for that
work, whatever its type.

The vocabulary is OpenAlex's ``type`` field (help.openalex.org/data/work-types,
and ``api.openalex.org/types``, 25 values on 2026-11-29). It is not Crossref's:
``journal-article``, ``proceedings-article`` and ``posted-content`` never occur
in OpenAlex ``type``. A filter on a type OpenAlex does not know returns an
error (OpenAlex removed ``libguides`` on 2026-11-07 that way), so only the
included types go into a request.
"""

from __future__ import annotations

#: Work types ALMa ingests, in the order the filter lists them.
INGESTED_WORK_TYPES: tuple[str, ...] = (
    # Original research, usually in a journal (papers, brief communications,
    # technical notes, case reports).
    "article",
    # Review articles, systematic reviews and meta-analyses.
    "review",
    # An article on a preprint server (arXiv, bioRxiv, PsyArXiv...).
    "preprint",
    # Monographs and edited volumes.
    "book",
    # A chapter of a book, often original research.
    "book-chapter",
    # Technical reports and working papers.
    "report",
    # A full paper in conference proceedings.
    "conference-paper",
    # A peer-reviewed paper describing a dataset (not the dataset itself).
    "data-paper",
)

#: Work types ALMa does not ingest, each with the reason. Never sent to
#: OpenAlex (the filter names only what is kept); it documents the decision and
#: lets a test check that every OpenAlex type is classified exactly once.
EXCLUDED_WORK_TYPES: dict[str, str] = {
    "dataset": "the deposited data itself, not a paper",
    "software": "a code release, not a paper",
    "supplementary-materials": "a part of another paper",
    "peer-review": "a referee report on another paper",
    "paratext": "covers, tables of contents, front matter",
    "erratum": "a correction notice for another paper",
    "retraction": "a withdrawal notice for another paper",
    "editorial": "an opinion piece, not research",
    "letter": "a reply to a published paper",
    "book-review": "a review of one book",
    "conference-abstract": "an abstract without the paper",
    "dissertation": "a thesis; its papers arrive as articles",
    "reference-entry": "an encyclopedia or handbook entry",
    "standard": "a formal technical standard",
    "study-registration": "a preregistration or trial record",
    "software-paper": "a paper describing software (owner may revise)",
    "other": "news, obituaries, media, whole journal issues",
}


def ingested_work_type_filter() -> str:
    """The OpenAlex filter clause that keeps only `INGESTED_WORK_TYPES`."""
    return "type:" + "|".join(INGESTED_WORK_TYPES)


def with_ingested_work_types(filter_str: str | None = None) -> str:
    """Append the work-type clause to an OpenAlex ``filter`` value.

    ``filter_str`` is the caller's own clauses, comma-separated (AND); empty or
    ``None`` gives the type clause alone.
    """
    base = (filter_str or "").strip().strip(",")
    clause = ingested_work_type_filter()
    return f"{base},{clause}" if base else clause


def is_ingested_work_type(work_type: object) -> bool:
    """Whether a returned work's ``type`` is one ALMa ingests.

    A guard behind the server filter, not a second filter: a work that answers a
    filtered request already has an ingested type. A missing type passes, since
    there is nothing to judge it by.
    """
    value = str(work_type or "").strip().lower()
    return not value or value in INGESTED_WORK_TYPES
