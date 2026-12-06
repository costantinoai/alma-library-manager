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

import re
from collections.abc import Iterable
from urllib.parse import urlsplit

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


#: Ingested work types that the Feed and Discovery never propose, each with the
#: reason. A work of such a type still enters the corpus (an import, a saved
#: chapter, a reference) and still teaches taste once you save it; it is only
#: never offered to you as a new suggestion.
NOT_PROPOSED_WORK_TYPES: dict[str, str] = {
    "book-chapter": "a chapter of a book, not a paper to follow (Andrea 2026-12-06)",
}


def is_proposed_work_type(work_type: str | None) -> bool:
    """Whether the Feed and Discovery may offer a work of this OpenAlex type.

    Parameters
    ----------
    work_type : str or None
        The work's OpenAlex ``type``; None or empty when not known yet.

    Returns
    -------
    bool
        False only for a type in ``NOT_PROPOSED_WORK_TYPES``; an unknown type is
        proposed (it is judged again once hydration fills it).
    """
    return str(work_type or "").strip().lower() not in NOT_PROPOSED_WORK_TYPES


def proposed_work_type_sql(alias: str = "p") -> str:
    """SQL predicate twin of :func:`is_proposed_work_type` for a ``papers`` alias.

    Parameters
    ----------
    alias : str
        The ``papers`` table alias.

    Returns
    -------
    str
        The predicate, without a leading ``AND``.
    """
    names = ", ".join(f"'{name}'" for name in NOT_PROPOSED_WORK_TYPES)
    return f"LOWER(COALESCE({alias}.work_type, '')) NOT IN ({names})"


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


# A file name, not a paper title: an extension at the end, or a dotted name
# with no space ("fig2.png", "data.zip").
_FILE_EXTENSION = re.compile(r"\.(zip|tar|tar\.gz|gz|bz2|7z|rar|mat|csv|tsv|xlsx|xls|docx?|pptx?|txt)$")


def looks_like_file_title(title: object) -> bool:
    """Whether a listed work's title is a file name rather than a paper title."""
    t = str(title or "").strip().lower()
    if not t:
        return False
    return bool(_FILE_EXTENSION.search(t)) or ("." in t and " " not in t)


def is_osf_component(work: dict) -> bool:
    """An OSF project folder or file that OpenAlex lists as a ``preprint``.

    A real OSF preprint (PsyArXiv, OSF Preprints...) always carries a DOI that
    OSF mints (``10.31234``, ``10.31219``, ``10.17605``...). A record hosted on
    OSF with NO DOI is a project node: "Manuscript", "Supplementary",
    "04_analysis", "HopLab@KULeuven" (ledger 118, fresh rebuild 2026-11-30:
    235 such rows among 7,695 works of 62 followed authors).
    """
    if str(work.get("doi") or "").strip():
        return False
    location = work.get("primary_location") or {}
    host = (urlsplit(str(location.get("landing_page_url") or "")).hostname or "").lower()
    source = str(((location.get("source") or {}).get("display_name")) or "").strip().lower()
    return host == "osf.io" or host.endswith(".osf.io") or source.startswith("osf ")


def is_ingested_work(work: object) -> bool:
    """Whether a LISTED OpenAlex work is a paper ALMa ingests.

    The ONE client-side check behind the server's type filter, used by every
    path that lists works ALMa has not named: an ingested type, a title that is
    not a file name, and not an OSF project component.
    """
    if not isinstance(work, dict):
        return False
    return (
        is_ingested_work_type(work.get("type"))
        and not looks_like_file_title(work.get("display_name") or work.get("title"))
        and not is_osf_component(work)
    )


def keep_ingested_works(works: Iterable[object] | None) -> list[dict]:
    """The listed works that pass `is_ingested_work`, in order."""
    return [w for w in (works or []) if is_ingested_work(w)]  # type: ignore[misc]
