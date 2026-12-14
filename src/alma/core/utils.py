"""Core utility functions for paper processing.

This module centralizes common operations to avoid duplication across
the codebase, particularly for text normalization and data transformations.
"""

import html
import json
import logging
import re
import sqlite3
import unicodedata
import urllib.parse
import uuid
from collections.abc import Iterable, Iterator, Sequence
from typing import TypeVar

from alma.core.sql_helpers import is_missing_table
from alma.core.time import utcnow as utcnow
from alma.core.time import utcnow_iso as utcnow_iso

logger = logging.getLogger(__name__)

T = TypeVar("T")


def generate_paper_id() -> str:
    """Generate a new UUID for a paper."""
    return str(uuid.uuid4())


def normalize_id_list(values: list[str] | tuple[str, ...] | None) -> list[str]:
    """Return stable, non-empty string IDs while preserving input order."""
    if not values:
        return []
    return list(
        dict.fromkeys(str(value).strip() for value in values if str(value).strip())
    )


def normalize_text(value: str) -> str:
    """Normalize text for comparison: lowercase, strip non-alphanumeric, collapse whitespace.

    Useful for fuzzy title matching, name comparisons, and deduplication.
    """
    return " ".join(re.sub(r"[^a-z0-9]+", " ", (value or "").lower()).split())


def lower_collapsed(value: object) -> str:
    """Lower-case text with every whitespace run collapsed to one space.

    Unlike :func:`normalize_text` it keeps punctuation, so it compares names,
    venues and identifiers as written. ``None`` reads as the empty string.
    """
    return " ".join(str(value or "").lower().split())


# Dotless-ı (U+0131) immediately followed by a combining mark (U+0300–U+036F).
# This is the signature of a precomposed letter (e.g. `í`) that leaked through a
# LaTeX-aware export as a dotless-ı plus a separate combining accent.
_DOTLESS_I_PLUS_COMBINING_RE = re.compile("ı([̀-ͯ])")


def repair_display_text(value: str | None) -> str:
    """Repair LaTeX-leaked dotless-ı + combining marks, then NFC-normalize.

    The durable, write-time twin of the frontend ``repairDisplayText`` (applied
    at the API-client boundary). When a name/title passes through a LaTeX-aware
    pipeline, a precomposed letter such as ``í`` can leak as a dotless-ı
    (U+0131) followed by a combining acute (U+0301), which renders as ``ı́``.
    We restore the dotted ``i`` so the combining mark composes, then NFC-
    normalize to the precomposed form.

    Lossless: diacritics are preserved (re-composed), never stripped — a no-op
    on clean or empty text. Apply at the persistence chokepoints (author names,
    paper titles, journals, author lists, abstracts) so the DB stores clean
    text. Distinct from the deliberately lossy comparison helpers
    :func:`normalize_text` / :func:`normalize_title_key` — do NOT use those for
    durable writes.
    """
    if not value:
        return value or ""
    return unicodedata.normalize("NFC", _DOTLESS_I_PLUS_COMBINING_RE.sub("i\\1", value))


# A real HTML/XML tag: ``<`` then an (optionally closing) ASCII-letter-led name.
# The letter requirement is the safety margin — it refuses to match a
# mathematical ``<`` / ``>`` (``p < 0.05``, ``N > 30``) as a tag, so scientific
# titles with inequalities survive untouched.
_HTML_TAG_RE = re.compile(r"</?[a-zA-Z][^<>]*>")


def strip_html(value: str | None) -> str:
    """Remove HTML/XML markup + decode entities from a display string.

    Source titles for figures / supporting-info arrive wrapped in markup
    (``<p>Cytochrome oxidase…</p>``, ``using <i>N</i> = 6``). This decodes
    entities (``&amp;`` → ``&``), drops letter-led tags (replacing each with a
    space so words don't fuse: ``a<br>b`` → ``a b``), and collapses the
    resulting whitespace.

    A NO-OP on clean text: when the value has no ``<`` and no ``&`` it is
    returned verbatim (so clean multi-paragraph abstracts keep their
    whitespace). Mathematical ``<`` / ``>`` is preserved (see ``_HTML_TAG_RE``).
    """
    if not value or ("<" not in value and "&" not in value):
        return value or ""
    text = html.unescape(value)
    text = _HTML_TAG_RE.sub(" ", text)
    text = re.sub(r"\s+", " ", text).strip()
    # A tag sitting between a word and its punctuation (`differs</i>.`) leaves a
    # stray space (`differs .`); pull punctuation back onto the word.
    return re.sub(r"\s+([.,;:!?])", r"\1", text)


def clean_display_text(value: str | None) -> str:
    """Write-time cleaner for display fields: ``strip_html`` then diacritic repair.

    The canonical composition applied at every paper/author persistence
    chokepoint for title/journal/abstract-style fields — see
    :func:`strip_html` and :func:`repair_display_text`.
    """
    return repair_display_text(strip_html(value))


#: A leading section label: "Abstract" followed by punctuation, or by a new
#: sentence (a capital letter). "Abstract reasoning ..." and "Abstracts of ..."
#: are text, not a label, and stay.
_ABSTRACT_LABEL_RE = re.compile(r"^\s*(?i:abstract)(?:\s*[:.\-\u2013\u2014]+\s*|\s+(?=[A-Z]))(?=\S)")


def clean_abstract(value: str | None) -> str:
    """An abstract without its leading "Abstract" label (``"Abstract: The brain"`` -> ``"The brain"``).

    The one rule for abstract text: the paper writer applies it at ingest
    (`application.ingest`), and the one-time operation
    (`services.abstract_cleanup`) applies it to stored abstracts.
    """
    return _ABSTRACT_LABEL_RE.sub("", value or "", count=1)


_TITLE_KEY_NOISE_RE = re.compile(r"[^a-z0-9]+")


def normalize_title_key(title: str | None) -> str:
    """Deduplication key for paper titles.

    Lowercases, folds accents and strips everything that is not a letter or a
    digit, in any script. Deliberately lossy: the intended use is catching the
    same work indexed twice. Real distinct papers with coincidentally identical
    keys must disambiguate by year and authors.
    """
    if not title:
        return ""
    if title.isascii():
        return _TITLE_KEY_NOISE_RE.sub("", title.strip().lower())
    folded = unicodedata.normalize("NFKD", title).casefold()
    return "".join(ch for ch in folded if ch.isalnum())


def candidate_paper_id(item: dict) -> str:
    """THE local ``papers.id`` of a candidate dict. One spelling, one owner.

    Retrieval lanes key their candidates on ``paper_id``; rows read straight
    out of ``papers`` (Home, Feed) carry ``id``. Both are the same fact, so
    every reader must accept both — and before this existed they did not.
    ``discovery.scoring.resolve_candidate_topics`` read ``id`` alone, so for
    every lane-built candidate the stored ``publication_topics`` lookup was
    skipped and scoring silently fell through to title-word tokens. Those
    tokens ("eeg-based", "valence") never match the preference profile, whose
    keys are OpenAlex topic names, so ``topic_score`` was the "no overlap"
    constant 0.5 on every candidate of every deck from 2026-07 to 2026-09 —
    while ``topic`` carried the joint-largest family weight. Measured on the
    dev corpus: 2290 of 2290 snapshots at exactly 0.500.

    ``paper_id`` wins when both are present: an externally-sourced candidate
    can carry a provider's own ``id`` (an OpenAlex work id), and using that to
    query a local table by primary key silently matches nothing.
    """

    return str(item.get("paper_id") or item.get("id") or "").strip()


def json_loads(value: object, *, dict_only: bool = False) -> object:
    """Parse a stored JSON column; a value that does not parse reads as empty.

    The one reader of a stored JSON column. A dict or list passes through
    unchanged (the column was already decoded); ``None``, a blank string or
    any other type reads as empty. A string that does not parse is logged as
    a warning naming the value, so a corrupt row shows up in the log instead
    of reading silently as empty.

    Parameters
    ----------
    value : object
        The stored value: JSON text, an already decoded dict or list, or None.
    dict_only : bool
        When True, empty is ``{}`` and any parsed value that is not a dict
        reads as ``{}``; when False (default), empty is ``None``.

    Returns
    -------
    object
        The parsed value, or the empty value described above.
    """
    empty: object = {} if dict_only else None
    if isinstance(value, (dict, list)):
        parsed: object = value
    elif isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
        except ValueError:
            logger.warning("Stored JSON value does not parse; read as empty: %.80r", value)
            return empty
    else:
        return empty
    # A caller that needs a mapping gets one, whatever the column held.
    if dict_only and not isinstance(parsed, dict):
        return empty
    return parsed


def json_dumps_safe(value: object) -> str:
    """JSON text of *value* (non-JSON types as ``str``); the ``str`` of it as JSON if that fails."""
    try:
        return json.dumps(value, ensure_ascii=False, default=str)
    except (TypeError, ValueError):
        # Non-string keys or a circular structure: the documented str form.
        return json.dumps(str(value), ensure_ascii=False)


def json_dumps_sorted(value: object) -> str:
    """JSON text with sorted keys, so equal payloads compare equal as text."""
    return json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)


def int_or_none(value: object) -> int | None:
    """``int(value)``, or None when it cannot be read as a whole number.

    A blank string, None, or text such as ``"3.5"`` reads as None; a float is
    truncated as ``int`` does.
    """
    try:
        return int(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None


def float_or_none(value: object) -> float | None:
    """``float(value)``, or None when it cannot be read as a number."""
    try:
        return float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None


def is_blank(value: object) -> bool:
    """True for None, a whitespace-only string, or an empty list/tuple/set/dict."""
    if value is None:
        return True
    if isinstance(value, str):
        return not value.strip()
    if isinstance(value, (list, tuple, set, dict)):
        return len(value) == 0
    return False


def candidate_dedup_key(item: dict) -> str:
    """Canonical in-memory dedup key for a candidate / paper dict (D-7).

    One identity function shared by the retrieval merge (``source_search``) and
    the local skip-set (``engine``), which previously hand-rolled three
    divergent variants (DOI→title→URL vs DOI→URL→title, neither using
    ``openalex_id`` or year) — so the same paper keyed differently across them
    and dedup silently missed. Priority, strongest identity first:

        canonical_doi → doi → openalex_id → (year + normalized title) → url → title

    Callers that compare against this MUST supply the same fields (e.g. the
    local skip-set selects ``openalex_id`` and ``year``, not just title/url/doi).
    Returns a prefixed key; ``"url:"`` / ``"title:"`` (empty suffix) signal an
    identity-less item the caller should drop.
    """
    canonical_doi = normalize_doi((item.get("canonical_doi") or "").strip())
    if canonical_doi:
        return f"doi:{canonical_doi.lower()}"
    doi = normalize_doi((item.get("doi") or "").strip())
    if doi:
        return f"doi:{doi.lower()}"
    openalex_id = str(item.get("openalex_id") or "").strip()
    if openalex_id:
        return f"openalex:{openalex_id.rsplit('/', 1)[-1].lower()}"
    title_key = normalize_title_key(item.get("title"))
    year = item.get("year")
    if title_key and year not in (None, ""):
        return f"yt:{year}:{title_key}"
    url = str(item.get("url") or "").strip().lower()
    if url:
        return f"url:{url}"
    title = str(item.get("title") or "").strip().lower()
    return f"title:{title}"


def strong_identifiers_conflict(
    *,
    incoming_doi: str | None = None,
    incoming_openalex_id: str | None = None,
    candidate_doi: str | None = None,
    candidate_openalex_id: str | None = None,
) -> bool:
    """True when two records each carry a strong identifier that DISAGREES.

    A "strong identifier" is an OpenAlex id or a (normalized) DOI. When the
    incoming record and a candidate row BOTH carry one and they differ, the two
    are provably different works — a title-based match must never merge them
    (e.g. a Zenodo software DOI and a journal DOI sharing one title/year, or a
    title-only re-import with DOI X folding into a same-title row with DOI Y).
    Absence or agreement on either identifier is not a conflict.

    This is the single guard shared by ``resolve_existing_paper_id``'s title/year
    branch and the importer's year-less exact-title fallback so the rule lives in
    exactly one place (DRY).
    """
    # Two versions of one work carry two DOIs and that says nothing against them.
    stem_in = doi_work_stem(incoming_doi)
    if stem_in and stem_in == doi_work_stem(candidate_doi):
        return False
    oa_in = bare_openalex_work_id(incoming_openalex_id)
    oa_cand = bare_openalex_work_id(candidate_openalex_id)
    if oa_in and oa_cand and oa_in != oa_cand:
        return True
    doi_in = normalize_doi(incoming_doi)
    doi_cand = normalize_doi(candidate_doi)
    if doi_in and doi_cand and doi_in.lower() != doi_cand.lower():
        return True
    return False


def logical_dup_signature(title: str | None, year: object | None) -> str | None:
    """Read-time collapse key for "the same paper shown twice" (year + title).

    Returns ``"<normalized-title>::<year>"`` or ``None`` when the title is
    unusable. Feed and Discovery use this to fold the ``duplicate_identity``
    rows the user saw (two paper rows for one work) into one card at read time —
    a safety net that hides the visible dupe immediately, before the background
    ``collapse_duplicate_identity`` op merges the rows. Callers MUST additionally
    gate on :func:`strong_identifiers_conflict` so two rows with DIFFERENT
    non-empty DOIs / openalex_ids (provably distinct works that merely share a
    title/year) are never folded.
    """
    nk = normalize_title_key(title)
    if not nk:
        return None
    y = ""
    if year is not None and str(year).strip() != "":
        try:
            y = str(int(year))
        except (TypeError, ValueError):
            y = str(year).strip()
    return f"{nk}::{y}"


#: A title key shorter than this ("Introduction", "Theory of mind") names many works.
MIN_IDENTIFYING_TITLE_CHARS = 20
#: Title keys this short are words, not titles: "Introduction", "Preface".
GENERIC_TITLE_CHARS = 12


def bare_openalex_work_id(value: str | None, *, keep_other_ids: bool = False) -> str:
    """``W123`` from any spelling of an OpenAlex work id. ``""`` for nothing.

    Parameters
    ----------
    value : str or None
        A work id, bare (``W123``) or as a URL (``https://openalex.org/W123``).
    keep_other_ids : bool
        When the last path segment is not a work id (it does not start with
        ``W``), return the whole trimmed value instead of that segment, so an
        identifier of another kind (a DOI in the field) is kept intact.
        Off by default.

    Returns
    -------
    str
        The bare work id, or with ``keep_other_ids`` the trimmed value when it
        names no work.
    """
    text = str(value or "").strip().rstrip("/")
    bare = text.rsplit("/", 1)[-1]
    # A value whose last segment is no work id stays whole when asked.
    if keep_other_ids and not bare.upper().startswith("W"):
        return text
    return bare


def resolve_existing_paper_id(
    conn: sqlite3.Connection,
    *,
    openalex_id: str | None = None,
    doi: str | None = None,
    title: str | None = None,
    year: int | None = None,
    exclude_id: str | None = None,
    status: str | None = None,
) -> str | None:
    """Return the `papers.id` of an existing row matching the canonical triple.

    The triple, tried in priority order:
      1. exact ``openalex_id``
      2. case-insensitive ``doi``
      3. ``(year, normalize_title_key(title))``

    The DOI is normalized via ``normalize_doi`` before lookup. Callers
    that already hold a normalized DOI can pass it through — a second
    normalization is idempotent. Returns ``None`` when no row matches;
    the caller is expected to insert one.

    One-item form of :func:`resolve_existing_paper_ids`, which owns the rule:
    the two can never drift apart.
    """
    probe = {"openalex_id": openalex_id, "doi": doi, "title": title, "year": year}
    return resolve_existing_paper_ids(conn, [probe], exclude_id=exclude_id, status=status)[0]


#: Upper bound on bound parameters per ``IN (...)`` query (SQLite allows 32766).
_RESOLVE_CHUNK = 400


def ordered_pair(first: str, second: str) -> tuple[str, str]:
    """The two ids in sorted order, so a pair reads the same in either direction."""
    return (first, second) if first <= second else (second, first)


def sqlite_lower(value: str) -> str:
    """What SQLite's built-in ``lower()`` returns: ASCII letters only are folded."""
    return value.translate(_ASCII_LOWER)


_ASCII_LOWER = str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz")


def chunked(values: Sequence[T], size: int = _RESOLVE_CHUNK) -> Iterator[Sequence[T]]:
    """Consecutive slices of ``values`` of at most ``size`` items, in order.

    The one list chunker, used to keep SQL ``IN (...)`` lists and API batch
    requests under their size limits.
    """
    # A size below one would never advance through the list.
    if size < 1:
        raise ValueError(f"chunk size must be at least 1, got {size}")
    for start in range(0, len(values), size):
        yield values[start : start + size]


def _aliased_papers(
    conn: sqlite3.Connection,
    relation: str,
    keys: Iterable[str | None],
    filters: list[str],
    filter_params: list[str],
) -> dict[str, str]:
    """``{key: paper id}`` of each key stored as ``relation`` in ``paper_relations``; the oldest wins."""
    wanted = sorted({key for key in keys if key})
    found: dict[str, str] = {}
    alias_filter = "".join(f" AND p.{clause}" for clause in filters)
    for chunk in chunked(wanted):
        try:
            rows = conn.execute(
                f"SELECT r.related_doi, p.id FROM paper_relations r JOIN papers p ON p.id = r.paper_id "
                f"WHERE r.relation = ? AND r.related_doi IN ({','.join('?' * len(chunk))})"
                f"{alias_filter} ORDER BY r.created_at, p.rowid",
                (relation, *chunk, *filter_params),
            ).fetchall()
        except sqlite3.OperationalError as exc:
            # A database without the relations table has no relations; any
            # other store error raises.
            if not is_missing_table(exc):
                raise
            break
        for row in rows:
            found.setdefault(str(row[0]), str(row[1]))
    return found


def resolve_existing_paper_ids(
    conn: sqlite3.Connection,
    items: list[dict],
    *,
    exclude_id: str | None = None,
    status: str | None = None,
) -> list[str | None]:
    """Resolve many candidates against ``papers`` with a constant number of queries.

    Each item is a mapping with any of ``openalex_id``, ``doi``, ``title``,
    ``year``. The answer for each item is exactly what the canonical triple
    gives for it alone (see :func:`resolve_existing_paper_id`):

    1. OpenAlex id, bare or URL spelling (the bare spelling wins when a
       database holds both); then an OpenAlex id kept as an alias of a paper
       (``paper_relations.relation = 'openalex_alias'``: another OpenAlex
       record of the same work that landed on it);
    2. DOI, case-insensitive, through the expression index
       ``idx_papers_doi_lower``; the oldest row wins; then a DOI kept as an
       alias of a paper (``paper_relations.relation = 'alias'``: a DOI the
       user asked for that OpenAlex answered with the work it merged it into);
    3. year + :func:`normalize_title_key`, read from the stored, indexed
       ``papers.title_key``; oldest row first, skipping generic titles when
       either side has an identifier and rows whose strong identifiers
       disagree.

    Why a batch: Find & Add decorated each result on its own, and on a slow
    disk the year scan plus the DOI lookup cost ~1.5 s per result (task 100,
    Pi trace). Here every step is one query per chunk for the whole batch: the
    cost grows with the kinds of key asked, not with the number of items.
    """
    filters: list[str] = []
    filter_params: list[str] = []
    if exclude_id:
        filters.append("id != ?")
        filter_params.append(exclude_id)
    if status:
        filters.append("status = ?")
        filter_params.append(status)
    filter_sql = (" AND " + " AND ".join(filters)) if filters else ""

    # Step 0: normalize every probe once.
    probes: list[tuple[str, str | None, str, int | None]] = []
    for item in items:
        oa = bare_openalex_work_id(item.get("openalex_id"))
        doi_norm = normalize_doi(item.get("doi"))
        title = item.get("title")
        year = item.get("year")
        # `papers.year` has INTEGER affinity, so SQLite matched "2021" to 2021;
        # the in-memory map keys on the integer to answer the same.
        if isinstance(year, str) and year.strip().lstrip("-").isdigit():
            year = int(year.strip())
        key = normalize_title_key(title) if title and year is not None else ""
        probes.append((oa, doi_norm, key, year))
    found: list[str | None] = [None] * len(probes)

    # Step 1: OpenAlex ids, both spellings, one query per chunk.
    wanted_oa = sorted({oa for oa, _, _, _ in probes if oa})
    by_oa: dict[str, str] = {}
    by_oa_url: dict[str, str] = {}
    for chunk in chunked(wanted_oa, _RESOLVE_CHUNK // 2):
        spellings = chunk + [f"https://openalex.org/{oa}" for oa in chunk]
        rows = conn.execute(
            f"SELECT id, openalex_id FROM papers WHERE openalex_id IN "
            f"({','.join('?' * len(spellings))}){filter_sql}",
            (*spellings, *filter_params),
        ).fetchall()
        for row in rows:
            stored = str(row[1])
            if stored.startswith("https://openalex.org/"):
                by_oa_url.setdefault(stored.rsplit("/", 1)[-1], str(row[0]))
            else:
                by_oa.setdefault(stored, str(row[0]))
    for index, (oa, _, _, _) in enumerate(probes):
        if oa:
            found[index] = by_oa.get(oa) or by_oa_url.get(oa)

    # Step 1b: an OpenAlex id kept as an alias of a paper: another OpenAlex
    # record of the same work that landed on it (`ingest._record_alias_openalex_id`).
    alias_ids = {i: oa.upper() for i, (oa, _, _, _) in enumerate(probes) if oa and found[i] is None}
    by_alias_id = _aliased_papers(conn, "openalex_alias", alias_ids.values(), filters, filter_params)
    for index, key in alias_ids.items():
        found[index] = by_alias_id.get(key)

    # Step 2: DOIs, case-insensitive, through the lower(doi) expression index.
    wanted_doi = sorted({doi for i, (_, doi, _, _) in enumerate(probes) if doi and found[i] is None})
    by_doi: dict[str, str] = {}
    for chunk in chunked(wanted_doi):
        rows = conn.execute(
            f"SELECT id, lower(doi) FROM papers WHERE lower(doi) IN "
            f"({','.join(['lower(?)'] * len(chunk))}){filter_sql} ORDER BY rowid",
            (*chunk, *filter_params),
        ).fetchall()
        for row in rows:
            by_doi.setdefault(str(row[1]), str(row[0]))
    for index, (_, doi, _, _) in enumerate(probes):
        if found[index] is None and doi:
            found[index] = by_doi.get(sqlite_lower(doi))

    # Step 2b: a DOI the user once asked for that OpenAlex answered with
    # another work (merged preprint -> journal version) is an alias of the
    # paper it landed on (`ingest._record_alias_dois`). Same work stem as the
    # stored relation; the oldest alias wins.
    alias_stems = {
        i: doi_work_stem(doi) for i, (_, doi, _, _) in enumerate(probes) if doi and found[i] is None
    }
    by_alias = _aliased_papers(conn, "alias", alias_stems.values(), filters, filter_params)
    for index, stem in alias_stems.items():
        if stem and found[index] is None:
            found[index] = by_alias.get(stem)

    # Step 3: year + normalized title, through the stored key
    # (`papers.title_key`, index `idx_papers_title_key_year`, owner
    # `core.paper_updates`): one indexed IN per chunk of keys, the year checked
    # here. A row whose key is not computed yet (NULL: inserted by a raw writer,
    # or its title just changed) is keyed here, so a missing key costs a read of
    # those rows of the wanted years, never a duplicate. Rows of both reads
    # merge in rowid order: the oldest row still wins.
    unmatched = [i for i, (_, _, key, _) in enumerate(probes) if key and found[i] is None]
    wanted_keys = sorted({probes[i][2] for i in unmatched})
    wanted_years = sorted({probes[i][3] for i in unmatched})
    by_title: dict[tuple, list[tuple]] = {}
    # Unkeyed rows first: the drain refill only moves a row from NULL to keyed,
    # so a row keyed between the two reads is seen by the second, never by
    # neither (release audit 2026-11-28). A row seen twice counts once.
    seen: set[int] = set()
    for chunk in chunked(wanted_years):
        rows = conn.execute(
            f"SELECT rowid, id, title, doi, openalex_id, year FROM papers "
            f"WHERE title_key IS NULL AND year IN ({','.join('?' * len(chunk))}){filter_sql}",
            (*chunk, *filter_params),
        ).fetchall()
        for row in rows:
            row_key = normalize_title_key(str(row[2] or ""))
            if row_key and row[0] not in seen:
                seen.add(row[0])
                by_title.setdefault((row[5], row_key), []).append(tuple(row))
    for chunk in chunked(wanted_keys):
        rows = conn.execute(
            f"SELECT rowid, id, title_key, doi, openalex_id, year FROM papers WHERE title_key IN "
            f"({','.join('?' * len(chunk))}){filter_sql}",
            (*chunk, *filter_params),
        ).fetchall()
        for row in rows:
            if row[0] not in seen:
                seen.add(row[0])
                by_title.setdefault((row[5], row[2]), []).append(tuple(row))
    for candidates in by_title.values():
        candidates.sort(key=lambda candidate: candidate[0])
    for index in unmatched:
        oa, doi_norm, key, year = probes[index]
        for candidate_row in by_title.get((year, key), ()):
            # "Introduction" names many works: a short title proves nothing
            # once either side has an identifier to compare.
            if len(key) <= GENERIC_TITLE_CHARS and (
                doi_norm or oa or candidate_row[3] or candidate_row[4]
            ):
                continue
            if strong_identifiers_conflict(
                incoming_doi=doi_norm,
                incoming_openalex_id=oa,
                candidate_doi=candidate_row[3],
                candidate_openalex_id=candidate_row[4],
            ):
                continue
            found[index] = str(candidate_row[1])
            break

    return found


def normalize_doi(doi_val: str | None) -> str | None:
    """Normalize DOI to bare format (strip URL prefixes).

    OpenAlex and Scholar may return DOIs in different formats:
    - https://doi.org/10.1234/xyz
    - doi:10.1234/xyz
    - 10.1234/xyz

    This function normalizes to the bare format: 10.1234/xyz
    """
    if not doi_val:
        return None

    d = doi_val.strip()
    d = d.replace('DOI:', '').replace('doi:', '').strip()
    d = _DOI_RESOLVER_RE.sub("", d)
    # Pasted link text: a DOI holds no whitespace and no pipe.
    d = re.split(r"[\s|]", d, maxsplit=1)[0]
    # APA registered `10.1037//...` beside `10.1037/...`: one DOI, two spellings.
    d = _DOI_DOUBLE_SLASH_RE.sub(r"\1/", d)
    return d or None


_DOI_RESOLVER_RE = re.compile(r"^(?:https?://)?(?:dx\.|www\.)?doi\.org/", re.IGNORECASE)
_DOI_DOUBLE_SLASH_RE = re.compile(r"^(10\.\d{4,9})//+")
_DOI_VERSION_RE = re.compile(r"(?:_v|\.v|/v|(?<=\d)v)(\d{1,3})$")
_ELIFE_VERSION_RE = re.compile(r"^(10\.7554/elife\.\d+)\.(\d{1,2})$")


def doi_version(doi_val: str | None) -> tuple[str, int] | None:
    """``(work stem, version)`` of a versioned DOI, ``None`` when it carries none.

    Servers register each version under its own DOI: PsyArXiv ``_v2``, figshare
    and F1000 ``.v2``, Research Square ``/v2``, arXiv and bioRxiv ``v2``, eLife
    ``.2``. Those are distinct registered DOIs, so no spelling rule joins them.
    Only the stem says they are one work.
    """
    doi = canonical_lookup_doi(doi_val)
    if not doi:
        return None
    match = _ELIFE_VERSION_RE.match(doi)
    if match:
        return match.group(1), int(match.group(2))
    match = _DOI_VERSION_RE.search(doi)
    if match:
        return doi[: match.start()], int(match.group(1))
    return None


def doi_work_stem(doi_val: str | None) -> str:
    """The DOI of the work, whichever version this one is. ``""`` without a DOI."""
    versioned = doi_version(doi_val)
    return versioned[0] if versioned else (canonical_lookup_doi(doi_val) or "")


# DOI shape per the Crossref / DataCite registry: prefix `10.<4-9 digits>`,
# slash, then any non-empty suffix. Suffixes are case-insensitive per the
# DOI spec (https://www.doi.org/the-identifier/resources/handbook/) but
# real-world implementations sometimes treat them case-sensitively, which
# is the fault we're protecting against in `canonical_lookup_doi`.
_DOI_SHAPE_RE = re.compile(r"^10\.\d{4,9}/.+$")


def is_doi_shaped(value: str | None) -> bool:
    """True when *value* (after `normalize_doi`) is registry-shaped.

    `normalize_doi` deliberately does NOT validate shape (it's a cleaner,
    not a gate). Callers that treat free-form input as a *maybe*-DOI —
    e.g. query parsers deciding whether to hit a `/works/doi:` endpoint —
    use this to avoid spending an upstream round-trip on strings that
    cannot possibly resolve (`title:…`, bare words, junk query params).
    """
    norm = normalize_doi(value)
    return bool(norm and _DOI_SHAPE_RE.match(norm))


# A DOI inside free text (a message, a PDF page). Stops at whitespace, quotes,
# brackets and angle brackets — the characters that end a DOI in running text.
_DOI_IN_TEXT_RE = re.compile(r"\b(10\.\d{4,9}/[^\s<>\"'()\[\]|]+)", re.IGNORECASE)
# Trailing punctuation a DOI never really ends with — a DOI at the end of a
# sentence otherwise resolves with the period attached and misses.
_DOI_TRAILING_JUNK = ".,;:"


def find_dois_in_text(text: str | None) -> list[str]:
    """Every registry-shaped DOI in free text, in order, normalized, deduplicated.

    The one DOI-in-text reader: Inbox capture takes the first, PDF
    verification and identification read them all.
    """
    found: list[str] = []
    for match in _DOI_IN_TEXT_RE.finditer(text or ""):
        candidate = match.group(1).rstrip(_DOI_TRAILING_JUNK)
        if not is_doi_shaped(candidate):
            continue
        normalized = normalize_doi(candidate)
        if normalized and normalized not in found:
            found.append(normalized)
    return found


_TITLE_TOKEN_RE = re.compile(r"[a-z0-9]+")


def title_tokens(title: str | None) -> frozenset[str]:
    """Lower-cased alphanumeric tokens of a title (for set-overlap matching)."""
    return frozenset(_TITLE_TOKEN_RE.findall((title or "").lower()))
# Trailing publisher fragments observed in the wild on bibtex / RIS imports.
# Stripped only when at the end of the suffix; never inside the suffix.
_DOI_TRAILING_FRAGMENTS = ("/abstract", "/full", "/pdf", "/epdf", "/meta")


def canonical_lookup_doi(doi_val: str | None) -> str | None:
    """Return the lowercased, URL-decoded, fragment-stripped DOI for
    external-API lookups.

    Different from `normalize_doi`:
    - Lowercases the suffix (case-insensitive per spec; some endpoints
      reject otherwise).
    - URL-decodes (e.g. `10.1000%2Fxyz` → `10.1000/xyz`).
    - Strips trailing publisher fragments (`/full`, `/pdf`, …).

    Same as `normalize_doi`:
    - Strips `DOI:` / `doi:` prefixes and `https?://doi.org/` prefixes.

    Use this whenever you build a lookup id that goes to S2 / Crossref /
    OpenAlex DOI search. **Do NOT** use it as the persisted form in
    `papers.doi`; that's `normalize_doi`'s job.
    """
    base = normalize_doi(doi_val)
    if not base:
        return None
    decoded = urllib.parse.unquote(base.strip()).strip()
    lowered = decoded.lower()
    for fragment in _DOI_TRAILING_FRAGMENTS:
        if lowered.endswith(fragment):
            lowered = lowered[: -len(fragment)]
            break
    return lowered or None


def validate_doi_shape(doi_val: str | None) -> bool:
    """Return True iff the DOI matches the registry-shape regex.

    Operates on the canonical-lookup form (lowercased + decoded), so
    `10.1234/Foo` and `10.1234%2FFoo` both validate. A DOI that fails
    this check is malformed and should be marked terminally as
    `bad_local_doi`, not sent to external APIs.
    """
    canonical = canonical_lookup_doi(doi_val)
    if not canonical:
        return False
    return bool(_DOI_SHAPE_RE.match(canonical))


_ORCID_RE = re.compile(r"^\d{4}-\d{4}-\d{4}-\d{3}[\dX]$")


def normalize_orcid(orcid_val: str | None) -> str | None:
    """Normalize ORCID to the bare 16-char hyphenated form.

    Single chokepoint for every write path that touches an ORCID
    column (`authors.orcid`, `publication_authors.orcid`, …). OpenAlex
    returns the URI form (``https://orcid.org/0000-…``); Semantic
    Scholar returns bare; various manual paths use either. This
    flattens them all so the partial UNIQUE indexes on
    `authors.orcid`, the merge equality checks, and the dedup sweep
    treat the same human consistently.

    Returns ``None`` for empty or malformed inputs (anything that
    doesn't match the ORCID checksum shape) — a `None` write keeps
    the partial unique index satisfied where empty-string ``''``
    would also satisfy it but pollute downstream code that checks
    for truthiness.
    """
    if not orcid_val:
        return None
    raw = str(orcid_val).strip()
    if not raw:
        return None
    if raw.startswith("http://") or raw.startswith("https://"):
        raw = raw.rstrip("/").split("/")[-1]
    elif raw.lower().startswith("orcid.org/"):
        raw = raw.split("/", 1)[1]
    raw = raw.upper()
    if not _ORCID_RE.match(raw):
        return None
    return raw


def _last_id_segment(value: str | None) -> str:
    """The last path segment of a URL-or-bare identifier, stripped (``""`` when empty)."""
    raw = str(value or "").strip()
    if raw.startswith(("http://", "https://")):
        raw = raw.rstrip("/").rsplit("/", 1)[-1]
    return raw.strip()


def normalize_pmid(value: str | None) -> str | None:
    """A PubMed id as its bare digits (``"19872477"``), or None when not one.

    OpenAlex gives the URL form (``https://pubmed.ncbi.nlm.nih.gov/19872477``),
    Semantic Scholar the bare digits. The stored form of ``papers.pmid``.
    """
    raw = _last_id_segment(value)
    if raw.upper().startswith("PMID:"):
        raw = raw[5:].strip()
    return raw if raw.isdigit() else None


def normalize_pmcid(value: str | None) -> str | None:
    """A PubMed Central id as ``PMC<digits>``, or None when not one.

    OpenAlex gives the URL form (``https://www.ncbi.nlm.nih.gov/pmc/articles/123``,
    with or without the ``PMC`` prefix), Semantic Scholar the bare digits. The
    stored form of ``papers.pmcid``; the S2 lookup form drops the prefix
    (`discovery.semantic_scholar.s2_lookup_id`).
    """
    raw = _last_id_segment(value)
    if raw.upper().startswith("PMCID:"):
        raw = raw[6:].strip()
    if raw.upper().startswith("PMC"):
        raw = raw[3:]
    return f"PMC{raw}" if raw.isdigit() else None


def normalize_mag_id(value: str | int | None) -> str | None:
    """A Microsoft Academic Graph paper id as its bare digits, or None when not one.

    OpenAlex ``ids.mag`` and Semantic Scholar ``externalIds.MAG`` both give digits
    (OpenAlex as a string or a number). The stored form of ``papers.mag_id``.
    """
    raw = _last_id_segment(None if value is None else str(value))
    if raw.upper().startswith("MAG:"):
        raw = raw[4:].strip()
    return raw if raw.isdigit() else None


def normalize_openalex_id(value: str | None) -> str:
    """Normalize an OpenAlex author ID to the canonical bare ``A…`` form.

    The single chokepoint for the OpenAlex author identifier — sibling of
    :func:`normalize_doi` / :func:`normalize_orcid` in the same
    identifier-class family (43.4). Every entry point that persists or compares
    an author id must funnel through here so an under-normalized value can't
    slip past `POST /authors` and later spawn a duplicate profile.

    Accepts, and folds to one form:
      * URL forms — ``https://openalex.org/A5..`` / ``http://…`` / bare
        ``openalex.org/A5..``;
      * URL-encoded residue from a prior buggy decode — ``3Aa5..`` (a leftover
        ``%3A`` artefact that was then persisted);
      * lowercase variants — ``a5042972527`` → ``A5042972527``;
      * already-bare ids — returned unchanged.

    Returns the canonical uppercase bare form. Returns ``""`` for empty input
    and the original (stripped) value when it is not a recognisable OpenAlex id
    (lenient — callers that need strict None semantics wrap with ``or None``).
    """
    if not value:
        return ""
    aid = str(value).strip()
    if not aid:
        return ""
    for prefix in (
        "https://openalex.org/",
        "http://openalex.org/",
        "openalex.org/",
    ):
        if aid.lower().startswith(prefix.lower()):
            aid = aid[len(prefix):].rstrip("/")
            break
    else:
        if aid.startswith("http"):
            # Generic URL fallback — extract the terminal path segment.
            aid = aid.rstrip("/").split("/")[-1]

    # Strip URL-encoded residue: `%3A` → `3A`. The two leading chars before the
    # author prefix are the leftover after a buggy decode pass; the canonical
    # shape is `A<digits>`, so drop a stray `3a` prefix.
    if aid and aid[:2].lower() == "3a":
        aid = aid[2:]

    # Uppercase the author-prefix letter (OpenAlex uses `A` + digits).
    if aid and aid[0] == "a":
        aid = "A" + aid[1:]

    return aid
