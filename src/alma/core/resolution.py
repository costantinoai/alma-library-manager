"""Shared author-matching helpers and the preprint identifier extractors.

The author identity ladder lives in ``application/author_identity.py`` (ledger
106 step 6d): THE resolver. This module keeps the matching helpers it reuses
(local authorship candidates, THE person-name rule, candidate merge, hydration
and pick) and the arXiv / bioRxiv extractors. Papers resolve through ONE route,
``application/ingest.resolve_identities`` (ledger 106 item (ii) folded this
module's old paper resolver into it; `tests/test_paper_resolver_one_owner.py`).
"""

from __future__ import annotations

import logging
import re
import sqlite3
from collections.abc import Iterable
from dataclasses import dataclass, field
from difflib import SequenceMatcher
from typing import Any, TypeVar

from alma.core.author_names import first_last_name
from alma.core.fetch_outcome import SourceRequestError
from alma.core.identifier_resolution import normalize_orcid
from alma.core.utils import normalize_doi
from alma.core.utils import normalize_text as _normalize_text
from alma.openalex.client import (
    _normalize_openalex_author_id,
    fetch_authors_outcome,
)

logger = logging.getLogger(__name__)

T = TypeVar("T")


@dataclass(slots=True)
class ResolutionEvidence:
    source: str
    detail: str
    score: float = 0.0
    payload: dict[str, Any] = field(default_factory=dict)


def _pick_top_candidate(candidates: list[dict[str, Any]], min_score: float, min_margin: float) -> dict[str, Any] | None:
    if not candidates:
        return None
    top = candidates[0]
    top_score = float(top.get("score") or 0.0)
    second_score = float(candidates[1].get("score") or 0.0) if len(candidates) > 1 else -1.0
    if top_score < min_score:
        return None
    if len(candidates) > 1 and (top_score - second_score) < min_margin:
        return None
    return top


def get_author_sample_titles(
    db: sqlite3.Connection,
    author_id: str,
    *,
    author_name: str | None = None,
    openalex_id: str | None = None,
    limit: int = 4,
) -> list[str]:
    """Return representative publication titles for an author from local data."""
    author_key = str(author_id or "").strip()
    if not author_key and not (author_name or "").strip() and not (openalex_id or "").strip():
        return []

    resolved_name = (author_name or "").strip()
    resolved_openalex = _normalize_openalex_author_id(str(openalex_id or "").strip())
    if author_key and (not resolved_name or not resolved_openalex):
        row = db.execute(
            "SELECT name, openalex_id FROM authors WHERE id = ?",
            (author_key,),
        ).fetchone()
        if row:
            if not resolved_name:
                resolved_name = str(row["name"] or "").strip()
            if not resolved_openalex:
                resolved_openalex = _normalize_openalex_author_id(str(row["openalex_id"] or "").strip())

    rows: list[sqlite3.Row | tuple] = []
    if resolved_openalex:
        try:
            rows = db.execute(
                """
                SELECT p.title
                FROM papers p
                JOIN publication_authors pa ON p.id = pa.paper_id
                WHERE lower(pa.openalex_id) = lower(trim(?))
                  AND COALESCE(trim(p.title), '') <> ''
                ORDER BY COALESCE(p.cited_by_count, 0) DESC,
                         COALESCE(p.publication_date, '') DESC,
                         COALESCE(p.year, 0) DESC
                LIMIT ?
                """,
                (resolved_openalex, max(1, int(limit or 4))),
            ).fetchall()
        except Exception:
            rows = []

    if not rows and resolved_name:
        try:
            rows = db.execute(
                """
                SELECT p.title
                FROM papers p
                JOIN publication_authors pa ON p.id = pa.paper_id
                WHERE lower(trim(pa.display_name)) = lower(trim(?))
                  AND COALESCE(trim(p.title), '') <> ''
                ORDER BY COALESCE(p.cited_by_count, 0) DESC,
                         COALESCE(p.publication_date, '') DESC,
                         COALESCE(p.year, 0) DESC
                LIMIT ?
                """,
                (resolved_name, max(1, int(limit or 4))),
            ).fetchall()
        except Exception:
            rows = []

    return [str(row["title"] if isinstance(row, sqlite3.Row) else row[0] or "").strip() for row in rows if str(row["title"] if isinstance(row, sqlite3.Row) else row[0] or "").strip()]


#: The lowest alignment at which two spellings may name one person: a shared
#: surname with the same first name, a first initial, or a first-name prefix of
#: three letters or more ("Jon" / "Jonathan"), or a compound surname of which
#: the other spelling keeps a part ("Maria Garcia" / "Maria Garcia Lopez").
#: The same tokens in another order ("Doe Jane" / "Jane Doe") reach it too.
#: Two full first names that only share an initial ("John" / "Jane",
#: 0.62-0.72) are below it.
_SAME_PERSON_ALIGNMENT = 0.74


def _person_name_tokens(name: str) -> list[str]:
    """Lower-case name tokens in "First Last" order ("Doe, Jane" reads as "Jane Doe")."""
    return [token for token in _normalize_text(first_last_name(name)).split() if token]


def _compound_surname_match(a: list[str], b: list[str]) -> bool:
    """True when one spelling keeps part of the other's compound surname.

    "Maria Garcia" / "Maria Garcia Lopez", "M. Garcia" / "Maria Garcia Lopez":
    the given names agree (equal, or an initial and a full name) and every
    surname token of the shorter name appears, in order, in the longer name's
    surname part. "John Doe" / "Jane Doe" never gets here (same last token).
    """
    shorter, longer = sorted((a, b), key=len)
    if len(shorter) < 2:
        return False
    given_short, given_long = shorter[0], longer[0]
    if not (
        given_short == given_long
        or (min(len(given_short), len(given_long)) == 1 and given_short[0] == given_long[0])
    ):
        return False
    surname = iter(longer[1:])
    return all(token in surname for token in shorter[1:])  # in order: `in` consumes the iterator


def _author_name_alignment(author_name: str, candidate_name: str) -> float:
    """Return a conservative 0..1 alignment score for person-name matching."""
    source_tokens = _person_name_tokens(author_name)
    candidate_tokens = _person_name_tokens(candidate_name)
    if not source_tokens or not candidate_tokens:
        return 0.0
    if source_tokens == candidate_tokens:
        return 1.0
    if sorted(source_tokens) == sorted(candidate_tokens):
        # The same tokens in another order ("Doe Jane" / "Jane Doe": surname
        # first, no comma) name one person; never more than the bar.
        return _SAME_PERSON_ALIGNMENT

    source_first = source_tokens[0]
    candidate_first = candidate_tokens[0]
    source_last = source_tokens[-1]
    candidate_last = candidate_tokens[-1]
    if source_last != candidate_last:
        # A compound surname one spelling shortened ("Garcia" in "Garcia Lopez").
        return _SAME_PERSON_ALIGNMENT if _compound_surname_match(source_tokens, candidate_tokens) else 0.0

    seq_ratio = SequenceMatcher(None, " ".join(source_tokens), " ".join(candidate_tokens)).ratio()
    if source_first == candidate_first:
        return max(0.9, seq_ratio)
    if source_first[:1] and source_first[:1] == candidate_first[:1]:
        if len(source_first) == 1 or len(candidate_first) == 1:
            return max(0.84, min(0.92, seq_ratio))
        shorter = min(len(source_first), len(candidate_first))
        if shorter >= 3 and (source_first.startswith(candidate_first) or candidate_first.startswith(source_first)):
            return max(0.86, min(0.94, seq_ratio))
        return max(0.62, min(0.72, seq_ratio))
    return 0.0


def same_person_name(author_name: str, candidate_name: str) -> bool:
    """THE yes/no form of the person-name rule (`_author_name_alignment`)."""
    return _author_name_alignment(author_name, candidate_name) >= _SAME_PERSON_ALIGNMENT


#: Two candidates whose alignments are closer than this are a tie: no pick.
#: A tie links nobody on purpose: a new row is cheap to merge later, a wrong
#: link silently files one person's papers under another.
_SAME_PERSON_TIE_MARGIN = 0.05


def pick_same_person(author_name: str, candidates: Iterable[tuple[str, T]]) -> T | None:
    """The one candidate THE rule reads as ``author_name``'s person, or None.

    ``candidates`` are ``(name, item)`` pairs. The best alignment must reach
    the same-person bar and lead the next by `_SAME_PERSON_TIE_MARGIN` (the
    ladder's `_pick_top_candidate`): "J. Doe" with a John and a Jane Doe is a
    tie, so nobody is picked.
    """
    ranked = sorted(
        ({"score": _author_name_alignment(author_name, name), "item": item} for name, item in candidates),
        key=lambda candidate: candidate["score"],
        reverse=True,
    )
    top = _pick_top_candidate(ranked, min_score=_SAME_PERSON_ALIGNMENT, min_margin=_SAME_PERSON_TIE_MARGIN)
    return top["item"] if top else None


def _candidate_sources(candidate: dict[str, Any]) -> set[str]:
    return {
        source.strip()
        for source in str(candidate.get("source") or "").split(",")
        if source.strip()
    }


def _candidate_name_support(candidate: dict[str, Any], author_name: str) -> float:
    if not author_name:
        return 1.0
    candidate_name = str(candidate.get("display_name") or "").strip()
    if not candidate_name:
        return 0.0
    return _author_name_alignment(author_name, candidate_name)


def _should_accept_openalex_candidate(candidate: dict[str, Any], author_name: str) -> bool:
    if not candidate:
        return False
    sources = _candidate_sources(candidate)
    if "provided_openalex" in sources or "orcid_openalex" in sources:
        return True

    name_support = float(candidate.get("name_alignment") or _candidate_name_support(candidate, author_name))
    score = float(candidate.get("score") or 0.0)
    if "local_authorship" in sources:
        return name_support >= 0.76 or (name_support >= 0.68 and score >= 8.0)
    if "scholar_openalex_bridge" in sources:
        return name_support >= 0.78
    return name_support >= 0.86 and score >= 5.5


def score_authorship_candidates(author_name: str, authorship_rows: list[Any]) -> list[dict[str, Any]]:
    """Score candidate OpenAlex author identities from local authorship rows."""
    name_norm = _normalize_text(author_name)
    if not name_norm:
        return []

    candidates: list[dict[str, Any]] = []
    for row in authorship_rows:
        cand_name = (row["display_name"] if isinstance(row, sqlite3.Row | dict) else row[1]) or ""
        cand_name = str(cand_name).strip()
        if not cand_name:
            continue
        alignment = _author_name_alignment(author_name, cand_name)
        if alignment <= 0.0:
            continue
        if alignment >= 0.98:
            name_score = 5.0
        elif alignment >= 0.9:
            name_score = 4.25
        elif alignment >= 0.82:
            name_score = 3.5
        elif alignment >= _SAME_PERSON_ALIGNMENT:
            name_score = 2.75
        else:
            continue

        if isinstance(row, (sqlite3.Row, dict)):
            pub_count = int(row["pub_count"] or 1)
            openalex_id = str(row["openalex_id"] or "").strip()
            orcid = str(row["orcid"] or "").strip()
            institution = str(row["institution"] or "").strip()
        else:
            pub_count = int(row[4] or 1)
            openalex_id = str(row[0] or "").strip()
            orcid = str(row[2] or "").strip()
            institution = str(row[3] or "").strip()

        score = round(name_score + min(3.0, float(pub_count)), 2)
        candidates.append(
            {
                "openalex_id": _normalize_openalex_author_id(openalex_id),
                "display_name": cand_name,
                "orcid": normalize_orcid(orcid) or orcid,
                "institution": institution,
                "score": score,
                "pub_count": pub_count,
                "name_alignment": round(alignment, 3),
            }
        )

    candidates.sort(key=lambda item: float(item.get("score") or 0.0), reverse=True)
    return candidates


def _merge_openalex_candidates(*groups: list[dict[str, Any]]) -> list[dict[str, Any]]:
    merged: dict[str, dict[str, Any]] = {}
    for group in groups:
        for candidate in group or []:
            openalex_id = _normalize_openalex_author_id(str(candidate.get("openalex_id") or candidate.get("id") or ""))
            if not openalex_id:
                continue

            score = float(candidate.get("score") or 0.0)
            source = str(candidate.get("source") or "").strip() or "unknown"
            current = merged.get(openalex_id)
            if current is None:
                item = dict(candidate)
                item["openalex_id"] = openalex_id
                item["_sources"] = {source}
                merged[openalex_id] = item
                continue

            current["_sources"].add(source)
            current["score"] = round(max(float(current.get("score") or 0.0), score) + 1.25, 3)
            for field_name in ("display_name", "orcid", "institution", "pub_count"):
                if not current.get(field_name) and candidate.get(field_name):
                    current[field_name] = candidate.get(field_name)

    out: list[dict[str, Any]] = []
    for item in merged.values():
        item["source"] = ",".join(sorted(item.pop("_sources")))
        out.append(item)
    out.sort(key=lambda candidate: float(candidate.get("score") or 0.0), reverse=True)
    return out


def _local_authorship_candidates(
    db: sqlite3.Connection,
    *,
    author_id: str | None,
    author_name: str,
    known_openalex_id: str | None,
) -> list[dict[str, Any]]:
    """Find candidate OpenAlex identities from local authorship evidence."""
    rows: list[Any] = []
    normalized_openalex = _normalize_openalex_author_id(str(known_openalex_id or ""))

    if normalized_openalex:
        try:
            rows = db.execute(
                """
                SELECT pa.openalex_id, pa.display_name, pa.orcid, pa.institution, COUNT(*) AS pub_count
                FROM publication_authors pa
                WHERE lower(pa.openalex_id) = lower(trim(?))
                  AND COALESCE(TRIM(pa.openalex_id), '') <> ''
                GROUP BY pa.openalex_id, pa.display_name, pa.orcid, pa.institution
                ORDER BY pub_count DESC
                LIMIT 12
                """,
                (normalized_openalex,),
            ).fetchall()
        except Exception:
            rows = []

    if not rows and author_name:
        try:
            rows = db.execute(
                """
                SELECT pa.openalex_id, pa.display_name, pa.orcid, pa.institution, COUNT(*) AS pub_count
                FROM publication_authors pa
                WHERE lower(trim(pa.display_name)) = lower(trim(?))
                  AND COALESCE(TRIM(pa.openalex_id), '') <> ''
                GROUP BY pa.openalex_id, pa.display_name, pa.orcid, pa.institution
                ORDER BY pub_count DESC
                LIMIT 12
                """,
                (author_name.strip(),),
            ).fetchall()
        except Exception:
            rows = []

    if not rows and author_name:
        name_tokens = _person_name_tokens(author_name)
        name_last = name_tokens[-1] if name_tokens else ""
        if name_last:
            try:
                rows = db.execute(
                    """
                    SELECT pa.openalex_id, pa.display_name, pa.orcid, pa.institution, COUNT(*) AS pub_count
                    FROM publication_authors pa
                    WHERE lower(trim(pa.display_name)) LIKE ?
                      AND COALESCE(TRIM(pa.openalex_id), '') <> ''
                    GROUP BY pa.openalex_id, pa.display_name, pa.orcid, pa.institution
                    ORDER BY pub_count DESC
                    LIMIT 40
                    """,
                    (f"%{name_last}%",),
                ).fetchall()
            except Exception:
                rows = []

    candidates = score_authorship_candidates(author_name, rows)
    for candidate in candidates:
        candidate["source"] = "local_authorship"
    return candidates


def _hydrate_openalex_author_candidates(
    candidates: list[dict[str, Any]],
    author_name: str | None = None,
    *,
    source_errors: list[SourceRequestError],
) -> list[dict[str, Any]]:
    """Add OpenAlex profile details to the top author candidates in one batch.

    The details raise a candidate's score, so a failed batch is recorded in
    ``source_errors`` (the result is then not final) instead of silently
    scoring every candidate as if OpenAlex had no profile for it.
    """
    candidate_ids = [
        _normalize_openalex_author_id(str(candidate.get("openalex_id") or ""))
        for candidate in candidates[:8]
    ]
    outcome = fetch_authors_outcome(candidate_ids)
    if outcome.retryable_ids:
        source_errors.append(
            SourceRequestError(
                f"OpenAlex author details failed for {len(outcome.retryable_ids)} candidate(s)", source="openalex"
            )
        )
    records = {_normalize_openalex_author_id(k): r for k, r in outcome.rows_by_requested_id.items()}
    out: list[dict[str, Any]] = []
    for candidate in candidates:
        openalex_id = _normalize_openalex_author_id(str(candidate.get("openalex_id") or ""))
        record = records.get(openalex_id)
        enriched = dict(candidate)
        if record is not None:
            # The record rides along: whoever applies this candidate writes the
            # profile through the one profile writer.
            enriched["record"] = record
            name = record.value("name") or ""
            enriched["display_name"] = name or str(candidate.get("display_name") or "").strip()
            enriched["orcid"] = record.ids.get("orcid") or str(candidate.get("orcid") or "").strip()
            enriched["institution"] = record.affiliation or str(candidate.get("institution") or "").strip()
            enriched["works_count"] = record.value("works_count") or 0
            enriched["cited_by_count"] = record.value("cited_by") or 0
            enriched["topics"] = list(record.value("topics") or ())
            if name:
                ratio = SequenceMatcher(
                    None,
                    _normalize_text(str(candidate.get("display_name") or "")),
                    _normalize_text(name),
                ).ratio()
                enriched["score"] = round(float(enriched.get("score") or 0.0) + (0.75 if ratio >= 0.9 else 0.25), 3)
        if author_name:
            name_alignment = _candidate_name_support(enriched, author_name)
            enriched["name_alignment"] = round(
                max(float(enriched.get("name_alignment") or 0.0), name_alignment),
                3,
            )
            enriched["score"] = round(
                float(enriched.get("score") or 0.0) + (0.9 if name_alignment >= 0.95 else 0.45 if name_alignment >= 0.82 else 0.0),
                3,
            )
        out.append(enriched)

    out.sort(key=lambda candidate: float(candidate.get("score") or 0.0), reverse=True)
    return out


def extract_arxiv_id(text: str) -> str | None:
    """First arXiv id in *text* (``2401.12345`` / ``1706.03762v5``), or None.

    THE owner of arXiv id extraction — `application.ingest.intent_for_paper`
    and `application.inbound_capture` both call this rather than keeping their
    own regexes. `library.enrichment` used to carry a byte-identical copy, and
    when this one was corrupted (every ``\\d`` written as ``\\\\d``, which in a
    raw string matches a literal backslash) the duplicate kept working, so
    nothing surfaced that arXiv resolution had been dead: no preprint got its
    ``10.48550/arXiv.*`` DOI, so that lookup was never attempted. One owner,
    one regex.
    """
    raw = (text or "").strip()
    if not raw:
        return None
    patterns = [
        r"(?:arxiv[:/\s]+)(\d{4}\.\d{4,5}(?:v\d+)?)",
        r"(?:arxiv\.org/(?:abs|pdf)/)(\d{4}\.\d{4,5}(?:v\d+)?)",
        r"\b(\d{4}\.\d{4,5}(?:v\d+)?)\b",
    ]
    for pattern in patterns:
        match = re.search(pattern, raw, flags=re.IGNORECASE)
        if match:
            return match.group(1)
    return None


def arxiv_doi(arxiv_id: str) -> str:
    """The DataCite DOI arXiv registers for an id: ``10.48550/arXiv.<id>``.

    The DOI names the paper, not a version, so a version suffix (``v2``) is
    dropped — ``10.48550/arXiv.2401.00001v2`` resolves nowhere. THE one
    builder; every caller that turns an arXiv id into a DOI goes through it.
    """
    bare = re.sub(r"v\d+$", "", (arxiv_id or "").strip(), flags=re.IGNORECASE)
    return f"10.48550/arXiv.{bare}"


def extract_biorxiv_doi(text: str) -> str | None:
    """First bioRxiv DOI (``10.1101/...``) in *text*, normalized, or None.

    Public for the same reason as :func:`extract_arxiv_id` — one owner.
    """
    raw = (text or "").strip()
    if not raw:
        return None
    match = re.search(r"(10\.1101/[^\s/\"'<>]+)", raw, flags=re.IGNORECASE)
    if match:
        return normalize_doi(match.group(1))
    return None
