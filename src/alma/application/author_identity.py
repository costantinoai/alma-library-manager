"""The one author-identity resolver and its writer (ledger 106 step 6d).

ONE route: every caller (follow from a paper, create, the bulk identifier job,
the id-candidates preview, repair, refresh, the works backfill) asks
:func:`resolve_author_identity` and stores the answer with
:func:`persist_identity_result`. Before, a core resolver, a "hierarchical"
wrapper around it and five writers each did part of this, and only one caller
got the S2 id and the status rule.

The resolver is a ladder of identity bridges, cheapest and most certain first.
A rung runs only while the rungs before it left its question open, and every
rung records its outcome in ``steps`` (``found``, ``not_found``,
``retryable``, ``conflict``, ``skipped``), so a missing link stops cleanly and
an outage is never read as "nobody":

1. ``known``     the ids the caller and the author row already hold (free);
2. ``openalex``  ONE author lookup: by OpenAlex id when one is known (the answer
                 also proves the id still exists), else by ORCID. A record whose
                 ORCID contradicts a stated one is a conflict, sent to review;
3. ``local``     the author's own paper authorships, already in the corpus
                 (free): an OpenAlex id for a stated ORCID before the lookup,
                 an ORCID for an OpenAlex profile that has none, each only when
                 the authorships agree on exactly one (OpenAlex sometimes stamps
                 two ORCIDs on one profile);
4. ``scholar``   the Google Scholar bridge, only with a Scholar id (scraping,
                 off unless the setting allows it);
5. ``name``      only while no OpenAlex id is known: local exact-name
                 authorships first; then, if they do not settle it, title
                 sampling validated by the papers' title rule (the hit must be
                 the same paper and must name the author) or, without titles,
                 the name search, which alone never resolves anyone;
6. ``s2``        the S2 author id once the OpenAlex id is known: ONE S2 paper
                 batch of the author's own DOIs through the one S2 transport and
                 the one S2 paper reader; the S2 author named on those papers.
                 It replaced up to nine S2 title searches per author.

A Google Scholar id is not looked for here (ledger 106 step 6e): the only
source that ever gave one is the person's own ORCID record, which the ORCID
hydration lane reads (`claim_record_identifiers`); the S2 author search and
the second ORCID fetch it used to run here found nothing on the dev copy.

Status is ONE rule, :func:`identity_status`. The method names the rung that
settled the OpenAlex id, with a fixed confidence, so the UI says "resolved via
ORCID" truthfully.
"""

from __future__ import annotations

import json
import logging
import sqlite3
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, TypeVar

from alma.core.author_names import _author_name_alignment
from alma.core.author_record import OPENALEX, AuthorRecord
from alma.core.db_write import commit_unless_gated
from alma.core.fetch_outcome import SourceRequestError
from alma.core.resolution import (
    ResolutionEvidence,
    _hydrate_openalex_author_candidates,
    _local_authorship_candidates,
    _merge_openalex_candidates,
    _pick_top_candidate,
    _should_accept_openalex_candidate,
    get_author_sample_titles,
)
from alma.core.time import utcnow
from alma.core.utils import normalize_doi, normalize_openalex_id, normalize_orcid

logger = logging.getLogger(__name__)

_T = TypeVar("_T")

ACCEPTED_CONFIDENCE = 0.70
#: What the identity writer answers when a result was no answer (an outage): the row is untouched.
KEPT_OUTAGE = "kept_outage"

#: The rung that settled the OpenAlex id, and the confidence it carries.
METHOD_CONFIDENCE = {
    "orcid_direct": 1.00,  # the OpenAlex id and the ORCID confirm each other
    "openalex_provided": 0.95,  # a known id OpenAlex confirmed
    "scholar_bridge": 0.90,
    "title_overlap": 0.80,  # a title sample is the same paper and names the author
    "local_authorship": 0.70,  # the corpus's own authorships under this name
    "name_search": 0.60,  # never enough alone: review
}

#: Candidate source → the method it stands for when chosen.
_METHOD_BY_SOURCE = (
    ("scholar_openalex_bridge", "scholar_bridge"),
    ("openalex_metadata", "title_overlap"),
    ("local_authorship", "local_authorship"),
    ("openalex_name_search", "name_search"),
)

#: How many of the author's own DOIs the S2 rung sends in its one batch.
_S2_BRIDGE_DOIS = 10
#: The S2 paper projection the S2 rung needs: ids to check the paper, authors to read.
_S2_BRIDGE_FIELDS = ("paperId", "externalIds", "authors")


@dataclass(slots=True)
class AuthorResolutionResult:
    """What the ladder learned about one author, rung by rung."""

    author_name: str | None = None
    openalex_id: str | None = None
    orcid: str | None = None
    semantic_scholar_id: str | None = None
    scholar_id: str | None = None
    status: str = "no_match"  # resolved_auto / needs_manual_review / error / no_match
    method: str = "none"
    confidence: float = 0.0
    evidence: list[ResolutionEvidence] = field(default_factory=list)
    #: ``(rung, outcome)`` in the order asked.
    steps: list[tuple[str, str]] = field(default_factory=list)
    openalex_candidates: list[dict[str, Any]] = field(default_factory=list)
    #: OpenAlex's record of the chosen author: the profile writer's input.
    record: AuthorRecord | None = None
    #: A known OpenAlex id OpenAlex answered "no such author" for.
    openalex_id_gone: str | None = None
    #: A known OpenAlex id OpenAlex could not be asked about (an outage): kept,
    #: never confirmed, so the status is ``error`` (release audit F11).
    openalex_unchecked: str | None = None
    #: Provider requests that failed. Nothing found + any failure = ``error``.
    source_errors: list[SourceRequestError] = field(default_factory=list)

    @property
    def conflict(self) -> bool:
        return any(outcome == "conflict" for _, outcome in self.steps)

    @property
    def accepted(self) -> bool:
        return self.status == "resolved_auto"

    @property
    def outage(self) -> bool:
        """``error`` only because a source could not be asked: no answer, nothing to store.

        A dead OpenAlex id (``openalex_id_gone``) is an answer, not an outage.
        """
        return self.status == "error" and bool(self.source_errors) and not self.openalex_id_gone

    @property
    def reason(self) -> str:
        """The one human-readable reason stored with the status."""
        parts = [e.detail for e in self.evidence[:4] if e.detail]
        if self.openalex_id_gone:
            parts.append(f"OpenAlex has no author {self.openalex_id_gone}")
        if self.source_errors:
            failed = sorted(
                {f"{e.source} HTTP {e.status_code}" if e.status_code else e.source for e in self.source_errors}
            )
            parts.append(f"Could not ask {', '.join(failed)}")
        if not parts:
            who = f" for {self.author_name}" if self.author_name else ""
            parts.append(f"No confident identity match found{who}")
        if self.confidence:
            parts.append(f"confidence={self.confidence:.2f}")
        for label, value in (
            ("openalex", self.openalex_id),
            ("orcid", self.orcid),
            ("s2", self.semantic_scholar_id),
            ("scholar", self.scholar_id),
        ):
            if value:
                parts.append(f"{label}={value}")
        return "; ".join(parts)[:1000]

    def to_dict(self) -> dict[str, Any]:
        return {
            "author_name": self.author_name,
            "openalex_id": self.openalex_id,
            "orcid": self.orcid,
            "semantic_scholar_id": self.semantic_scholar_id,
            "scholar_id": self.scholar_id,
            "status": self.status,
            "method": self.method,
            "confidence": round(self.confidence, 3),
            "accepted": self.accepted,
            "steps": [list(step) for step in self.steps],
            # What the lookup could choose from: the id-candidates tab reads these.
            "openalex_candidates": [_plain_candidate(c) for c in self.openalex_candidates[:5]],
            "openalex_id_gone": self.openalex_id_gone,
            "source_errors": [str(e) for e in self.source_errors],
            "evidence": [
                {"source": e.source, "detail": e.detail, "score": round(float(e.score or 0.0), 3), "payload": e.payload}
                for e in self.evidence
            ],
        }


def _plain_candidate(candidate: dict[str, Any]) -> dict[str, Any]:
    """A candidate as stored JSON: scalars and lists of scalars only (no record objects)."""
    out: dict[str, Any] = {}
    for key, value in candidate.items():
        if isinstance(value, (str, int, float, bool)) or value is None:
            out[key] = value
        elif isinstance(value, (list, tuple)) and all(isinstance(v, (str, int, float)) for v in value):
            out[key] = list(value)[:10]
    return out


# -- The ladder ----------------------------------------------------------------


def resolve_author_identity(
    db: sqlite3.Connection,
    *,
    author_id: str | None = None,
    author_name: str | None = None,
    openalex_id: str | None = None,
    orcid: str | None = None,
    scholar_id: str | None = None,
    sample_titles: list[str] | None = None,
    use_semantic_scholar: bool = True,
) -> AuthorResolutionResult:
    """Resolve one author through the identity ladder (module docstring). Network only, no writes.

    ``use_semantic_scholar`` gates the S2 rung. A network-off or quota refusal
    propagates (nothing is decided); a failed provider request is recorded and
    the ladder goes on.
    """
    from alma.openalex.client import fetch_author_record

    result = AuthorResolutionResult()

    def ask(step: str, call: Callable[[], _T], default: _T) -> _T:
        """Run one provider step; record its outcome, keep a failure instead of reading it as "nothing"."""
        try:
            value = call()
        except SourceRequestError as exc:
            logger.warning("Author identity %s: %s", name or author_id or "?", exc)
            result.source_errors.append(exc)
            result.steps.append((step, "retryable"))
            return default
        result.steps.append((step, "found" if value else "not_found"))
        return value

    # 1. known: the caller's ids first, the row fills the gaps.
    name = str(author_name or "").strip()
    oa = normalize_openalex_id(openalex_id or "")
    stated_orcid = normalize_orcid(orcid) or ""
    scholar = str(scholar_id or "").strip()
    if author_id:
        row = db.execute(
            "SELECT name, openalex_id, orcid, scholar_id, semantic_scholar_id FROM authors WHERE id = ?",
            (str(author_id).strip(),),
        ).fetchone()
        if row:
            name = name or str(row["name"] or "").strip()
            oa = oa or normalize_openalex_id(str(row["openalex_id"] or ""))
            stated_orcid = stated_orcid or normalize_orcid(str(row["orcid"] or "")) or ""
            scholar = scholar or str(row["scholar_id"] or "").strip()
            result.semantic_scholar_id = str(row["semantic_scholar_id"] or "").strip() or None
            if name in {str(author_id), str(row["openalex_id"] or ""), str(row["orcid"] or ""), str(row["scholar_id"] or "")}:
                name = ""  # a placeholder (Add author writes the id): the lookup supplies the name
    result.steps.append(("known", "found" if (oa or stated_orcid or scholar) else "not_found"))

    # 3a. local, before the lookup: an OpenAlex id for a stated ORCID.
    if not oa and stated_orcid:
        oa = _openalex_from_orcid_authorships(db, stated_orcid) or ""
        result.steps.append(("local:openalex_by_orcid", "found" if oa else "not_found"))

    # 2. ONE OpenAlex lookup: by id when known, else by ORCID.
    record: AuthorRecord | None = None
    if oa:
        record = ask("openalex:id", lambda: fetch_author_record(oa), None)
        if record is None and result.steps[-1][1] == "not_found":
            result.openalex_id_gone = oa  # OpenAlex no longer has it: never trust it at full confidence
            oa = ""
    if not oa and stated_orcid and record is None:
        record = ask("openalex:orcid", lambda: fetch_author_record(stated_orcid, by="orcid"), None)
    if record is not None:
        oa = record.ids.get(OPENALEX) or oa
        record_orcid = normalize_orcid(record.ids.get("orcid") or "") or ""
        if stated_orcid and record_orcid and record_orcid != stated_orcid:
            # Two ORCIDs for one person: keep both stored ids, decide nothing.
            result.steps.append(("openalex:orcid_check", "conflict"))
            result.evidence.append(
                ResolutionEvidence(
                    source="orcid_conflict",
                    detail=f"OpenAlex {oa} carries ORCID {record_orcid}, the author has {stated_orcid}",
                    payload={"openalex_id": oa, "openalex_orcid": record_orcid, "stated_orcid": stated_orcid},
                )
            )
        else:
            confirmed = bool(record_orcid) or result.steps[-1][0] == "openalex:orcid"
            result.method = "orcid_direct" if confirmed else "openalex_provided"
            result.evidence.append(
                ResolutionEvidence(
                    source=result.method,
                    detail=(
                        f"ORCID {record_orcid or stated_orcid} and OpenAlex {oa} confirm each other"
                        if confirmed
                        else f"OpenAlex confirms author {oa}"
                    ),
                    score=METHOD_CONFIDENCE[result.method],
                )
            )
        result.record = record
        name = name or (record.value("name") or "")
        stated_orcid = stated_orcid or record_orcid
        # The confirmed author is the one candidate (the id-candidates preview shows it).
        result.openalex_candidates = [
            {
                "openalex_id": oa,
                "display_name": record.value("name") or name,
                "orcid": record_orcid,
                "institution": record.affiliation,
                "works_count": record.value("works_count") or 0,
                "cited_by_count": record.value("cited_by") or 0,
                "topics": list(record.value("topics") or ()),
                "score": 12.0,
                "source": result.method if not result.conflict else "orcid_conflict",
            }
        ]
    elif oa:
        # Known id, OpenAlex could not be asked: nothing is decided about it. The
        # status is `error` (retryable), never "resolved": a stored id OpenAlex
        # once said is gone must not read as confirmed during an outage (F11).
        result.openalex_unchecked = oa
        result.evidence.append(
            ResolutionEvidence(
                source="openalex_unchecked", detail=f"Known OpenAlex author {oa} (not re-checked: OpenAlex could not be asked)"
            )
        )

    # 3b. local, after the lookup: an ORCID the profile itself lacks.
    if oa and not stated_orcid:
        stated_orcid = _orcid_from_own_authorships(db, oa) or ""
        result.steps.append(("local:orcid_by_openalex", "found" if stated_orcid else "not_found"))

    # 4 + 5. Only while no OpenAlex id is known: Scholar bridge, then name evidence.
    if not oa and not result.conflict:
        candidates: list[dict[str, Any]] = []
        if scholar:
            from alma.openalex.client import resolve_openalex_candidates_from_scholar

            for c in ask("scholar:openalex", lambda: resolve_openalex_candidates_from_scholar(scholar), []):
                candidates.append(
                    {
                        "openalex_id": normalize_openalex_id(str(c.get("openalex_id") or c.get("id") or "")),
                        "display_name": str(c.get("display_name") or "").strip(),
                        "orcid": normalize_orcid(str(c.get("orcid") or "")),
                        "institution": str(c.get("institution") or "").strip(),
                        "score": float(c.get("score") or 0.0) + 2.5,
                        "source": "scholar_openalex_bridge",
                    }
                )
        if name:
            candidates.extend(
                _local_authorship_candidates(db, author_id=author_id, author_name=name, known_openalex_id=None)
            )
            settled = _pick_top_candidate(_merge_openalex_candidates(candidates), min_score=5.0, min_margin=1.25)
            if not (settled and _should_accept_openalex_candidate(settled, name)):
                titles = [t.strip() for t in (sample_titles or []) if (t or "").strip()]
                if not titles and author_id:
                    titles = get_author_sample_titles(db, str(author_id).strip(), author_name=name, limit=3)
                if titles:
                    candidates.extend(_title_candidates(name, titles[:3], ask))
                else:
                    from alma.openalex.client import search_authors

                    found = ask("openalex:name_search", lambda: search_authors(name, per_page=1), [])
                    if found and found[0].ids.get(OPENALEX):
                        candidates.append(
                            {
                                "openalex_id": found[0].ids[OPENALEX],
                                "display_name": name,
                                "score": 4.5,
                                "source": "openalex_name_search",
                            }
                        )
        result.openalex_candidates = _hydrate_openalex_author_candidates(
            _merge_openalex_candidates(candidates), name or None, source_errors=result.source_errors
        )
        top = _pick_top_candidate(result.openalex_candidates, min_score=5.0, min_margin=1.25)
        chosen_record = top.get("record") if top else None
        for candidate in result.openalex_candidates:
            candidate.pop("record", None)  # the result carries the chosen record; candidates stay plain data
        if top and _should_accept_openalex_candidate(top, name):
            oa = normalize_openalex_id(str(top.get("openalex_id") or ""))
            sources = str(top.get("source") or "")
            result.method = next((m for s, m in _METHOD_BY_SOURCE if s in sources), "name_search")
            result.confidence = max(min(1.0, float(top.get("score") or 0.0) / 12.0), METHOD_CONFIDENCE[result.method])
            result.record = chosen_record
            name = name or str(top.get("display_name") or "").strip()
            stated_orcid = stated_orcid or normalize_orcid(str(top.get("orcid") or "")) or ""
            result.evidence.append(
                ResolutionEvidence(
                    source=sources or result.method,
                    detail=f"Selected OpenAlex author {oa}",
                    score=float(top.get("score") or 0.0),
                    payload={"display_name": str(top.get("display_name") or "").strip()},
                )
            )
        elif result.openalex_candidates:
            first = result.openalex_candidates[0]
            result.confidence = min(1.0, float(first.get("score") or 0.0) / 12.0) if top else 0.0
            result.evidence.append(
                ResolutionEvidence(
                    source="openalex_ambiguous",
                    detail="OpenAlex candidates found but identity confidence was too low",
                    score=float(first.get("score") or 0.0),
                    payload={
                        "top_openalex_id": str(first.get("openalex_id") or "").strip(),
                        "top_display_name": str(first.get("display_name") or "").strip(),
                        "name_alignment": float(first.get("name_alignment") or 0.0),
                    },
                )
            )
    if result.method in METHOD_CONFIDENCE and oa and not result.confidence:
        result.confidence = METHOD_CONFIDENCE[result.method]

    # 6. The S2 author id, from the author's own DOI-identified papers. Not for an
    # id OpenAlex could not confirm: that result is not stored, so the batch would be spent for nothing.
    if use_semantic_scholar and oa and not result.semantic_scholar_id and name:
        dois = [] if result.openalex_unchecked else _own_paper_dois(db, oa)
        if dois:
            result.semantic_scholar_id = ask(
                "s2:own_dois", lambda: _s2_author_id_from_dois(dois, name), None
            )
        else:
            result.steps.append(("s2:own_dois", "skipped"))

    result.author_name = name or None
    result.openalex_id = oa or None
    result.orcid = stated_orcid or None
    result.scholar_id = scholar or None
    result.status = identity_status(result)
    return result


def identity_status(result: AuthorResolutionResult) -> str:
    """The one rule from a resolution to an author's status.

    - ``resolved_auto``: confident, an id to stand on, no conflict;
    - ``needs_manual_review``: an id, some confidence, candidates nobody could
      choose between (OpenAlex keeps Horace B Barlow as two profiles), or two
      ORCIDs for one person;
    - ``error``: nothing found while a source could not be asked, a known
      OpenAlex id OpenAlex could not be asked about (not re-checked, so not
      confirmed), or a known OpenAlex id that OpenAlex no longer has and
      nothing replaced;
    - ``no_match``: every source answered and nobody fits.
    """
    has_id = bool(result.openalex_id or result.scholar_id)
    if result.conflict:
        return "needs_manual_review"
    if result.openalex_unchecked:
        return "error"
    if result.openalex_id_gone:
        # The stored id is dead and the row keeps it: someone picks the successor.
        return "needs_manual_review" if (has_id or result.openalex_candidates) else "error"
    if result.confidence >= ACCEPTED_CONFIDENCE and has_id:
        return "resolved_auto"
    if has_id or result.confidence > 0 or result.openalex_candidates:
        return "needs_manual_review"
    if result.source_errors or result.openalex_id_gone:
        return "error"
    return "no_match"


# -- Rungs ---------------------------------------------------------------------


def _orcid_from_own_authorships(db: sqlite3.Connection, openalex_id: str) -> str | None:
    """The ORCID this author's own authorships carry, only when they agree on exactly one."""
    rows = db.execute(
        "SELECT DISTINCT orcid FROM publication_authors WHERE lower(openalex_id) = lower(?) AND COALESCE(orcid, '') <> ''",
        (openalex_id,),
    ).fetchall()
    found = {normalize_orcid(str(r[0])) for r in rows} - {None, ""}
    return found.pop() if len(found) == 1 else None


def _openalex_from_orcid_authorships(db: sqlite3.Connection, orcid: str) -> str | None:
    """The OpenAlex author id the corpus's authorships give this ORCID, only when they agree on exactly one."""
    rows = db.execute(
        "SELECT DISTINCT openalex_id FROM publication_authors WHERE orcid = ? AND COALESCE(openalex_id, '') <> ''",
        (orcid,),
    ).fetchall()
    found = {normalize_openalex_id(str(r[0])) for r in rows} - {""}
    return found.pop() if len(found) == 1 else None


def _own_paper_dois(db: sqlite3.Connection, openalex_id: str) -> list[str]:
    """This OpenAlex author's own DOIs in the corpus, most cited first (at most ``_S2_BRIDGE_DOIS``)."""
    rows = db.execute(
        "SELECT p.doi FROM publication_authors pa JOIN papers p ON p.id = pa.paper_id "
        "WHERE lower(pa.openalex_id) = lower(?) AND COALESCE(p.doi, '') <> '' "
        "GROUP BY lower(p.doi) ORDER BY MAX(COALESCE(p.cited_by_count, 0)) DESC LIMIT ?",
        (openalex_id, _S2_BRIDGE_DOIS),
    ).fetchall()
    return [d for d in (normalize_doi(r[0]) for r in rows) if d]


def _s2_author_id_from_dois(dois: list[str], name: str) -> str | None:
    """The S2 author named on the author's own papers, from ONE S2 paper batch.

    Each paper is identified by its DOI on both sides, so no title search and
    no guess: the S2 row must carry the requested DOI, and the S2 author must
    carry the author's name (initials allowed). The id that most papers agree
    on wins; a tie (S2 keeps this person as two profiles) answers None. A batch
    that answered nothing because S2 failed raises, so the caller keeps the
    author eligible instead of reading "no S2 profile".
    """
    from alma.application.ingest import paper_from_s2
    from alma.discovery.semantic_scholar import fetch_vectors_for_identifiers, s2_lookup_id

    requested = {
        lookup: doi.lower() for doi in dois if (lookup := s2_lookup_id("doi", doi))
    }
    outcome = fetch_vectors_for_identifiers(list(requested), fields=",".join(_S2_BRIDGE_FIELDS))
    observed_at = utcnow().isoformat()
    votes: Counter[str] = Counter()
    for asked, row in outcome.rows_by_requested_id.items():
        paper = paper_from_s2(row, projection=_S2_BRIDGE_FIELDS, observed_at=observed_at)
        if (paper.ids.get("doi") or "").lower() != requested.get(asked):
            continue  # not provably the paper we asked for
        named = {
            a.ids["s2"] for a in (paper.authorships.value or ()) if a.ids.get("s2") and _author_name_alignment(name, a.name) >= 0.84
        }
        votes.update(named)
    if not votes:
        if outcome.retryable_ids:
            raise SourceRequestError(
                f"Semantic Scholar paper batch failed for {len(outcome.retryable_ids)} of {len(requested)} DOIs",
                source="semantic_scholar",
            )
        return None
    ranked = votes.most_common(2)
    if len(ranked) > 1 and ranked[0][1] == ranked[1][1]:
        return None
    return ranked[0][0]


def _title_candidates(
    name: str, titles: list[str], ask: Callable[[str, Callable[[], Any], Any], Any]
) -> list[dict[str, Any]]:
    """OpenAlex authors from title samples, validated: last on the ladder, and paid.

    A hit counts only when it is the same paper by the papers' one title rule
    (`_accept_match`) and one of its authors carries the author's name (the one
    name rule, `_author_name_alignment`, ≥ 0.86). Before, any work with 55 %
    title similarity and a matching surname counted.
    """
    from alma.openalex.client import search_works_by_title
    from alma.services.title_resolution import _accept_match

    found: dict[str, dict[str, Any]] = {}
    for title in titles:
        for work in ask("openalex:title", lambda t=title: search_works_by_title(t, per_page=5), []):
            same_paper, similarity = _accept_match(title, None, str(work.get("display_name") or work.get("title") or ""), None)
            if not same_paper:
                continue
            for authorship in work.get("authorships") or []:
                author = (authorship or {}).get("author") or {}
                aid = normalize_openalex_id(str(author.get("id") or ""))
                alignment = _author_name_alignment(name, str(author.get("display_name") or ""))
                if not aid or alignment < 0.86:
                    continue
                bucket = found.setdefault(
                    aid,
                    {"openalex_id": aid, "display_name": str(author.get("display_name") or ""), "score": 0.0,
                     "name_alignment": round(alignment, 3), "matched_titles": [], "source": "openalex_metadata"},
                )
                bucket["score"] = round(
                    float(bucket["score"]) + similarity * 6 + min(2.0, int(work.get("cited_by_count") or 0) / 400.0) + alignment * 4,
                    3,
                )
                bucket["matched_titles"].append(title)
    return sorted(found.values(), key=lambda c: float(c["score"]), reverse=True)


# -- Persistence ---------------------------------------------------------------


def sticky_resolution_status(db: sqlite3.Connection, author_id: str, status: str, *, contradiction: bool) -> str:
    """The status to write, keeping a person's verdict.

    ``dismissed`` is the terminal answer to an identity gap. A later unattended
    retry that finds nothing again must not reopen it, or the author comes back
    to the attention list. Only a real identity replaces it.

    ``resolved_manual`` (ids a person typed) stays unless the check found a
    ``contradiction``: a typed OpenAlex id OpenAlex no longer has, an ORCID
    conflict, or an id another author holds. Then the new status replaces it,
    so a mistyped id is flagged on the author. A ladder that merely could not
    confirm (only a Scholar id saved, an ORCID OpenAlex has no profile for) is
    not a contradiction (release audit F16). ``contradiction`` is required so no
    caller can forget to say.
    """
    if status == "resolved_manual":
        return status
    row = db.execute(
        "SELECT id_resolution_status FROM authors WHERE id = ?", (author_id,)
    ).fetchone()
    current = row[0] if row else None
    if current == "resolved_manual" and (status == "resolved_auto" or not contradiction):
        return "resolved_manual"
    if current == "dismissed" and status != "resolved_auto":
        return "dismissed"
    return status


def persist_identity_result(
    db: sqlite3.Connection,
    author_id: str,
    result: AuthorResolutionResult,
    *,
    now: str | None = None,
) -> dict[str, Any]:
    """THE identity writer: every resolution lands on its author row here, nowhere else.

    Writes, in one statement, the ids nobody else holds (``identifier_owner``,
    the one ownership rule; an id another author holds is never copied, the way
    out is a merge), the name when the row has none or only its id, and the status, method,
    confidence, reason and evidence. An OpenAlex id another author holds sends
    this one to review and the reason names the owner. Then, on the same
    connection: the OpenAlex profile through the one profile writer, only when
    the record is the row's own author (a merge redirect can name another
    cluster), and the hydration ledger for every id the row just gained.

    A result that is ``error`` only because sources could not be asked
    (``result.outage``) is no answer: the row is left exactly as it was (ids,
    status, method, reason, evidence) and the return says ``kept_outage``, for
    every caller alike (release audit F4). A dead OpenAlex id is an answer and
    is stored. The status goes through :func:`sticky_resolution_status`, with
    the contradictions this result carries.

    No network; a helper, not a write unit: it commits through
    ``commit_unless_gated`` (a no-op inside the caller's unit). A database
    error propagates (it used to be logged and dropped). Returns what it did,
    for the caller's Activity log: ``status`` written (or ``kept_outage``),
    ``refused`` ({column: owner}), ``gained`` (columns), ``profile`` (the
    writer's summary or None).
    """
    from alma.application.author_profile import apply_author_profile_update, identifier_owner
    from alma.services.author_hydrate import enqueue_pending_author_hydration

    timestamp = now or utcnow().isoformat()
    columns = ("openalex_id", "orcid", "semantic_scholar_id", "scholar_id")
    before = db.execute(
        f"SELECT {', '.join(columns)}, name FROM authors WHERE id = ?", (author_id,)  # noqa: S608 (fixed columns)
    ).fetchone()
    if before is None:
        raise LookupError(f"author {author_id} does not exist")
    if result.outage:
        logger.info("Identity of %s not changed: %s", author_id, result.reason)
        return {"status": KEPT_OUTAGE, "refused": {}, "gained": [], "profile": None}

    wanted = {
        "openalex_id": normalize_openalex_id(result.openalex_id or "") or None,
        "orcid": normalize_orcid(result.orcid) if result.orcid else None,
        "semantic_scholar_id": str(result.semantic_scholar_id or "").strip() or None,
        "scholar_id": str(result.scholar_id or "").strip() or None,
    }
    updates: list[str] = []
    params: list[Any] = []
    refused: dict[str, str] = {}
    for column, value in wanted.items():
        if not value:
            continue
        owner = identifier_owner(db, column, value, author_id)
        if owner:
            logger.warning("Not copying %s %s to %s: author %s holds it", column, value, author_id, owner)
            refused[column] = owner
            continue
        updates.append(f"{column} = COALESCE(NULLIF({column}, ''), ?)")
        params.append(value)
    if result.author_name:
        # A name is filled when the row has none or only a placeholder (its own id,
        # as Add author writes before the lookup); a real name is never replaced.
        updates.append(
            "name = CASE WHEN COALESCE(TRIM(name), '') = '' "
            "OR name IN (id, COALESCE(openalex_id, ''), COALESCE(orcid, ''), COALESCE(scholar_id, '')) "
            "THEN ? ELSE name END"
        )
        params.append(result.author_name)

    status, reason = result.status, result.reason
    if "openalex_id" in refused:
        owner_name = db.execute("SELECT name FROM authors WHERE id = ?", (refused["openalex_id"],)).fetchone()
        status = "needs_manual_review"
        reason = (
            f"duplicate openalex_id {wanted['openalex_id']}: already assigned to "
            f"'{owner_name[0] if owner_name else '?'}' ({refused['openalex_id']}); {reason}"
        )[:1000]
    status = sticky_resolution_status(
        db, author_id, status, contradiction=bool(result.openalex_id_gone or result.conflict or refused)
    )
    updates.extend(
        [
            "id_resolution_status = ?",
            "id_resolution_method = ?",
            "id_resolution_confidence = ?",
            "id_resolution_reason = ?",
            "id_resolution_evidence = ?",
            "id_resolution_updated_at = ?",
        ]
    )
    params.extend(
        [
            status,
            result.method,
            float(result.confidence or 0.0),
            reason,
            json.dumps(result.to_dict(), ensure_ascii=False),
            timestamp,
            author_id,
        ]
    )
    db.execute(f"UPDATE authors SET {', '.join(updates)} WHERE id = ?", params)  # noqa: S608 (fixed columns)

    after = db.execute(
        f"SELECT {', '.join(columns)} FROM authors WHERE id = ?", (author_id,)  # noqa: S608 (fixed columns)
    ).fetchone()
    gained = [c for c in columns if not str(before[c] or "").strip() and str(after[c] or "").strip()]

    profile = None
    record = result.record
    if record is not None and normalize_openalex_id(record.ids.get(OPENALEX) or "") == normalize_openalex_id(
        str(after["openalex_id"] or "")
    ):
        profile = apply_author_profile_update(db, author_id, record)
    if gained:
        # Identifier acquisition is the author's equivalent of a paper insert: it
        # joins the hydration lane now, not at a later maintenance sweep.
        enqueue_pending_author_hydration(db, author_id, priority="low", reason="identity_resolved")
    commit_unless_gated(db, label="persist_identity_result")
    return {"status": status, "refused": refused, "gained": gained, "profile": profile}
