"""Hierarchical author-identity resolver.

Single responsibility: given one partial author record (any combination
of ``author_name`` / ``openalex_id`` / ``scholar_id`` / ``orcid`` /
``sample_titles``), return a scored identity bundle that an upstream
caller can persist on the ``authors`` row.

This module layers a tiered, auditable cascade on top of the existing
``core.resolution.resolve_author_identity`` backbone. The older resolver
produced a ``status`` + ``confidence`` but didn't expose which tier
fired or preserve cross-source evidence from preprint venues (arXiv /
bioRxiv / psyRxiv). This one does both, so the Settings UI can surface
"resolved via ORCID" / "resolved via preprint coauthor overlap" /
"needs manual review" with calibrated confidences.

Tiers, in priority order:

    1.00  ``orcid_direct``          ORCID + OpenAlex match via the one author lookup (``fetch_author_record``, by ORCID)
    0.95  ``openalex_provided``     Caller supplied a valid OpenAlex author id
    0.90  ``scholar_bridge``        Google Scholar → OpenAlex via bridge
    0.85  ``semantic_scholar``      S2 paper match surfaces preprint externalIds
    0.80  ``title_overlap``         Name match + ≥ 3 titles in S2/OA hit
    0.70  ``coauthor_overlap``      Name match + ≥ 3 coauthors overlap
    0.60  ``name_affiliation``      Name match + affiliation token overlap
   <0.60  ``needs_manual_review``   No tier crossed — surface for human review

Accepted threshold is 0.70. Below that we persist the top candidate
with ``id_resolution_status = 'needs_manual_review'`` and flag in the UI.
"""

from __future__ import annotations

import json
import logging
import sqlite3
from dataclasses import dataclass, field
from typing import Any

from alma.core.db_write import commit_unless_gated
from alma.core.fetch_outcome import SourceRequestError
from alma.core.resolution import (
    AuthorResolutionResult,
    get_author_sample_titles,
    resolve_author_identity,
)
from alma.core.time import utcnow
from alma.core.utils import normalize_doi, normalize_orcid

logger = logging.getLogger(__name__)

ACCEPTED_CONFIDENCE = 0.70


@dataclass(slots=True)
class IdentityEvidence:
    """A single piece of identity evidence contributed by one source."""

    source: str
    detail: str
    confidence: float
    payload: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class HierarchicalIdentity:
    """Scored identity bundle ready for persistence."""

    author_name: str | None = None
    openalex_id: str | None = None
    scholar_id: str | None = None
    orcid: str | None = None
    semantic_scholar_id: str | None = None
    preprint_ids: dict[str, str] = field(default_factory=dict)  # {"arxiv": "...", "biorxiv": "..."}
    method: str = "none"
    confidence: float = 0.0
    status: str = "no_match"  # resolved_auto / needs_manual_review / no_match / error
    accepted: bool = False
    evidence: list[IdentityEvidence] = field(default_factory=list)
    #: Provider requests that failed during resolution (ledger 106 step 6a).
    #: Nothing found + any failure = ``error`` (ask again), never ``no_match``.
    source_errors: list[SourceRequestError] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "author_name": self.author_name,
            "openalex_id": self.openalex_id,
            "scholar_id": self.scholar_id,
            "orcid": self.orcid,
            "semantic_scholar_id": self.semantic_scholar_id,
            "preprint_ids": self.preprint_ids,
            "method": self.method,
            "confidence": round(self.confidence, 3),
            "status": self.status,
            "accepted": self.accepted,
            "source_errors": [str(e) for e in self.source_errors],
            "evidence": [
                {
                    "source": e.source,
                    "detail": e.detail,
                    "confidence": round(e.confidence, 3),
                    "payload": e.payload,
                }
                for e in self.evidence
            ],
        }


# -- Preprint triangulation -----------------------------------------------------


_PREPRINT_EXTERNAL_IDS = {
    "ArXiv": "arxiv",
    "BioRxiv": "biorxiv",
    "PsyRxiv": "psyrxiv",
    "PsyArXiv": "psyrxiv",
    "MedRxiv": "medrxiv",
    "ChemRxiv": "chemrxiv",
}


def _preprint_hints_from_titles(
    author_name: str,
    sample_titles: list[str],
    *,
    source_errors: list[SourceRequestError],
    max_papers: int = 6,
) -> tuple[dict[str, str], list[IdentityEvidence]]:
    """Query Semantic Scholar for sample titles, extract preprint external IDs.

    S2 stores arXiv / bioRxiv / psyRxiv / medRxiv / chemRxiv identifiers
    in ``externalIds`` when the record originated from a preprint server.
    This gives us a second axis of author confirmation: if every title
    in ``sample_titles`` that resolves on S2 lists the same author as a
    preprint contributor, we gain preprint-level triangulation evidence.
    """
    evidence: list[IdentityEvidence] = []
    preprint_ids: dict[str, str] = {}
    if not sample_titles:
        return preprint_ids, evidence

    try:
        from alma.discovery.semantic_scholar import match_paper_by_title
    except Exception as exc:
        logger.debug("S2 preprint search unavailable: %s", exc)
        return preprint_ids, evidence

    normalized_author = (author_name or "").strip().lower()
    titles_to_try = list(sample_titles[:max_papers])
    matches = 0

    for title in titles_to_try:
        if not title:
            continue
        # `/paper/search/match` returns the RAW S2 row, which is what this
        # function needs: it reads `externalIds` for preprint identifiers. The
        # old `search_papers` path returned ALMa's normalized candidate, which
        # has no `externalIds` key at all — so `ext_ids` was always `{}` and
        # this loop never extracted a single preprint id.
        try:
            best = match_paper_by_title(title)
        except SourceRequestError as exc:
            logger.debug("S2 title match failed for %r: %s", title[:40], exc)
            source_errors.append(exc)
            continue
        if not best:
            continue

        # Extract preprint external IDs.
        ext_ids = best.get("externalIds") or {}
        if not isinstance(ext_ids, dict):
            continue
        for s2_name, our_name in _PREPRINT_EXTERNAL_IDS.items():
            raw = str(ext_ids.get(s2_name) or "").strip()
            if raw and our_name not in preprint_ids:
                preprint_ids[our_name] = raw

        # Confirm the S2 paper lists our author. Raw rows carry `authors` as a
        # list of `{authorId, name}` dicts, not a flattened string.
        authors_csv = ", ".join(
            str(a.get("name") or "")
            for a in (best.get("authors") or [])
            if isinstance(a, dict)
        ).lower()
        if normalized_author and normalized_author in authors_csv:
            matches += 1

    if preprint_ids or matches:
        evidence.append(
            IdentityEvidence(
                source="semantic_scholar_preprint",
                detail=(
                    f"S2 confirmed {matches}/{len(titles_to_try)} sample titles; "
                    f"preprint IDs: {', '.join(preprint_ids.keys()) or 'none'}"
                ),
                confidence=min(0.85, 0.4 + 0.15 * matches),
                payload={"preprint_ids": preprint_ids, "sample_hits": matches},
            )
        )
    return preprint_ids, evidence


# -- Tier cascade --------------------------------------------------------------


def _tier_from_core_result(result: AuthorResolutionResult) -> tuple[str, float]:
    """Map the core resolver's evidence trail to an explicit tier + confidence.

    The core resolver already produced a 0-1 confidence. We re-label it
    with an explicit tier name so the UI can render "resolved via ORCID"
    vs "resolved via title overlap" accurately. If two sources
    contributed, the higher-confidence tier wins.
    """
    sources = {str(e.source or "") for e in result.evidence}
    confidence = float(result.confidence or 0.0)

    if "orcid_openalex" in sources or (result.orcid and result.openalex_id and confidence >= 0.90):
        return "orcid_direct", max(confidence, 1.00 if confidence >= 0.9 else confidence)
    if "provided_openalex" in sources:
        return "openalex_provided", max(confidence, 0.95)
    if "scholar_openalex_bridge" in sources:
        return "scholar_bridge", max(confidence, 0.90)
    if "openalex_metadata" in sources:
        return "title_overlap", max(confidence, 0.80)
    if "local_authorship" in sources:
        return "coauthor_overlap", max(confidence, 0.70)
    if "openalex_name_search" in sources:
        return "name_affiliation", max(confidence, 0.60)
    return "none", confidence


def resolve_identity_hierarchical(
    db: sqlite3.Connection,
    *,
    author_id: str | None = None,
    author_name: str | None = None,
    openalex_id: str | None = None,
    scholar_id: str | None = None,
    orcid: str | None = None,
    sample_titles: list[str] | None = None,
    use_semantic_scholar: bool = True,
    use_orcid: bool = True,
    use_preprints: bool = True,
    accepted_confidence: float = ACCEPTED_CONFIDENCE,
) -> HierarchicalIdentity:
    """Run the full tiered cascade and return a scored identity bundle.

    Callers that already have an ``author_id`` in the local ``authors``
    table can pass it — the helper will fill in ``author_name`` and
    ``sample_titles`` from the database when the caller doesn't supply
    them.

    This delegates the heavy candidate enumeration to the existing
    ``resolve_author_identity`` in ``core.resolution``, then layers
    preprint triangulation and tier re-labelling on top. Returns a
    fully-formed :class:`HierarchicalIdentity` ready for
    :func:`persist_identity_result`.
    """
    resolved_titles = list(sample_titles or [])
    if author_id and not resolved_titles:
        try:
            resolved_titles = get_author_sample_titles(
                db,
                str(author_id).strip(),
                author_name=author_name,
                openalex_id=openalex_id,
                limit=6,
            )
        except Exception as exc:
            logger.debug("sample-title enrichment failed for %s: %s", author_id, exc)
            resolved_titles = []

    # No catch-all here: a crash or a network-off refusal used to become a
    # persisted `no_match`. It now fails the caller's job loudly and nothing is
    # written; failed provider requests come back in `source_errors`.
    core_result = resolve_author_identity(
        db,
        author_id=author_id,
        author_name=author_name,
        openalex_id=openalex_id,
        scholar_id=scholar_id,
        orcid=orcid,
        sample_titles=resolved_titles,
        use_semantic_scholar=use_semantic_scholar,
        use_orcid=use_orcid,
    )

    method, confidence = _tier_from_core_result(core_result)

    bundle = HierarchicalIdentity(
        source_errors=list(core_result.source_errors),
        author_name=core_result.author_name,
        openalex_id=core_result.openalex_id,
        scholar_id=core_result.scholar_id,
        orcid=core_result.orcid,
        method=method,
        confidence=confidence,
        evidence=[
            IdentityEvidence(
                source=str(e.source),
                detail=str(e.detail),
                confidence=min(1.0, float(e.score or 0.0) / 12.0),
                payload=dict(e.payload or {}),
            )
            for e in core_result.evidence
        ],
    )

    # Preprint triangulation — independent signal that can upgrade the
    # tier when the core resolver landed something weak but S2 confirms
    # the same author on matching preprints.
    if use_preprints and bundle.author_name:
        try:
            preprint_ids, preprint_evidence = _preprint_hints_from_titles(
                bundle.author_name,
                resolved_titles,
                source_errors=bundle.source_errors,
            )
            bundle.preprint_ids = preprint_ids
            bundle.evidence.extend(preprint_evidence)
            if preprint_evidence:
                top = max(e.confidence for e in preprint_evidence)
                bundle.confidence = max(bundle.confidence, top)
                if bundle.method in {"none", "name_affiliation"} and top >= 0.70:
                    bundle.method = "semantic_scholar"
        except Exception as exc:
            logger.debug("preprint triangulation failed: %s", exc)

    # Semantic Scholar authorId (not just preprint IDs) — fetch if we
    # already have an OpenAlex id so the bundle is complete for downstream
    # consumers that key on S2. Bridged through a paper both sides identify:
    # the S2 match must carry the DOI of one of this author's own papers.
    if use_semantic_scholar and bundle.openalex_id and bundle.semantic_scholar_id is None:
        try:
            bundle.semantic_scholar_id = _lookup_s2_author_id(
                bundle.author_name or "",
                resolved_titles,
                own_dois=_own_paper_dois(db, bundle.openalex_id),
                source_errors=bundle.source_errors,
            )
        except Exception as exc:
            logger.debug("S2 authorId lookup failed: %s", exc)

    bundle.status = identity_status(
        bundle, core_status=core_result.status, accepted_confidence=accepted_confidence
    )
    bundle.accepted = bundle.status == "resolved_auto"

    return bundle


def identity_status(bundle: HierarchicalIdentity, *, core_status: str, accepted_confidence: float) -> str:
    """The one rule from a scored bundle to an author's resolution status.

    - ``resolved_auto``: confident and an id to stand on;
    - ``needs_manual_review``: an id, some confidence, or candidates the core
      resolver could not choose between. Before, a core answer of "two
      candidates, too close to call" (OpenAlex keeps Horace B Barlow as two
      profiles) had no id and no confidence and was flattened to ``no_match``,
      so the candidates never reached review (ledger 106 step 6d);
    - ``error``: nothing found while a source could not be asked (6a);
    - ``no_match``: every source answered and nobody fits.
    """
    if bundle.confidence >= accepted_confidence and (bundle.openalex_id or bundle.scholar_id):
        return "resolved_auto"
    if bundle.openalex_id or bundle.scholar_id or bundle.confidence > 0 or core_status == "needs_manual_review":
        return "needs_manual_review"
    if bundle.source_errors:
        return "error"
    return "no_match"


def _own_paper_dois(db: sqlite3.Connection, openalex_id: str) -> frozenset[str]:
    """Normalised DOIs of the papers this OpenAlex author is listed on locally."""
    rows = db.execute(
        "SELECT DISTINCT p.doi FROM publication_authors pa JOIN papers p ON p.id = pa.paper_id "
        "WHERE lower(pa.openalex_id) = lower(?) AND COALESCE(p.doi, '') <> ''",
        (openalex_id,),
    ).fetchall()
    return frozenset(d for d in ((normalize_doi(r[0]) or "").lower() for r in rows) if d)


def _lookup_s2_author_id(
    author_name: str,
    sample_titles: list[str],
    *,
    own_dois: frozenset[str],
    source_errors: list[SourceRequestError],
) -> str | None:
    """S2 authorId from a paper both sides identify (ledger 106 steps 6c/6d).

    A title match plus an exact name was too weak a bridge to store (a wrong
    id would feed S2 numbers into the profile): the S2 paper must also carry
    the DOI of one of the author's own papers (``own_dois``). No own DOI, no id.

    Requires the RAW S2 row: it reads `authors[].authorId`, and ALMa's
    normalized candidate flattens `authors` to a comma-joined *string*. Against
    that shape `for a in paper["authors"]` iterated characters and `a.get(...)`
    raised `AttributeError`, which the caller swallowed — so this lookup could
    never succeed whenever the search actually returned something.
    """
    if not author_name or not sample_titles or not own_dois:
        return None
    try:
        from alma.discovery.semantic_scholar import match_paper_by_title
    except Exception:
        return None

    needle = author_name.strip().lower()
    for title in sample_titles[:3]:
        try:
            paper = match_paper_by_title(title)
        except SourceRequestError as exc:
            source_errors.append(exc)
            continue
        if not paper:
            continue
        external = paper.get("externalIds") if isinstance(paper.get("externalIds"), dict) else {}
        if (normalize_doi(str(external.get("DOI") or "")) or "").lower() not in own_dois:
            continue  # not provably one of this author's papers
        for a in paper.get("authors") or []:
            if not isinstance(a, dict):
                continue
            if str(a.get("name") or "").strip().lower() == needle:
                author_id = str(a.get("authorId") or "").strip()
                if author_id:
                    return author_id
    return None


# -- Persistence ---------------------------------------------------------------


def sticky_resolution_status(db: sqlite3.Connection, author_id: str, status: str) -> str:
    """The status to write, keeping a user's "can't identify" verdict.

    ``dismissed`` is the terminal answer to an identity gap. A later unattended
    retry that finds nothing again must not reopen it, or the author comes back
    to the attention list. Only a real identity replaces it.
    """
    if status in {"resolved_auto", "resolved_manual"}:
        return status
    row = db.execute(
        "SELECT id_resolution_status FROM authors WHERE id = ?", (author_id,)
    ).fetchone()
    return "dismissed" if row and row[0] == "dismissed" else status


def _identifier_owner(db: sqlite3.Connection, column: str, value: str, author_id: str) -> str | None:
    """The other author row holding this identifier, if any (case-insensitive)."""
    row = db.execute(
        f"SELECT id FROM authors WHERE lower(trim({column})) = lower(?) AND id != ? LIMIT 1",  # noqa: S608 (fixed columns)
        (value, author_id),
    ).fetchone()
    return (row["id"] if isinstance(row, sqlite3.Row) else row[0]) if row else None


def persist_identity_result(
    db: sqlite3.Connection,
    author_id: str,
    result: HierarchicalIdentity,
    *,
    now: str | None = None,
) -> None:
    """Write the tier + confidence + evidence onto the ``authors`` row.

    The three ``id_resolution_*`` columns are guaranteed by the startup
    schema (bootstrap DDL + ``core.migrations``). Evidence is serialised
    as JSON so the UI can re-hydrate it without shipping a second join.
    """
    timestamp = now or utcnow().isoformat()
    evidence_blob = json.dumps(result.to_dict(), ensure_ascii=False)

    updates: list[str] = []
    params: list[Any] = []

    if result.openalex_id:
        updates.append("openalex_id = COALESCE(NULLIF(openalex_id, ''), ?)")
        params.append(result.openalex_id)
    if result.scholar_id:
        updates.append("scholar_id = COALESCE(NULLIF(scholar_id, ''), ?)")
        params.append(result.scholar_id)
    # Identifiers another author already holds are not copied (the way out is
    # a merge, not a second owner). The S2 author id is kept too (ledger 106
    # step 6c): the S2 hydration lane reads it, and only merges wrote it before.
    for column, value, label in (
        ("orcid", normalize_orcid(result.orcid) if result.orcid else None, "ORCID"),
        ("semantic_scholar_id", str(result.semantic_scholar_id or "").strip() or None, "S2 author id"),
    ):
        if not value:
            continue
        owner = _identifier_owner(db, column, value, author_id)
        if owner:
            logger.warning(
                "Skipping %s %s for %s during identity persistence; already owned by %s", label, value, author_id, owner
            )
            continue
        updates.append(f"{column} = COALESCE(NULLIF({column}, ''), ?)")
        params.append(value)

    updates.extend(
        [
            "id_resolution_status = ?",
            "id_resolution_method = ?",
            "id_resolution_confidence = ?",
            "id_resolution_evidence = ?",
            "id_resolution_updated_at = ?",
        ]
    )
    params.extend(
        [
            sticky_resolution_status(db, author_id, result.status),
            result.method,
            float(result.confidence or 0.0),
            evidence_blob,
            timestamp,
        ]
    )

    sql = f"UPDATE authors SET {', '.join(updates)} WHERE id = ?"
    params.append(author_id)
    try:
        db.execute(sql, params)
        # Caller-owns-transaction: no-op when persisted inside a gated unit
        # (the caller commits the whole unit); commit standalone via the
        # background-sweep callers. See db_write.commit_unless_gated.
        commit_unless_gated(db, label="persist_identity_result")
    except (sqlite3.IntegrityError, sqlite3.OperationalError) as exc:
        logger.warning("persist_identity_result failed for %s: %s", author_id, exc)


