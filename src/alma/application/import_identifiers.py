"""Batch import by identifier: DOIs, arXiv ids and OpenAlex work ids, one per line.

Two halves. :func:`parse_identifier_lines` is THE reader of a pasted list or a
``.txt`` file: it trims each line, strips the DOI resolver and ``doi:``
prefixes, lower-cases DOIs, drops blank lines, ``#`` comments and duplicates,
and returns every other line it cannot read with the reason, so nothing is
dropped silently. Titles are not identifiers: a title search can pick the
wrong work, and a title-only import must be staged for the user to confirm
(D4), which this path does not do.

:func:`import_identifiers` is the batch job. Each identifier goes through the
one save owner, `openalex_manual.save_online_search_result`, which resolves the
work over the network BEFORE it opens its write unit, so the database is never
locked across a provider call. The batch reports one outcome per identifier
and writes one child Activity row per chunk under its own job.
"""

from __future__ import annotations

import logging
import re
import sqlite3
from collections.abc import Iterable
from dataclasses import asdict, dataclass

from alma.core.fetch_outcome import SourceRequestError
from alma.core.network_policy import ExternalAccessError
from alma.core.operations.batch_outcome import batch_outcome
from alma.core.resolution import arxiv_doi, extract_arxiv_id
from alma.core.time import utcnow
from alma.core.utils import canonical_lookup_doi, is_doi_shaped
from alma.openalex.client import normalize_openalex_work_id

logger = logging.getLogger(__name__)

#: The ``doi:`` label in front of a DOI, with the space people type after it.
_DOI_LABEL_RE = re.compile(r"^doi:\s*", re.IGNORECASE)
_OPENALEX_WORK_RE = re.compile(r"^W\d+$")
_BARE_ARXIV_RE = re.compile(r"^\d{4}\.\d{4,5}(?:v\d+)?$")

#: Identifiers per child Activity row: small enough to show progress, large
#: enough that a list of hundreds does not flood Activity with rows.
CHUNK_SIZE = 25

#: The outcomes of one identifier, in the order the result counts them.
OUTCOMES = ("imported", "already_in_library", "not_resolved", "failed")


@dataclass(frozen=True)
class ParsedIdentifier:
    """One identifier read from a line: its kind and the form it is looked up by."""

    line: int
    text: str
    kind: str  # "doi" | "arxiv" | "openalex"
    value: str  # lower-case DOI (an arXiv id as its arXiv DOI) or the bare ``W…`` id


@dataclass(frozen=True)
class RejectedLine:
    """A line that is no identifier, with the reason it was refused."""

    line: int
    text: str
    reason: str


@dataclass(frozen=True)
class IdentifierList:
    """What a list of lines held: the identifiers, the refused lines, the duplicates dropped."""

    identifiers: tuple[ParsedIdentifier, ...]
    rejected: tuple[RejectedLine, ...]
    duplicates: int


def parse_identifier_text(text: str) -> IdentifierList:
    """Read pasted text or a ``.txt`` file's content: one identifier per line."""
    return parse_identifier_lines((text or "").splitlines())


def parse_identifier_lines(lines: Iterable[str]) -> IdentifierList:
    """Read one identifier per line. THE sanitizer of batch import by identifier.

    Blank lines and lines starting with ``#`` are skipped. A line is trimmed,
    then read as a DOI (resolver prefixes and the ``doi:`` label stripped,
    lower-cased), an OpenAlex work id (bare or an openalex.org link) or an
    arXiv id (bare, ``arXiv:`` or an arxiv.org link; kept as its arXiv DOI).
    An identifier seen before, in any spelling, is counted as a duplicate.
    Any other line is returned in ``rejected`` with its line number and reason.
    """
    identifiers: list[ParsedIdentifier] = []
    rejected: list[RejectedLine] = []
    seen: set[str] = set()
    duplicates = 0
    for number, raw in enumerate(lines, start=1):
        text = str(raw or "").strip()
        # Blank lines and comments are layout, not data.
        if not text or text.startswith("#"):
            continue
        kind, value, reason = _read_identifier(text)
        if kind is None:
            rejected.append(RejectedLine(line=number, text=text, reason=reason))
            continue
        # The same paper written twice (another spelling of one DOI) is imported once.
        if value in seen:
            duplicates += 1
            continue
        seen.add(value)
        identifiers.append(ParsedIdentifier(line=number, text=text, kind=kind, value=value))
    return IdentifierList(
        identifiers=tuple(identifiers), rejected=tuple(rejected), duplicates=duplicates
    )


def _read_identifier(text: str) -> tuple[str | None, str, str]:
    """``(kind, value, "")`` for an identifier, ``(None, "", reason)`` for anything else."""
    body = _DOI_LABEL_RE.sub("", text)
    # One identifier per line: a second word means a title or a note, never an id.
    if re.search(r"\s", body):
        return (
            None,
            "",
            "More than one word: give one identifier per line (titles are not accepted)",
        )
    # A DOI, through the shared lookup normalizer (prefixes stripped, lower-cased).
    doi = canonical_lookup_doi(body)
    if doi and is_doi_shaped(doi):
        if doi.startswith("10.48550/arxiv."):
            return "arxiv", doi, ""
        return "doi", doi, ""
    # An OpenAlex work id, bare or as an openalex.org link (no other site's path).
    if _OPENALEX_WORK_RE.match(body.upper()) or "openalex.org/" in body.lower():
        work_id = normalize_openalex_work_id(body).upper()
        if _OPENALEX_WORK_RE.match(work_id):
            return "openalex", work_id, ""
    # An arXiv id, bare or named as arXiv: kept as the DOI arXiv registers for it.
    if _BARE_ARXIV_RE.match(body) or "arxiv" in body.lower():
        arxiv_id = extract_arxiv_id(body)
        if arxiv_id:
            return "arxiv", arxiv_doi(arxiv_id).lower(), ""
    return None, "", "Not a DOI, arXiv id or OpenAlex work id"


def import_identifiers(
    db: sqlite3.Connection,
    identifiers: Iterable[ParsedIdentifier],
    *,
    job_id: str,
    action: str,
    collection_name: str | None = None,
    collection_ids: list[str] | None = None,
    reading_status: str | None = None,
) -> dict:
    """Save every identifier through the online-save owner, one outcome each.

    Runs inside the batch's Activity job ``job_id``. Each chunk of
    `CHUNK_SIZE` identifiers is a child Activity row that names the job as its
    parent. Outcomes: ``imported`` (the action landed on a paper that was not
    in the Library), ``already_in_library`` (it was; the action still applies:
    a monotonic rating upgrade, the collections), ``not_resolved`` (no provider
    knows it, or it is part of another paper), ``failed`` (a provider failed).
    A provider that fails (refused, throttled, down, network off) stops the
    batch: the identifiers after it are ``failed`` as not tried, so a rerun of
    the same list picks them up.
    """
    from alma.api.scheduler import add_job_log, is_cancellation_requested, set_job_status

    items = list(identifiers)
    total = len(items)
    outcomes: list[dict] = []
    stop_reason: str | None = None
    tried = failed = 0
    for start in range(0, total, CHUNK_SIZE):
        chunk = items[start : start + CHUNK_SIZE]
        child_id = f"{job_id}_part_{start // CHUNK_SIZE + 1}"
        label = f"Identifiers {start + 1}-{start + len(chunk)} of {total}"
        set_job_status(
            child_id,
            status="running",
            parent_job_id=job_id,
            trigger_source="user",
            message=label,
            started_at=utcnow().isoformat(),
            processed=0,
            total=len(chunk),
        )
        chunk_outcomes: list[dict] = []
        chunk_tried = chunk_failed = 0
        for item in chunk:
            # A stop asked for in Activity ends the batch at the next identifier.
            if stop_reason is None and is_cancellation_requested(job_id):
                stop_reason = "the import was cancelled"
            if stop_reason is not None:
                chunk_outcomes.append(_outcome(item, "failed", reason=f"Not tried: {stop_reason}"))
                continue
            outcome, provider_failure = _import_one(
                db,
                item,
                job_id=job_id,
                action=action,
                collection_name=collection_name,
                collection_ids=collection_ids,
                reading_status=reading_status,
            )
            chunk_tried += 1
            chunk_failed += outcome["outcome"] in ("not_resolved", "failed")
            chunk_outcomes.append(outcome)
            stop_reason = provider_failure
            add_job_log(
                job_id,
                f"{item.text}: {outcome['outcome'].replace('_', ' ')}"
                + (f" ({outcome['reason']})" if outcome.get("reason") else ""),
                level=(
                    "INFO"
                    if outcome["outcome"] in ("imported", "already_in_library")
                    else "WARNING"
                ),
                step=f"identifier.{outcome['outcome']}",
                data={"line": item.line, "value": item.value, "paper_id": outcome.get("paper_id")},
            )
            if stop_reason is not None:
                add_job_log(
                    job_id,
                    f"Stopped: {stop_reason}; the identifiers after it are not tried",
                    level="ERROR",
                    step="stopped",
                    data={"tried": len(outcomes) + len(chunk_outcomes), "total": total},
                )
        tried += chunk_tried
        failed += chunk_failed
        outcomes.extend(chunk_outcomes)
        chunk_counts = _counts(chunk_outcomes)
        set_job_status(
            child_id,
            status="completed",
            finished_at=utcnow().isoformat(),
            processed=len(chunk),
            message=f"{label}: {_summary(chunk_counts)}",
            result={
                "counts": chunk_counts,
                "batch": batch_outcome(
                    attempted=chunk_tried, failed=chunk_failed, noun="identifiers"
                ),
            },
        )
        # The parent shows how far the batch is.
        set_job_status(
            job_id,
            processed=len(outcomes),
            total=total,
            message=f"{len(outcomes)} of {total} identifiers",
        )

    counts = _counts(outcomes)
    return {
        "total": total,
        "counts": counts,
        "outcomes": outcomes,
        "batch": batch_outcome(attempted=tried, failed=failed, noun="identifiers"),
        "message": f"Identifier import: {_summary(counts)}",
    }


def _import_one(
    db: sqlite3.Connection,
    item: ParsedIdentifier,
    *,
    job_id: str,
    action: str,
    collection_name: str | None,
    collection_ids: list[str] | None,
    reading_status: str | None,
) -> tuple[dict, str | None]:
    """Save one identifier. ``(outcome, reason the batch must stop or None)``."""
    from alma.application.openalex_manual import WorkNotResolvedError, save_online_search_result
    from alma.discovery.arxiv import fetch_work_by_id

    target = {"openalex_id": item.value} if item.kind == "openalex" else {"doi": item.value}
    options = {
        "action": action,
        # An import is a save from the user's own list (D4): import provenance wins.
        "added_from": "import",
        "override_added_from": True,
        "collection_name": collection_name,
        "collection_ids": collection_ids,
        "default_reading_status": reading_status,
        "parent_job_id": job_id,
    }
    try:
        try:
            row = save_online_search_result(db, **target, **options)
        except WorkNotResolvedError:
            # OpenAlex often folds an arXiv preprint into its venue version and
            # has no record under the arXiv DOI: the arXiv record itself is then
            # the candidate the owner falls back on (as the PDF import does).
            candidate = (
                fetch_work_by_id(extract_arxiv_id(item.value) or "")
                if item.kind == "arxiv"
                else None
            )
            if candidate is None:
                raise
            row = save_online_search_result(db, **target, candidate=candidate, **options)
    except (SourceRequestError, ExternalAccessError) as exc:
        source = getattr(exc, "source", "") or "the provider"
        reason = f"{source} failed: {exc}"
        return _outcome(item, "failed", reason=reason), f"{source} failed on {item.text}"
    except ValueError as exc:
        # Nothing resolved it, or the work is part of another paper: the owner says which.
        return _outcome(item, "not_resolved", reason=str(exc)), None
    outcome = "already_in_library" if row.get("was_in_library") else "imported"
    return (
        _outcome(
            item,
            outcome,
            paper_id=row.get("id"),
            title=row.get("title"),
            match_source=row.get("match_source"),
        ),
        None,
    )


def _outcome(item: ParsedIdentifier, outcome: str, **fields) -> dict:
    """The per-identifier record of the result: the line, what it was read as, what happened."""
    return {**asdict(item), "outcome": outcome, **fields}


def _counts(outcomes: list[dict]) -> dict[str, int]:
    """How many identifiers ended in each outcome."""
    return {name: sum(1 for o in outcomes if o["outcome"] == name) for name in OUTCOMES}


def _summary(counts: dict[str, int]) -> str:
    """``2 imported, 1 already in Library, ...``: only the outcomes that happened."""
    parts = [f"{n} {name.replace('_', ' ')}" for name, n in counts.items() if n]
    return (
        ", ".join(parts).replace("already in library", "already in Library") or "nothing to import"
    )
