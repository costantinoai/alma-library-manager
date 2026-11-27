"""Stacked author rows: find them without network, verify them against OpenAlex.

A paper has one first and one last author. A paper whose ``publication_authors``
hold more than one of either is *stacked*: some writer put another work's author
list on top of its own (ledger 106 item 4c; "Optimal Brain Damage" held 212 rows
for 3 authors). The invariant alone has false positives, so each flagged paper is
checked against OpenAlex's own author list for its work, by author id AND by
name, and gets a verdict:

``polluted``
    stored people OpenAlex does not list for this work (or for a version child).
``id_drift``
    every stored person is on the work, some under another OpenAlex profile id.
``preprint_merge``
    the extra people are the authors of a version child (a preprint merged into
    this paper), whose rows the version merge moved here by design.
``no_openalex``
    the paper has no OpenAlex work id, or OpenAlex lists no authors for it, so
    there is nothing to verify against.
``clean``
    OpenAlex lists every stored row by id.

The verdict lives in the shared per-paper ledger ``paper_enrichment_status``
(``source='authorship_check'``, verdict in ``reason``) — no new table. A verdict
with a cause stores it after a colon (``no_openalex:no_work_id``,
``no_openalex:openalex_lists_no_authors``); :func:`verdict_of` reads the verdict
part. Its
``lookup_key`` names the row shape it judged (rows / firsts / lasts), so a
verdict stops applying the moment the paper's author rows change.

This module is the ONE owner of the invariant: the Health dimension, its
drilldown, the maintenance task's pending count and its selection all read
:func:`stacked_papers`. It only reads and records verdicts; it never deletes
or rewrites author rows (the repair is a separate, reviewed step).
"""

from __future__ import annotations

import logging
import sqlite3
from typing import Any

from alma.core.author_names import same_person_name
from alma.core.db_write import write_section
from alma.openalex.client import normalize_openalex_work_id
from alma.openalex.http import get_client
from alma.services.corpus_rehydrate import METADATA_PURPOSE, write_ledger

logger = logging.getLogger(__name__)

SOURCE = "authorship_check"

POLLUTED = "polluted"
ID_DRIFT = "id_drift"
PREPRINT_MERGE = "preprint_merge"
NO_OPENALEX = "no_openalex"
CLEAN = "clean"
UNVERIFIED = "unverified"  # no verdict for the paper's CURRENT rows yet

VERDICTS: tuple[str, ...] = (POLLUTED, ID_DRIFT, PREPRINT_MERGE, NO_OPENALEX, CLEAN)
# Verified false positives: the invariant fired, OpenAlex says the people are right.
FALSE_POSITIVE_VERDICTS: frozenset[str] = frozenset({ID_DRIFT, PREPRINT_MERGE, CLEAN})

# Papers whose write is batched into one short write_section.
VERIFY_BATCH = 25

_SELECT = "id,authorships"


def verdict_of(reason: str | None) -> str:
    """The verdict a stored ``reason`` names (``no_openalex:no_work_id`` ->
    ``no_openalex``); ``unverified`` for anything that is not a verdict."""
    verdict = str(reason or "").split(":", 1)[0]
    return verdict if verdict in VERDICTS else UNVERIFIED


def _shape_key_sql(alias: str) -> str:
    """SQL for the ``lookup_key`` of a stacked row (mirrors :func:`_shape_key`)."""
    return f"'authors:' || {alias}.n_rows || ':' || {alias}.n_first || ':' || {alias}.n_last"


def _shape_key(n_rows: int, n_first: int, n_last: int) -> str:
    return f"authors:{int(n_rows)}:{int(n_first)}:{int(n_last)}"


# One pass over publication_authors: the invariant, the row shape and the
# verdict that still applies to that shape (NULL = unverified).
_STACKED_SQL = f"""
    WITH stacked AS (
        SELECT paper_id,
               COUNT(*) AS n_rows,
               SUM(CASE WHEN position = 'first' THEN 1 ELSE 0 END) AS n_first,
               SUM(CASE WHEN position = 'last' THEN 1 ELSE 0 END) AS n_last
        FROM publication_authors
        GROUP BY paper_id
        HAVING SUM(CASE WHEN position = 'first' THEN 1 ELSE 0 END) > 1
            OR SUM(CASE WHEN position = 'last' THEN 1 ELSE 0 END) > 1
    )
    SELECT s.paper_id, s.n_rows, s.n_first, s.n_last,
           p.title, p.status, p.openalex_id,
           es.reason AS verdict
    FROM stacked s
    JOIN papers p ON p.id = s.paper_id
    LEFT JOIN paper_enrichment_status es
      ON es.paper_id = s.paper_id
     AND es.source = '{SOURCE}'
     AND es.purpose = '{METADATA_PURPOSE}'
     AND es.lookup_key = {_shape_key_sql('s')}
"""


def stacked_papers(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    """Every paper breaking the one-first / one-last invariant, with its verdict.

    Pure SQL, no network. ``verdict`` is ``unverified`` when no verdict exists
    for the paper's current author rows.
    """
    rows = conn.execute(_STACKED_SQL).fetchall()
    out: list[dict[str, Any]] = []
    for r in rows:
        out.append(
            {
                "paper_id": str(r["paper_id"]),
                "n_rows": int(r["n_rows"] or 0),
                "n_first": int(r["n_first"] or 0),
                "n_last": int(r["n_last"] or 0),
                "title": r["title"],
                "status": r["status"],
                "openalex_id": r["openalex_id"],
                "verdict": verdict_of(r["verdict"]),
            }
        )
    return out


def stacked_summary(conn: sqlite3.Connection) -> dict[str, int]:
    """Flagged papers per verdict (``unverified`` included), plus ``flagged``."""
    counts = {key: 0 for key in (UNVERIFIED, *VERDICTS)}
    rows = stacked_papers(conn)
    for row in rows:
        counts[row["verdict"]] += 1
    counts["flagged"] = len(rows)
    return counts


def count_unverified(conn: sqlite3.Connection) -> int:
    """The verification task's pending pool: flagged papers with no current verdict."""
    return stacked_summary(conn)[UNVERIFIED]


# --------------------------------------------------------------------------
# Verification
# --------------------------------------------------------------------------


def _people(authorships: list[dict[str, Any]] | None) -> tuple[set[str], set[str]]:
    """(upper-cased OpenAlex author ids, display names) of one work's authorships."""
    ids: set[str] = set()
    names: set[str] = set()
    for item in authorships or []:
        author = item.get("author") or {}
        aid = str(author.get("id") or "").rsplit("/", 1)[-1].strip().upper()
        if aid:
            ids.add(aid)
        name = str(author.get("display_name") or item.get("raw_author_name") or "").strip()
        if name:
            names.add(name)
    return ids, names


def _fetch_people(client: Any, work_id: str) -> tuple[set[str], set[str]] | None:
    """One work's people from OpenAlex; ``None`` when OpenAlex has no such work.

    Network. Raises on transport / HTTP failure: the caller records no verdict.
    """
    work = client.get_singleton(work_id, select=_SELECT, timeout=30)
    if not work:
        return None
    return _people(work.get("authorships"))


def judge(
    stored: list[tuple[str, str]],
    truth: tuple[set[str], set[str]] | None,
    children: list[tuple[set[str], set[str]]],
) -> tuple[str, int]:
    """Verdict for one paper and its count of unexplained stored people.

    ``stored`` is ``[(openalex_author_id, display_name)]``. A stored row is the
    work's person when OpenAlex lists its id, or its name (another profile id of
    the same person, matched by :func:`same_person_name`, so "Y. LeCun" is
    "Yann LeCun"). Rows neither explains are strangers; a version child's
    authors may explain them (``preprint_merge``), otherwise they pollute.
    """
    if truth is None or not (truth[0] or truth[1]):
        return NO_OPENALEX, 0
    ids, names = truth
    drift = 0
    strangers: list[tuple[str, str]] = []
    for aid, name in stored:
        if aid.upper() in ids:
            continue
        if _name_listed(name, names):
            drift += 1
            continue
        strangers.append((aid, name))
    if not strangers:
        return (ID_DRIFT if drift else CLEAN), 0
    child_ids = set().union(*(c[0] for c in children)) if children else set()
    child_names = set().union(*(c[1] for c in children)) if children else set()
    unexplained = [
        1
        for aid, name in strangers
        if aid.upper() not in child_ids and not _name_listed(name, child_names)
    ]
    if not unexplained:
        return PREPRINT_MERGE, 0
    return POLLUTED, len(unexplained)


def _name_listed(name: str, names: set[str]) -> bool:
    """A stored name is one of ``names`` (the work's people) by person name."""
    return any(same_person_name(name, other) for other in names)


def _gather(conn: sqlite3.Connection, client: Any, row: dict[str, Any]) -> dict[str, Any]:
    """Read one paper's rows, then ask OpenAlex. No transaction is open here."""
    stored = [
        (str(r["openalex_id"] or ""), str(r["display_name"] or ""))
        for r in conn.execute(
            "SELECT openalex_id, display_name FROM publication_authors WHERE paper_id = ?",
            (row["paper_id"],),
        )
    ]
    key = _shape_key(row["n_rows"], row["n_first"], row["n_last"])
    work_id = normalize_openalex_work_id(str(row["openalex_id"] or ""))
    if not work_id:
        return {**row, "key": key, "verdict": NO_OPENALEX, "strangers": 0,
                "reason": f"{NO_OPENALEX}:no_work_id"}
    truth = _fetch_people(client, work_id)
    children: list[tuple[set[str], set[str]]] = []
    if truth is not None and (truth[0] or truth[1]):
        child_ids = [
            normalize_openalex_work_id(str(r["openalex_id"] or ""))
            for r in conn.execute(
                "SELECT openalex_id FROM papers WHERE canonical_paper_id = ? AND id <> ?",
                (row["paper_id"], row["paper_id"]),
            )
        ]
        for child_wid in (wid for wid in child_ids if wid and wid != work_id):
            people = _fetch_people(client, child_wid)
            if people is not None:
                children.append(people)
    verdict, strangers = judge(stored, truth, children)
    reason = f"{NO_OPENALEX}:openalex_lists_no_authors" if verdict == NO_OPENALEX else verdict
    return {**row, "key": key, "verdict": verdict, "strangers": strangers, "reason": reason}


def _record(conn: sqlite3.Connection, results: list[dict[str, Any]]) -> None:
    """Write a batch's verdicts in ONE short write section (local only)."""
    if not results:
        return
    with write_section(conn, label="papers.authorship_check verdicts"):
        for res in results:
            write_ledger(
                conn,
                paper_id=res["paper_id"],
                source=SOURCE,
                lookup_key=res["key"],
                status="enriched",
                reason=res["reason"],
                fields_filled=[],
                fields_key="authorships",
            )


def run_authorship_check(
    conn: sqlite3.Connection,
    *,
    limit: int,
    on_batch: Any | None = None,
) -> dict[str, Any]:
    """Verify up to ``limit`` unverified stacked papers against OpenAlex.

    Per batch: every fetch first (no transaction open), then one write section
    for the verdicts. A failed fetch writes no verdict for that paper (it stays
    unverified and counts against Health) and is reported in ``failures``.
    """
    pending = [row for row in stacked_papers(conn) if row["verdict"] == UNVERIFIED]
    # Library papers first: those are the ones the user reads.
    pending.sort(key=lambda r: (r["status"] != "library", r["paper_id"]))
    pending = pending[: max(0, int(limit))]
    client = get_client()
    summary: dict[str, Any] = {
        "candidates": len(pending),
        "checked": 0,
        "errors": 0,
        "verdicts": {key: 0 for key in VERDICTS},
        "failures": [],
        "polluted": [],
    }
    for start in range(0, len(pending), VERIFY_BATCH):
        batch = pending[start : start + VERIFY_BATCH]
        results: list[dict[str, Any]] = []
        for row in batch:
            try:
                results.append(_gather(conn, client, row))
            except Exception as exc:  # noqa: BLE001 — every failure is reported, none is a verdict
                logger.warning("authorship check failed for %s: %s", row["paper_id"], exc)
                summary["errors"] += 1
                summary["failures"].append(
                    {"paper_id": row["paper_id"], "error": f"{type(exc).__name__}: {exc}"[:200]}
                )
        _record(conn, results)
        for res in results:
            summary["checked"] += 1
            summary["verdicts"][res["verdict"]] += 1
            if res["verdict"] == POLLUTED:
                summary["polluted"].append(
                    {"paper_id": res["paper_id"], "rows": res["n_rows"], "strangers": res["strangers"]}
                )
        if on_batch is not None:
            on_batch(summary)
    v = summary["verdicts"]
    summary["message"] = (
        f"Checked {summary['checked']} of {summary['candidates']} papers with stacked author rows: "
        f"{v[POLLUTED]} polluted, {v[ID_DRIFT]} id drift, {v[PREPRINT_MERGE]} preprint merge, "
        f"{v[NO_OPENALEX]} no OpenAlex authors, {v[CLEAN]} clean; {summary['errors']} failed"
    )
    return summary
