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
``lookup_key`` names the rows it judged: their shape (rows / firsts / lasts)
plus an identity fingerprint (the sorted author OpenAlex ids and the paper's
OpenAlex work id), so a verdict stops applying the moment the paper's author
rows change, including a same-shape author swap or a newly found work id.

This module is the ONE owner of the invariant: the Health dimension, its
drilldown, the maintenance task's pending count and its selection all read
:func:`stacked_papers`. It only reads and records verdicts; it never deletes
or rewrites author rows (the repair is a separate, reviewed step).
"""

from __future__ import annotations

import hashlib
import logging
import sqlite3
from collections.abc import Iterable
from typing import Any

from alma.core.author_names import same_person_name
from alma.core.db_write import write_section
from alma.core.paper_tiers import full_tier_sql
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


# Separator of the author-id list the SQL hands to :func:`_rows_key`
# (ASCII unit separator: never part of an OpenAlex id).
_ID_SEP = "\x1f"


def _rows_key(
    n_rows: int,
    n_first: int,
    n_last: int,
    author_ids: Iterable[str],
    work_id: str | None,
) -> str:
    """The ``lookup_key`` of a verdict: row shape plus identity fingerprint.

    The ONE owner of the key, for the verdict written and the verdict read.
    The fingerprint hashes the sorted author OpenAlex ids (duplicates kept,
    blanks included, so a row losing its id changes it too) and the paper's
    OpenAlex work id, so swapping one author for another with the same
    counts, or finding the work id later, makes the paper a candidate again.
    """
    ids = sorted(str(a or "").strip().upper() for a in author_ids)
    work = normalize_openalex_work_id(str(work_id or "")).strip().upper()
    digest = hashlib.sha1(
        (work + "|" + _ID_SEP.join(ids)).encode("utf-8")
    ).hexdigest()[:16]
    return f"authors:{int(n_rows)}:{int(n_first)}:{int(n_last)}:{digest}"


# One pass over publication_authors: the invariant, the rows' shape and ids,
# and the paper's stored verdict. Whether that verdict still applies (its
# lookup_key equals the current :func:`_rows_key`) is decided in Python, so
# the key has one owner. LIGHT papers are not Health's (ledger 106 step 1b):
# only FULL rows are flagged or verified.
_STACKED_SQL = f"""
    WITH stacked AS (
        SELECT paper_id,
               COUNT(*) AS n_rows,
               SUM(CASE WHEN position = 'first' THEN 1 ELSE 0 END) AS n_first,
               SUM(CASE WHEN position = 'last' THEN 1 ELSE 0 END) AS n_last,
               GROUP_CONCAT(COALESCE(openalex_id, ''), char(31)) AS author_ids
        FROM publication_authors
        GROUP BY paper_id
        HAVING SUM(CASE WHEN position = 'first' THEN 1 ELSE 0 END) > 1
            OR SUM(CASE WHEN position = 'last' THEN 1 ELSE 0 END) > 1
    )
    SELECT s.paper_id, s.n_rows, s.n_first, s.n_last, s.author_ids,
           p.title, p.status, p.openalex_id,
           es.lookup_key AS verdict_key,
           es.reason AS verdict
    FROM stacked s
    JOIN papers p ON p.id = s.paper_id
    LEFT JOIN paper_enrichment_status es
      ON es.paper_id = s.paper_id
     AND es.source = '{SOURCE}'
     AND es.purpose = '{METADATA_PURPOSE}'
    WHERE {full_tier_sql('p')}
"""


def stacked_papers(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    """Every paper breaking the one-first / one-last invariant, with its verdict.

    Pure SQL, no network. ``verdict`` is ``unverified`` when no verdict exists
    for the paper's current author rows.
    """
    rows = conn.execute(_STACKED_SQL).fetchall()
    out: list[dict[str, Any]] = []
    for r in rows:
        n_rows, n_first, n_last = int(r["n_rows"] or 0), int(r["n_first"] or 0), int(r["n_last"] or 0)
        key = _rows_key(
            n_rows, n_first, n_last,
            str(r["author_ids"] or "").split(_ID_SEP),
            r["openalex_id"],
        )
        current = r["verdict_key"] is not None and r["verdict_key"] == key
        out.append(
            {
                "paper_id": str(r["paper_id"]),
                "n_rows": n_rows,
                "n_first": n_first,
                "n_last": n_last,
                "title": r["title"],
                "status": r["status"],
                "openalex_id": r["openalex_id"],
                "key": key,
                "verdict": verdict_of(r["verdict"]) if current else UNVERIFIED,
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
# Verdict at version merge (ingest row 7): no network
# --------------------------------------------------------------------------

#: Stored ``reason`` of a verdict written by the version merge, not by OpenAlex.
VERSION_MERGE_REASON = f"{PREPRINT_MERGE}:version_merge"


def _stack_state(conn: sqlite3.Connection, paper_id: str) -> tuple[bool, str, str]:
    """(stacked, verdict for the current rows, current rows key) of one paper."""
    rows = conn.execute(
        "SELECT openalex_id, position FROM publication_authors WHERE paper_id = ?", (paper_id,)
    ).fetchall()
    n_first = sum(1 for r in rows if r[1] == "first")
    n_last = sum(1 for r in rows if r[1] == "last")
    paper = conn.execute("SELECT openalex_id FROM papers WHERE id = ?", (paper_id,)).fetchone()
    key = _rows_key(
        len(rows), n_first, n_last,
        [str(r[0] or "") for r in rows],
        paper[0] if paper is not None else None,
    )
    stored = conn.execute(
        "SELECT lookup_key, reason FROM paper_enrichment_status "
        "WHERE paper_id = ? AND source = ? AND purpose = ?",
        (paper_id, SOURCE, METADATA_PURPOSE),
    ).fetchone()
    verdict = verdict_of(stored[1]) if stored is not None and stored[0] == key else UNVERIFIED
    return n_first > 1 or n_last > 1, verdict, key


def version_rows_explained(conn: sqlite3.Connection, root_id: str, version_id: str) -> bool:
    """Before a version's author rows move to its root: are both lists sound?

    Sound = not stacked, or stacked with a false-positive verdict for the
    current rows. Only then can a stack the move creates be explained by the
    move itself. Read only.
    """
    for paper_id in (root_id, version_id):
        stacked, verdict, _key = _stack_state(conn, paper_id)
        if stacked and verdict not in FALSE_POSITIVE_VERDICTS:
            return False
    return True


def record_version_merge_verdict(conn: sqlite3.Connection, root_id: str) -> bool:
    """After the move: a root now stacked only by its version's rows gets the
    ``preprint_merge`` verdict that the OpenAlex check would reach (the extra
    first/last rows are the authors of a merged version), without a call.

    The caller checked :func:`version_rows_explained` before the move. Writes
    on the caller's connection inside its unit (no commit). Returns whether a
    verdict was written.
    """
    stacked, verdict, key = _stack_state(conn, root_id)
    if not stacked or verdict != UNVERIFIED:
        return False
    write_ledger(
        conn,
        paper_id=root_id,
        source=SOURCE,
        lookup_key=key,
        status="enriched",
        reason=VERSION_MERGE_REASON,
        fields_filled=[],
        fields_key="authorships",
    )
    return True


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
    rows = conn.execute(
        "SELECT openalex_id, display_name, position FROM publication_authors WHERE paper_id = ?",
        (row["paper_id"],),
    ).fetchall()
    stored = [(str(r["openalex_id"] or ""), str(r["display_name"] or "")) for r in rows]
    # The key of the rows judged here, from the same read as ``stored``: rows
    # that changed since the scan are judged, and keyed, as they are now.
    key = _rows_key(
        len(rows),
        sum(1 for r in rows if r["position"] == "first"),
        sum(1 for r in rows if r["position"] == "last"),
        [aid for aid, _ in stored],
        row["openalex_id"],
    )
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
