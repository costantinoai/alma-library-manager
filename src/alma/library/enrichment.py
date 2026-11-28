"""Post-import enrichment pipeline.

Resolves papers through THE paper route (`application/ingest.resolve_identities`:
DOI, OpenAlex id, S2, title last), then writes the OpenAlex work's metadata,
topics, institutions and authorships.
"""

from __future__ import annotations

import hashlib
import json
import logging
import sqlite3
import time

from alma.application.ingest import Resolution, intent_for_paper, resolve_identities
from alma.core.author_names import first_last_name as _canonical_author_name
from alma.core.author_names import parse_author_names as _parse_author_names
from alma.core.db_write import write_section
from alma.core.operations.batch_outcome import batch_outcome
from alma.core.paper_updates import fill_only_update_paper
from alma.core.resolution import pick_same_person, same_person_name
from alma.core.time import utcnow_iso
from alma.openalex.client import (
    _ensure_schema,
    _normalize_openalex_author_id,
    _normalize_work,
    backfill_missing_publication_references,
    upsert_work_sidecars,
)
from alma.openalex.http import get_client

logger = logging.getLogger(__name__)

_OA_RESOLVED = "openalex_resolved"
_OA_NOT_RESOLVED = "not_openalex_resolved"
_OA_PENDING = "pending_enrichment"


def _set_openalex_resolution_status(
    conn: sqlite3.Connection,
    paper_id: str,
    status: str,
    reason: str = "",
) -> None:
    """Persist per-publication OpenAlex resolution state."""
    conn.execute(
        """
        UPDATE papers
        SET openalex_resolution_status = ?,
            openalex_resolution_reason = ?,
            openalex_resolution_updated_at = ?
        WHERE id = ?
        """,
        (status, (reason or "")[:1000], time.strftime("%Y-%m-%dT%H:%M:%SZ"), paper_id),
    )


#: Paid OpenAlex title searches allowed per paper in one resolve call. A paper
#: uses one only when no id lookup found it in OpenAlex
#: (`application/ingest.resolve_identities` step 5b).
_TITLE_SEARCHES_PER_PAPER = 1

#: Papers per `resolve_identities` call in `enrich_all_unenriched`: DOIs still
#: go in batched requests, a failed call costs one chunk, and Activity gets one
#: outcome line per chunk.
_ENRICH_CHUNK = 100

#: Why a paper got no OpenAlex work. ``retryable`` (``retryable: <detail>``
#: when a whole resolve call failed): a source failed or was not asked, so the
#: paper is asked again (status ``pending_enrichment``), never read as a miss.
#: ``not_found``: every source answered "no".
#: ``semantic_match_without_openalex_bridge``: S2 knows the paper, OpenAlex not.
_RETRYABLE = "retryable"
_S2_ONLY = "semantic_match_without_openalex_bridge"


def _openalex_answer(resolution: Resolution) -> tuple:
    """``(work, found_by, None, resolution)`` or ``(None, None, reason, resolution)``.

    ``work`` is the OpenAlex row normalised for the writer below (it reads
    fields the record does not carry yet); ``found_by`` is the bridge step that
    found it (``openalex:doi``, ``openalex:id``, ``openalex:doi_from_s2``,
    ``openalex:title``). The ``resolution`` rides along so the writer stores
    the S2 vector the route already fetched (ledger 106 step 3b); a 3-tuple
    (no resolution) is still accepted by :func:`enrich_publication`.
    """
    state = resolution.status_for("openalex")
    if state == "found":
        found_by = next(
            step for step, outcome in resolution.steps if step.startswith("openalex:") and outcome == "found"
        )
        # `paper_from_openalex` always keeps the raw row.
        return _normalize_work(resolution.record("openalex").raw or {}), found_by, None, resolution
    if state == "retryable":
        return None, None, _RETRYABLE, resolution
    return None, None, _S2_ONLY if resolution.records else "not_found", resolution


def _store_route_vector(conn: sqlite3.Connection, pub: dict, resolution: Resolution | None) -> str | None:
    """The S2 vector the paper route already fetched, stored by the vector owner (step 3b)."""
    if resolution is None:
        return None
    from alma.services.s2_vectors import store_resolved_s2_vector

    return store_resolved_s2_vector(conn, paper_row=pub, resolution=resolution)


def _refresh_centroids_after_vector(conn: sqlite3.Connection, paper_id: str, vector: str | None) -> None:
    """After the unit: the centroids a stored vector moves (the owner opens its own section)."""
    if vector != "stored":
        return
    from alma.application.author_backfill import refresh_centroids_for_papers
    from alma.discovery.semantic_scholar import S2_SPECTER2_MODEL

    try:
        refresh_centroids_for_papers(conn, [paper_id], model=S2_SPECTER2_MODEL)
    except Exception:  # the vector is stored; the failure is logged loud
        logger.error("author centroid refresh after the ingest vector failed for %s", paper_id, exc_info=True)


def _resolve_works(pubs: list[dict]) -> list[tuple]:
    """Resolve paper rows through THE paper route, network only, one answer per row in order.

    One `resolve_identities` call for the batch: the DOIs go to OpenAlex and
    the ids to S2 in batched requests (S2 with its full projection, SPECTER2
    vectors included, so a request carries about 400 papers at most), titles
    last. Its docstring states the full cost.
    """
    if not pubs:
        return []
    resolutions = resolve_identities(
        [intent_for_paper(pub) for pub in pubs],
        observed_at=utcnow_iso(),
        title_search_budget=len(pubs) * _TITLE_SEARCHES_PER_PAPER,
    )
    return [_openalex_answer(resolution) for resolution in resolutions]


def _resolve_work(pub: dict) -> tuple:
    """Resolve one paper row (see `_resolve_works`)."""
    return _resolve_works([pub])[0]


def enrich_publication(
    paper_id: str,
    conn: sqlite3.Connection,
    *,
    resolved: tuple[dict | None, str | None, str | None] | None = None,
) -> dict:
    """Enrich a single publication by resolving it via OpenAlex.

    Looks up the publication in the ``papers`` table by ``id``, resolves it
    through THE paper route (no write transaction open), and, when OpenAlex
    knows it, writes cited_by_count, year, journal, abstract, url, topics,
    institutions and authorships.

    Args:
        paper_id: The UUID identifier for the paper row.
        conn: Active SQLite connection to the publications database.
        resolved: This paper's answer from a batch `_resolve_works` call
            (``enrich_all_unenriched``); None resolves it here.

    Returns:
        A summary dict, e.g.
        ``{"enriched": True, "source": "openalex:doi", "topics_added": 3, ...}``
        or ``{"enriched": False, "reason": "retryable"}``.
    """
    row = conn.execute(
        "SELECT * FROM papers WHERE id = ?",
        (paper_id,),
    ).fetchone()
    if row is None:
        return {"enriched": False, "reason": "publication_not_found"}

    pub = dict(row)
    doi = (pub.get("doi") or "").strip()
    title = (pub.get("title") or "").strip()
    answer = resolved if resolved is not None else _resolve_work(pub)
    work, match_source, fail_reason = answer[:3]
    resolution = answer[3] if len(answer) > 3 else None

    if work is None:
        # The network part is done — gate the short status write instead of a
        # raw commit. A retryable answer leaves the paper pending (asked again);
        # only an answered "no" marks it not resolved.
        reason = fail_reason or "not_found"
        with write_section(conn, label="enrich openalex not-resolved"):
            _set_openalex_resolution_status(
                conn,
                paper_id,
                _OA_PENDING if reason.split(":", 1)[0] == _RETRYABLE else _OA_NOT_RESOLVED,
                reason,
            )
            vector = _store_route_vector(conn, pub, resolution)
        _refresh_centroids_after_vector(conn, paper_id, vector)
        return {
            "enriched": False,
            "reason": reason,
            "title": title,
            "doi": doi,
            "url": (pub.get("url") or "").strip(),
        }

    # Write the enriched metadata through the canonical fill-only primitive
    # (core.paper_updates.fill_only_update_paper) rather than a hand-rolled
    # UPDATE, so enrichment shares the one paper-write policy with every other
    # source adapter. Two intents:
    #   - fill_fields: gap-fillers we must NEVER clobber once the row has them —
    #     abstract / url / doi / authors (the primitive writes only when the
    #     local value is empty), matching the prior `and not pub.get(...)` guards.
    #   - always_fields: source-owned metadata OpenAlex is authoritative for and
    #     refreshes every run — counts, FWCI, percentiles, OA flags, biblio,
    #     institution/country counts, keyword/counts/SDG JSON. Each is added only
    #     when the source actually provided it, exactly as the prior conditional
    #     UPDATE did. updated_at is deliberately left untouched (enrichment never
    #     bumped it).
    fill_fields: dict = {}
    always_fields: dict = {}

    if (enriched_abstract := (work.get("abstract") or "").strip()):
        fill_fields["abstract"] = enriched_abstract
    if (enriched_url := (work.get("pub_url") or "").strip()):
        fill_fields["url"] = enriched_url
    if (enriched_doi := (work.get("doi") or "").strip()):
        fill_fields["doi"] = enriched_doi
    if (enriched_authors := (work.get("authors") or "").strip()):
        fill_fields["authors"] = enriched_authors

    citations = work.get("num_citations")
    if citations is not None:
        always_fields["cited_by_count"] = int(citations)
    enriched_year = work.get("year")
    if enriched_year is not None:
        always_fields["year"] = enriched_year
    if (enriched_journal := (work.get("journal") or "").strip()):
        always_fields["journal"] = enriched_journal
    if (oa_id := (work.get("openalex_id") or "").strip()):
        always_fields["openalex_id"] = oa_id
    if (work_type := (work.get("type") or "").strip()):
        always_fields["work_type"] = work_type
    if (lang := (work.get("language") or "").strip()):
        always_fields["language"] = lang

    oa_info = work.get("open_access") or {}
    # Only an answered block is evidence: an empty one means "unknown", not closed.
    if isinstance(oa_info, dict) and "is_oa" in oa_info:
        always_fields["is_oa"] = 1 if oa_info.get("is_oa") else 0
        if (oa_status := (oa_info.get("oa_status") or "").strip()):
            always_fields["oa_status"] = oa_status
        if (oa_url := (oa_info.get("oa_url") or "").strip()):
            always_fields["oa_url"] = oa_url

    if work.get("is_retracted"):
        always_fields["is_retracted"] = 1

    fwci = work.get("fwci")
    if fwci is not None:
        always_fields["fwci"] = float(fwci)

    pctile = work.get("cited_by_percentile") or {}
    if isinstance(pctile, dict):
        if pctile.get("min") is not None:
            always_fields["cited_by_percentile_min"] = float(pctile["min"])
        if pctile.get("max") is not None:
            always_fields["cited_by_percentile_max"] = float(pctile["max"])

    ref_count = work.get("referenced_works_count")
    if ref_count is not None:
        always_fields["referenced_works_count"] = int(ref_count)

    biblio = work.get("biblio") or {}
    if isinstance(biblio, dict):
        for field in ("volume", "issue", "first_page", "last_page"):
            val = (biblio.get(field) or "").strip()
            if val:
                always_fields[field] = val

    inst_count = work.get("institutions_distinct_count")
    if inst_count is not None:
        always_fields["institutions_count"] = int(inst_count)

    country_count = work.get("countries_distinct_count")
    if country_count is not None:
        always_fields["countries_count"] = int(country_count)

    if (kws := work.get("keywords") or []):
        always_fields["keywords"] = json.dumps(kws)
    if (cby := work.get("counts_by_year") or []):
        always_fields["counts_by_year"] = json.dumps(cby)
    if (sdgs := work.get("sdgs") or []):
        always_fields["sdgs"] = json.dumps(sdgs)

    # All metadata fetched above (network); the write window below is
    # local-only — gate it (BEGIN IMMEDIATE + writer gate) instead of a raw
    # commit, with the source lists read before the section.
    topics = work.get("topics") or []
    institutions = work.get("institutions") or []
    authorships = work.get("authorships") or []
    with write_section(conn, label="enrich openalex resolved"):
        fill_only_update_paper(
            conn,
            paper_id,
            fill_fields=fill_fields,
            always_fields=always_fields,
            touch_updated_at=False,
        )

        # Topics, institutions and authorships through the ONE sidecar writer,
        # which refuses rows of a work that is not this paper (ledger 106 4c).
        upsert_work_sidecars(
            conn,
            paper_id,
            work_id=str(work.get("openalex_id") or "") or None,
            topics=topics,
            institutions=institutions,
            authorships=authorships,
        )
        _set_openalex_resolution_status(
            conn,
            paper_id,
            _OA_RESOLVED,
            f"resolved_via:{match_source or 'unknown'}",
        )
        vector = _store_route_vector(conn, pub, resolution)
    _refresh_centroids_after_vector(conn, paper_id, vector)

    return {
        "enriched": True,
        "source": match_source,
        "topics_added": len(topics),
        "institutions_added": len(institutions),
        "authorships_added": len(authorships),
    }


def enrich_all_unenriched(
    conn: sqlite3.Connection,
    job_id: str | None = None,
) -> dict:
    """Enrich all publications that have no topic entries yet.

    Queries for publications missing from ``publication_topics`` (via LEFT
    JOIN), then per chunk of `_ENRICH_CHUNK` papers: one `resolve_identities`
    call (batched DOI and S2 requests, one paid title search per paper at
    most), then the writes, which ask no provider. A chunk's provider answers
    (raw works, S2 rows with vectors) are dropped before the next chunk.

    Every chunk ends in its own outcome (``summary["chunks"]`` and one
    Activity line each): ``enriched``, ``pending`` (a source failed or the
    whole resolve call raised: asked again later), ``not_found``, ``failed``
    (a write raised) and the ``error`` that stopped its resolve call, if any.
    A failed chunk never stops the next one.

    Args:
        conn: Active SQLite connection to the publications database.
        job_id: Optional scheduler job ID for progress tracking.

    Returns:
        Summary dict, e.g. ``{"total": 10, "enriched": 7, "failed": 2, "skipped": 1}``.
    """
    _ensure_schema(conn)
    add_job_log = None
    if job_id:
        from alma.api.scheduler import add_job_log as _add_job_log

        add_job_log = _add_job_log
        add_job_log(job_id, "Starting enrichment pipeline", step="start")

    rows = conn.execute(
        """
        SELECT p.id, p.title, p.doi, p.openalex_id, p.semantic_scholar_id,
               p.semantic_scholar_corpus_id, p.url, p.journal, p.year
        FROM papers p
        LEFT JOIN publication_topics pt
            ON p.id = pt.paper_id
        WHERE pt.paper_id IS NULL
            AND COALESCE(p.title, '') != ''
            AND COALESCE(p.id, '') != ''
        """
    ).fetchall()

    total = len(rows)
    enriched = 0
    failed = 0
    skipped = 0
    outcomes: dict[str, int] = {}  # found_by step or skip reason -> papers
    chunk_outcomes: list[dict] = []  # one per chunk, in order
    graph_backfill_summary = {
        "candidates": 0,
        "fetched": 0,
        "papers_updated": 0,
        "references_inserted": 0,
    }

    if job_id:
        _set_job_progress(job_id, status="running", processed=0, total=total)
        if add_job_log:
            add_job_log(
                job_id,
                f"Found {total} publications needing enrichment",
                step="scan",
            )

    client = get_client()
    enriched_paper_ids: list[str] = []
    chunks = [rows[start : start + _ENRICH_CHUNK] for start in range(0, total, _ENRICH_CHUNK)]
    processed = 0
    with client.operation_cache(f"enrich-all-{job_id or 'manual'}") as op_stats:
        for number, chunk in enumerate(chunks, start=1):
            # 1. Network: this chunk through THE paper route, no transaction open.
            #    A call that raises (refused, broken) leaves the chunk's papers
            #    pending with the reason, never "not found"; earlier chunks'
            #    writes stay.
            chunk_error: Exception | None = None
            try:
                answers = _resolve_works([dict(row) for row in chunk])
            except Exception as exc:
                chunk_error = exc
                logger.warning("Enrichment chunk %d/%d failed to resolve: %s", number, len(chunks), exc)
                reason = f"{_RETRYABLE}: resolve failed ({type(exc).__name__}: {str(exc)[:200]})"
                answers = [(None, None, reason)] * len(chunk)
                if add_job_log:
                    add_job_log(
                        job_id,
                        f"Chunk {number}/{len(chunks)}: resolving failed, {len(chunk)} papers stay pending: {exc}",
                        level="ERROR",
                        step="resolve_error",
                    )

            # 2. DB: write each paper's answer.
            this_chunk = {
                "chunk": number,
                "papers": len(chunk),
                "enriched": 0,
                "pending": 0,
                "not_found": 0,
                "failed": 0,
                "error": f"{type(chunk_error).__name__}: {str(chunk_error)[:200]}" if chunk_error else None,
            }
            for offset, (row, answer) in enumerate(zip(chunk, answers, strict=True)):
                idx = processed + offset
                paper_id = row["id"]
                try:
                    result = enrich_publication(paper_id, conn, resolved=answer)
                    outcome = result.get("source") or str(result.get("reason") or "unknown").split(":", 1)[0]
                    outcomes[outcome] = outcomes.get(outcome, 0) + 1
                    if result.get("enriched"):
                        this_chunk["enriched"] += 1
                    elif outcome == _RETRYABLE:
                        this_chunk["pending"] += 1
                    else:
                        this_chunk["not_found"] += 1
                    if result.get("enriched"):
                        enriched += 1
                        enriched_paper_ids.append(paper_id)
                        if add_job_log and ((idx + 1) <= 5 or (idx + 1) % 25 == 0):
                            add_job_log(
                                job_id,
                                f"Enriched publication {idx + 1}/{total}: {paper_id}",
                                step="item_done",
                                data=result,
                            )
                    else:
                        if chunk_error is not None:
                            failed += 1
                        else:
                            skipped += 1
                        if add_job_log and ((idx + 1) <= 5 or (idx + 1) % 25 == 0):
                            add_job_log(
                                job_id,
                                f"Skipped publication {idx + 1}/{total}: {paper_id} ({result.get('reason', 'unknown')})",
                                step="item_skip",
                                data=result,
                            )
                except Exception as e:
                    logger.warning(
                        "Failed to enrich publication %s: %s", paper_id, e
                    )
                    failed += 1
                    this_chunk["failed"] += 1
                    if add_job_log:
                        add_job_log(
                            job_id,
                            f"Failed enrichment for {paper_id}: {e}",
                            level="ERROR",
                            step="item_error",
                        )
            processed += len(chunk)
            chunk_outcomes.append(this_chunk)

            if job_id:
                _set_job_progress(
                    job_id,
                    status="running",
                    processed=processed,
                    total=total,
                    message=f"Enriched {enriched}/{processed} so far",
                )
                if add_job_log:
                    add_job_log(
                        job_id,
                        f"Chunk {number}/{len(chunks)} ({len(chunk)} papers): "
                        f"enriched={this_chunk['enriched']}, pending={this_chunk['pending']}, "
                        f"not_found={this_chunk['not_found']}, failed={this_chunk['failed']}"
                        + (f", resolve error: {this_chunk['error']}" if this_chunk["error"] else "")
                        + f"; {processed}/{total} done",
                        level="WARNING" if this_chunk["error"] or this_chunk["failed"] else "INFO",
                        step="chunk",
                        data=this_chunk,
                    )

    if enriched_paper_ids:
        try:
            graph_backfill_summary = backfill_missing_publication_references(
                conn,
                paper_ids=enriched_paper_ids,
                limit=len(enriched_paper_ids),
            )
            if add_job_log:
                add_job_log(
                    job_id,
                    "Reference backfill completed for enriched publications",
                    step="graph_backfill",
                    data=graph_backfill_summary,
                )
        except Exception as exc:
            logger.warning("Reference backfill after enrichment failed: %s", exc)
            if add_job_log:
                add_job_log(
                    job_id,
                    f"Reference backfill failed: {exc}",
                    level="WARNING",
                    step="graph_backfill_error",
                )

    summary = {
        "total": total,
        "enriched": enriched,
        "failed": failed,
        "skipped": skipped,
        "outcomes": outcomes,
        "chunks": chunk_outcomes,
        "api_summary": op_stats.summary(),
        "graph_backfill": graph_backfill_summary,
    }

    if job_id:
        _set_job_progress(
            job_id,
            status="completed",
            processed=total,
            total=total,
            message=f"Done: {enriched} enriched, {failed} failed, {skipped} skipped",
            result={
                "batch": batch_outcome(
                    attempted=enriched + failed, failed=failed, noun="papers"
                )
            },
        )
        if add_job_log:
            add_job_log(job_id, "Enrichment completed", step="done", data=summary)

    logger.info("Enrichment complete: %s", summary)
    return summary


def resolve_imported_authors(
    conn: sqlite3.Connection,
    authors_conn: sqlite3.Connection | None = None,
) -> dict:
    """Re-assign imported publications to tracked authors when possible.

    Finds publications where ``author_id = 'import'``, parses the
    comma-separated ``authors`` field, and checks if any author name matches
    a tracked author in the ``authors`` table (case-insensitive LIKE match).
    If a match is found, updates the publication's ``author_id`` to the
    matched author's ``id``.

    With the unified scholar.db, both tables live in the same database, so
    ``authors_conn`` is no longer needed (it defaults to ``conn``).

    Args:
        conn: SQLite connection to the unified scholar database.
        authors_conn: Deprecated -- ignored; kept for call-site compat.

    Returns:
        Summary dict, e.g. ``{"total": 5, "resolved": 3, "unresolved": 2}``.
    """
    # Use the same connection for both tables (unified DB)
    authors_conn = conn

    materialized_summary = materialize_imported_authors(conn)

    imports = conn.execute(
        """
        SELECT id, title, authors, author_id
        FROM papers
        WHERE author_id = 'import' OR author_id LIKE 'import_author_%'
        """
    ).fetchall()

    tracked_authors = authors_conn.execute(
        """
        SELECT id, name, openalex_id
        FROM authors
        WHERE id != 'import' AND id NOT LIKE 'import_author_%'
        """
    ).fetchall()

    if not tracked_authors:
        return {
            "total": len(imports),
            "resolved": 0,
            "unresolved": len(imports),
            "materialized": materialized_summary,
        }

    resolved = 0
    rewired_authorship_rows = 0
    tracked_name_pairs = []
    tracked_by_openalex: dict[str, list[str]] = {}
    for tracked in tracked_authors:
        tid = tracked["id"] if isinstance(tracked, sqlite3.Row) else tracked[0]
        tname = tracked["name"] if isinstance(tracked, sqlite3.Row) else tracked[1]
        toaid = tracked["openalex_id"] if isinstance(tracked, sqlite3.Row) else tracked[2]
        tracked_name_pairs.append((tid, tname or ""))
        n_oa = _normalize_openalex_author_id(toaid)
        if n_oa:
            tracked_by_openalex.setdefault(n_oa, []).append(tid)

    for pub_row in imports:
        pub = dict(pub_row)
        current_owner = (pub.get("author_id") or "").strip()
        paper_id = (pub.get("id") or "").strip()
        title = (pub.get("title") or "").strip()
        pub_author_names = _parse_author_names((pub.get("authors") or "").strip())

        score_by_author: dict[str, float] = {}

        # 1) Highest-confidence mapping via OpenAlex authorships.
        try:
            authorship_rows = conn.execute(
                """
                SELECT openalex_id, display_name, position, is_corresponding
                FROM publication_authors
                WHERE paper_id = ?
                """,
                (paper_id,),
            ).fetchall()
        except sqlite3.OperationalError:
            authorship_rows = []

        for arow in authorship_rows:
            oaid = _normalize_openalex_author_id(arow["openalex_id"])
            if oaid:
                for tid in tracked_by_openalex.get(oaid, []):
                    score_by_author[tid] = score_by_author.get(tid, 0.0) + 12.0

            disp = (arow["display_name"] or "").strip()
            for tid, tname in tracked_name_pairs:
                if disp and tname and same_person_name(disp, tname):
                    bump = 3.5
                    if (arow["position"] or "").strip().lower() == "first":
                        bump += 0.4
                    if int(arow["is_corresponding"] or 0) == 1:
                        bump += 0.2
                    score_by_author[tid] = score_by_author.get(tid, 0.0) + bump

        # 2) Fallback mapping via imported authors string.
        for pub_name in pub_author_names:
            for tid, tname in tracked_name_pairs:
                if tname and same_person_name(pub_name, tname):
                    score_by_author[tid] = score_by_author.get(tid, 0.0) + 2.0

        matched_author_id = None
        if score_by_author:
            ranked = sorted(score_by_author.items(), key=lambda kv: kv[1], reverse=True)
            top_id, top_score = ranked[0]
            second_score = ranked[1][1] if len(ranked) > 1 else -1.0
            if top_score >= 12.0 or (top_score - second_score) >= 1.0:
                matched_author_id = top_id

        if matched_author_id:
            moved, rewired = _move_publication_owner(
                conn=conn,
                paper_id=paper_id,
                title=title,
                old_author_id=current_owner,
                new_author_id=matched_author_id,
            )
            if moved:
                rewired_authorship_rows += rewired
                resolved += 1

    # Caller-owns-transaction: the import callers wrap this in a write_section
    # (network-free bulk local write). Do NOT commit here.

    total = len(imports)
    return {
        "total": total,
        "resolved": resolved,
        "unresolved": total - resolved,
        "materialized": materialized_summary,
        "authorship_rows_rewired": rewired_authorship_rows,
    }


def materialize_imported_authors(conn: sqlite3.Connection) -> dict:
    """Create author rows from imported publication metadata and link primary author.

    For each publication with ``author_id='import'``:
    - Parse the ``authors`` field into distinct names.
    - Ensure each parsed name exists in ``authors``.
    - Link the publication to the first parsed author.
    """
    rows = conn.execute(
        "SELECT id, title, authors FROM papers WHERE author_id = 'import'"
    ).fetchall()

    created = 0
    linked = 0
    rewired_authorship_rows = 0

    for row in rows:
        paper_id = (row["id"] or "").strip()
        title = (row["title"] or "").strip()
        authors_str = (row["authors"] or "").strip()
        names = _parse_author_names(authors_str)
        if not names:
            continue

        primary_id: str | None = None
        preferred_tracked_id: str | None = None
        for idx, raw_name in enumerate(names):
            clean_name = _canonical_author_name(raw_name)
            if not clean_name:
                continue
            existing = _find_author_by_name(conn, clean_name)
            if existing:
                author_id = existing["id"]
            else:
                author_id = f"import_author_{hashlib.sha1(clean_name.lower().encode('utf-8')).hexdigest()[:16]}"
                inserted = conn.execute(
                    "INSERT OR IGNORE INTO authors (name, id, added_at, author_type) "
                    "VALUES (?, ?, ?, 'background')",
                    (clean_name, author_id, time.strftime("%Y-%m-%dT%H:%M:%S")),
                )
                if inserted.rowcount and inserted.rowcount > 0:
                    created += 1
                    try:
                        from alma.services.author_hydrate import enqueue_pending_author_hydration

                        enqueue_pending_author_hydration(
                            conn,
                            author_id,
                            priority="low",
                            reason="import_author_create",
                        )
                    except Exception:
                        logger.debug("author hydration enqueue skipped for %s", author_id, exc_info=True)
            if author_id != "import" and not str(author_id).startswith("import_author_"):
                preferred_tracked_id = preferred_tracked_id or author_id
            if idx == 0:
                primary_id = author_id

        if preferred_tracked_id:
            primary_id = preferred_tracked_id

        if not primary_id or not paper_id or not title:
            continue

        moved, rewired = _move_publication_owner(
            conn=conn,
            paper_id=paper_id,
            title=title,
            old_author_id="import",
            new_author_id=primary_id,
        )
        if moved:
            linked += 1
            rewired_authorship_rows += rewired

    # Caller-owns-transaction: invoked only from resolve_imported_authors, which
    # runs inside the importer's write_section. Do NOT commit here.
    return {
        "total_import_rows": len(rows),
        "authors_created": created,
        "publications_linked": linked,
        "authorship_rows_rewired": rewired_authorship_rows,
    }


def _move_publication_owner(
    conn: sqlite3.Connection,
    paper_id: str,
    title: str,
    old_author_id: str,
    new_author_id: str,
) -> tuple[bool, int]:
    """Move a publication row from one local author to another.

    Keeps ``papers`` (status='library'), and ``publication_authors``
    in sync so author-link and identifier resolution work on the same owner key.
    """
    pid = (paper_id or "").strip()
    old_id = (old_author_id or "").strip()
    new_id = (new_author_id or "").strip()
    if not pid or not old_id or not new_id or old_id == new_id:
        return False, 0

    cur = conn.execute(
        """
        UPDATE papers
        SET author_id = ?
        WHERE id = ?
        """,
        (new_id, pid),
    )
    moved = int(cur.rowcount or 0)
    if moved <= 0:
        return False, 0

    rewired = _rewire_publication_authorship_owner(
        conn=conn,
        paper_id=pid,
        old_author_id=old_id,
        new_author_id=new_id,
    )
    return True, rewired


def _rewire_publication_authorship_owner(
    conn: sqlite3.Connection,
    paper_id: str,
    old_author_id: str,
    new_author_id: str,
) -> int:
    """Re-key ``publication_authors.paper_id`` after owner reassignment."""
    pid = (paper_id or "").strip()
    old_id = (old_author_id or "").strip()
    new_id = (new_author_id or "").strip()
    if not pid or not old_id or not new_id or old_id == new_id:
        return 0

    # Since we migrated to paper_id, no need to change keys - just verify it exists
    try:
        return 0  # No rows to rewire since we use paper_id directly now
    except sqlite3.OperationalError:
        # Table may not exist yet on older/partial databases.
        return 0


def _find_author_by_name(conn: sqlite3.Connection, name: str) -> sqlite3.Row | None:
    """An existing author row for an imported name, or None (the import gets its own row).

    The exact name (case-insensitive) first. Otherwise the authors sharing the
    last name token, judged by THE person-name rule (`pick_same_person`): one
    clear same-person match, never a tie, never two first names that only
    share an initial ("John Doe" is not "Jane Doe").
    """
    clean = _canonical_author_name(name)
    if not clean:
        return None
    exact = conn.execute(
        "SELECT id, name FROM authors WHERE lower(name) = lower(?) LIMIT 1",
        (clean,),
    ).fetchone()
    if exact:
        return exact

    parts = [p for p in clean.split() if p]
    last = (parts[-1] if parts else "").strip().lower()
    if not last:
        return None
    candidates = conn.execute(
        "SELECT id, name FROM authors WHERE lower(name) LIKE ? LIMIT 200",
        (f"%{last}%",),
    ).fetchall()
    return pick_same_person(clean, [(str(row["name"] or ""), row) for row in candidates])


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


def _set_job_progress(job_id: str, **kwargs) -> None:
    """Update job status via the scheduler, if available."""
    try:
        from alma.api.scheduler import add_job_log, set_job_status

        set_job_status(job_id, **kwargs)
        msg = kwargs.get("message")
        if msg:
            add_job_log(
                job_id,
                str(msg),
                step="enrichment_progress",
                level="INFO",
                data={"processed": kwargs.get("processed"), "total": kwargs.get("total")},
            )
    except Exception:
        pass
