"""Unified multi-source search for discovery retrieval."""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from concurrent.futures import FIRST_COMPLETED, Future, wait
from dataclasses import dataclass
from time import perf_counter
from typing import Any

from alma.core.concurrency import bounded_thread_pool
from alma.core.fetch_outcome import SourceRequestError, failure_kind
from alma.core.http_sources import bind_source_diagnostics, get_source_http_client
from alma.core.network_policy import ExternalAccessError, require_network_access
from alma.core.scoring_math import clamp, query_match_score, rrf_weight
from alma.core.scoring_math import query_tokens as build_query_tokens
from alma.core.settings_helpers import (
    setting_bool as _setting_bool,
)
from alma.core.utils import (
    candidate_dedup_key,
    is_blank,
)
from alma.discovery import (
    arxiv,
    biorxiv,
    crossref,
    europe_pmc,
    openalex_related,
    semantic_scholar,
)
from alma.discovery.defaults import DISCOVERY_SETTINGS_DEFAULTS

logger = logging.getLogger(__name__)

# Default cap on wall-clock per lane.  Tuned from D-AUDIT-10c live probe:
# semantic_scholar bulk search timed out in 21/24 lanes, arxiv in 16/24,
# dragging every lane to ~12 s.  bioRxiv — the slowest source that still
# completes reliably — averages ~2.3 s with a ~7 s tail.  A 8 s deadline
# keeps bioRxiv tails intact while cutting the S2 + arxiv tail every lane
# used to wait for.  `openalex` (<1 s) and `crossref` (~1 s) never hit the
# deadline.
DEFAULT_LANE_DEADLINE_S: float = 8.0

# Lane deadline for the *streaming* Find & Add surface.  Unlike the
# Discovery/Feed lens fan-out (where every lane blocks the refresh and
# the 8 s cap above is the floor on total wall-clock), the stream
# renders each source's cards the moment its lane returns — a slow lane
# only delays its own chip.  15 s lets arXiv (3.1 s courtesy pacing +
# routinely slow export.arxiv.org responses) and a once-throttled S2
# finish instead of showing "timeout" on most searches.
FINDADD_LANE_DEADLINE_S: float = 15.0


SOURCE_KEYS = (
    "openalex",
    "semantic_scholar",
    "crossref",
    "arxiv",
    "biorxiv",
    "europe_pmc",
)
#: Asked only while "Include preprints" (``monitor_defaults.include_preprints``)
#: is on, in the Feed and in Discovery alike.
PREPRINT_SOURCE_KEYS = frozenset({"arxiv", "biorxiv"})
#: Always on, with no switch (D27 amendment rule 3). Only External network
#: access stops them.
CORE_SOURCE_KEYS = frozenset({"openalex", "semantic_scholar", "crossref"})
#: Safety cap on what one source returns for "everything new since a date".
NEW_PAPERS_CAP = 1000
#: Crossref ranks loosely (one shared word is a match), so more rows add noise.
_CROSSREF_NEW_ROWS = 200
#: Papers a topic search adds by relevance, for works that carry the topic but not its words.
_TOPIC_RANKED_ROWS = 100
#: Such a search runs in the background and reads several pages of slow sources.
NEW_PAPERS_DEADLINE_S = 120.0


@dataclass(frozen=True)
class NewPapersSearch:
    """What a search for everything new since a date asks each source."""

    since: str
    """First publication date (ISO). It reaches back for papers that arrive late."""
    posted_since: str
    """The same for bioRxiv, which lists an entry on the day it is posted."""
    queries: Mapping[str, str]
    """The rule in each source's own syntax (`feed_query_language.new_paper_queries`)."""
    with_topic_matches: bool = False
    """Also take OpenAlex's most relevant works, which may match by their topics only."""


def _merge_unique_list(existing: object, incoming: object) -> list:
    merged: list = []
    seen: set[str] = set()
    for group in (existing or [], incoming or []):
        if not isinstance(group, list):
            continue
        for item in group:
            key = repr(item)
            if key in seen:
                continue
            seen.add(key)
            merged.append(item)
    return merged


def _merge_candidate_metadata(best: dict, other: dict) -> dict:
    merged = dict(best)
    fill_fields = (
        "openalex_id",
        "semantic_scholar_id",
        "semantic_scholar_corpus_id",
        "specter2_embedding",
        "specter2_model",
        "title",
        "authors",
        "abstract",
        "journal",
        "url",
        "doi",
        "canonical_doi",
        "publication_date",
        "year",
    )
    for field in fill_fields:
        if is_blank(merged.get(field)) and not is_blank(other.get(field)):
            merged[field] = other.get(field)

    list_fields = (
        "topics",
        "keywords",
        "institutions",
        "authorships",
        "referenced_works",
    )
    for field in list_fields:
        combined = _merge_unique_list(merged.get(field), other.get(field))
        if combined:
            merged[field] = combined

    merged["cited_by_count"] = max(
        int(merged.get("cited_by_count") or 0),
        int(other.get("cited_by_count") or 0),
    )

    # Accumulate provenance across ALL merges: prefer the already-built
    # `source_apis` list when present, falling back to the scalar
    # `source_api`. (Building from the scalars alone dropped earlier
    # sources once a paper was returned by 3+ engines.)
    def _provenance(item: dict) -> list:
        existing = item.get("source_apis")
        if isinstance(existing, list) and existing:
            return existing
        single = str(item.get("source_api") or "").strip()
        return [single] if single else []

    source_names = _merge_unique_list(_provenance(merged), _provenance(other))
    if source_names:
        merged["source_apis"] = source_names
    return merged


def resolve_source_policy(
    settings: dict[str, str] | None,
    *,
    only: frozenset[str] | None = None,
) -> dict[str, bool]:
    """Which sources a search may ask; API identity never supplies rank weight.

    The core sources are always on. The preprint servers follow the one
    "Include preprints" switch; Europe PMC follows its own. ``only`` narrows
    one search to a subset (a preprint monitor), never widens it.
    """

    from alma.core.network_policy import network_access_enabled

    if not network_access_enabled():
        return {source: False for source in SOURCE_KEYS}

    cfg = settings or {}
    preprints_key = "monitor_defaults.include_preprints"
    include_preprints = _setting_bool(
        cfg, preprints_key, DISCOVERY_SETTINGS_DEFAULTS[preprints_key] == "true"
    )
    enabled: dict[str, bool] = {}
    for source in SOURCE_KEYS:
        if source in CORE_SOURCE_KEYS:
            enabled[source] = True
            continue
        if source in PREPRINT_SOURCE_KEYS:
            enabled[source] = include_preprints
            continue
        # An unset switch takes its default from the one Discovery defaults table.
        key = f"sources.{source}.enabled"
        enabled[source] = _setting_bool(cfg, key, DISCOVERY_SETTINGS_DEFAULTS[key] == "true")
    if only is not None:
        enabled = {source: on and source in only for source, on in enabled.items()}
    return enabled


def _build_source_calls(
    query,
    *,
    per_source_limit,
    from_year,
    enabled,
    s2_fail_fast=False,
    skipped: list[tuple[str, str]] | None = None,
    new_papers: NewPapersSearch | None = None,
    on_cap: Callable[[str], None] | None = None,
):
    """Assemble the ``(source_name, thunk)`` list for the enabled discovery
    sources. Shared by ``search_across_sources`` + ``stream_across_sources`` so
    the call shape lives in one place: a source's best matches
    (`_ranked_searches`), or everything new since a date (`_new_paper_searches`).

    An enabled source left out on purpose (OpenAlex without quota for one
    search, Semantic Scholar in its 429 cooldown) is appended to ``skipped`` as
    ``(source_name, reason)`` when the caller passes a list: the stream must
    end that source's row explicitly (task 111: on a Pi a skipped S2 row spun
    forever, because it got no event at all).

    ``s2_fail_fast`` (Find & Add stream only): the interactive S2 search call
    gets a 1-retry budget and raises on 429 instead of sitting in the shared
    client's background backoff chain (5 retries, up to 60 s) — the lane
    surfaces a truthful "rate-limited" error instead of a generic timeout."""
    source_calls = []
    from alma.core.provider_quota import provider_can_start
    from alma.openalex.http import SEARCH_COST_CREDITS

    openalex_available = enabled["openalex"] and provider_can_start(
        "openalex",
        required=SEARCH_COST_CREDITS,
    )
    if enabled["openalex"] and not openalex_available:
        logger.info(
            "Skipping OpenAlex search lane: daily quota cannot cover one search; "
            "continuing fallback sources"
        )
        if skipped is not None:
            skipped.append(("openalex", "quota spent: OpenAlex's daily quota cannot cover one more search"))
    if new_papers is not None:
        search = _new_paper_searches(query, new_papers, on_cap=on_cap or (lambda _source: None))
    else:
        search = _ranked_searches(
            query,
            limit=per_source_limit,
            from_year=from_year,
            s2_fail_fast=s2_fail_fast,
        )
    if openalex_available:
        source_calls.append(("openalex", search["openalex"]))
    # S-10: if S2 just 429'd (its adaptive cooldown is armed process-wide), skip
    # it for the rest of this refresh pass instead of queuing every remaining
    # lane behind the 30 s floor + waiting out each lane deadline. Strictly
    # reduces calls — never adds any. The cooldown self-clears after 60 s.
    s2_cooling = enabled["semantic_scholar"] and get_source_http_client(
        "semantic_scholar"
    ).is_in_adaptive_cooldown()
    if s2_cooling:
        logger.debug("Skipping Semantic Scholar lane: adaptive 429 cooldown active")
        if skipped is not None:
            skipped.append(
                ("semantic_scholar", "rate-limited: Semantic Scholar answered 429 recently; skipped until its cooldown ends")
            )
    if enabled["semantic_scholar"] and not s2_cooling:
        source_calls.append(("semantic_scholar", search["semantic_scholar"]))
    source_calls += [
        (source, search[source])
        for source in ("crossref", "arxiv", "biorxiv", "europe_pmc")
        if enabled[source]
    ]
    return source_calls


def _ranked_searches(
    query: str, *, limit: int, from_year: int | None, s2_fail_fast: bool
) -> dict[str, Callable[[], list[dict]]]:
    """Per source, the call that returns its best ``limit`` matches."""

    return {
        "openalex": lambda: openalex_related.search_works_hybrid(
            query, limit=limit, from_year=from_year
        ),
        "semantic_scholar": lambda: semantic_scholar.search_papers(
            query,
            limit=limit,
            raise_on_rate_limit=s2_fail_fast,
            max_retries=1 if s2_fail_fast else None,
        ),
        "crossref": lambda: crossref.search_works(query, limit=limit, from_year=from_year),
        "arxiv": lambda: arxiv.search_works(query, limit=limit, from_year=from_year),
        "biorxiv": lambda: biorxiv.search_works(query, limit=limit, from_year=from_year),
        "europe_pmc": lambda: europe_pmc.search_works(query, limit=limit, from_year=from_year),
    }


def _new_paper_searches(
    query: str, new: NewPapersSearch, *, on_cap: Callable[[str], None]
) -> dict[str, Callable[[], list[dict]]]:
    """Per source, the call that returns every match since ``new.since``.

    The date bounds the answer; it does not order it. Sorted by date, the
    newest 100 of a loose search held 2 real matches where the best 100 held 36
    (OpenAlex, 60 days), so each source is asked for the exact rule instead.
    Crossref cannot: it gives its best matches of the window.
    """

    def search_openalex() -> list[dict]:
        found = openalex_related.search_new_works(
            new.queries["openalex"],
            published_since=new.since,
            limit=NEW_PAPERS_CAP,
            on_cap=lambda: on_cap("openalex"),
        )
        if new.with_topic_matches:
            found += openalex_related.search_works(
                query, limit=_TOPIC_RANKED_ROWS, published_since=new.since
            )
        return found

    def complete(source: str, adapter) -> Callable[[], list[dict]]:
        return lambda: adapter.search_new_works(
            new.queries[source],
            published_since=new.since,
            limit=NEW_PAPERS_CAP,
            on_cap=lambda: on_cap(source),
        )

    return {
        "openalex": search_openalex,
        "semantic_scholar": lambda: semantic_scholar.search_new_papers(
            new.queries["semantic_scholar"],
            published_since=new.since,
            on_cap=lambda: on_cap("semantic_scholar"),
        ),
        "crossref": lambda: crossref.search_works(
            query, limit=_CROSSREF_NEW_ROWS, published_since=new.since
        ),
        "arxiv": complete("arxiv", arxiv),
        "biorxiv": lambda: biorxiv.search_works(
            query,
            limit=NEW_PAPERS_CAP,
            published_since=new.posted_since,
            on_cap=lambda: on_cap("biorxiv"),
        ),
        "europe_pmc": complete("europe_pmc", europe_pmc),
    }


def _stamp_candidate_provenance(candidate: dict, source_name: str, query: str) -> None:
    """Stamp the provenance fields every merge layer sets on a candidate.

    Shared by the Discovery lens merge (`_merge_candidates_from_sources`)
    and the Find & Add ranking (`rank_by_query_relevance`) so the two
    scoring strategies can't drift on what a candidate carries."""
    candidate["source_api"] = source_name
    candidate["source_key"] = str(candidate.get("source_key") or query)
    candidate["source_type"] = (
        str(candidate.get("source_type") or "").strip()
        or ("preprint_lane" if source_name in PREPRINT_SOURCE_KEYS else "external_search")
    )
    candidate["query"] = query


def _merge_candidates_from_sources(
    items_by_source,
    query,
    *,
    limit,
    mode,
    temperature,
    enabled=None,
):
    """Dedup one query without making API identity a relevance feature."""

    merged: dict[str, dict] = {}
    best_rank_score: dict[str, float] = {}
    for source_name, items in items_by_source:
        if enabled is not None and not enabled.get(source_name):
            continue
        if not items:
            continue

        total = max(len(items), 1)
        for idx, item in enumerate(items):
            candidate = dict(item)
            key = candidate_dedup_key(candidate)
            if key in ("url:", "title:"):
                continue

            rank_factor = clamp(1.0 - (idx / total), 0.05, 1.0)
            candidate["score"] = round(rank_factor, 4)
            _stamp_candidate_provenance(candidate, source_name, query)

            prev = merged.get(key)
            if prev is None:
                merged[key] = candidate
                best_rank_score[key] = rank_factor
                continue
            if best_rank_score[key] < rank_factor:
                merged[key] = _merge_candidate_metadata(candidate, prev)
                best_rank_score[key] = rank_factor
            else:
                merged[key] = _merge_candidate_metadata(prev, candidate)

    query_norm, tokens = build_query_tokens(query)
    text_weight = clamp(
        0.78 - (0.30 * float(temperature or 0.0))
        - (0.08 if mode == "explore" else 0.0),
        0.40,
        0.80,
    )
    for key, candidate in merged.items():
        text_match = query_match_score(query_norm, tokens, candidate)
        candidate["score"] = round(
            clamp(
                (text_weight * text_match)
                + ((1.0 - text_weight) * best_rank_score[key]),
                0.0,
                1.0,
            ),
            4,
        )
    ranked = sorted(merged.values(), key=lambda x: float(x.get("score", 0.0) or 0.0), reverse=True)
    return ranked if limit is None else ranked[: max(1, limit)]


def rank_by_query_relevance(items_by_source, query, *, limit, enabled=None):
    """Search-engine ranking for the Find & Add surface (D-FA ranking contract).

    Dedup + rank candidates from ``(source_name, items)`` pairs by closeness
    to the *query*, not personal fit:

    - **Reciprocal Rank Fusion** over each source's own relevance order
      (every engine sorts by relevance; arXiv/Crossref are asked to
      explicitly). A paper returned by several engines accumulates
      ``1/(RRF_K + rank)`` per appearance, so cross-source consensus rises.
    - **Query-text match** (`core.scoring_math.query_match_score`): exact/near title, author
      and abstract matches dominate — pasting a title puts that paper first.

    Final score = 0.7 · text match + 0.3 · normalized RRF. Deliberately
    profile-free: no source weights, no explore/temperature bias, no
    personal-fit scoring — those belong to the Discovery lens merge
    (`_merge_candidates_from_sources`). Personal fit is computed *after*
    ranking, for the per-result chip only.

    ``enabled`` filters sources when provided (the streamed path passes it).
    """
    query = (query or "").strip()
    query_norm, query_tokens = build_query_tokens(query)

    merged: dict[str, dict] = {}
    rrf_by_key: dict[str, float] = {}
    for source_name, items in items_by_source:
        if enabled is not None and not enabled.get(source_name):
            continue
        for idx, item in enumerate(items or []):
            candidate = dict(item)
            key = candidate_dedup_key(candidate)
            if key in ("url:", "title:"):
                continue
            rrf_by_key[key] = rrf_by_key.get(key, 0.0) + rrf_weight(idx + 1)
            _stamp_candidate_provenance(candidate, source_name, query)
            prev = merged.get(key)
            merged[key] = candidate if prev is None else _merge_candidate_metadata(prev, candidate)

    if not merged:
        return []

    max_rrf = max(rrf_by_key.values())
    for key, candidate in merged.items():
        text_match = query_match_score(query_norm, query_tokens, candidate)
        consensus = (rrf_by_key[key] / max_rrf) if max_rrf > 0 else 0.0
        candidate["score"] = round(clamp((0.7 * text_match) + (0.3 * consensus), 0.0, 1.0), 4)

    ranked = sorted(merged.values(), key=lambda x: float(x.get("score", 0.0) or 0.0), reverse=True)
    return ranked[: max(1, limit)]


def search_across_sources(
    query: str,
    *,
    limit: int | None = None,
    from_year: int | None = None,
    new_papers: NewPapersSearch | None = None,
    settings: dict[str, str] | None = None,
    only_sources: frozenset[str] | None = None,
    mode: str = "core",
    temperature: float = 0.28,
    lane_deadline_s: float | None = None,
    diagnostics: dict[str, Any] | None = None,
) -> list[dict]:
    """Run one query across enabled discovery sources and merge candidates.

    Parameters
    ----------
    limit, from_year:
        The best ``limit`` candidates since a year. ``limit=None`` keeps all.
    new_papers:
        Ask each source for everything new since a date instead: every match of
        the rule, not the best few. ``query`` then serves the sources without
        AND and OR, and the ranking of the merged result.
    lane_deadline_s:
        Wall-clock cap on the fan-out.  Sources that have not returned by
        this deadline are dropped for this lane (their thread may keep
        running but the lane does not wait).  Defaults to
        `DEFAULT_LANE_DEADLINE_S`.  Pass `0` or a negative value to
        disable.
    diagnostics:
        If supplied, the function mutates this dict with per-source
        timing and timeout info:
            ``per_source_ms``: {source_name: wall_clock_ms}
            ``timed_out_sources``: [source_name, ...]
            ``failed_sources``: [{"source", "kind", "reason"}, ...] — every enabled
                                source that gave no answer: its request
                                failed, it missed the deadline, or it was
                                skipped (quota spent, 429 cooldown).
            ``slowest_source``: (source_name, ms) of the slowest returned
                                source (excludes timeouts).
            ``capped_sources``: [source_name, ...] whose answer to a
                                ``new_papers`` search hit its safety cap.

    Failure contract (ledger 106 item 3c): a source that failed is never read
    as "no results". When some sources answered, their hits are returned and
    the failed ones are listed in ``failed_sources``. When NO enabled source
    answered, this raises `SourceRequestError` (``source="all"``) naming each
    source and its reason. Network switched off raises
    `NetworkAccessDisabledError` before anything is asked; an
    `ExternalAccessError` from any source (quota refusal) propagates. ``[]``
    means the sources answered and matched nothing (or the query was empty,
    or the user disabled every source).
    """
    query = (query or "").strip()
    if not query:
        return []

    require_network_access("discovery source search")
    enabled = resolve_source_policy(settings, only=only_sources)
    if not any(enabled.values()):
        return []

    # Per-source limit is intentionally bounded to avoid request explosions.
    per_source_limit = max(3, min(25, limit or 25))
    capped: list[str] = []
    skipped: list[tuple[str, str]] = []
    source_calls = _build_source_calls(
        query,
        per_source_limit=per_source_limit,
        from_year=from_year,
        enabled=enabled,
        skipped=skipped,
        new_papers=new_papers,
        on_cap=capped.append,
    )
    failed_sources: list[dict[str, str]] = [
        {"source": source_name, "kind": "skipped", "reason": reason} for source_name, reason in skipped
    ]

    per_source_ms: dict[str, int] = {}

    def _timed_source(source_name: str, fn):
        """Wrap a source call so its wall-clock is recorded per source."""
        bound = bind_source_diagnostics(fn)

        def _run() -> list[dict]:
            started = perf_counter()
            try:
                return bound() or []
            finally:
                per_source_ms[source_name] = int(round((perf_counter() - started) * 1000))

        return _run

    deadline = lane_deadline_s if lane_deadline_s is not None else DEFAULT_LANE_DEADLINE_S
    deadline_enabled = deadline and deadline > 0

    results_by_source: list[tuple[str, list[dict]]] = []
    timed_out_sources: list[str] = []
    # NOTE: `ThreadPoolExecutor` as a context manager calls
    # `shutdown(wait=True)` on exit, which would block waiting for the
    # slow sources we are trying to abandon.  Manage the executor
    # explicitly so we can return as soon as the deadline fires and call
    # `shutdown(wait=False)` — background HTTP threads finish on their
    # own (each source library already caps its per-request timeout).
    executor = bounded_thread_pool(
        max(1, min(6, len(source_calls))),
        thread_name_prefix="lens-source",
    )
    try:
        future_map = {
            executor.submit(_timed_source(source_name, search_fn)): source_name
            for source_name, search_fn in source_calls
        }
        done, not_done = wait(
            list(future_map.keys()),
            timeout=deadline if deadline_enabled else None,
        )
        for future in done:
            source_name = future_map[future]
            try:
                items = future.result() or []
            except ExternalAccessError:
                raise  # network off / quota refusal: stops the caller
            except Exception as exc:
                # Never read as "no results". A provider failure is recorded
                # with its kind; anything else is ALMa's own fault and is
                # logged with the trace.
                kind = failure_kind(exc)
                if kind == "internal":
                    logger.warning("Source search crashed (%s): %s", source_name, exc, exc_info=exc)
                else:
                    logger.info("Source search failed (%s, %s): %s", source_name, kind, exc)
                failed_sources.append({"source": source_name, "kind": kind, "reason": str(exc)})
                continue
            results_by_source.append((source_name, items))
        for future in not_done:
            source_name = future_map[future]
            timed_out_sources.append(source_name)
            failed_sources.append(
                {
                    "source": source_name,
                    "kind": "timeout",
                    "reason": f"no answer within the {deadline:.0f} s lane deadline",
                }
            )
            logger.debug(
                "source %s did not return before lane deadline (%.1fs); dropped",
                source_name,
                deadline,
            )
            # Also attempt cancellation — this will only succeed for futures
            # that have not yet started, but is cheap and harmless otherwise.
            future.cancel()
    finally:
        # wait=False so we return immediately; the running worker threads
        # keep running until their per-request HTTP timeouts fire, then
        # exit naturally.  Python's process-level cleanup joins them on
        # interpreter shutdown.
        executor.shutdown(wait=False)

    if diagnostics is not None:
        diagnostics["per_source_ms"] = dict(per_source_ms)
        diagnostics["timed_out_sources"] = list(timed_out_sources)
        diagnostics["failed_sources"] = list(failed_sources)
        diagnostics["capped_sources"] = sorted(set(capped))
        if per_source_ms:
            slowest = max(per_source_ms.items(), key=lambda kv: kv[1])
            diagnostics["slowest_source"] = {"source": slowest[0], "duration_ms": slowest[1]}

    if not results_by_source and failed_sources:
        # Nobody answered: an outage, not an empty result.
        raise SourceRequestError(
            "Every search source failed: "
            + "; ".join(f"{row['source']}: {row['reason']}" for row in failed_sources),
            source="all",
        )

    return _merge_candidates_from_sources(
        results_by_source,
        query,
        limit=limit,
        mode=mode,
        temperature=temperature,
    )


def stream_across_sources(
    query: str,
    *,
    limit: int,
    from_year: int | None,
    settings: dict[str, str] | None = None,
    lane_deadline_s: float | None = None,
    s2_fail_fast: bool = False,
):
    """Yield per-source results as each lane completes.

    Generator variant of ``search_across_sources`` for the Find & Add
    streaming surface. Emits dict events of one of these shapes:

        {"type": "source_pending",  "source": <name>}            # at lane start
        {"type": "source_complete", "source": <name>, "items": [...], "ms": <int>}
        {"type": "source_timeout",  "source": <name>, "ms": <int>}
        {"type": "source_error",    "source": <name>, "kind": <str>, "error": <str>, "ms": <int>}

    ``kind`` is `core.fetch_outcome.failure_kind`'s one word (``unreachable``,
    ``timeout``, ``rate_limited``, ``http_error``, ``malformed``, ``refused``,
    ``internal``) or ``skipped`` for a source not asked (quota spent, 429
    cooldown); ``error`` is the detail.

    Every enabled source ends with exactly one event; a source whose request
    failed (the adapters raise `SourceRequestError`, ledger 106 item 3c) ends
    with ``source_error`` and its reason, never ``source_complete`` with no
    items. Network switched off raises `NetworkAccessDisabledError` before the
    first event.

    The caller is responsible for the candidate-merge / dedup / ranking
    layer; this function only fans out and yields raw items so the UI
    can render skeletons → per-source results → final ranked list as
    they arrive.
    """
    query = (query or "").strip()
    if not query:
        return

    # Network off: raise before any event, so the caller shows "network is
    # off" instead of an empty result list.
    require_network_access("discovery source search")
    enabled = resolve_source_policy(settings)
    if not any(enabled.values()):
        return

    per_source_limit = max(3, min(25, limit))
    skipped: list[tuple[str, str]] = []
    source_calls = _build_source_calls(
        query,
        per_source_limit=per_source_limit,
        from_year=from_year,
        enabled=enabled,
        s2_fail_fast=s2_fail_fast,
        skipped=skipped,
    )

    deadline = lane_deadline_s if lane_deadline_s is not None else DEFAULT_LANE_DEADLINE_S
    deadline_enabled = deadline and deadline > 0

    # Emit pending events up front so the UI can render skeletons immediately.
    for source_name, _ in source_calls:
        yield {"type": "source_pending", "source": source_name}
    # An enabled source skipped before it started ends at once, with its reason.
    for source_name, reason in skipped:
        yield {"type": "source_error", "source": source_name, "kind": "skipped", "error": reason, "ms": 0}

    executor = bounded_thread_pool(
        max(1, min(6, len(source_calls))),
        thread_name_prefix="findadd-stream",
    )
    started_at = perf_counter()
    deadline_at = started_at + deadline if deadline_enabled else None
    # When each lane ANSWERED, stamped by the worker thread itself. The
    # consumer of this generator may be slow (it decorates results between
    # events); the lane's `ms` and its deadline must not measure that.
    answered_at: dict[Future, float] = {}

    def _stamp(future: Future) -> None:
        answered_at.setdefault(future, perf_counter())

    def _answer(future: Future, source_name: str) -> dict:
        ms = int(round((answered_at.get(future, perf_counter()) - started_at) * 1000))
        try:
            items = future.result() or []
        except Exception as exc:
            kind = failure_kind(exc)
            if kind == "internal":
                # Not a provider answer: ALMa's own fault, logged with the trace.
                logger.warning("Source search crashed (%s): %s", source_name, exc, exc_info=exc)
            else:
                logger.info("Source search failed (%s, %s): %s", source_name, kind, exc)
            return {"type": "source_error", "source": source_name, "kind": kind, "error": str(exc), "ms": ms}
        return {"type": "source_complete", "source": source_name, "items": items, "ms": ms}

    try:
        future_map = {
            executor.submit(bind_source_diagnostics(search_fn)): source_name
            for source_name, search_fn in source_calls
        }
        for future in future_map:
            future.add_done_callback(_stamp)
        # Not `as_completed(timeout=)`: it yields every already-finished future
        # before it looks at the clock, so a slow consumer kept a hung lane
        # spinning until it returned on its own (minutes on a Pi, task 100).
        # Here the clock is checked on every step, whatever the consumer did.
        pending = set(future_map)
        while pending:
            remaining = None if deadline_at is None else deadline_at - perf_counter()
            if remaining is not None and remaining <= 0:
                break
            done, pending = wait(pending, timeout=remaining, return_when=FIRST_COMPLETED)
            for future in sorted(done, key=lambda f: answered_at.get(f, 0.0)):
                yield _answer(future, future_map[future])
        # The deadline passed. A lane that answered before it still counts;
        # every other lane is reported as timed out and abandoned.
        for future in sorted(pending, key=lambda f: answered_at.get(f, float("inf"))):
            source_name = future_map[future]
            if future.done() and answered_at.get(future, float("inf")) <= deadline_at:
                yield _answer(future, source_name)
                continue
            future.cancel()
            ms = int(round((perf_counter() - started_at) * 1000))
            yield {"type": "source_timeout", "source": source_name, "ms": ms}
    finally:
        executor.shutdown(wait=False)


def merge_streamed_results(
    raw_by_source: dict[str, list[dict]],
    query: str,
    *,
    limit: int,
    settings: dict[str, str] | None = None,
) -> list[dict]:
    """Dedup + rank per-source raw items collected via
    `stream_across_sources` by query relevance (RRF + query-text match).

    This is the Find & Add ranking: closeness to what the user *typed*
    decides the order, search-engine style. The Discovery lens merge and its
    branch exploration policy are intentionally not used here."""
    query = (query or "").strip()
    if not query or not raw_by_source:
        return []

    enabled = resolve_source_policy(settings)
    return rank_by_query_relevance(
        raw_by_source.items(),
        query,
        limit=limit,
        enabled=enabled,
    )
