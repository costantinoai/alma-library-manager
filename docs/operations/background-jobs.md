---
title: Background jobs
description: How long-running operations are tracked, the Activity envelope contract, and what to do when a job fails.
---

# Background jobs

Anything that takes more than a couple of seconds runs as a
**background job** — queued in APScheduler, executed in a worker
thread, surfaced in the Activity panel.

This page documents the contract.

## The Activity envelope

A long-running endpoint returns immediately with a JSON envelope:

```json
{
  "job_id": "f3b2a4e8-…",
  "status": "queued",
  "message": "Refresh started; track progress in Activity."
}
```

Possible statuses on creation:

| Status | Meaning |
|---|---|
| `queued` | Job created, scheduler will pick it up. |
| `running` | Job already running (returned synchronously by short paths). |
| `already_running` | Another instance of the same job is already in flight; this call is a no-op. |
| `noop` | Nothing to do (e.g. "no unresolved imports"). |

Once the job is in flight, query `/api/v1/activity/{job_id}` to
poll its state, or watch the Activity panel which subscribes to
status changes.

## Status lifecycle

```mermaid
stateDiagram-v2
    direction LR
    [*] --> queued
    queued --> running: scheduler picks up
    queued --> cancelled: unscheduled before it starts
    running --> succeeded
    running --> failed
    running --> cancelling: you press Stop or Kill
    cancelling --> cancelled: runner exits / thread killed
    cancelling --> cancelled: reaped (no worker left)
    succeeded --> [*]
    failed --> [*]
    cancelled --> [*]
```

`cancelling` is a *transient* state, never a resting one. Every path out
of it is covered: the runner exits at its checkpoint, the killed thread
unwinds, or — if no worker is left to do either — the row is closed
outright. See [Cancellation](#cancellation).

A job carries:

* **`progress`** — float 0.0–1.0 when measurable, null otherwise.
* **`message`** — short status string, updated as the job
  progresses.
* **`per_source_timing`** — per-source latencies for jobs that
  fan out across external APIs.
* **`logs`** — append-only log stream (queryable at
  `/api/v1/activity/{job_id}/logs`).
* **`terminal_message`** — the final status message, written once
  on completion. Pinned not to leak from in-progress logs.

## Cancellation

Every active row in the Activity panel carries **two stop verbs** with
different promises:

| Control | Endpoint | Promise |
|---|---|---|
| **■ Square** — graceful stop | `POST /activity/{job_id}/stop` | The worker keeps control: it finishes the batch in flight, commits what it did, and exits at its next cooperative checkpoint. Nothing is lost. |
| **✕ X** — hard kill | `POST /activity/{job_id}/cancel` | Raises the same flag **and** injects `JobCancelled` into the worker thread via `PyThreadState_SetAsyncExc`, so a pure-Python loop stops at the next bytecode boundary instead of waiting for a checkpoint. The in-flight batch may be lost. |

Both act on the **operation**, never on the row: a running job cannot be
dismissed from the panel, because a hidden job that keeps running is worse
than a visible one.

The graceful path is **cooperative**. A worker in the middle of an HTTP
call to an external API finishes that call before checking the flag, so
expect a few seconds of latency. The hard path narrows that window but
cannot beat it entirely — a thread blocked in C-level socket I/O still
only reacts when control returns to Python.

The scheduler enforces cancellation centrally: once `cancel_requested=true`
is recorded, later progress updates cannot move the job back to `running`,
and a job that returns after a cancel request is finalized as `cancelled`
rather than `completed`. Only a request makes a stop: a runner that ends its
own row `cancelled` without one keeps its message and `cancel_requested=0`
(`schedule_immediate` no longer rewrites it to "Operation cancelled").
Activity status/log checkpoints raise the
cancellation exception on the hard path (never on the graceful one — that
would abort the runner from outside and defeat the point). Runners should
still check `is_cancellation_requested()` inside long inner loops and
before expensive external calls, so they stop before the next Activity
write when possible.

### A stop verb always terminates the row

A job's worker lives in the backend process. When that process dies —
a `uvicorn --reload` restart during development, a crash, a container
stop — the `operation_status` row survives in SQLite but the thread does
not. Such a row is **ownerless**: no checkpoint will ever come around,
and there is no thread to interrupt.

Both stop verbs detect this (`scheduler.has_running_thread`) and close the
row immediately as `cancelled`, with an error explaining that the worker
was already gone. Without that check the row parks at `cancelling`
forever, and — because every click re-stamps `updated_at` — each press
resets the reaper's staleness clock and makes the ghost *less* likely to
be cleaned up. (That was a live bug, fixed 2026-07-25.)

### The orphan reaper

`scheduler.reap_orphan_jobs` closes rows that say `queued / scheduled /
running / cancelling` but have gone quiet for more than **300 s**. It runs
at startup, on every `find_active_job` lookup, and on its own **5-minute
interval** — the interval matters, because a job orphaned seconds before a
restart is not yet 300 s stale at boot and would otherwise never be swept
in an idle app.

How a row is closed depends on why it stopped:

* `cancel_requested = 0` → **orphan**: message `Orphaned across process
  restart; auto-cancelled`. This exact string is what
  `resume_orphaned_sweeps` keys its auto-resume on, so the interrupted
  backlog continues after the restart.
* `cancel_requested = 1` → **your stop**: message `Operation cancelled`,
  flag preserved. Closing it as an orphan would launder a cancel into a
  resume marker and relaunch the job you just killed.

## Who may restart a job

Three rules, and they follow from one principle: **the app may resume its
own decisions; it may not overturn yours.**

**1. A manual stop stays stopped.** Stopping a *background* run puts that
operation on a **24-hour cooldown**
(`maintenance.<task>.paused_by_user_until`). While it holds, both automatic
schedulers skip the task: the hourly idle healer
(`maintenance_repair_periodic`) and the startup orphan-resume
(`resume_orphaned_sweeps`). The Health card shows *Paused by you until …*
with a **Resume** control; the cooldown also lifts when you run the task
by hand, or when the stamp lapses.

The `auto_enabled` toggle is **not** touched — a stop is a "not now", not
a policy change, so your standing automation preference survives it.

Stopping a run **you** launched (Health → Run now, `trigger_source='user'`)
aborts only that run. Your automation policy is none of that click's
business.

**2. An app-side pause resumes on its own.** When a sweep yields to you
(`paused_for_user` — see the yield rules under
[Concurrency](#concurrency-rules)) it writes **no** cooldown. The healer
picks the work back up on its next tick once the prioritised operation is
done and the app is idle again. The paused run's row ends `completed` with
the pause message (`Paused for user activity (…); will resume when idle`) and
`result.abort_reason = paused_for_user`, whichever phase it paused in: it
never reads as a stop.

**3. Superseded work is absorbed, not re-run.** Nothing anywhere stores a
"resume job X" intent. Every resume path recomputes
`task_pending_count` from live database state and skips the key when
`find_active_job` reports one already in flight. So if the operation that
took priority happened to drain the same backlog, the paused work simply
has nothing left to do and is never scheduled — absorption by
construction, not by bookkeeping.

## Concurrency rules

* **Same job, only one instance.** Author refresh, feed refresh,
  lens refresh, bulk backfill all enforce single-instance via a
  job-key lock. A second call returns `already_running`.
* **Different jobs run concurrently — but the pool is bounded.** Up
  to `ALMA_SCHEDULER_WORKERS` (default **5**) background jobs run at
  once; the rest queue. This keeps a burst of heavy jobs from
  starving the app's database writer. Lower it on a small host, raise
  it if you have CPU to spare. (Why it matters:
  [Architecture → Concurrency & write contention](../development/architecture.md#concurrency-write-contention).)
* **Read endpoints don't block on jobs.** `/api/v1/library/saved`,
  `/api/v1/feed`, `/api/v1/authors` stay responsive even during a
  heavy refresh.
* **Typed admission policy.** Every producer is classified in one catalog
  (`core/job_policy.py`) by operation-key namespace — class, priority lane,
  resources, sources, coalescing/durability. A structural test fails CI on any
  unclassified scheduling call.
* **Background work yields to the user** (task 37). One gate
  (`job_policy.admit_maintenance` + `scheduler.may_background_run`) governs every
  background health sweep, checked both when it *starts* and at each continuation
  boundary: it runs only when **no other operation is active** and the app has been
  **idle for 3 minutes** (an in-memory activity clock — no write on a GET), and a
  running sweep **pauses the moment the user acts**, leaving its work queued
  (retryable) for the idle healer to resume. The clock ignores two routes that are
  polled by machines, not people: `GET /activity` (app-wide, every 12 s) and
  `GET /health` (the container `HEALTHCHECK`, every 30 s) — counting the latter
  made `app_is_idle()` permanently false inside Docker, so no background sweep ever
  ran there. Background provider calls also
  **reserve 200 OpenAlex credits for the user**. The shared quota planner prices
  list/filter calls at one credit and paid searches at ten, then rejects an
  automatic plan before launch when its full bounded cost would cross that
  floor. Health reports the planned cost, remaining credits, and the last
  credit-limit abort. Manual user operations never pause and use the full quota,
  but the same preflight prevents a plan that exceeds the provider's hard pool.
* **Per-job nested fan-out budget.** `ALMA_SCHEDULER_WORKERS` bounds how many
  jobs run at once; `JobPolicy.fanout_budget` bounds how *wide* each one fans
  out. A job that internally spawns a `ThreadPoolExecutor` (discovery retrieval
  lanes, S2 `/paper/batch`, per-author works expansion, library enrichment) goes
  through `core.concurrency.bounded_thread_pool`, which clamps the pool to the
  running job's budget — so N concurrent jobs can't each open a 12-worker pool
  and storm SQLite / the upstream APIs. The clamp applies **only on the
  background-job path**: interactive request-path fan-out (a user clicking
  Discover / Find & Add) keeps its full width, since there latency, not writer
  contention, is the concern. Latency-sensitive network namespaces
  (discovery/feed/lenses) carry a generous budget; DB-writing namespaces a
  tighter one. A structural test fails CI on any raw `ThreadPoolExecutor(…)`
  outside the one primitive.

## Common job types

| Job | Triggers |
|---|---|
| Author deep-refresh | Per-author manual (`POST /authors/{id}/deep-refresh`). In bulk it runs as Health tasks: **Backfill stale author corpora** (`corpus_backfill_stale`) runs the same deep refresh, one author at a time, for followed authors and for Library authors with 3+ saved papers (not followed) whose corpus is stale, failed, unverified or thin (each run first gives such a Library author a background `authors` row; followed authors first, Library authors in what the per-run cap leaves; Activity counts the two apart; a Library author whose history was never pulled counts as unverified). The other Library authors are not kept current: the run's Activity log and Health (**Library authors not kept current**) say how many; **Expand author works** (`author_works`) and **Recompute author centroids** (`author_centroids`) cover the works and centroid steps. (There is no nightly author refresh: new works from followed authors arrive through the Feed's author monitors.) |
| Feed refresh | Manual + scheduler (every few hours). |
| Lens refresh | Manual per-lens. Default `LENS_REFRESH_LIMIT = 50` (post-filter target — the backend oversamples internally so 50 actually land); runs four retrieval lanes (lexical, vector, graph, external) on every machine, each emitted as a **child Activity row** under the parent `lens_refresh_<id>` so per-lane status / duration / failure is visible in the Activity panel. The parent's log carries `lane.{name}.start` and `lane.{name}.completed` markers linking to the subtask via `subtask_job_id`. After retrieval the parent merges by candidate identity (so cross-lane hits accumulate `consensus_count`), measures every candidate then ranks with the one family prior (`ranker.apply_repaired_prior`), applies the diversity pass (per-author cap = 2, per-source-key cap ≈ 25 %), then stages survivors. Branches are rebuilt on every refresh and go through the auto-lifecycle pass (rotate when `auto_weight ≤ 0.65`, auto-mute when `≤ 0.55`) before the external lane fans out. |
| Discovery refresh (legacy global) | Manual. |
| Inbox capture sweep | Scheduler every `INBOX_SWEEP_INTERVAL_MINUTES` (default 5; `0` disables), plus manual via `POST /api/v1/inbox/sweep` or Settings → Plugins → "Check capture now" (its own Activity job, `inbox.capture_sweep_manual`, run in the background like the scheduled one). Polls every active, configured receive integration, resolves each new message and parks the paper at `status='inbox'`. **Self-gating**: returns immediately when no adapter is available, so a token-less install does no work and logs nothing. **Idempotent**: messages are keyed `(channel, external_id)` in `inbox_messages`, so at-least-once delivery — a re-poll, or a crash mid-batch — cannot capture the same paper twice. Network I/O happens strictly outside the write window; the paper row and its ledger row commit together in one `write_section`. Job policy namespace `inbox` (NOTIFICATION, `max_concurrency=1`, `fanout_budget=1`) — overlapping sweeps would re-fetch the same window. |
| Fetch missing S2 vectors | Health → repair cards. |
| Resolve missing identity (title resolution) | Health → repair cards. Title-only papers with no usable identifier are resolved via OpenAlex `/works?search` first, then an S2 `/paper/search` fallback (≤50/run). Runs through the **decoupled multi-source pipeline** (`run_staged_fetch_pipeline`): OpenAlex and the S2 fallback are **two independent stages**, each on its own rate-limited pool, with OpenAlex misses flowing into the S2 stage's queue — so the sources fetch concurrently and an OpenAlex 429 never stalls the S2 stage or the single batched writer. **Time-boxed per outer run** and self-rescheduling, so one click drains an arbitrary backlog in short chunks that survive a `--reload`. Every attempt is ledger-stamped (resolved / sticky `terminal_no_match` / TTL'd retryable) so dead-end titles leave the pool. |
| Compute embeddings (local SPECTER2) | Health → repair cards, and the local fill check above. When no paper is left, the same check starts `embeddings.local_lead_fill`: local vectors for Discovery leads Semantic Scholar has nothing for, at most 300 in 24 hours, in runs of up to 5 minutes. After that it starts `embeddings.local_specter2_reencode` once per install: every local vector without the current encoder mark is computed again, in slices like the fill, each slice the child of the one before in Activity. |
| Cluster Library | Insights → Graph → Re-cluster. |
| Generate cluster labels | After clustering. |
| Bulk tag suggestions | Library → Tags, with the Auto tagger add-on on. |
| BibTeX / Zotero import | Import dialog. |
| OpenAlex resolve | Library → Imports → Resolve. |
| Enrich imports | Library → Imports → Enrich. |
| Preprint dedup | Health → repair cards. |
| Corpus metadata rehydration | Health → repair cards, **and auto-triggered after every paper insert** via a **coalescing dispatcher**. Every insert path — single (Library save, importer, engine, OpenAlex client) and batch (Feed ingest, Discovery staging) — writes a durable per-paper row to the hydration ledger (`enqueue_pending_hydration`) and then schedules **ONE** fixed-key drain (`papers.rehydrate_metadata:openalex:metadata`, `trigger_source="auto:paper_insert"`): N inserts upsert N ledger rows but coalesce onto a single dispatcher via `find_active_job`, **not** N target-scoped jobs (the old per-paper keys produced 1,530-key job storms). No starvation — the OpenAlex selector drains **newest-first**, so a fresh insert is serviced in the first chunk; the auto drain is bounded (25 papers/sweep), while Health/manual runs send an explicit `max_items`. A periodic **hydration-drain tick** (every 15 min, `ALMA_HYDRATION_DRAIN_INTERVAL_MINUTES`) re-schedules the coalescing drain whenever the durable ledger holds pending rows, so work enqueued before a restart resumes under one dispatcher. Five phases per run — Phase 0 (identity resolution for title-only papers) and Phase 3 (OA / landing-page abstract recovery) bracket the three below. **Every per-item network loop runs through a concurrent-fetch → single-batched-writer pipeline** (`core/fetch_pipeline.py`): bounded pools do network only (rate-limited at the source client, clamped to the job's `fanout_budget`) and one writer thread batches the `write_section` flushes — so the writer lock is never held across a network call and a per-paper search loop runs ~4-5× faster than the old serial interleave. **(0) Title resolution** — runs the **decoupled multi-source pipeline** (`run_staged_fetch_pipeline`, shared with the standalone "Resolve missing identity" sweep): OpenAlex `/works?search` and the S2 `/paper/search` fallback are two **independent concurrent stages** (OpenAlex misses queue into the S2 stage), so an OpenAlex 429 can't stall the S2 stage or the writer; an accepted OpenAlex match fills the **full work from that same response** (no Phase-1 re-fetch); every attempt is ledger-stamped so a stale / non-fetchable title leaves the pool. **(1) OpenAlex batched** (100 work IDs per call — the documented OR-filter ceiling) repairs DOI / abstract / URL / publication date / authorships / topics / references via `merge_openalex_work_metadata`. **(1.5) Semantic Scholar batched** (≤250 papers / ≤500 lookup IDs per call) fills `tldr` and `influential_citation_count` (both surfaced downstream — PaperCard renders TLDR, Discovery's `citation_quality` ranker reads influential count) plus abstract fallback. **(2) Crossref batched** (≤50 DOIs per call via `filter=doi:…`, polite pool) is the last-resort abstract fill for OpenAlex+S2 misses. Per-source ledger (`paper_enrichment_status` keyed `(paper_id, source, purpose)`) — `unchanged` rows get a 30-day TTL so OpenAlex's late abstract backfills are picked up without manual intervention. |
| Author metadata rehydration | Health → repair cards, and auto-triggered at low priority when import-created authors first enter the corpus plus high priority on follow / merge. Follows/merges **coalesce** onto ONE author lane (fixed key `authors.rehydrate_metadata`) — five rapid follows make one job, not five — because the triggering author is durable + high-priority in the ledger and the drain services the eligible (due, followed-first) pool. Runs through the maintenance task and the Activity envelope. Default auto and manual runs pass `limit=None`, so they drain **all eligible authors**; explicit `limit` remains available for bounded probes. Four-source fan-out: OpenAlex profile/affiliation/ORCID aliases, ORCID profile + employment/education evidence, Semantic Scholar profile/aliases when an S2 id exists, and Crossref recent-authorship affiliations when ORCID exists. Per-source ledger (`author_enrichment_status` keyed `(author_id, source, purpose)`) makes reruns idempotent; `author_affiliation_evidence` is replaced per source on successful refresh and then recomputes `authors.affiliation` from weighted evidence. |
| Discovery frontier rebuild | The periodic citation-graph job (every 24 h), and on demand Health → **Rebuild the Discovery frontier** (`discovery_frontier`, `POST /health/operations/discovery_frontier/run`). Both run `frontier.run_frontier_maintenance`: bibliographic coupling, then query and taste leads, then Semantic Scholar vectors, then the deletion of leads that expired more than 30 days ago. |
| Alert evaluate-and-send | Per-alert manual + scheduler. |

## What "failed" means

A `failed` status carries a `failure_reason` and the exception
type. The full traceback is in the per-job logs
(`/api/v1/activity/{job_id}/logs`) and in the application log
(`/api/v1/logs`).

Common failures and what to do:

| Reason | What to do |
|---|---|
| `OpenAlex 5xx` | Transient. Retry the job. |
| `OpenAlex 429` | Rate-limited. Wait a few minutes. Check `Settings → External APIs → OpenAlex usage`. |
| `S2 timeout` | Transient. Retry. |
| `network error` | Check connectivity. |
| `UNIQUE constraint failed` | Internal bug. File an issue. |
| `database is locked` | SQLite write contention. The retry model is **two-tier**: **foreground** user-facing commits retry via `core/db_retry.py` (`run_with_lock_retry` — a few attempts, exponential backoff from ~50 ms) so a brief lock never drops a click; **background** jobs deliberately do NOT retry — they're idempotent and self-heal on the next sweep, so a dropped background write is recovered rather than retried in place. If a background job surfaces this repeatedly, lower `ALMA_SCHEDULER_WORKERS` and confirm the DB is on a local disk, not a network share ([details](../development/architecture.md#concurrency-write-contention)). |
| `KeyError: <field>` | Schema mismatch — likely a recent migration that hasn't run. Restart the backend. |

Failures are **loud** — they appear in the Activity panel with
red status and the message. Silent failures are a bug; report them.

## Scheduler

Some jobs run on a schedule, not just on demand:

| Job | Default schedule | Env var |
|---|---|---|
| Alert evaluation | every hour (default) | `ALERT_CHECK_INTERVAL_HOURS` |
| Feed refresh (per-monitor) | per-monitor interval | UI |
| Inbox capture sweep | every 5 min | `INBOX_SWEEP_INTERVAL_MINUTES` |
| Health snapshots, forced rebuild | every 30 min | `ALMA_HEALTH_SNAPSHOT_INTERVAL_MINUTES` |
| Pending hydration drain | every 15 min | `ALMA_HYDRATION_DRAIN_INTERVAL_MINUTES` |
| Local vector fill check (then the one-time re-embedding of vectors an older encoder made) | every 15 min | `ALMA_LOCAL_FILL_CHECK_INTERVAL_MINUTES` |
| Author suggestion refresh check | every 6 h | `ALMA_AUTHOR_SUGGESTION_REFRESH_INTERVAL_HOURS` |
| Idle maintenance healer | every hour | `ALMA_IDLE_MAINTENANCE_INTERVAL_HOURS` |
| Scoring calibration | every 12 h | none |
| Citation graph maintenance | every 24 h | constant (`background_cadence.CADENCES`) |
| Taste caches warm-up (author and feedback signals, author suggestions, PPR walks, any value a read was served stale) | 90 s after start, then every 10 min, and at once when a read found one older than the corpus | none |

Once the calibration is settled, the scoring calibration check also asks for
what reads the ranker through it: the outcome evaluation, and one rescore of the
Feed items in view whose score came from another ranker or calibration version
(`feed.rescore_stale`, a child of the check's row; see
[Feed](../concepts/feed.md#scores-follow-the-ranker)). Both are pure reads when
nothing moved.

The intervals come from one table, `services/background_cadence.py`, with one
default per job. They are applied when a job registers, and again when a setting
that sets one of them changes.

A restart does not restart a job's clock. Every interval job is due one interval
after its last run that finished its check (`completed` or `noop` in
`scheduler.periodic.<job>`; Feed counts its own full refreshes, manual ones
included), not one interval after the start
(`scheduler.anchored_next_run`, used by `register_interval_job` for every
interval job). Three kinds of run do not count, so the job is owed its run again:

- a `failed` or `cancelled` run (a run the restart killed ends `cancelled`);
- a run held by a gate: a `noop` whose result lists `skipped` reasons. In the
  running process it simply runs again at its normal tick, never sooner; at the
  next start it catches up instead of waiting a full interval from the held run;
- a run that started an operation which then ended `failed` or `cancelled` (its
  child row). The calibration tick ends `completed` as soon as it has queued the
  refit; a refit that fails afterwards does not anchor the clock.

A job that is overdue, or never ran, catches up once, in the **catch-up lane**
(`scheduler._CatchUpLane`): the first catch-up starts `CATCH_UP_DELAY_S` (60 s)
after its registration, and each next one starts only when the previous
catch-up's run has ended, in registration order. The first start of a release,
which finds every job without history, therefore runs its catch-ups one at a
time, not ten within five minutes on a small machine. Operations a catch-up
queued (a sweep, a rebuild) run on their own and do not hold the lane. A waiting
job keeps its normal tick as a backstop, so a lane stuck behind a run that never
ends costs one interval, and a short-cadence job whose tick comes first simply
runs then. After its catch-up every job keeps its normal interval. A caller that
passes its own first run keeps it (the taste-cache warm-up's 90 s).

A start queues ONE Health rebuild, at once (`setup_scheduler`). When the Health
floor is due (overdue, or it never ran), that rebuild is the floor's own run:
forced, in its own periodic row, so it anchors the floor's clock for the next
start. Otherwise it is the fingerprint-gated refresh, and the floor keeps its
clock. The floor therefore never queues in the lane and never follows the
start-up rebuild with a second forced one.

The taste-cache warm-up rebuilds what the cache itself recorded: every value a
read was served stale while the corpus grew (author signals, feedback signals,
the PPR walks of every lens refresh, the suggestion rails at any limit, and any
value added later through `cached_taste_value`), plus the values the first lens
refresh and the Authors page need. A value read stale while a warm-up runs is
taken by a second pass of the same run, or by the next run; nothing is dropped.

Every run of a scheduled job is an Activity row while it runs:
`periodic_<job>_<id>`, operation `scheduler.periodic.<job>`, trigger
`scheduler`. It ends `completed` when the job did work, `noop` when it found
nothing to do or was held, and `failed` when the job raised or something it
started failed. A held run says by what: the runner reports each refusal or
deferral (an idle gate, a daily cap, a prerequisite still draining, scheduled
network work that is off) through `scheduler.note_periodic_skip`, and the row's
message names it instead of "nothing to do". Every reason is also listed under
`result.skipped`, including on a run that did other work. A held run has no
status of its own: it is a `noop`, folded and pruned like the others.
The operations the job writes during the run name the run as their parent, so
Activity nests them under it. The Activity panel folds `noop` runs behind
"N idle runs". ALMa keeps the newest 20 `noop` rows per job and prunes older
ones. `GET /api/v1/activity?status=running` lists runs in progress. Each Health
rebuild also writes its own row (`materialize.health.rebuild`; your Refresh keeps
`materialize.health.snapshots`, so it is never handed an automatic rebuild). These rows
record ALMa's own bookkeeping, so they never trigger a Health refresh, never
make Health stale, and never count as work for the idle gate
(`scheduler.BOOKKEEPING_OPERATION_PREFIXES`).

Whether the scheduler is alive is the `scheduler` field of `GET /api/v1/health`
(`running`, `disabled` or `failed`), and the Automation line on Home. Nothing
lists next-run times, and there is no generic way to trigger a scheduled job:
`/scheduler/trigger` is gone and nothing replaces it. To run work now, use the
action that owns it: Refresh on Feed or a lens, a repair on the Health page, the
compute and fetch buttons in Settings, or the route those buttons call.

### Scheduled network work: one admission gate

Every run the clock starts that calls an external service is admitted by one
gate, `scheduler.scheduled_network_refusal`, and does not start when:

1. **the profile does not allow it**: only `prod` runs scheduled network work
   by default (`ALMA_UNATTENDED_NETWORK` overrides). Every profile shares one
   provider key, and on 2026-09-19 a worktree copy seeded from prod spent 74%
   of the shared OpenAlex quota overnight on work prod was doing anyway;
2. **outbound access is off** (Settings → Connections);
3. **the provider is down to the reserve** kept for your own operations
   (OpenAlex; 200 calls by default, set in Settings → Background Operations →
   "Reserve API calls for you").

Runners declare themselves with `@scheduled_network_job`; the hydration drain
and the idle healer mix network and local work, so they ask the gate for their
network branches only and keep doing local work.

Admission only answers "may this run start". For as long as a declared run
lasts, the reserve is also **bound** to it
(`provider_quota.background_reserve`), and the transport's hard stop adds it to
what each call needs — including calls from fanned-out worker threads, which the
shared pool republishes it into. So an unattended run stops while your headroom
is intact instead of spending the pool to zero once it is under way. The
metadata, title-resolution and S2 sweeps additionally yield mid-run through
their cancel tripwire, which stops them at the same number. A refused run opens no
Activity row of its own: its periodic run's row names the refusal
(`log_scheduled_refusal`), and Health's API budget card says when the profile
holds scheduled network work. A guard test fails on any periodic job that is
neither declared nor classified as local, and on a runner that asks a gate
without reporting its refusal (`tests/test_periodic_skip_reasons.py`).

### Orphaned-sweep resume

A backend restart doesn't survive its worker threads, so any job that was
in flight is orphaned. At startup the reaper marks stale `running` rows
`cancelled` ("Orphaned across process restart; auto-cancelled"). The
**self-rescheduling sweeps** — *Resolve missing identity*, *Corpus metadata
rehydration*, and *Fetch missing S2 vectors* — are then **auto-resumed**:
`resume_orphaned_sweeps()` re-launches each operation that was orphaned
mid-run and still has pending work, under `trigger_source="auto:resume"`. So
a user-initiated backlog (e.g. a 2,500-paper identity sweep) drains across
restarts instead of silently halting. It's orphan-only and idempotent —
a **user-cancelled** job (different marker) is never auto-resumed, and a
resume never double-fires while a job for the same operation is already
active.

Disable the scheduler entirely with `SCHEDULER_ENABLED=false` (no
auto-runs; manual triggers still work). Useful in tests.

Cap concurrent background jobs with `ALMA_SCHEDULER_WORKERS` (default
`5`) — see [Concurrency rules](#concurrency-rules) above, or
[Architecture → Concurrency & write contention](../development/architecture.md#concurrency-write-contention)
for the design.

## Inspecting

```bash
# all active + recent jobs
curl http://localhost:8000/api/v1/activity

# one job
curl http://localhost:8000/api/v1/activity/f3b2a4e8-…

# its logs
curl http://localhost:8000/api/v1/activity/f3b2a4e8-…/logs

# stop it gracefully / kill it
curl -X POST http://localhost:8000/api/v1/activity/f3b2a4e8-…/stop
curl -X POST http://localhost:8000/api/v1/activity/f3b2a4e8-…/cancel

# lift the cooldown a manual stop left on a maintenance task
curl -X POST http://localhost:8000/api/v1/health/operations/title_resolution/resume

# scheduler health: the `scheduler` field
curl http://localhost:8000/api/v1/health
```

The same data is in the UI **Activity panel** (Operations + Logs
tabs).

A stop response carries an `automation_paused` block whenever it applied
the cooldown, so a caller can say which task went quiet and until when:

```json
{
  "success": true,
  "status": "cancelling",
  "cancel_requested": true,
  "automation_paused": {
    "task_key": "title_resolution",
    "task_label": "Resolve missing identity",
    "paused_by_user_until": "2026-07-26T13:47:02.114"
  }
}
```
