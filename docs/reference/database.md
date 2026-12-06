---
title: Database schema
description: SQLite schema reference — every table in scholar.db, the columns that matter, and what writes to each one.
---

# Database schema

ALMa stores everything in **one SQLite file**: `data/scholar.db`.
WAL mode is enabled by default. The schema is created and migrated
on startup; you do not run migrations manually.

!!! note "Concurrency"
    SQLite has a single writer, so ALMa keeps `scholar.db` on a **local
    disk** (the Docker image uses a named volume — a network share like
    NFS/SMB breaks WAL and causes `database is locked`). Background jobs
    are throttled so they can't starve your clicks; tune that with
    [`ALMA_SCHEDULER_WORKERS`](configuration.md#scheduler). The internals
    — connection pragmas, the job-pool cap, and the write-retry — are in
    [Architecture → Database layer](../development/architecture.md#concurrency-write-contention).

## Inspecting the live schema

```bash
sqlite3 data/scholar.db .tables
sqlite3 data/scholar.db "SELECT sql FROM sqlite_master WHERE type='table';"
sqlite3 data/scholar.db "PRAGMA table_info(papers)"
```

For an exhaustive dump:

```bash
sqlite3 data/scholar.db .schema > docs/_internal/schema.sql
```

## Tables, by domain

### Papers and lifecycle

| Table | Purpose |
|---|---|
| `papers` | The central table. One row per work. Carries `status` (membership), `reading_status`, `rating`, `notes`, `added_from`, `added_at`, source IDs (`openalex_id`, `doi`, `semantic_scholar_id`), abstract, year, journal, citation count, and `canonical_paper_id` (for preprint↔journal twins). |
| `publication_authors` | Many-to-many between papers and authors. |
| `publication_topics` | Many-to-many between papers and topics, with score. |
| `publication_institutions` | Author-institution links per paper. |
| `publication_references` | Citation graph: who cites whom. PK is `(paper_id, referenced_work_id)` for paper-side lookups; `idx_publication_references_ref` on `referenced_work_id` accelerates the graph lane's corpus-overlap query (which would otherwise be O(N²) on dense reference graphs). **Write points:** any import that resolves an OpenAlex work ingests its edges **synchronously at write time** — the online / Find & Add save (`_upsert_single_paper` → `upsert_work_sidecars` → `_upsert_referenced_works`; the projection `_WORKS_SELECT_FIELDS` always selects `referenced_works`). File imports (BibTeX / Zotero) carry no source references, so their edges are filled later by the async enrichment sweep (`backfill_missing_publication_references`) — there is nothing to ingest at file-import time. Edge sets are replaced (delete-then-insert), never appended. |
| `paper_enrichment_status` | Per-paper, per-source, per-purpose ledger for the corpus metadata rehydration job. One row per `(paper_id, source, purpose)` with `source ∈ {openalex, semantic_scholar, crossref, abstract_recovery, title_resolution}` and `purpose='metadata'`. Records `status` (`pending` / `enriched` / `unchanged` / `terminal_no_match` / `retryable_error`), `lookup_key`, `fields_key`, `attempts`, and `next_retry_at` so reruns skip what's already covered. `unchanged` rows carry a 30-day TTL — OpenAlex backfills abstracts late (e.g. ARVO / Journal of Vision proceedings), so a no-op outcome must expire instead of becoming a permanent dead end. New paper inserts (Library save / Feed candidate / Discovery rec) write `pending` rows here via `enqueue_pending_hydration` and auto-schedule an Activity-enveloped sweep over all currently eligible papers; explicit `limit` is only for bounded maintenance probes. |
| `paper_group_rejections` | Pairs a person split. Repairs and the same-work rules leave them apart until the split is lifted. |
| `paper_relations` | Relations a registry states between works (`paper_id`, `relation`, `related_doi`, `source`). Storing one merges nothing. |
| `paper_pdfs` | The one kept PDF per paper (PK `paper_id`, cascades on delete). `rel_path` (UNIQUE) is the file under `<data dir>/pdfs/` — `<Year>/<Surname> <Year> - <Title>.pdf`, named once and never overwritten. Carries `sha256` (indexed; the serve `ETag` and the import's "same file" key) and `source_sha256` (the bytes as they arrived — different only when a fetched file was rewritten without its active content; rejections and "same file" lookups match either), `bytes`, `pages`, `origin` (`fetched` / `uploaded` / `imported`), `source_id` + `source_plugin` + `source_url` (secrets stripped), `original_filename`, `version`, `license`, and `verification` (`doi` / `title` / `unverified` / `mismatch` — `mismatch` only for a file the user attached by hand). The file is placed before its row commits; a replaced file is unlinked after the commit, and DB housekeeping prunes files no row points to. |
| `paper_pdf_attempts` | Last outcome per `(paper_id, source_id)` of a PDF fetch — `found` / `no_candidate` / `not_pdf` / `blocked` / `http_error` / `too_large` / `mismatch` / `rejected` / `skipped` / `error` (`application/pdf_schema.Outcome`), with `http_status`, `detail`, `candidate_url` and `job_id`. Feeds the "what each source answered" list in the paper's details and the reader page. |
| `paper_pdf_rejections` | Files the user marked *Wrong PDF* for a paper, by `(paper_id, sha256)`. A fetch never keeps a rejected file for that paper again. |

### Curation

| Table | Purpose |
|---|---|
| `collections` | User-defined collections. |
| `collection_items` | Many-to-many `collection ↔ paper`. |
| `tags` | User-defined tags (max 5 per paper enforced in code). |
| `publication_tags` | Many-to-many `tag ↔ paper`. |
| `tag_suggestions` | Suggested tags awaiting accept or dismiss. Auto tagger add-on: created on first enable, dropped by its Remove. |
| `topics` | Source-backed scholarly topics. |
| `topic_aliases` | User-defined aliases that collapse to a canonical topic. |

### Authors

| Table | Purpose |
|---|---|
| `authors` | Researcher profiles with OpenAlex / S2 / ORCID / Scholar IDs and `id_resolution_status`. |
| `followed_authors` | Authors the user is actively monitoring. `is_owner` (`INTEGER NOT NULL DEFAULT 0`) flags the single row that is the user's own author profile, marked during onboarding. The partial unique index `idx_followed_authors_one_owner ON followed_authors(is_owner) WHERE is_owner = 1` enforces at most one owner row at the DB level (used by `/onboarding` for has-owner detection). |
| `author_centroids` | Per-author SPECTER2 centroid (mean of their papers' vectors). Materialised for the `semantic_similar` author suggestion source. |
| `author_alt_identifiers` | Alias ledger for merged split profiles. Records alternate OpenAlex IDs and source author rows that now resolve to the canonical `authors.id`, so suggestion filters do not resurface merged duplicates and the dossier can show provenance. |
| `author_merge_conflicts` | Unresolved hard-identifier disagreements found during author merge (`orcid`, `scholar_id`, `semantic_scholar_id`). Needs-attention reads these rows and the resolve endpoint records whether the primary value, alt value, or dismissal won. |
| `author_enrichment_status` | Per-author, per-source, per-purpose ledger for the author metadata hydration job. One row per `(author_id, source, purpose)` with `source ∈ {openalex, orcid, semantic_scholar, crossref}` and `purpose ∈ {profile, affiliation, aliases}`. Records lookup key, fields key, attempts, status, and retry TTL so author profile/affiliation refreshes are idempotent and observable. |
| `author_affiliation_evidence` | Source-backed affiliation evidence sidecar populated by author hydration. Stores OpenAlex last-known institutions, ORCID employments/educations, and Crossref recent-authorship affiliation strings; the write path recomputes `authors.affiliation` from weighted evidence and needs-attention can surface cross-source disagreements. |
| `author_suggestion_cache` | Per-source cache of OpenAlex / S2 author suggestions. |
| `author_merges` | Ledger of author merges: what moved, a snapshot, and `undone_at`, so a merge can be undone from the author panel. |
| `author_merge_rejections` | Pairs marked "not the same person". No merge path crosses one until it is undone. |
| `missing_author_feedback` | "I rejected this suggestion" history. Carries `suggestion_bucket` (the rail bucket label that surfaced the rejected author) so per-bucket outcome calibration can attribute the negative event correctly. |
| `author_suggestion_follow_log` | Positive-side counterpart of `missing_author_feedback`: one row per rail-originated follow with the `suggestion_bucket` attribution. Fed by `POST /authors/suggestions/track-follow`. Read by `compute_author_bucket_calibration` to compute per-bucket quality multipliers. |

### Discovery

| Table | Purpose |
|---|---|
| `discovery_settings` | Key/value store mirroring the Discovery section of `settings.json` (used by some hot paths). Also holds `user.name` (the user's display name captured during onboarding) and walkthrough state: one `walkthrough.<id>` row per walkthrough, a JSON record `{version, outcome, at, source}` owned by `application/walkthroughs.py`. The startup migrator `migrate_walkthrough_state` replaces the earlier `onboarding.completed` and `onboarding.completed_at` keys and deletes them. |
| `discovery_lenses` | Saved lens definitions. |
| `discovery_branches` | Stored branches of a lens: seeds, label, `active` or `retired`, and successors, so a branch keeps its id across refreshes. |
| `lens_signals` | Legacy per-lens feedback rows. Nothing writes or reads them; rows stay until a migrator drops the table. |
| `recommendations` | Materialised recommendations from the last lens refresh. `user_action` is used for suggestion-resolution actions such as `save`, `read`, and `dismiss`; Discovery like / love / dislike are rating signals and do not resolve the row. |
| `suggestion_sets` | Each refresh produces a suggestion set; rows track which set produced which recommendation. |
| `feedback_events` | The append-only preference-signal store. Save / Like / Love / Dislike / Remove and Signal-Lab events land here with `context_json` (lens id, source bucket, surface, etc.). Dismiss is visibility only and writes no event. Paper actions are commonly stored as `event_type='paper_action'`, `entity_type='publication'`, `entity_id=<paper_id>`, with JSON `value` containing `action`, `rating`, and `signal_value`. Ranking code treats historical dismiss events as neutral. |
| `preference_profiles` | Materialised preference centroids derived from `feedback_events`. |
| `scoring_cache` | Cached per-paper score breakdowns per lens. |
| `similarity_cache` | Cached cosine-similarity lookups. |

### Feed

| Table | Purpose |
|---|---|
| `feed_items` | One row per (monitor, paper) pair the monitor surfaced. `status='new'` means untriaged; the UI's New marker is narrower and is derived from `status='new'` plus `fetched_at` inside the latest completed Feed refresh window. |
| `feed_monitors` | Active author / topic / query monitors. |

### Inbox capture

| Table | Purpose |
|---|---|
| `inbox_messages` | Delivery ledger for the channel-agnostic [Inbox](../concepts/inbox.md). One row per **message** received from a capture channel (Slack today, any transport honouring `application/inbox_schema.py`) — **never a paper**: a resolved capture is an ordinary `papers` row at `status='inbox'`. Three jobs: **idempotency** (`UNIQUE(channel, external_id)` — channel delivery is at-least-once, so a re-poll or a mid-batch crash must not capture the same paper twice), a durable **home for failures** (a message that resolved to no paper has no `papers` row to hang off, and "no silent failures" forbids dropping it), and the **poll cursor** (`MAX(external_id)` per channel, derived from durable state rather than a settings blob that can drift). `outcome ∈ {resolved, duplicate, unresolved, error}`; only `error` is retryable — an unresolvable link never becomes resolvable. `channel`/`external_id` are opaque TEXT (Slack's message `ts`, email's `Message-ID`). |

### Embeddings

| Table | Purpose |
|---|---|
| `publication_embeddings` | SPECTER2 vectors per paper. `source` ∈ `{'s2', 'local'}` for provenance; `encoder` names the encoder of a local vector (`specter2-onnx-fp32`), empty for Semantic Scholar's rows. |
| `publication_embedding_fetch_status` | Per-paper S2 fetch state (`unmatched`, `missing_vector`, `lookup_error`, etc.). |
| `publication_clusters` | **The one durable semantic layout** (`scope='corpus'`): each paper's 2-D coordinate, HDBSCAN cluster id (`-1` = Unclustered), and c-TF-IDF label. The Map wrote these rows and left this line under D24 (see `docs/concepts/maps.md`): nothing here writes them any more, and the Insights cluster filter and cluster topics still read them. `placement` records how the coordinate was obtained — `layout` (the UMAP fit) or `interpolated` (approximated between rebuilds from the paper's nearest already-placed neighbours), `NULL` on rows written before migration 35 tracked it. |
| `graph_cache` | Legacy graph cache. Nothing reads or writes it; rows stay until a migrator drops the table. |
| `graph_cluster_labels` | Legacy cluster labels. Nothing reads them; rows stay until a migrator drops the table. |
| `paper_network_cache` | Cached citation / co-author graphs per paper. |
| `materialized_views` | Fingerprint-keyed cache for expensive read aggregates: `insights:overview`, `insights:diag:*`, `health:*`, `discovery:branches:*`. Each row stores the JSON payload, the input fingerprint at compute time, and the in-flight rebuild job id. Stale-while-revalidate: a fingerprint mismatch on GET enqueues a background rebuild and serves the prior payload. See `src/alma/application/materialized_views.py`. |

### Alerts

These tables belong to the Alerts add-on. They are created on first enable, stay
when it is switched off, and go on Remove.

| Table | Purpose |
|---|---|
| `alerts` | Top-level alert definitions. |
| `alert_rules` | Individual rules (author / collection / keyword / topic / similarity / discovery_lens / feed_monitor / branch / library_workflow). |
| `alert_rule_assignments` | Many-to-many `alert ↔ rule`. |
| `alert_history` | Every dispatch, one row per channel; pruned past 180 days by the hourly sweep. |
| `alerted_publications` | Delivery dedup keyed `(alert_id, paper_id, channel)` — a paper delivered on one channel stays eligible for the others (migration 28). |

### Operations

| Table | Purpose |
|---|---|
| `operation_status` | Activity-envelope state for every background job. |
| `operation_logs` | Per-job log lines (used by the Activity panel's logs sub-tab). |

## Key invariants

These are pinned by code:

* **`papers.id`** is a UUID hex string. Generated by ALMa, not by
  upstream sources. Stable across upserts.
* **`papers.status`** is one of `tracked`, `inbox`, `library`, `dismissed`,
  `removed`. Library reads filter `status='library'`. Discovery
  reads exclude `library`, `dismissed`, and `removed` membership, and
  also exclude rows with a non-empty `reading_status`.
  `inbox` is the capture buffer (see [Inbox](../concepts/inbox.md)): a full
  corpus citizen — enriched, embedded, mapped, deduplicated — but **excluded
  from every preference query**, all of which key on `status='library'`
  (`paper_signal.py`, `discovery/engine.py`, `discovery/scoring.py`). That is
  what lets an untriaged capture sit there without moving your recommendations.
* **Discovery ratings and resolution are separate**. Save promotes the
  paper to Library, Reading-list sets `papers.reading_status='reading'`,
  and Dismiss resolves the recommendation row with a lens-local visibility
  cooldown and no preference signal. Like / Love / Dislike only update rating and feedback
  signal; they do not set `recommendations.user_action` and do not hide
  the current suggestion.
* **`papers.canonical_paper_id`** is non-null on preprint rows that
  collapsed into a journal twin. Library / Discovery reads filter
  `canonical_paper_id IS NULL` to show one card per work.
* **`feedback_events`** is append-only. Negative signals are not
  deletes, they're new rows.
* **`publication_embeddings.source`** distinguishes S2-fetched from
  locally-computed vectors. Same vector dimension (768) and same
  model (`allenai/specter2_base`) regardless of source.
* **`publication_embeddings.encoder`** (migration 68) records which encoder
  made a local vector; today every new one is `specter2-onnx-fp32`. A local
  vector with no mark or another one was made by an older encoder (torch, or
  the 8-bit model of the retired lite image) and is computed again once by
  `embeddings.local_specter2_reencode`.
* **Author merge keeps one canonical row.** Merging reassigns
  `publication_authors` rows from the alt OpenAlex ID to the primary
  OpenAlex ID, records the alt in `author_alt_identifiers`, soft-removes
  the alt author row, and invalidates the primary author centroid. When
  the UI sends `field_choices`, those explicit primary/alt metadata
  decisions are applied before automatic fill/max/JSON-union logic.

## What you can edit by hand

Pretty much anything via the UI. Direct SQL edits are technically
fine since ALMa is single-user, but be aware:

* The UI uses optimistic updates in some places — your hand-edit
  may not appear until the user reloads.
* The recommender consumes `feedback_events` as append-only; deleting
  rows there will not "un-train" anything cleanly.
* `recommendations` is regenerated on every lens refresh — editing
  it by hand has no lasting effect.

## Backups

The whole file is the backup. See [Backups](../operations/backups.md)
for the safe backup paths (online via the Settings UI, offline by
file copy).
