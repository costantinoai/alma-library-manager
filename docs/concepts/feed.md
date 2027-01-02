---
title: Feed
description: A chronological inbox of new papers, populated deterministically by the monitors you've configured.
---

# Feed

The Feed is your **chronological inbox**. It surfaces papers you
haven't seen yet from sources you've explicitly told ALMa to watch.
Unlike Discovery (which is probabilistic and ranks by relevance),
the Feed is deterministic and orders strictly by time.

![Feed page with the empty-state when no monitors have produced items yet](../screenshots/desktop-feed.png)

## What populates the Feed

A `feed_items` row is created when one of your **monitors** finds a
paper that's new to ALMa. The monitor types:

| Monitor | Source |
|---|---|
| **Author monitor** | A followed author publishes a new work (OpenAlex). |
| **Topic monitor** | A new work whose title, abstract or OpenAlex topic matches the topic, in any enabled source. |
| **Query monitor** | A new work whose title or abstract matches your rule (`AND`, `OR`, `NOT`, "phrases"), in any enabled source. |
| **Journal monitor** | A new work is published in a followed journal — matched by exact OpenAlex **source id** (see below), not a name search. |

A book chapter (OpenAlex type `book-chapter`) never becomes a Feed item: the
Feed refuses a new one and hides any already stored. The rule lives with the
list of ingested work types in `openalex/work_types.py`, shared with
Discovery. A chapter still enters the corpus through an import, a save or a
reference.

A topic or query monitor never brings a **file people uploaded themselves** to
Zenodo or figshare, where no journal and no preprint server looked at it. A rule
matches any text and those sites take any file: in one Feed, 66 of 167 keyword
papers were such uploads. Uploads that a rule had brought before this are hidden,
not deleted. An upload by an author you follow is shown, and so is an article of
a journal that only registers its DOIs through Zenodo.

Journal monitors are noisy by nature (a busy venue publishes constantly),
so they live on their **own Feed surface** — the **Journals** tab — and stay
out of the **Inbox** until you
[turn them on there](#showing-and-hiding-sources). See
[Journal (venue) monitors](#journal-venue-monitors).

A topic or query monitor asks each source for **everything** published since 60
days before its last successful check, in the source's own search syntax, and
skips what the Feed already has. A word also finds its plural (`manifold` finds
"manifolds", `"neural representation"` finds "neural representations"), but no
other form: `universal` does not find "universality". Crossref cannot combine words, so it gives its 200 best
matches of that period. bioRxiv is searched through Europe PMC, which has a
preprint about a week after it is posted.

Monitors run on a schedule (default: every few hours) via the
APScheduler background loop. You can also trigger them manually from
**Settings → Discovery weights → Feed monitor defaults** or from the
per-author "Refresh now" action.

### Monitor health

The Feed status strip surfaces a **"{N} degraded"** count when one or
more monitors are unhealthy. Hovering it opens a tooltip that lists
each degraded monitor by label, with its `health_reason` (or
`last_error`) when available — capped at 8 entries, with a
"+N more — see Settings" line when there are more. The values come from
the monitor's `health` / `health_reason` / `last_error` fields, so the
strip is a quick read on which sources are failing without leaving the
Feed.

A monitor that returns only papers you already have is **quiet**, not
degraded: a candidate that already has a Feed row (in any state) or is
stored as a part of another paper counts as known. A monitor reads
degraded when three consecutive checks created nothing **and** dropped
candidates that were neither stored nor known, such as a work with no
title or one that could not be parsed. `candidate_outcomes` in the
monitor's `last_result` shows the breakdown. One created paper resets the
count, as does a check with no drops.

The refresh-wide Activity note is separate: it warns after three
consecutive refreshes in which sources returned candidates and no monitor
created anything, but it never changes a monitor's health.

## Window and ordering

The Feed is bounded to roughly the **last 60 days** by publication
date. Older items aren't deleted — they remain queryable from
Library (if saved), Discovery (as candidates), and the Corpus
Explorer (everything) — but they fall out of the Feed view to keep
the inbox fresh.

When `publication_date` is missing, ALMa falls back to
`fetched_at` (when the monitor first saw the paper) so items still
order correctly. There is no `YYYY-01-01` fabrication for missing
dates.

## Scores follow the ranker

Each Feed item is scored when it arrives, by the same ranker Discovery uses; its
score breakdown records the ranker version and the calibration version it
was read through. When either changes (a release bumps the ranker, or the
calibration is rebuilt for a new build version), the items still in the
60-day view are rescored once:

* every Feed scoring pass (a refresh, one monitor's refresh) takes the
  unscored new items **and** the new items in view whose score names another
  version (`feed.score_feed_items`);
* the scoring calibration check, once the calibration is settled, queues one
  background operation `feed.rescore_stale` when such items exist. Its
  Activity row is a child of the check, names what moved (`Rescored N Feed
  items: ranker <old> (n) → <current>; calibration <old> (n) → <current>`) and
  how many could not be scored.

A rescored item carries the current versions, so the next pass leaves it
alone. Items you acted on (saved, rated, dismissed) and items out of view
keep the score they had.

## Hiding what you've already dealt with

**Unsaved only** (in the control bar) hides papers already saved to your
Library or sitting on your reading list. It's **off by default**: Feed is a
chronological *record* of what your monitors found, and hiding what you kept
would make that record dishonest. Turn it on when you want the inbox to show
only what still needs a decision. The choice persists.

Reading-list papers count as dealt-with — you've committed to them, so they
aren't awaiting a decision either.

## Showing and hiding sources

Three toggles in the control bar say whose papers the Inbox shows: **Authors**
(people you follow), **Keywords** (your keyword and topic rules) and **Journals**
(journals you follow). Authors and Keywords start on, Journals off, because the
Journals tab has them. The choice is remembered in your browser. It changes only
what you see: monitors go on collecting, and the New badge counts every source.

A rule finds a word, not a subject, so some of its papers are about something
else. **Hide weak matches**, next to Keywords, leaves out keyword papers that ALMa
scores below 40 of 100. It starts off and deletes nothing. The score follows what
you have saved and liked, so it can also hide a subject that is new to you.

A paper that two sources found stays while either one is on. Opening one
monitor's or one author's papers from a link shows them whatever is hidden.

## Landing view and New markers

Feed opens on **Show all**: the complete chronological 60-day record is the
default, while **New** shows the papers the latest refresh brought.

**New** is the latest arrival batch: the papers that first reached the Feed in
the most recent refresh that brought any. There is no timer. They stay New
until a later refresh brings new papers; those become New and the older ones
lose the marker. A refresh that brings no new papers leaves New as it is.

The check is **per-paper**, not per-row. A paper credited to multiple monitors
may have several `feed_items` rows; it counts from its first arrival, so a
later monitor match does not make the paper New again. Seeing a card does not
change New either. Save, Like, Love, Dislike, or adding the paper to the reading list does
not change New. Only **Dismiss** hides the paper.

The New filter, card and journal-group pills, status endpoint, sidebar badge and
Home's carryover all use that same predicate (`feed.new_feed_paper_sql`), so
their paper counts cannot drift. The New badge on a card stays until the list
is loaded again.

## Seen and left: a skip

A paper whose card you saw and left without any action counts as **skipped**,
a weak negative verdict (the lowest rung of the verdict ladder; any action you
take on the paper later replaces it). It is decided at the start of your next
Feed visit (`POST /feed/seen`), so you can still act on it during the same look.
Any action counts: Save, Like, Love, Dislike, Dismiss, a rating, a reading-list
change, or opening the paper.

## Journal (venue) monitors

Following a journal is a first-class monitor, but its matching and its
surface differ from the others. This section is the contract.

### What "follow a journal" does

Following a journal (from a paper card's venue name, the Journals tab, or
Settings) creates one enabled `feed_monitors` row with
`monitor_type = 'venue'`. It is keyed by the journal's **OpenAlex source id**
(`monitor_key` = the lowercased `S…` id — unique and rename-proof), and its
`config_json` carries `{ "query": "<display name>", "source_id": "S…",
"filter_keywords": [...] }`. Following does **not** fetch anything on its own —
it only registers the source. Papers arrive on the **next Feed refresh**
(manual **Refresh Inbox**, or the scheduled auto-refresh when enabled).

Resolution to a source id is deliberate: the follow UI searches OpenAlex
`/sources` and you pick the exact journal, so `"Cortex"` follows the journal
*Cortex* — never every paper whose text mentions the word.

### Where the items come from

On refresh, a venue monitor bypasses the free-text cross-source fan-out and
fetches directly from OpenAlex:

```
GET /works?filter=primary_location.source.id:{source_id}&sort=publication_date:desc
```

That is an **exact membership** query — every returned work was actually
published in that source. Results are upserted into `papers` and each match
gets a `feed_items` row with `monitor_type = 'venue'`. No other source
(Crossref, S2, arXiv, bioRxiv) participates for a venue monitor.

An optional **keyword filter** (`filter_keywords`) narrows a high-volume
journal: a candidate is admitted only if **any** keyword matches its title or
abstract (case-insensitive). An empty list admits the whole venue.

### Timeframe — what gets downloaded vs. what you see

Two different bounds apply, and they are not the same:

* **Download bound.** Each refresh reads **every** work published since **60
  days before the monitor's last successful check** and skips the works the
  Feed already has. The overlap is there because a paper can reach OpenAlex
  weeks after its publication date (of 400 new works, 17% took more than 30
  days). A monitor that failed for a while asks from where it stopped. There is
  no "newest N" cut; a safety cap of 5,000 works is logged and shown in
  Activity when it is reached.
* **Display bound.** The Feed view — Inbox *and* Journals — is bounded to the
  **last 60 days** by publication date (falling back to `fetched_at` when the
  date is unknown). The **New** view applies the latest-refresh-or-24-hours
  union within that display window.

So a journal shows its **recent (≤60-day)** papers. Older fetched works
remain in the corpus (Library / Discovery / Corpus Explorer) but age out of
the Feed like everything else.

### Independence — the Journals tab shares state with the rest of ALMa

The Journals tab and the Inbox are **two filtered views of the same
`feed_items` table** (the `sources` parameter of `GET /feed`), not separate
inboxes. A paper is one canonical `papers` row, so its **rating, membership
status, and reading status are shared everywhere** — the Feed, Library, and
Discovery all read the same paper.

Concretely:

* A paper matched by **both** a followed author and a followed journal appears
  in **both** the Inbox and the Journals tab (one `feed_items` row per
  monitor). They *coexist* as views.
* Any action settles **every** `feed_items` row for that paper together
  (`apply_feed_action` writes `WHERE paper_id = ?`). **Save** adds the shared
  paper to Library; **Like / Love** rate it where it stands; **Dismiss** hides
  the paper from **both** surfaces at once; **Dislike** down-weights it but keeps it visible. There is
  no per-surface rating or per-surface dismiss.

In short: journal items are not an independent stream with their own state —
they are a *lens* onto the same papers, sharing one rating/status per paper.

### Managing followed journals

Followed journals appear as collapsible groups on the **Journals** tab (each
with a "N new" badge and total count), and a "Merge journals" toggle flattens
them into one stream. A journal you just followed shows immediately as a quiet
"no papers yet · Refresh to fetch" row until its first refresh brings papers.
Order is user-controlled (drag-to-reorder, persisted per monitor). A legacy
name-only venue row (pre-source-id) is disabled and marked
`needs_resolution` until you re-link it to a source.

## Actions on a Feed item

Each card shows the paper's metadata alongside a one-line **TL;DR**
(`tldr`) and an **influential-citation count**
(`influential_citation_count`) when those are available — both are now
carried on the wire by the feed list query, so the card reflects the
same enriched content as the rest of the app.

Each card carries the standard rating vocabulary:

| Action | What it does |
|---|---|
| **Save** | Transitions the paper to `library`, default rating 3. |
| **Like** | Rates the paper 4. It stays out of the Library; only Save adds it. |
| **Love** | Rates the paper 5, same rule as Like. |
| **Dislike** | Down-weights the paper — records a negative signal and stamps rating 1. The paper **stays visible** in the Feed; chronological truth is preserved. |
| **Dismiss** | **Hides the paper from the Feed for good** — settles every `feed_items` row for the paper to `status = 'dismissed'`, which the list query excludes permanently. It changes no rating or preference signal and offers an **undo** right after. |
| **Queue** (reading status select) | Adds the paper to the Reading list. Independent of saving. |

The Dislike-vs-Dismiss split is the core nuance (D6). **Dislike** is the
soft verb: it lowers the paper's standing without removing it, so the
inbox keeps its complete chronological record. **Dismiss** is the one
"forever" verb in the Feed: it hides the paper from the inbox for good —
but because that's a heavy action, it always carries a transient **Undo**
that restores the rows to `new`. Only Dislike teaches Discovery; Dismiss is
visibility, not preference.

Dismiss applies per card and in bulk: the per-card control and the
selection bar's **Dismiss** button both settle the chosen items to
`dismissed`.

## Refresh contract

Feed refresh is the heaviest scheduled job in ALMa. It runs each
monitor in parallel, deduplicates results (a single new paper across
two monitors creates one row), and writes a single `feed_items`
batch.

While a refresh is running:

* Other reads (`/api/v1/library/saved`, `/api/v1/feed`,
  `/api/v1/authors`) stay responsive — they don't block on the
  refresh.
* The **Activity panel** shows a job envelope with per-source
  timing.
* If a source fails (e.g. OpenAlex returns 5xx), the failure is
  recorded against that source only; other sources still complete.

A refresh runs in the background job pool — the triggering `POST`
returns immediately — and while it's running, an in-page
**RefreshRunningBanner** shows on the Feed so you know a lens/feed
refresh is in flight without watching the Activity panel.

Near the top of the Feed, a collapsed **ConceptCallout** explains the
action contract in one place: Add saves the paper, Like and Love rate it
(4★, 5★) without saving, Dislike down-weights it but keeps it visible, and Dismiss
hides it for good (with undo). This keeps the Dislike-vs-Dismiss split
discoverable without per-button tooltips.

## Read endpoints

Both endpoints below are pure reads. They do not write to mirror
tables or sync state.

```
GET /api/v1/feed?limit=&since_days=&sources=authors&sources=keywords
GET /api/v1/feed/monitors
```

See the [REST API reference](../reference/api.md) for the full
parameter set.

## What the Feed is not

* It is **not** a recommendation surface. The Feed shows you what
  your monitors found. If you want "papers like the ones I've saved",
  use [Discovery](discovery.md).
* It is **not** a search interface. To search, use the global search
  box (top of the app) — a result jumps straight to its item, opened on
  its owner page (paper or collection/topic in Library, author in
  Authors) — or query the Library / Corpus Explorer.
* It is **not** infinite. The bound is a **60-day time window** by
  publication date — not a 60-item cap. The inbox keeps it scannable;
  to see items older than 60 days, use Library (saved) or Discovery
  (candidates).

The inbox isn't hard-capped at one page either. It loads the first
**60 items** and offers a **"Load more · N of TOTAL"** button that
grows the list a page (60) at a time, all within the 60-day window —
`TOTAL` is the full count the backend reports for that window. The
button is hidden when an author filter is active, since that view
already shows the complete filtered set.
