---
title: Paper lifecycle
description: Every paper has two independent state axes — membership (curation) and reading (workflow). They never overload.
---

# Paper lifecycle

Every paper in ALMa has **two independent state dimensions**. They are
stored as two columns on the `papers` table and they never overload
each other.

## Membership axis

The `papers.status` column holds one of five mutually-exclusive
values:

| Value | Meaning | UI surfaces |
|---|---|---|
| `tracked` | ALMa knows about this paper but you haven't curated it. Default state for anything pulled from a monitor or a backfill. | Feed, Discovery candidates, Corpus Explorer |
| `inbox` | You **sent this to yourself** from another channel and haven't triaged it. A buffer between `tracked` and `library` — see [Inbox](inbox.md). | Home Inbox section |
| `library` | You have explicitly **saved** this paper. It is part of your curated collection. | Library tabs |
| `dismissed` | The **global hide**: don't surface this anywhere. Visibility only — it carries no opinion (see below). | Hidden everywhere by default; visible in Corpus Explorer |
| `removed` | You used to have this in your Library and chose to remove it. The row is preserved for provenance and as a negative signal. | Hidden by default; visible in Corpus Explorer |

Removal is a **soft transition**, not a hard delete (
[why](../vision.md#design-principles)). The row stays so that
Discovery knows you've explicitly rejected it and so that Insights
counts stay coherent.

### Colour is valence, membership is not (D6, amended 2026-07-26)

Four verbs move a paper, and they answer **different questions**. The word
"dismiss" used to answer all of them at once — it set `status='dismissed'`,
stamped `rating=1` and wrote a negative feedback event — so "I've dealt with
this" was indistinguishable from "this is bad".

| Verb | Axis | Scope | Writes |
|---|---|---|---|
| `save` / `like` / `love` / `dislike` | **valence** | global — one opinion per paper | `rating` + a `feedback_events` row |
| `dismiss` | **resolution** | **the surface that raised it** | that surface's row only. No rating, no event, no lens signal. |
| `defer` | **membership** | the Inbox | `inbox` → `tracked`. Nothing else. |
| `remove` | **membership** | global | `status='removed'` — still a negative (D3) |

Consequences worth knowing:

* **Dismissing in one Discovery lens does not mute the paper in any other.**
  The cooldown is scoped `WHERE lens_id = ?`; previously one dismiss suppressed
  the paper everywhere.
* **`status='dismissed'` carries no valence.** It is the global *hide* — a
  visibility choice. It is not in `signal_valence.NEGATIVE_STATUSES`, so tidying
  your surfaces cannot count against a paper.
* **Negative opinion is `dislike`.** "Bad and gone" is dislike **plus** dismiss:
  two verbs, composed deliberately.
* **A Save replaces a Dislike.** Dislike then Save ends the negative verdict in
  ranking, the preference profile and the learning labels, and clears the
  Dislike button on Feed and Discovery. The event stays in the history. Undoing
  that Save brings the Dislike back. A Save leaves a Like or Love alone.
* **`defer` is not a verdict**, it is the absence of one — which is why the
  Inbox X button cannot reuse `dismiss`.
* **"Added" is when you saved it.** Saving stamps `added_at`, replacing any
  ingest date on the row. A paper already saved keeps its date through a
  re-save, a Like or a repeat import; removing it and saving it again is a new
  save. Rows saved before this rule keep the date they have.

## Reading axis

The `papers.reading_status` column holds one of four values
(`NULL` = none):

| Value | Meaning |
|---|---|
| *(none)* | Default. Reading workflow has nothing to say about this paper. |
| `reading` | You're actively reading it. |
| `done` | You've finished reading it. |
| `excluded` | You evaluated and decided not to read it. Distinct from `dismissed` (membership), which means "don't suggest". |

The reading axis is **independent of membership**. A paper in your
Reading list does not have to be in your Library — you can queue
something for reading while still deciding whether to keep it.

Every surface that changes it — Library's reading select, the Reading
list, Feed and Discovery's Queue button, undo, and a capture "to the
reading list" — goes through one writer,
`paper_actions.set_reading_status`. It validates the value (the retired
`queued` is accepted as `reading`), writes it on the paper-group root,
and bumps `updated_at`.

## Why two axes

The most common UI failure in literature tools is conflating "I keep
this paper" with "I have read this paper" with "I rate this paper
highly". The three are independent:

* You can have an unread paper in your Library that you haven't
  rated yet.
* You can finish reading a paper without saving it.
* You can rate a paper without reading it (you've decided it looks
  promising).

Splitting the axes means each control in the UI has exactly one job.
The Reading status select sets `reading_status`. The Save button
sets `status='library'`. The star rating sets `rating`. None of them
touch the others.

## Rating

The third small piece of state is `papers.rating` — an integer 0–5
that ALMa derives from the rating verb you used when saving:

| Verb | Resulting rating |
|---|---|
| **Save** (or **Add**) | 3 |
| **Like** | 4 |
| **Love** | 5 |
| **Dislike** | 1 |

* Ratings 1–2 are **negative signals** for the recommender.
* Rating 3 is neutral / minimally positive.
* Rating 4 is a **+1** positive signal.
* Rating 5 is a **+2** positive signal.

The rating is **monotonic** when re-saving: re-saving a Loved (5)
paper with a plain Save will not downgrade it to 3. An opinion is not
monotonic: Like, Love, Dislike and a manual rating change set the stars they name.

Only Save changes membership. Like and Love rate the paper where it stands, on
every surface, and a rated paper teaches Discovery whether or not you saved it.

## How states transition

```mermaid
stateDiagram-v2
    direction LR
    [*] --> tracked: monitor / backfill
    [*] --> inbox: capture (Slack / any channel)
    tracked --> inbox: capture
    inbox --> library: Save
    inbox --> tracked: Defer (the X button)
    tracked --> library: Save
    tracked --> dismissed: Hide
    library --> removed: Remove from Library
    removed --> library: Re-save
    removed --> inbox: capture (reconsidering)
    dismissed --> library: Save (overrides)
    dismissed --> inbox: capture (reconsidering)
    library --> library: rating change
```

A capture never demotes a `library` paper — re-sending something you already
saved is reported as a duplicate and the row is left untouched.

Reading transitions are completely orthogonal to the diagram above.

## What this means for the UI

* **Feed** shows `tracked` papers from your monitors. Saving a Feed
  paper transitions it to `library`. Disliking it writes a negative
  signal but **keeps it visible** (Feed is chronological — it does
  not hide things).
* **Discovery** shows `tracked` candidates the recommender thinks you
  haven't seen. Dismissing hides that recommendation in its lens without
  changing preference. Saving transitions to `library`.
* **Home** shows the [Inbox](inbox.md) — papers you sent yourself from
  another channel. Triage moves them to `library`, or the X button
  (`defer`) drops them back to `tracked` writing no signal at all.
* **Library** shows `library` papers. Removing transitions to
  `removed`.
* **Reading list** shows papers with `reading_status='reading'` —
  regardless of membership.
* **Corpus Explorer** (Settings → Data & system) shows everything
  including `dismissed` and `removed`, with the full state visible.

## Where to read more

* [Library](library.md) — the curated surface
* [Feed](feed.md) — the chronological inbox
* [Discovery](discovery.md) — the recommender
* [Vision & philosophy](../vision.md) — why the model is shaped this way

### Repairing versions and components

Health and Settings share **Reconcile paper groups**. A published paper receives
its preprint's saved state, reading state, ratings and notes; the preprint remains
as a version pointer. Components donate no user state. Child records cannot
independently affect Library counts, calibration or recommendation evaluation.

Two rows are one work on evidence, strongest first: the same DOI, the same
OpenAlex id, versions of one DOI (`_v2`, `.v2`, eLife `.2`), a relation bioRxiv or
Crossref registered, a Semantic Scholar id confirmed by title and authors, a
journal paper's preprints, then the same title and authors. Several preprints of
one paper merge; a preprint that fits two published works stays separate and is
listed in Activity. A repository copy or meeting abstract joins its paper. The
newest version shows when nothing is published. Merges at ingest appear in
Activity.

The root is the journal row, then a preprint server, then a deposit, and its year
stands. A twin fills what the root lacks: a real title over a placeholder, the
fuller of two titles, an abstract or authors. Membership takes the strongest of
Library, Inbox, then removed, and two Library rows keep the earlier date and the
higher rating. Two published rows five or more years apart stay separate for review:
one Semantic Scholar id there is an edition, not a twin.

**A split holds.** "Not a duplicate" and "Not a child" record a verdict that every
repair honours, shown under "Kept separate" with Allow merge to take it back. The
user's own state stays on the paper it moved to. "Same paper as" joins two rows
nothing links.

**Preview before you repair.** Health and Settings both offer a preview: it
reads exactly what a pass would act on — relationships to repair, components to
classify, merges ready, what the run limit would defer, and what is left for a
person to judge — and writes nothing. Unattended auto-repair is unaffected.

**The schema holds the rule too.** `papers.canonical_paper_id` and
`parent_paper_id` cannot name their own row or a paper that is not in the
corpus; SQLite refuses the write. A database that already contains such a row
stays editable until Reconcile clears it, and Health counts it meanwhile.

**Registered datasets know their parent.** A DOI Crossref does not have is
looked up in DataCite, whose `IsSupplementTo` relation names the article a
deposited dataset, software release or supplement belongs to. It then becomes a
component of that paper like any other. The repair reports actual merges, failures and remaining
title matches. Its limit applies to new title matches; existing relationship
repair scans the corpus. Each group commits independently, so Library actions
remain available and a failed group does not undo successful repairs.

**Existing rows wait for a hand-run repair.** Only a row that did not exist before
merges at ingest. A re-delivered row merges nothing, and Reconcile stays off for
automatic runs in this release. The merges an existing corpus is owed run from
`python -m alma.services.merge_repairs`, after a backup, after reading `--list`, and with ALMa stopped:
`--apply` writes the database from its own process, outside ALMa's writer gate.
