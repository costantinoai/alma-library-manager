---
title: Light mode
description: One switch for a quiet CPU on a small machine: no AI and no heavy computation, the core intact.
---

# Light mode

ALMa runs in one of two compute profiles. **Full** is the default on the
normal images. **Light** is for a small machine such as a Raspberry Pi, or for
anyone who wants the CPU quiet: no AI runs, nothing heavy runs, and background
jobs run less often. The `-lite` image is light mode with the AI and clustering
libraries left out of the install.

## How to turn it on

- **Settings → Light mode** on the normal images.
- `ALMA_COMPUTE_PROFILE=light` (or `full`) in the server's environment. It
  wins over the Settings switch, which then says the server decides.
- The `-lite` image is always light: it ships no AI or clustering libraries.

Switching is safe in both directions. Every change of profile appears in
Activity with the background intervals it applied, and Health's stored
assessments are rebuilt at the next refresh, so they never describe the other
profile.

## What each one has

| | Normal image, full | Normal image, light mode | `-lite` image |
|---|---|---|---|
| Feed monitors, refreshes and ranking | yes | yes | yes |
| Library, imports (BibTeX, Zotero), collections, tags, reading list | yes | yes | yes |
| Find & add: results as sources answer, then personal-fit chips | yes | yes | yes |
| Authors: follow, suggestions, deduplication | yes | yes | yes |
| Alerts, Inbox capture from your phone | yes | yes | yes |
| Health, its repairs and the idle healer | yes | yes, without the local-embedding checks | same as light mode |
| Backups and exports | yes | yes | yes |
| Semantic Scholar's pre-computed vectors: fetched, and used in ranking | yes | yes | yes |
| Vectors computed on this machine (local SPECTER2) | yes | no: those already stored are kept and used | no |
| Discovery retrieval lanes | 4: words, vectors, citations, external | 3: no vector lane | 3 |
| Discovery branches | clustered (HDBSCAN/UMAP) | built from words | built from words |
| Scoring calibration | rebuilt on its timer and when a refresh finds it stale | its timer only (weekly) | same as light mode |
| Auto-tagger | words and embeddings | words only | words only |
| Semantic search API (`POST /api/v1/papers/semantic-search`) | yes | answers 409 "AI is off (light mode)" | same as light mode |
| Shown in the app: AI settings card, vector weight, embedding coverage on Health and Home, the local-embedding repair, Insights vector statistics | yes | hidden | hidden |
| `torch`, `transformers`, `hdbscan`, `umap` | installed and used | installed, never imported | not installed |

Light mode never reports the absence of local vectors as a problem: Health
neither checks nor repairs local embeddings, and no task waits on them.

## What it costs and what it saves

Measured on a laptop with a copy of a real library (17,819 papers, 547 in the
Library) on 2026-11-07:

| | Full | Light |
|---|---|---|
| Memory at idle | 1.2 GB | 0.4 GB |
| CPU over 10 idle minutes after start (one Health refresh included) | 2.1% of one core | 1.9% of one core |
| AI libraries in memory | `libtorch` | none |
| Library lens refresh, branches rebuilt | 93 s | 46 s |
| CPU of one lens refresh run, all threads | 1,880 s | 89 s |
| Peak memory during a lens refresh | 2.5 GB | 1.1 GB |

On a laptop run shaped like a Raspberry Pi (the `-lite` image, 2 CPUs, 2 GiB,
a copy of the library grown to 69,000 papers, like the Pi's), the keyword lane
was the slow part of a Discovery refresh. Reading each paper once instead of
once per topic took a Library lens refresh from 61.3 s to 22.4–22.6 s (keyword
lane 42.7 s → 10.9–12.1 s) and its memory peak from 1,220 MiB to 775–915 MiB.

On the Pi itself the keyword lane still took 97 s, past its 60 s limit, so the
deck was built from the other two lanes. A refresh never empties your
suggestions: when every lane fails it stops and keeps the previous deck.
From v0.25.2 the keyword lane looks each topic word up in an index of titles
and authors, built once in the background after the upgrade, and scores only
the papers it finds. Its answer is the same as reading every paper: a paper
with no topic word in its title or authors cannot outscore the ones the index
finds, and when a topic has too few of those the lane reads every paper, as
before, and says so in Activity. For the same 69,000 papers on the laptop the
lane took 0.4–0.5 s instead of 6.7–6.8 s, with the same 50 candidates for each
of three lenses. On the Raspberry Pi, with 65,519 papers, the index was built
in 54 s and the keyword lane then took 7.4–17.5 s, well inside its limit.

Ranking quality, from the outcome evaluation (your past verdicts replayed on a
temporal holdout; AUC, where 0.5 is a coin flip; 95% interval in brackets):

| | Full | Light, today | Light, only Semantic Scholar vectors |
|---|---|---|---|
| Kept papers above a random sample | 0.814 [0.784, 0.842] | 0.814 [0.784, 0.844] | 0.695 [0.655, 0.731] |
| Kept papers above rejected ones | 0.850 [0.777, 0.922] | 0.850 [0.771, 0.924] | 0.806 [0.732, 0.871] |

Light ranks as well as full **on the vectors you already have**. It computes no
new ones, so a paper Semantic Scholar has no vector for is ranked on its words
alone. The last column simulates that state for the whole library: ranking
against a random sample gets measurably worse (the intervals do not overlap);
against rejected papers the data shows no difference. On a library that ran in
full before, the change is gradual, because the vectors already stored stay. On
the Raspberry Pi in November 2026, Semantic Scholar covered 90% of the Library
and 62% of the other papers.

Discovery: two held-out tests hid 150 of your Library papers (three folds of 50)
and counted how many the Library lens finds again in its top 50. Hiding your most
recent papers of any origin: full 6, light 7, light with only Semantic Scholar
vectors 8. Hiding only papers you found without ALMa (imports, the browser
extension, manual adds): full 2, light 1, light with only Semantic Scholar vectors
3. Both tests are too small to tell the modes apart: every paired difference
includes zero, which shows neither a loss nor a gain. The lists themselves differ
(about 6 of 50 papers in common): light finds through words and citations what
full partly finds through vectors.

The direct test: the library's owner rated, blind and shuffled, every paper in the
top 20 of each mode's Library lens (1–10). Mean rating: full 5.32, light 5.35,
light with only Semantic Scholar vectors 5.30. Full minus light: −0.03, 95%
interval −1.17 to +1.06; two identical light runs differ by −0.20 (−0.74 to +0.17).
So the owner rates the two modes' recommendations the same on average; a gap larger
than about one point on ten is ruled out, a smaller one cannot be seen with 20
papers per list. You can rerun the held-out comparison on your own backup with the
[settings evaluator](../development/evaluating-settings.md).

## Background cadence

| Job | Full | Light |
|---|---|---|
| Health snapshots (forced rebuild) | 30 min | 2 h |
| Pending hydration drain | 15 min | 6 h |
| Author suggestion refresh check | 6 h | 24 h |
| Idle maintenance healer | 1 h | 6 h |
| Inbox capture sweep | 5 min | 15 min |
| Scoring calibration | 12 h | 7 days |
| Citation graph maintenance | 24 h | 3 days |

An environment variable for a job's interval is taken as given. A Settings
value may slow a job or turn it off, but in light never runs it more often
than the light interval. All intervals: [Background jobs](../operations/background-jobs.md#scheduler).
