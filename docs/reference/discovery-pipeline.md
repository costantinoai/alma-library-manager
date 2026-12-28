---
title: Discovery pipeline — retrieval, fusion, features, ranking
---

# Discovery pipeline

How a paper you have never seen becomes a suggestion, end to end: which lanes
look for it, how their disagreeing opinions are combined, what is measured about
it, how it is scored, and what stops the whole loop from feeding on itself.

Per-signal formulas live in [scoring.md](./scoring.md). This page is the
architecture and the reasoning.

```text
lane runs
  → RetrievalHit[]            every appearance kept, never a winner-only dict
  → identity + evidence merge  field-level union across sources
  → two-level family RRF       fuse inside a family, then across families
  → every candidate scored    the lanes' budgets bound the pool (about 300)
  → bounded enrichment / frontier cache
  → immutable feature snapshot reward + exposure, versioned and timestamped
  → prior-centred score        exact linear contributions = the explanation
  → relevance floor (measured, weight-free) + MMR deck, branch floor
  → persist candidates + recommendations
  → log actual item impressions + linked outcomes
```

---

## 1. Retrieval: four evidence families

A **family** groups retrievers that fail the same way. Fusing inside a family
first is what stops sixteen topic queries from outvoting one vector run.

| family | retrievers | what it knows | how it fails |
|---|---|---|---|
| `lexical` | per-topic query over local corpus + frontier | surface wording | misses paraphrase, rewards common words |
| `semantic` | SPECTER2 kNN per branch centroid, over corpus ∪ frontier; the same among new papers only | meaning | confidently wrong on jargon collisions; blind without a vector |
| `citation` | local references, coupling, co-citation, OpenAlex `cites:`, S2 related, Personalized PageRank; new papers by how many of yours they cite | who builds on whom | for a brand-new work it knows only what the work itself cites |
| `taste` | author-id lane, venue lane, followed authors, S2 recommendations, branch queries | your declared interests | echoes what you already know |

They are deliberately **not** merged into one score before fusion. Each is a
different view of "relevant", and their disagreement is information.

**New papers compete with new papers.** Nobody has cited a new paper yet, so in
one ranking with older papers it loses to thousands that show the same
similarity plus a citation record. The semantic and the citation lane therefore
rank papers published in the last year (`NEW_PAPER_DAYS`) among themselves as
well, each with a budget of its own. The citation lane orders them by how many of
the lens's papers they cite, over the square root of the length of their
reference list, so that a review does not win by its length; a lead brings its
list with it. The ranker then compares every candidate, and the deck gives new
papers at most 17 of 50 cards (`NEW_CARDS_SHARE`). Measured on 2026-12-28: 47
recent papers the owner had kept, hidden and put back among 7,271 recent leads;
the deck found 3 of them before and 8 after, and of 294 works cited in the
owner's own papers 25 before and 23 after. Letting every lane pass on 100 to 400
candidates instead of 50 found no more.

All four lanes run on every machine; the semantic lane reads the stored
SPECTER2 vectors, whether Semantic Scholar served them or ALMa computed them.
Every lane applies the one admission rule (`admissible_candidate_sql` in
`core/sql_helpers.py`) before its own limit or slice: graph direct references,
coupling, co-citation, PageRank and the vector pool alike. A budget slot never
goes to a paper the deck would drop (a rejected paper, a judged paper outside
the Library, a Library paper on a lens that is not a collection lens). Book
chapters are dropped when the deck is built: Discovery never proposes one
(`openalex/work_types.py`).

### Why lanes query the way they do

Three corrections that changed what the lanes actually retrieve:

**OpenAlex boolean syntax.** OpenAlex parses `search` with Elasticsearch
query-string syntax: adjacent bare words are combined with an implicit **AND**,
and operators must be uppercase. So the historical `" OR ".join(topics)` did not
mean what it looked like —

```
working memory OR visual cortex      →  working AND (memory OR visual) AND cortex
```

a conjunction of four unrelated tokens. Measured live: the old form returned
1,976,906 works headed by *"A Tutorial on Support Vector Machines for Pattern
Recognition"* — matched purely on the loose token `recognition`. The quoted
form (`"working memory" OR "visual cortex"`) returns 659,765 headed by Lowe's
SIFT, CIFAR and Hubel & Wiesel. No lane joins phrases now: the frontier
(`application/discovery/frontier.py`) sends each topic phrase as its own
query, and `openalex_related.search_works` passes it to `search` unchanged.

**Author and venue lanes need filters, not free text.** OpenAlex `search`
covers title, abstract and fulltext. It does **not** index author names or venue
names. Sending "Jane Smith" as free text retrieves papers that *mention* Jane
Smith. The lanes now use `filter=authorships.author.id:A123` and
`filter=primary_location.source.display_name.search:…`.

**Semantic Scholar endpoint choice.** `/paper/search/bulk` has no relevance
sort — its default is `paperId:asc`, effectively a hash order — so it is used
only for recent ingestion with an explicit `year` filter and
`sort=publicationDate:desc`, then re-ranked locally. General Discovery uses the
relevance-ranked `/paper/search`. The recommendations endpoints are separate
sources: `POST /recommendations/v1/papers` returns brand-new work (pos + neg
seeds), `GET /forpaper?from=all-cs` returns all-time related work. Every saved
paper is a positive seed. S2 takes 100 per list, so the frontier job sends the
strongest 250 and a rotating 250 (`core/rotation.py`).

### The hit contract

Every lane emits one `RetrievalHit` per **(candidate, run)** — not per
candidate:

```python
RetrievalHit(candidate_key, family, retriever_id, source_api,
             rank, pool_size, raw_score, query_key, seed_key,
             relation, branch_id, branch_mode, retrieved_at)
```

A paper found by four topic queries carries four hits. That is the evidence the
fusion and consensus features consume, and it is exactly what the previous
winner-takes-all merge discarded. `retriever_id` names the *algorithm surface*,
never the API — API identity must never become an extra relevance vote.

---

## 2. Fusion: two-level reciprocal rank fusion

Scores from different retrievers are not comparable. A SPECTER2 cosine of 0.86
and an OpenAlex relevance score of 41.2 and a rank-decay of 0.7 mean nothing to
each other. Summing them — which is what the old channel merge did — lets the
channel with the narrowest score range dominate silently. The dense lane emitted
`(cos+1)/2`, and same-domain SPECTER2 cosines run 0.6–0.9, so **every** vector
candidate arrived at 0.80–0.95 with almost no dynamic range, at the heaviest
channel weight.

RRF fixes this by discarding the scores and keeping only the ranks
([Cormack et al., SIGIR 2009](https://research.google/pubs/reciprocal-rank-fusion-outperforms-condorcet-and-individual-rank-learning-methods/)):

```
rrf_weight(rank) = 1 / (RRF_K + rank)          RRF_K = 60
```

`RRF_K = 60` is the constant from that paper. It compresses the gap between
rank 1 and rank 10 enough that **agreement across retrievers outweighs any
single retriever's top slot**. It is declared once, in
`core.scoring_math`, alongside `rrf_weight` and `rrf_score_normalized`.

Two levels:

1. **Inside a family** — sum the top few `rrf_weight` values per retriever, then
   take the *mean across retrievers*. The mean is deliberate: a family with more
   configured APIs must not gain a structural advantage from that alone.
2. **Across families** — rank candidates within each family, convert to
   `rrf_score_normalized` (rank 1 → 1.0), and blend by the lens's channel
   weights.

RRF is robust unsupervised fusion. It is not claimed to be universally optimal —
it is the right default when you cannot calibrate the retrievers against each
other, which is our situation.

---

## 3. Features: reward versus exposure

Every atomic value is computed and persisted at ranking time with a
`feature_schema_version`, a `feature_timestamp`, the value, its availability,
and an evidence count. Nothing is recomputed later and back-filled into a
training row.

### Reward features — what the paper *is*

- **Semantic** — max similarity to individual positives, top-k support, max
  similarity to negatives, signed margin, per-branch/cluster similarity.
- **Lexical** — word overlap, character n-gram, TF-IDF/term similarity, kept
  separate rather than averaged.
- **Topic** — weighted overlap, matched support, negative overlap, ontology
  distance. No raw high-cardinality topic id.
- **Author** — max/mean/**first**/**last** affinity (last author is the lab in
  life sciences; averaging destroys that), followed flag, negative affinity,
  co-author graph distance. Stable author ids required.
- **Venue** — affinity, library/negative membership, preprint/type.
- **Citation intrinsic** — log citations, year percentile, FWCI, reference
  count, bibliographic coupling, co-citation, PPR.
- **Taste propagation** — separately for references, citers and co-cited
  neighbours: prior-shrunk signed mean of *explicit* outcomes plus a support
  count, library/loved fractions. Only outcomes known at feature time.
- **Lifecycle** — age, retraction, open-access status. A missing date is not a
  relevance penalty.
- **Explicit projection** — all nine `ProjectedPaperSignals` axes (`paper`,
  `author`, `author_name`, `topic`, `venue`, `keyword`, `tag`,
  `semantic_neighbor`, `citation_neighbor`) logged raw, before any weighting or
  clamping.
- **Retrieval evidence** — family-level RRF components and the count of
  independent evidence families.

### Exposure features — how the paper *got here*

Source/lane identity, raw rank, pool size, query, metadata completeness, missing
masks, hydration path, timeouts, slate position, and the exact selection
probability.

**These never enter the reward model.** They describe the current retrieval
policy, not the paper. Fitting on them teaches the ranker "candidates from lane
X get engaged with", which is true only because lane X is what the deck was made
of — the model learns to reproduce its own logging policy.

This is not theoretical. `is_lexical_fallback` — a flag recording which *scoring
path* ran — produced the largest sign flip in the whole feature set (marginal
Cohen's d −0.67, partial β +1.397) and was then shown to be an artifact of a
write-then-read race, not a property of any paper. Provenance features are nine
more of that shape.

### Forbidden as reward inputs

API/source/lane identity · metadata completeness · timeout or hydration path ·
the candidate's own label · a neighbour's model score · future feedback or
future graph state · raw geometry coordinates · deterministic composites of
other inputs.

That last one has a concrete case: `usefulness_boost` was
`0.45·novelty + 0.25·recency + 0.20·citation_quality + 0.10·metadata_quality`,
a composite of features that were *already independent inputs to the same linear
model*. It double-counted recency and citation quality, made the fit collinear
by construction, and had the largest marginal effect of any feature (d = −1.84)
while being absent from every accuracy report. It was demoted to weight 0, then
**deleted outright** (2026-07-28): three of its four atoms were literally the
same Python locals the model already read, and the fourth, `metadata_quality`,
measured OUR hydration completeness rather than the paper — weighting it would
have ranked pipeline artifacts, self-reinforcingly.

---

## 4. Ranking

Seven weighted signals feed the production score:

```
source_relevance · text_similarity · journal_affinity · recency_boost
citation_quality · feedback_adj · preference_affinity
```

### Why not a bigger model, yet

The honest constraint is data, not ambition. The dev database has **106 engaged
rows covering 96 distinct papers**, with 32 negative outcomes. Measured on that
data with 5-fold × 10-repeat CV:

| model | CV AUROC |
|---|---|
| shipped hand weights | 0.778 *(in-sample; honest CV is lower)* |
| fitted ridge linear | 0.884 ± 0.070 |
| + context features | 0.890 ± 0.077 |
| GBDT, depth 3 | 0.928 ± 0.057 |

Those intervals are **not** trustworthy as printed: repeated k-fold reuses the
same points across overlapping folds, and the across-fold standard deviation
systematically underestimates generalisation variance
([Nadeau & Bengio, 2003](https://link.springer.com/article/10.1023/A:1024068626366);
[Bengio & Grandvalet, JMLR 2004](https://jmlr.org/papers/v5/grandvalet04a.html)
show there is no unbiased estimator of it). With 32 minority events, the
conventional 10-events-per-variable floor admits roughly **three** parameters —
even the linear model is over-parameterised.

So the production ladder is deliberately conservative:

1. **Now** — repaired hand prior over non-duplicated family composites.
2. **Shadow now** — prior-centred logistic ridge, penalising `‖β − β_prior‖²`
   rather than `‖β‖²`. It degrades continuously to the shipped behaviour as data
   thins, needs no fallback ladder, and its exact per-candidate contributions
   *are* the explanation — no SHAP approximation layer.
3. **Promotion** — only on forward v3 observations, rolling-origin, grouped by
   suggestion set **and canonical paper** so one paper's outcome can never
   appear on both sides of a split.
4. **Wide feature families / projection axes** — activated per family behind
   coverage and outcome thresholds, never all at once.
5. **Interactions and non-linear challengers** — only past ~400 valid engaged
   observations, with strong heredity, pre-declared crosses or stability
   selection, and a selected-max permutation test.

That last gate is not hypothetical either. The strongest interaction found in a
91-pair sweep, `author_affinity × citation_quality` (+0.0201 CV AUROC), was
tested against the null distribution of the *selected maximum* under label
permutation: null median **+0.0300**, observed **+0.0223**, **p = 0.703**. The
best of 91 candidates was weaker than what noise produces. It was dropped.

Tabular foundation models (TabPFN, TabICL) currently lead small-tabular
benchmarks and may become offline challengers, but none ships here: 106 biased
labels, no valid historical propensities, and an explanation contract to honour.

---

## 5. Exploration and honest evaluation

Every label we have comes from a paper the current ranker chose to show. Fitting
on that without correction tightens a loop until Discovery can only surface what
it already surfaces — the central problem in
[counterfactual learning to rank](https://arxiv.org/pdf/2005.10615).

The deck is built in these steps (`exploration.build_slate`):

- **Relevance floor and ranked deck.** A card whose calibrated closeness to the
  lens's seeds (its percentile for the ten nearest saved papers) is below
  `exploration.SEMANTIC_FLOOR` is never shown; a card with no trusted reading
  (no vector, title-only vector, no calibration table) is not dropped. The rest
  is picked by MMR under the safety caps. No step is random. Allocation, draw
  rule, stratum size, requested and filled slots, inclusion probability,
  position probability and position are logged on every ranked candidate.
- **Branch floor.** Each active branch keeps its two best cards in the ranked
  part of the deck (`exploration.BRANCH_FLOOR_SLOTS`). The floor runs after
  ranking, moves no score, and puts these cards in the last ranked places. A
  floor card is deterministic, so its probabilities are 1.0. It is logged as
  `selection.branch_floor` and named on the card. Probing and muted branches
  have no floor.
- **First screen.** The page shows 20 cards before Show all, so each active
  branch also keeps its best ranked card in the first 20 positions
  (`exploration.FIRST_SCREEN_CARDS`, the page's `DEFAULT_VISIBLE_RECS`). The move
  reads no random step, so a moved card's probabilities stay 1.0. It moves
  no score and swaps no card out of the deck. The moved card goes to the end of
  the ranked places on the first screen and the card it displaces steps just past
  them. `final_position` and `recommendations.rank` hold the place after the move,
  which is the place the page shows. It is logged as
  `selection.first_screen_lift`, and the deck summary records
  `first_screen_lifted` and `first_screen_short`, the branches that found no room.
- **Actual impressions.** The frontend logs which recommendation ids were
  really visible, with position and timestamp. A lens-level "seen" stamp is not
  an item impression, and an unviewed item is **never** a negative.

Clipped SNIPS / counterfactual estimates apply **only** to the randomised
post-v3 cohort where selection and position probabilities are known. Historical
rank is not a propensity and no propensity is invented for old rows. Deterministic
exploit history does not become unbiased by relabelling.

Re-scoring old rows with today's vectors or today's graph is a **diagnostic**,
never training data — the features would carry information from after the
decision was made.

---

## 6. The frontier: how new papers enter at all

The dense lane used to query `publication_embeddings JOIN papers`. It could only
return a paper already in the corpus, which meant the heaviest retrieval channel
structurally contributed **zero** new papers, and everything genuinely new had to
come from live text search inside the request. A lens refresh measured 191 s
average, 792 s worst, against a <10 s target — all of it blocking HTTP.

The frontier separates universe construction from ranking:

- **Offline** (background job) — walk the citation graph outward from the
  Library, resolve metadata and SPECTER2 vectors, persist to
  `discovery_frontier`.
- **Online** (refresh) — a numpy matmul against a preloaded matrix.

Sources: bibliographic coupling, co-citation and citers, S2 new recommendations,
S2 all-time related, OpenAlex query/taste lanes, Europe PMC, plus residual S2
batch vector fill and local SPECTER2 fill.

What picks the candidates costs nothing: bibliographic coupling is computed from
reference edges we already hold. On the dev corpus, 395,560 stored edges yield
5,178 works cited by a Library paper that we have no metadata for — the frontier
is already implied by the database.

Every build also lists the works published in the last 60 days that cite any
saved paper: OpenAlex takes 100 ids in one request, and each listing is read to
its end, so a highly cited paper does not crowd out the others. The metadata is
fetched only for works that are not known yet, the newest 1,500 per build.

A frontier row is a **lead, not a corpus citizen**. It carries no membership
state, so it never enters Insights counts, dedup, or any preference
query. It is promoted into `papers` only when actually staged as a suggestion.

A lead is readable until it expires, with or without a vector: Semantic Scholar
can index a paper weeks after OpenAlex. When S2 gives no vector, the row keeps
its answer (`last_error`) and the time of it (`terminal_at`), and S2 is asked
again by the rule for stored papers (`services/s2_dispatch.py`). Finding the
lead again does not restart that wait.

**The vector queue.** One run asks S2 about up to 3,000 leads: live ones without
a vector, with an id S2 takes, that S2 has not answered or whose answer is due
again. The ids follow the rule for stored papers: S2 id and DOI, else PubMed,
PMC or MAG id. The second one is asked only when S2 does not find the first. Two orders take turns, each sure of half the places: the works your
Library cites most, and the newest papers by publication date, which usually
have a coupling count of 0. A lead lives 30 days after a source last named it.
It stays stored for 30 more, so that a lead found again keeps its vector, and is
then deleted.

**Local vectors.** A lead S2 answered without a vector, or cannot be asked about,
gets one here from its title and abstract when local SPECTER2 is on
(`services/lead_embeddings.py`). It runs in the background once no paper waits
for a vector, newest papers first, at most 300 leads in 24 hours: about 25
minutes on a Raspberry Pi 4.

**Searching it.** `search_frontier` orders by match, then newest year: a literal
title phrase scores exactly 1.0, so without the second key the frontier's own
coupling order, which favours old papers, picks among hundreds of ties. The
external channel then cuts to `limit` round-robin across branches, with the
lens-wide searches as one more queue. Inside a queue core and explore take turns,
and the lens-wide lanes take turns. A probing branch stops at a quarter share. A
cut by score alone gave the channel to the branch with the most literal matches.

**Building it.** `frontier.run_frontier_maintenance` is the single owner of the
sequence (bibliographic coupling → query/taste leads → S2 vector fill → delete
long-expired leads) and of the commit between phases — each phase gathers over HTTP with no
transaction open, writes, then commits before the next phase's network calls
begin. Two callers, one implementation: the periodic citation-graph job, and
the Health task **Rebuild the Discovery frontier** (`discovery_frontier`, run
through `POST /health/operations/discovery_frontier/run`) for building it on
demand. Until 2026-07-27
only the periodic job existed, so a machine that had never hit that schedule had
an empty frontier and a dense lane that could only re-rank the corpus. First
build on the dev corpus: **0 → 479 leads, 394 with vectors.**

### The lane deadline

The four lanes run concurrently under `LANE_DEADLINE_S`
(a constant, 300 s, in `application/discovery/__init__.py`). It is a backstop against pathological *local* computation —
network collection belongs to the offline builder, so no lane should come close.

It was a hardcoded 8.0 and that made it a binding constraint rather than a
backstop. The external lane used to wait for the shared preference profile;
that profile took 7.8 s, so external burned its whole budget waiting and was
abandoned **on every refresh**, by construction. The deck was quietly built
from three lanes. The profile is now completed before lane clocks begin. The
frontier search also normalises each candidate once per refresh instead of once
per query; this matters when 20–30 branch queries scan thousands of leads.

A lane that misses the deadline now writes an Activity entry and marks its
subtask failed, naming the lane, the deadline, and the consequence. Previously
it logged a warning and nothing else, so the subtask row read `running` forever
and the only symptom was a thinner deck. The thread is **abandoned, not
cancelled** — a running future cannot be cancelled — and the message says so.

### Personalized PageRank

A random walker starts on your Library (or only your loved papers), follows
citation edges, and restarts from the seeds with probability `1 − α` (α = 0.85).
The stationary distribution ranks every reachable paper by proximity to your
region of the literature.

The graph is **symmetrised** before the walk. Citation edges are directed, but
influence flows both ways for similarity — a paper is close to your taste
whether it cites your Library or is cited by it. An asymmetric walk drifts
toward highly-cited hubs, which is prestige, not proximity. Dangling mass
returns through the personalized restart vector, not a uniform one, so the walk
solves the intended Markov chain.

Measured: 0.35 s over 395,560 edges.

**Why this in addition to the embedding.** SPECTER2 is itself trained on
citation triplets, so dense retrieval already encodes citation structure —
smoothed and globally. PPR is the exact, local view: it knows *this* paper is two
hops from *that* specific paper you loved, which a 768-dimensional average cannot
represent. They fail differently, which is what makes fusing them worth more than
either alone.

---

## 7. Where each piece lives

| concern | module |
|---|---|
| shared scoring math (clamp, RRF, query match) | `core/scoring_math.py` |
| candidate identity | `core/utils.py::candidate_dedup_key` |
| hit contract | `application/discovery/retrieval/types.py` |
| hit emission + families | `application/discovery/retrieval/_common.py` |
| lanes | `application/discovery/retrieval/{lexical,vector,graph,external}.py` |
| two-level fusion | `application/discovery/retrieval/merge.py` |
| feature assembly | `application/discovery/features.py` |
| ranker | `application/discovery/ranker.py` |
| exploration | `application/discovery/exploration.py` |
| observations / impressions | `application/discovery/observations.py` |
| frontier | `application/discovery/frontier.py` |
| PPR | `application/discovery/ppr.py` |
| per-signal formulas | `discovery/scoring.py` |
| OpenAlex query construction | `discovery/openalex_related.py` |
| S2 transport + field contracts | `discovery/semantic_scholar.py` |

## See also

- [Scoring formulas](./scoring.md) — the per-signal arithmetic
- [Discovery concepts](../concepts/discovery.md) — the product view
- [Signal Lab](../concepts/signal-lab.md) — the game itself
- [External APIs](./external-apis.md) — endpoint contracts, limits, batching
- [Tuning Discovery](../user-guide/tuning-discovery.md) — the knobs
