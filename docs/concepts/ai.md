title: AI capabilities
description: What ALMa can do with no embeddings, with Semantic Scholar vectors, and with the local embedding provider.
---

# AI capabilities

ALMa's current public AI surface is about **embeddings**, not LLMs.
The base install works without any embedding provider selected. When
you enable embeddings, ALMa gets better semantic ranking, better graph
projections, and stronger tag-suggestion propagation.

## What runs without AI

Even with `provider = none`:

* Feed monitors run.
* Library curation works.
* Discovery retrieval still runs through lexical, topic, author,
  citation, and external-source channels.
* Citation-graph and co-author-graph channels work.
* Insights renders every non-graph chart.
* Alerts work for `author`, `keyword`, and `topic` rules.

What you lose:

* Semantic similarity in Discovery.
* Vector-backed Library search and similarity views.
* Embedding-backed graph projections.
* The embedding half of tag suggestions, with the Auto tagger add-on on.
* `similarity` alert rules.

## Embeddings: the current model

ALMa's canonical paper embedding is **SPECTER2** —
`allenai/specter2_base`, 768-dim. Every embedding-aware feature
reads from the `publication_embeddings` table; every write to that
table is a SPECTER2 vector for a paper.

Two provider modes exist in the Settings UI:

| Provider | What it means | Best use |
|---|---|---|
| `none` | Disable live embedding generation. | Small installs or pure metadata workflows. |
| `local` | Compute SPECTER2 on this machine with ONNX Runtime. | Best quality without a cloud dependency. |

Independently of that selection, ALMa also knows how to fetch
**Semantic Scholar's pre-computed `specter_v2` vectors** in bulk. Those
fetched vectors are still the cheapest way to seed a large library.

**The default follows your environment.** `ai.provider` resolves to `local`
when the converted SPECTER2 model and its runtime (ONNX Runtime and
`tokenizers`) are in place, and `none` otherwise. Every Docker image ships the
model, so a Docker install computes the residual automatically; a bare-metal
install without the model stays S2-only. Fetching S2 pre-computed vectors is
always on regardless. Set `ALMA_DEFAULT_AI_PROVIDER` (`none` or `local`) to pin
the choice explicitly. S2 alone tops out around the mid-50%s on a broad tracked
corpus; adding the local fill lifts it into the low-80%s within the same
768-dim SPECTER2 space (measured 55% → 82% on a 4,174-paper corpus).

### 1. Semantic Scholar pre-computed vectors

Semantic Scholar exposes pre-computed `specter_v2` vectors via
`/paper/batch`. ALMa fetches them in batches and stores them
unchanged. This is the **default and preferred path** — no local
compute, no GPU, no model download.

The **Fetch missing S2 vectors** operation on the
[Health](health.md) page runs across your corpus and writes vectors for
every paper S2 has one for. Coverage is typically 70–95% on a normal
Library.

### 2. Local SPECTER2 compute

Papers S2 doesn't have can be embedded locally. ALMa has one local
encoder: SPECTER2 (the base model with its proximity adapter) converted once
to ONNX at full precision and run in-process by ONNX Runtime, with no torch in
the app. Measured against the torch encoder it replaced, the cosine between
the two vectors of a paper was at least 0.9999998 and the ten nearest
neighbours were the same for 400 of 400 papers, so its vectors sit in the same
`specter_v2` space as the ones Semantic Scholar serves.

ONNX Runtime picks the device when the model loads: CUDA when the GPU build
(`onnxruntime-gpu`) is installed and a GPU is visible, the CPU otherwise.
**Settings → AI & Embeddings** shows "GPU (CUDA)" or "CPU" once the model has been loaded
in the running process, and a "Full precision" badge.

This fills the residual S2 can't. The **AI compute missing** action
runs SPECTER2 locally over papers that have no S2 vector. Slower
than the S2 fetch (seconds per paper instead of milliseconds), but
it covers the long tail. When the local provider is active it also runs
**automatically in the background** — see convergence below. Discovery leads,
the candidate papers not in your database yet, get a local vector the same way
once no paper waits, up to 300 a day.

Both paths write to the same column (`publication_embeddings.vector`)
with `source ∈ {'s2', 'local'}` so the provenance is preserved. Every local
vector also records the encoder that made it (`publication_embeddings.encoder`,
today `specter2-onnx-fp32`); Semantic Scholar's rows carry none.

### Vectors from an older encoder are computed again once

Local vectors stored before the encoder was recorded were made by torch or by
the 8-bit ONNX model of the retired lite image. One background operation,
`embeddings.local_specter2_reencode`, computes each of them again with the
current encoder, once per install. It runs in slices like the local fill, each
slice the child of the one before in Activity, and gives way when you use the
app. The 15-minute local fill check starts it when the fill has nothing left
to do.

### Coverage converges on its own

You don't have to click the backfill buttons to reach full coverage. Every
paper-entry path (feed, discovery, import, library-save, author-works backfill)
enqueues into a durable enrichment ledger, and a default-ON drain (every 15 min,
only when the app is idle) walks any residual: metadata + **abstract recovery**
first, then S2 vectors, then the local SPECTER2 fill. The drain is
coverage-driven — it fills papers missing a vector even when their ledger row
was already cleared (e.g. papers that predate enabling the local provider) — so
coverage climbs to the S2+local ceiling and stays there. Papers with no
abstract can't be embedded and are the honest, reported floor.

## Dependencies

AI packages are imported from the backend's own Python (the one `.venv`,
or the image's environment); the environment selector was retired on
2026-12-13. The card persists `ai.provider` and shows, read-only, whether
the backend can import `numpy`, `scikit-learn`, `umap-learn`,
`onnxruntime`, `tokenizers` and related packages.

## Heavy work runs in the background

Any AI operation that takes more than a couple of seconds is
**Activity-backed** — it returns a job envelope, runs in the
scheduler worker, and reports per-batch progress in the Activity
panel. Synchronous in-request AI calls are forbidden by convention
(and by the runtime design).

Common background actions:

* **Backfill S2 vectors** (across the whole corpus or a scope)
* **AI compute missing** (local SPECTER2 fallback)
* **Graph rebuild / projection refresh**
* **Bulk tag suggestions**, with the Auto tagger add-on on

## Why this rigour

A provider selection is only useful if the chosen runtime can actually
import the required packages and the corpus has enough vectors to make
embedding-backed surfaces meaningful.

The current setup makes that impossible:

* **Truthful UI** — if a provider's runtime can't import its
  package, the Settings card says so.
* **No silent cross-provider swaps** — a missing S2 vector stays
  missing until you explicitly compute or fetch another one.
* **Explicit local compute** — running SPECTER2 locally is an
  Activity-backed job you trigger, not a silent autoenrichment.

## API

```
POST /api/v1/ai/configure            # set default providers
POST /api/v1/ai/compute-embeddings   # local SPECTER2 over missing
POST /api/v1/health/operations/s2_vector/run  # fetch S2 vectors in bulk (Health task)
DELETE /api/v1/ai/embeddings/inactive  # drop vectors not used by the active model
GET  /api/v1/ai/status               # current model + runtime status
```
