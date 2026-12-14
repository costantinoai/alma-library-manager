---
title: Configuring AI providers
description: Pick an embedding provider, point ALMa at the right Python environment, and verify that the embedding stack is ready.
---

# Configuring AI providers

ALMa's public AI surface is currently about **embeddings**. You can run
the app with no embedding provider at all, but enabling one improves:

* semantic ranking in Discovery
* graph projections in Insights
* tag-suggestion quality
* vector-backed similarity workflows

## Where to start

Open **Settings → Intelligence → AI provider** (the *AI & Embeddings*
card).

The card opens on its status: the provider that runs, whether it runs on
the GPU or the CPU, and how much of the corpus has a vector. Its one choice,
the active embedding provider, sits in the closed **Advanced** fold, beside a
read-only list of which AI packages the backend's Python can import.

## Provider modes

| Provider | What it does | When to choose it |
|---|---|---|
| `none` | Disables live embedding generation. | You want the lightest possible install. |
| `local` | Computes SPECTER2 vectors on this machine with ONNX Runtime. | Best quality without a cloud dependency. |

Separately from that selector, ALMa can also fetch
**Semantic Scholar's pre-computed `specter_v2` vectors** in bulk. That
is usually the fastest way to seed a library.

## Local SPECTER2

The `local` provider runs one encoder: SPECTER2 converted to ONNX at full
precision, run by ONNX Runtime. Its vectors match the torch encoder it
replaced, so they sit in the same space as Semantic Scholar's. Every Docker
image ships the model and its runtime, so on Docker there is nothing to
install.

On a bare-metal install, add the runtime and build the model once:

```bash
pip install -e ".[ai]"     # ONNX Runtime for the CPU
# or
pip install -e ".[gpu]"    # ONNX Runtime with CUDA (x86_64, NVIDIA GPU)
```

The model conversion needs torch, in a separate environment; see
[Installation](../getting-started/installation.md#what-ai-adds). Point
`ALMA_ONNX_MODEL_DIR` at the folder it writes.

The provider card shows where the encoder runs: "GPU (CUDA)" or "CPU",
once the model has been loaded in the running process, and a "Full
precision" badge. Without a visible GPU, ONNX Runtime runs on the CPU and
everything else works the same.

## Dependencies

ALMa imports its AI packages from the one environment the backend runs in:
the repository `.venv` on a source install, the image's own environment in
Docker. There is no separate environment to point at (the selector was
retired on 2026-12-13). The card persists `ai.provider` only.

The **Dependencies** section (collapsed by default; its header shows
`Ready` or `N missing`) lists `numpy`, `scikit-learn`, `umap-learn`,
`onnxruntime`, `tokenizers` and `requests` with their versions, the backend's
Python, and setup steps when something is missing. Install a missing package
into the backend's environment and press **Recheck**.

## Background actions

Heavy embedding work does not run inline. It runs as **maintenance
operations on the [Health](../concepts/health.md) page** — Settings only
configures the provider and then points to Health to act ("Fix in
Health →"). Each operation has a **Run now** button, an opt-in
auto-repair toggle, and (for network operations) an ETA; all are
Activity-enveloped:

* **Fetch missing S2 vectors** — also fills DOI, abstract, URL,
  publication date, year, and citation count from the same
  Semantic Scholar response, so a vector hit doubles as cheap
  metadata repair.
* **AI compute missing embeddings** — local SPECTER2 only runs on
  papers that already have both a title and an abstract. The
  embedding repair card surfaces a separate **blocked: missing
  text** count for rows that still need metadata repair before
  they are eligible.
* **Rebuild graph projections** (from Insights → Graph).

If the blocked count is large, run **Rehydrate corpus metadata** in
Health first. That operation runs in three phases and is
**Activity-enveloped** (visible in the Activity panel with
queued → running → completed status):

1. **OpenAlex batched** (50 work IDs per call) fills DOI / abstract
   / URL / publication date / authorships / topics / references /
   biblio / OA flags / FWCI / keywords on already-stored papers.
2. **Semantic Scholar batched** (100 lookup IDs per call) adds
   `tldr` (rendered on every paper card) and
   `influential_citation_count` (drives Discovery's
   `citation_quality` ranker) plus an abstract fallback.
3. **Crossref per-paper** is a last-resort abstract fill for the
   residual papers OpenAlex and S2 both left blank.

Per-paper bookkeeping in `paper_enrichment_status` (one row per
source) makes reruns cheap; the job picks up automatically every
time a new paper is added (Library save / Feed candidate / Discovery
rec) so the corpus stays hydrated without recurring manual sweeps.
A single click handles up to 100,000 papers per run.

You can keep using the app while those jobs run.

## Verifying

After configuring:

1. **Settings → Intelligence → AI provider** should show the selected
   provider and environment as healthy.
2. On **Health**, **Fetch missing S2 vectors** should land vectors for
   the subset Semantic Scholar already knows.
3. **AI compute missing embeddings** (also on Health) should fill part
   of the remaining gap if you selected `local`.
4. **Insights → Graph** should stop showing the cold-start / no-vector
   state once enough embeddings exist.

If something looks wrong, inspect the Activity logs for the failed job
or use **Recheck** in the AI card.
