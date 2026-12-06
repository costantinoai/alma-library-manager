---
title: Installation
description: Install ALMa from source, build the frontend, and run the backend on http://localhost:8000.
---

# Installation

!!! warning "Not the recommended install path"
    This page covers the **bare-metal** install (no Docker). It is
    **not recommended** unless you're actively developing on ALMa or
    are comfortable managing native Python packages (`onnxruntime`,
    `umap-learn`, `scikit-learn`) and converting the SPECTER2 model
    yourself. For
    everyday use, follow [Docker](docker.md) instead — one command,
    every dependency pinned and tested, no host-side Python or Node.

Docker users do not need to install Python packages, Node packages, or
a virtual environment on the host — every dependency below is already
inside the image.

## 1. Clone

```bash
git clone https://github.com/costantinoai/alma-library-manager.git
cd alma-library-manager
```

## 2. Python environment

ALMa is one Python package (`alma`) installable in editable mode.
Pick `[import]` (BibTeX/Zotero support) for everyday installs;
add `[ai]` (ONNX Runtime for the CPU) or `[gpu]` (ONNX Runtime with the CUDA
libraries, x86_64 with an NVIDIA GPU) if you want the local SPECTER2 encoder
for embeddings. Install one of the two, never both: each provides the
`onnxruntime` module.

=== "venv"

    ```bash
    python -m venv .venv
    source .venv/bin/activate
    pip install -e ".[import]"          # Semantic Scholar vectors only
    # or
    pip install -e ".[ai,import]"       # plus local SPECTER2 on the CPU
    # or
    pip install -e ".[gpu,import]"      # plus local SPECTER2 on an NVIDIA GPU
    ```

=== "conda / mamba"

    ```bash
    conda create -n alma python=3.11 -y
    conda activate alma
    pip install -e ".[import]"
    ```

=== "uv"

    ```bash
    uv venv
    source .venv/bin/activate
    uv pip install -e ".[import]"
    ```

The same split exists as requirement files: `requirements.txt` is
`requirements-core.txt` plus `requirements-onnx.txt` (CPU); use
`requirements-onnx-gpu.txt` instead of `requirements-onnx.txt` for an NVIDIA
GPU.

### What `[ai]` adds

`[ai]` adds ONNX Runtime and `tokenizers`, the runtime of the local SPECTER2
encoder; `[gpu]` adds ONNX Runtime's GPU build with the CUDA and cuDNN
libraries as wheels, which also runs on the CPU when no GPU is visible.
`scikit-learn` and `umap-learn` (Discovery's vector branches) are core and
always installed. Without `[ai]` or `[gpu]`, embeddings still work: ALMa
fetches Semantic Scholar's pre-computed SPECTER2 vectors. What you lose is the
*local* encoder for papers Semantic Scholar doesn't have a vector for.

The runtime needs the model itself, which the Docker images ship and a
bare-metal install builds once. The conversion needs torch, so run it in a
separate environment, not in the one ALMa runs from:

```bash
python -m venv .venv-onnx-build
.venv-onnx-build/bin/pip install \
    --index-url https://download.pytorch.org/whl/cpu \
    --extra-index-url https://pypi.org/simple \
    -r requirements-onnx-build.txt
.venv-onnx-build/bin/python scripts/build_specter2_onnx.py ~/alma-models/specter2-onnx
```

Then point ALMa at the folder with `ALMA_ONNX_MODEL_DIR=~/alma-models/specter2-onnx`
(the default is `/opt/alma/models/specter2-onnx`, where the images put it).
The folder holds the model at full precision, its tokenizer, a self-test
vector and their checksums; ALMa checks them when it loads the model.

You can install the extras and build the model later; ALMa will detect them
and light up the matching settings.

For source installs, Settings → Intelligence → AI provider defaults the
selected Python environment to this repo-local `.venv`. Docker builds
use the container-internal `/opt/venv` instead.

## 3. Frontend build

The React SPA is committed as source; it has to be built once before
the backend can serve it.

```bash
cd frontend
npm install
npm run build      # writes to frontend/dist
cd ..
```

For active development, the one-command dev runner starts both servers
**from the repo `.venv`** (so the local SPECTER2 runtime is available
in-process) against an isolated `dev` profile that never touches your prod
data — backend on `:8001`, Vite on `:5173`:

```bash
scripts/start-dev.sh
```

It auto-selects `.venv/bin/python` as the backend interpreter. Override with
`BACKEND_PORT` / `FRONTEND_PORT` / `BACKEND_PYTHON` if needed. To run the two
servers manually instead, use the `.venv` Python so AI is available:

```bash
# Terminal 1 — backend with auto-reload
.venv/bin/python -m uvicorn alma.api.app:app --reload

# Terminal 2 — Vite dev server (proxies /api/* to the backend)
cd frontend && npm run dev
```

Vite serves on `http://localhost:5173`; the backend serves API on
`http://localhost:8000`.

## 4. Configuration

ALMa reads configuration from two places:

* `settings.json` at the repo root — runtime preferences (auto-created
  on first run with sensible defaults).
* `.env` at the repo root — secrets (API keys). Copy from `.env.example`:

```bash
cp .env.example .env
chmod 600 .env
$EDITOR .env
```

The most useful keys to set:

| Variable | Purpose |
|---|---|
| `OPENALEX_API_KEY` | **Required** — keyless OpenAlex returns 100 credits/day then HTTP 409. Free at [openalex.org/settings/api](https://openalex.org/settings/api). |
| `OPENALEX_EMAIL` | Optional contact email (polite pool retired; just sets a courteous User-Agent). |
| `SEMANTIC_SCHOLAR_API_KEY` | **Strongly recommended** — avoids shared-pool 429s. Free at [semanticscholar.org/product/api](https://www.semanticscholar.org/product/api). |
| `SLACK_TOKEN` / `SLACK_CHANNEL` | Slack digest alerts. |
| `API_KEY` | Optional shared key for API and connector use. Setting it breaks the web app, which sends no key. See [Deployment](../operations/deployment.md#api-key). |

See the [configuration reference](../reference/configuration.md) for
the complete list.

## 5. Run

```bash
python -m uvicorn alma.api.app:app --reload --port 8000
```

Open <http://localhost:8000>. The frontend SPA is served from the
same port as the API.

For production, drop `--reload` and consider running behind a reverse
proxy. See [Deployment](../operations/deployment.md).

## 6. CLI

A small CLI is also installed:

```bash
alma --help
```

It exposes the same operations the API does — useful for cron
scripts, backups, and one-off debugging.

## Next steps

* [First-run checklist](first-run.md) — point ALMa at OpenAlex,
  follow your first author, sanity-check the Activity panel.
* [Vision & philosophy](../vision.md) — read this once; it makes the
  rest of the UI map cleanly.
