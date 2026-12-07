# =============================================================================
# ALMa — Production Dockerfile (one image, `GPU` build flag)
# =============================================================================
# Layout principle: keep the package source at /app in both builder and
# runtime. This lets us install the package editable (`pip install -e .`)
# so that __file__-based path lookups inside the code (e.g., locating .env
# at the project root) continue to resolve to /app, the same location the
# Settings UI writes to via python-dotenv's set_key.
#
# One image, one code path. Local SPECTER2 is the model converted to ONNX at
# full precision (stage 1b, about 440 MB), run by ONNX Runtime; no torch. The
# app picks the execution provider at run time from what ONNX Runtime offers
# (`alma.discovery.onnx_embedder.execution_providers`): CUDA when present, the
# CPU otherwise. The `GPU` build argument only chooses which ONNX Runtime is
# installed:
#   - GPU=0 (default) — plain `onnxruntime` (CPU). Small; amd64 and arm64
#     (the Raspberry Pi). What `:stable` pulls.
#   - GPU=1           — `onnxruntime-gpu[cuda,cudnn]` (amd64 only), with the
#     CUDA and cuDNN runtime libraries as pip wheels. Runs on the CPU too
#     when the host has no GPU. Published with the `-gpu` tag suffix.
#
# Build:
#   docker build -t alma .
#   docker build --build-arg GPU=1 -t alma:gpu .
# Or via compose: see docker-compose.build.yml + the ALMA_GPU env var.
#
# Image contents (read-only):
#   /app/src/                 Python source (editable-installed into venv)
#   /app/pyproject.toml       Needed for the editable install to remain valid
#   /app/frontend/dist/       Built React SPA, served by FastAPI
#   /opt/venv                 Pinned dependencies
#   /opt/alma/models/         SPECTER2 as ONNX, with its license and checksums
#
# NEVER baked into the image (docker-compose.yml mounts them at run time):
#   /app/data                 SQLite, caches, secrets.json, settings.json: the
#                             `alma-data` named volume
#   /app/config               Plugin configs: the `alma-config` named volume
#   .env                      Settings next to docker-compose.yml; Compose
#                             passes them in as environment variables
# =============================================================================

# -----------------------------------------------------------------------------
# Stage 1: Frontend — Build the React SPA
# -----------------------------------------------------------------------------
FROM node:20-slim AS frontend

WORKDIR /frontend
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci
COPY frontend/ ./
# Use the docker-specific build that skips `tsc -b` — Vite's bundler
# strips types regardless, and we don't want in-progress type errors
# on host branches to break image builds.
RUN npm run build:docker

# -----------------------------------------------------------------------------
# Stage 1b: SPECTER2 as ONNX
# -----------------------------------------------------------------------------
# Every image carries SPECTER2 converted to ONNX at full precision
# (`scripts/build_specter2_onnx.py`). The conversion needs torch once, here, on
# the BUILD machine's own platform: the resulting file is the same for every
# target, and running torch under emulation would take hours. The folder it
# writes holds the model, its tokenizer, a self-test vector, their checksums,
# the Apache 2.0 text and the statement of changes (third_party/specter2-onnx).
FROM --platform=$BUILDPLATFORM python:3.11-slim AS onnx-model

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /build
COPY requirements-onnx-build.txt ./
RUN pip install --no-cache-dir \
        --index-url https://download.pytorch.org/whl/cpu \
        --extra-index-url https://pypi.org/simple \
        -r requirements-onnx-build.txt
COPY scripts/build_specter2_onnx.py ./scripts/
COPY third_party/specter2-onnx/ ./third_party/specter2-onnx/
RUN python scripts/build_specter2_onnx.py /opt/alma/models/specter2-onnx

# -----------------------------------------------------------------------------
# Stage 2: Builder — Install Python dependencies into a venv
# -----------------------------------------------------------------------------
FROM python:3.11-slim AS builder

# 0 = plain onnxruntime (CPU), 1 = onnxruntime-gpu with the CUDA libraries (amd64 only).
ARG GPU=0
ARG TARGETARCH

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# Build deps for native wheels (numpy/scikit-learn/umap-learn).
# Most ship manylinux wheels, but g++ keeps fallbacks safe: some ARM
# hosts build numpy from source.
RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc \
        g++ \
        python3-dev \
    && rm -rf /var/lib/apt/lists/*

RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

# Install third-party deps in two layers so the cache stays warm when
# toggling GPU: core deps first, then the ONNX Runtime the flag picks.
WORKDIR /app
COPY requirements-core.txt ./
RUN pip install --no-cache-dir -r requirements-core.txt

COPY requirements-onnx.txt requirements-onnx-gpu.txt ./
RUN if [ "$GPU" = "0" ]; then \
        pip install --no-cache-dir -r requirements-onnx.txt ; \
    elif [ "$GPU" = "1" ] && [ "$TARGETARCH" = "amd64" ]; then \
        pip install --no-cache-dir -r requirements-onnx-gpu.txt ; \
    else \
        echo "ERROR: GPU='$GPU' on '$TARGETARCH'. Expected GPU=0, or GPU=1 on amd64." >&2 ; \
        exit 1 ; \
    fi

# Install the alma package itself, editable, so __file__ resolves to
# /app/src/alma/... and project-root lookups land on /app.
COPY pyproject.toml ./
COPY src/ ./src/
RUN pip install --no-cache-dir --no-deps -e .

# -----------------------------------------------------------------------------
# Stage 3: Runtime — Minimal production image
# -----------------------------------------------------------------------------
FROM python:3.11-slim AS runtime

# Re-declare in this stage so the runtime LABEL picks it up. Without
# this, the ARG from the builder stage is invisible here.
ARG GPU=0

LABEL org.opencontainers.image.title="ALMa" \
      org.opencontainers.image.description="ALMa — personal academic library with AI-powered discovery" \
      org.opencontainers.image.licenses="CC-BY-NC-4.0" \
      org.opencontainers.image.source="https://github.com/costantinoai/alma" \
      alma.gpu="${GPU}"

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONHASHSEED=random \
    PYTHONPYCACHEPREFIX=/tmp/pycache \
    ENVIRONMENT=production \
    PATH="/opt/venv/bin:$PATH"

# curl for the healthcheck; ca-certificates for TLS to upstream APIs.
RUN apt-get update && apt-get install -y --no-install-recommends \
        curl \
        ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && apt-get clean

WORKDIR /app

# Bring the venv and the source layout from the builder. The editable
# install in /opt/venv references /app/src — both paths exist here, so
# imports resolve cleanly.
COPY --from=builder /opt/venv /opt/venv
# The converted SPECTER2 model with its license and statement of changes.
COPY --from=onnx-model /opt/alma/models /opt/alma/models
COPY --from=builder /app/pyproject.toml ./pyproject.toml
COPY --from=builder /app/src ./src

# Built frontend SPA, served by FastAPI (see app.py:_frontend_dist).
COPY --from=frontend /frontend/dist ./frontend/dist

# Non-root default user. docker-compose.yml pins the same 10001:10001.
#
# Code at /app/src and /app/frontend is read-only at runtime: chmod
# world-readable so any UID can `import alma` and serve assets.
# Writable bind-mount targets (data, config) get a permissive mode so
# the chosen runtime UID can write into them; the bind mounts then
# override these with the host's actual ownership.
RUN groupadd --gid 10001 appgroup && \
    useradd --uid 10001 --gid appgroup --shell /bin/false --no-create-home appuser && \
    mkdir -p /app/data /app/config /tmp/pycache && \
    chmod -R a+rX /app/src /app/frontend /app/pyproject.toml /opt/venv && \
    chmod 1777 /app/data /app/config /tmp/pycache

# --- Storage location pins (keep the container on /app/* regardless of
# the OS-standard defaults config.py uses for bare-metal installs) ---
# DATA_DIR pins the data dir (DB, secrets.json, caches) to the writable
# /app/data volume; ALMA_CONFIG_DIR pins the config dir so `.env` resolves
# to /app/.env (where the image / compose mounts it). Without these, a
# rebuilt image would resolve platformdirs paths INSIDE the container and
# read an empty location instead of the mounted volume.
ENV DATA_DIR=/app/data \
    ALMA_CONFIG_DIR=/app

# Settings file lives in the writable data volume, not /app/. The
# project root is read-only at runtime (root:root 755) so appuser
# cannot create /app/settings.json on first boot. config.py honours
# ALMA_SETTINGS_PATH to override that location; pointing it at the
# data volume means settings persist alongside scholar.db without
# requiring a host bind-mount.
ENV ALMA_SETTINGS_PATH=/app/data/settings.json

# numba cache. The graph endpoints import `umap`, whose layout kernels are
# decorated `@numba.njit(cache=True)`. numba builds the on-disk cache locator
# at IMPORT/decoration time. With appuser created `--no-create-home`,
# `$HOME` (/home/appuser) doesn't exist and NUMBA_CACHE_DIR is unset, so the
# user-wide locator can't initialise and import fails with
# `RuntimeError: cannot cache function 'rdist': no locator available` —
# the semantic partition's clustering (UMAP / HDBSCAN) cannot import. Point the
# cache at the writable data volume: import succeeds and the compiled kernels
# persist across restarts, so the first partition build after a deploy is fast.
ENV NUMBA_CACHE_DIR=/app/data/.numba-cache

# glibc's malloc arenas are capped: by default every thread may get its own
# arena, and freed memory stays in them. Measured in a Pi-shaped container (2
# CPUs, 2 GiB, 69k papers; lens refresh, search, Feed and Health): the app held
# 921 MiB after 5 minutes idle by default and 560 MiB with the cap, peaking at
# 936 vs 606 MiB, with the same timings (Pi run 3 follow-up, 2026-11-08). One
# image runs everywhere now, so the cap is in it.
ENV MALLOC_ARENA_MAX=2

HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
    CMD curl -fsS http://localhost:8000/api/v1/health || exit 1

USER appuser:appgroup

EXPOSE 8000

# --workers=1 — SQLite is single-writer; we don't want multiple uvicorn
# workers fighting over scholar.db. Scale via async, not processes.
CMD ["python", "-m", "uvicorn", "alma.api.app:app", \
     "--host", "0.0.0.0", \
     "--port", "8000", \
     "--workers", "1", \
     "--proxy-headers", \
     "--forwarded-allow-ips", "*"]
