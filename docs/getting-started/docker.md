---
title: Docker
description: Run ALMa as a container — the suggested install path, with named volumes that persist across upgrades.
---

# Docker

**Docker is the recommended way to run ALMa.** The published image
pulls from GitHub Container Registry and includes the FastAPI
backend, the built React frontend, the SPECTER2 encoder, and every
native dependency already pinned and tested. You provide an [OpenAlex API key](https://openalex.org/settings/api)
(**required** — see [Set your OpenAlex key](#set-your-openalex-key-required)
below).

There is one way to run ALMa in production: the shipped
`docker-compose.yml`. It sets the security hardening (read-only rootfs,
`cap_drop ALL`, localhost-only port), the healthcheck, the log limits and
the `alma-data` / `alma-config` named volumes. The one-line installer is
a thin front end to it. You can also
[run the same file yourself](#without-the-installer).

Two image flavors are published: CPU (the default, also for a Raspberry
Pi) and `-gpu` (ONNX Runtime with CUDA, for NVIDIA hosts). `:stable` and
`:stable-gpu` move only on a release, and are what a new install follows.
`:X.Y.Z` and `:X.Y.Z-gpu` name one release and never move: pin one to stay on
it or to go back to it. Images are published only for releases; `:latest` is
no longer updated, so an install on it should move to `:stable`.

## Install

The fastest install is the cross-platform `setup.sh` / `setup.ps1`
script. It checks Docker, auto-detects your hardware (an NVIDIA GPU with
the NVIDIA Container Toolkit, or any other host), picks the right image tag, and starts
ALMa through Compose. After it boots, add your OpenAlex key
in **Settings → Connections** (see [Set your OpenAlex key](#set-your-openalex-key-required)).

=== "Linux / macOS"

    ```bash
    curl -sSL https://raw.githubusercontent.com/costantinoai/alma-library-manager/main/setup.sh | bash
    ```

=== "Windows (PowerShell)"

    ```powershell
    irm https://raw.githubusercontent.com/costantinoai/alma-library-manager/main/setup.ps1 | iex
    ```

Open <http://localhost:8000>.

What this does:

* Creates `~/alma-docker` (set `ALMA_HOME` to choose another folder)
  with the Compose files and a private `.env` that holds your settings.
  Every later run reads them, so nothing you set gets lost.
* Pulls the image for your hardware (multi-arch: `linux/amd64` and
  `linux/arm64`). Anything already running keeps running until the pull
  has succeeded.
* Creates two **Docker named volumes** (`alma-data`, `alma-config`)
  that survive container removal and image upgrades. They live under
  `/var/lib/docker/volumes/<name>/_data` on Linux, or under the
  Docker Desktop VM elsewhere.
* Binds ALMa to `127.0.0.1` only. Nothing is exposed to your
  network. ALMa has no login, so keep it that way or use a private
  network; see [Deployment](../operations/deployment.md).
* Waits until ALMa reports healthy, and fails if it does not.

The installer reads these from the environment and saves them in
`.env`. A value you pass on a later run replaces the saved one.

| Variable | Default | Purpose |
|---|---|---|
| `ALMA_ALLOWED_ORIGINS` | empty | Addresses you open ALMa at, other than `localhost` or an IP. See [Open ALMa from your phone](../operations/deployment.md#open-alma-from-your-phone-or-another-device). |
| `BIND_ADDR` | `127.0.0.1` | Host address for port 8000. See [Exposing on your network](#exposing-on-your-network). |
| `ALMA_IMAGE_TAG` | `stable`, plus the flavor suffix | The exact image tag. `0.25.0`, for example. |
| `ALMA_VERSION` | `stable` | The version or channel. The flavor suffix is added for you. |
| `ALMA_FLAVOR` | the saved flavor, else autodetected | `cpu` or `gpu`. A saved `-lite` tag from an older install moves to the CPU image. |
| `OPENALEX_EMAIL` | empty | Optional contact email (sets a courteous User-Agent). |

For example:

```bash
curl -sSL https://raw.githubusercontent.com/costantinoai/alma-library-manager/main/setup.sh \
  | ALMA_ALLOWED_ORIGINS=https://alma.your-tailnet.ts.net bash
```

`.env` holds anything else ALMa reads from its environment, such as
`ALMA_CPUS`, `ALMA_MEMORY` or `ALMA_BACKUP_RETAIN`. To add your own
Compose settings, put them in `docker-compose.override.yml` in the same
folder. The installer replaces `docker-compose.yml` on every run, but
it keeps your override and adds it to the stack.

### Without the installer

The installer does nothing you cannot do by hand:

```bash
mkdir ~/alma-docker && cd ~/alma-docker
curl -fsSLO https://raw.githubusercontent.com/costantinoai/alma-library-manager/main/docker-compose.yml
touch .env && chmod 600 .env     # add settings here, one NAME=value per line
docker compose pull
docker compose up -d --wait
```

For the GPU flavor, also fetch `docker-compose.gpu.yml` and add these
lines to `.env`:

```bash
ALMA_IMAGE_TAG=stable-gpu
COMPOSE_FILE=docker-compose.yml:docker-compose.gpu.yml
```

A Raspberry Pi uses the default CPU image. Pin a release with
`ALMA_IMAGE_TAG=0.25.0`.

Pass `docker-compose.override.yml` on `COMPOSE_FILE` too if you have
one: Compose only loads it by itself when `COMPOSE_FILE` is not set.

Then add your OpenAlex key in **Settings → Connections**.

### Set your OpenAlex key (required)

OpenAlex requires an API key on every request (since 2026-02-13) — a
keyless install gets 100 credits/day, then HTTP 409. A free key takes
~30s at [openalex.org/settings/api](https://openalex.org/settings/api).
A [Semantic Scholar key](https://www.semanticscholar.org/product/api)
is strongly recommended too (without it S2 shares the anonymous pool and
429s often, stalling Discovery).

The **recommended** way under Docker: boot the container, open
**Settings → Connections**, paste your key(s), and **Save connection
settings**. ALMa persists them to its secret store inside the
`alma-data` named volume (`secrets.json`, plain JSON with mode `600`,
**not encrypted**) — they survive restarts and image upgrades, and never
appear in `docker inspect` or your shell history. Treat any backup of
the volume as a credential.

Prefer to bake them in at launch instead (e.g. headless/non-interactive)?
List `OPENALEX_API_KEY=...` (and `SEMANTIC_SCHOLAR_API_KEY=...`) in
`.env`, which compose passes through `env_file:`. Note these are
visible to `docker inspect`, and they win over the Settings UI on every
start.

### What "persistent" actually means here

The `alma-data` volume is the only thing that holds your library —
`scholar.db` (SQLite) plus its WAL/SHM files, embedding caches, the
backups directory, and any imported BibTeX/Zotero state. The
`alma-config` volume holds plugin configs (e.g. Slack channel
mappings). These survive:

* `docker compose down` (without `-v`) and removing the container
* A newer image
* Restarts and reboots

They do **not** survive `docker volume rm alma-data` — that's the
only command that wipes your library.

If you ever want a copy on the host filesystem (for backup or
inspection), use the **Settings → Library maintenance → Backup** button,
which writes a gzipped SQLite file into the volume's `backups/`
subdirectory, then [pull that snapshot out](#backups). To download a
full copy instead, use `curl -o alma-backup.db
http://localhost:8000/api/v1/backup/export`. Never copy `scholar.db`
out of the volume while ALMa runs: writes can land during the copy and
leave it damaged, and it misses whatever is still in the WAL.

### Upgrade

Re-run the installer. It pulls the new image while the old container
keeps running, then replaces the container and waits for health. If the
pull fails, nothing has stopped.

By hand, the same thing:

```bash
cd ~/alma-docker
docker compose pull
docker compose up -d --wait
```

Your data lives in the volumes, so the swap does not touch it. A newer
release may migrate the database, and an older release then refuses to
open it, so take a [backup](../operations/backups.md) first if you may
want to go back.

### Automatic updates with Watchtower

[Watchtower](https://containrrr.dev/watchtower/) updates ALMa like any
other container. It pulls the tag the container runs and recreates the
container with the same settings, so `ALMA_ALLOWED_ORIGINS` and
everything else in the container's environment stay in place. Follow
`:stable` (or `:stable-gpu`); a pinned `:X.Y.Z` never changes, so Watchtower
has nothing to pull.

Watchtower copies the running container, so it does not read `.env`. A
setting you change there takes effect the next time you run
`docker compose up -d --wait` in that folder.

### Moving from an older install

Earlier versions ran ALMa with `docker run`. Re-run the installer once.
It finds the old `alma` container, keeps its settings (the environment
you gave it, a LAN binding, and the image tag it ran, so a pinned version
or the GPU flavor stays), writes them to `.env`, pulls, and only then
replaces the container. The volumes are the same ones, so your library
carries over. The container moves to the hardening in
`docker-compose.yml`, including a 4 GB memory limit. Set `ALMA_MEMORY`
in `.env` if you need more.

A checkout that ran `docker compose up` earlier owns its container
under the folder's name. Stop that container with `docker compose down`
in the checkout (without `-v`) before you start the new one, or re-run
the installer, which replaces it after the pull.

## Build the image yourself

`docker-compose.yml` never builds. To run your own checkout, layer the
developer overlay:

```bash
git clone https://github.com/costantinoai/alma-library-manager.git
cd alma-library-manager
cp .env.example .env
docker compose -f docker-compose.yml -f docker-compose.build.yml up -d --build

# GPU build with passthrough
ALMA_GPU=1 docker compose -f docker-compose.yml \
  -f docker-compose.build.yml -f docker-compose.gpu.yml up -d --build
```

The build converts SPECTER2 to ONNX once, in a stage that runs torch on the
build machine's own platform; nothing of torch reaches the image.

Update with `git pull`, then the same `up -d --build`.

### Resource limits

`docker-compose.yml` caps the container at **4 GB RAM** and leaves CPU
uncapped. Override per host in `.env`:

```bash
ALMA_MEMORY=2G      # a smaller cap
ALMA_CPUS=2.0       # any core count your host has
```

Leave room for the SPECTER2 model, which takes about 1 GB beside the app
while it computes vectors. A tested value for a Raspberry Pi is not yet
measured with this image.

Then run `docker compose up -d --wait`.

### File ownership

The image runs as a non-root `appuser` (UID `10001`, GID `10001`).
The **named volumes** (`alma-data`, `alma-config`) are owned by
`appuser`, so there is **no host-vs-
container UID mismatch** and nothing to configure. This is the cause of
the "permission denied" failures that plagued host bind-mount setups
(where writes to the DB / secrets / settings would fail if the host
files were owned by a different uid).

Initial credentials can come from `.env` via the `env_file:` directive
(compose reads the host file and injects the values as environment
variables — no in-container file read needed). A value there overrides
the Settings UI on every start, so leave provider keys out of `.env`
unless you mean to manage them there. Keys you save in the Settings UI
persist to the secret store **inside the `alma-data` volume**, the
canonical path for named-volume installs, so they survive restarts and
upgrades.

### Advanced: host bind-mounts

Prefer host-visible folders you can browse/back up directly? Drop a
`docker-compose.override.yml` next to the compose file (the installer
keeps it in the stack) that replaces the named volumes with binds:

```yaml
services:
  alma:
    volumes:
      - ./data:/app/data
      - ./config:/app/config
```

Then `mkdir -p data config` before `up -d`. The trade-off is the
permission caveat the named volumes avoid: the host `./data` files must
be writable by the container's `appuser` (UID `10001`). If you see
"permission denied" on the DB / secrets, `chown -R 10001:10001 data
config` (rootless Docker remaps this to your subuid range) or run a
one-off `docker run --rm -u 0 -v "$PWD/data":/d alpine chown -R 10001:10001 /d`.

## Two image flavors

ALMa publishes one image in two flavors, built from one Dockerfile with the
`GPU` build argument. Both run the same code and ship the same SPECTER2 model,
converted to ONNX at full precision, at `/opt/alma/models/specter2-onnx`
(`ALMA_ONNX_MODEL_DIR` points elsewhere). They differ only in the ONNX Runtime
they install.

| | CPU (default, `GPU=0`) | GPU (`GPU=1`) |
|---|---|---|
| Tag | `:stable`, `:X.Y.Z` | `:stable-gpu`, `:X.Y.Z-gpu` |
| ONNX Runtime | `onnxruntime` (CPU) | `onnxruntime-gpu` with the CUDA and cuDNN libraries |
| Local SPECTER2 encoder | yes, on the CPU | yes, on CUDA when the host GPU is exposed; on the CPU otherwise |
| Semantic Scholar pre-computed vectors | yes | yes |
| Discovery vector lane and vector branches (UMAP + HDBSCAN) | yes | yes |
| BibTeX / Zotero import | yes | yes |
| Architectures | amd64 + arm64 | amd64 only |

The CPU flavor is the default so users without a GPU only download the
smaller image; it is also the image for a Raspberry Pi (64-bit OS, arm64).
GPU users opt in with the `-gpu` suffix (or let `setup.sh` autodetect, see
below). There is no lite image and no light mode any more: an install that
followed a `-lite` tag moves to the CPU image when the installer runs again.

### Serving under a sub-path

The same image works at `/` and under any prefix that a reverse proxy strips
before forwarding, such as Caddy's `handle_path /alma/* { reverse_proxy alma:8000 }`
plus `redir /alma /alma/ 308`. No build flag or setting is needed: the
frontend's URLs are all relative.

### Hosts whose only way out is a proxy

On a host where ALMa may reach the internet only through an egress proxy that
resolves names itself and blocks private addresses (Squid with an ACL, for
example), set:

```bash
ALMA_TRUSTED_EGRESS_PROXY=http://proxy:3128
```

This one variable decides how every source leaves ALMa (OpenAlex, Semantic
Scholar, Crossref, arXiv and the others, the PDF and publisher fetches, the
shadow-library mirrors). Set, every source goes through the proxy. The guarded
fetches (PDF, publisher and shadow-library sources) then skip the local DNS
lookup, IP pin and peer check, because the proxy does those; literal private IP
addresses are still refused, and a guarded request that would not go through
the proxy is refused, never sent directly. Unset, every source connects
directly and every guard runs. A malformed value stops startup.

The sources never read `HTTP_PROXY`, `HTTPS_PROXY` or `ALL_PROXY`: a stale or
dead one cannot block some sources while others go straight out. When one of
them is set and `ALMA_TRUSTED_EGRESS_PROXY` is not, startup logs one warning
that it is ignored. Third-party client libraries that ALMa does not build its
own session for (the Zotero import, Google Scholar and Slack) still read
`HTTP(S)_PROXY`; set it as well if those must reach the internet through the
proxy.

### GPU acceleration

Two pieces are required to reach a host GPU from inside the container:

1. **Host-side**: an NVIDIA GPU plus the
   [NVIDIA Container Toolkit](https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/)
   registered as a Docker runtime. The pinned `onnxruntime-gpu` needs CUDA 13,
   so an NVIDIA driver 580 or newer on the host.
2. **Image-side**: the `-gpu` tag (it ships ONNX Runtime's GPU build; the
   default CPU tag doesn't, so passthrough won't help).

The installer sets both up when it finds a GPU. By hand, see
[Without the installer](#without-the-installer).

ONNX Runtime chooses the device when the model loads: CUDA first when the GPU
build offers it, the CPU always behind it. **Settings → AI & Embeddings** shows
"GPU (CUDA)" or "CPU" on the local provider once the model has been loaded in
the running process (after the first vector it computed). If it says "CPU" on
the `-gpu` image, the GPU was not passed through: check that the NVIDIA
Container Toolkit is installed and that `docker-compose.gpu.yml` is in
`COMPOSE_FILE`. The rest of the app works the same either way; GPU passthrough
is purely an acceleration.

To build the GPU flavor from this checkout, set `ALMA_GPU=1` with the
[build overlay](#build-the-image-yourself):

```bash
ALMA_GPU=1 docker compose -f docker-compose.yml \
  -f docker-compose.build.yml build alma
```

`GPU` accepts `0` or `1`; `GPU=1` builds only for amd64.

## Where everything lives on disk

All state lives in two **named volumes** (`alma-data`, `alma-config`),
owned by the container's `appuser`. The deployment itself lives in
`~/alma-docker`: the Compose files and `.env`.

### 1. The library (`scholar.db`)

The single SQLite file with every paper, author, lens, feedback event,
and the on-disk citation graph. **The most important thing to back up** —
losing it means losing your library. Lives in the **`alma-data`** volume
at `/app/data/scholar.db`. On Linux the bytes are at
`/var/lib/docker/volumes/alma-data/_data/scholar.db` (root-only — no need
to touch directly); on Docker Desktop (macOS / Windows) they're inside
the LinuxKit / WSL VM, reachable via
`docker run --rm -v alma-data:/d alpine ls /d`.

### 2. Secrets and runtime knobs (`.env` values)

API keys (OpenAlex required, Semantic Scholar recommended), optional
contact email, Slack tokens, optional `API_KEY`. Initial
values are passed as environment variables through the `.env`
`env_file:`. Keys you
add or rotate in the Settings UI persist to the **secret store inside the
`alma-data` volume** (`secrets.json`) — the canonical path for named-
volume installs — so they survive restarts and upgrades with no host
`.env` write-back and no chmod games.

### 3. Bootstrap settings (`settings.json`)

A small JSON file (optional OpenAlex contact email, SQLite path). Almost everything
user-tunable from the UI (Discovery weights, AI provider, scheduler
intervals) is written to the `discovery_settings` table inside
`scholar.db`, so this file is mostly cosmetic. The image pins
`ALMA_SETTINGS_PATH=/app/data/settings.json`, so it lives **inside the
`alma-data` volume** and survives removing the container and upgrades.

### 4. Plugin configs

Slack channel mappings, etc. In the **`alma-config`** volume at
`/app/config/`.

### Quick reference

```
container                  where it lives
────────────────────────   ─────────────────────────────────
/app/data/scholar.db       alma-data volume
/app/data/secrets.json     alma-data volume
/app/data/settings.json    alma-data volume (ALMA_SETTINGS_PATH)
/app/data/backups/         alma-data volume
/app/config/               alma-config volume
.env values                env vars (env_file:)
```

What's **never** on the host (lives only inside the image, replaced on every pull):

* Python dependencies — `/opt/venv/`
* The SPECTER2 model — `/opt/alma/models/specter2-onnx/`
* The frontend bundle — `/app/frontend/dist/`
* The `alma` Python package source — `/app/src/`

This is why pulling a newer image is safe: you're replacing
the code, not your data.

### Inspecting volumes from the host

Even on Docker Desktop where the volume isn't directly mountable, you
can always shell in:

```bash
# list everything in the data volume
docker run --rm -v alma-data:/d alpine ls -la /d

# read a file out of the volume (e.g., latest backup)
docker run --rm -v alma-data:/d -v "$PWD":/out alpine \
  cp /d/backups/scholar_<timestamp>.db.gz /out/

# disk usage
docker run --rm -v alma-data:/d alpine du -sh /d
```

## Exposing on your network

ALMa binds to `127.0.0.1` by default — reachable only
from `http://localhost:8000` on the host. ALMa has **no login**, so
this is the deliberate secure default.

For a **headless always-on box — e.g. a Raspberry Pi you run 24/7 and
open from a laptop** — set `BIND_ADDR` to bind other interfaces. The
installer saves it in `.env`; by hand, add it there and run
`docker compose up -d --wait`:

```bash
curl -sSL https://raw.githubusercontent.com/costantinoai/alma-library-manager/main/setup.sh \
  | BIND_ADDR=192.168.1.50 bash
```

Then reach it from your laptop at `http://<pi-lan-ip>:8000`
(`hostname -I` on the Pi prints its address). The default `:stable`
image is the one for a Pi.

!!! warning "No login — private networks only"
    Anyone who can reach the port can read and change your library, so
    only do this on a private LAN, and never forward the port to the
    internet. Prefer binding to the Pi's LAN IP
    (`BIND_ADDR=192.168.1.50`) over `0.0.0.0`, and restrict the port
    with a host firewall. `API_KEY` is no help here: it
    [breaks the web app](../operations/deployment.md#api-key).

!!! note "Opening it by name"
    An IP address works as is. If you open ALMa by a hostname
    (`http://raspberrypi.local:8000`), add it to
    `ALMA_ALLOWED_ORIGINS`, or ALMa will refuse it. See
    [Open ALMa from your phone or another device](../operations/deployment.md#open-alma-from-your-phone-or-another-device).

## After it starts

Open <http://localhost:8000>. The first run lands you on the Library
page with no papers, no followed authors, nothing in the Feed. Three
things, in order, before the app becomes useful — see the
[first-run checklist](first-run.md).

![Library on first run, before any saves](../screenshots/desktop-library.png)

## Lifecycle commands

```bash
docker logs -f alma                  # tail logs
docker exec alma /opt/venv/bin/alma --help    # invoke CLI inside container
docker stop alma                     # graceful stop
docker compose down                  # in ~/alma-docker: stop + remove (data persists in volumes)
docker volume ls | grep alma         # check what's stored
```

## Backups

The `data/` directory is the source of truth. The fastest backup
path is the **Settings → Library maintenance → Backup** button, which
writes a gzipped, transactionally-consistent SQLite snapshot into
`data/backups/scholar_<timestamp>.db.gz`. By default, only the last
five snapshots are kept (override with `ALMA_BACKUP_RETAIN=20` in `.env`).

To pull a snapshot out of the volume to the host:

```bash
docker run --rm -v alma-data:/d -v "$PWD":/out alpine \
  cp /d/backups/scholar_<timestamp>.db.gz /out/
```

See [Backups](../operations/backups.md) for the full strategy
(retention, cron, and the offline restore).

## Troubleshooting

**Container exits immediately on first run.**
Check logs for the actual error: `docker logs alma`. Common causes:

* OpenAlex 503s during startup probe — usually clears within a
  minute; the container has a healthcheck that retries.
* Permission errors only happen if you opted into host bind-mounts via
  an override — see [Advanced: host bind-mounts](#advanced-host-bind-mounts).

**The page shows `UnknownHostRefused`, or saves fail with `403`.**
ALMa does not know the address you opened it at. See
[Open ALMa from your phone or another device](../operations/deployment.md#open-alma-from-your-phone-or-another-device).

**Browser shows "broken image" icons in the sidebar.**
Update ALMa — versions before v0.9.2 had a static-asset
routing bug where `/brand/*.svg` returned the SPA index.

**`docker pull` hangs or times out on arm64.**
Multi-arch manifests can be slow to fetch over poor networks. Pin
the architecture explicitly:

```bash
docker pull --platform linux/arm64 ghcr.io/costantinoai/alma-library-manager:stable
```

**The pull says "image not found" or "401 Unauthorized".**
The package is public; if you see a 401 the most likely cause is a
stale stored credential. Run `docker logout ghcr.io` and retry.
