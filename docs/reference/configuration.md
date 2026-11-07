---
title: Configuration
description: Runtime files, environment variables, and where Settings stores user choices.
---

# Configuration

ALMa has two local configuration layers:

1. **Environment variables / `.env`** — secrets and deployment knobs.
2. **`settings.json`** — small bootstrap file written next to the
   repo / mount.

Most UI-tuned product settings (Discovery weights, AI provider
selection, Library housekeeping) are stored in the SQLite database
by the relevant Settings cards, not in `settings.json`.

## Docker vs bare metal

Docker users normally edit only host-mounted files:

* `.env`
* `settings.json`
* `data/`
* `config/`

Bare-metal users use the same files but also manage their own Python
and Node environments.

## Environment variables

### Core

| Variable | Default | Purpose |
|---|---|---|
| `API_HOST` | `0.0.0.0` | Host the backend binds to. |
| `API_PORT` | `8000` | Port the backend binds to. |
| `API_KEY` | *(unset)* | If set, write routes and most read routes need `X-API-Key: <value>`. For API and connector use only: the web app sends no key, so setting this breaks the browser UI. See [Deployment](../operations/deployment.md#api-key). |
| `ALMA_ALLOWED_ORIGINS` | *(unset)* | Comma-separated origins (`https://alma.example.com`): the addresses ALMa answers to and whose pages may change data. Needed for every hostname you open ALMa at other than `localhost`, `127.0.0.1` or an IP address, or ALMa refuses it. A malformed entry, a `*`, a username, a path, a query or a fragment stops startup. See [Deployment](../operations/deployment.md#browser-origins). |
| `FRONTEND_URL` | *(unset)* | Origin of a separately hosted frontend. Treated as one more `ALMA_ALLOWED_ORIGINS` entry. |
| `DB_PATH` | *(platform data dir)* | SQLite file path. Docker pins `./data/scholar.db`; bare-metal defaults to the OS data dir (`~/.local/share/alma/scholar.db` on Linux). |
| `DATA_DIR` | *(platform data dir)* | Where caches, logs, and `secrets.json` go. Docker pins `./data`; bare-metal uses the OS data dir. |
| `DEBUG` | `false` | Verbose logging + tracebacks in API responses. |

### External APIs

| Variable | Purpose |
|---|---|
| `OPENALEX_API_KEY` | **Required** since 2026-02-13 (keyless → 100 credits/day then HTTP 409). Free at [openalex.org/settings/api](https://openalex.org/settings/api). |
| `OPENALEX_EMAIL` | Optional contact email. The OpenAlex polite pool is retired, but this still sets a courteous User-Agent. |
| `SEMANTIC_SCHOLAR_API_KEY` | **Strongly recommended.** Without it S2 uses the shared anonymous pool and 429s often (stalls Discovery). Free at [semanticscholar.org/product/api](https://www.semanticscholar.org/product/api). |
| `CROSSREF_MAILTO` | Identifies you to Crossref's polite pool (still active). |
| `ALMA_USER_AGENT` | Override the User-Agent ALMa sends to all sources. |

### AI

| Variable | Purpose |
|---|---|

Local SPECTER2 is configured through **Settings → Intelligence → AI
provider**, including the dependency environment path.

### Slack

| Variable | Purpose |
|---|---|
| `SLACK_TOKEN` | Slack bot OAuth token. |
| `SLACK_CHANNEL` | Default channel for digests. |

### Email / SMTP

The email digest channel (sibling of Slack). Normally configured from
**Settings → Plugins → Email**; these env vars override the stored
settings for headless setups.

| Variable | Default | Purpose |
|---|---|---|
| `SMTP_HOST` | *(unset)* | SMTP server host. Email delivery is off until this, the From address, and at least one recipient are set. |
| `SMTP_PORT` | `587` | SMTP port. `587` = STARTTLS, `465` = implicit TLS (chosen automatically from the port). |
| `SMTP_USERNAME` | *(unset)* | SMTP auth username. Leave unset for an unauthenticated relay. |
| `SMTP_PASSWORD` | *(unset)* | SMTP auth password. Overrides the `smtp.password` secret store entry. |
| `SMTP_FROM` | *(falls back to `SMTP_USERNAME`)* | From address on digest emails. |
| `SMTP_TO` | *(unset)* | Recipient list, separated by commas, semicolons, or newlines. |

`SMTP_USE_TLS` has no env var — the STARTTLS toggle lives only in
`settings.json` (`smtp_use_tls`, default `true`) and is ignored on
port 465.

### Scheduler

| Variable | Default | Purpose |
|---|---|---|
| `SCHEDULER_ENABLED` | `true` | Set to `false` to disable background jobs. Useful in tests. `/api/v1/health` then reports `scheduler: disabled` and stays `200`. |
| `ALMA_SCHEDULER_WORKERS` | `5` | Max background jobs running at once (1–16). Lower it on a small host (a Raspberry Pi is happy at `1`–`2`) if the app feels sluggish or logs `database is locked`; raise it only if you have spare CPU/GPU. |
| `ALMA_UNATTENDED_NETWORK` | on for the `prod` profile, off otherwise | May the scheduler start work that calls external services on its own (feed / discovery / suggestion / citation-graph refreshes, the hydration drain's sweeps, Health auto-repair tasks that fetch). Every profile shares one provider key, so a dev or worktree copy seeded from prod would otherwise spend the same daily quota again. `1` turns it on for a copy, `0` holds it in prod. Runs you start by hand are never affected. |
| `ALERT_CHECK_INTERVAL_HOURS` | `1` | How often the alert dispatcher runs. |
| `INBOX_SWEEP_INTERVAL_MINUTES` | `5` (light: `15`) | How often ALMa polls your [Inbox](../concepts/inbox.md) capture channels. Minutes, not hours — this is the phone→ALMa loop, so latency is the experience. `0` disables the sweep. Costs one API call per configured channel per sweep, and returns immediately when no channel is set up. |
| `ALMA_DEEP_REFRESH_WORKERS` | `4` | Concurrency for the per-author deep-refresh fan-out (clamped 1–16). |
| `SCHOLAR_RETRY_DELAYS` | `20,40,60` | Comma-separated retry backoff (seconds) for external fetches. |
| `ALMA_AUTHOR_SUGGESTION_REFRESH_INTERVAL_HOURS` | `6` (light: `24`) | How often suggested authors are recomputed in the background. |
| `ALMA_HYDRATION_DRAIN_INTERVAL_MINUTES` | `15` (light: `360`) | How often the pending-hydration ledger is drained (the sweep that fills missing metadata, abstracts and identifiers). |
| `ALMA_IDLE_MAINTENANCE_INTERVAL_HOURS` | `1` (light: `6`) | How often idle-time maintenance (vacuum, checkpoint, reconciliation) may run. |
| `ALMA_HEALTH_SNAPSHOT_INTERVAL_MINUTES` | `30` (light: `120`) | How often Health rebuilds every snapshot whatever its fingerprint says (minimum 5). Changes refresh it sooner anyway: a save or a finished job asks for one refresh, at most one a minute, and only views whose inputs moved are rebuilt. |
| `ALMA_OPERATION_LOG_RETENTION_DAYS` | unset | Trim `operation_logs` older than N days during maintenance. Unset keeps everything. |
| `ALMA_BACKUP_RETAIN` | `5` | How many automatic database backups to keep before the oldest is pruned. |

### Compute profile and network path

| Variable | Default | Purpose |
|---|---|---|
| `ALMA_COMPUTE_PROFILE` | unset | `light` or `full`. Wins over **Settings → Light mode**, which then shows that the server decides. The `-lite` image is always light and ignores it. Light runs no AI and no heavy computation and runs background jobs less often: [Light mode](../concepts/light-mode.md). |
| `ALMA_TRUSTED_EGRESS_PROXY` | unset | `http(s)://host:port` of an egress proxy that resolves names itself and blocks private addresses (Squid with an ACL). Set, fetches of untrusted URLs (PDFs, publisher pages) go through it without a local DNS lookup; literal private IPs are still refused. A malformed value stops the server at startup. [Docker: hosts whose only way out is a proxy](../getting-started/docker.md#hosts-whose-only-way-out-is-a-proxy). |

Every scheduler interval above is taken as given when its variable is set. In
light mode a value stored in Settings may slow a job or turn it off, but never
runs it more often than the light interval.

### Paths and profile

Set before start; they decide **where ALMa keeps your data**, so changing one on
an existing install points it at a different (probably empty) profile.

| Variable | Default | Purpose |
|---|---|---|
| `ALMA_ENV` | `prod` | Profile namespace. `dev` gives an isolated copy so development never touches your real library — `scripts/start-dev.sh` sets it. |
| `ALMA_CONFIG_DIR` | OS config dir | Directory holding `.env` and `settings.json`. Docker sets it to `/app`. |
| `ALMA_SETTINGS_PATH` | `<config dir>/settings.json` | Exact settings file. Docker pins it into the data volume so settings survive image upgrades. |
| `ALMA_DEFAULT_AI_PROVIDER` | auto | Forces the embedding compute provider (`none` or `local`; any other value is ignored) instead of auto-detecting. Defaults to `local` when torch is importable (D19). |

### Slack (legacy env aliases)

Prefer **Settings → Plugins → Slack**, which writes the secret store. These are read at
startup for existing installs and Docker `env_file` setups.

Integration activation uses the forward settings schema:

| Setting | Type | Meaning |
|---|---|---|
| `settings_schema_version` | integer | Current settings document schema; startup migrates then validates it |
| `plugins.slack.enabled` | boolean | Allow Slack Alert delivery and Inbox polling |
| `plugins.email.enabled` | boolean | Allow SMTP Alert delivery |

Activation is independent of configuration. Turning a plugin off retains every
field and secret. Existing configured integrations are activated by the
version-1 migration; fresh unconfigured integrations default off.

| Variable | Purpose |
|---|---|
| `SLACK_API_TOKEN` / `SLACK_TOKEN` | Bot User OAuth token (`xoxb-…`). |
| `SLACK_DEFAULT_CHANNEL` | Channel for outgoing alerts. |

A `config/slack.json` or `config/slack.config` file from an older install is
**imported once** into the secret store at startup and then ignored — the token
has a single owner now, and nothing writes a plaintext copy of it any more. The
file is left where it is; delete it yourself once you have confirmed Slack still
works.

The **inbound** capture channel has no env alias on purpose — it is set in
Settings only, so capture cannot be switched on by an environment a user did not
review. See [Capturing from your phone](../user-guide/capturing-from-your-phone.md).

### Secrets file

`ALMA_SECRETS_PATH` — path to a JSON file with secrets that
shouldn't be in `.env` (default `data/secrets.json`). Currently only
used by select cleanup paths; most users can ignore it.

The store holds namespaced runtime credentials written by the
Settings cards (so they never land in `settings.json`):

| Key | Set from | Holds |
|---|---|---|
| `slack.bot_token` | Settings → Plugins → Slack | Slack bot OAuth token. |
| `smtp.password` | Settings → Plugins → Email | SMTP auth password (overridable by `SMTP_PASSWORD`). |
| `semantic_scholar.api_key` | Settings → External APIs | Semantic Scholar API key. |
| `openalex.api_key` | Settings → External APIs | OpenAlex API key. |
| `zotero.api_key` | Settings → External APIs | Zotero API key. |

## `.env.example`

A starter file is committed at the repo root. Copy and edit:

```bash
cp .env.example .env
chmod 600 .env
```

## `settings.json`

Auto-created on first run. The committed example is
`settings.example.json`:

```json
{
  "api_call_delay": "1.0",
  "backend": "openalex",
  "openalex_email": null,
  "fetch_full_history": false,
  "from_year": null,
  "slack_channel": null,
  "id_resolution_semantic_scholar_enabled": true,
  "id_resolution_orcid_enabled": true,
  "id_resolution_scholar_scrape_auto_enabled": false,
  "id_resolution_scholar_scrape_manual_enabled": false
}
```

The `database` key is deliberately omitted — the DB path is computed
(`DB_PATH` env → explicit settings value → OS data dir), so a fresh
install resolves to the platform data dir rather than a CWD-relative
`./data`.

`settings.json` only holds bootstrap values. Discovery weights, AI
provider selection, and other UI-tuned product settings live in the
database (the `discovery_settings` table) and are written by the
Settings page.

## Where each Settings card stores its values

| UI surface | Storage |
|---|---|
| Settings → External APIs | `.env`, `settings.json` (`openalex_email`), and the secret store |
| Settings → Intelligence → AI provider | `discovery_settings` keys (`ai.provider`, `ai.local_model`, `ai.python_env_path`, …) |
| Settings → Discovery weights | `discovery_settings` (`discovery.weights.*`, `discovery.limits.*`) |
| Settings → Discovery weights → Branch behaviour | `discovery_settings` (`discovery.branches.*`) |
| Settings → Discovery weights → Feed monitor defaults | `discovery_settings` (`feed.*`) |
| None, written by jobs | `discovery_settings` (`rotation.*`): the ring position of each rotating network budget, see `core/rotation.py` |
| Settings → Plugins | Secret store for credentials; `settings.json` for non-secret integration config and activation |
| Settings → Plugins → Email | `settings.json` (`smtp_host`, `smtp_port`, `smtp_username`, `smtp_from`, `smtp_to`, `smtp_use_tls`) and secret store (`smtp.password`) |
| Settings → Data & system → Corpus Explorer | (no setting; opens modal) |
| Settings → Data & system → Backup / restore | (no setting; runs operations) |

## Reading the live config

```bash
curl http://localhost:8000/api/v1/settings
```
