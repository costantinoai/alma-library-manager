---
title: Building an integration
description: The manifest, schema, activation, transport, and test contract for adding an external ALMa integration.
---

# Building an integration

An integration connects an external service to the [Alerts](../concepts/alerts.md) add-on,
core [Inbox](../concepts/inbox.md), core [paper PDFs](../user-guide/reading-pdfs.md),
or several of them. It is not a place to implement matching rules, paper
resolution, triage, scheduling, or file storage.

## Package shape

Create `src/alma/plugins/<id>/__init__.py`. The package exports one
`PluginManifest` and owns:

1. a strict Pydantic config model;
2. masked `read_config` and validated `write_config`;
3. direction-specific status;
4. transport callbacks for its declared capabilities;
5. an optional connectivity test.

```python
from pydantic import BaseModel, Field

from alma.plugins.configs import StrictPluginConfig
from alma.plugins.manifest import SEND, PluginManifest


class WebhookConfig(StrictPluginConfig):
    url: str = Field(
        "",
        title="Webhook URL",
        description="Destination for Alert digests.",
        json_schema_extra={
            "x-alma-secret": True,
            "x-alma-order": 10,
        },
    )


def read_config(_db) -> WebhookConfig:
    # Read the current secret, return only a masked value.
    ...


def write_config(_db, config: BaseModel) -> None:
    parsed = WebhookConfig.model_validate(config)
    # Persist secrets through alma.core.secrets; never plaintext settings.
    ...


def status(_db) -> dict:
    return {
        "configured": ...,
        "can_send": ...,
        "can_receive": False,
    }


async def send_alert(papers: list[dict], alert_name: str) -> bool:
    # Delegate to this service's one transport.
    ...


async def test_connection() -> dict:
    return {"ok": True, "target": "...", "message": "Test delivered"}


WEBHOOK_PLUGIN = PluginManifest(
    id="webhook",
    display_name="Webhook",
    version="1.0.0",
    description="Deliver Alert digests to an HTTPS webhook.",
    kind="integration",
    capabilities=(SEND,),
    config_model=WebhookConfig,
    read_config=read_config,
    write_config=write_config,
    status_factory=status,
    docs_path="/development/integrations/",
    alert_sender=send_alert,
    connection_tester=test_connection,
    action_ids=("test",),
)
```

`StrictPluginConfig` rejects unknown fields. The API serves
`WebhookConfig.model_json_schema()` and validates writes with the same class.
Supported UI extensions are:

| JSON Schema key | Meaning |
|---|---|
| `title`, `description`, `default` | Field copy and initial value |
| `minimum`, `maximum` | Numeric limits |
| `x-alma-secret` | Password input; value must be masked on reads |
| `x-alma-order` | Stable field order |
| `x-alma-advanced` | Put behind advanced disclosure |
| `x-alma-step` | Numeric input step |
| `x-alma-links` | Help links under the field, `[{"label", "url"}]`. A `url` starting with `/` is a path on the documentation site (e.g. `/plugins/slack/`); anything else opens as given. Use it wherever a value has to be looked up elsewhere (addresses, keys) |

The manifest's `docs_path` becomes the card's **Guide** link, on the same
documentation site. Every plugin points at its own page under
[Plugins](../plugins/index.md); a plugin's setup is documented there and
nowhere else.

## Add capabilities

For `receive`, implement `InboundChannel` from
`alma.application.inbox_schema` and set `inbound_factory`. The adapter only
fetches `InboundMessage` values and acknowledges `CaptureResult`; the core
capture pipeline owns identifiers, network resolution, corpus landing,
idempotency, and Inbox state.

For `send`, use `alert_sender`. The core Alert engine owns rules, matches,
schedules, per-integration deduplication, activation checks, history, and
Activity. The integration renders/delivers the supplied payload.

For `pdf_source`, set `pdf_source_factory` to a callable returning the plugin's
`PdfSource` objects (`alma.application.pdf_schema`) in run order, and report
`can_fetch` in `status`. A source has an `id`, a `label`, a `tier` (`open` or
`shadow`) and one method, `candidates(ref: PaperRef) -> list[PdfCandidate]`:
network only, never the database. It returns the URLs it believes serve the
paper's PDF, best first, or raises `SourceSkippedError` when it cannot run at
all (no key, email or mirror address), so the attempt reads as *skipped*, not
as a miss, and `SourceBlockedError` when its own lookup page is behind a bot
wall, so it reads as *blocked*. The core owns everything after that: the
download (every redirect hop checked against private and tailnet addresses,
one HTML hop to the PDF a page advertises — `citation_pdf_url`, a `#pdf`
viewer element, a pdf.js `viewer.html?file=`), the byte cap, bot-wall
detection, pypdf verification against the paper's DOI or title, the attempts
ledger (one row per source; when a source returned several candidates, its
detail says what each host answered), storage and serving. The registry runs
every `open` source of every enabled plugin before any `shadow` source, and a
fetch runs only when the user asks for one paper's PDF.

A source that knows how its site says "not here" declares it instead of
parsing pages itself: `PdfCandidate.absent_titles` lists lower-case phrases
that, in a landing page's `<title>`, turn "no PDF on the page" into "does not
have this paper" (for example `"not available here"`). A redirect to
the site's home page reads the same way without any declaration.

A source that needs its own transport (a browser TLS fingerprint, for example)
wraps it in a `SourcePolicy` with a `session_factory` and passes the client from
`client_for_policy()` as `PdfCandidate.transport`, so it keeps ALMa's pacing,
retries, diagnostics and network switch. The client's session is per thread,
so a login done in `candidates()` (a form `post(..., data=…)`) carries its
cookie into the core's download of the same fetch.

Everything a PDF source touches is untrusted input, and the rules are enforced
by the core, not by each plugin:

- **Guarded clients only.** The download step refuses a client whose policy
  lacks `guard_addresses=True`. A guarded client passes every request and every
  redirect hop through `core.url_safety.vet_url` (http(s), always sent as https on 443, no
  credentials or disguised hosts, and a host that resolves to public addresses
  only — never loopback, private, link-local or the tailnet), pins the
  connection to the checked addresses (`GuardedAdapter` for `requests`,
  `CURLOPT_RESOLVE` plus a peer check for curl), follows redirects itself
  (never re-sending a POST body on 307/308), and caps a non-streamed body
  (`max_body_bytes`). Give a curl session `trust_env=False` and
  `PROTOCOLS_STR` / `REDIR_PROTOCOLS_STR` = `"http,https"`, and keep one session
  per trust domain (a member login must not ride along to another site).
- **Never parse a PDF yourself.** The core opens every file in
  `pdfs.sandbox` — a child process with memory, CPU, file-size and time limits
  — and rewrites a fetched file without its active content before keeping it.
- **Mirror pages:** set `PdfCandidate.follow_anchors=False` so the landing hop
  follows only the page's viewer element, not its advertising links.
- **Remote text:** anything a server said that you put in an exception message
  or a result passes through `core.url_safety.clean_remote_text` (control and
  bidi characters out, bounded). The attempts ledger applies it again.

A `pdf_source` plugin's connectivity test should run the real path: build a
`PaperRef` for a well-known paper, take each address's candidate from the
plugin's own sources and pass it to `alma.application.pdfs.download.download_candidate`,
discarding the file. Return `results` rows `{source, address, state, severity}`
(`severity` from `lib/severity`: `ok` / `warning` / `critical`); Settings lists
them under the test button. A home page that loads proves nothing about a
walled paper page.

If both directions use the same external API, they must share one transport and
credential owner.

## Register and migrate

Import the package's manifest in `alma.plugins.registry` and add it once to
`PLUGINS`. Add `plugins.<id>.enabled` to `DEFAULT_SETTINGS`, advance the settings
schema, and write a forward migration.

**A plugin ships switched off, and no migration turns one on.** Saved
credentials are not consent: activation is a thing the reader does in
Settings → Plugins, never something the code infers. `is_enabled()` falls back
to `False`, so a plugin whose activation key is not in `DEFAULT_SETTINGS` yet is
inert rather than fatal — but add the key anyway, because
`validate_settings_schema` checks every key the schema declares, and
`tests/test_channel_registry.py` fails if a registered plugin has none. An
integration an add-on brings declares its key in that add-on's `settings_defaults`
instead, and needs no settings migration.

## Add-ons

An integration adapts one outside service. An add-on is a whole optional feature:
its routes, jobs, tables, settings and page. Alerts is one. An add-on may also
bring its own integration: Email did, inside Alerts, and is kept on the branch
`feature/email-addon` to return as an add-on. The Auto tagger has no page. The test for what belongs in core is mechanical (D27): delete the
folder and Feed, Discovery, Authors and Library still work.

One add-on is one folder, `src/alma/addons/<id>/`, whose `__init__.py` declares
`ADDON = AddOn(...)` from `alma.core.addons`, plus one string in `ADDON_MODULES`.
That string is the only place core names it. Core never imports `alma.addons`;
an add-on may import core. The manifest file stays light, because core reaches it
while still importing: routes, jobs and hooks sit behind lazy callables.

An add-on may also live outside this repository, for a feature you keep to
yourself. Install its package next to ALMa (in a Docker image built `FROM` the
official one, for example) and name it in `ALMA_EXTRA_ADDONS`, a comma-separated
list of import paths. It behaves like any other add-on. A name that is not
installed stops the start.

| You declare | What core does with it |
|---|---|
| `default_enabled`, `has_user_data` | Startup writes a missing `plugins.<id>.enabled` once, as `default_enabled or has_user_data(conn)`. A key that exists is never changed. |
| `requires` | The switch refuses, in both directions, while a dependency is off or a dependent is on. |
| `routers` | Always mounted, behind a gate that answers 404 while off. `/openapi.json` keeps listing them. |
| `jobs`, `job_policies` | Registered while on, removed while off. A tick already dispatched checks the switch first; a job already running finishes. |
| `ddl`, `tables`, `schema_version`, `migrations` | Created on first enable by `ensure_schema`, never by core bootstrap. The version is the `discovery_settings` row `addon.<id>.schema_version`. A newer stored version blocks that add-on alone. |
| `paper_tables` | Core's merge and purge passes follow these rows while the add-on is off too. |
| `core_rows` | Rows it owns inside a core table, as `CoreRows(label, table, where, params)`. The Remove dialog names them, and Remove deletes exactly them. |
| `on_remove`, `disable_warning` | Core state to correct inside Remove's write unit, and what switching off costs right now. A warning makes Settings confirm first. |
| `on_tag_merged` | Runs inside a tag merge's write unit, on or off, while its tables exist. An error rolls the merge back. |
| `settings_defaults`, `secret_keys`, `file_roots` | What Remove deletes. File roots must sit inside the data directory. |
| `plugins` | Integrations that exist only while the add-on is on. |
| `home_counts`, `home_pills`, `health_checks`, `nav_badge` | Read by Home, Health and the sidebar. A hook that raises costs its own entry, never the surface. |

Frontend: a folder `frontend/src/addons/<id>/` with an `index.ts` manifest. A
build-time glob finds it, so deleting the folder cannot break the build. Add-on
pages lazy-load, and a disabled page's chunk is never fetched. An add-on with no
page fills a slot in a core page instead: core renders `<AddonSlot name="…" />`,
which names the place and never the add-on, and the manifest's `slots` map that
name to a lazy part. A part suspends inside the slot. An add-on with nothing to
show needs no folder; provider settings arrive as data in `/ai/status`.

Disable keeps everything. Remove is separate: it needs the add-on off, refuses
while one of its jobs is active, takes a database backup, then drops its tables
and deletes its `core_rows`, files, settings and credentials. Papers are never
touched.

Three checks hold the boundary: `tests/test_addons_boundary.py` (no core import,
no add-on table named in core, and the app driven with the import blocked), and
`scripts/test_local.py full`, which deletes each folder from a copy, then runs
and builds that copy.

## What "off" means

Off is enforced by `PluginManifest` itself, not by the call sites, so the next
caller cannot forget it (the old `POST /plugins/{id}/test` did, and a
deactivated Slack posted real messages for it). While a plugin is off:

- `inbound_channel()` returns `None` — quietly. Off is absence, not a fault, so
  nothing is logged; a factory that *raises* still leaves a warning.
- `send_alert()` and `test_connection()` raise `PluginDisabledError`; the check
  route (`POST /settings/connections/{id}/check`) answers **409** before it
  ever reaches the transport.
- `enabled_delivery_plugins()` and `can_deliver_alerts()` exclude it.

What a disabled plugin still does, deliberately: describe itself, keep its
configuration (deactivating never deletes credentials), and report its
`status()` — that is what lets Settings, Health and the Alerts channel picker
say "set up, but off". A `status_factory` is therefore held to a contract:
**local, cheap, side-effect-free** — read settings and secrets, build no
transport, open no socket, import no network library (`tests/
test_plugin_activation_gate.py` asserts that listing plugins does not load
`slack_sdk`). Anything that probes the outside world belongs in
`connection_tester`.

Add the integration's Settings icon only if a specific icon exists; the generic
icon already works. Alert delivery choices and schema fields are discovered
from `/api/v1/plugins`, so no service-specific form or route is added.

## Required tests

- registry identity and declared capabilities;
- generated schema equals the validating model and forbids extra fields;
- activate → deactivate retains config;
- it is off in a fresh profile, and has an activation key;
- inactive adapters neither send, poll, nor accept a connection test (409);
- secret reads are masked and plaintext never enters settings;
- transport callback uses the service's one client;
- inbound idempotency and acknowledgement, when `receive` is declared;
- a replayed PDF fetch per source (the `tests/_cassette.py` layer, with a real
  PDF from `tests/_pdf_fixtures.py`), when `pdf_source` is declared;
- connectivity action dispatches through the generic manifest route.

Run the backend suite, frontend typecheck/tests/build, and strict MkDocs build.
