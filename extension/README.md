# ALMa Connector (Firefox)

Save the paper open in your browser straight into ALMa — like the Zotero
connector, for your personal ALMa library.

Click the toolbar button on any paper page and a popup shows what was
detected (title, DOI/arXiv, authors). **Add** (3★) saves it, to the
destination you pick (Library or Reading list). **Like** (4★) and **Love**
(5★) only rate it: the paper stays out of your Library, and the button says
so. Nothing is written until you press the button (Cancel closes). The
connector sends the identifier to your local ALMa, which resolves full
metadata via OpenAlex and saves the paper.

An optional **Collection** picker files the paper into one of your ALMa
collections at save time (or creates a new one by name). Options the paper
is already filed in are marked. When the connected ALMa is too old to expose
`/extension/collections`, the popup says so in place of the picker. Undo
reverses the filing too — but only memberships that save created.

If the paper is **already in your Library / Reading list**, the card shows
a clear ribbon with its current rating (plus an **Open** link straight to
the paper in ALMa) and the button becomes **Update**. Right after saving,
an **Undo** button reverses it — on the server that performed the save,
even if you switch the connection pill afterwards.

Small conveniences: the DOI / arXiv badges are **click-to-copy**, and
**Enter** triggers Save.

The toolbar icon shows a **green dot** when the current page looks like a
savable paper (URL-level detection — arXiv, DOI-in-URL, `/doi/…`,
preprints, DOI-bearing PDFs), so you can tell before clicking.

## How paper identification works

Mirrors how Zotero finds a paper, in priority order:

1. **Embedded citation metadata** — Highwire (`citation_*`), Dublin Core
   (`dc.*`), PRISM (`prism.*`), bepress, EPrints, Open Graph. Covers most
   publisher landing pages (Nature, Science, ACM, IEEE, Springer, Wiley,
   PLOS, …).
2. **Identifier in the page URL** — `doi.org/10.x`, `/doi/10.x`,
   `arxiv.org/abs/…` and `…/pdf/…`.
3. **DOI in `doi.org` links or visible page text**.
4. **PDFs** — arXiv/publisher PDF URLs resolve from the URL; for other
   PDFs the connector scans the PDF bytes for a DOI in XMP metadata or
   text.

The DOI is the high-value output: ALMa resolves it to canonical metadata,
so a perfect scrape isn't needed — just the identifier. Scraped
title/authors/year are the fallback for DOI-less pages.

The connector talks to ALMa's `/api/v1/extension/*` endpoints (ALMa
≥ the build that added them).

## Install (for users)

1. From the [latest ALMa release](https://github.com/costantinoai/alma-library-manager/releases/latest),
   download **`alma-connector-<version>.xpi`**. The connector has its own
   version number, so it differs from ALMa's.
2. Open it in Firefox — drag onto `about:addons`, or `about:addons` → ⚙ →
   **Install Add-on From File…**. It's signed by Mozilla, so it installs
   **permanently**.
3. Start ALMa, open a paper page, click the **ALMa** toolbar button.

From version 1.0.0 on, Firefox updates the connector by itself. An older one
needs the current `.xpi` installed once by hand. (When you open ALMa it shows a
toast **only if the connector and ALMa no longer speak the same save format** —
i.e. one of them needs updating; an installed, compatible connector stays
silent.) That's all most people need — there's nothing to build.

## Develop it (contributors)

Load the source as a temporary add-on: **`about:debugging`** → **This
Firefox** → **Load Temporary Add-on…** → pick `extension/manifest.json`.
It's removed on restart; use the signed release for a permanent install.

## How releases work (maintainer)

The connector has its **own version**, in `manifest.json`, separate from
ALMa's. Every ALMa release carries a signed `.xpi`, but a new one is signed
only when the connector changed:

| Since the previous release | What `scripts/release.sh` does |
|---|---|
| No shipped file changed | attaches the previous release's signed `.xpi` again |
| Changed, version raised | signs it, attaches it, and offers it to installed connectors |
| Changed, version not raised | stops before writing anything |

So **when you change the connector, raise `version` in `manifest.json`** once
before the next release. `test/`, `README.md`, `package.json` and `release.sh`
are not shipped and do not count as a change.

**Automatic updates.** `update_url` in the manifest points Firefox at
`docs/connector/updates.json`, which GitHub Pages serves. The release writes
that file when it signs a new connector; do not edit it by hand, and never move
its address: installed connectors keep asking there.

**Raising the save contract** (`CONNECTOR_API_VERSION` in the backend and the
number in `lib/contract.js` here, always together): the new connector reaches
every user by itself, also those who have not updated ALMa yet. Keep it able to
save to the previous ALMa.

One-time setup (kept out of the repo):

- A free **AMO API key** (addons.mozilla.org → Developer Hub → Manage API
  Keys), stored in **`~/.config/alma/amo.env`** (`chmod 600`):
  ```bash
  export AMO_JWT_ISSUER=...
  export AMO_JWT_SECRET=...
  ```
- **`gh`** (GitHub CLI), authenticated once: `gh auth login`.

Then a release is **one explicit command** (this replaced the old
per-clone pre-push hook, which failed silent-open when not installed):

```bash
# 1. write the notes first — they become the GitHub release body
$EDITOR docs/releases/v0.22.0.md
# 2. cut the release (preflight → tests → bump → tag → connector → push → publish)
scripts/release.sh 0.22.0
```

The script signs a changed connector **from `git archive` of the tag** (never
the working tree), is resumable after a partial failure (AMO signs each
version exactly once, so re-runs reuse the signed artifact), and pins the
`web-ext` toolchain version. The AMO key is only ever read from
`~/.config/alma/amo.env` — no CI or repository secrets exist. Deploy the
published image afterwards with `scripts/deploy-prod.sh <version>`.

A fix in the connector alone ships with the next ALMa patch release.

## Choosing a server

The connection pill (top-right of the popup) shows the active instance
with a live status dot. **Click it** to pick a server — no typing.

The connector auto-probes the standard local ports (`:8000` Docker,
`:8001` dev) and offers any that are running (tagged **DETECTED**). The
active server stays the one you selected, also when it is offline: a save
made then is queued for that instance, never sent to another ALMa that
happens to be up. When ALMa answers but refuses the API key, the popup says
that, not "is ALMa running?". When ALMa and the connector do not speak the
same save contract, only **Add** is offered and the popup says which of the
two to update.

The gear opens an in-popup **Servers** panel (also at `about:addons` →
Preferences) to make a server active, **Add** a detected one, **Add a
server** by URL (with an optional `API_KEY` sent as `X-API-Key`; non-local
hosts prompt for permission once), **Remove**, or **Recheck**. Stored
locally in your browser. On a server you added, the connector also announces
itself to the ALMa web app served there, as it does on the local ports, so
ALMa can tell you when one of the two needs an update.

The same panel shows the **Offline queue**: captures saved while their
target ALMa was down, each bound to the intended instance. You can
**Sync now**, discard individual captures, and see held captures with the
reason: "different DB" (the address now serves another database, or an
ALMa too old to say which database it is) and
"refused" (ALMa answered that the capture can never be saved as it is, so
it is not sent again). Queued work is never an invisible background state.

## Tests

- **Identification, offline queue and settings** (no browser needed):
  `npm test` here runs the three `test/*.test.js` files. The backend
  suite runs them too (`tests/test_connector_release.py`), so a release
  cannot ship a connector that fails them.
- **The popup, driven in a browser engine**: `npm run e2e:connector` in
  `frontend/` opens the real `popup.html` with a stand-in for the browser
  API and for ALMa's answers (`test/mock-browser.js`), and checks what it
  shows when ALMa is up, slow, down, older than the connector, refuses
  the API key or refuses the save, and what the Servers panel does when a
  server is added. It needs no running ALMa and writes screenshots to
  `$SHOTS_DIR`: look at them.
- **Backend endpoint**: `tests/test_extension_save.py` in the repo root
  (run with the project's test env).

## Known limitations / future work

- **PDF text in compressed streams** isn't scanned — only XMP metadata
  and uncompressed text. Bundling `pdf.js` would cover the rest (future).
- **Local `file://` PDFs** need Firefox's "Access your data for files"
  toggle for the add-on; http(s) PDFs work out of the box.
- **Chrome/Edge**: the code uses the `browser`/`chrome` shim and MV3, so
  it should port with minor manifest tweaks, but it's only verified on
  Firefox.

## Files

```
extension/
  manifest.json      MV3 manifest (action popup; activeTab, alarms, scripting,
                       storage, tabs)
  popup.html/.css/.js  the toolbar popup (detect → choose → save + Servers panel)
  options.html/.css/.js  full-window server manager (about:addons → Preferences)
  background.js      toolbar green-dot badge (URL-level paper detection per tab)
                       and the periodic drain of the offline queue
  content.js         announces the connector to the ALMa web app at startup
                       (stamps version + save-contract on the page for detection)
  lib/contract.js    the save-contract number (read by popup.js and content.js)
  lib/dom.js         DOM helpers shared by the popup and the server manager
  lib/extract.js     paper-identification logic (page + PDF) — shared, testable
  lib/settings.js    saved servers, the handshake, permissions, and the one
                       function that sends a request to ALMa (shared)
  lib/outbox.js      the offline queue and its instance-checked delivery
  lib/servers-ui.js  server-manager component used by popup panel + options (shared)
  icons/alma.svg     toolbar / add-on icon
  release.sh         the connector's part of a release (plan, sign, offer)
  test/extract.test.js     Node tests for extract.js
  test/outbox.test.js      Node tests for outbox.js
  test/settings.test.js    Node tests for settings.js
  test/mock-browser.js     stand-in for the browser API and ALMa, used by
                             frontend/e2e/connector-popup.spec.mjs, which
                             drives the real popup.html
```
