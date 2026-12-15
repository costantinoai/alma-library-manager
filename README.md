# ALMa — **A**nother **L**ibrary **Ma**nager

A personal academic literature monitor that runs on your own machine.
ALMa watches [OpenAlex](https://openalex.org/) and Semantic Scholar for
new work from the authors and topics you follow, builds a local SQLite
library of the papers you save, and uses SPECTER2 embeddings to surface
related work you haven't seen yet. Your reading list stays on your own
machine.

> **Early preview.** Every surface works end-to-end, and first launch
> walks you through setup with a guided tour. Expect rough edges at the
> margins; public testing welcome. See the
> [latest release](https://github.com/costantinoai/alma-library-manager/releases/latest)
> for the current version.

**Full documentation:** <https://costantinoai.github.io/alma-library-manager/>

## The surfaces

The sidebar has three groups: **Explore** what is new, **Manage** what you
keep, **Control** how it runs.

**Explore**

- **Home** — the daily brief. What arrived since midnight, and what is waiting
  in your Inbox and reading list.
- **Feed** — a chronological inbox of new publications from the authors,
  topics, venues and queries you monitor.
- **Discovery** — papers related to your library that the Feed never saw,
  ranked by one auditable scorer. Every suggestion can show you exactly
  what made its score.

**Manage**

- **Authors** — the researchers you track, their identities merged and
  deduplicated, plus suggested authors whose work overlaps with yours.
- **Library** — every paper you've saved, with notes, ratings, tags,
  collections and a reading list; **Analytics** inside it charts how the
  library is spread across years, topics and journals.

**Control**

- **Health** — what the background jobs are doing, what is missing, and
  one-click repairs for the gaps.
- **Settings** — connections, add-ons, ranking weights, AI provider,
  scheduling.

**Add-ons**

Optional features you switch on in **Settings → Add-ons**. The surfaces
above work without them. Today that is **Alerts**, scheduled digests of
what matched while you were away, and the **Auto tagger**, tag
suggestions for your Library. An add-on is off until you use it.
Switching it off keeps its data; **Remove** takes a backup, then deletes
it.

**First run.** Give ALMa your ORCID and it builds the rest: your papers,
the people around them, a first lens and a first round of Discovery
(2.5 min, waits sped up).

https://github.com/user-attachments/assets/b61e57f9-1c9b-4256-bcf0-7fb7d3412bd9

**Feed.** A chronological inbox of new papers from the authors, queries
and journals you monitor, with the reason each one is there.

https://github.com/user-attachments/assets/d9e5f551-2c5d-4327-9892-25235fef59d3

**Discovery.** Papers you don't have yet, found through a lens on your
library and ranked by one scorer you can open.

https://github.com/user-attachments/assets/a5824d25-bcb7-461a-ac4d-6a1192addd7a

**Authors.** The people behind your library: who to follow next, with
the evidence, and identity checks for the ones you follow.

https://github.com/user-attachments/assets/c7c10267-eb46-43ae-9dc4-b844f835c329

<p align="center">
  <img src="docs/screenshots/desktop-home.png" alt="Home" width="49%">
  <img src="docs/screenshots/desktop-feed.png" alt="Feed" width="49%">
</p>
<p align="center">
  <img src="docs/screenshots/desktop-discovery.png" alt="Discovery" width="49%">
  <img src="docs/screenshots/desktop-library.png" alt="Library" width="49%">
</p>

## How ranking works

One ranker scores every paper, on every page, so a score means the same
thing wherever you see it. It weighs ten independent **families**:
semantic similarity, topic overlap, retrieval agreement, authors,
terminology, recency, citation structure, your explicit feedback, your
learned preferences, and venue. A family with nothing to measure is
dropped, not counted as zero, so a paper with thin metadata is judged on
what is known about it.

Click **Why** on any paper to see the breakdown. The rows add up to the
score beside them, and each one expands to the raw measurements
underneath. You can retune the weights in
**Settings → Discovery weights**. See
[scoring formulas](docs/reference/scoring.md) for the arithmetic.

## Why ALMa

ALMa covers three jobs: **keeping** the papers that matter, **watching**
for new work from the people and topics you care about, and **finding**
adjacent papers you don't yet know exist. These usually live in separate
tools: Zotero for the first, scattered journal alerts for the second,
Connected Papers or Semantic Scholar for the third.

They also need each other. A recommender ranks better when it knows which
papers you kept and which you disliked, and a watcher can up-weight
authors that keep showing up in your saved work. ALMa puts all three on
one local database: the library trains discovery, the monitors fill the
feed, and discovery suggests what to monitor next.

Read the full [vision & philosophy](docs/vision.md) for the design
principles and the lifecycle model the whole UI is built around.

## Browser connector (Firefox)

Save the paper open in your browser straight into ALMa, like the Zotero
connector. Grab the signed `.xpi` from the
[latest release](https://github.com/costantinoai/alma-library-manager/releases/latest)
and install it via `about:addons` → **Install Add-on From File…**. Full
guide: [browser connector](docs/user-guide/browser-connector.md).

## Quick start

**One line, any OS.** The installer checks Docker, auto-detects your
hardware (NVIDIA GPU or CPU, including a Raspberry Pi) to pick the right
image, and starts ALMa with named Docker volumes so your library
survives upgrades. **Prerequisite:**
[Docker](https://docs.docker.com/get-docker/) installed and running.

**Linux / macOS**

```bash
curl -sSL https://raw.githubusercontent.com/costantinoai/alma-library-manager/main/setup.sh | bash
```

**Windows (PowerShell)**

```powershell
irm https://raw.githubusercontent.com/costantinoai/alma-library-manager/main/setup.ps1 | iex
```

Then open <http://localhost:8000>. To update later, re-run the same
command. The installer pulls the new image first and keeps your settings in
`~/alma-docker/.env`. Your data lives in named volumes, so nothing is lost.
Upgrades migrate the database forward only, so
[take a backup](docs/operations/backups.md) first.

> **More options:** running the same `docker-compose.yml` by hand, the two
> image flavors (`:stable` / `:stable-gpu`), Watchtower,
> and exposing ALMa on your LAN are all covered in the
> [Docker guide](docs/getting-started/docker.md). ALMa has no login: keep
> it on loopback or a private network, and
> [never expose it to the open internet](docs/operations/deployment.md).
> For a
> [bare-metal Python install](docs/getting-started/installation.md)
> (development only, not recommended for everyday use), see the
> installation docs.

## First use

ALMa is empty on first launch and opens a guided tour that walks you
through the same three steps:

1. **Add your OpenAlex API key.** OpenAlex requires a free key (no
   signup beyond an email; ~30s at
   [openalex.org/settings/api](https://openalex.org/settings/api)).
   Paste it into **Settings → Connections** and save. A
   [Semantic Scholar key](https://www.semanticscholar.org/product/api)
   is recommended too, because it keeps Discovery off the shared
   rate-limit pool.
2. **Follow a few authors.** Open **Authors** and add three to five
   researchers by name (an ORCID or OpenAlex ID also works). Each follow
   kicks off a background backfill of their recent papers, which you can
   watch under **Activity**.
3. **Wait one refresh.** Once the backfills finish, the **Feed** surfaces
   new papers and **Discovery** recommends related work. Save, like, or
   dislike as you go to teach the ranker what you care about. **Home**
   shows you what arrived while you were away.

Optional: import a BibTeX file or Zotero library from **Library →
Imports** for much better Discovery seed material from day one.

Full walkthrough: [first-run checklist](docs/getting-started/first-run.md).

## Configuration

Most settings, such as Discovery weights, monitor terms and AI provider,
live in the database and are tuned from the **Settings** page. The `.env` file holds
secrets (API keys, Slack tokens) and a few deployment knobs. The full
reference is in
[docs/reference/configuration.md](docs/reference/configuration.md), and
[backups](docs/operations/backups.md) covers keeping your library safe.

## License

Licensed under [PolyForm Noncommercial 1.0.0](https://polyformproject.org/licenses/noncommercial/1.0.0/),
a source-available license. Personal use, academic research, hobby
projects, and use by nonprofits or educational institutions are all
permitted; commercial use is not. Attribution (the `LICENSE` file and
copyright notice) must be preserved in copies and derivative works. See
[LICENSE](LICENSE) for the full text.

## Author

**Andrea Ivan Costantino** · [github.com/costantinoai](https://github.com/costantinoai)
