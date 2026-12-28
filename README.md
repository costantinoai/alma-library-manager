# ALMa — **A**nother **L**ibrary **Ma**nager

**Keep up with research. Curate your library. Discover what to read next.**

[![Latest release](https://img.shields.io/github/v/release/costantinoai/alma-library-manager?label=release)](https://github.com/costantinoai/alma-library-manager/releases/latest)
[![License: PolyForm Noncommercial](https://img.shields.io/badge/license-PolyForm%20Noncommercial-blue)](LICENSE)
[![Docker](https://img.shields.io/badge/Docker-ready-2496ED?logo=docker&logoColor=white)](docs/getting-started/docker.md)

ALMa is your personal, self-hosted research companion. It keeps an eye on the academic literature you care about, brings new papers into a single Feed, and helps you discover connections you might otherwise miss.

Follow the researchers, topics and journals that matter to you. Save interesting papers to your Library. Discover related work as your Library grows — all while keeping your reading list and library on your own machine.

**[Quick start](#quick-start) · [See it in action](#see-alma-in-action) · [Documentation](https://costantinoai.github.io/alma-library-manager/) · [Latest release](https://github.com/costantinoai/alma-library-manager/releases/latest)**

https://github.com/user-attachments/assets/29675940-53a9-47a4-a4f6-80aa1c34254f

> [!NOTE]
> **ALMa is in early preview!** The main workflows work end to end, and a guided tour helps you get started. There are still some rough edges. Feedback and hands-on testing are very welcome.

<p align="center">
  <img src="docs/screenshots/desktop-home.png" alt="ALMa Home dashboard showing recent arrivals and reading activity" width="100%">
</p>

## Why ALMa?

Keeping up with research often means juggling a reference manager, journal alerts, author notifications and discovery tools. They each do something useful, but they rarely know what the others know.

ALMa brings three complementary activities together:

| | What you do | What ALMa does |
| --- | --- | --- |
| 📡 | **Follow** | Watches authors, topics, journals and search queries, then brings new publications into your Feed. |
| 📚 | **Curate** | Gives you a personal Library to save, organize, annotate and rate papers. |
| 🧭 | **Discover** | Uses your Library and feedback to recommend related work beyond your existing monitors. |

The nice part? These activities reinforce each other. Your Library informs Discovery, your monitors populate the Feed, and Discovery helps you find new researchers worth following.

No mystery scores, either: you can inspect why a paper was recommended and adjust how recommendations are ranked.

[More about the vision and philosophy →](docs/vision.md)

## See ALMa in action

<p align="center">
  <img src="docs/screenshots/desktop-feed.png" alt="Feed with new publications from monitored sources" width="49%">
  <img src="docs/screenshots/desktop-discovery.png" alt="Discovery with ranked paper recommendations" width="49%">
</p>
<p align="center"><sub>Feed (left) keeps you up to date; Discovery (right) helps you look beyond what you already follow.</sub></p>

Want a closer look? Expand any of these short walkthroughs.

<details>
<summary><strong>First run — from ORCID to your first recommendations (2.5 min)</strong></summary>

Give ALMa your ORCID to bootstrap your Library, find researchers around your work, create an initial Discovery lens and generate your first recommendations. Waiting times are sped up in the video.

https://github.com/user-attachments/assets/b61e57f9-1c9b-4256-bcf0-7fb7d3412bd9

</details>

<details>
<summary><strong>Feed — see what's new</strong></summary>

A chronological inbox of publications from the authors, queries and journals you monitor, with an explanation of why each paper appeared.

https://github.com/user-attachments/assets/d9e5f551-2c5d-4327-9892-25235fef59d3

</details>

<details>
<summary><strong>Discovery — find your next interesting paper</strong></summary>

Explore papers you haven't saved yet through a lens on your Library. Open the scoring breakdown to see why a recommendation is relevant to you.

https://github.com/user-attachments/assets/a5824d25-bcb7-461a-ac4d-6a1192addd7a

</details>

<details>
<summary><strong>Authors — meet the people behind the papers</strong></summary>

Find researchers whose work overlaps with yours, inspect the evidence behind suggestions, and check the identities of authors you already follow.

https://github.com/user-attachments/assets/c7c10267-eb46-43ae-9dc4-b844f835c329

</details>

<details>
<summary><strong>Library — a place for everything worth keeping</strong></summary>

<p align="center">
  <img src="docs/screenshots/desktop-library.png" alt="Personal Library with saved academic papers" width="100%">
</p>

</details>

## Quick start

You only need [Docker](https://docs.docker.com/get-docker/) installed and running. ALMa's installer detects your hardware and selects the appropriate CPU or NVIDIA GPU image (including CPU support for Raspberry Pi).

**1. Install ALMa**

Linux / macOS:

```bash
curl -sSL https://raw.githubusercontent.com/costantinoai/alma-library-manager/main/setup.sh | bash
```

Windows (PowerShell):

```powershell
irm https://raw.githubusercontent.com/costantinoai/alma-library-manager/main/setup.ps1 | iex
```

Prefer to review the installer before running it? See [`setup.sh`](setup.sh) or [`setup.ps1`](setup.ps1).

**2. Open ALMa**

Visit **[http://localhost:8000](http://localhost:8000)** in your browser. The guided tour will help you configure your new library.

> [!WARNING]
> ALMa is designed for personal use and does not have login or authentication. Keep it on localhost or a trusted private network. [Never expose it directly to the public internet.](docs/operations/deployment.md)

<details>
<summary><strong>Other installation options</strong></summary>

- Run [`docker-compose.yml`](docker-compose.yml) manually.
- Choose between the `:stable` (CPU) and `:stable-gpu` (NVIDIA GPU) images.
- Configure Watchtower or access ALMa from your private LAN.
- Install directly with Python for development (not recommended for everyday use).

See the [Docker guide](docs/getting-started/docker.md) or [development installation guide](docs/getting-started/installation.md).

</details>

<details>
<summary><strong>Updating and keeping your data safe</strong></summary>

Run the same installer command again to update ALMa. It pulls the new image before replacing the running container.

Your library persists in named Docker volumes, and deployment settings are kept in `~/alma-docker/.env`.

Database migrations are forward-only, so [back up your library](docs/operations/backups.md) before upgrading.

</details>

## Your first few minutes

You don't need a perfectly organized library to get going. Start small and let ALMa grow with your research interests.

1. **Connect your sources.** Get a free [OpenAlex API key](https://openalex.org/settings/api) and add it under **Settings → Connections**. A [Semantic Scholar API key](https://www.semanticscholar.org/product/api) is recommended to avoid relying on the shared rate-limit pool for Discovery.
2. **Follow a few researchers.** Add three to five authors by name, ORCID or OpenAlex ID under **Authors**. ALMa fetches their recent publications in the background; you can see progress under **Activity**.
3. **Explore and make it yours.** Once the initial fetches finish and the Feed refreshes, browse your Feed and Discovery recommendations. Save, like or dislike papers to help shape future rankings.

> [!TIP]
> Already have a Zotero library, a BibTeX file or an ORCID profile? Use the ORCID onboarding flow or **Library → Imports** for BibTeX and Zotero. Giving ALMa some existing papers makes Discovery more useful from day one.

[Full first-run walkthrough →](docs/getting-started/first-run.md)

## What's inside?

ALMa's sidebar follows three simple ideas: **Explore** what's new, **Manage** what you keep, and **Control** how everything runs.

| Area | Page | What it's for |
| --- | --- | --- |
| Explore | **Home** | Your daily brief: recent arrivals, Inbox and reading list. |
| | **Feed** | A chronological stream of new publications matching your monitors. |
| | **Discovery** | Personalized recommendations beyond your monitored sources, with explainable scores. |
| Manage | **Authors** | Follow researchers, merge duplicate identities and discover related authors. |
| | **Library** | Saved papers, notes, ratings, tags, collections and your reading list. Includes Analytics for years, topics and journals. |
| Control | **Health** | Background activity, missing data and one-click repairs. |
| | **Settings** | Connections, optional add-ons, ranking weights, AI provider settings and schedules. |

<details>
<summary><strong>Optional add-ons</strong></summary>

Enable extra features from **Settings → Add-ons** whenever you need them:

- **Alerts** — receive scheduled digests of papers that matched your monitors while you were away.
- **Auto tagger** — get suggested tags for the papers in your Library.

Add-ons are off by default. Disabling one retains its data; removing it creates a backup before deleting that data. The core ALMa workflows don't depend on add-ons.

</details>

<details>
<summary><strong>Firefox browser connector</strong></summary>

Found a paper while browsing? Save it directly to ALMa with the Firefox connector, much like the Zotero connector.

1. Download the signed `.xpi` from the [latest release](https://github.com/costantinoai/alma-library-manager/releases/latest).
2. Open `about:addons` in Firefox.
3. Select **Install Add-on From File…** and choose the downloaded file. Later versions install by themselves.

[Browser connector guide →](docs/user-guide/browser-connector.md)

</details>

## Recommendations you can actually understand

ALMa uses local SPECTER2 embeddings alongside other signals to rank papers. The same scoring system is used throughout the application, so a score has a consistent meaning wherever it appears.

Curious why something was recommended? Click **Why** on a paper to inspect how its score was built, right down to the underlying measurements. You can also adjust the weighting in **Settings → Discovery weights**.

<details>
<summary><strong>Under the hood: the ten ranking signal families</strong></summary>

The ranker combines ten independent signal families:

| | | |
| --- | --- | --- |
| Semantic similarity | Topic overlap | Retrieval agreement |
| Authors | Terminology | Recency |
| Citation structure | Explicit feedback | Learned preferences |
| Venue | | |

If a family has no usable data for a paper, it is excluded rather than assigned a zero. This avoids treating missing metadata as evidence of irrelevance.

The contributions shown in the **Why** panel add up to the displayed score. Each contribution can be expanded to inspect its measurements.

[Read the scoring formulas →](docs/reference/scoring.md)

</details>

## Local by design

ALMa is a single-user application built with FastAPI, React, SQLite and local SPECTER2 embeddings. Docker is the recommended way to run it.

Your library and reading list are stored locally. ALMa connects to external academic data sources, including [OpenAlex](https://openalex.org/) and [Semantic Scholar](https://www.semanticscholar.org/), to retrieve publications and support Discovery. Local storage does not mean the app is fully offline.

<details>
<summary><strong>Configuration and deployment</strong></summary>

Most application preferences, including ranking weights, monitors and AI provider settings, are stored in the database and managed through the Settings page. The `.env` file holds secrets such as API keys and Slack tokens, along with deployment options.

- [Configuration reference](docs/reference/configuration.md)
- [Deployment and network access](docs/operations/deployment.md)
- [Backups and recovery](docs/operations/backups.md)

</details>

## Documentation

The [full documentation site](https://costantinoai.github.io/alma-library-manager/) goes into more detail about using, configuring and running ALMa.

| I want to… | Start here |
| --- | --- |
| Get up and running | [Docker guide](docs/getting-started/docker.md) · [First-run checklist](docs/getting-started/first-run.md) |
| Understand the design | [Vision & philosophy](docs/vision.md) |
| Understand recommendations | [Scoring formulas](docs/reference/scoring.md) |
| Save papers from my browser | [Browser connector](docs/user-guide/browser-connector.md) |
| Customize my installation | [Configuration](docs/reference/configuration.md) · [Deployment](docs/operations/deployment.md) |
| Protect my library | [Backups](docs/operations/backups.md) |

## Feedback & contributions

ALMa is still growing, and real-world research workflows are a great way to learn what works and what could be better.

If you try it, I'd love to hear what you think. Found a bug, hit a confusing step, or have an idea for a feature? [Open an issue](https://github.com/costantinoai/alma-library-manager/issues) and tell me about it.

If ALMa is useful to you, a GitHub star is always appreciated!

## License

ALMa is **source-available** under the [PolyForm Noncommercial 1.0.0 license](https://polyformproject.org/licenses/noncommercial/1.0.0/).

Personal use, academic research, hobby projects and use by nonprofits or educational institutions are permitted under the license. Commercial use is not permitted. Copies and derivative works must retain the required license and copyright notices.

See [LICENSE](LICENSE) for the full terms.

---

Created by **[Andrea Ivan Costantino](https://github.com/costantinoai)**.
