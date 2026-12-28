# Evaluating settings

`scripts/eval_settings.py` answers one question with numbers: does a change of
settings make ranking and Discovery better or worse on your own data? Use it
before changing a default or a weight.

## What it measures

Each **variant** runs in its own process on its own fresh copy of a database
backup, offline (`ALMA_DISABLE_NETWORK=1`). Nothing is written to the
backup.

| Question | How | Read it as |
|---|---|---|
| Ranking quality (Feed and Discovery share one scorer) | The outcome evaluation replays your verdicts on a temporal holdout: do papers you kept outrank a random corpus sample, and the papers you rejected? Reported for the weights the variant has stored and for the built-in defaults. | AUC with a 95% bootstrap interval. 0.5 is a coin flip. Two variants differ only where their intervals do not overlap. **Conditional on what ALMa showed**: kept, rejected and the corpus all come from ALMa's own selection, so these numbers never decide a setting alone. |
| Discovery quality | Library papers you found **without** ALMa (imports, onboarding, the browser extension, manual and phone adds) are hidden in folds, most recent first. Every trace of your verdict on them is removed from the copy: Library status, rating, reading state, feedback events, earlier recommendations, impressions, collections and tags. Each fold is replayed as of its earliest save, so Library papers saved later and feedback from then on are hidden too. The Library lens is refreshed for real and the tool counts how many hidden works return in its top K, and how far each got (returned by a lane, staged, in the deck). With `--ground-truth references` the papers to find are instead the works your own papers cite (see [Running it](#running-it)). | Recall with a Wilson interval, mean reciprocal rank, the lane that found each paper, and a paired difference against the baseline with a bootstrap interval that resamples whole groups: import batches (one origin on one day) for Library folds, the manuscripts that cite a work for `--ground-truth references`. A difference counts only when its interval excludes 0. This is the exposure-independent measure. `--holdout-origin any` hides any Library paper instead (then conditional too). |
| Cost | Wall time of the outcome evaluation and the lens refresh, CPU and peak memory per run, heavy libraries loaded, vector coverage after transforms. | Compare variants with each other on the same machine. |

## Variants file

A TOML file; the first variant is the baseline. `scripts/eval_settings.example.toml`
is an example file.

```toml
[common]                       # applies to every variant first
settings = { "ai.provider" = "local" }

[[variant]]
name = "stored"                # the baseline
description = "Weights as stored in the backup"

[[variant]]
name = "recency_010"
settings = { "weights.recency_boost" = "0.10" }

[[variant]]
name = "s2_only"
transforms = ["drop_local_vectors"]
```

- `env`: environment variables for the variant's process. `DB_PATH`, `DATA_DIR`,
  `ALMA_SETTINGS_PATH`, `ALMA_CONFIG_DIR`, `ALMA_ENV` and `ALMA_DISABLE_NETWORK`
  belong to the tool.
- `settings`: Discovery settings (`discovery_settings` keys). An unknown key is an
  error, so a typo cannot silently measure the baseline twice.
- `transforms`: named reshapes of the copy, to simulate a state the database is
  not in yet. Today: `drop_local_vectors` (ranking when only Semantic Scholar
  supplies vectors). Add one to `TRANSFORMS` in the script.

A change that is code, not a setting, is compared by running the tool once per
checkout (the report records the commit it measured).

## Running it

```bash
.venv/bin/python scripts/eval_settings.py \
  --db ~/.local/share/alma-prod-backups/<backup>/scholar.db \
  --variants my_variants.toml --out <dir> [--folds 3] [--holdout 50] [--k 50]
```

Point `--db` at a backup. A source with a non-empty `-wal` file is refused: it is
live or was not closed cleanly. Copies go to `~/.cache/alma-eval-settings/<time>/`
and are deleted after each run unless `--keep-copies`. One fold per variant costs
one lens refresh (about a minute on a laptop); the outcome evaluation runs once
per variant.

The second ground truth is the works cited in your own papers:

```bash
.venv/bin/python scripts/eval_settings.py \
  --db <backup>/scholar.db --variants my_variants.toml --out <dir> \
  --ground-truth references --owner-author <your OpenAlex author id>
```

It runs as one fold. The targets are the cited works present in the database;
your own papers and the cited works already in your Library are hidden first, so
neither a saved verdict nor a reference list points Discovery at the answer.
`--owner-author` is repeatable, for an author with more than one OpenAlex id.

Both of these hold mostly old papers, which stay in the corpus with their
citations. The third asks whether the deck finds **recent** papers:

```bash
.venv/bin/python scripts/eval_settings.py \
  --db <backup>/scholar.db --variants my_variants.toml --out <dir> \
  --ground-truth recent
```

One fold: the papers you kept from the last year are removed from the copy and
put back as new leads, known only by their text, authors, vector and reference
list, among the leads the database holds. Use a backup with a well-filled
frontier. Papers that Discovery showed you are left out, but some of the others
you met in the Feed or in Find & add, so this measure depends partly on what ALMa
showed. With some 50 papers it separates only large differences.

A run refuses a copy whose stored state may carry a hidden verdict. The
transforms `drop_preference_accumulator` and `drop_calibration` clear that state.

The report is `<out>/report.md`; `<out>/results.json` holds every run, including
the full outcome evaluation and each held-out paper's rank.

The top-K overlap in the report compares works (OpenAlex id, else DOI, else
normalised title), not row ids: a candidate the refresh adds from outside the
corpus gets a new id in every copy. The deck has no random step, so two variants
of a fold differ only by their setting.

A lens refresh that raises is a result, not a crash: the report names the
variant, the fold and the error, keeps that run's database copy for diagnosis,
and compares Discovery only on the folds that worked for every variant. (The
first real run found a refresh failure this way, fixed in v0.25.2.)

## Why the ground truth is what you found without ALMa

Outcomes on papers ALMa showed you (saves, likes, rejections) exist only for what
ALMa already chose to show. A setting picked because it scores well on them is fit
to ALMa's own selection and narrows it further. So the tool decides on papers you
found elsewhere and reports the shown-item outcomes as conditional. "Found
outside ALMa" is an explicit list of `added_from` values: `import`, `onboarding`,
`browser_extension`, `library_manual` and `slack` (`FOUND_OUTSIDE_ALMA_ORIGINS` in
the script, the one definition). Every other origin stays out: papers ALMa showed
before you saved them (Discovery, Feed, a followed author's works), papers ALMa
ranked (Find & add, `online_search`) and papers of unknown or empty origin. A new
origin stays out until it is added to the list. The works your own papers cite are the second
exposure-free ground truth (`--ground-truth references`); a set of papers you rate
blind is the next.

## Limits

- The outcome evaluation's own limits apply (see the docstring of
  `application/discovery/outcome_eval.py`): offline papers carry no retrieval
  evidence, feedback and preference read all-time events, and earlier positions
  were chosen by an earlier ranker.
- Hidden papers are hidden one fold at a time. Papers saved later than a fold's
  earliest save are hidden while that fold runs, but only its targets are looked
  for.
- Held-out recall is small-number statistics: with 150 hidden papers and a hit rate
  near 5%, the paired interval spans several points, so only large differences
  show. An interval that includes 0 means "not shown", never "equal". Before a
  result decides anything, widen the test: more `--folds`, a larger `--k`, or more
  ground truth (`--ground-truth references`). In ledger 109, 150 hidden Library
  papers and 202 cited works, paired by held-out paper, resolved differences of
  about 0.02 to 0.03. That run paired single papers; the tool now resamples
  whole groups, so those widths are not comparable with today's.
- A time setting (the Recency weight, its window) cannot show its value on this
  ground truth, only its cost: both sets are old (in ledger 109 the hidden Library
  papers had a median age of 7 years and the cited works 11), so recall always
  favours less recency. Read the deck's age mix beside the recall difference.
  The report does not print it: keep the copies (`--keep-copies`) and count the
  publication years of the top K by work.
- A transform simulates a state, but derived tables built from the removed data
  (author centroids, calibration) are not rebuilt.
