# Evaluating settings

`scripts/eval_settings.py` answers one question with numbers: does a change of
settings make ranking and Discovery better or worse on your own data? Use it
before changing a default, a weight or a compute profile.

## What it measures

Each **variant** runs in its own process on its own fresh copy of a database
backup, offline (`ALMA_DISABLE_NETWORK=1`, and `HF_HUB_OFFLINE=1` so a full
variant loads its model from the local cache only). Nothing is written to the
backup.

| Question | How | Read it as |
|---|---|---|
| Ranking quality (Feed and Discovery share one scorer) | The outcome evaluation replays your verdicts on a temporal holdout: do papers you kept outrank a random corpus sample, and the papers you rejected? Reported for the weights the variant has stored and for the built-in defaults. | AUC with a 95% bootstrap interval. 0.5 is a coin flip. Two variants differ only where their intervals do not overlap. **Conditional on what ALMa showed**: kept, rejected and the corpus all come from ALMa's own selection, so these numbers never decide a setting alone. |
| Discovery quality | Library papers you found **without** ALMa (imports, the browser extension, manual and phone adds; not the ones Discovery or Feed showed you first) are hidden in folds, most recent first: status, rating, feedback events, earlier recommendations, impressions, collections and tags are removed from the copy. The Library lens is refreshed for real and the tool counts how many hidden papers return in its top K. | Recall with a Wilson interval, mean reciprocal rank, the lane that found each paper, and a paired difference against the baseline with a bootstrap interval. A difference counts only when its interval excludes 0. This is the exposure-independent measure. `--holdout-origin any` hides any Library paper instead (then conditional too). |
| Cost | Wall time of the outcome evaluation and the lens refresh, CPU and peak memory per run, heavy libraries loaded, vector coverage after transforms. | Compare variants with each other on the same machine. |

## Variants file

A TOML file; the first variant is the baseline. `scripts/eval_settings.example.toml`
holds the light-vs-full comparison of v0.25.2.

```toml
[common]                       # applies to every variant first
settings = { "ai.provider" = "local", "ai.python_env_type" = "system" }

[[variant]]
name = "stored"                # the baseline
description = "Weights as stored in the backup"

[[variant]]
name = "recency_010"
settings = { "weights.recency_boost" = "0.10" }

[[variant]]
name = "light_s2_only"
env = { ALMA_COMPUTE_PROFILE = "light" }
transforms = ["drop_local_vectors"]
```

- `env`: environment variables for the variant's process. `DB_PATH`, `DATA_DIR`,
  `ALMA_SETTINGS_PATH`, `ALMA_CONFIG_DIR`, `ALMA_ENV`, `ALMA_DISABLE_NETWORK`,
  `HF_HUB_OFFLINE` and `TRANSFORMERS_OFFLINE` belong to the tool.
- `settings`: Discovery settings (`discovery_settings` keys). An unknown key is an
  error, so a typo cannot silently measure the baseline twice.
- `transforms`: named reshapes of the copy, to simulate a state the database is
  not in yet. Today: `drop_local_vectors` (light mode once only Semantic Scholar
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

The report is `<out>/report.md`; `<out>/results.json` holds every run, including
the full outcome evaluation and each held-out paper's rank.

A lens refresh that raises is a result, not a crash: the report names the
variant, the fold and the error, keeps that run's database copy for diagnosis,
and compares Discovery only on the folds that worked for every variant. (The
first real run found a refresh failure this way, fixed in v0.25.2.)

## Why the ground truth is what you found without ALMa

Outcomes on papers ALMa showed you (saves, likes, rejections) exist only for what
ALMa already chose to show. A setting picked because it scores well on them is fit
to ALMa's own selection and narrows it further. So the tool decides on papers you
found elsewhere and reports the shown-item outcomes as conditional. "Shown by
ALMa" means `added_from` is `discovery`, `discovery_save`, `discovery_manual` or
`feed` (`SHOWN_BY_ALMA_ORIGINS` in the script, the one definition). A paper added
through Find & add (`online_search`) counts as found outside: you chose the search,
although ALMa ranked its results. Stronger ground truth for later versions: the
references of your own papers, and a set of papers you rate blind.

## Limits

- The outcome evaluation's own limits apply (see the docstring of
  `application/discovery/outcome_eval.py`): offline papers carry no retrieval
  evidence, feedback and preference read all-time events, and earlier positions
  were chosen by an earlier ranker.
- Hidden papers are hidden one fold at a time. Papers saved later than a fold stay
  in the Library while that fold runs.
- Held-out recall is small-number statistics: with 150 hidden papers and a hit rate
  near 5%, the paired interval spans several points, so only large differences
  show. An interval that includes 0 means "not shown", never "equal". Before a
  result decides anything, widen the test: more `--folds`, a larger `--k`, or more
  ground truth (the references of your own papers are the next source).
- A transform simulates a state, but derived tables built from the removed data
  (author centroids, calibration) are not rebuilt.
