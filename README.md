# de-fomc-media-stocks-dagster

[![CI](https://github.com/pavanmummasani/de-fomc-media-stocks-dagster/actions/workflows/ci.yml/badge.svg)](https://github.com/pavanmummasani/de-fomc-media-stocks-dagster/actions/workflows/ci.yml)

How did entertainment stocks perform around Federal Reserve rate decisions
from 2020 to today? Every weekday, Dagster loads interest rates and stock
prices into Databricks with dlt, then starts the Databricks job that builds the
gold tables and waits for its result. The job lives in
[de-fomc-media-stocks-databricks](https://github.com/pavanmummasani/de-fomc-media-stocks-databricks).

```mermaid
flowchart LR
    FRED[FRED API] --> dlt
    Tiingo[Tiingo API] --> dlt
    subgraph Dagster
        dlt[raw assets]
        job[gold asset]
        dlt --> job
    end
    dlt --> fred[(dev_raw_fred.observations)]
    dlt --> tiingo[(dev_raw_tiingo.daily_prices)]
    job -->|starts| pipeline[Databricks job]
    fred --> pipeline
    tiingo --> pipeline
    pipeline --> gold[(silver and gold tables)]
    Fed[federalreserve.gov] --> texts[FOMC texts, own job]
    texts --> fomc[(dev_raw_fomc.documents)]
```

| Table | One row per | Load |
| ----- | ----------- | ---- |
| `<env>_raw_fred.observations` | series and date | Full read, merged, so revisions replace old values |
| `<env>_raw_tiingo.daily_prices` | ticker and trading day | Incremental per ticker, with a seven-day lookback |
| `<env>_raw_fomc.documents` | FOMC statement or minutes document | Only new documents |

`documents` also holds the statement of March 23, 2020, which set no interest
rate. Minutes have the meeting date and the date they came out, about three weeks
later. Use `release_date` to compare them with prices.

## Setup

Needs [uv](https://docs.astral.sh/uv/). uv installs the Python version in
`.python-version`.

```bash
uv sync                       # create .venv with all dev tools
uv run pre-commit install     # run fast checks on every commit
cp .env.example .env          # then fill in values
uv run poe check
uv run poe dev                # Dagster UI on http://localhost:3000
```

Deploy the Databricks repo once before the first run, with
`databricks bundle deploy`. Dagster finds the job by name: `APP_ENV=dev` uses
the `[dev <user>]` copy and `APP_ENV=prod` the one without a prefix.

In the UI, open **Assets** and choose **Materialize all** for the first load.
The `fomc_media_stocks_weekday_load_and_build` job has a weekday schedule for
20:30 New York time; turn it on under **Automation**. It runs only while
`poe dev` is running. A missed day needs no backfill, because the next run
continues from the last load.

`fomc_media_stocks_weekday_load_fomc_texts` loads the Fed's texts at 20:00 New York
time. Turn on its schedule too. It is a separate job, so a problem with the Fed's
site never stops the prices.

## Tone of the FOMC texts

`tone.py` labels a sentence hawkish, neutral or dovish with word rules, such as
"inflation" near "rising". `uv run poe compare-tone` measures the rules on 496
sentences that researchers labelled by hand:

| Method | Right | Macro F1 (1.0 is perfect) |
| ------ | ----- | ------------------------- |
| Always neutral | 50% | 0.22 |
| Word rules | 61% | 0.58 |

Nothing uses the labels yet. Decision record
[0006](docs/decisions/0006-fomc-texts-and-tone.md) says what comes next.

## Repository setup (once, on GitHub)

Under **Settings**:

1. **Code security:** turn on Dependabot alerts and security updates,
   secret scanning, and push protection.
2. **Branches:** protect `main`. Require a pull request and the
   `Lint, types, tests, repo-review` and `Secret scan (TruffleHog)` checks,
   and block force-pushes.

## When something fails

| What failed | What happens |
| ----------- | ------------ |
| One ticker or rate series | Its source loads nothing and the Databricks job does not start. Gold keeps its last data; the next run catches up |
| `prices_are_current` | Only the check turns red. The Databricks job still runs, because one old ticker should not stop the others |
| The Fed's site, or its page layout changed | Only the text job fails and loads nothing. Prices and gold are not affected |
| The Databricks job | The gold asset fails with the run's message and a link. Dagster does not start it again, because the pipeline has its own retries |
| The Databricks job takes over 20 minutes, Dagster loses the connection, or you stop the Dagster run | Dagster cancels the Databricks run |

After fixing a Databricks problem, materialize only the gold asset. That sends
no requests to FRED or Tiingo.

## Everyday commands

| Command               | What it does                               |
| --------------------- | ------------------------------------------ |
| `uv run poe dev`      | Dagster UI and scheduler                   |
| `uv run poe check`    | Everything CI runs, in order               |
| `uv run poe compare-tone` | Measures the word rules for tone (downloads the test sentences) |
| `uv run poe lint`     | Pre-commit hooks on all files              |
| `uv run poe types`    | mypy strict                                |
| `uv run poe test`     | pytest with coverage (fails under 80%), skips integration tests |
| `uv run poe test-integration` | Tests marked `@pytest.mark.integration` (need network or credentials) |
| `uv run poe review`   | sp-repo-review against the Scientific Python guide |

## Configuration

| Where                 | What                                        | In git |
| --------------------- | ------------------------------------------- | ------ |
| `project_config.yaml` | Tickers, start date, FRED series, Databricks job name | yes    |
| `.env`                | Secrets and per-environment values          | no     |
| Environment variables | Overrides for either, for one-off runs      | no     |

Precedence, highest first: environment variables, `.env`,
`project_config.yaml`, code defaults. See decision record
[0002](docs/decisions/0002-project-config-yaml.md).

## Layout

```text
project_config.yaml  non-secret project settings (reviewed in PRs)
src/de_fomc_media_stocks_dagster/
  config.py          typed settings from env vars, .env and project_config.yaml
  definitions.py     Dagster assets, job, schedule and freshness policy
  databricks_job.py  finds, starts and waits for the Databricks job
  sources/           dlt sources: fred.py, tiingo.py, fomc.py
  tone.py            word rules for tone, and how well they work
  errors.py          ProjectError base class and subclasses
  logging_setup.py   configure_logging() for entry points
tests/               pytest
docs/decisions/      decision records (NNNN-title.md)
```

## Standards

| Practice              | Standard                                   | Enforced by                     |
| --------------------- | ------------------------------------------ | ------------------------------- |
| Project layout        | Scientific Python development guide        | `sp-repo-review` in CI          |
| Dependencies          | uv with a committed `uv.lock`              | `uv sync --locked` in CI        |
| Lint and format       | Ruff, including security rules (`S`)       | pre-commit and CI               |
| Types                 | mypy strict                                | pre-commit and CI               |
| Tests                 | pytest, coverage at least 80%              | CI                              |
| Docs and prose        | Markdown structure, no buzzwords or filler | pymarkdown and Vale             |
| Secrets               | `.env` only, never in code                 | detect-secrets (commit), TruffleHog (CI), GitHub push protection |
| Project settings      | `project_config.yaml`, validated at startup | pydantic models and tests       |
| Workflow security     | zizmor audit of GitHub Actions             | pre-commit and CI               |
| Dependency updates    | Dependabot, weekly, 7-day cooldown         | GitHub                          |
| Decisions             | Decision records in `docs/decisions/`      | Review                          |

## Decision records

Record each significant choice, and every departure from a standard, in
`docs/decisions/NNNN-title.md`. See
[0000](docs/decisions/0000-record-architecture-decisions.md) for the format.

| Record | Decision |
| ------ | -------- |
| [0001](docs/decisions/0001-orchestrator-dagster-over-airflow.md) | Dagster as the orchestrator, not Airflow |
| [0002](docs/decisions/0002-project-config-yaml.md) | Non-secret settings in `project_config.yaml` |
| [0003](docs/decisions/0003-dlt-for-ingestion.md) | dlt for ingestion |
| [0004](docs/decisions/0004-tickers-and-corporate-actions.md) | Tickers and corporate actions |
| [0005](docs/decisions/0005-databricks-sdk-to-start-the-job.md) | databricks-sdk to start the Databricks job |
| [0006](docs/decisions/0006-fomc-texts-and-tone.md) | FOMC texts, and word rules before an LLM |

## Updating from the template

```bash
uvx copier update --defaults
```

## Data sources

This product uses the FRED® API but is not endorsed or certified by the
Federal Reserve Bank of St. Louis. Prices come from
[Tiingo](https://www.tiingo.com), FOMC statements and minutes from
[federalreserve.gov](https://www.federalreserve.gov). The tone test uses sentences
from [Trillion Dollar Words](https://aclanthology.org/2023.acl-long.368) by Shah,
Paturi and Chava (2023), licensed CC BY-NC 4.0. No downloaded data is stored in this repo.

## Licence

MIT. See [LICENSE](LICENSE).
