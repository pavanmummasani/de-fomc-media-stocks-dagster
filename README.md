# de-fomc-media-stocks-dagster

[![CI](https://github.com/pavanmummasani/de-fomc-media-stocks-dagster/actions/workflows/ci.yml/badge.svg)](https://github.com/pavanmummasani/de-fomc-media-stocks-dagster/actions/workflows/ci.yml)

How did entertainment stocks perform around Federal Reserve rate decisions
from 2020 to today? This repo ingests the raw data: dlt loads interest rates
and stock prices into Databricks, and Dagster schedules and monitors it.

```mermaid
flowchart LR
    FRED[FRED API] --> dlt
    Tiingo[Tiingo API] --> dlt
    subgraph Dagster
        dlt[dlt assets]
    end
    dlt --> fred[(dev_raw_fred.observations)]
    dlt --> tiingo[(dev_raw_tiingo.daily_prices)]
```

| Table | One row per | Load |
| ----- | ----------- | ---- |
| `<env>_raw_fred.observations` | series and date | Full read, merged, so revisions replace old values |
| `<env>_raw_tiingo.daily_prices` | ticker and trading day | Incremental per ticker, with a seven-day lookback |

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

In the UI, open **Assets** and choose **Materialize all** for the first load.
The `ingest_raw` job has a weekday schedule for 20:30 New York time; turn it
on under **Automation**. It runs only while `poe dev` is running. A missed
day needs no backfill, because the next run continues from the last load.

## Repository setup (once, on GitHub)

Under **Settings**:

1. **Code security:** turn on Dependabot alerts and security updates,
   secret scanning, and push protection.
2. **Branches:** protect `main`. Require a pull request and the
   `Lint, types, tests, repo-review` and `Secret scan (TruffleHog)` checks,
   and block force-pushes.

## Everyday commands

| Command               | What it does                               |
| --------------------- | ------------------------------------------ |
| `uv run poe dev`      | Dagster UI and scheduler                   |
| `uv run poe check`    | Everything CI runs, in order               |
| `uv run poe lint`     | Pre-commit hooks on all files              |
| `uv run poe types`    | mypy strict                                |
| `uv run poe test`     | pytest with coverage (fails under 80%), skips integration tests |
| `uv run poe test-integration` | Tests marked `@pytest.mark.integration` (need network or credentials) |
| `uv run poe review`   | sp-repo-review against the Scientific Python guide |

## Configuration

| Where                 | What                                        | In git |
| --------------------- | ------------------------------------------- | ------ |
| `project_config.yaml` | Tickers, start date, FRED series            | yes    |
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
  sources/           dlt sources: fred.py, tiingo.py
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

## Updating from the template

```bash
uvx copier update --defaults
```

## Data sources

This product uses the FRED® API but is not endorsed or certified by the
Federal Reserve Bank of St. Louis. Prices come from
[Tiingo](https://www.tiingo.com). No downloaded data is stored in this repo.

## Licence

MIT. See [LICENSE](LICENSE).
