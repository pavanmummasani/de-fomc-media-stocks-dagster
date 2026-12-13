# 0002: Non-secret settings in `project_config.yaml`

**Status:** Accepted

**Context:** The template reads all settings from environment variables and
`.env`, which is git-ignored. Project settings such as the ticker list,
start date and FRED series are not secret, change rarely and should be
reviewed in pull requests, so they should not live in an untracked file.

**Decision:** Keep them in `project_config.yaml` at the repo root, added to
pydantic-settings as one more settings source. Precedence, highest first:
environment variables, `.env`, the YAML file, code defaults. Secrets and
per-environment values (`APP_ENV`, `LOG_LEVEL`, API keys) stay in `.env`.
A missing file, an unknown key or an invalid value raises `ConfigError` on
the first `get_settings()` call. The Dagster definitions will call it at load
time, so a bad file stops the code location from loading.

**Consequence:** Ticker changes, such as a delisting or a spin-off, show up
as reviewed diffs. Any setting can still be overridden by an environment
variable for a one-off run. `config.py` now differs from the template, so
`copier update` may need a manual merge in that file.
