# 0004: Tickers and corporate actions

**Status:** Accepted

**Context:** Between 2020 and today these stocks split (NFLX, 10-for-1 in
November 2025), were bought and delisted (WBD, October 2026; ROKU, November
2026), were renamed (PSKY to SKYD, October 2026) and were spun off (VSNT,
January 2026). Adjusted prices hide splits and dividends, but each new event
rewrites their whole history.

**Decision:** Load unadjusted prices with `split_factor` and `div_cash`, and
calculate adjusted prices in the warehouse. List each security under its
current symbol in `project_config.yaml`, because Tiingo moves the history to
the new symbol after a rename. `active_from` and `active_until` hold the first
and last trading day to load. An unknown symbol fails the run, and an asset check
fails when a ticker still trading has no price from the last seven days.

Paramount is two tickers: PARAA up to August 2025 and SKYD after it. They are
different securities at different prices, so they are not joined into one
series.

**Consequence:** An incremental load never mixes old and new adjustments.
Adjustment logic is ours to write and test. A renamed or delisted ticker
needs a reviewed change to the config file.
