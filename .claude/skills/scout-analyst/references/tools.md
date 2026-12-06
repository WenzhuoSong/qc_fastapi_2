# Tool notes (temporary workarounds — remove each once the development session fixes it)

- `analyst.py tool …` writes `journal/data/tool_<date>.json`, so each call overwrites the last: copy the file
  before the next call. (Fix requested: name the file after the tool.)
- `get_watchlist` intraday alerts show empty content (Scout bug); `get_prediction_markets` has the odds behind
  `pm_move` alerts.
- Not used: intraday internals (TICK, TRIN, NYSE advance / decline): Scout has no such data and has not tested them.
- IBKR conids (resolve with `search_contracts` when missing): SPY 756733, QQQ 320227571, IWM 9579970,
  RSP 319359375, TLT 15547841, SHY 15547851, VIX 13455763@CBOE, VIX3M 47511905@CBOE.

## Outside-data rule check (stocks not in Scout's universe)

```bash
railway run -s Postgres .venv/bin/python -m scout.jobs.prod_read journal/tools/rule_check.py SWBI S VSXY
```

Loads Scout's universe bars (read-only), adds each ticker's Yahoo daily bars, rebuilds Scout's feature panel and
runs every detector in `scout/detectors/rules.py`. Writes `journal/data/rule_check_<date>.json`: per ticker the
liquidity filter (Scout's min price and dollar volume), each rule's conditions on the last session (passed /
failed with values), hits in the last 10 sessions with the rule's levels, the 20 % stop from the last close, the
63-day daily sigma. Tickers already in Scout's universe are skipped (use the signal board). It is a
recomputation on Yahoo data: label it so, and never call a hit a Scout signal. Takes about a minute.
