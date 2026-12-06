# Tool notes (temporary workarounds — remove each once the development session fixes it)

- `analyst.py tool …` writes `journal/data/tool_<date>.json`, so each call overwrites the last: copy the file
  before the next call. (Fix requested: name the file after the tool.)
- `get_watchlist` intraday alerts show empty content (Scout bug); `get_prediction_markets` has the odds behind
  `pm_move` alerts.
- Not used: intraday internals (TICK, TRIN, NYSE advance / decline): Scout has no such data and has not tested them.
- IBKR conids (resolve with `search_contracts` when missing): SPY 756733, QQQ 320227571, IWM 9579970,
  RSP 319359375, TLT 15547841, SHY 15547851, VIX 13455763@CBOE, VIX3M 47511905@CBOE.
