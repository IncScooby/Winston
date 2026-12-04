# Winston

A 24/7 scalping desk for Polymarket's 5-minute Bitcoin Up/Down rounds. Runs on Railway, paper mode by default.

- `bot.py` - the engine and the web API (FastAPI). Serves the dashboard at `/`.
- `strategy.py` - every entry and exit rule as plain functions, shared by the bot and the backtester.
- `lab.py` - runs by itself after each update and twice a day: breaks down your trades, measures how fast the odds
  follow BTC, replays the recorded market through your settings, the presets and one-change variants, and suggests a
  combination that beat your settings on both older and newer data (Log tab, "Lab report").
- `backtest.py` - the replay engine the lab uses (`python backtest.py --ticks ticks.jsonl`).
- `autopsy.py` - what happened in one trade: tap a trade dot on the chart for its story (why it bought, what BTC
  and the odds did, why it sold, what other selling rules would have done). "Test a fix for moments like this" runs
  `lab.py DATA_DIR --fix <account>` and only offers a change that helps trades like it AND wins on all recorded rounds.
- `uslab.py` - Polymarket US's own trading rules (taker fees, resting orders that fill only when the price trades
  through them, its start price) in one engine. It runs the owner's US paper account live, every second, and the US lab
  (`lab.py DATA_DIR --us`, every 3 hours), which replays recorded US order books with different ways of trading.
- `favs.py` - the Favorites paper test (owner only, Favorites tab): before sports games start on Polymarket US it
  leaves a pretend buy at the best bid on the heavy favorite (80-95c), counts it only when a real seller comes down to
  that price, and holds it to the exchange's result. It compares that with buying at the ask right away and checks how
  often favorites at each price really win. Read-only: it never places an order. Saved in `DATA_DIR/favorites.json`.
  Both show in the Polymarket US tab (owner, Pro view).
- `index.html` - the dashboard. Simple view (new accounts) or Pro view (everything); the ? button explains anything
  you tap in plain English.

Live trading uses the Polymarket US exchange (`polymarket-us` SDK) and is always OFF after a restart.
Railway variables: `ADMIN_TOKEN`, `TERRY_API_KEY`, `POLYMARKET_KEY_ID`, `POLYMARKET_SECRET_KEY`, `DATA_DIR=/data`.
