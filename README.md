# Winston

A 24/7 scalping desk for Polymarket's 5-minute Bitcoin Up/Down rounds. Runs on Railway, paper mode by default.

- `bot.py` - the engine and the web API (FastAPI). Serves the dashboard at `/`.
- `strategy.py` - every entry and exit rule as plain functions, shared by the bot and the backtester.
- `lab.py` - runs by itself after each update and twice a day: breaks down your trades, measures how fast the odds
  follow BTC, replays the recorded market through your settings, the presets and one-change variants, and suggests a
  combination that beat your settings on both older and newer data (Log tab, "Lab report").
- `backtest.py` - the replay engine the lab uses (`python backtest.py --ticks ticks.jsonl`).
- `index.html` - the dashboard.

Live trading uses the Polymarket US exchange (`polymarket-us` SDK) and is always OFF after a restart.
Railway variables: `ADMIN_TOKEN`, `TERRY_API_KEY`, `POLYMARKET_KEY_ID`, `POLYMARKET_SECRET_KEY`, `DATA_DIR=/data`.
