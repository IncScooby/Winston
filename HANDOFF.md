# Winston handoff (for the next Claude)

Last updated: 2026-11-24 PT. ALL PLANNED WORK IS DONE AND DELIVERED; only the 'Still open' list below remains. Update the STATUS section whenever a step finishes.

## What the user wants (Lukas)
1. Make the bot scalp 5-min Polymarket BTC Up/Down better. It used to win ~67% but only took ONE trade at the very
   start of a window (+$6 to +$9). After the v5 "strict gates" patch it misses the start, loses money, and skips
   obvious opportunities. Goal: early entries (first ~5-75s), more than one good trade per window, no thrashing.
2. A big backtest to validate it.
3. Dashboard that looks and feels like a premium product: replace corny emojis and the Bungee/Monoton "Vice City"
   look with custom SVG icons and clean fonts; smoother chart that matches Polymarket (price-to-beat line, Up/Down
   odds in cents).
4. Everything lined up 1:1 with Polymarket data.

## Files (all in /home/claude/work)
- bot.py          = user's current v5 backend (copy of upload attachment.txt). Compiles.
- old_index.html  = user's current dashboard (upload attachment-a208047a.txt). Backend serves it as index.html.
  (The earlier patch wrote winston.html, but FastAPI serves index.html. Deliver the new page as index.html.)
- old.js          = the script block extracted from old_index.html.
- Uploads are read-only in /mnt/user-data/uploads/.

## Findings from reading the v5 code (why it loses)
- Risk/reward is upside-down: scalp take_profit 0.08 vs stop_loss 0.20 means break-even win rate is about 71%
  before fees. The old setup (TP 0.10, SL 0.20, trailing profit lock, ride-to-settlement above 0.95) let winners run.
- Gates contradict the early window: min_btc_move 0.02%, align_min_odds 0.55, min_edge 0.04, confirm 4s. At t<30s
  BTC has barely moved and the market is near 50/50, so the edge gate (model p minus ask*1.02) almost never passes;
  it only fires later when the move is already priced in.
- force_exit_sec 150 plus a fixed TP cuts the winners that used to give +$6-9.
- Presets in the dashboard (Hunter/Max/Firehose) overwrite the entry window and confidence, undoing the new defaults.

## Plan (v6)
bot.py:
- Defaults: entry window 5-75s, min_btc_move ~0.006%, confirm_sec ~1.5, align_min_odds 0.50 (market not against us),
  min_edge ~0.01, entry price 0.40-0.72, max_spread 0.04, max_trades_per_window 2 (2nd only after a win).
- Exits: stop_loss ~0.10-0.12, armed profit lock (trail) instead of a fixed clip, keep structural invalidation exit.
  User preference (memory): quick in-and-out, NEVER ride to resolution. So set hold_to_settle_price to 1.0 (disables
  riding; allowed range is 0.5-1.0) and rely on the trailing lock + time exit.
- Anti-tank: pause new entries for N windows after K consecutive losses (new cfg keys, add to RANGES/ConfigUpdate).
- Recorder: write one JSONL row per second to DATA_DIR/market-YYYYMMDD.jsonl (ts, ws, btc, basis, open, up/down
  bid/ask, source, terry status/side/conf/ptb) so real backtests are possible. Prune files older than 14 days.
- Remove emojis from think()/say() messages.
- Do NOT add a Chainlink/RTDS feed: docs say wss://ws-live-v2.polymarket.com/ws needs CLOB API auth and do not
  confirm Chainlink as the source. Keep Terry price_to_beat + basis for the target.
backtest.py:
- Imports the REAL bot module (mock fastapi/websockets, fake `bot.time`, no-op save_state/log_event, set st["evt"],
  st["lock"], st["acct_evt"]), injects quotes via st["books"] + st["gamma"][slug]["tokens"] + st["pm_last_msg"], feeds
  prices with bot.on_price and awaits bot.tick() at 1s steps.
- Synthetic market: fat-tailed per-second BTC returns with per-window vol regimes, market odds = normal-CDF fair value
  of spot lagged L seconds plus noise, spread ~0.02, 1-cent ticks. Sweep lag L in {0,1,2,4,6}s, Terry accuracy
  in {0.50,0.55,0.60,0.65}, and configs (old-like relaxed, v5, v6). Use multiprocessing (2 CPUs), fresh process per run.
- Also a --replay mode for recorded market-*.jsonl files.
- HONEST LIMIT: the sandbox has no network for Bash, so there is no real Polymarket history. Synthetic results show
  how sensitive the strategy is to odds lag and signal accuracy; they do NOT prove a win rate.
index.html:
- Build from old_index.html with a python patch script: new CSS, SVG icon helper, remove palms/flamingos/car/CRT/splash/
  confetti, fonts Inter + JetBrains Mono, hex palette remap in the JS, contract prices shown in cents, monotone-cubic
  chart line, live head from the Coinbase websocket plus backend basis, gate list as the main "why not trading" panel.
- Verify with `node --check` and a stub-DOM run of render()/draw() using a real build_state() fixture. google-chrome
  exists at /usr/bin/google-chrome (headless screenshot possible).

## STATUS
- [x] Read files, copied into /home/claude/work, both compile / syntax-check.
- [x] Verified RTDS docs (decided against it, see above).
- [x] bot.py v6 edits DONE (compiles; v5 original kept as bot_v5_original.py)
- [x] backtest.py written + smoke-tested (works). Long sweep running -> bt_run1.txt / bt_run1.json (400 windows, lags 0/2/4, Terry acc 0.50/0.62)
- [x] bt_run1 read, defaults picked, validated on seed 23 (bt_run2.txt). Results are in BACKTEST.md
- [x] index.html redesign DONE via build_index.py (index.html = old.js controls + style.css + body.html + chart_block.js). Headless-Chrome test (ui_test.py + fixture.json from make_fixture.py) passes with no JS errors; screenshots shot_*.png look right. Remaining polish only.
- [x] v6 defaults chosen (min_edge .03, confirm 3s, trailing exit); Fixed-target toggle button added; bt_run1/bt_run2 done; BACKTEST.md written
- [x] Verify + SendUserFile DONE 2026-11-17 (bot.py, index.html, backtest.py, BACKTEST.md, HANDOFF.md sent) (bot.py, index.html, backtest.py, HANDOFF.md)

## Notes 2026-11-17
- bt_run1 sweep was lost once (sandbox restart), relaunched: python3 backtest.py --windows 250 --lags 0,2,4 --accs 0.50,0.62 --out bt_run1.json > bt_run1.txt
- Smoke test (40 windows, lag 2, momentum): v5 -8.7$, legacy-like +15.3$ (60% win, 1.9 trades/round), v6 default -11.1$ (46% win), v6 stricter edge +3.4$. (Superseded: defaults were tuned afterwards, see BACKTEST.md.)
- Next: read bt_run1.txt, tune v6 cfg defaults in bot.py (DEFAULTS block; also mirror in PRE.scalp in build_index.py), rebuild index.html, re-run ui_test.py, then SendUserFile bot.py, index.html, backtest.py, HANDOFF.md.

## Still open (for next Claude)
- Replay real recorded data once the user has a few days of market-*.jsonl from the server (python3 backtest.py --replay ...), then re-tune.
- Real odds-lag is the unknown that decides profitability. Check recorded rows: compare ub/ua moves vs btc moves.
- User must deploy: replace bot.py and index.html on Railway; /state is served by bot.py, index.html is served at /. DATA_DIR should be a persistent volume so recorder files survive.
- Live Polymarket US SDK order venue vs the global Gamma/CLOB price feed was never verified 1:1 (needs network).

## Update 2026-11-26
- User says Winston has been running for a few weeks (assume v6 + recorder if deployed). Added GET /export (admin token) returning winston-data.zip (market-*.jsonl, events.jsonl, desk_state.json) and a 'Download data (zip)' button in the dashboard Log tab. Next: user sends the zip; unzip into a NEW empty dir, run python3 backtest.py --replay market-*.jsonl --bot bot.py, review events.jsonl/trades (win rate, avg win/loss, entries in first 45s), measure real odds lag (ub/ua moves vs btc moves), then retune. A local-LLM advisor was discussed but is optional/unbuilt (veto-only, logs verdicts).

## Update 2026-11-26 (late) - IMPORTANT, read first
- The repo Railway deploys is IncScooby/Winston branch `2nd` (NOT main). It holds "Winston v7" (made in another session on 2026-11-17): strategy.py (pure decision logic), backtest.py (replays strategy.py on ticks.jsonl; --sweep, --synthetic), recorder to ticks.jsonl (RECORD_TICKS default 1), loss-streak breaker. My v6 files in /home/claude/work are an older parallel line; DO NOT push them over v7.
- Railway: project "Winston" c858a0aa-bc65-4959-b3ea-523d12d4d742, service fdf79d47-e752-4d56-9966-38aa8c1a6bb4, env a180dd61-df7a-4579-a288-ad183adf0974. Volume winston-volume (500MB) mounted at /data; user added DATA_DIR=/data. Running in paper mode. Railway connector is connected (read logs/status; avoid list-variables, it exposes secrets).
- Clone at /home/claude/winston (branch 2nd) has one local commit adding GET /export (zip of ticks.jsonl, events.jsonl, desk_state.json) + a "Download data (zip)" button on the Log tab. PUSH IS BLOCKED (403): the Claude GitHub App must be installed on IncScooby/Winston (https://github.com/apps/claude/installations/select_target). Until then the user uploads bot.py and index.html to branch 2nd by hand (files sent).
- Live paper results seen in Railway logs (about 3h on 2026-11-26): 36 trades, 67% win, +$25.48 at $50 stake, avg win $5.31 vs avg loss $8.50 (break-even win rate about 62%). 9/36 entries came after 75s, so the saved dashboard settings differ from v7 defaults (entry_max_sec default is 60).
- v7 defaults are the STRICT gates (entry 20-60s, move .02%, confirm 4s, edge .04); my sweeps showed strict gates take few trades and miss the window start. After a week of ticks.jsonl, run v7's backtest.py --ticks (and --sweep) and retune entry window/confirm/edge from real data.

## Update 2026-11-26 (v9)
- Built v9 in /home/claude/v9 = v8 (user's attachments bot.py + strategy.py) + /export + new default "Early scalp" (Scalper timing +
  min_win_prob .64, min_edge .03; scalp_mode on, TP .06, SL .12, 2 trades, flip allowed, SCHEMA 5) + rebuilt dashboard.
- Dashboard source: /home/claude/v9/ui (build_v9.py + old.js + style.css + body.html + chart_block.js -> index.html). Sliders/presets are built
  from /state schema + presets, so no hard-coded settings. Tested in headless Chrome with a fixture from the real v9 build_state (ui_test9.py).
- Push to IncScooby/Winston branch 2nd still blocked (GitHub App not installed). A local commit 4b98de6 exists in /home/claude/winston.
  User must upload bot.py, strategy.py, index.html (and optionally backtest.py) to branch 2nd by hand, or install the app.
- Railway volume + DATA_DIR=/data are set (verified: volume mounted, bot healthy). Because the volume started empty, saved settings were reset,
  so the bot is on DEFAULT_CONFIG until the user picks a preset; deploying v9 makes the default the early-scalp one.
- BACKTEST.md (in v9 dir) holds the preset comparison. Next: after ~1 week of ticks.jsonl, run backtest.py --ticks on real data and retune.

## Update 2026-11-28 (v10) - read first
- v9 pushed to IncScooby/Winston branch 2nd (GitHub App now installed; pushes work). Railway deployed it fine.
- v10 changes: (1) saved settings are NEVER reset by updates anymore (SCHEMA bump used to wipe entry/exit keys -> bot stopped trading until user moved sliders); bot also keeps cfg_backups (last 10) in desk_state.json.
  (2) New signal_source "smart" (default): strategy.fuse_signal blends momentum with Terry, weighting Terry by his rolling hit rate (st["rounds"] records outcome, Terry's first call, Winston's 45s lean). Terry wrong/late -> momentum alone; Terry vs BTC disagree -> BTC wins.
  (3) Dashboard: pinch-zoom + drag-pan on main chart and Pro chart, instant taps, tooltips only on hover devices, Pro chart no longer blanks on fetch failure, optional Vice theme (moon button, saved in localStorage), Smart/Terry only/Momentum switch.
- Still open: add a "My settings" preset (user's old values lost with the volume wipe; ask for a screenshot), user-accounts/login/Polymarket-link/email ideas (NOT built; needs real auth, keep keys server-side, never email secrets), backtest smart vs terry-only on real ticks.jsonl after a week.

## Update 2026-11-28 (late)
- Added preset "My settings" (id mine) from the user's screenshots (the settings that were printing: +6c fixed TP, stop .055, entry 0-299s, 1 trade/round, price band .29-.86, min edge .02, min_win_prob .62). hold_to_settle_price set to 1.0 (user dislikes riding to 95/99%; his saved value was 0.95 = the cause).
- Evidence: ~18 of 19 visible paper trades were take-profit +$3-7, one emergency stop -$9.97 (paper fills are optimistic). Next: backtest "mine" vs others with backtest.py --compare; check real odds lag on ticks.jsonl.
- 2026-11-28 night: Vice Miami skin v2 (sunset sun, moving neon grid, palms, VHS scanlines/flicker, RGB-split headings, Bungee fonts, WINSTON splash fade in/out ~3s). Vice is now the DEFAULT look; moon button switches to the plain look (localStorage winstonTheme: vice|plain). Fonts load from Google Fonts (not testable in the sandbox).
- 2026-11-28 night: saved presets (POST /presets/save {name}, /presets/delete {id}; stored in desk_state.json as my_presets, includes stake; shown after built-ins with a Delete chip) and a big P&L tracker ("Winston is Up $N", whole dollars, cents + win rate underneath, Today at right) above the strip. User also asked to show 'odds %' instead of '$ amount' somewhere: UNCLEAR where, ask him.
- 2026-11-28 night: chart-click "why didn't it trade" card. strategy.evaluate_entry gates now carry an optional "fix" ({"set":{cfgkey:value},"text":...}) = smallest setting change that passes that gate right now. bot.py keeps st["decisions"] (last 1500 seconds, in memory only) and GET /why?t=EPOCH returns the decision + fixes. Dashboard: tap/click main chart -> card with blocking gates and one-tap "Allow..." buttons (POST /config). NOT built yet: replay of similar setups on ticks.jsonl ("this loosened gate would have taken N setups: W won, net $X") - add once a week of ticks exists. Hindsight-bias warning: always show the replay over ALL similar spots, not just the clicked one.
- 2026-11-29 eve: first LIVE attempt ($1) failed 9x with "Entry failed: The server was unable to process your request." (generic 500 from client.orders.create; payload matches the SDK README). Root cause NOT yet known. Also logs show the US venue book is mostly invalid_book (bid 0/ask .001), i.e. polymarket-live is empty/thin; Winston prices from the global polymarket-ws feed. Added: describe_exc() full error details in the Entry failed line (slug, intent, qty, limit, status, body), cap of 3 failed live entries per round, GET /live-check + 'Check live setup' button on the Log tab (read-only: slug, market lookup, book, balance). NEXT: user taps 'Check live setup' (and retries $1 live once); read the output/logs; likely causes: slug not valid on Polymarket US, market not tradable via API, min size/price rules, or no US liquidity.

## Live trading 404 diagnosis (latest)
- /live-check showed credentials + $1.21 balance OK but retrieve_by_slug("btc-updown-5m-<ts>") -> 404. That slug format is the GLOBAL Polymarket (Gamma series btc-up-or-down-5m) naming; the US exchange SDK does not know it (polymarket-us-python issue #20 is the same open bug, no maintainer answer).
- Added discover_us_markets(): /live-check now (when the market is not found) lists what the US exchange actually has (markets.list/events.list/search, BTC matches, sample slugs).
- Round 1: markets.list() takes no args, returned 20 NFL markets, no BTC. Client has search/series/events. Discovery v2 prints method signatures and tries search("bitcoin"), series.list, events.list.
- NEXT: user taps "Check live setup" again, read `discovery`; if BTC 5m markets exist on US, set LIVE_SLUG_TEMPLATE / live_slug() to that format; if none, live trading via the US SDK cannot work for these markets (offer options). Live stays OFF by default.

## Update 2026-12-11 (live = hold to the end) - read first
- US lab (925 rounds, 77 h): every scalp / follow-Winston variant on Polymarket US lost $1k-$3.9k, almost all fees
  (break-even fee rate ~0.01-0.04 vs the real 0.11). Only "Hold to the end" made money: 7+ pts with a 25% stop
  +$591 (252 trades, both halves +), 4+ pts 60-240s +$488 (395 trades, both halves +).
- NEW ushold.py: pure decision math (same model as uslab.USPaper.fair_p_up; tests/test_ushold.py checks 300/300
  identical entry seconds). Edge = model p - walked-book price - 0.11*p*(1-p) - 0.01 buffer; Terry vetoes only when
  he CALLED the other side at 60%+; feed/book freshness guards; one entry per round, max 2 order attempts.
- bot.py: with live ON and HOLD enabled (default; env LIVE_ENGINE=winston turns it off) live entries come ONLY from
  hold_consider (no live scalps). Positions tagged engine=hold skip scalp exits (hold_manage: profile stop only) and
  settle on the US rule (usp_outcome). Live fee falls back to the US formula when the exchange doesn't report it.
  Stake: HOLD["stake"] but capped at HOLD_MICRO_STAKE ($2) until HOLD_PROVE_TRADES (20) live hold trades are net +.
  Settings in /data/us_hold.json; GET/POST /us/hold (owner). No dashboard controls added (UI unchanged by request).
- US paper wiring: USPSettings now carries exit_on/exit_maker_*/early_stop/fair_* (they were silently dropped);
  POST /us/settings {use_lab_label: "<test label>"} applies any named lab test; replies include applied + saved_ok.
- uslab: two new variants test capping the US price at 85c.
- 2026-12-11 eve: cfg "engine" ("winston" | "hold", INTERNAL_KEYS, part of PRESET_KEYS). New first preset "Hold to the end"
  (id hold): engine=hold + entry 60-240, 1 trade, edge .07, price .30-.90. With engine=hold the PAPER bot also runs
  hold_consider (US prices through the book, US taker fee as fee_pct, US settlement). Applied once to the owner at boot
  (marker /data/hold_preset_v1.done). /lab now also returns "us" (US lab hold tests) and "hold" (paper/live hold record);
  the Lab report shows them first and no longer crashes on a partial report (R.data guard, malformed rows skipped, retry).
