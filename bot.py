"""
Winston v11 -- 5-Minute BTC Up/Down desk. 24/7 cloud engine (FastAPI + asyncio).

v9 = v8 + data export (GET /export, zip of ticks/events/state) + new default "Early scalp" (Scalper timing with
     Patient quality gates; chosen by backtest, see BACKTEST.md) + a rebuilt dashboard (index.html).

v8 = v7 + the owner-feedback fixes. Nothing from v7 was removed.
  * Controls: ONE schema (CONTROLS) drives the dashboard sliders, number boxes, tooltips and POST /config, so the UI
    and the server can't drift. Every key in DEFAULT_CONFIG is either in the schema or listed in INTERNAL_KEYS.
  * Presets live on the server (Default / Patient / Scalper / Hunter), set EVERY preset key, and are sent in /state.
  * Exits: new `room` entry gate + take profit clamped to max_tp_price (no more waiting for 99c), optional
    exit_confirm_sec, and manual_hands_off (Winston never auto-sells a trade you opened by hand).
  * Optional rules after a loss: allow_reentry_after_loss, allow_flip (both OFF by default).
  * Odds diagnostics: every time the order-book stream is NOT used, the reason + numbers are logged (rate limited),
    a per-round odds summary is logged, and GET /debug/alignment shows target / prices / basis / odds source / WS state
    and probes Polymarket's Gamma JSON for a price-to-beat field.
  * /state gets: schema, presets, odds_diag, risk.streak, risk.last10 (additions only).
  * Live trading still ALWAYS boots OFF. Nothing here is a profit guarantee.

Environment variables
  ADMIN_TOKEN (required for live) | TERRY_API_KEY | POLYMARKET_KEY_ID | POLYMARKET_SECRET_KEY
  BOT_NAME | DATA_DIR | TZ_NAME | EST_VOL_PCT | TERRY_POLL_SEC | ACCOUNT_POLL_SEC | RECORD_TICKS (default 1)
  LIVE_SLIPPAGE | LIVE_TIF | LIVE_MAX_PRICE_GAP | LIVE_SYNC | LIVE_FILL_WAIT_SEC | PM_US_SERIES_ID | PM_WS_URL
"""

import asyncio
import functools
import hashlib
import hmac
import gzip
import shutil
import threading
import sys
import io
import zipfile
import json
import math
import os
import re
import secrets
import time
from collections import Counter, deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import requests
import websockets
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, Response
from pydantic import BaseModel, create_model

import accounts as acc_mod
import autopsy as A
import uslab
import edges
import snapk
import speed
import ushold
import web
import favs
import strategy as strat

try:  # live SDK is optional until you flip the switch
    from polymarket_us import PolymarketUS
    POLY_SDK = True
except Exception:  # noqa: BLE001
    PolymarketUS = None
    POLY_SDK = False

# ================================================================= SETTINGS ==
WINDOW = 300
BOT_NAME = os.environ.get("BOT_NAME", "Winston").strip() or "Winston"
BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = Path(os.environ.get("DATA_DIR", str(BASE_DIR)))
STATE_FILE = DATA_DIR / "desk_state.json"
EVENT_FILE = DATA_DIR / "events.jsonl"
TICK_FILE = DATA_DIR / "ticks.jsonl"
RECORD_TICKS = os.environ.get("RECORD_TICKS", "1").strip() not in ("0", "false", "no")
TZ = ZoneInfo(os.environ.get("TZ_NAME", "America/Los_Angeles"))

EST_VOL_PCT = float(os.environ.get("EST_VOL_PCT", "0.10"))
TERRY_POLL_SEC = max(3.0, float(os.environ.get("TERRY_POLL_SEC", "5")))
ACCOUNT_POLL_SEC = max(5.0, float(os.environ.get("ACCOUNT_POLL_SEC", "15")))
LIVE_SLIPPAGE = float(os.environ.get("LIVE_SLIPPAGE", "0.02"))
LIVE_TIF = os.environ.get("LIVE_TIF", "TIME_IN_FORCE_IMMEDIATE_OR_CANCEL")  # fill now or not at all: no orders left resting
LIVE_MAX_GAP = float(os.environ.get("LIVE_MAX_PRICE_GAP", "0.04"))  # max pts the US price may be worse than the signal
LIVE_SYNC = os.environ.get("LIVE_SYNC", "1").strip() not in ("0", "false", "no")
LIVE_FILL_WAIT = float(os.environ.get("LIVE_FILL_WAIT_SEC", "2.5"))
# Polymarket US taker fee = coef x contracts x p x (1 - p) per order. The market listing says 0.11, and Winston's first
# live order (2 @ 40%) was charged $0.05 = 0.11 x 2 x 0.4 x 0.6, so shadow results use 0.11 unless told otherwise.
US_FEE_COEF = float(os.environ.get("US_FEE_COEF", "0.11"))
# Emergency lock: set LIVE_LOCK=1 in Railway to refuse GO LIVE for everyone (used Nov 30 while the Polymarket US
# order handling was fixed; unlocked for the owner's next $1 test after the fix).
LIVE_LOCK = "Live trading is locked by the owner (LIVE_LOCK=1)." if os.environ.get("LIVE_LOCK") == "1" else ""
PM_WS_URL = os.environ.get("PM_WS_URL", "wss://ws-subscriptions-clob.polymarket.com/ws/market")
# Max age (s) before the next price source down the list is used.
FRESH_PM_LINK, FRESH_CLOB, FRESH_TERRY, FRESH_GAMMA = 15.0, 6.0, 8.0, 15.0
BOOK_MAX_AGE = 45.0  # a book with no update for this long is treated as stale (quiet books are normal for a few seconds)
PAIR_TOL = 0.08  # Up+Down mids must sum to ~1, otherwise the pair is stale or from a mismatched market

ADMIN_TOKEN_ENV = os.environ.get("ADMIN_TOKEN", "").strip()
ADMIN_TOKEN = ADMIN_TOKEN_ENV or secrets.token_urlsafe(18)

DEFAULT_CONFIG: Dict[str, Any] = {
    # entry
    # v9 default = "Early scalp": act in the first 75s, but only on setups that pass Patient's quality floor
    # (win chance >= 64%, edge >= 3 pts). Backtests: Scalper timing + Patient quality had the best risk-adjusted
    # result across market lags (see BACKTEST.md). Synthetic evidence only.
    "min_confidence": 55.0, "min_btc_move": 0.006, "entry_min_sec": 5, "entry_max_sec": 75,
    "max_entry_price": 0.72, "min_entry_price": 0.40,
    # structural confirmation + math gates
    "confirm_sec": 1.5, "min_edge": 0.03, "align_min_odds": 0.50, "max_spread": 0.04,
    "terry_weight": 0.5, "vol_lookback_sec": 90, "min_win_prob": 0.64,
    "chop_lookback_sec": 30, "max_chop_crosses": 2,
    # multi-trade
    "max_trades_per_window": 2, "reentry_cooldown_sec": 6, "after_loss_cooldown_sec": 30, "max_window_losses": 2,
    "knife_pts": 0.05, "knife_window_sec": 6,
    # exits
    "take_profit": 0.06, "stop_loss": 0.12, "force_exit_sec": 150, "scalp_mode": True,
    "inval_buffer_pct": 0.015, "inval_hold_sec": 4.0, "min_hold_sec": 3.0,
    "trail_pct": 0.04, "hold_to_settle_price": 0.95,
    "rev_exit_pct": 0.0, "rev_window_sec": 3, "max_vol_5m": 0.0, "follow_recent_rounds": 0,
    # v8: exit + re-entry options
    "max_tp_price": 0.97, "exit_confirm_sec": 0.0, "manual_hands_off": True,
    "allow_reentry_after_loss": False, "allow_flip": True,
    # losing-streak breaker: N losses in a row -> sit out M full rounds
    "loss_streak_pause": 3, "streak_pause_windows": 2,
    # sizing / live safety
    "stake_usd": 10.0, "fee_pct": 2.0, "max_daily_loss": 30.0, "max_live_stake": 25.0,
    "max_stake_pct_balance": 25.0,
    # modes
    "signal_source": "smart",
    "engine": "winston",  # "hold": hold to the end on Polymarket US prices and fees (paper and live)
    "winston_veto": True, "live_trading": False, "paused": False,
}
RANGES = {  # kept wide so the dashboard sliders are never silently clamped
    "stake_usd": (1.0, 5000.0), "max_entry_price": (0.01, 1.0), "min_entry_price": (0.0, 0.99),
    "min_confidence": (0.0, 100.0), "take_profit": (0.005, 2.0), "stop_loss": (0.005, 1.0),
    "min_btc_move": (0.0, 2.0), "entry_min_sec": (0, 299), "entry_max_sec": (0, 299),
    "force_exit_sec": (1, 299), "fee_pct": (0.0, 10.0), "max_daily_loss": (1.0, 100000.0),
    "max_live_stake": (1.0, 10000.0), "max_trades_per_window": (1, 20),
    "reentry_cooldown_sec": (0.0, 120.0), "inval_buffer_pct": (0.0, 1.0), "inval_hold_sec": (0.0, 60.0),
    "min_hold_sec": (0.0, 60.0), "trail_pct": (0.005, 1.0), "hold_to_settle_price": (0.5, 1.0),
    "max_stake_pct_balance": (0.0, 100.0),
    "after_loss_cooldown_sec": (0.0, 600.0), "max_window_losses": (1, 20), "knife_pts": (0.0, 0.5),
    "knife_window_sec": (1.0, 60.0), "confirm_sec": (0.0, 30.0), "min_edge": (0.0, 0.5), "align_min_odds": (0.3, 0.95),
    "max_spread": (0.005, 0.5), "terry_weight": (0.0, 1.0), "vol_lookback_sec": (15, 300),
    "min_win_prob": (0.0, 0.99), "chop_lookback_sec": (5, 120), "max_chop_crosses": (0, 20),
    "loss_streak_pause": (1, 10), "streak_pause_windows": (0, 12),
    "max_tp_price": (0.5, 0.995), "exit_confirm_sec": (0.0, 10.0),
    "rev_exit_pct": (0.0, 1.0), "rev_window_sec": (1, 30), "max_vol_5m": (0.0, 2.0), "follow_recent_rounds": (0, 10),
}
INT_KEYS = {"entry_min_sec", "entry_max_sec", "force_exit_sec", "max_trades_per_window", "max_window_losses",
            "max_chop_crosses", "loss_streak_pause", "streak_pause_windows", "rev_window_sec", "follow_recent_rounds"}
BOOL_KEYS = ("live_trading", "paused", "winston_veto", "scalp_mode", "manual_hands_off",
             "allow_reentry_after_loss", "allow_flip")

# ---------------------------------------------------------------- CONTROLS ----
# (key, group, label, kind, lo, hi, step, fmt, help). This ONE list drives the dashboard controls.
# fmt: p0/p1/p3 = value already in percent; f0 = fraction shown as %; pt = fraction shown as points; s0/s1 seconds;
#      usd; int.  The number box next to each slider accepts values outside the slider range (the server clamps to RANGES).
CONTROLS = [
    ("min_confidence", "Signal & timing", "Min confidence", "num", 30, 95, 1, "p0",
     "How sure the signal (Terry's call, or my momentum model) must be before I consider a trade. Higher = fewer, pickier trades."),
    ("min_btc_move", "Signal & timing", "Min BTC move from target", "num", 0, 0.1, 0.001, "p3",
     "How far BTC must already be from the target, on the side I want, before I enter. 0.020% is about $13 at today's price. Lower = enters sooner and on weaker moves."),
    ("terry_weight", "Signal & timing", "Terry weight in win chance", "num", 0, 1, 0.05, "f0",
     "Terry Calls mode only: how much Terry's confidence counts versus my own volatility model when estimating the win chance. 50% = equal mix."),
    ("entry_min_sec", "Signal & timing", "Start entering at", "num", 0, 120, 1, "s0",
     "Seconds after the round opens before I'm allowed to enter. Very early the target gap is tiny and noisy."),
    ("entry_max_sec", "Signal & timing", "Stop entering after", "num", 20, 240, 1, "s0",
     "Seconds into the round after which I stop opening new trades. Later entries have less time to work."),
    ("confirm_sec", "Confirmation & gates", "Must hold side for", "num", 0, 15, 0.5, "s1",
     "BTC must stay on the same side of the target this long (and the last 8 seconds must be sloping my way) before I enter. Filters flickers."),
    ("follow_recent_rounds", "Signal & timing", "Follow the last N rounds", "num", 0, 5, 1, "int",
     "Only trade in the direction the last N rounds went (their results plus Terry's final lean in each). "
     "Winston never waits for Terry's live call. 0 = off."),
    ("max_vol_5m", "Confirmation & gates", "Skip when BTC is jumpy", "num", 0, 0.3, 0.005, "p3",
     "Skip entries while BTC's recent 1-second swings, scaled to 5 minutes, are bigger than this. Calm markets suit "
     "quick scalps; whipsaw markets stop them out. 0 = off."),
    ("chop_lookback_sec", "Confirmation & gates", "Chop look-back", "num", 5, 120, 5, "s0",
     "How many seconds back I count how often BTC crossed the target line."),
    ("max_chop_crosses", "Confirmation & gates", "Max target crosses", "num", 0, 6, 1, "int",
     "If BTC crossed the target more than this many times in the look-back, it's noise, not momentum, and I skip."),
    ("align_min_odds", "Confirmation & gates", "Market must agree at least", "num", 0.3, 0.9, 0.01, "f0",
     "The contract I want must be priced at least this high by the market, so I'm not betting against the crowd."),
    ("max_spread", "Confirmation & gates", "Max spread", "num", 0.005, 0.2, 0.005, "pt",
     "Biggest gap allowed between the buy price and the sell price. A wide spread eats your profit the moment you enter."),
    ("knife_pts", "Confirmation & gates", "Falling-knife drop", "num", 0, 0.3, 0.01, "pt",
     "If the contract I want fell by this many points in the knife window, I skip it (price is collapsing)."),
    ("knife_window_sec", "Confirmation & gates", "Falling-knife window", "num", 1, 30, 1, "s0",
     "How many seconds back I look for a fast price drop."),
    ("vol_lookback_sec", "Confirmation & gates", "Volatility look-back", "num", 15, 300, 5, "s0",
     "Seconds of recent BTC movement used to measure how jumpy the market is for the win-chance math."),
    ("min_entry_price", "Price & edge", "Min price I'll pay", "num", 0, 0.8, 0.01, "f0",
     "I won't buy a contract cheaper than this. Very cheap contracts are cheap for a reason."),
    ("max_entry_price", "Price & edge", "Max price I'll pay", "num", 0.5, 0.97, 0.01, "f0",
     "I won't buy a contract more expensive than this. Expensive contracts leave little room to profit."),
    ("min_edge", "Price & edge", "Min edge vs cost", "num", 0, 0.2, 0.005, "pt",
     "My estimated win chance minus what the contract costs (with fees) must be at least this many points."),
    ("min_win_prob", "Price & edge", "Min win chance", "num", 0.5, 0.95, 0.01, "f0",
     "Absolute floor on my estimated win chance, on top of the edge check."),
    ("max_trades_per_window", "Round limits", "Max trades per round", "num", 1, 6, 1, "int",
     "Most trades I may open in one 5-minute round."),
    ("max_window_losses", "Round limits", "Max losses per round", "num", 1, 6, 1, "int",
     "After this many losing trades in a round I stop trading until the next one."),
    ("reentry_cooldown_sec", "Round limits", "Cooldown after an exit", "num", 0, 60, 1, "s0",
     "Seconds to wait after any exit before another entry in the same round."),
    ("after_loss_cooldown_sec", "Round limits", "Cooldown after a loss", "num", 0, 300, 5, "s0",
     "Longer wait used instead when the last exit was a loss."),
    ("allow_reentry_after_loss", "Round limits", "Re-buy the same side after a loss", "bool", 0, 1, 1, "bool",
     "OFF (default): once a side loses in a round I won't buy it again that round. ON: I may, subject to the trade and loss limits above."),
    ("allow_flip", "Round limits", "Flip to the other side after a loss", "bool", 0, 1, 1, "bool",
     "OFF (default): after a loss in a round I don't switch to the opposite side. ON: I may, subject to the trade and loss limits above."),
    ("loss_streak_pause", "Round limits", "Losses in a row before pausing", "num", 1, 10, 1, "int",
     "Losing-streak breaker: this many losing trades in a row makes me sit out the next rounds."),
    ("streak_pause_windows", "Round limits", "Rounds to sit out", "num", 0, 12, 1, "int",
     "How many full rounds I sit out when the breaker trips. 0 turns the breaker off."),
    ("take_profit", "Exits", "Take profit", "num", 0.02, 0.3, 0.01, "pt",
     "Sell when the sell price is this many points above what I paid (never above the Max sell target below)."),
    ("stop_loss", "Exits", "Emergency stop", "num", 0.03, 0.4, 0.01, "pt",
     "Sell if the contract price falls this many points below what I paid (after the minimum hold)."),
    ("max_tp_price", "Exits", "Max sell target", "num", 0.8, 0.99, 0.01, "f0",
     "Contracts can't go past 100%, so a target near 99% rarely fills. Take profit is capped here, and I won't enter if the target wouldn't fit under it."),
    ("exit_confirm_sec", "Exits", "Take-profit must hold for", "num", 0, 5, 0.5, "s1",
     "The sell price must stay at the take-profit level this many seconds before I sell. 0 = sell instantly. A pause can catch a slightly better price but may also miss the exit; test on paper first."),
    ("scalp_mode", "Exits", "Scalp mode", "bool", 0, 1, 1, "bool",
     "ON: take the fixed profit and go. OFF: ride winners with a trailing stop instead."),
    ("trail_pct", "Exits", "Trailing give-back", "num", 0.01, 0.3, 0.01, "pt",
     "Scalp mode OFF only: sell after the price drops this many points from its best."),
    ("hold_to_settle_price", "Exits", "Ride to the end above", "num", 0.8, 1, 0.01, "f0",
     "If the contract is priced above this and BTC is on my side, I skip the time exit and let it settle."),
    ("force_exit_sec", "Exits", "Time exit at", "num", 30, 290, 5, "s0",
     "Seconds into the round when I close any open trade (unless riding a near-certain winner)."),
    ("inval_buffer_pct", "Exits", "Gap flip buffer", "num", 0, 0.1, 0.005, "p3",
     "How far BTC must go to the wrong side of the target before I treat my trade as invalidated."),
    ("inval_hold_sec", "Exits", "Gap flip must last", "num", 0, 20, 0.5, "s1",
     "BTC must stay on the wrong side this long before I exit. Prevents selling on a single spike."),
    ("rev_exit_pct", "Exits", "Quick exit if BTC reverses", "num", 0, 0.1, 0.005, "p3",
     "Sell right away if BTC moves this far against my side within the reversal window. The odds trail BTC by about "
     "a second, so this gets out before the contract price drops. 0 = off."),
    ("rev_window_sec", "Exits", "Reversal window", "num", 1, 10, 1, "s0",
     "How many seconds back the quick exit measures BTC's move."),
    ("min_hold_sec", "Exits", "Minimum hold", "num", 0, 20, 0.5, "s1",
     "The emergency stop can't fire until I've held this long. Stops instant knee-jerk exits."),
    ("manual_hands_off", "Exits", "Hands-off my manual trades", "bool", 0, 1, 1, "bool",
     "ON: if you buy by hand, I never auto-sell it. You use Cash out, or it settles at the end of the round (full win or full loss). OFF: my normal exit rules apply to it too."),
    ("stake_usd", "Stake & live safety", "Stake per trade", "num", 1, 500, 1, "usd",
     "Dollars per trade. In live mode it is also limited by the caps below."),
    ("fee_pct", "Stake & live safety", "Fee estimate", "num", 0, 10, 0.1, "p1",
     "Percent of the stake charged as fees in paper P&L and in my edge math."),
    ("max_daily_loss", "Stake & live safety", "Daily loss limit (live)", "num", 1, 1000, 1, "usd",
     "If today's live losses reach this, live trading switches itself back to paper."),
    ("max_live_stake", "Stake & live safety", "Max live stake", "num", 1, 500, 1, "usd",
     "Hard cap on dollars per live trade, whatever the stake slider says."),
    ("max_stake_pct_balance", "Stake & live safety", "Max % of balance per trade", "num", 0, 100, 1, "p0",
     "Live trades never use more than this share of your linked balance. 0 = no percentage cap."),
]
# Plain-English version of every control, for people new to trading (shown on hover, or tap in Explain mode).
# A "point" is one cent on a $1 contract: buying at 55% and selling at 65% is +10 points.
EASY_HELP = {
    "min_confidence": "How sure Winston's signal must be before it thinks about buying. Higher means fewer, pickier trades.",
    "min_btc_move": "How far Bitcoin must already be past the price to beat before Winston buys. Bigger means it waits "
                    "for a clearer move.",
    "terry_weight": "How much Terry's opinion counts when Winston guesses its chance of winning (Smart and Terry modes).",
    "entry_min_sec": "How many seconds into each 5-minute round Winston waits before it may buy.",
    "entry_max_sec": "After this many seconds into the round, Winston stops buying. Late buys have less time to work.",
    "confirm_sec": "Bitcoin must stay on the same side for this many seconds before Winston buys. Filters out flickers.",
    "follow_recent_rounds": "Only buy in the direction the last few rounds went. 0 turns this off.",
    "max_vol_5m": "Skip buying while Bitcoin is bouncing around wildly. 0 turns this off.",
    "chop_lookback_sec": "How far back Winston looks when counting how often Bitcoin crossed the price to beat.",
    "max_chop_crosses": "If Bitcoin crossed the price to beat more often than this lately, it's too choppy and Winston "
                        "skips.",
    "align_min_odds": "The side Winston buys must already cost at least this much, so it isn't betting against "
                      "everyone else.",
    "max_spread": "The biggest gap allowed between the buying price and the selling price. A big gap costs money the "
                  "moment you buy.",
    "knife_pts": "Skip a side whose price just dropped this many points (a \"falling knife\").",
    "knife_window_sec": "How many seconds back Winston checks for that sudden price drop.",
    "vol_lookback_sec": "How many seconds of Bitcoin movement Winston uses to judge how jumpy the market is.",
    "min_entry_price": "The cheapest price Winston will pay. 40% means 40 cents for a contract that pays $1 if it wins.",
    "max_entry_price": "The most Winston will pay. Expensive contracts win more often but earn very little.",
    "min_edge": "Winston's guess of its chance to win must beat the price by at least this many points.",
    "min_win_prob": "The lowest chance of winning (Winston's own estimate) it will accept before buying.",
    "max_trades_per_window": "The most trades Winston may make in one 5-minute round.",
    "max_window_losses": "After this many losing trades in one round, Winston waits for the next round.",
    "reentry_cooldown_sec": "Seconds Winston waits after selling before it may buy again in the same round.",
    "after_loss_cooldown_sec": "A longer wait used after a losing trade.",
    "allow_reentry_after_loss": "Let Winston buy the same side again after it lost on that side this round.",
    "allow_flip": "Let Winston buy the opposite side after a loss this round.",
    "loss_streak_pause": "After this many losing trades in a row, Winston takes a break.",
    "streak_pause_windows": "How many 5-minute rounds that break lasts. 0 means no break.",
    "take_profit": "Sell once the price is this many points above what Winston paid. 10 points means buy at 55%, "
                   "sell at 65%.",
    "stop_loss": "Safety net: sell if the price falls this many points below what Winston paid.",
    "max_tp_price": "Winston never aims to sell above this price, because prices near 100% rarely find a buyer.",
    "exit_confirm_sec": "How long the profit target must hold before Winston sells. 0 sells right away.",
    "scalp_mode": "On: take the set profit and get out. Off: let winning trades run and sell when they start to drop.",
    "trail_pct": "Only with Scalp mode off: sell once the price drops this many points from its best.",
    "hold_to_settle_price": "If a trade is winning and priced above this, Winston keeps it to the end of the round "
                            "instead of selling. 100% means never.",
    "force_exit_sec": "At this many seconds into the round, Winston sells anything still open.",
    "inval_buffer_pct": "How far Bitcoin must cross to the wrong side of the price to beat before Winston treats the "
                        "trade as broken.",
    "inval_hold_sec": "How long Bitcoin must stay on the wrong side before Winston sells.",
    "rev_exit_pct": "Quick exit: if Bitcoin suddenly turns against the trade by this much, sell at once, before the "
                    "price catches up. 0 turns it off.",
    "rev_window_sec": "How many seconds the quick exit watches.",
    "min_hold_sec": "The safety-net sell can't happen in the first few seconds after buying.",
    "manual_hands_off": "On: trades you make yourself are never sold by Winston. Off: Winston manages them too.",
    "stake_usd": "How many dollars each trade uses.",
    "fee_pct": "An estimate of trading fees, taken out of practice results.",
    "max_daily_loss": "Real money only: if you lose this much in a day, Winston switches back to practice mode.",
    "max_live_stake": "Real money only: the most dollars any single real trade can use.",
    "max_stake_pct_balance": "Real money only: the most of your account balance a single trade can use.",
}
# Simple view shows only these sliders (presets still set everything).
SIMPLE_KEYS = ["stake_usd", "take_profit", "stop_loss", "max_trades_per_window"]
# Controlled by dedicated buttons in the header / controls tab, so not in the slider list.
INTERNAL_KEYS = {"live_trading", "paused", "signal_source", "winston_veto", "engine"}
STAKE_KEYS = {"stake_usd", "fee_pct", "max_daily_loss", "max_live_stake", "max_stake_pct_balance"}
PRESET_KEYS = [c[0] for c in CONTROLS if c[0] not in STAKE_KEYS] + ["engine"]  # presets pick the engine too
SCHEMA_JSON = [{"key": k, "group": g, "label": lb, "kind": kd, "min": lo, "max": hi, "step": stp, "fmt": f, "help": h,
                "easy": EASY_HELP.get(k, ""), "simple": k in SIMPLE_KEYS}
               for (k, g, lb, kd, lo, hi, stp, f, h) in CONTROLS]


def _preset(**over: Any) -> Dict[str, Any]:
    v = {k: DEFAULT_CONFIG[k] for k in PRESET_KEYS}
    v.update(over)
    return v


# Every preset sets EVERY preset key, so applying one visibly moves every slider.
PRESET_LIST = [
    {"id": "hold", "label": "Hold to the end", "emoji": "", "blurb": "Recommended for Polymarket US. One buy a round "
     "(15-240s) when the model beats the US price by 7+ pts after fees. Sells at 93c "
     "or when the model falls under 25%. The only setup that made money after US fees in the US lab.",
     "values": _preset(engine="hold", entry_min_sec=15, entry_max_sec=240, max_trades_per_window=1, min_edge=0.07,
                       min_entry_price=0.30, max_entry_price=0.90, allow_reentry_after_loss=False, allow_flip=False)},
    {"id": "default", "label": "Early scalp", "emoji": "⚖️", "blurb": "Recommended. Enters in the first 75s on quality setups. Up to 2 trades.",
     "values": _preset()},
    {"id": "mine", "label": "My settings", "emoji": "", "blurb": "Lukas's own settings (from his Nov 28 screenshot): enters from second 0, one trade per round, +6c quick sell, tight stop, never rides to 95-99%.",
     "values": _preset(min_btc_move=0.0, min_confidence=0, min_win_prob=0.62, entry_min_sec=0, entry_max_sec=299,
                       max_entry_price=0.86, min_entry_price=0.29, confirm_sec=2.5, min_edge=0.02, align_min_odds=0.375,
                       max_spread=0.05, take_profit=0.06, stop_loss=0.055, trail_pct=0.07, max_chop_crosses=2,
                       max_trades_per_window=1, allow_reentry_after_loss=False, allow_flip=True,
                       inval_buffer_pct=0.015, inval_hold_sec=1.5, min_hold_sec=2.0, hold_to_settle_price=1.0,
                       force_exit_sec=299, reentry_cooldown_sec=0, after_loss_cooldown_sec=12, max_window_losses=10,
                       knife_pts=0.05, knife_window_sec=6, terry_weight=0.25, vol_lookback_sec=90)},
    {"id": "patient", "label": "Patient", "emoji": "🧘", "blurb": "Picky. 1 trade, longer window, small TP.",
     "values": _preset(min_btc_move=0.02, min_confidence=62, min_win_prob=0.64, entry_min_sec=20, entry_max_sec=90,
                       max_entry_price=0.70, min_entry_price=0.40, confirm_sec=3, min_edge=0.03, align_min_odds=0.55,
                       max_spread=0.03, take_profit=0.06, stop_loss=0.10, trail_pct=0.04, max_chop_crosses=1,
                       max_trades_per_window=1, allow_reentry_after_loss=False, allow_flip=False)},
    {"id": "scalper", "label": "Scalper", "emoji": "⚡", "blurb": "Quick in-and-out. Up to 2 trades, may flip after a loss.",
     "values": _preset(min_btc_move=0.006, min_confidence=55, min_win_prob=0.58, entry_min_sec=5, entry_max_sec=75,
                       max_entry_price=0.72, min_entry_price=0.40, confirm_sec=1.5, min_edge=0.01, align_min_odds=0.50,
                       max_spread=0.04, take_profit=0.06, stop_loss=0.12, trail_pct=0.04, max_chop_crosses=2,
                       max_trades_per_window=2, allow_reentry_after_loss=False, allow_flip=True)},
    {"id": "hunter", "label": "Hunter", "emoji": "🎯", "blurb": "Most active. Up to 3 trades, loosest gates, re-enters.",
     "values": _preset(min_btc_move=0.003, min_confidence=50, min_win_prob=0.55, entry_min_sec=3, entry_max_sec=120,
                       max_entry_price=0.78, min_entry_price=0.30, confirm_sec=1, min_edge=0, align_min_odds=0.45,
                       max_spread=0.06, take_profit=0.06, stop_loss=0.12, trail_pct=0.04, max_chop_crosses=3,
                       max_trades_per_window=3, max_window_losses=2, after_loss_cooldown_sec=15,
                       allow_reentry_after_loss=True, allow_flip=True)},
]


def check_schema() -> list:
    """Self-check: the schema, DEFAULT_CONFIG, RANGES and presets must agree. Returns a list of problems."""
    bad, keys = [], [c[0] for c in CONTROLS]
    for k in DEFAULT_CONFIG:
        if k not in keys and k not in INTERNAL_KEYS:
            bad.append(f"{k} is in DEFAULT_CONFIG but not in the controls schema")
    for k in keys:
        if k not in DEFAULT_CONFIG:
            bad.append(f"{k} is in the schema but not in DEFAULT_CONFIG")
    if len(set(keys)) != len(keys):
        bad.append("duplicate keys in the schema")
    for k in keys:
        if not EASY_HELP.get(k):
            bad.append(f"{k} has no plain-English explanation in EASY_HELP")
    for (k, _g, _l, kind, lo, hi, _s, _f, _h) in CONTROLS:
        if kind == "bool" and k not in BOOL_KEYS:
            bad.append(f"{k} is a bool control but not in BOOL_KEYS")
        if kind == "num" and k in RANGES and not (RANGES[k][0] <= lo and hi <= RANGES[k][1]):
            bad.append(f"{k} slider range {lo}-{hi} exceeds server range {RANGES[k]}")
    for p in PRESET_LIST:
        if set(p["values"]) != set(PRESET_KEYS):
            bad.append(f"preset {p['id']} does not set every preset key")
        for k, v in p["values"].items():
            if k in RANGES and not (RANGES[k][0] <= v <= RANGES[k][1]):
                bad.append(f"preset {p['id']}: {k}={v} outside the server range")
    return bad


cfg: Dict[str, Any] = dict(DEFAULT_CONFIG)
cfg_meta = {"version": 0, "updated": time.time()}
SCHEMA = 6  # bump when defaults change meaning; older saved exit/risk settings are then reset
RESET_KEYS = {"stop_loss", "take_profit", "min_hold_sec", "trail_pct", "max_trades_per_window", "reentry_cooldown_sec",
              "min_confidence", "min_entry_price", "max_entry_price", "inval_buffer_pct", "inval_hold_sec",
              "entry_min_sec", "entry_max_sec", "force_exit_sec", "min_btc_move", "min_win_prob"}

st: Dict[str, Any] = {
    "btc": None, "btc_ts": 0.0, "feed_source": "starting", "latency_ms": None,
    "ticks": deque(maxlen=600), "history": [], "odds_hist": [],
    "window_start": None, "window_open": None, "open_source": "", "partial": False,
    "win_trades": {}, "win_losses": {}, "side_block": {}, "last_exit_loss": False, "basis": 0.0, "pm_basis": deque(maxlen=12),
    "loss_streak": 0, "pause_until": 0.0, "tick_buf": [], "rounds": [], "cfg_backups": [], "my_presets": [],
    "prefs": {"view": "pro"},"decisions": [], "entry_fails": {}, "round_terry": None, "round_mom": None, "round_terry_lean": None,
    "mid_hist": deque(maxlen=400), "gates": [], "eval": {}, "side_since": {"side": None, "since": 0.0}, "last_exit_ts": 0.0, "entry_block_until": 0.0,
    "terry": None, "terry_status": "starting", "terry_key": None,
    "gamma": {}, "gamma_status": "starting", "clob": None, "clob_status": "starting",
    "books": {}, "pm_last_msg": 0.0, "pm_sub": set(), "pm_status": "starting",
    "last_quote": None, "last_move": 0.0, "signal": None,
    "position": None, "trades": [], "chat": [], "logs": [], "now_thinking": "Starting up…",
    "client": None, "creds": None, "live_error": "", "close_fail_ts": 0.0, "last_kind": {},
    "account": {"status": "not linked"},
    "src_count": Counter(), "ws_reason": "starting", "ws_rej": Counter(), "diag_last": {},
    "lock": None, "evt": None, "acct_evt": None,
    "lab_status": "not run yet", "lab_running": False, "us_scan": None,
    "us_series": None, "us_routes": {}, "us_last_miss": None, "us_crypto_series": None,
    "us_long_is": None, "us_long_votes": [], "us_cmp_ws": None,
    "community_status": "not run yet", "community_running": False, "shared_presets": [],
    "logs_shared": [], "chat_shared": [], "last_kind_shared": {}, "prev_quote": None, "prev_ws": None,
    "user_ws": None, "ctx_lock": None, "mkt_client": None,
    "us_watch": {}, "usq": {},  # US markets with an open live trade -> their best bid/ask (Up terms), polled
    "us_now": None, "us_T": {},  # this round on Polymarket US (Up bid/ask, polled ~1/s) + its estimated start price
    "us_rec": {},  # per round: seconds recorded with a Polymarket US price, and the first such second
    "us_book": {}, "us_ws_alive": 0.0,  # Polymarket US order books pushed over its WebSocket (slug -> best bid/ask)
}


# ================================================================ ACCOUNTS ==
# Everyone who signs up gets their own Winston: own settings, presets, paper/live trades, position and exchange keys.
# Market data (BTC feed, odds, Terry, rounds, the lab) is shared. The owner's Winston lives in the module globals
# `cfg` / `st`; another person's Winston is swapped into those same globals while the engine or a web request works
# for them, under one lock (`as_user`), so every existing function works unchanged for every person.
OWNER = "owner"
USERS_DIR = DATA_DIR / "users"
TERMS = json.loads((BASE_DIR / "terms.json").read_text())
def app_secret() -> str:
    """Key material for encrypting people's exchange keys: APP_SECRET if set, otherwise a random secret created once
    and kept on the private data volume (so changing the owner key never locks anyone out)."""
    env = os.environ.get("APP_SECRET", "").strip()
    if env:
        return env
    p = DATA_DIR / "app_secret.key"
    try:
        if p.exists():
            return p.read_text().strip()
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        val = secrets.token_urlsafe(48)
        p.write_text(val)
        os.chmod(p, 0o600)
        return val
    except Exception:  # noqa: BLE001
        return ADMIN_TOKEN_ENV


ACC = acc_mod.Accounts(DATA_DIR, app_secret(), TERMS["version"], TERMS["live_risk"]["version"])
USER_KEYS = ("position", "trades", "win_trades", "win_losses", "side_block", "last_exit_loss", "last_exit_ts",
             "loss_streak", "pause_until", "decisions", "entry_fails", "entry_block_until", "gates", "eval", "signal",
             "side_since", "client", "creds", "account", "live_error", "close_fail_ts", "chat", "now_thinking",
             "last_kind", "my_presets", "cfg_backups", "logs", "lock", "user_ws", "prefs")
CTX: Dict[str, Dict[str, Any]] = {OWNER: {}}  # uid -> parked {"cfg", "meta", "st"} (the active one lives in the globals)
ACTIVE = {"uid": OWNER}


def fresh_user_state() -> Dict[str, Any]:
    return {"position": None, "trades": [], "win_trades": {}, "win_losses": {}, "side_block": {},
            "last_exit_loss": False, "last_exit_ts": 0.0, "loss_streak": 0, "pause_until": 0.0, "decisions": [],
            "entry_fails": {}, "entry_block_until": 0.0, "gates": [], "eval": {}, "signal": None,
            "side_since": {"side": None, "since": 0.0}, "client": None, "creds": None,
            "account": {"status": "not linked"}, "live_error": "", "close_fail_ts": 0.0, "chat": [],
            "now_thinking": "Getting ready...", "last_kind": {}, "my_presets": [], "cfg_backups": [], "logs": [],
            "lock": asyncio.Lock(), "user_ws": None, "prefs": {"view": "simple"}}  # new people start in Simple view


def user_name(uid: str) -> str:
    if uid == OWNER:
        return "owner"
    u = ACC.get(uid)
    return u["username"] if u else uid


def _swap(uid: str) -> None:
    cur = ACTIVE["uid"]
    if uid == cur:
        return
    CTX[cur] = {"cfg": dict(cfg), "meta": dict(cfg_meta), "st": {k: st[k] for k in USER_KEYS}}
    nxt = CTX[uid]
    cfg.clear()
    cfg.update(nxt["cfg"])
    cfg_meta.clear()
    cfg_meta.update(nxt["meta"])
    for k in USER_KEYS:
        st[k] = nxt["st"][k]
    ACTIVE["uid"] = uid


@asynccontextmanager
async def as_user(uid: str):
    """Run a block as this person's Winston. Always hands control back to the owner's Winston afterwards."""
    if uid not in CTX:
        raise HTTPException(status_code=401, detail="Please log in again.")
    async with st["ctx_lock"]:
        _swap(uid)
        try:
            yield
        finally:
            _swap(OWNER)


def user_file(uid: str) -> Path:
    return USERS_DIR / f"{re.sub(r'[^A-Za-z0-9_-]', '', uid)}.json"


def clean_prefs(raw: Dict[str, Any], base: Dict[str, Any]) -> Dict[str, Any]:
    """Per-account dashboard preferences (only known keys and values are kept)."""
    out = dict(base)
    if raw.get("view") in ("simple", "pro"):
        out["view"] = raw["view"]
    return out


def load_user(uid: str) -> None:
    """Create (or reload) a person's parked Winston from their file."""
    ust = fresh_user_state()
    ucfg = {**DEFAULT_CONFIG, "live_trading": False}
    try:
        p = user_file(uid)
        if p.exists():
            data = json.loads(p.read_text())
            ust["trades"] = list(data.get("trades", []))[-2000:]
            ust["my_presets"] = [x for x in data.get("my_presets", []) if isinstance(x, dict)][:30]
            ust["cfg_backups"] = list(data.get("cfg_backups", []))[-10:]
            ust["loss_streak"] = int(data.get("loss_streak") or 0)
            ust["pause_until"] = float(data.get("pause_until") or 0.0)
            if isinstance(data.get("prefs"), dict):
                ust["prefs"] = clean_prefs(data["prefs"], ust["prefs"])
            if isinstance(data.get("position"), dict):
                ust["position"] = data["position"]
            for k, v in (data.get("config") or {}).items():
                if k in ucfg and k != "live_trading":
                    try:
                        ucfg[k] = clean_value(k, v)
                    except Exception:  # noqa: BLE001
                        pass
    except Exception as e:  # noqa: BLE001
        print(f"Could not load account {uid}: {e}", flush=True)
    keys = ACC.load_keys(uid)
    if keys:
        ust["creds"] = keys
    CTX[uid] = {"cfg": ucfg, "meta": {"version": 0, "updated": time.time()}, "st": ust}


# ================================================================= HELPERS ==
def add_log(msg: str) -> None:
    """A log line for the person whose Winston is active (their own trades, errors, settings)."""
    line = f"[{time.strftime('%H:%M:%S')}] {msg}"
    st["logs"].insert(0, line)
    del st["logs"][80:]
    if ACTIVE["uid"] == OWNER:  # other people's lines stay in their own Winston, out of the owner's server log
        print(line, flush=True)


def log_shared(msg: str) -> None:
    """A log line about the market itself (rounds, odds feed, lab), shown to everyone."""
    line = f"[{time.strftime('%H:%M:%S')}] {msg}"
    st["logs_shared"].insert(0, line)
    del st["logs_shared"][80:]
    print(line, flush=True)


def log_event(kind: str, **data: Any) -> None:
    """Structured JSONL audit trail (entries, exits, breaker, config, errors)."""
    try:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        if EVENT_FILE.exists() and EVENT_FILE.stat().st_size > 5_000_000:
            EVENT_FILE.replace(EVENT_FILE.with_suffix(".jsonl.1"))
        target = EVENT_FILE
        if ACTIVE["uid"] != OWNER:  # other people's events go to their own file, never into the owner's
            data = {"user": user_name(ACTIVE["uid"]), **data}
            target = COMMUNITY_EVENTS
        with target.open("a") as f:
            f.write(json.dumps({"ts": round(time.time(), 3), "kind": kind, **data}, default=str) + "\n")
    except Exception:  # noqa: BLE001
        pass


def say(who: str, kind: str, text: str, tone: str = "wait") -> None:
    if who == "winston":
        st["now_thinking"] = text
    box, seen = (st["chat"], st["last_kind"]) if who == "winston" else (st["chat_shared"], st["last_kind_shared"])
    if seen.get(who) == kind:
        return
    seen[who] = kind
    box.append({"ts": time.time(), "who": who, "text": text, "tone": tone})
    del box[:-80]


def think(kind: str, text: str, tone: str = "wait") -> None:
    say("winston", kind, text, tone)


def pc(p: float) -> str:
    return f"{p * 100:.0f}%"


def window_of(t: float) -> int:
    return int(t // WINDOW) * WINDOW


norm_cdf = strat.norm_cdf


def est_probs(move_pct: float, left: float):
    sigma = EST_VOL_PCT * math.sqrt(max(left, 3.0) / WINDOW)
    p = min(0.98, max(0.02, norm_cdf(move_pct / sigma)))
    return p, 1.0 - p


def norm_price(v: Any) -> Optional[float]:
    try:
        p = float(v)
    except (TypeError, ValueError):
        return None
    if p > 1.5:
        p /= 100.0
    return p if 0.0 < p < 1.0 else None


def norm_side(v: Any) -> Optional[str]:
    if isinstance(v, dict):
        v = v.get("side")
    s = str(v or "").strip().upper()
    if s.startswith("UP") or s in ("YES", "LONG", "BULLISH"):
        return "UP"
    if s.startswith("DOWN") or s in ("NO", "SHORT", "BEARISH"):
        return "DOWN"
    return None


def norm_conf(v: Any) -> Optional[float]:
    try:
        c = float(v)
    except (TypeError, ValueError):
        return None
    if c <= 1.0:
        c *= 100.0
    return round(c, 1)


def price_class(source: str) -> str:
    return "estimated" if source == "estimated" else "real"


def trade_date(t: Dict[str, Any]):
    return datetime.fromtimestamp(t["closed_at"], TZ).date()


def hist_price_at(ts: int) -> Optional[float]:
    """Raw Coinbase price at a window boundary, from the per-second history."""
    for t, p in st["history"]:
        if ts - 2 <= t <= ts + 1:
            return p
    return None


def btc_adj() -> Optional[float]:
    """Coinbase price shifted by this window's basis so it lines up with the market's target source."""
    return None if st["btc"] is None else st["btc"] + st["basis"]


def odds_drop(side: str, secs: float) -> float:
    """How many points this side's price fell over the last `secs` seconds (falling-knife detector)."""
    now, k, cur, past = time.time(), (1 if side == "UP" else 2), None, None
    for rec in reversed(st["mid_hist"]):
        if cur is None:
            cur = rec[k]
        if now - rec[0] >= secs:
            past = rec[k]
            break
    return (past - cur) if past is not None and cur is not None else 0.0


fill_px = strat.fill_px


def to_plain(o: Any) -> Any:
    for n in ("model_dump", "dict"):
        f = getattr(o, n, None)
        if callable(f):
            try:
                return f()
            except Exception:  # noqa: BLE001
                pass
    return o if isinstance(o, (dict, list, str, int, float)) else getattr(o, "__dict__", {})


def _num(v: Any) -> Optional[float]:
    if isinstance(v, dict):
        return _num(v.get("value", v.get("amount")))
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def find_num(obj: Any, names: set, depth: int = 0) -> Optional[float]:
    """Search a nested SDK response for the first numeric field whose name is in `names`."""
    if depth > 4:
        return None
    if isinstance(obj, dict):
        for k, v in obj.items():
            if str(k).lower().replace("_", "") in names:
                n = _num(v)
                if n is not None:
                    return n
        for v in obj.values():
            r = find_num(v, names, depth + 1)
            if r is not None:
                return r
    elif isinstance(obj, list):
        for v in obj[:20]:
            r = find_num(v, names, depth + 1)
            if r is not None:
                return r
    return None


def clean_value(key: str, value: Any) -> Any:
    if key in RANGES:
        lo, hi = RANGES[key]
        v = min(hi, max(lo, float(value)))
        return int(round(v)) if key in INT_KEYS else v
    if key == "engine":
        if value not in ("winston", "hold"):
            raise ValueError("engine must be 'winston' or 'hold'")
        return value
    if key == "signal_source":
        if value not in ("smart", "terrycalls", "momentum"):
            raise ValueError("signal_source must be 'smart', 'terrycalls' or 'momentum'")
        return value
    if key in BOOL_KEYS:
        return bool(value)
    raise ValueError(f"unknown setting {key}")


def set_cfg(key: str, value: Any) -> None:
    cfg[key] = clean_value(key, value)
    cfg_meta["version"] += 1
    cfg_meta["updated"] = time.time()


def save_state() -> None:
    if ACTIVE["uid"] != OWNER:
        return save_user_state()
    try:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        cur = {**cfg, "live_trading": False}
        bk = st.setdefault("cfg_backups", [])
        if not bk or {k: v for k, v in bk[-1]["config"].items()} != cur:
            bk.append({"ts": int(time.time()), "config": cur})
            del bk[:-10]
        payload = {"schema": SCHEMA, "trades": st["trades"][-2000:], "config": cur, "position": st["position"],
                   "loss_streak": st["loss_streak"], "pause_until": st["pause_until"], "us_long_is": st["us_long_is"],
                   "rounds": st.get("rounds", [])[-200:], "cfg_backups": bk, "my_presets": st.get("my_presets", []),
                   "prefs": st["prefs"]}
        tmp = STATE_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps(payload))
        tmp.replace(STATE_FILE)
    except Exception as e:  # noqa: BLE001
        add_log(f"Could not save state: {e}")


def save_user_state() -> None:
    """The active (non-owner) person's own file: settings, presets, trades, open position."""
    uid = ACTIVE["uid"]
    try:
        USERS_DIR.mkdir(parents=True, exist_ok=True)
        cur = {**cfg, "live_trading": False}
        bk = st["cfg_backups"]
        if not bk or bk[-1]["config"] != cur:
            bk.append({"ts": int(time.time()), "config": cur})
            del bk[:-10]
        payload = {"trades": st["trades"][-2000:], "config": cur, "my_presets": st["my_presets"], "cfg_backups": bk,
                   "position": st["position"], "loss_streak": st["loss_streak"], "pause_until": st["pause_until"],
                   "prefs": st["prefs"]}
        p = user_file(uid)
        tmp = p.with_suffix(".tmp")
        tmp.write_text(json.dumps(payload, default=str))
        tmp.replace(p)
    except Exception as e:  # noqa: BLE001
        print(f"Could not save account {uid}: {e}", flush=True)


def load_state() -> None:
    try:
        if STATE_FILE.exists():
            data = json.loads(STATE_FILE.read_text())
            st["trades"] = list(data.get("trades", []))[-2000:]
            st["rounds"] = list(data.get("rounds", []))[-200:]
            st["cfg_backups"] = list(data.get("cfg_backups", []))[-10:]
            st["my_presets"] = [p for p in data.get("my_presets", []) if isinstance(p, dict) and p.get("values")][:30]
            st["loss_streak"] = int(data.get("loss_streak") or 0)
            if data.get("us_long_is") in ("UP", "DOWN"):
                st["us_long_is"] = data["us_long_is"]  # learned once; no need to re-learn after every restart
            st["pause_until"] = float(data.get("pause_until") or 0.0)
            if isinstance(data.get("prefs"), dict):
                st["prefs"] = clean_prefs(data["prefs"], st["prefs"])
            pos = data.get("position")
            if isinstance(pos, dict) and pos.get("side") and pos.get("entry"):
                st["position"] = pos  # settles by itself on the first tick if its round is already over
                add_log(f"Restored an open {pos.get('mode', 'paper')} {pos['side']} position from before the restart.")
            # Saved settings are NEVER reset by an update (that is what used to stop trading after each release).
            # Settings added in a newer version simply start at their default.
            for k, v in (data.get("config") or {}).items():
                if k in cfg and k != "live_trading":
                    try:
                        cfg[k] = clean_value(k, v)
                    except Exception:  # noqa: BLE001
                        pass
            add_log(f"Loaded {len(st['trades'])} past trades from disk.")
    except Exception as e:  # noqa: BLE001
        add_log(f"Could not load saved state: {e}")
    cfg["live_trading"] = False  # always boot into paper mode


# --------------------------------------------------------------- live status --
def creds():
    if st["creds"]:
        return st["creds"]
    if ACTIVE["uid"] != OWNER:
        return None  # other people only ever use the keys they linked themselves
    k, s = os.environ.get("POLYMARKET_KEY_ID", ""), os.environ.get("POLYMARKET_SECRET_KEY", "")
    return (k, s) if k and s else None


def linked() -> bool:
    return POLY_SDK and creds() is not None


def live_ready():
    if not POLY_SDK:
        return False, "polymarket-us SDK is not installed"
    if creds() is None:
        return False, "Polymarket keys are not linked yet"
    if ACTIVE["uid"] == OWNER:
        if not ADMIN_TOKEN_ENV:
            return False, "set an ADMIN_TOKEN environment variable first"
        return True, "ready"
    u = ACC.get(ACTIVE["uid"]) or {}
    if not u.get("live_approved"):
        return False, "the owner hasn't approved live trading for this account yet"
    if u.get("live_risk_version") != ACC.live_version:
        return False, "accept the live-trading risk disclosure first"
    return True, "ready"


def live_pnl_today() -> float:
    today = datetime.now(TZ).date()
    return sum(t["pnl"] for t in st["trades"] if t.get("mode") == "live" and trade_date(t) == today)


def loss_budget_left() -> float:
    return cfg["max_daily_loss"] + live_pnl_today()


def check_breaker() -> None:
    if cfg["live_trading"] and live_pnl_today() <= -cfg["max_daily_loss"]:
        cfg["live_trading"] = False
        cfg_meta["version"] += 1
        save_state()
        add_log("CIRCUIT BREAKER: daily live loss limit hit. Switched back to PAPER mode.")
        log_event("breaker", pnl_today=live_pnl_today(), limit=cfg["max_daily_loss"])
        think("breaker", "🛑 We hit today's loss limit, so live trading is OFF. "
                         "I'm in paper mode and still watching.", "loss")


def scoreboard(mode: str) -> Dict[str, Any]:
    today = datetime.now(TZ).date()
    ts = [t for t in st["trades"] if t.get("mode") == mode]
    total = sum(t["pnl"] for t in ts)
    day = sum(t["pnl"] for t in ts if trade_date(t) == today)
    wins = sum(1 for t in ts if t["pnl"] > 0)
    n = len(ts)
    return {"mode": mode, "pnl_today": round(day, 2), "pnl_total": round(total, 2), "trades": n,
            "wins": wins, "win_rate": round(wins / n * 100, 1) if n else 0.0,
            "avg_trade": round(total / n, 2) if n else 0.0}


def streak_info(mode: str) -> Dict[str, Any]:
    """Current win/loss streak, best streaks, and the last 10 results for this mode."""
    res = ["W" if t["pnl"] > 0 else "L" for t in st["trades"] if t.get("mode") == mode]
    kind = res[-1] if res else None
    n = 0
    for r in reversed(res):
        if r != kind:
            break
        n += 1
    best = {"W": 0, "L": 0}
    run, prev = 0, None
    for r in res:
        run = run + 1 if r == prev else 1
        prev = r
        best[r] = max(best[r], run)
    return {"kind": kind, "n": n, "best_win": best["W"], "best_loss": best["L"], "last10": res[-10:]}


# ================================================================== QUOTES ==
def terry_matches(t: Dict[str, Any], left: float) -> bool:
    sl = t["item"].get("seconds_left")
    if sl is None:
        m, ws = t["item"].get("market"), st["window_start"]
        return not (isinstance(m, str) and ws and re.search(r"\d{9,}$", m) and not m.endswith(str(ws)))
    try:
        expected = float(sl) - (time.time() - t["fetched"])
    except (TypeError, ValueError):
        return True
    return abs(expected - left) <= 25


def terry_fresh() -> Optional[Dict[str, Any]]:
    t = st["terry"]
    if t and time.time() - t["fetched"] <= 20 and not t.get("stale"):
        return t
    return None


def ws_reject(kind: str, detail: str, now: float) -> None:
    """Record WHY the order-book stream was not used (counted per round, logged at most every 10s per reason)."""
    st["ws_reason"] = f"{kind}: {detail}"
    st["ws_rej"][kind] += 1
    if now - st["diag_last"].get(kind, 0.0) >= 10:
        st["diag_last"][kind] = now
        log_shared(f"ODDS: not using the live order book ({kind}): {detail}")
        log_event("odds_reject", reason=kind, detail=detail)


def ws_quote(slug: str, now: float, diag: bool = True) -> Optional[Dict[str, Any]]:
    """Primary source: live Polymarket order-book stream (best bid/ask for both contracts)."""
    def no(kind: str, detail: str):
        if diag:
            ws_reject(kind, detail, now)
        return None

    if now - st["pm_last_msg"] > FRESH_PM_LINK:
        return no("ws_silent", f"no message from Polymarket for {now - st['pm_last_msg']:.0f}s "
                               f"(status {st['pm_status']}, {len(st['pm_sub'])} tokens subscribed)")
    tok = (st["gamma"].get(slug) or {}).get("tokens") or {}
    if not tok:
        return no("no_tokens", f"no token ids cached for {slug} yet (gamma: {st['gamma_status']})")
    u, d = st["books"].get(tok.get("up")), st["books"].get(tok.get("down"))
    if not u or not d:
        return no("no_books", f"no order book received yet (up={'yes' if u else 'NO'}, down={'yes' if d else 'NO'}; "
                              f"{len(st['pm_sub'])} tokens subscribed, {len(st['books'])} books known)")
    oldest = now - min(u.get("ts", 0), d.get("ts", 0))
    if oldest > BOOK_MAX_AGE:
        return no("stale_book", f"order book not updated for {oldest:.0f}s")
    ub, ua, db, da = u.get("bid"), u.get("ask"), d.get("bid"), d.get("ask")
    problem = strat.book_problem(ub, ua, db, da, PAIR_TOL)
    if problem:
        if max(ub or 0, db or 0) >= 0.97:
            # The round is all but decided and one side of the book is thin or empty. Quote the book as it is: falling
            # back to the REST midpoint here let paper "buy" at a stale ~50c while the book stood at 99c and "sell"
            # at 99c seconds later (Dec 2 overnight: 8 such trades, about $380 of paper profit no real order could
            # have made). At 97c+ the entry checks (max entry price) keep Winston out, as they should.
            if diag:
                st["ws_reason"] = "near_settled"
                st["ws_rej"]["near_settled"] += 1
            x = ub if (ub or 0) >= (db or 0) else round(1 - db, 4)  # Up's price
            up_b = ub if ub is not None else max(0.0, round(x - 0.01, 2))
            up_a = ua if ua is not None else min(1.0, round(x + 0.01, 2))
            return {"up": round(x, 4), "down": round(1 - x, 4), "up_bid": up_b, "up_ask": up_a,
                    "down_bid": db if db is not None else max(0.0, round(1 - up_a, 2)),
                    "down_ask": da if da is not None else min(1.0, round(1 - up_b, 2)),
                    "source": "polymarket-ws", "age": round(now - min(u["ts"], d["ts"]), 1), "near_settled": True}
        return no("invalid_book", problem)  # bad data: never traded on, REST fallback is used instead
    if diag:
        st["ws_reason"] = "ok"
    return {"up": round((ub + ua) / 2, 4), "down": round((db + da) / 2, 4),
            "up_bid": ub, "up_ask": ua, "down_bid": db, "down_ask": da,
            "source": "polymarket-ws", "age": round(now - min(u["ts"], d["ts"]), 1)}


def get_quote(left: float, move_pct: float) -> Dict[str, Any]:
    now = time.time()
    slug = f"btc-updown-5m-{st['window_start']}"
    q = ws_quote(slug, now)
    if q:
        return q
    c = st["clob"]
    if c and c["slug"] == slug and now - c["fetched"] <= FRESH_CLOB and abs(c["up"] + c["down"] - 1) <= PAIR_TOL:
        return {"up": c["up"], "down": c["down"], "source": "polymarket-live", "age": round(now - c["fetched"], 1)}
    t = terry_fresh()
    if t and now - t["fetched"] <= FRESH_TERRY and terry_matches(t, left):
        pr = t["item"].get("prices") or {}
        up, dn = norm_price(pr.get("up")), norm_price(pr.get("down"))
        if up is not None and dn is not None and abs(up + dn - 1) <= PAIR_TOL:
            return {"up": up, "down": dn, "source": "terrycalls", "age": round(now - t["fetched"], 1)}
    g = st["gamma"].get(slug)
    if (g and now - g["fetched"] <= FRESH_GAMMA and g["up"] is not None and g["down"] is not None
            and abs(g["up"] + g["down"] - 1) <= PAIR_TOL):
        return {"up": g["up"], "down": g["down"], "source": "polymarket", "age": round(now - g["fetched"], 1)}
    up, dn = est_probs(move_pct, left)
    return {"up": round(up, 3), "down": round(dn, 3), "source": "estimated", "age": 0.0}


def terry_signal(left: float) -> Dict[str, Any]:
    def none(status: str, detail: str, lean: Optional[str] = None) -> Dict[str, Any]:
        return {"source": "terrycalls", "side": None, "lean": lean, "confidence": None,
                "status": status, "detail": detail}

    if not os.environ.get("TERRY_API_KEY", "").strip():
        return none("no_key", "TERRY_API_KEY isn't set, so I can't hear Terry. Add the key or switch me to Momentum.")
    t = st["terry"]
    if not t or time.time() - t["fetched"] > 20:
        return none("unavailable", f"I can't reach Terry right now ({st['terry_status']}).")
    if t.get("stale"):
        return none("stale", "Terry's data is stale (over 30s old), so I'm not following it.")
    if not terry_matches(t, left):
        return none("waiting", "I'm waiting for Terry to publish this window.")
    item = t["item"]
    status = str(item.get("status") or "waiting").lower()
    call = item.get("call") if isinstance(item.get("call"), dict) else None
    lock = item.get("lock") if isinstance(item.get("lock"), dict) else None
    ch = lock or call
    lean = norm_side(item.get("leaning"))
    if status in ("called", "locked") and ch:
        side = norm_side(ch.get("side"))
        conf = norm_conf(ch.get("chance") if ch.get("chance") is not None else ch.get("confidence"))
        if side and conf is not None:
            word = "locked" if lock else "called"
            return {"source": "terrycalls", "side": side, "lean": side, "confidence": conf,
                    "status": status, "detail": f"Terry {word} {side} at {conf:.0f}% confidence."}
        return none(status, "Terry made a call but I couldn't read its side or confidence, so I'm skipping it.", lean)
    return none(status, f"Terry is {status}" + (f" and leaning {lean}" if lean else "")
                + ", with no call to follow yet.", lean)


def signal_snapshot(move: float, left: float) -> Dict[str, Any]:
    src = cfg["signal_source"]
    mom = strat.momentum_signal(cfg, move, left, EST_VOL_PCT)
    ter = terry_signal(left)  # always read, so Terry's track record builds up even in Momentum mode
    if ter.get("side") and st["round_terry"] is None:
        st["round_terry"] = ter["side"]  # Terry's first call this round, scored when the round ends
    if ter.get("side") or ter.get("lean"):
        st["round_terry_lean"] = ter.get("side") or ter.get("lean")  # his LATEST lean this round
    if src == "momentum":
        return mom
    if src == "terrycalls":
        return ter
    return strat.fuse_signal(cfg, mom, ter if ter.get("side") else None, st["rounds"], ter.get("lean"))


def terry_announce() -> None:
    t, ws = st["terry"], st["window_start"]
    if not t or ws is None:
        return
    if not terry_matches(t, WINDOW - (time.time() - ws)):
        return
    item = t["item"]
    status = str(item.get("status") or "waiting").lower()
    call = item.get("call") if isinstance(item.get("call"), dict) else None
    lock = item.get("lock") if isinstance(item.get("lock"), dict) else None
    ch = lock or call
    side = norm_side(ch.get("side")) if ch else None
    conf = norm_conf((ch or {}).get("chance") if (ch or {}).get("chance") is not None else (ch or {}).get("confidence"))
    lean = norm_side(item.get("leaning"))
    key = (ws, status, side or lean, None if conf is None else round(conf / 5))
    if key == st["terry_key"]:
        return
    st["terry_key"] = key
    if status == "locked" and side:
        text = f"Locked {side}" + (f" · {conf:.0f}% confidence" if conf is not None else "")
    elif status == "called" and side:
        text = f"Calling {side}" + (f" · {conf:.0f}% confidence" if conf is not None else "")
    elif lean:
        text = f"Leaning {lean}. No call yet."
    else:
        text = "No call yet. Watching this window."
    say("terry", str(key), text, "terry")


def adopt_price_to_beat() -> None:
    """Terry's price-to-beat is the market's real target. Coinbase and the market's price source differ by
    a few dollars (the "basis"), so we measure that offset at the window boundary and shift our price by it.
    That keeps the chart starting ON the target and the gap maths honest."""
    t, ws = st["terry"], st["window_start"]
    if not t or ws is None or st["open_source"].startswith(("terrycalls", "polymarket")):
        return
    if not terry_matches(t, WINDOW - (time.time() - ws)):
        return
    try:
        ptb = float(t["item"].get("price_to_beat"))
    except (TypeError, ValueError):
        return
    cb0 = hist_price_at(ws)
    if ptb <= 0 or cb0 is None or abs(ptb - cb0) / cb0 * 100 > 0.15:
        return
    st["window_open"], st["basis"] = ptb, ptb - cb0
    st["open_source"], st["partial"] = "terrycalls price-to-beat", False
    log_shared(f"Target {ptb:,.2f} from Terry; basis vs Coinbase {ptb - cb0:+.2f}")


# ============================================================ LIVE (SDK) ==
def market_client():
    """Client for read-only market data on Polymarket US (shared by everyone; uses the owner's keys when set)."""
    if st["mkt_client"] is None:
        k, s_ = os.environ.get("POLYMARKET_KEY_ID", ""), os.environ.get("POLYMARKET_SECRET_KEY", "")
        if not (k and s_ and POLY_SDK):
            return get_client()
        st["mkt_client"] = PolymarketUS(key_id=k, secret_key=s_)
    return st["mkt_client"]


def get_client():
    if st["client"] is None:
        k, s = creds()
        st["client"] = PolymarketUS(key_id=k, secret_key=s)
    return st["client"]


# --- Polymarket US market lookup ----------------------------------------------------------------------------
# The US exchange does NOT use the global "btc-updown-5m-<ts>" names (that returned 404). Its 5-minute BTC rounds
# settle on CF Benchmarks' BRTI, each end point being the AVERAGE of the 60 BRTI prices in the minute before it (the main
# Polymarket uses one price at the moment), so US odds can sit several points away from the main feed. Its rounds are
# events in the "btc" series (id 101 when this was written). Each round is matched by its exact start/end time, and
# the Up/Down direction is read from the market's own outcome text. If anything is ambiguous, live entries are refused
# (Winston never guesses which contract is "Up" with real money).
def _iso(t: float) -> str:
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _ts(v: Any) -> Optional[float]:
    if v in (None, ""):
        return None
    if isinstance(v, (int, float)):
        return float(v) / 1000.0 if v > 1e11 else float(v)
    try:
        return datetime.fromisoformat(str(v).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def _items(data: Any, key: str) -> list:
    data = to_plain(data)
    if isinstance(data, dict):
        v = data.get(key)
        if isinstance(v, list):
            return v
        return next((v for v in data.values() if isinstance(v, list)), [])
    return data if isinstance(data, list) else []


def us_series_ids(client: Any) -> List[int]:
    """Series that could hold the 5-minute BTC rounds, best guess first (env PM_US_SERIES_ID overrides)."""
    if st["us_series"] is not None:
        return st["us_series"]
    env = os.environ.get("PM_US_SERIES_ID", "").strip()
    if env:
        st["us_series"] = [int(x) for x in env.split(",") if x.strip()]
        return st["us_series"]
    scored = []
    allc = []
    for srs in _items(client.series.list(), "series"):
        if not isinstance(srs, dict) or srs.get("id") is None:
            continue
        t = f"{srs.get('slug', '')} {srs.get('title', '')}".lower()
        crypto = any(w in t for w in ("btc", "bitcoin", "crypto"))
        if crypto:
            allc.append({"id": srs.get("id"), "slug": srs.get("slug"), "title": srs.get("title")})
            score = (2 if any(w in t for w in ("5m", "5 min", "5-min", "five")) else 0) + \
                    (2 if any(w in t for w in ("up or down", "updown", "up-down", "up/down")) else 0) + \
                    (1 if ("btc" in t or "bitcoin" in t) else 0)
            scored.append((score, int(srs["id"])))
    st["us_crypto_series"] = allc
    st["us_series"] = [i for _, i in sorted(scored, key=lambda x: -x[0])]
    return st["us_series"]


def _direction(text: str) -> Optional[str]:
    t = text.lower()
    up = re.search(r"(^|[^a-z])up([^a-z]|$)", t) is not None and "up or down" not in t
    dn = re.search(r"(^|[^a-z])down([^a-z]|$)", t) is not None and "up or down" not in t
    return "UP" if up and not dn else "DOWN" if dn and not up else None


def event_summary(ev: Dict[str, Any]) -> Dict[str, Any]:
    return {"slug": ev.get("slug"), "title": ev.get("title"), "start": ev.get("startTime") or ev.get("startDate"),
            "end": ev.get("endTime") or ev.get("endDate"),
            "markets": [{k: m.get(k) for k in ("slug", "title", "outcome", "closed")} for m in (ev.get("markets") or [])
                        if isinstance(m, dict)][:4]}


def us_event_slug(ws: int) -> str:
    """The US exchange names rounds by their UTC start, e.g. btc-updown-5m-2026-11-30-0440z."""
    return "btc-updown-5m-" + datetime.fromtimestamp(ws, timezone.utc).strftime("%Y-%m-%d-%H%M") + "z"


def learn_long_side(slug: str, ws: int) -> Optional[str]:
    """Is buying LONG on this market the same as buying Up? Its market has no outcome label, so compare its price with
    the main Polymarket feed for the SAME round. Only a clear-cut round (Up at 62%+ or 38%- on both venues) decides.
    Learned once per run (all rounds share the convention); PM_US_LONG_IS=UP or DOWN overrides."""
    env = os.environ.get("PM_US_LONG_IS", "").strip().upper()
    if env in ("UP", "DOWN"):
        return env
    if st["us_long_is"]:
        return st["us_long_is"]
    try:  # the market's own rules say it: "This market will settle to Up if ..." (holding LONG pays on that outcome)
        md = to_plain(market_client().markets.retrieve_by_slug(slug))
        md = md.get("market", md) if isinstance(md, dict) else {}
        m = re.search(r"will settle to (up|down) if", str(md.get("description", "")), re.I)
        if m:
            st["us_long_is"] = m.group(1).upper()
            log_shared(f"Polymarket US: the market's rules say LONG = {st['us_long_is']}.")
            return st["us_long_is"]
    except Exception:  # noqa: BLE001
        pass
    q = st["last_quote"] or {}
    if st["window_start"] != ws or q.get("source") in (None, "estimated") or q.get("up") is None:
        return None
    up = q["up"] / max(1e-9, q["up"] + q["down"])
    if abs(up - 0.5) < 0.12:
        return None
    try:
        bid, ask = us_bbo(slug)
    except Exception:  # noqa: BLE001
        return None
    if bid is None or ask is None or ask - bid > 0.15:
        return None
    mid = (bid + ask) / 2
    verdict = "UP" if abs(mid - up) <= 0.08 else "DOWN" if abs(mid - (1 - up)) <= 0.08 else None
    if verdict:
        st["us_long_votes"].append(verdict)
        votes = st["us_long_votes"][-3:]
        if len(votes) >= 2 and len(set(votes)) == 1:
            st["us_long_is"] = verdict
            log_shared(f"Polymarket US: buying LONG on the 5-minute BTC market = buying {verdict} "
                    f"(US {mid * 100:.0f}% vs main feed Up {up * 100:.0f}%, confirmed twice).")  # saved at round end
            return verdict
    return None


def us_compare_log() -> None:
    """Once per round (about 2 minutes in): log the US exchange's price next to the main feed's, so the logs show
    whether the US market is liquid and moves with the main one. Read-only."""
    ws = st["window_start"]
    if not ws or st["us_cmp_ws"] == ws or not 100 <= time.time() - ws <= 200:
        return
    st["us_cmp_ws"] = ws
    q = st["last_quote"] or {}
    try:
        route = us_find_route(ws)
        slug, inst = route["UP"]
        bid, ask = us_bbo(slug)
        if inst == "SHORT":  # show the Up price either way
            bid, ask = (None if ask is None else round(1 - ask, 4)), (None if bid is None else round(1 - bid, 4))
    except Exception as e:  # noqa: BLE001
        miss = st.get("us_last_miss") or {}
        state = ""
        try:  # what the exchange says about this round's market (open? closed? trading?)
            ev = to_plain(market_client().events.retrieve_by_slug(us_event_slug(ws)))
            ev = ev.get("event", ev) if isinstance(ev, dict) else {}
            skip = {"description", "icon", "image", "rules", "markets", "series", "tags", "eventMetadata"}
            ms = [{k: v for k, v in to_plain(m).items() if k not in skip and not isinstance(v, (list, dict))}
                  for m in (ev.get("markets") or []) if isinstance(to_plain(m), dict)]
            state = " | event " + json.dumps({k: v for k, v in ev.items() if k not in skip
                                              and not isinstance(v, (list, dict))}, default=str)[:300] \
                    + " | markets " + json.dumps(ms, default=str)[:500]
            slug = "cpc-" + us_event_slug(ws)
            mid = next((m.get("id") for m in ms if m.get("slug") == slug), None)
            for name, fn in (("book", lambda: market_client().markets.book(slug)),
                             ("retrieve_by_slug", lambda: market_client().markets.retrieve_by_slug(slug)),
                             ("retrieve by id", lambda: market_client().markets.retrieve(mid)),
                             ("bbo by id", lambda: market_client().markets.bbo(mid))):
                try:
                    r = to_plain(fn())
                    state += f" | {name}: OK {json.dumps(r, default=str)[:350]}"
                except Exception as e3:  # noqa: BLE001
                    state += f" | {name}: {str(e3)[:100]}"
        except Exception as e2:  # noqa: BLE001
            state = f" | event lookup: {str(e2)[:120]}"
        print(f"USCMP {us_event_slug(ws)}: {str(e)[:200]} | lookups {json.dumps(miss.get('per_attempt'), default=str)[:400]}"
              + state, flush=True)
        return
    up = None if q.get("up") is None else round(q["up"] / max(1e-9, q["up"] + q["down"]), 3)
    usT, tgt, raw = st["us_T"].get(ws), st["window_open"], st["btc"]
    # both start prices on the same footing (Coinbase + this round's basis), and where BTC is against each
    est = (f" | start: main {tgt:,.2f}, US est {usT + st['basis']:,.2f} (US {usT + st['basis'] - tgt:+.1f}) | BTC now "
           f"{raw - (tgt - st['basis']):+.1f} vs main start, {raw - usT:+.1f} vs US start" if usT and tgt and raw else "")
    print(f"USCMP {slug}: US Up bid {bid} ask {ask} | main feed Up {up} (bid {q.get('up_bid')} ask {q.get('up_ask')}) "
          f"| learned LONG={st['us_long_is']}" + est, flush=True)


def us_route(ev: Any, ws: int) -> Optional[Dict[str, Any]]:
    """If this US event is the BTC 5-minute round that starts at ws: which market + instrument buys UP and DOWN."""
    if not isinstance(ev, dict):
        return None
    t0, t1 = _ts(ev.get("startTime") or ev.get("startDate")), _ts(ev.get("endTime") or ev.get("endDate"))
    if t0 is None or t1 is None or abs(t0 - ws) > 3 or abs(t1 - (ws + WINDOW)) > 3:
        return None
    text = " ".join(str(ev.get(k, "")) for k in ("title", "slug", "ticker", "description")).lower()
    if "btc" not in text and "bitcoin" not in text:
        return None
    mk = [m for m in (ev.get("markets") or []) if isinstance(m, dict) and m.get("slug")]
    if any(not m.get("closed") for m in mk):  # a round that hasn't opened yet shows its market as closed: keep it
        mk = [m for m in mk if not m.get("closed")]
    base = {"ws": ws, "event": ev.get("slug"), "title": ev.get("title"), "found": time.time()}
    dirs = [(m, _direction(str(m.get("outcome") or "")) or _direction(str(m.get("title") or ""))) for m in mk]
    if len(mk) == 1:
        m, d = dirs[0]
        if d is None and "updown" in str(m.get("slug", "")).replace("-", ""):
            d = learn_long_side(m["slug"], ws)  # unlabeled Up/Down market: learn which way LONG points
        if d is None:
            return {**base, "ok": False, "why": f"can't tell whether market {m['slug']} is Up or Down "
                                                 f"(outcome {m.get('outcome')!r}, title {m.get('title')!r})",
                    "sample": event_summary(ev)}
        other = "DOWN" if d == "UP" else "UP"
        return {**base, "ok": True, d: (m["slug"], "LONG"), other: (m["slug"], "SHORT")}
    ups = [m for m, d in dirs if d == "UP"]
    dns = [m for m, d in dirs if d == "DOWN"]
    if len(ups) == 1 and len(dns) == 1:
        return {**base, "ok": True, "UP": (ups[0]["slug"], "LONG"), "DOWN": (dns[0]["slug"], "LONG")}
    return {**base, "ok": False, "why": f"round found but its {len(mk)} markets don't map cleanly to Up/Down",
            "sample": event_summary(ev)}


def us_find_route(ws: int) -> Dict[str, Any]:
    """This round's US market (cached). Raises with a plain reason if it can't be found or mapped safely."""
    r = st["us_routes"].get(ws)
    if r and r.get("ok"):
        return r
    if r and not r.get("ok") and time.time() - r.get("found", 0) < 10:
        raise RuntimeError(f"Polymarket US round found but not safe to trade yet: {r['why']}")
    client = market_client()
    sids = us_series_ids(client)
    attempts = [("event by name", lambda: {"events": [to_plain(client.events.retrieve_by_slug(us_event_slug(ws)))
                                                     .get("event")]}),
                ("events starting now", lambda: client.events.list({"startTimeMin": _iso(ws - 30),
                                                                    "startTimeMax": _iso(ws + 30), "limit": 100})),
                ("events ending now", lambda: client.events.list({"endDateMin": _iso(ws + WINDOW - 30),
                                                                  "endDateMax": _iso(ws + WINDOW + 30), "limit": 100}))]
    if sids:
        attempts += [("crypto series by time", lambda: client.events.list({"seriesId": sids, "startTimeMin": _iso(ws - 60),
                                                                            "startTimeMax": _iso(ws + 60), "limit": 50})),
                     ("crypto series open", lambda: client.events.list({"seriesId": sids, "active": True,
                                                                         "closed": False, "limit": 100}))]
    attempts += [("search up or down", lambda: client.search.query({"query": "up or down", "limit": 50})),
                 ("search bitcoin", lambda: client.search.query({"query": "bitcoin", "limit": 50}))]
    seen, errs, sample, bad, per = 0, [], [], None, {}
    for name, fn in attempts:
        try:
            evs = _items(fn(), "events")
        except Exception as e:  # noqa: BLE001
            errs.append(f"{name}: {describe_exc(e)[:160]}")
            continue
        seen += len(evs)
        per[name] = {"n": len(evs), "first": [f"{e.get('slug')} | {e.get('startTime')} - {e.get('endTime')}"
                                              for e in evs[:4] if isinstance(e, dict)]}
        for ev in evs:
            route = us_route(ev, ws)
            if route and route.get("ok"):
                st["us_routes"][ws] = route
                for k in [k for k in st["us_routes"] if k < ws - 2 * WINDOW]:
                    del st["us_routes"][k]
                return route
            if route:
                bad = route
                st["us_routes"][ws] = route  # remembered for 10s so retries don't hammer the exchange
                break
            if isinstance(ev, dict) and len(sample) < 3 and ("btc" in json.dumps(ev, default=str).lower()):
                sample.append(event_summary(ev))
        if bad:
            break
    st["us_last_miss"] = {"ws": ws, "series_ids": sids, "crypto_series": st.get("us_crypto_series"),
                          "events_checked": seen, "errors": errs, "sample": sample, "unclear": bad,
                          "per_attempt": per}
    if bad:
        raise RuntimeError(f"Polymarket US round found but not safe to trade: {bad['why']}")
    raise RuntimeError(f"no Polymarket US BTC 5-minute market found for this round (series {sids}, "
                       f"{seen} events checked" + (f"; {errs[0]}" if errs else "") + ")")


def live_slug() -> str:
    """For display only (never calls the network): the cached US market for this round, if known."""
    ws = st["window_start"] or window_of(time.time())
    r = st["us_routes"].get(ws)
    return r["UP"][0] if r and r.get("ok") else "not looked up yet"


US_BOOK_ONLY: Dict[str, float] = {}  # markets whose quick price lookup says "not found" (about half the rounds)


def _book_top(d: Any):
    """Best bid / ask from a full order book response (bids and asks lists of {px: {value}, qty})."""
    md = d.get("marketData", d) if isinstance(d, dict) else {}
    def px(levels):
        out = []
        for lv in levels or []:
            lv = to_plain(lv)
            p = _num(lv.get("px", lv.get("price"))) if isinstance(lv, dict) else None
            q = _num(lv.get("qty", lv.get("quantity"))) if isinstance(lv, dict) else None
            if p is not None and (q is None or q > 0):
                out.append(p)
        return out
    bids, asks = px(md.get("bids")), px(md.get("asks", md.get("offers")))
    return (max(bids) if bids else None), (min(asks) if asks else None)


def _book_levels(levels: Any, best_high: bool, n: int = 15) -> List[Tuple[float, float]]:
    """The best n price levels of one side of a book as (price, contracts), best first."""
    out = []
    for lv in levels or []:
        lv = to_plain(lv)
        if not isinstance(lv, dict):
            continue
        p, q = _num(lv.get("px", lv.get("price"))), _num(lv.get("qty", lv.get("quantity")))
        if p is not None and q is not None and q > 0:
            out.append((p, q))
    out.sort(key=lambda x: -x[0] if best_high else x[0])
    return out[:n]


def us_depth_px(side: str, kind: str, contracts: float, ws: Optional[int] = None) -> Optional[Tuple[float, float]]:
    """Average price for buying / selling this many contracts of a side right now on Polymarket US, walking the
    stream's book level by level: (average price, best price). Buying Up takes Up asks; buying Down takes Up bids
    (at 1 - price); selling is the mirror. A book too thin for the size fills the rest a cent past its last level."""
    b = st["us_book"].get("cpc-" + us_event_slug(ws or st["window_start"])) or {}
    if st["us_long_is"] != "UP" or contracts <= 0 or time.time() - st["us_ws_alive"] > 15:
        return None
    take_asks = (side == "UP") == (kind == "buy")
    lv = b.get("asks" if take_asks else "bids") or []
    if not lv:
        return None
    flip = side != "UP"
    left, cost, last = contracts, 0.0, lv[0][0]
    for p, q in lv:
        k = min(left, q)
        cost += k * p
        left -= k
        last = p
        if left <= 1e-9:
            break
    if left > 1e-9:
        last = last + 0.01 if take_asks else last - 0.01
        cost += left * last
    avg = cost / contracts
    best = lv[0][0]
    if flip:
        avg, best = 1 - avg, 1 - best
    return round(avg, 4), round(best, 4)


def us_ws_top(slug: str):
    """Best bid / ask from the live WebSocket book, if the stream is up and has this market."""
    b = st["us_book"].get(slug)
    if b and time.time() - st["us_ws_alive"] < 15 and (b["bid"] is not None or b["ask"] is not None):
        return b["bid"], b["ask"]
    return None


def us_bbo(slug: str):
    """Best bid / ask of the market's LONG contract on the US exchange: the live WebSocket book when it has the
    market, else the quick 'bbo' lookup, else the full order book (bbo answers "not found" for many rounds even
    while they're open and trading, seen Nov 30)."""
    top = us_ws_top(slug)
    if top is not None:
        return top
    if slug not in US_BOOK_ONLY:
        try:
            d = to_plain(market_client().markets.bbo(slug))
            md = d.get("marketData", d) if isinstance(d, dict) else {}
            return _num(md.get("bestBid")), _num(md.get("bestAsk"))
        except Exception as e:  # noqa: BLE001
            if "not found" not in str(e).lower():
                raise
            US_BOOK_ONLY[slug] = time.time()
            for k in [k for k, t in US_BOOK_ONLY.items() if time.time() - t > 3600]:
                US_BOOK_ONLY.pop(k, None)
    return _book_top(to_plain(market_client().markets.book(slug)))


def us_fee(contracts: float, p: float) -> float:
    return round(US_FEE_COEF * contracts * p * (1 - p), 2)


def us_start_est(ws: int) -> Optional[float]:
    """Polymarket US starts each round at the AVERAGE of 60 BRTI prices in the minute before it (its rules), not at
    the price at the start like the main Polymarket. Estimated from the per-second Coinbase price (BRTI is a
    multi-exchange index that Coinbase tracks closely)."""
    pts = [p for t, p in st["history"] if ws - 60 <= t < ws]
    return round(sum(pts) / len(pts), 2) if len(pts) >= 40 else None


def us_now_fresh(ws: Optional[int] = None, max_age: float = 2.5) -> Optional[Dict[str, Any]]:
    u = st["us_now"]
    if not u or time.time() - u["ts"] > max_age or (ws is not None and u["ws"] != ws):
        return None
    return u


def us_side_now(side: str, kind: str, ws: int) -> Optional[float]:
    """This round's price on Polymarket US for one side, right now: what it costs ('buy') or pays ('sell'). From the
    live stream's book when it has this round: the once-a-second price can be a second stale, and in the fast moves
    where Winston trades that made shadow mode 1-2.5 pts too kind on each side (Dec 2, USCHK)."""
    top = us_ws_top("cpc-" + us_event_slug(ws)) if st["us_long_is"] == "UP" else None
    if top is not None:
        ub, ua = top
    else:
        u = us_now_fresh(ws)
        if not u:
            return None
        ub, ua = u["ub"], u["ua"]
    if side == "UP":
        return ua if kind == "buy" else ub
    if kind == "buy":
        return None if ub is None else round(1 - ub, 4)
    return None if ua is None else round(1 - ua, 4)


def us_side_px(slug: str, inst: str, kind: str) -> Optional[float]:
    """Price to buy ('buy') or sell ('sell') the named instrument. SHORT is the mirror of LONG: 1 - price."""
    bid, ask = us_bbo(slug)
    if inst == "LONG":
        return ask if kind == "buy" else bid
    if kind == "buy":
        return None if bid is None else round(1 - bid, 4)
    return None if ask is None else round(1 - ask, 4)


def order_id(resp: Any) -> Optional[str]:
    resp = to_plain(resp)
    if isinstance(resp, dict):
        for k in ("id", "orderId", "order_id"):
            if resp.get(k):
                return str(resp[k])
        inner = resp.get("order")
        if isinstance(inner, dict):
            return order_id(inner)
    return None


def describe_exc(e: BaseException) -> str:
    """Everything useful about an SDK/HTTP error, so 'server was unable to process your request' isn't a dead end."""
    bits = [type(e).__name__ + ": " + str(e)[:200]]
    for a in ("status_code", "status", "code", "request_id"):
        v = getattr(e, a, None)
        if v not in (None, ""):
            bits.append(f"{a}={v}")
    for a in ("body", "response_body", "detail", "details", "errors", "text", "message"):
        v = getattr(e, a, None)
        if v not in (None, "") and str(v)[:200] not in bits[0]:
            bits.append(f"{a}={str(v)[:300]}")
    resp = getattr(e, "response", None)
    if resp is not None:
        try:
            bits.append(f"response={str(getattr(resp, 'text', resp))[:300]}")
        except Exception:  # noqa: BLE001
            pass
    return " | ".join(bits)


class LiveMismatch(RuntimeError):
    """Winston's record and the exchange disagree about what is held: live trading is switched off."""


def live_halt(msg: str) -> None:
    """Something about a live order didn't add up: switch live OFF for this person and say so everywhere."""
    if cfg["live_trading"]:
        set_cfg("live_trading", False)
    st["live_error"] = msg
    add_log(f"LIVE STOPPED: {msg}")
    log_event("live_halt", error=msg)
    think("livehalt", f"I switched live trading OFF: {msg}", "loss")
    save_state()


def us_quote(pos: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """This live trade's market priced on Polymarket US itself (both sides, in their own terms), if fresh."""
    d = st["usq"].get(pos.get("slug"))
    if not d or time.time() - d["ts"] > 3 or d["bid"] is None or d["ask"] is None:
        return None
    long_is_up = (pos["side"] == "UP") == (pos.get("inst", "LONG") == "LONG")
    lb, la = d["bid"], d["ask"]  # LONG contract
    sb, sa = round(1 - la, 4), round(1 - lb, 4)  # SHORT contract: sell it = buy LONG at its ask, and back
    ub, ua, db, da = (lb, la, sb, sa) if long_is_up else (sb, sa, lb, la)
    return {"up": round((ub + ua) / 2, 4), "down": round((db + da) / 2, 4), "up_bid": ub, "up_ask": ua,
            "down_bid": db, "down_ask": da, "source": "polymarket-us"}


def us_yes(inst: str, px: float) -> float:
    """Polymarket US prices EVERY order and fill in LONG (Yes) terms, SHORT orders included (checked against the
    account's own order history on Nov 30): a SHORT (Down) price p is the LONG price 1 - p. Works both ways."""
    return round(px, 4) if inst == "LONG" else round(1 - px, 4)


def us_position(slug: str, client: Any = None) -> Optional[float]:
    """Signed net position in one US market: + = LONG contracts held, - = SHORT. 0.0 if the (complete) list doesn't
    mention it, None if it can't be read."""
    d = to_plain((client or get_client()).portfolio.positions())
    if not isinstance(d, dict):
        return None
    pos = d.get("positions") or {}
    items = list(pos.items()) if isinstance(pos, dict) else [(None, x) for x in pos]
    for key, p in items:
        p = to_plain(p)
        if not isinstance(p, dict):
            continue
        s = p.get("marketSlug") or (p.get("marketMetadata") or {}).get("slug") or key
        if s == slug or key == slug:
            print("USPOS " + _jline({"slug": slug, "position": p}, 900), flush=True)
            return _num(p.get("netPosition"))
    return 0.0 if d.get("eof", True) else None


def wait_position(slug: str, expect: Optional[float], secs: float = 2.5) -> Optional[float]:
    """Read the position until it shows `expect` (fills can take a moment to appear) or time runs out. With
    expect=None (the fill is unknown) it watches the whole time and returns the last reading."""
    end, got = time.time() + secs, None
    while True:
        try:
            got = us_position(slug)
        except Exception:  # noqa: BLE001
            got = None
        if (expect is not None and got is not None and abs(got - expect) < 1e-6) or time.time() >= end:
            return got
        time.sleep(0.3)


def fills(resp: Dict[str, Any], oid: Optional[str], want: float):
    """(filled qty, average LONG price, fee) from the create-order response, or by asking for the order afterwards.
    Prices come back in LONG terms for every order."""
    ex = resp.get("executions") if isinstance(resp, dict) else None
    q = px = 0.0
    for e in ex or []:
        if isinstance(e, dict) and str(e.get("type", "")).endswith(("FILL", "PARTIAL_FILL")):
            n = _num(e.get("lastShares")) or 0.0
            p = _num(e.get("lastPx"))
            if n > 0 and p is not None:
                q += n
                px += n * p
    fee = None
    if oid:
        client, end = get_client(), time.time() + LIVE_FILL_WAIT
        while time.time() < end:
            try:
                o = to_plain(client.orders.retrieve(oid))
                o = o.get("order", o) if isinstance(o, dict) else {}
                got, avg = _num(o.get("cumQuantity")), _num(o.get("avgPx"))
                fee = _num(o.get("commissionNotionalTotalCollected"))
                state = str(o.get("state", ""))
                if got is not None and (got >= want or state.endswith(("FILLED", "CANCELED", "EXPIRED", "REJECTED"))):
                    return got, avg, fee
            except Exception:  # noqa: BLE001
                break
            time.sleep(0.3)
    if q > 0:
        return q, px / q, fee
    return None, None, fee


def _send(payload: Dict[str, Any], what: str) -> Dict[str, Any]:
    if LIVE_SYNC:
        payload["synchronousExecution"] = True
    try:
        resp = to_plain(get_client().orders.create(payload))
    except Exception as e:  # noqa: BLE001
        raise RuntimeError(f"Polymarket rejected the {what} [{payload['marketSlug']} {payload['intent']} "
                           f"{payload['quantity']} @ {payload['price']['value']} (Up price) {payload['tif']}]: "
                           f"{describe_exc(e)}") from e
    print("USORDER " + _jline({"sent": payload, "got": resp}, 1500), flush=True)
    return resp if isinstance(resp, dict) else {}


def live_buy(route: Dict[str, Any], side: str, ref_price: float, stake: float) -> Dict[str, Any]:
    """Immediate-or-cancel buy on the US exchange, priced off the US book but never far above the signal price.
    Only counts what the exchange's own position shows afterwards."""
    slug, inst = route[side]
    us_ask = us_side_px(slug, inst, "buy")  # in this side's terms
    if us_ask is None:
        raise RuntimeError(f"nobody is selling {side} on Polymarket US right now ({slug})")
    if abs(us_ask - ref_price) > LIVE_MAX_GAP:  # the two venues disagree: my win-chance math doesn't apply on US
        raise RuntimeError(f"{side} costs {us_ask * 100:.0f}% on Polymarket US vs {ref_price * 100:.0f}% on the signal "
                           f"feed, more than {LIVE_MAX_GAP * 100:.0f} pts apart, so I skipped it (the US round may be "
                           f"measured from a different starting price)")
    limit = min(0.99, round(us_ask + LIVE_SLIPPAGE, 2))  # the most I'll pay for this side
    qty = int(stake // limit)
    if qty < 1:
        raise RuntimeError(f"${stake:.2f} can't buy one {side} contract at {limit * 100:.0f}%")
    before = us_position(slug)
    if before is None:
        raise RuntimeError("couldn't read your Polymarket US positions, so no order was sent")
    if abs(before) > 1e-9:
        raise RuntimeError(f"your Polymarket US account already holds {before:+g} contracts in this round "
                           f"(+ Up / - Down); I won't add to a position I didn't open")
    payload = {"marketSlug": slug, "intent": f"ORDER_INTENT_BUY_{inst}", "type": "ORDER_TYPE_LIMIT",
               "price": {"value": f"{us_yes(inst, limit):.2f}", "currency": "USD"}, "quantity": qty, "tif": LIVE_TIF}
    resp = _send(payload, "order")
    oid = order_id(resp)
    q, avg_yes, fee = fills(resp, oid, qty)
    sign = 1 if inst == "LONG" else -1
    after = wait_position(slug, sign * q if q is not None else None)
    if after is None:
        raise LiveMismatch(f"I sent a {side} buy but couldn't read the position afterwards. Check the Polymarket app.")
    held = after * sign  # contracts of THIS side the exchange says I hold
    if held < -1e-9 or (q is not None and abs(held - q) > 1e-6):
        raise LiveMismatch(f"after buying {side} the exchange shows a position of {after:+g} (+ Up / - Down) but the "
                           f"order reported {q if q is not None else 'no'} fill. Check the Polymarket app.")
    avg = us_yes(inst, avg_yes) if avg_yes is not None else limit
    return {"order_id": oid, "slug": slug, "inst": inst, "limit": limit, "qty": qty, "filled": max(0.0, held),
            "avg": avg, "fee": fee}


def live_cancel(oid: Optional[str], slug: str) -> None:
    if oid:
        try:
            get_client().orders.cancel(oid, {"marketSlug": slug})
        except Exception:  # noqa: BLE001
            pass


def live_sell(pos: Dict[str, Any], ref_price: float) -> Dict[str, Any]:
    """Immediate-or-cancel sell of what the exchange says is held for this trade, never more: on Polymarket US a
    sell of contracts you don't hold OPENS the opposite bet (Nov 30: a 'sell Down' with nothing held bought Up)."""
    slug, inst = pos["slug"], pos.get("inst", "LONG")
    sign = 1 if inst == "LONG" else -1
    net = us_position(slug)
    if net is None:
        raise RuntimeError("couldn't read the position on Polymarket US, so I didn't send a sell blind")
    held = net * sign
    if held <= 1e-9:
        return {"order_id": None, "filled": 0.0, "nothing_held": True, "net": net}
    qty = int(round(min(held, pos["shares"])))
    if qty < 1:
        return {"order_id": None, "filled": 0.0, "nothing_held": True, "net": net}
    try:
        us_bid = us_side_px(slug, inst, "sell")  # this side's terms
    except Exception:  # noqa: BLE001
        us_bid = None
    px = us_bid if us_bid is not None else ref_price
    limit = max(0.01, round(px - LIVE_SLIPPAGE, 2))  # the least I'll accept for this side
    payload = {"marketSlug": slug, "intent": f"ORDER_INTENT_SELL_{inst}", "type": "ORDER_TYPE_LIMIT",
               "price": {"value": f"{us_yes(inst, limit):.2f}", "currency": "USD"}, "quantity": qty, "tif": LIVE_TIF}
    resp = _send(payload, "sell")
    oid = order_id(resp)
    q, avg_yes, fee = fills(resp, oid, qty)
    after = wait_position(slug, net - sign * q if q is not None else None)
    if after is None:
        raise LiveMismatch("I sent a sell but couldn't read the position afterwards. Check the Polymarket app.")
    sold = held - after * sign
    if after * sign < -1e-9 or sold < -1e-9 or (q is not None and abs(sold - q) > 1e-6):
        raise LiveMismatch(f"after selling, the exchange shows a position of {after:+g} (+ Up / - Down); I expected "
                           f"{net - sign * (q or 0.0):+g}. Check the Polymarket app.")
    avg = us_yes(inst, avg_yes) if avg_yes is not None else limit
    return {"order_id": oid, "filled": max(0.0, sold), "avg": avg, "fee": fee}


# ============================================================== ACCOUNT ==
def fetch_account() -> Dict[str, Any]:
    """Pull cash / buying power / portfolio value. The SDK's method and field names aren't documented
    in this repo, so several likely call paths and field names are tried. state['balance']['fields']
    lists the top-level keys returned, so a wrong mapping is easy to spot on the first run."""
    client, raw, last = get_client(), None, None
    for path in ("account.balances", "account.balance", "accounts.balances", "portfolio.balances"):
        try:
            obj = client
            for part in path.split("."):
                obj = getattr(obj, part)
            raw = to_plain(obj() if callable(obj) else obj)
            break
        except Exception as e:  # noqa: BLE001
            last = e
    if raw is None:
        raise RuntimeError(f"no balance method found on the SDK ({last})")
    return {
        "cash": find_num(raw, {"cash", "cashbalance", "availablebalance", "available", "balance", "currentbalance"}),
        "buying_power": find_num(raw, {"buyingpower", "availabletotrade", "availablebuyingpower"}),
        "portfolio_value": find_num(raw, {"portfoliovalue", "totalvalue", "equity", "netliquidation", "totalbalance"}),
        "fields": sorted(raw.keys())[:12] if isinstance(raw, dict) else [],
    }


def spendable() -> Optional[float]:
    a = st["account"]
    if a.get("status") != "ok" or time.time() - a.get("ts", 0) > 120:
        return None
    return a.get("buying_power") if a.get("buying_power") is not None else a.get("cash")


async def account_task() -> None:
    """Keeps every linked person's balance fresh, and pre-warms the US market lookup (shared) so entries are instant."""
    while True:
        for uid in list(CTX):
            try:
                async with as_user(uid):
                    if linked():
                        try:
                            data = await asyncio.to_thread(fetch_account)
                            st["account"] = {**data, "ts": time.time(), "status": "ok", "error": ""}
                        except asyncio.CancelledError:
                            raise
                        except Exception as e:  # noqa: BLE001
                            st["account"] = {**st["account"], "status": "error", "error": str(e)[:200]}
                    else:
                        st["account"] = {"status": "not linked"}
            except HTTPException:
                continue
        if POLY_SDK and (os.environ.get("POLYMARKET_KEY_ID") or any(c.get("st", {}).get("creds") for c in CTX.values())):
            try:
                await asyncio.to_thread(us_compare_log)
                any_live = cfg["live_trading"] or any(c.get("cfg", {}).get("live_trading") for c in CTX.values())
                if any_live or not st["us_long_is"]:
                    ws = window_of(time.time())
                    for w in (ws, ws + WINDOW):
                        if not (st["us_routes"].get(w) or {}).get("ok"):
                            try:
                                await asyncio.to_thread(us_find_route, w)
                            except Exception:  # noqa: BLE001
                                pass
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                pass
        try:
            await asyncio.wait_for(st["acct_evt"].wait(), ACCOUNT_POLL_SEC)
        except asyncio.TimeoutError:
            pass
        st["acct_evt"].clear()


# ============================================================== TRADING ==
def live_stake(price: float, want: Optional[float] = None):
    """Hard-capped live stake and the name of the limit that set it: stake setting, max live stake, today's loss
    budget, cash on hand, and % of balance."""
    caps = [(float(want if want is not None else cfg["stake_usd"]), "your stake setting"),
            (cfg["max_live_stake"], "Max live stake"), (loss_budget_left(), "what's left of today's loss limit")]
    bal = spendable()
    if bal is not None:
        caps.append((bal * 0.98, f"your cash (${bal:.2f})"))
        if cfg["max_stake_pct_balance"] > 0:
            caps.append((bal * cfg["max_stake_pct_balance"] / 100.0,
                         f"Max % of balance per trade ({cfg['max_stake_pct_balance']:.0f}% of ${bal:.2f})"))
    return min(caps, key=lambda c: c[0])


async def open_position(side: str, quote: Dict[str, Any], *, manual: bool, confidence: Optional[float],
                        move_pct: float, stake: Optional[float] = None, why: str = "") -> Dict[str, Any]:
    async with st["lock"]:
        if st["position"] is not None:
            raise RuntimeError("a position is already open")
        mode = "live" if cfg["live_trading"] else "paper"
        price = fill_px(quote, side, "buy")
        stake = float(stake if stake is not None else cfg["stake_usd"])
        ws = st["window_start"]  # captured BEFORE any network wait, so the trade belongs to this round
        target, basis = st["window_open"], st["basis"]
        order: Dict[str, Any] = {}
        slug = f"btc-updown-5m-{ws}"
        if mode == "live":
            if ws + WINDOW - time.time() < 5:
                raise RuntimeError("less than 5 seconds left in this round, too late for a live order")
            ok, reason = live_ready()
            if not ok:
                raise RuntimeError(f"live trading not ready: {reason}")
            if quote["source"] == "estimated":
                raise RuntimeError("no real market price available, so I won't place a live order")
            check_breaker()
            if not cfg["live_trading"]:
                raise RuntimeError("daily loss limit reached")
            stake, limiter = live_stake(price, stake)
            if stake < price + LIVE_SLIPPAGE:
                raise RuntimeError(f"live stake is only ${stake:.2f} (set by {limiter}), not enough for one contract "
                                   f"at about {pc(price)}")
            route = await asyncio.to_thread(us_find_route, ws)
            try:
                order = await asyncio.to_thread(live_buy, route, side, price, stake)
            except LiveMismatch as e:
                live_halt(str(e))
                raise
            slug = order["slug"]
            filled = float(order["filled"])  # what the exchange's own position shows, never assumed
            if filled <= 0:
                await asyncio.to_thread(live_cancel, order.get("order_id"), slug)
                raise RuntimeError(f"no fill: nobody sold {side} at {order['limit'] * 100:.0f}% or better, so nothing was bought")
            shares: float = filled
            price = float(order["avg"])  # what we really paid on the US exchange, in this side's terms
            st["us_watch"][slug] = ws + WINDOW + 60  # follow this market's US prices while the trade is open
        else:
            shares = stake / price
        now = time.time()
        st["win_trades"][ws] = st["win_trades"].get(ws, 0) + 1
        pos = {
            "id": f"t{int(now * 1000)}", "mode": mode, "side": side, "slug": slug, "inst": order.get("inst", "LONG"),
            "window_start": ws,
            "opened_at": now, "entry": round(price, 4), "shares": shares, "stake": round(shares * price, 2),
            "price_source": quote["source"], "btc_open": target, "basis": basis, "btc_at_entry": btc_adj(),
            "move_pct_at_entry": round(move_pct, 4), "signal_source": "manual" if manual else cfg["signal_source"],
            "confidence": confidence, "manual": manual, "order_id": order.get("order_id"),
            "fee_pct": cfg["fee_pct"], "peak": round(price, 4), "inval_since": None, "tp_since": None,
            "n_in_window": st["win_trades"][ws],
            # the exit settings at the time, so the trade story can say where the stop really was
            "stop_at": round(max(0.0, price - cfg["stop_loss"]), 4),
            "tp_at": round(min(cfg["max_tp_price"], price + cfg["take_profit"]), 4),
            "rev_at": [cfg["rev_exit_pct"], cfg["rev_window_sec"]], "why": why[:300],
        }
        if mode == "paper":  # shadow: what the same buy would have cost on Polymarket US at this second
            ue = us_side_now(side, "buy", ws)
            if ue is not None and 0 < ue < 1:
                pos["us_entry"] = round(ue, 4)
            elif POLY_SDK and os.environ.get("POLYMARKET_KEY_ID"):
                pos["us_missing"] = f"no Polymarket US price yet when it bought ({int(time.time() - ws)}s into the round)"
        if mode == "live":
            pos["price_source"] = "polymarket-us"
            pos["fee_paid"] = order.get("fee")  # the exchange's real fee for the buy (None if it didn't say)
            if pos["fee_paid"] is None:  # book Polymarket US's own fee formula, not the 2% paper estimate
                pos["fee_paid"] = us_fee(shares, price)
        st["position"] = pos
        save_state()  # an open position survives a restart
        add_log(f"[{mode.upper()}] BUY {side} @ {price:.2f} x{shares:.2f} (${pos['stake']:.2f}) "
                f"#{pos['n_in_window']} {'MANUAL' if manual else cfg['signal_source']}")
        if not manual:
            usp_follow("buy", ws, side)
        log_event("entry", **{k: pos[k] for k in ("id", "mode", "side", "entry", "shares", "stake", "price_source",
                                                   "move_pct_at_entry", "confidence", "signal_source",
                                                   "n_in_window")}, why=why)
        think(f"entered{pos['id']}", f"🟢 {why or 'You asked for this one.'} Buying {side} with "
                                     f"${pos['stake']:.2f} [{mode.upper()}].", "go")
        return pos


def shadow_result(pos: Dict[str, Any], price: float, settle: bool) -> Optional[Dict[str, Any]]:
    """Shadow mode: the same paper trade priced on Polymarket US: bought at its ask, sold at its bid at the same
    seconds, with its real taker fee on both orders. A trade held to the end is marked approximate (the US round
    settles on a 1-minute average, which can come out differently)."""
    ue = pos["us_entry"]
    ux = price if settle else us_side_now(pos["side"], "sell", pos["window_start"])
    if ux is None:
        return {"entry": ue, "exit": None, "pnl": None, "why": "no Polymarket US price at the sell"}
    c = pos["stake"] / ue
    fee = us_fee(c, ue) + (0.0 if settle else us_fee(c, ux))
    return {"entry": ue, "exit": round(ux, 4), "pnl": round(c * (ux - ue) - fee, 2), "fee": round(fee, 2),
            "approx": bool(settle)}


def shadow_view() -> Dict[str, Any]:
    """Running shadow totals for this person's paper trades that have a Polymarket US price at both ends."""
    out = {}
    today = datetime.now(TZ).date()
    for label, rows in (("all", st["trades"]), ("today", [t for t in st["trades"] if trade_date(t) == today])):
        sh = [t for t in rows if t.get("mode") == "paper" and isinstance(t.get("us"), dict) and t["us"].get("pnl") is not None]
        out[label] = {"n": len(sh), "us_pnl": round(sum(t["us"]["pnl"] for t in sh), 2),
                      "paper_pnl": round(sum(t["pnl"] for t in sh), 2),
                      "us_wins": sum(t["us"]["pnl"] > 0 for t in sh),
                      "avg_gap": round(sum(t["us"]["entry"] - t["entry"] for t in sh) / len(sh) * 100, 1) if sh else None}
    out["missing"] = sum(1 for t in st["trades"][-200:] if t.get("mode") == "paper" and isinstance(t.get("us"), dict)
                         and t["us"].get("pnl") is None)
    return out


def note_streak(pos: Dict[str, Any], pnl: float) -> None:
    """Losing-streak breaker: N losing trades in a row -> sit out the next M full rounds."""
    if pos.get("manual"):
        return
    if pnl > 0:
        st["loss_streak"] = 0
        return
    st["loss_streak"] += 1
    n, w = int(cfg["loss_streak_pause"]), int(cfg["streak_pause_windows"])
    if w > 0 and st["loss_streak"] >= n:
        st["pause_until"] = pos["window_start"] + (1 + w) * WINDOW
        add_log(f"{st['loss_streak']} losses in a row: standing down for {w} round(s).")
        log_event("streak_pause", losses=st["loss_streak"], rounds=w)


async def close_position(price: float, reason: str, settle: bool = False,
                         raise_on_fail: bool = False) -> Optional[Dict[str, Any]]:
    async with st["lock"]:
        pos = st["position"]
        if pos is None:
            return None
        info: Dict[str, Any] = {}
        if pos["mode"] == "live" and not settle:
            try:
                try:
                    info = await asyncio.to_thread(live_sell, pos, price)
                except LiveMismatch as e:
                    live_halt(str(e))
                    raise
                if info.get("nothing_held"):  # the exchange holds none of this trade: book it closed, stop live
                    live_halt(f"Winston thought it held {pos['shares']:g} {pos['side']} but Polymarket US shows a position "
                              f"of {info.get('net', 0):+g} (+ Up / - Down) in this round. Check the Polymarket app.")
                    trade = {**pos, "exit": pos["entry"], "reason": "not held on the exchange (no sell sent)", "pnl": 0.0,
                             "fee": 0.0, "closed_at": time.time(), "held_sec": round(time.time() - pos["opened_at"], 1),
                             "btc_at_exit": btc_adj(), "settled": False}
                    st["trades"].append(trade)
                    st["position"] = None
                    save_state()
                    return trade
                filled = float(info.get("filled") or 0)
                if filled <= 0:
                    raise RuntimeError(f"the sell didn't fill (no buyers near {pc(price)})")
                price = float(info["avg"])  # what we really got on the US exchange
                if filled < pos["shares"] - 1e-6:  # partly sold: book that part, keep trying with the rest
                    frac = filled / pos["shares"]
                    part_stake = pos["stake"] * frac
                    fee = part_stake * pos["fee_pct"] / 100.0
                    part = {**pos, "id": f"{pos['id']}p{int(time.time())}", "shares": filled, "stake": round(part_stake, 2),
                            "exit": round(price, 4), "reason": f"{reason} (partial)", "fee": round(fee, 4),
                            "pnl": round(filled * (price - pos["entry"]) - fee, 4), "closed_at": time.time(),
                            "held_sec": round(time.time() - pos["opened_at"], 1), "btc_at_exit": btc_adj(),
                            "close_order_id": info.get("order_id"), "settled": False}
                    st["trades"].append(part)
                    pos["shares"] -= filled
                    pos["stake"] = round(pos["stake"] - part_stake, 2)
                    st["close_fail_ts"] = time.time()
                    save_state()
                    add_log(f"[LIVE] partial sell: {filled:g} of {filled + pos['shares']:g} {pos['side']} at {price:.2f}; "
                            f"retrying the rest")
                    return None
            except Exception as e:  # noqa: BLE001
                st["close_fail_ts"] = time.time()
                st["live_error"] = str(e)
                add_log(f"LIVE close failed: {e}")
                log_event("error", where="live_sell", error=str(e))
                think("closefail", f"⚠️ I couldn't close the live position ({e}). I'll keep retrying.", "loss")
                if raise_on_fail:
                    raise HTTPException(status_code=502, detail=f"Live close failed: {e}")
                return None
        fee = pos["stake"] * pos["fee_pct"] / 100.0
        if pos["mode"] == "live" and pos.get("fee_paid") is not None and (settle or info.get("fee") is not None):
            fee = float(pos["fee_paid"]) + float(info.get("fee") or 0.0)  # the exchange's real fees, buy + sell
        pnl = pos["shares"] * (price - pos["entry"]) - fee
        now = time.time()
        trade = {**pos, "exit": round(price, 4), "reason": reason, "pnl": round(pnl, 4), "fee": round(fee, 4),
                 "closed_at": now, "held_sec": round(now - pos["opened_at"], 1), "btc_at_exit": btc_adj(),
                 "close_order_id": info.get("order_id"), "settled": settle}
        if pos["mode"] == "paper" and pos.get("us_entry"):
            trade["us"] = shadow_result(pos, price, settle)
        elif pos["mode"] == "paper" and pos.get("us_missing"):
            trade["us"] = {"entry": None, "exit": None, "pnl": None, "why": pos["us_missing"]}
        st["trades"].append(trade)
        del st["trades"][:-2000]
        st["position"] = None
        st["last_exit_ts"] = now
        st["last_exit_loss"] = pnl < 0 and not settle
        note_streak(pos, pnl)
        if pnl < 0 and not settle:  # a loss: that side is blocked for the rest of this window (unless allowed)
            w = pos["window_start"]
            st["win_losses"][w] = st["win_losses"].get(w, 0) + 1
            st["side_block"].setdefault(w, set()).add(pos["side"])
        save_state()
        us = trade.get("us") or {}
        add_log(f"[{pos['mode'].upper()}] SELL {pos['side']} @ {price:.2f} ({reason}) pnl ${pnl:+.2f}"
                + (f" | on Polymarket US: {us['entry']:.2f} -> {us['exit']:.2f}, ${us['pnl']:+.2f} after ${us['fee']:.2f} fees"
                   if us.get("pnl") is not None else (f" | on Polymarket US: {us.get('why')}" if us else "")))
        log_event("exit", id=pos["id"], mode=pos["mode"], side=pos["side"], exit=trade["exit"], reason=reason,
                  pnl=trade["pnl"], held_sec=trade["held_sec"], settled=settle)
        if not settle and not pos.get("manual"):
            usp_follow("sell", pos["window_start"], reason)
        think(f"exit{trade['id']}", f"{'✅' if pnl > 0 else '❌'} Sold {pos['side']} at {pc(price)} ({reason}). "
                                    f"{pnl:+.2f} USD after estimated fees.", "win" if pnl > 0 else "loss")
        if pos["mode"] == "live":
            st["acct_evt"].set()
            check_breaker()
        return trade


def price_at(ts: float) -> Optional[float]:
    """Last tick at or before `ts` (so window boundaries use the true boundary price, not a late tick)."""
    best = None
    for t, p in st["ticks"]:
        if t <= ts:
            best = (t, p)
        else:
            break
    return best[1] if best and ts - best[0] <= 5 else None


def log_odds_summary() -> None:
    """One line per round: which odds source was really used, and why the order book was rejected."""
    tot = sum(st["src_count"].values())
    if not tot:
        return
    parts = ", ".join(f"{k} {v * 100 // tot}%" for k, v in st["src_count"].most_common())
    log_shared(f"Odds last round: {parts} | stream {st['pm_status']}, {len(st['pm_sub'])} tokens subscribed, "
            f"book rejects {dict(st['ws_rej']) or 'none'}")
    st["src_count"].clear()
    st["ws_rej"].clear()


def end_price(end: int) -> Optional[float]:
    """Raw Coinbase price at a round's closing second (tick buffer first, then the per-second history)."""
    return price_at(end) or hist_price_at(end)


async def settle_position(final_quote: Optional[Dict[str, Any]]) -> None:
    """Settle the open position at the end of ITS round: $1 if it won, $0 if it lost. `final_quote` is that round's
    last market quote when we have it (the best read on the real settlement)."""
    pos = st["position"]
    if pos is None:
        return
    end = pos["window_start"] + WINDOW
    if pos.get("engine") == "hold":
        up = usp_outcome(pos["window_start"])  # Polymarket US settles on its own 1-minute average
        if up is not None:
            won = (pos["side"] == "UP") == up
            await close_position(1.0 if won else 0.0, f"settled on Polymarket US ({'won' if won else 'lost'}, "
                                                      f"estimated; the exchange's balance is the final word)", settle=True)
            return
    q = final_quote or {}
    use_quote = final_quote is not None
    mid = q.get(pos["side"].lower())
    won = None
    if use_quote and q.get("source") not in (None, "estimated") and mid is not None and (mid >= 0.9 or mid <= 0.1):
        won = mid >= 0.9  # the market's own final price is the best read on the real settlement
    else:
        px = end_price(end)
        target = pos.get("btc_open")
        if px is not None and target:
            won = (pos["side"] == "UP") == (px + pos.get("basis", 0.0) >= target)
    if won is None:  # no price for that second (feed gap or restart): book it at the last price we saw, flagged
        last = mid if use_quote and mid is not None else pos.get("peak", pos["entry"])
        await close_position(float(last), "round ended, result unknown (no price at the close)", settle=True)
        return
    await close_position(1.0 if won else 0.0, f"window expired ({'won' if won else 'lost'})", settle=True)


async def on_new_window(ws: int, elapsed: float, btc: float) -> None:
    """Shared round roll (each person's open position is settled in tick_user)."""
    log_odds_summary()
    st["prev_quote"], st["prev_ws"] = st["last_quote"], st["window_start"]
    st["mid_hist"].clear()  # last round's 95% vs this round's 50% is not a "falling knife"
    end_px = end_price(st["window_start"] + WINDOW) if st["window_start"] is not None else None
    if st["window_start"] is not None and st["window_open"] and not st["partial"] and end_px is not None:
        final = end_px + st["basis"]
        outcome = "UP" if final >= st["window_open"] else "DOWN"
        st["rounds"].append({"ws": st["window_start"], "outcome": outcome, "terry": st["round_terry"],
                             "mom": st["round_mom"], "terry_lean": st["round_terry_lean"]})
        del st["rounds"][:-200]
        th, tt = strat.track_record(st["rounds"], "terry")
        mh, mt = strat.track_record(st["rounds"], "mom")
        log_shared(f"Round ended {outcome}. Terry {th}/{tt} right lately, Winston's lean {mh}/{mt}.")
        save_state()
    st["round_terry"], st["round_mom"], st["round_terry_lean"] = None, None, None
    prev = st["window_start"]
    if prev is not None and POLY_SDK and os.environ.get("POLYMARKET_KEY_ID"):
        rec = st["us_rec"].pop(prev, None)
        wsx = (st.get("us_ws_stats") or {}).pop("cpc-" + us_event_slug(prev), None) or {}
        print(f"USREC round {prev}: Polymarket US prices recorded for {rec['n'] if rec else 0} of 300 seconds"
              + (f", first at {rec['first']}s in" if rec and rec["first"] is not None else "")
              + (f" | via {dict(rec['via'])}" if rec and rec.get("via") else "")
              + (f" | stream {dict(wsx)}" if wsx else " | stream: no messages"), flush=True)
        for k in [k for k in (st.get("us_ws_stats") or {}) if k not in (
                "cpc-" + us_event_slug(ws), "cpc-" + us_event_slug(ws + WINDOW))]:
            st["us_ws_stats"].pop(k, None)
        for k in [k for k in st["us_rec"] if k < ws - 2 * WINDOW]:
            del st["us_rec"][k]
    st["window_start"] = ws
    est = us_start_est(ws)
    if est:
        st["us_T"][ws] = est
        for k in [k for k in st["us_T"] if k < ws - 3 * WINDOW]:
            del st["us_T"][k]
    st["basis"] = 0.0
    cb0 = price_at(ws) if elapsed <= 3 else hist_price_at(ws)
    open_price, source, partial = (cb0 if cb0 is not None else btc), "live feed", (cb0 is None and elapsed > 3)
    if est:  # Polymarket US sets its target from the 60s average before the open, not the spot price at it
        open_price, source, partial = est, "US est (60s avg)", False
    st["window_open"], st["open_source"], st["partial"] = open_price, source, partial
    log_shared(f"New window {ws}: target {open_price:,.2f} ({source})" + (" - joined late, sitting out" if partial else ""))
    say("sys", f"w{ws}", f"New 5-minute window · target ${open_price:,.2f}", "sys")
    adopt_pm_price_to_beat(ws, (st["gamma"].get(f"btc-updown-5m-{ws}") or {}).get("ptb"))
    adopt_price_to_beat()


async def manage_position(q: Dict[str, Any], elapsed: float, move: float) -> None:
    """Exits are driven by the target-to-BTC gap first, contract price second (rules live in strategy.py)."""
    pos, now = st["position"], time.time()
    side = pos["side"]
    ecfg = cfg
    if pos["mode"] == "live":
        # A live trade is sold on Polymarket US, so its exits watch Polymarket US prices (the main feed can sit 20
        # points away for a few seconds), and it is never ridden to the end: the two venues settle differently.
        st["us_watch"].setdefault(pos["slug"], pos["window_start"] + WINDOW + 60)  # e.g. after a restart
        uq = us_quote(pos)
        if uq is None and elapsed < cfg["force_exit_sec"]:
            think(f"hold{pos['id']}:usq", f"Holding live {side}: waiting for fresh Polymarket US prices before deciding "
                                          f"to sell.", "info")
            return
        q = uq or q
        ecfg = {**cfg, "hold_to_settle_price": 1.0}
    if q["source"] == "estimated":
        think(f"hold{pos['id']}:blind", f"Holding {side}: no real market price right now, so I won't sell at a guess. "
                                        f"I'll act as soon as real prices are back.", "info")
        return
    mid, bid = q[side.lower()], fill_px(q, side, "sell")
    same = price_class(q["source"]) == price_class(pos["price_source"])
    recent = [p[1] + st["basis"] for p in st["history"][-12:]]
    reason, state = strat.exit_reason(ecfg, pos, q, elapsed, move, now, same, recent)
    if reason:
        if now - st["close_fail_ts"] >= 3:
            await close_position(bid, reason)
        return
    if pos.get("manual") and cfg["manual_hands_off"]:
        think(f"hold{pos['id']}:manual", f"Holding your manual {side} from {pc(pos['entry'])}, now {pc(mid)}. "
                                         f"Hands-off is ON, so I won't sell it. Use Cash out when you want out.", "info")
        return
    edge = move if side == "UP" else -move
    think(f"hold{pos['id']}:{state}", f"{state.capitalize()} {side} from {pc(pos['entry'])}, now {pc(mid)}. "
                                     f"BTC is {edge:+.3f}% on my side of the target. I exit if the gap flips "
                                     f"for {cfg['inval_hold_sec']:.0f}s, not on price noise.", "info")


def recent_rounds(key: str, n: int = 5) -> list:
    """The last n back-to-back rounds' values for key (stops at a gap, e.g. after a restart)."""
    out, expect = [], (st["window_start"] or 0) - WINDOW
    for r in reversed(st["rounds"]):
        if r.get("ws") != expect or len(out) >= n:
            break
        out.append(r.get(key))
        expect -= WINDOW
    return list(reversed(out))


def evaluate_entry(q: Dict[str, Any], elapsed: float, move: float):
    """Builds the context snapshot and runs strategy.evaluate_entry (the same function the backtester uses).
    Returns (side, p_win, edge, gates)."""
    ws, now = st["window_start"], time.time()
    if st["pause_until"] and now >= st["pause_until"]:
        st["pause_until"], st["loss_streak"] = 0.0, 0
        add_log("Losing-streak pause is over. Trading again.")
    sig = st["signal"]
    ss = st["side_since"]
    basis, target = st["basis"], st["window_open"]
    prices = [p[1] + basis for p in st["history"][-150:] if p[0] >= ws]
    ctx = {
        "elapsed": elapsed, "move": move, "signal": sig, "quote": q, "prices": prices, "target": target,
        "rets": [(b[1] - a[1]) / a[1] * 100 for a, b in zip(st["history"][-121:-1], st["history"][-120:])
                 if a[1] and b[0] - a[0] == 1],
        "recent_outcomes": recent_rounds("outcome"), "recent_terry": recent_rounds("terry_lean"),
        "side_held": (now - ss["since"]) if ss["side"] == sig.get("side") and sig.get("side") else 0.0,
        "odds_drop": {s: odds_drop(s, cfg["knife_window_sec"]) for s in ("UP", "DOWN")},
        "n_trades": st["win_trades"].get(ws, 0), "n_losses": st["win_losses"].get(ws, 0),
        "last_exit_loss": st["last_exit_loss"], "since_exit": now - st["last_exit_ts"],
        "side_blocked": st["side_block"].get(ws, ()), "position": st["position"] is not None,
        "paused": cfg["paused"], "partial": st["partial"], "entry_blocked": now < st["entry_block_until"],
        "pause_left": max(0.0, st["pause_until"] - now), "live": cfg["live_trading"], "est_vol_pct": EST_VOL_PCT,
    }
    side, p, edge, G, info = strat.evaluate_entry(cfg, ctx)
    st["eval"] = info
    return side, p, edge, G


async def consider_entry(q: Dict[str, Any], elapsed: float, move: float, res) -> None:
    side, p, edge, G = res
    ws, now = st["window_start"], time.time()
    bad = next((g for g in G if not g["ok"]), None)
    rec = {"t": int(now), "e": round(elapsed), "w": ws, "side": side, "ok": bad is None,
           "gates": [{k: g[k] for k in ("key", "label", "ok", "note", "fix") if k in g} for g in G if not g["ok"]][:3],
           "p": None if p is None else round(p, 3)}
    if st["decisions"] and st["decisions"][-1]["t"] == rec["t"]:
        st["decisions"][-1] = rec  # one record per second, so /why reaches back the full 25 minutes
    else:
        st["decisions"].append(rec)
    del st["decisions"][:-1500]
    if bad:
        return think(f"gate:{bad['key']}:{side}", f"Waiting. {bad['label']}." + (f" {bad['note']}" if bad["note"] else ""))
    price = fill_px(q, side, "buy")
    why = (f"Every gate passed: {side} held {cfg['confirm_sec']:.0f}s+, market {pc(q[side.lower()])}, win chance "
           f"{p * 100:.0f}% vs cost {price * (1 + cfg['fee_pct'] / 100) * 100:.0f}% (+{edge * 100:.1f} pts).")
    try:
        await open_position(side, q, manual=False, confidence=st["signal"]["confidence"], move_pct=move, why=why)
        st["decisions"][-1]["bought"] = f"Bought {side} at {pc(price)}"
    except Exception as e:  # noqa: BLE001
        fails = st["entry_fails"][ws] = st["entry_fails"].get(ws, 0) + 1
        if cfg["live_trading"] and fails >= 3:  # don't hammer the exchange: stand down until the next round
            st["entry_block_until"] = ws + WINDOW
            add_log(f"Live orders failed {fails} times this round, so I'm standing down until the next round.")
        else:
            st["entry_block_until"] = time.time() + 10
        add_log(f"Entry failed: {e}")
        log_event("error", where="entry", error=str(e))
        think(f"entryfail{ws}:{int(now)}", f"⚠️ I wanted to buy {side} but it failed: {e}", "loss")


def us_tick_fields() -> Dict[str, Any]:
    """Polymarket US for the same second (Up bid/ask) and its estimated start price, when known."""
    out: Dict[str, Any] = {}
    u = us_now_fresh(st["window_start"])
    if u:
        out["usb"], out["usa"] = u["ub"], u["ua"]
        rec = st["us_rec"].setdefault(st["window_start"], {"n": 0, "first": None, "via": Counter()})
        rec["n"] += 1
        rec["via"][u.get("via") or "rest"] += 1
        if rec["first"] is None:
            rec["first"] = int(time.time() - st["window_start"])
    t = st["us_T"].get(st["window_start"])
    if t:
        out["usT"] = t
    return out


OLD_TICKS_KEEP = 8  # zipped recordings kept besides the two live files: about 12 more days, a few MB each


def _keep_old_ticks() -> None:
    """Before a rotation overwrites ticks.jsonl.1, set it aside and zip it in the background: rules need weeks of data."""
    old = TICK_FILE.with_suffix(".jsonl.1")
    if not old.exists():
        return
    part = DATA_DIR / f"oldticks-{int(time.time())}.jsonl"
    old.replace(part)

    def work() -> None:
        try:
            gz = part.with_suffix(".jsonl.gz")
            with part.open("rb") as f, gzip.open(gz.with_suffix(".tmp"), "wb") as g:
                shutil.copyfileobj(f, g)
            gz.with_suffix(".tmp").replace(gz)
            part.unlink()
            for p in sorted(DATA_DIR.glob("oldticks-*.jsonl.gz"))[:-OLD_TICKS_KEEP]:
                p.unlink()
        except Exception as e:  # noqa: BLE001
            print(f"old ticks not kept: {type(e).__name__}", flush=True)
    threading.Thread(target=work, daemon=True).start()


def record_tick(ts: int, btc: float, q: Dict[str, Any]) -> None:
    """One JSON line per second with everything the strategy saw, so backtest.py can replay REAL market data.
    Buffered and flushed every 20s; file rotates at 40 MB."""
    if not RECORD_TICKS:
        return
    st["tick_buf"].append(json.dumps({
        "ts": ts, "ws": st["window_start"], "btc": round(btc, 2), "basis": round(st["basis"], 2),
        "target": st["window_open"], "up": q.get("up"), "down": q.get("down"), "ub": q.get("up_bid"),
        "ua": q.get("up_ask"), "db": q.get("down_bid"), "da": q.get("down_ask"), "src": q.get("source"),
        "partial": st["partial"], **us_tick_fields()}, separators=(",", ":")))
    if len(st["tick_buf"]) >= 20:
        buf, st["tick_buf"] = st["tick_buf"], []
        try:
            DATA_DIR.mkdir(parents=True, exist_ok=True)
            if TICK_FILE.exists() and TICK_FILE.stat().st_size > 40_000_000:
                _keep_old_ticks()
                TICK_FILE.replace(TICK_FILE.with_suffix(".jsonl.1"))
            with TICK_FILE.open("a") as f:
                f.write("\n".join(buf) + "\n")
        except Exception:  # noqa: BLE001
            pass


# ============================================================ US HOLD ==
# Live money on Polymarket US: buy once a round when the model's win chance beats the US price by the profile's
# edge AFTER the taker fee, the real book depth for the stake and a safety buffer; hold it to settlement (one fee,
# not two), with the profile's optional stop. Same math as the US lab's "Hold to the end" tests (ushold.py).
HOLD_FILE = DATA_DIR / "us_hold.json"
HOLD_MICRO = float(os.environ.get("HOLD_MICRO_STAKE", "2"))     # stake cap until the live record earns more
HOLD_PROVE_N = int(os.environ.get("HOLD_PROVE_TRADES", "20"))   # live hold trades needed before scaling up
HOLD: Dict[str, Any] = {"enabled": os.environ.get("LIVE_ENGINE", "hold") != "winston",
                        "v": dict(ushold.DEFAULTS), "stake": 1.0}
HOLD_RUN: Dict[str, Dict[str, Any]] = {}  # per account: this round's decision state (not saved)


def hold_preset_once() -> None:
    """Dec 11: the owner asked for the hold-to-the-end preset to be set for him, once (later changes are his)."""
    mark = DATA_DIR / "hold_preset_v1.done"
    if mark.exists():
        return
    vals = next(p["values"] for p in PRESET_LIST if p["id"] == "hold")
    for k, v in vals.items():
        try:
            set_cfg(k, v)
        except Exception:  # noqa: BLE001
            pass
    save_state()
    try:
        mark.write_text(str(int(time.time())))
    except Exception:  # noqa: BLE001
        pass
    add_log("Settings switched to the 'Hold to the end' preset (one time, as asked). Live stays OFF until you turn it on.")


def hold_load() -> None:
    try:
        d = json.loads(HOLD_FILE.read_text())
    except Exception:  # noqa: BLE001
        return
    HOLD["enabled"] = bool(d.get("enabled", HOLD["enabled"]))
    HOLD["v"] = ushold.clean(d.get("v") or {}, ushold.DEFAULTS)
    if int(d.get("ver") or 1) < 2:
        # Dec 12: the 12 pt price stop was never in the US lab and lost $1,666 over 113 paper trades (0% win):
        # the thin US book dips 12 pts on noise and the stop sells at the bottom. Back to the lab-tested exits.
        HOLD["v"]["price_stop"] = 0.0
        hold_save()
    if int(d.get("ver") or 1) < 3:
        # Dec 14: back to exactly what the US lab tested (+$405 over 189 trades): ride winners to the $1 settlement
        # instead of selling at 93c, and the 60-240s entry window from ushold.PROFILES (15s entries were untested; the
        # lab's early 20-150s window lost $515). Paper had been stopping out ~46% of trades and capping every win.
        HOLD["v"]["take_at"] = 1.0
        hold_save()
    if int(d.get("ver") or 1) < 4:
        # Dec 15: the 25% stop picked the loser every time today (3/3 rounds went the other way), but the losses were
        # -$29 to -$38 against +$9 to +$13 wins because entries went up to 84c. Every US lab reading of "stop under
        # 25%, US price 85c max" beat the uncapped version (+$28 to +$185 vs +$15). Cap entries at 85c.
        HOLD["v"]["max_ask"] = min(HOLD["v"]["max_ask"], 0.85)
        hold_save()
    if isinstance(d.get("stake"), (int, float)):
        HOLD["stake"] = max(1.0, float(d["stake"]))


def hold_save() -> None:
    try:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        tmp = HOLD_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps({"ver": 4, "enabled": HOLD["enabled"], "v": HOLD["v"], "stake": HOLD["stake"]}))
        tmp.replace(HOLD_FILE)
    except Exception as e:  # noqa: BLE001
        print(f"US hold: could not save ({e})", flush=True)


def hold_record(trades: Optional[List[Dict[str, Any]]] = None, mode: str = "live") -> Dict[str, Any]:
    rows = [t for t in (st["trades"] if trades is None else trades) if t.get("engine") == "hold" and t.get("mode") == mode]
    return {"n": len(rows), "pnl": round(sum(t["pnl"] for t in rows), 2), "wins": sum(t["pnl"] > 0 for t in rows),
            "fees": round(sum(t.get("fee") or 0 for t in rows), 2)}


def hold_stake() -> Tuple[float, str]:
    """Micro stakes until the live hold record has HOLD_PROVE_N trades AND is net positive after fees."""
    rec = hold_record()
    want = float(HOLD["stake"])
    if want > HOLD_MICRO and not (rec["n"] >= HOLD_PROVE_N and rec["pnl"] > 0):
        return HOLD_MICRO, (f"capped at ${HOLD_MICRO:g} until {HOLD_PROVE_N} live hold trades are net positive "
                            f"(now {rec['n']} trades, ${rec['pnl']:+.2f})")
    return want, ""


FEED_MAX_BASIS = float(os.environ.get("FEED_MAX_BASIS", "40"))     # $ Coinbase may differ from Polymarket's price
FEED_MAX_BASIS_JUMP = float(os.environ.get("FEED_MAX_BASIS_JUMP", "15"))  # $ change vs recent rounds' typical gap


def feed_check() -> str:
    """Live money only trades when Coinbase agrees with the price Polymarket settles on. Returns why not, or ''."""
    if st["open_source"] not in ("polymarket price-to-beat", US_SRC):
        return "Polymarket's own target for this round isn't in yet"
    b, hist = st["basis"], sorted(list(st["pm_basis"])[:-1])
    if abs(b) > FEED_MAX_BASIS:
        return f"Coinbase is ${b:+.0f} off Polymarket's price this round, too far to trust"
    if len(hist) >= 4 and abs(b - hist[len(hist) // 2]) > FEED_MAX_BASIS_JUMP:
        return f"Coinbase vs Polymarket gap jumped to ${b:+.0f} (usually ${hist[len(hist) // 2]:+.0f})"
    return ""


def hold_model(ws: int, elapsed: float) -> Optional[float]:
    if st["partial"]:
        return None
    raws = [p for t, p in st["history"] if t >= ws]  # this round's Coinbase prices, like the lab
    return ushold.p_up(raws, st["us_T"].get(ws), int(elapsed))


def hold_terry() -> Optional[Tuple[str, float]]:
    t = terry_fresh()
    if not t or not terry_matches(t, WINDOW - (time.time() - (st["window_start"] or 0))):
        return None
    item = t["item"]
    ch = item.get("lock") if isinstance(item.get("lock"), dict) else item.get("call") if isinstance(item.get("call"), dict) else None
    side = norm_side(ch.get("side")) if ch else None
    conf = norm_conf(ch.get("chance") if ch.get("chance") is not None else ch.get("confidence")) if ch else None
    return (side, conf or 0.0) if side else None


async def hold_consider(elapsed: float, ws: int) -> None:
    c, now, uid = HOLD["v"], time.time(), ACTIVE["uid"]
    R = HOLD_RUN.setdefault(uid, {})
    if R.get("ws") != ws:
        R.clear()
        R.update(ws=ws, done=False, fails=0, run=(None, 0, -1), last=None)
    t = int(elapsed)
    if R["done"] or R["run"][2] == t:
        return
    live = cfg["live_trading"]
    stake, cap_why = hold_stake() if live else (float(cfg["stake_usd"]), "")

    def skip(why: str) -> None:
        R["last"] = {"t": t, "ok": False, "why": why}
        R["run"] = (None, 0, t)
        think(f"hold:{why[:24]}", f"{'Live (hold to the end)' if cfg['live_trading'] else 'Paper (brain)'}: waiting. {why}.", "wait")

    if cfg["paused"]:
        return skip("paused")
    if st["partial"]:
        return skip("joined this round late, sitting it out")
    if live and (why := feed_check()):
        return skip(why)
    if now - st["btc_ts"] > c["max_feed_age"]:
        return skip("BTC feed is stale")
    if now - st["us_ws_alive"] > c["max_book_age"]:
        return skip("Polymarket US order book stream is stale")
    brain = None
    if not live:  # Dec 30: the brain runs the paper account (the old rule lost $1,390 over 2,000 paper trades)
        pend = R.get("brain")
        if not pend:
            b = edges.brain_pick(*_edge_quotes(ws)) if 12 <= t <= 284 else None
            if b is None:
                return skip("brain needs live prices from both sites" if 12 <= t <= 284 else "too early or late in the round")
            if b["edge"] < edges.BRAIN_EDGE:
                return skip(f"brain sees {b['edge'] * 100:+.1f} pts on {b['side']} after the fee, needs {edges.BRAIN_EDGE * 100:.0f}")
            R["brain"], R["run"] = {**b, "at": now + 1.0}, (None, 0, t)  # a real order takes about a second
            return
        if now < pend["at"]:
            return
        r = us_depth_px(pend["side"], "buy", stake / pend["ask"], ws)
        if r is None or r[0] > pend["ask"] + edges.SLIP or not edges.PX_LO <= r[0] <= edges.PX_HI:
            R["done"] = True
            think(f"hold:miss{ws}", f"Paper (brain): {pend['side']} jumped in price or costs under 5¢ or over 95¢. Skipping this round.", "wait")
            return
        brain = {"ok": True, "side": pend["side"], "px": r[0], "p": pend["p"], "edge": pend["edge"], "t": t,
                 "why": f"brain says {pend['p'] * 100:.0f}% vs {pend['side']} at {r[0]:.2f}: {pend['edge'] * 100:+.1f} pts after the fee"}
    ask = {s_: us_side_now(s_, "buy", ws) for s_ in ("UP", "DOWN")}

    def depth(side: str, n: float) -> Optional[float]:
        r = us_depth_px(side, "buy", n, ws)
        return r[0] if r else None
    d = brain or ushold.decide(c, t, hold_model(ws, elapsed), ask, depth, stake, hold_terry())
    d["t"] = t
    R["last"] = d
    if not d["ok"]:
        R["run"] = (None, 0, t)
        think(f"hold:{d['why'][:24]}", f"{'Live' if live else 'Paper'} (hold to the end): waiting. {d['why']}.", "wait")
        return
    side, n, _ = R["run"]
    n = n + 1 if side == d["side"] else 1
    R["run"] = (d["side"], n, t)
    if not brain and n < c["confirm_sec"]:
        return
    bid = us_side_now(d["side"], "sell", ws)
    if not live and d["px"] is not None:  # paper pays what the stake really costs through the US book
        ask = {**ask, d["side"]: d["px"]}
    quote = {"up": ask["UP"] or 0.5, "down": ask["DOWN"] or 0.5, "up_ask": ask["UP"], "down_ask": ask["DOWN"],
             "up_bid": us_side_now("UP", "sell", ws), "down_bid": us_side_now("DOWN", "sell", ws),
             "source": "polymarket-us"}
    why = f"{'Brain' if brain else 'Hold to the end (' + ushold.PROFILES[c['profile']]['label'] + ')'}: {d['why']}." + (f" Stake {cap_why}." if cap_why else "")
    try:
        await open_position(d["side"], quote, manual=False, confidence=None, move_pct=st["last_move"] or 0.0,
                            stake=stake, why=why)
    except Exception as e:  # noqa: BLE001
        R["fails"] += 1
        R["done"] = R["fails"] >= 2  # don't hammer the exchange: two tries a round at most
        add_log(f"[{'LIVE' if live else 'PAPER'} HOLD] entry failed ({R['fails']}/2): {e}")
        log_event("error", where="hold_entry", error=str(e))
        return
    R["done"] = True  # once a round, like the lab
    pos = st["position"]
    if pos is not None:
        pos.update(engine="hold", hold_profile=c["profile"], hold_p=d["p"], hold_edge=d["edge"],
                   hold_px_model=d["px"], us_bid_at_entry=bid)
        if pos["mode"] == "paper":  # Polymarket US's API taker fee as a % of the stake: 0.0695 x (1 - price)
            pos["fee_pct"] = round(ushold.API_FEE * (1 - pos["entry"]) * 100, 4)
            pos.pop("us_entry", None)  # it already IS the US price: no separate shadow line
        save_state()
        add_log(f"[{pos['mode'].upper()} HOLD] BUY {d['side']} x{pos['shares']:g} at {pos['entry']:.2f}: {d['why']}")


async def hold_manage(elapsed: float, ws: int) -> None:
    pos = st["position"]
    if pos["window_start"] != ws:
        return  # settled at the round roll
    st["us_watch"].setdefault(pos["slug"], pos["window_start"] + WINDOW + 60)
    p = hold_model(ws, elapsed)
    c = {**HOLD["v"], "profile": pos.get("hold_profile", HOLD["v"]["profile"])}
    side = pos["side"]
    bid_now = us_side_now(side, "sell", ws)
    pex = ushold.price_exit(c, pos["entry"], bid_now, time.time() - pos.get("opened_at", 0))
    if pex and elapsed < WINDOW - 3 and time.time() - st["close_fail_ts"] >= 3:
        if pos["mode"] == "paper":  # selling early is a second taker order: add its fee
            pos["fee_pct"] = round(pos["fee_pct"] + ushold.API_FEE * bid_now * (1 - bid_now) / pos["entry"] * 100, 4)
        await close_position(bid_now, pex)
        return
    if pos["mode"] == "paper":
        # Dec 30, paper only: sell when Polymarket US pays more than the main site says the bet is worth, in place of
        # the model stop, which usually sold at 10-20c after most of the money was gone. Live keeps the old rule.
        _b, _a, mb, ma = _edge_quotes(ws)
        due = pos.get("overpay_due")
        if due and time.time() >= due:
            pos["overpay_due"] = None
            deep = us_depth_px(side, "sell", pos["shares"], ws)  # what the whole size gets, not just the best buyer
            bid_now = min(bid_now, deep[0]) if bid_now is not None and deep else None
            if bid_now is not None and 0 < bid_now < 1 and elapsed < WINDOW - 3 and time.time() - st["close_fail_ts"] >= 3:
                pos["fee_pct"] = round(pos["fee_pct"] + ushold.API_FEE * bid_now * (1 - bid_now) / pos["entry"] * 100, 4)
                await close_position(bid_now, "got out early: Polymarket US paid more than it was worth")
                return
        elif not due and elapsed < WINDOW - 5 and time.time() - pos.get("opened_at", 0) >= 1 \
                and edges.overpays(bid_now, mb, ma, side, edges.BRAIN_OUT):
            pos["overpay_due"] = time.time() + 1.0  # a real order takes about a second
        ps = None if p is None else (p if side == "UP" else 1 - p)
        think(f"hold{pos['id']}", f"Holding paper {side} (bought at {pc(pos['entry'])})"
              + (f", model now {ps * 100:.0f}%" if ps is not None else "")
              + ". Sells early if Polymarket US pays more than it's worth.", "info")
        return
    # Dec 15: the market must agree before the model stop sells. Over 37 paper stops, every one that fired with the
    # bid still at 50c+ (0.65, 0.67, 0.95, 0.99 x3) was on the side that went on to win.
    market_agrees = bid_now is None or bid_now < 0.5
    if (ushold.should_stop(c, side, p) and market_agrees and elapsed < WINDOW - 3
            and time.time() - st["close_fail_ts"] >= 3):
        bid = us_side_now(side, "sell", ws)
        ps = p if side == "UP" else 1 - p
        px = bid if bid is not None else pos["entry"]
        if pos["mode"] == "paper":  # selling early is a second taker order: add its fee
            pos["fee_pct"] = round(pos["fee_pct"] + ushold.API_FEE * px * (1 - px) / pos["entry"] * 100, 4)
        await close_position(px, f"model turned against it ({ps * 100:.0f}%)")
        return
    ps = None if p is None else (p if side == "UP" else 1 - p)
    think(f"hold{pos['id']}", f"Holding {pos['mode']} {side} to the end (bought at {pc(pos['entry'])})"
          + (f", model now {ps * 100:.0f}%" if ps is not None else "") + ".", "info")


def hold_view() -> Dict[str, Any]:
    stake, cap_why = hold_stake()
    today = datetime.now(TZ).date()
    return {"enabled": HOLD["enabled"], "settings": HOLD["v"], "profiles": ushold.PROFILES,
            "stake_setting": HOLD["stake"], "stake_now": stake, "stake_cap": cap_why,
            "live_on": cfg["live_trading"], "last": (HOLD_RUN.get(ACTIVE["uid"]) or {}).get("last"),
            "engine": cfg["engine"], "paper_record": hold_record(mode="paper"),
            "record": hold_record(), "today": hold_record([t for t in st["trades"] if trade_date(t) == today]),
            "fee_k": {"gate": HOLD["v"]["fee_k"], "app": ushold.APP_FEE, "api": ushold.API_FEE}}


async def tick_shared():
    """Market bookkeeping shared by everyone. Returns (quote, elapsed, move, ws) or None when the feed is down."""
    now, btc = time.time(), st["btc"]
    if btc is None or now - st["btc_ts"] > 20:
        return None
    ts, h = int(now), st["history"]
    new_second = not h or h[-1][0] != ts
    if new_second:
        h.append([ts, btc])
        del h[:-1800]
    else:
        h[-1][1] = btc
    ws = window_of(now)
    elapsed = now - ws
    if st["window_start"] != ws:
        await on_new_window(ws, elapsed, btc)
    open_price = st["window_open"]
    move = (btc + st["basis"] - open_price) / open_price * 100.0
    q = get_quote(WINDOW - elapsed, move)
    st["last_quote"], st["last_move"] = q, move
    if new_second:
        record_tick(ts, btc, q)
        st["src_count"][q["source"]] += 1
    if q["source"] != "estimated" and new_second:
        st["mid_hist"].append((now, q["up"], q["down"]))
    if new_second:
        total = q["up"] + q["down"]
        st["odds_hist"].append([ts, round(q["up"] / total * 100.0, 1)])
        del st["odds_hist"][:-900]
    if st["round_mom"] is None and elapsed >= 45 and abs(move) >= cfg["min_btc_move"] and not st["partial"]:
        st["round_mom"] = "UP" if move > 0 else "DOWN"  # the owner's Winston lean at 45s, scored at the round end
    if new_second:
        try:
            usp_tick(q, elapsed, ws)
        except Exception as e:  # noqa: BLE001  (the US paper account must never stop the engine)
            print(f"US paper error: {describe_exc(e)[:300]}", flush=True)
    return q, elapsed, move, ws


async def tick_user(q: Dict[str, Any], elapsed: float, move: float, ws: int) -> None:
    """One person's Winston for this tick: settle, read the signal, then manage or look for an entry."""
    now = time.time()
    if st["user_ws"] != ws:  # this person's first tick of a new round
        pos = st["position"]
        if pos is not None and pos["window_start"] != ws:
            await settle_position(st["prev_quote"] if pos["window_start"] == st["prev_ws"] else None)
        for d in (st["win_trades"], st["win_losses"], st["side_block"]):
            for k in [k for k in d if k < ws - 3 * WINDOW]:
                del d[k]
        st["side_since"] = {"side": None, "since": now}
        st["user_ws"] = ws
    if st["position"] is not None and st["position"]["window_start"] != ws:
        await settle_position(None)
    st["signal"] = signal_snapshot(move, WINDOW - elapsed)
    lean = "UP" if move >= cfg["min_btc_move"] else "DOWN" if move <= -cfg["min_btc_move"] else None
    if st["side_since"]["side"] != lean:
        st["side_since"] = {"side": lean, "since": now}
    res = evaluate_entry(q, elapsed, move)
    st["gates"] = res[3]
    pos = st["position"]
    if pos is not None and pos.get("engine") == "hold":
        await hold_manage(elapsed, ws)
    elif pos is not None:
        await manage_position(q, elapsed, move)
    elif (cfg["live_trading"] and HOLD["enabled"]) or cfg["engine"] == "hold":
        # real money never scalps: on Polymarket US every scalp pays the taker fee twice, and the US lab showed
        # every scalp variant losing to fees. Live entries come only from the hold-to-the-end engine.
        await hold_consider(elapsed, ws)
    else:
        await consider_entry(q, elapsed, move, res)


async def tick() -> None:
    async with as_user(OWNER):
        shared = await tick_shared()
    for uid in list(CTX):
        try:
            async with as_user(uid):
                if shared is None:
                    think("nofeed", "The BTC price feed is down or stale. I won't trade blind.")
                else:
                    await tick_user(*shared)
        except HTTPException:
            continue  # account was removed mid-loop
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            print(f"Engine error for {user_name(uid)}: {type(e).__name__}: {e}", flush=True)


# =========================================================== BACKGROUND ==
def on_price(p: float, source: str, ex_ts: Optional[float] = None) -> None:
    t = time.time()
    st["btc"], st["btc_ts"], st["feed_source"] = p, t, source
    st["ticks"].append((t, p))
    if ex_ts:
        lat = (t - ex_ts) * 1000.0
        st["latency_ms"] = lat if st["latency_ms"] is None else st["latency_ms"] * 0.9 + lat * 0.1
    st["evt"].set()  # wake the engine NOW: this is what makes entries instant


async def feed_task() -> None:
    delay = 1.0
    while True:
        try:
            async with websockets.connect("wss://ws-feed.exchange.coinbase.com", ping_interval=20,
                                          ping_timeout=20, max_size=2 ** 20) as ws:
                await ws.send(json.dumps({"type": "subscribe", "product_ids": ["BTC-USD"], "channels": ["ticker"]}))
                async for raw in ws:
                    m = json.loads(raw)
                    if m.get("type") == "ticker" and m.get("price"):
                        delay = 1.0
                        ex = None
                        try:
                            ex = datetime.fromisoformat(m["time"].replace("Z", "+00:00")).timestamp()
                        except Exception:  # noqa: BLE001
                            pass
                        on_price(float(m["price"]), "coinbase-ws", ex)
                        if ex:
                            speed.TAPE["btc"].append((ex * 1000, float(m["price"]), None))
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            st["feed_source"] = f"reconnecting ({type(e).__name__})"
        await asyncio.sleep(delay)
        delay = min(15.0, delay * 2)  # exponential backoff


def fetch_spot() -> float:
    r = requests.get("https://api.coinbase.com/v2/prices/BTC-USD/spot", timeout=5)
    r.raise_for_status()
    return float(r.json()["data"]["amount"])


async def rest_task() -> None:
    """Fallback only: used while the WebSocket is silent for >4s."""
    while True:
        await asyncio.sleep(2)
        if time.time() - st["btc_ts"] > 4:
            try:
                on_price(await asyncio.to_thread(fetch_spot), "coinbase-rest")
            except Exception:  # noqa: BLE001
                pass


def pm_update(asset: str, bid: Optional[float] = None, ask: Optional[float] = None) -> None:
    if st["pm_sub"] and asset not in st["pm_sub"]:
        return  # late message for a round we already dropped
    b = st["books"].setdefault(asset, {})
    if bid is not None:
        b["bid"] = bid
    if ask is not None:
        b["ask"] = ask
    b["ts"] = time.time()


def _f(v: Any) -> Optional[float]:
    try:
        return float(v) if v not in (None, "") else None
    except (TypeError, ValueError):
        return None


SPEED: Dict[str, Any] = {"evt": asyncio.Event(), "lag": speed.Lag(), "led": None, "err": "", "shown": False}


def pm_handle(m: Dict[str, Any]) -> None:
    et = m.get("event_type")
    if m.get("timestamp") and et == "price_change":
        x = speed.stamp_ms(m["timestamp"])
        if x:
            SPEED["lag"].add("main feed delay ms", speed.now_ms() - x)
    if et == "book" and m.get("asset_id"):
        bids = [float(x["price"]) for x in m.get("bids", []) if float(x.get("size", 0)) > 0]
        asks = [float(x["price"]) for x in m.get("asks", []) if float(x.get("size", 0)) > 0]
        pm_update(m["asset_id"], max(bids) if bids else 0.0, min(asks) if asks else 1.0)
    elif et == "price_change":
        for c in m.get("price_changes", []):
            if c.get("asset_id"):
                pm_update(c["asset_id"], _f(c.get("best_bid")), _f(c.get("best_ask")))
        SPEED["main_ms"] = speed.stamp_ms(m.get("timestamp")) or SPEED.get("main_ms", 0)
    elif et == "best_bid_ask" and m.get("asset_id"):
        pm_update(m["asset_id"], _f(m.get("best_bid")), _f(m.get("best_ask")))
    else:
        return
    st["evt"].set()
    SPEED["evt"].set()


def pm_tokens() -> set:
    out = set()
    for g in st["gamma"].values():
        out.update((g.get("tokens") or {}).values())
    return out


async def pm_ws_task() -> None:
    """Primary odds source: Polymarket order-book stream. Re-subscribes as new windows' markets appear."""
    delay = 1.0
    while True:
        helpers = []
        try:
            async with websockets.connect(PM_WS_URL, ping_interval=None, max_size=2 ** 22) as ws:
                st["pm_sub"] = set()
                st["books"].clear()
                st["pm_status"] = "connected"

                async def pinger():
                    while True:
                        await asyncio.sleep(10)
                        await ws.send("PING")

                async def subscriber():
                    first = True
                    while True:
                        want = pm_tokens()
                        new = want - st["pm_sub"]
                        if new:
                            msg = ({"assets_ids": sorted(new), "type": "market"} if first
                                   else {"assets_ids": sorted(new), "operation": "subscribe"})
                            await ws.send(json.dumps(msg))
                            st["pm_sub"] |= new
                            first = False
                        old = st["pm_sub"] - want
                        if old and not first:  # finished rounds: unsubscribe so the stream stays small
                            await ws.send(json.dumps({"assets_ids": sorted(old), "operation": "unsubscribe"}))
                            st["pm_sub"] -= old
                            for tok in old:
                                st["books"].pop(tok, None)
                        await asyncio.sleep(0.5)

                helpers = [asyncio.create_task(pinger()), asyncio.create_task(subscriber())]
                async for raw in ws:
                    delay = 1.0
                    if raw in ("PONG", b"PONG"):
                        continue  # keep-alive only: does not prove the book is fresh
                    st["pm_last_msg"] = time.time()
                    try:
                        data = json.loads(raw)
                    except Exception:  # noqa: BLE001
                        continue
                    for m in (data if isinstance(data, list) else [data]):
                        if isinstance(m, dict):
                            pm_handle(m)
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            st["pm_status"] = f"reconnecting ({type(e).__name__})"
        finally:
            for t in helpers:
                t.cancel()
        await asyncio.sleep(delay)
        delay = min(15.0, delay * 2)


def fetch_terry() -> Dict[str, Any]:
    r = requests.get("https://terrycalls.com/api/v1/calls", params={"horizon": "5m"},
                     headers={"X-API-Key": os.environ["TERRY_API_KEY"].strip(), "Accept": "application/json"}, timeout=6)
    if r.status_code == 429:
        raise RuntimeError("rate limited")
    r.raise_for_status()
    return r.json()


async def terry_task() -> None:
    while True:
        delay = TERRY_POLL_SEC
        if not os.environ.get("TERRY_API_KEY", "").strip():
            st["terry_status"] = "no API key"
            await asyncio.sleep(10)
            continue
        try:
            data = await asyncio.to_thread(fetch_terry)
            item = next((m for m in data.get("markets", []) if str(m.get("horizon", "")).lower().startswith("5")), None)
            if item is None:
                st["terry_status"] = "no 5m market in response"
            else:
                st["terry"] = {"item": item, "fetched": time.time(), "stale": bool(data.get("stale"))}
                st["terry_status"] = "stale" if data.get("stale") else "ok"
                terry_announce()
                adopt_price_to_beat()
                st["evt"].set()
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            st["terry_status"] = f"error: {e}"
            if "rate limited" in str(e):
                delay = 30
        await asyncio.sleep(delay)


SIDE_WORDS = {"up": "up", "yes": "up", "higher": "up", "down": "down", "no": "down", "lower": "down"}


def _jl(v: Any) -> list:
    if isinstance(v, str):
        try:
            v = json.loads(v)
        except Exception:  # noqa: BLE001
            return []
    return list(v or [])


def gamma_ptb(ev: Dict[str, Any]) -> Optional[float]:
    """Polymarket's own price to beat for this round (eventMetadata.priceToBeat, Chainlink BTC/USD 60s TWAP)."""
    md = ev.get("eventMetadata")
    if isinstance(md, str):
        try:
            md = json.loads(md)
        except Exception:  # noqa: BLE001
            md = None
    v = _num(md.get("priceToBeat")) if isinstance(md, dict) else None
    return v if v and v > 0 else None


def adopt_pm_price_to_beat(ws: int, ptb: Optional[float]) -> None:
    """Polymarket's priceToBeat is THE target (it outranks Terry's copy). Basis = target minus Coinbase's average
    over the same 60 seconds the TWAP covers, so the chart and the gap maths sit on the market's own price."""
    if not ptb or st["window_start"] != ws or st["open_source"] in ("polymarket price-to-beat", US_SRC):
        return
    pts = [p for t, p in st["history"] if ws - 60 <= t < ws]
    cb = (sum(pts) / len(pts)) if len(pts) >= 30 else hist_price_at(ws)
    if cb is None or abs(ptb - cb) / cb * 100 > 0.15:
        if st.get("pm_ptb_warned") != ws:
            st["pm_ptb_warned"] = ws
            log_shared(f"Polymarket target {ptb:,.2f} not used this round: "
                       + ("no Coinbase price from the round start (joined late)" if cb is None
                          else f"too far from Coinbase {cb:,.2f}"))
        return
    st["window_open"], st["basis"] = ptb, ptb - cb
    st["open_source"], st["partial"] = "polymarket price-to-beat", False
    st["pm_basis"].append(ptb - cb)
    log_shared(f"Target {ptb:,.2f} from Polymarket; basis vs Coinbase {ptb - cb:+.2f}")


US_SRC = "polymarket-us target"
_US_PTB_KEY = re.compile(r"price.?to.?beat|strike|target|reference.?price|open.?price|start.?price|threshold|"
                         r"settle.?price|benchmark|line", re.I)
_MONEY = re.compile(r"\$\s?(\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d{4,7}(?:\.\d+)?)")


def us_find_ptb(obj: Any, ref: float) -> Tuple[Optional[float], str]:
    """The round's target inside Polymarket US's event/market JSON. Any price-like field (or a $ amount in the text)
    within 0.3% of BTC counts; a named field beats text."""
    hits: List[Tuple[int, float, str]] = []

    def num(v: Any) -> Optional[float]:
        if isinstance(v, dict):
            v = v.get("value", v.get("amount"))
        try:
            return float(str(v).replace("$", "").replace(",", "").strip())
        except (TypeError, ValueError):
            return None

    def walk(o: Any, path: str, depth: int) -> None:
        if depth > 6:
            return
        if isinstance(o, dict):
            for k, v in o.items():
                pth = f"{path}.{k}" if path else str(k)
                if _US_PTB_KEY.search(str(k)):
                    x = num(v)
                    if x and abs(x - ref) / ref < 0.003:
                        hits.append((0, x, pth))
                        continue
                if isinstance(v, str) and len(v) > 8:
                    for m in _MONEY.finditer(v):
                        x = num(m.group(1))
                        if x and abs(x - ref) / ref < 0.003:
                            hits.append((1, x, pth + " (text)"))
                walk(v, pth, depth + 1)
        elif isinstance(o, list):
            for i, v in enumerate(o[:10]):
                walk(v, f"{path}[{i}]", depth + 1)

    walk(obj, "", 0)
    if not hits:
        return None, ""
    hits.sort(key=lambda h: h[0])
    return hits[0][1], hits[0][2]


def adopt_us_ptb(ws: int, ptb: float, where: str) -> None:
    """Polymarket US's own target is THE target for the market we trade (it outranks the main Polymarket's,
    which settles on Chainlink, not BRTI). Basis = target minus Coinbase's 60s average, the same window US uses."""
    if st["window_start"] != ws or st["open_source"] == US_SRC:
        return
    cb = us_start_est(ws) or hist_price_at(ws)
    if cb is None or abs(ptb - cb) / cb * 100 > 0.15:
        return
    st["window_open"], st["basis"] = ptb, ptb - cb
    st["open_source"], st["partial"] = US_SRC, False
    st["pm_basis"].append(ptb - cb)
    log_shared(f"Target {ptb:,.2f} from Polymarket US ({where}); basis vs Coinbase {ptb - cb:+.2f}")


async def us_target_task() -> None:
    """Reads this round's target from Polymarket US itself, every few seconds until found (max 25 tries a round).
    Logs once per boot what the US JSON holds, so a missing field is easy to spot."""
    tried: Dict[int, int] = {}
    probed = False
    while True:
        w0 = st["window_start"]
        await asyncio.sleep(1 if w0 and time.time() - w0 < 20 else 3)  # fast right after the open, then ease off
        ws, ref = st["window_start"], st["btc"]
        if not ws or not ref or st["open_source"] == US_SRC or tried.get(ws, 0) >= 40 or time.time() - ws > WINDOW - 10:
            continue
        tried = {k: v for k, v in tried.items() if k >= ws - WINDOW}
        tried[ws] = tried.get(ws, 0) + 1
        slug = us_event_slug(ws)
        try:
            def grab() -> Dict[str, Any]:
                c = market_client()
                out: Dict[str, Any] = {"event": to_plain(c.events.retrieve_by_slug(slug))}
                try:
                    out["market"] = to_plain(c.markets.retrieve_by_slug("cpc-" + slug))
                except Exception:  # noqa: BLE001
                    pass
                return out
            data = await asyncio.to_thread(grab)
            ptb, where = us_find_ptb(data, ref)
            if not probed:
                probed = True
                ev = data.get("event") or {}
                ev = ev.get("event", ev) if isinstance(ev, dict) else {}
                print(f"USPTB probe {slug}: found {ptb} at {where or '-'} | event keys {sorted(ev.keys())[:60]} | "
                      f"eventMetadata {json.dumps(ev.get('eventMetadata'), default=str)[:400]}", flush=True)
            if ptb:
                adopt_us_ptb(ws, ptb, where)
                st["evt"].set()
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            if tried[ws] == 1:
                print(f"USPTB {slug}: {str(e)[:160]}", flush=True)


def fetch_gamma(slug: str) -> Dict[str, Any]:
    """Parse Polymarket's event JSON into {up, down, tokens}. Outcome names are mapped by label (never by
    position), closed markets are skipped, and an event whose slug doesn't match is rejected."""
    r = requests.get("https://gamma-api.polymarket.com/events", params={"slug": slug}, timeout=6)
    r.raise_for_status()
    data = r.json()
    ev = next((e for e in data if e.get("slug") == slug), None)
    if ev is None:
        raise RuntimeError("market not listed yet")
    for market in ev.get("markets", []):
        if market.get("closed"):
            continue
        outcomes, prices, ids = _jl(market.get("outcomes")), _jl(market.get("outcomePrices")), _jl(market.get("clobTokenIds"))
        sides = [SIDE_WORDS.get(str(o).strip().lower()) for o in outcomes]
        if set(sides) != {"up", "down"} or len(prices) != len(sides):
            continue
        px = {sd: norm_price(p) for sd, p in zip(sides, prices)}
        tokens = {sd: str(i) for sd, i in zip(sides, ids)} if len(ids) == len(sides) else {}
        return {"slug": slug, "up": px.get("up"), "down": px.get("down"), "tokens": tokens, "fetched": time.time(),
                "ptb": gamma_ptb(ev)}
    raise RuntimeError("no open Up/Down market in event")


def probe_gamma(slug: str) -> Dict[str, Any]:
    """Diagnostic for GET /debug/alignment: does Polymarket's Gamma JSON carry a price-to-beat / oracle field?
    Lists the top-level keys and any scalar field whose name looks like a price, strike, target or oracle."""
    try:
        r = requests.get("https://gamma-api.polymarket.com/events", params={"slug": slug}, timeout=6)
        r.raise_for_status()
        ev = next((e for e in r.json() if e.get("slug") == slug), None)
        if ev is None:
            return {"error": "event not listed (yet)"}
        pat = re.compile(r"price|strike|target|beat|oracle|chainlink|threshold|reference|open", re.I)
        found: Dict[str, Any] = {}

        def walk(o: Any, path: str, depth: int) -> None:
            if depth > 4 or len(found) >= 60:
                return
            if isinstance(o, dict):
                for k, v in o.items():
                    p = f"{path}.{k}" if path else str(k)
                    if isinstance(v, (dict, list)):
                        walk(v, p, depth + 1)
                    elif pat.search(str(k)) and v not in (None, ""):
                        found[p] = v if not isinstance(v, str) else v[:120]
            elif isinstance(o, list):
                for i, v in enumerate(o[:5]):
                    walk(v, f"{path}[{i}]", depth + 1)

        walk(ev, "", 0)
        mk = (ev.get("markets") or [{}])[0]
        return {"event_keys": sorted(ev.keys()), "market_keys": sorted(mk.keys()), "candidate_fields": found}
    except Exception as e:  # noqa: BLE001
        return {"error": f"{type(e).__name__}: {e}"}


async def gamma_task() -> None:
    """Caches current AND next window's market so token ids are known (and subscribed) before the roll."""
    while True:
        base = window_of(time.time())
        for i, w in enumerate((base, base + WINDOW)):
            slug = f"btc-updown-5m-{w}"
            try:
                st["gamma"][slug] = await asyncio.to_thread(fetch_gamma, slug)
                if i == 0:
                    st["gamma_status"] = "ok"
                    adopt_pm_price_to_beat(w, st["gamma"][slug].get("ptb"))
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001
                if i == 0:
                    st["gamma_status"] = f"error: {e}"
        for k in list(st["gamma"]):
            try:
                if int(k.rsplit("-", 1)[1]) < base - WINDOW:
                    for tok in (st["gamma"].pop(k).get("tokens") or {}).values():
                        st["books"].pop(tok, None)
            except Exception:  # noqa: BLE001
                st["gamma"].pop(k, None)
        await asyncio.sleep(3)


def fetch_mid(token: str) -> Optional[float]:
    r = requests.get("https://clob.polymarket.com/midpoint", params={"token_id": token}, timeout=4)
    r.raise_for_status()
    return norm_price(r.json().get("mid"))


async def clob_task() -> None:
    """REST midpoint fallback. Skips itself while the order-book stream is healthy."""
    while True:
        try:
            slug = f"btc-updown-5m-{window_of(time.time())}"
            if ws_quote(slug, time.time(), diag=False):
                st["clob_status"] = "idle (ws ok)"
            else:
                tok = (st["gamma"].get(slug) or {}).get("tokens") or {}
                if tok.get("up") and tok.get("down"):
                    up, dn = await asyncio.gather(asyncio.to_thread(fetch_mid, tok["up"]),
                                                  asyncio.to_thread(fetch_mid, tok["down"]))
                    if up is not None and dn is not None:
                        st["clob"] = {"slug": slug, "up": up, "down": dn, "fetched": time.time()}
                        st["clob_status"] = "ok"
                        st["evt"].set()
                    else:
                        st["clob_status"] = "no midpoint yet"
                else:
                    st["clob_status"] = "waiting for market ids"
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            st["clob_status"] = f"error: {e}"
        await asyncio.sleep(1.5)


# ================================================================== LAB ==
LAB_EVERY = max(1.0, float(os.environ.get("LAB_EVERY_HOURS", "24"))) * 3600
LAB_FILE = DATA_DIR / "lab_report.json"
SHARED_FILE = DATA_DIR / "shared_presets.json"
COMMUNITY_FILE = DATA_DIR / "community_report.json"
COMMUNITY_EVENTS = DATA_DIR / "community_events.jsonl"


LAB_PROC_LOCK = asyncio.Lock()  # one lab.py process at a time: two at once ran the server out of memory (exit -9)


def lab_rc_note(rc: int) -> str:
    """What a lab process's exit code means ('' when it finished normally)."""
    if rc == 0:
        return ""
    if rc in (-9, 137):
        return ": the server ran out of memory. It runs again on its own later"
    return f" (error {rc})"


def lab_done_status(rc: int) -> str:
    when = datetime.now(TZ).strftime('%b %d %H:%M')
    return f"stopped {when}{lab_rc_note(rc)}" if rc in (-9, 137) else f"finished {when}{lab_rc_note(rc)}"


async def run_lab_process(*extra: str, quiet: bool = False, on_start: Optional[Callable[[], None]] = None) -> int:
    """lab.py in its own low-priority process, one at a time (a second one waits its turn). on_start runs when this
    one's turn comes. quiet=True (someone else's fix test) keeps its lines out of the server log unless it fails."""
    async with LAB_PROC_LOCK:
        if on_start:
            on_start()
        cmd = [sys.executable, str(BASE_DIR / "lab.py"), str(DATA_DIR), *extra]
        if shutil.which("nice"):
            cmd = ["nice", "-n", "15"] + cmd
        proc = await asyncio.create_subprocess_exec(*cmd, cwd=str(BASE_DIR), stdout=asyncio.subprocess.PIPE,
                                                    stderr=asyncio.subprocess.STDOUT)
        assert proc.stdout is not None
        tail: deque = deque(maxlen=6)
        async for raw in proc.stdout:
            line = raw.decode(errors="replace").rstrip()[:900]
            tail.append(line)
            if not quiet:
                print(line, flush=True)
        rc = await proc.wait()
    if rc != 0:
        print(f"LAB process {' '.join(extra) or '(main)'} exited with {rc}{lab_rc_note(rc)}", flush=True)
    if quiet and rc != 0:
        for line in tail:
            print("FIX error: " + line, flush=True)
    return rc


async def run_community() -> None:
    """Community report: everyone else's Winston, kept apart from the owner's own lab and logs."""
    if st["community_running"]:
        return
    st["community_running"], st["community_status"] = True, "running"
    try:
        for uid in list(CTX):  # make sure everyone's latest trades are on disk first
            if uid != OWNER:
                async with as_user(uid):
                    save_state()
        rc = await run_lab_process("--community")
        st["community_status"] = lab_done_status(rc)
    except asyncio.CancelledError:
        raise
    except Exception as e:  # noqa: BLE001
        st["community_status"] = f"failed: {type(e).__name__}: {e}"
    finally:
        st["community_running"] = False


async def run_lab() -> None:
    """Runs lab.py in its own low-priority process: trade analytics + replays of the recorded market."""
    if st["lab_running"]:
        return
    st["lab_running"] = True
    st["lab_status"] = "waiting for the US lab to finish first" if LAB_PROC_LOCK.locked() else "running"
    try:
        DATA_DIR.mkdir(parents=True, exist_ok=True)

        async with as_user(OWNER):  # the lab studies the owner's Winston
            inp = {"config": {**cfg, "live_trading": False}, "presets": PRESET_LIST + st["my_presets"]}
        (DATA_DIR / "lab_input.json").write_text(json.dumps(inp, default=str))
        rc = await run_lab_process(on_start=lambda: st.__setitem__("lab_status", "running"))
        st["lab_status"] = lab_done_status(rc)
        st["lab_running"] = False  # the owner's report is done: free the button before the community report runs
        log_shared(f"Lab report {st['lab_status']}.")
        if ACC.users():
            asyncio.create_task(run_community())  # its own flag; never holds the owner's Lab button
    except asyncio.CancelledError:
        raise
    except Exception as e:  # noqa: BLE001
        st["lab_status"] = f"failed: {type(e).__name__}: {e}"
        log_shared(f"Lab run failed: {e}")
    finally:
        st["lab_running"] = False


async def lab_task() -> None:
    await asyncio.sleep(float(os.environ.get("LAB_START_DELAY_SEC", "150")))
    while True:
        await run_lab()
        await asyncio.sleep(LAB_EVERY)


# ========================================================== TRADE STORY ==
# Tap a trade dot on the chart: what happened in that trade, second by second, and what other exit rules would
# have done with it. "Test a fix for moments like this" then replays small changes on every similar trade and on
# every recorded round (lab.py --fix, its own low-priority process) and only offers one that wins overall.
FIX_DIR = DATA_DIR / "fixes"
FIX: Dict[str, Any] = {"running": None, "id": None, "last": {}}  # one fix test at a time, across all accounts


def _ticks_in(path: Path, t0: int, t1: int) -> List[Dict[str, Any]]:
    """Rows of one ticks file with t0 <= ts <= t1. The file is in time order, so a binary search finds the start
    without reading the whole 40 MB."""
    out: List[Dict[str, Any]] = []
    if not path.exists():
        return out
    with path.open("rb") as f:
        size = f.seek(0, 2)
        lo, hi = 0, size
        while hi - lo > 16384:
            mid = (lo + hi) // 2
            f.seek(mid)
            f.readline()
            try:
                ts = json.loads(f.readline())["ts"]
            except Exception:  # noqa: BLE001  (end of file or a torn line)
                hi = mid
                continue
            if ts < t0:
                lo = mid
            else:
                hi = mid
        f.seek(lo)
        if lo:
            f.readline()
        for line in f:
            try:
                r = json.loads(line)
            except ValueError:
                continue
            ts = r.get("ts") or 0
            if ts > t1:
                break
            if ts >= t0:
                out.append(r)
    return out


def ticks_between(t0: int, t1: int, buf: List[str]) -> List[Dict[str, Any]]:
    """Recorded seconds t0..t1 from the rotated file, the current file and the not-yet-written buffer."""
    rows = _ticks_in(TICK_FILE.with_suffix(".jsonl.1"), t0, t1) + _ticks_in(TICK_FILE, t0, t1)
    for line in buf:
        try:
            r = json.loads(line)
        except ValueError:
            continue
        if t0 <= (r.get("ts") or 0) <= t1:
            rows.append(r)
    return rows


def _mmss(t: float) -> str:
    t = max(0, int(round(t)))
    return f"{t // 60}:{t % 60:02d}"


def _pts(x: float) -> str:
    return f"{abs(round(x * 100)):g}"


def story_text(tr: Dict[str, Any], pat: Dict[str, Any], t_in: int, gap: Optional[float], stop_at: float,
               need_usd: Optional[float]) -> List[str]:
    """The trade in a few plain sentences."""
    side, entry, ex = tr["side"].capitalize(), float(tr["entry"]), float(tr.get("exit") or 0)
    who_ = "You" if tr.get("manual") else "Winston"
    s = f"{who_} bought {side} at {pc(entry)}, {_mmss(t_in)} into the round"
    if gap is not None:
        s += f", with BTC ${abs(gap):,.0f} {'above' if gap >= 0 else 'below'} the price to beat"
    out = [s + "."]
    k = pat.get("kind")
    if k == "slow slide":
        t = (f"Over the next {pat['against_sec']} seconds BTC slid ${pat['against_usd']:,.0f} the wrong way. Its "
             f"fastest 2-second move was only ${pat['drop2_usd']:,.0f}")
        out.append(t + (f", less than the ${need_usd:,.0f} the quick exit watches for." if need_usd
                        else ", and the quick exit was off."))
    elif k == "sudden drop":
        t = f"BTC moved ${pat['drop2_usd']:,.0f} the wrong way within 2 seconds"
        out.append(t + (f" (${pat['against_usd']:,.0f} in total)." if pat["against_usd"] > pat["drop2_usd"] * 1.2 else "."))
    elif k == "gave back a gain":
        out.append(f"It was ahead first: the price reached {pc(pat['peak_bid'])}, {_pts(pat['peak_bid'] - entry)} points "
                   f"above what it paid. Then BTC turned ${pat['against_usd']:,.0f} the wrong way.")
    elif k == "odds fell on their own":
        out.append(f"BTC only moved ${pat['against_usd']:,.0f} the wrong way, but the price of {side} still fell to "
                   f"{pc(pat['low_bid'])}. Other traders pushed it down.")
    elif k == "ended on the wrong side":
        out.append("It was still open when the round ended, and BTC finished on the wrong side of the price to beat.")
    elif k == "clean win":
        t = (f"BTC moved ${pat['best_usd']:,.0f} its way, and " if pat["best_usd"] >= 2 else "") \
            + f"the price of {side} rose to {pc(pat['peak_bid'])}."
        out.append(t[0].upper() + t[1:])
    elif k == "won at the end":
        out.append("It was held to the end of the round and BTC finished on its side.")
    reason = str(tr.get("reason", ""))
    if reason.startswith("emergency stop"):
        slip = stop_at - ex
        out.append(f"The stop at {pc(stop_at)} sold it at {pc(ex)}" +
                   (f", {_pts(slip)} points past the stop: the price fell faster than Winston could sell." if slip >= 0.015
                    else "."))
    elif reason.startswith("BTC reversed"):
        out.append(f"The quick exit saw BTC turn and sold it at {pc(ex)}.")
    elif reason.startswith("gap invalidated"):
        out.append(f"BTC stayed on the wrong side of the price to beat, so Winston sold at {pc(ex)}.")
    elif reason.startswith("take profit"):
        out.append(f"Take profit sold it at {pc(ex)}.")
    elif reason.startswith("time exit"):
        out.append(f"The time limit closed it at {pc(ex)}.")
    elif reason.startswith("cash out"):
        out.append(f"You cashed out at {pc(ex)}.")
    elif reason.startswith(("profit locked", "gave back profit")):
        out.append(f"The trailing stop sold it at {pc(ex)}.")
    elif not reason.startswith(("window expired", "round ended")):
        out.append(f"Sold at {pc(ex)} ({reason}).")
    pnl = float(tr["pnl"])
    out.append(f"Result: {'+' if pnl >= 0 else '-'}${abs(pnl):.2f} after fees, held {round(tr.get('held_sec') or 0)} seconds.")
    return out


def build_story(tr: Dict[str, Any], c: Dict[str, Any], ticks: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Everything the trade card shows. Pure: works on copies, so it runs in a worker thread."""
    ws, side, entry = int(tr["window_start"]), tr["side"], float(tr["entry"])
    pnl, reason = float(tr["pnl"]), str(tr.get("reason", ""))
    t_in = max(0, min(WINDOW - 1, int(round(tr["opened_at"] - ws))))
    t_out = max(t_in, min(WINDOW, int(round(tr["closed_at"] - ws))))
    then = tr.get("stop_at") is not None  # trades from before v11.1 don't carry their exit settings
    stop_at = float(tr["stop_at"]) if then else round(max(0.0, entry - c["stop_loss"]), 4)
    tp_at = float(tr["tp_at"]) if tr.get("tp_at") is not None else round(min(c["max_tp_price"], entry + c["take_profit"]), 4)
    rev = (tr.get("rev_at") or [c["rev_exit_pct"], c["rev_window_sec"]])
    s: Dict[str, Any] = {
        "id": tr.get("id"), "side": side, "mode": tr.get("mode"), "manual": bool(tr.get("manual")), "pnl": round(pnl, 2),
        "entry": entry, "exit": tr.get("exit"), "reason": reason, "held_sec": tr.get("held_sec"), "stake": tr.get("stake"),
        "opened_at": tr["opened_at"], "closed_at": tr["closed_at"], "ws": ws, "t_in": t_in, "t_out": t_out,
        "stop_at": stop_at, "tp_at": tp_at, "levels_then": then, "why": tr.get("why") or "",
        "rev": rev, "recorded": False, "path": [], "whatifs": [], "pattern": {},
    }
    W = A.window_from_ticks(ws, ticks)
    gap = None
    if tr.get("btc_at_entry") and tr.get("btc_open"):
        gap = float(tr["btc_at_entry"]) - float(tr["btc_open"])
    if W is None or not any(W["sec"][t_in:t_out + 1]):
        s["summary"] = story_text(tr, {}, t_in, gap, stop_at, None)
        s["note"] = "This round wasn't recorded second by second, so only the basics are shown."
        return s
    sec, target = W["sec"], W["target"]
    s["recorded"], s["target"] = True, round(target, 2)
    if sec[t_in]:
        gap = sec[t_in]["btc"] - target
    pat = A.classify(W, t_in, t_out, side, entry, pnl, reason)
    s["pattern"] = pat
    s["can_test"] = bool(pat.get("kind"))
    need = (float(rev[0]) * pat.get("btc_entry", 0) / 100.0) if rev and float(rev[0] or 0) > 0 else None
    s["summary"] = story_text(tr, pat, t_in, gap, stop_at, need)
    for t in range(max(0, t_in - 20), min(WINDOW, t_out + 21)):
        r = sec[t]
        if r:
            s["path"].append([t, round(r["btc"], 2), A._bid(r, side), r[side.lower()]])
    stake = float(tr.get("stake") or c["stake_usd"])
    base = A.replay_hold(c, W, t_in, side, entry, stake)
    s["whatifs"].append({"label": "Your settings now", "now": True, **base})
    for cand in A.candidates(pat.get("kind"), c):
        if cand["exit_only"]:
            s["whatifs"].append({"label": cand["label"], "change": cand["change"],
                                 **A.replay_hold({**c, **cand["change"]}, W, t_in, side, entry, stake)})
    last = next((x for x in reversed(sec) if x), None)
    if last is not None:
        won = (side == "UP") == (last["btc"] >= target)
        fee = stake * float(c.get("fee_pct") or 0) / 100.0
        s["whatifs"].append({"label": "Held to the end of the round", "t_out": WINDOW, "exit": 1.0 if won else 0.0,
                             "reason": "round ended (won)" if won else "round ended (lost)",
                             "pnl": round(stake / entry * ((1.0 if won else 0.0) - entry) - fee, 2)})
    return s


def fix_view(uid: str, tid: str) -> Dict[str, Any]:
    rep = None
    try:
        rep = json.loads((FIX_DIR / f"{re.sub(r'[^A-Za-z0-9_-]', '', uid)}.json").read_text())
        if rep.get("id") != tid:
            rep = None
    except Exception:  # noqa: BLE001
        pass
    return {"running": FIX["running"] == uid and FIX["id"] == tid, "report": rep}


async def run_fix(uid: str) -> None:
    try:
        rc = await run_lab_process("--fix", re.sub(r"[^A-Za-z0-9_-]", "", uid), quiet=uid != OWNER)
        if rc != 0:
            p = FIX_DIR / f"{re.sub(r'[^A-Za-z0-9_-]', '', uid)}.json"
            p.write_text(json.dumps({"id": FIX["id"], "error": "The test stopped with an error. Try again later."}))
    except Exception as e:  # noqa: BLE001
        print(f"FIX failed: {e}", flush=True)
    finally:
        FIX["last"][uid] = time.time()
        FIX["running"], FIX["id"] = None, None


# ============================================================ US MARKETS ==
async def us_scan_task() -> None:
    """Once after boot: find this round's Polymarket US market and write the result to the logs (read-only)."""
    await asyncio.sleep(25)
    async with as_user(OWNER):
        ok = linked()
    if not ok:
        return
    ws = window_of(time.time())
    try:
        r = await asyncio.to_thread(us_find_route, ws)
        res = {k: r.get(k) for k in ("event", "title", "UP", "DOWN")}
    except Exception as e:  # noqa: BLE001
        res = {"error": str(e)[:300], "miss": st["us_last_miss"]}
    st["us_scan"] = res
    print("USMKT route this round: " + json.dumps(res, default=str)[:3000], flush=True)
    try:  # how the US market defines its target and settlement (read once, for the record)
        md = to_plain(market_client().markets.retrieve_by_slug("cpc-" + us_event_slug(ws)))
        md = md.get("market", md) if isinstance(md, dict) else {}
        ev = to_plain(market_client().events.retrieve_by_slug(us_event_slug(ws)))
        ev = ev.get("event", ev) if isinstance(ev, dict) else {}
        print("USMKT rules: market=" + json.dumps({k: md.get(k) for k in ("title", "description", "outcome")},
                                                     default=str)[:1500]
              + " event=" + str(ev.get("description"))[:1200], flush=True)
    except Exception as e:  # noqa: BLE001
        print(f"USMKT rules: could not read ({describe_exc(e)[:200]})", flush=True)


def _jline(o: Any, n: int = 1800) -> str:
    return json.dumps(to_plain(o), default=str)[:n]


# ============================================================ FAVORITES ==
# A PAPER test, owner only, separate from everything else: before sports games start, leave a pretend buy order on
# the heavy favorite (80-95c) at the best bid on Polymarket US and count it only when a real seller comes down to it.
# Read-only: it lists markets, watches their books and reads their results. It never places, changes or cancels an order.
FAV_FILE = DATA_DIR / "favorites.json"
FAV_AHEAD_H = float(os.environ.get("FAV_AHEAD_HOURS", "36"))  # look at games starting within this many hours
FAV_SCAN_SEC = float(os.environ.get("FAV_SCAN_SEC", "180"))
FAV_VER = 3  # 2: one order per game. 3: orders cancelled as soon as their game is live (fills clustered right after
#              tip-off times on the first evening, so games could start before their listed time): fresh count once
FAV_WS_CHUNK = 40  # markets per stream subscription (the exchange allows about 10 subscriptions per connection)
FAV: Dict[str, Any] = {"eng": None, "enabled": True, "books": {}, "watch": set(), "scan_t": 0.0, "scan": {},
                       "listed": set(), "live": set(),
                       "settle_t": {}, "ws_alive": 0.0, "saved": 0.0, "ws_subs": set(), "ws_full": False}


def fav_load() -> None:
    eng = favs.Favs()
    try:
        d = json.loads(FAV_FILE.read_text())
        FAV["enabled"] = bool(d.get("enabled", True))
        if int(d.get("ver") or 1) >= FAV_VER:
            eng.load(d.get("engine") or {})
        else:
            FAV_FILE.with_name(f"favorites.v{int(d.get('ver') or 1)}.json").write_text(json.dumps(d))  # kept for reference
            eng.note("Updated: orders are cancelled as soon as their game goes live. Started a fresh count.")
    except FileNotFoundError:
        pass
    except Exception as e:  # noqa: BLE001
        print(f"FAV could not load ({e}); starting fresh", flush=True)
    FAV["eng"] = eng


def fav_save() -> None:
    eng = FAV["eng"]
    try:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        tmp = FAV_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps({"ver": FAV_VER, "enabled": FAV["enabled"], "engine": eng.dump()}, default=str))
        tmp.replace(FAV_FILE)
        eng.dirty, FAV["saved"] = False, time.time()
    except Exception as e:  # noqa: BLE001
        print(f"FAV could not save ({e})", flush=True)


def _quote(v: Any) -> Optional[float]:
    return _num(v.get("value") if isinstance(v, dict) else v)


def fav_market(ev: Dict[str, Any], m: Any) -> Optional[Dict[str, Any]]:
    """One game market from the exchange's listing, in the shape favs.Favs wants (None: not a pregame market)."""
    m = to_plain(m)
    if not isinstance(m, dict) or not m.get("slug") or m.get("closed") or m.get("active") is False:
        return None
    if "future" in f"{m.get('marketType', '')} {m.get('sportsMarketTypeV2', '')}".lower():
        return None
    if m.get("status") and "OPEN" not in str(m.get("status")).upper():
        return None
    if fav_live(ev, time.time()):
        return None
    starts = [t for t in (_ts(m.get("gameStartTime")), _ts(ev.get("startTime")), _ts(ev.get("liveStartTime"))) if t]
    start = min(starts) if starts else _ts(ev.get("startDate"))  # the earliest listed start, to be safe
    names: Dict[str, str] = {}
    for sd in m.get("marketSides") or []:
        if not isinstance(sd, dict):
            continue
        team = sd.get("team") if isinstance(sd.get("team"), dict) else {}
        nm = team.get("name") or sd.get("description") or ""
        names["long" if sd.get("long") else "short"] = str(nm)
    base = str(m.get("titleShort") or m.get("title") or "").strip()
    if not names.get("long") or not names.get("short") or names["long"] == names["short"]:
        who_ = names.get("long") or base or "Yes"
        names = {"long": f"{who_}: Yes", "short": f"{who_}: No"}
    kind = str(m.get("sportsMarketType") or m.get("marketType") or "")
    title = str(ev.get("title") or m.get("question") or m["slug"])
    if str(m.get("marketType") or "").lower() != "moneyline" and base and base not in title:
        title += f" ({base})"
    return {"slug": m["slug"], "event": ev.get("slug"), "title": title, "kind": kind, "start": start,
            "end": _ts(m.get("endDate")), "names": names, "fee_k": _num(m.get("feeCoefficient")),
            "league": str(ev.get("seriesSlug") or ""), "category": str(ev.get("category") or m.get("category") or ""),
            "bid": _quote(m.get("bestBidQuote")), "ask": _quote(m.get("bestAskQuote"))}


def fav_live(ev: Dict[str, Any], now: float) -> bool:
    """Has this game started, whatever its listed start time says?"""
    ls = _ts(ev.get("liveStartTime"))
    return ev.get("live") is True or str(ev.get("period") or "NS").upper() not in ("NS", "NONE", "") or \
        bool(ls and ls <= now)


def fav_scan(now: float) -> List[Dict[str, Any]]:
    """Every pregame market of every game starting in the next FAV_AHEAD_H hours, with its best bid / ask.
    Also notes every market listed (FAV["listed"]) and those whose game is already live (FAV["live"])."""
    c, out, seen, pages, first_ids = market_client(), [], set(), 0, set()
    listed, live = set(), set()
    off, info = 0, Counter()
    while pages < 25:
        r = to_plain(c.events.list({"startTimeMin": _iso(now), "startTimeMax": _iso(now + FAV_AHEAD_H * 3600),
                                    "limit": 100, "offset": off}))
        evs = _items(r, "events")
        pages += 1
        if not evs or (evs[0].get("id") if isinstance(evs[0], dict) else None) in first_ids:
            break  # empty, or the exchange ignored the offset and sent the first page again
        first_ids.add(evs[0].get("id") if isinstance(evs[0], dict) else None)
        for ev in evs:
            if not isinstance(ev, dict) or ev.get("id") in seen or "updown" in str(ev.get("slug", "")).replace("-", ""):
                continue
            seen.add(ev.get("id"))
            info["events"] += 1
            is_live = fav_live(ev, now)
            info["live"] += is_live
            for m in ev.get("markets") or []:
                sl = m.get("slug") if isinstance(m, dict) else None
                if sl:
                    listed.add(sl)
                    if is_live:
                        live.add(sl)
                x = fav_market(ev, m)
                if x:
                    out.append(x)
                    info["markets"] += 1
                    info["quoted"] += x["bid"] is not None and x["ask"] is not None
        if len(evs) < 100:
            break
        off += len(evs)
    FAV["scan"] = {"t": int(now), "pages": pages, **info}
    FAV["listed"], FAV["live"] = listed, live
    return out


def fav_on_md(d: Any) -> None:
    """One message from the favorites price stream: update the book and let waiting orders fill."""
    FAV["ws_alive"] = time.time()
    d = to_plain(d)
    md = d.get("marketData", d) if isinstance(d, dict) else {}
    slug = md.get("marketSlug") or md.get("slug")
    if not slug or slug not in FAV["watch"]:
        return
    bid, ask = _book_top(d)
    prev = FAV["books"].get(slug) or {}
    if md.get("bids") is None:
        bid = prev.get("bid")
    if md.get("offers", md.get("asks")) is None:
        ask = prev.get("ask")
    stats = md.get("stats") if isinstance(md.get("stats"), dict) else {}
    FAV["books"][slug] = {"bid": bid, "ask": ask, "ts": time.time()}
    for o in FAV["eng"].on_book(slug, bid, ask, time.time(), _quote(stats.get("lastTradePx")),
                                _num(stats.get("sharesTraded"))):
        print(f"FAV filled {o['name']} at {o['px']} ({o['title']}, {o.get('fill_how')}, "
              f"{(o['start'] - time.time()) / 60:.0f} min before the start)", flush=True)


async def fav_ws_task() -> None:
    """Its own Polymarket US market-data stream for the markets where a pretend order is waiting, so a seller who
    comes down to the order's price is seen the moment it happens. The exchange allows about 10 subscriptions per
    connection, so markets go in batches; markets that don't fit are checked from the 3-minute listing instead until
    the next reconnect. Read-only."""
    await asyncio.sleep(100)
    if not (POLY_SDK and os.environ.get("POLYMARKET_KEY_ID") and os.environ.get("POLYMARKET_SECRET_KEY")):
        return
    delay, n = 5, 0

    def on_err(e: Any) -> None:
        if "max subscriptions" in str(e).lower():
            FAV["ws_full"] = True
        else:
            print(f"FAVWS error: {str(e)[:200]}", flush=True)

    while True:
        mws, closed, t0, nsub, unwatched_since = None, asyncio.Event(), time.time(), 0, None
        FAV["ws_subs"], FAV["ws_full"] = set(), False
        try:
            mws = market_client().ws.markets()
            mws.on("market_data", fav_on_md)
            mws.on("heartbeat", lambda *a: FAV.__setitem__("ws_alive", time.time()))
            mws.on("error", on_err)
            mws.on("close", lambda *a: closed.set())
            await mws.connect()
            FAV["ws_alive"], delay = time.time(), 5
            print("FAVWS connected", flush=True)
            while not closed.is_set():
                eng = FAV["eng"]
                FAV["watch"] = {o["slug"] for o in eng.waiting()} if eng else set()
                new = sorted(FAV["watch"] - FAV["ws_subs"])
                batches: List[List[str]] = []
                if new and not FAV["ws_full"]:
                    if nsub == 0:  # at connect: everything in up to 8 batches, keeping 2 for orders placed later
                        size = max(FAV_WS_CHUNK, -(-len(new) // 8))
                        batches = [new[i:i + size] for i in range(0, len(new), size)][:8]
                    elif nsub < 10:
                        batches = [new[:FAV_WS_CHUNK]]
                for batch in batches:
                    n += 1
                    nsub += 1
                    try:
                        await mws.subscribe(f"fav-{n}", "SUBSCRIPTION_TYPE_MARKET_DATA", batch)
                        FAV["ws_subs"].update(batch)
                    except Exception as e:  # noqa: BLE001
                        print(f"FAVWS subscribe failed: {str(e)[:160]}", flush=True)
                        break
                    await asyncio.sleep(0.3)
                unwatched = FAV["watch"] - FAV["ws_subs"]
                unwatched_since = (unwatched_since or time.time()) if unwatched else None
                if unwatched_since and time.time() - unwatched_since > 1800:
                    print(f"FAVWS {len(unwatched)} markets not on the stream for 30 min: reconnecting to fit them",
                          flush=True)
                    break
                if time.time() - FAV["ws_alive"] > 120 and FAV["watch"]:
                    print("FAVWS quiet for 2 minutes, reconnecting", flush=True)
                    break
                if time.time() - t0 > 6 * 3600 and len(FAV["ws_subs"]) > 2 * len(FAV["watch"]) + 20:
                    break  # start clean now and then, dropping markets that no longer have an order
                await asyncio.sleep(2)
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            print(f"FAVWS failed: {describe_exc(e)[:300]}", flush=True)
            delay = min(300, delay * 2)
        finally:
            if mws is not None:
                try:
                    await mws.close()
                except Exception:  # noqa: BLE001
                    pass
        await asyncio.sleep(delay)


async def fav_task() -> None:
    """The favorites test's clock: list upcoming games every few minutes and place pretend orders on favorites,
    cancel unfilled ones just before the start, and read each game's result from the exchange afterwards."""
    await asyncio.sleep(75)
    if not (POLY_SDK and os.environ.get("POLYMARKET_KEY_ID") and os.environ.get("POLYMARKET_SECRET_KEY")):
        print("FAV off: no Polymarket US keys", flush=True)
        return
    while True:
        now = time.time()
        eng = FAV["eng"]
        try:
            if now - FAV["scan_t"] >= FAV_SCAN_SEC:
                FAV["scan_t"] = now
                mk = await asyncio.to_thread(fav_scan, time.time())
                mk.sort(key=lambda m: (str(m.get("event")), 0 if re.search(r"moneyline|winner", m["kind"], re.I) else 1))
                now = time.time()
                placed = 0
                for o in eng.waiting():  # orders only wait while their game is still listed as not started
                    if o["slug"] in FAV["live"]:
                        eng.cancel(o, "game went live before its listed start", now)
                        print(f"FAV cancelled {o['name']} ({o['title']}): live already", flush=True)
                    elif o["slug"] not in FAV["listed"]:
                        o["unseen"] = o.get("unseen", 0) + 1
                        if o["unseen"] >= 2:
                            eng.cancel(o, "left the list of games not started yet", now)
                            print(f"FAV cancelled {o['name']} ({o['title']}): not listed as upcoming", flush=True)
                    else:
                        o["unseen"] = 0
                for m in mk:
                    slug, b = m["slug"], FAV["books"].get(m["slug"])
                    if eng.has_order(slug):  # the stream is quiet for it: the listing's prices stand in
                        if not b or now - b["ts"] > 90:
                            for o in eng.on_book(slug, m["bid"], m["ask"], now):
                                print(f"FAV filled {o['name']} at {o['px']} ({o['title']}, from the listing, "
                                      f"{(o['start'] - now) / 60:.0f} min before the start)", flush=True)
                        continue
                    if FAV["enabled"] and eng.consider(m, m["bid"], m["ask"], now):
                        placed += 1
                v = eng.view(now)
                kinds = Counter(o.get("kind") or "?" for o in eng.waiting())
                live = sum(1 for x in FAV["books"].values() if now - x["ts"] < 600)
                print(f"FAVSCAN {json.dumps(FAV['scan'])} | placed {placed} | stream: {len(FAV['ws_subs'])} markets "
                      f"subscribed, {live} with a book in the last 10 min{' (connection full)' if FAV['ws_full'] else ''} "
                      f"| waiting by kind {json.dumps(dict(kinds.most_common(5)))} | waiting {v['maker']['waiting']}, "
                      f"filled {v['maker']['filled']}, settled {v['maker']['n']} ({v['maker']['pnl']:+.2f}) | "
                      f"skips {json.dumps(dict(list(v['skips'].items())[:6]))}", flush=True)
            for o in eng.tick(now):
                pass
            due = [s for s in eng.to_settle(now) if now - FAV["settle_t"].get(s, 0) >= 900][:15]
            for slug in due:
                FAV["settle_t"][slug] = now
                try:
                    raw = to_plain(await asyncio.to_thread(market_client().markets.retrieve_by_slug, slug))
                except Exception as e:  # noqa: BLE001
                    print(f"FAV result {slug}: {describe_exc(e)[:160]}", flush=True)
                    continue
                won = us_long_won(raw if isinstance(raw, dict) else {})
                if eng.settle(slug, won, time.time()) and won is not None:
                    print(f"FAV result {slug}: LONG {'won' if won else 'lost'}", flush=True)
                start = min((o["start"] for o in eng.orders if o["slug"] == slug), default=now)
                if won is None and now - start > 8 * 3600:  # no readable result long after the game: show why
                    m = (raw or {}).get("market") if isinstance(raw, dict) else None
                    m = m if isinstance(m, dict) else {}
                    print(f"FAV result {slug}: none yet {(now - start) / 3600:.0f}h after the start | status "
                          f"{m.get('status')} closed {m.get('closed')} sides "
                          f"{[(x.get('long'), x.get('price')) for x in (m.get('marketSides') or []) if isinstance(x, dict)]} "
                          f"outcomePrices {m.get('outcomePrices')}", flush=True)
            if eng.dirty and time.time() - FAV["saved"] > 15:
                fav_save()
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            print(f"FAV error: {describe_exc(e)[:300]}", flush=True)
        await asyncio.sleep(5)


def fav_view() -> Dict[str, Any]:
    eng = FAV["eng"]
    v = eng.view()
    v["enabled"] = FAV["enabled"]
    v["stream"] = "live" if time.time() - FAV["ws_alive"] < 60 else "down"
    v["scan"] = FAV["scan"]
    return v


def us_audit() -> List[str]:
    """READ-ONLY look at the owner's Polymarket US account and the SDK itself: which order intents / time-in-force
    values exist and how they're documented, plus recent orders, fills, activities and positions. Written to the
    server log as USAUDIT lines so order handling can be checked against what the exchange really did.
    Never places, changes or cancels anything."""
    import inspect
    out: List[str] = []
    try:
        import polymarket_us as pm  # type: ignore
    except Exception as e:  # noqa: BLE001
        return [f"sdk not importable: {e}"]
    out.append(f"sdk version {getattr(pm, '__version__', '?')} file {getattr(pm, '__file__', '?')}")
    # enums / constants that say what an intent or a time-in-force means
    seen = set()
    for modname in [m for m in sys.modules if m == "polymarket_us" or m.startswith("polymarket_us.")]:
        mod = sys.modules.get(modname)
        for name in dir(mod):
            if not re.search(r"intent|timeinforce|tif|ordertype|side|outcome", name, re.I) or name in seen:
                continue
            seen.add(name)
            obj = getattr(mod, name, None)
            members = getattr(obj, "__members__", None)
            if members:
                out.append(f"enum {modname}.{name}: {list(members)[:20]}")
            elif isinstance(obj, (str, int)):
                out.append(f"const {modname}.{name} = {obj!r}")
            elif getattr(obj, "__doc__", None) and inspect.isclass(obj):
                out.append(f"class {modname}.{name}: {str(obj.__doc__)[:400]!r}")
    client = get_client()
    for ns in [n for n in dir(client) if not n.startswith("_")]:
        obj = getattr(client, ns, None)
        meths = [m for m in dir(obj) if not m.startswith("_") and callable(getattr(obj, m, None))]
        if meths and not callable(obj):
            out.append(f"client.{ns}: {meths[:30]}")
    for tname in ("CreateOrderParams", "ClosePositionParams", "PreviewOrderParams", "GetUserPositionsParams"):
        for modname in ("polymarket_us.types.orders", "polymarket_us.types.portfolio"):
            t = getattr(sys.modules.get(modname), tname, None)
            if t is not None:
                out.append(f"type {tname}: {getattr(t, '__annotations__', {})}")
    for path in ("orders.create", "orders.close_position", "orders.list", "portfolio.positions",
                 "portfolio.activities", "orders.preview", "ws.markets", "ws.private", "markets.book", "markets.bbo"):
        obj = client
        try:
            for part in path.split("."):
                obj = getattr(obj, part)
        except AttributeError:
            continue
        try:
            sig = str(inspect.signature(obj))
        except (TypeError, ValueError):
            sig = "?"
        out.append(f"doc {path}{sig}: {str(inspect.getdoc(obj) or '')[:1500]!r}")
    # the market-data websocket: what object it returns and how to subscribe (no connection is opened here)
    try:
        wsobj = client.ws.markets
        out.append(f"ws.markets type {type(wsobj).__name__}")
        import inspect as _i
        mod = _i.getmodule(wsobj)
        out.append(f"ws.markets module {getattr(mod, '__name__', '?')}")
        for modname in [m for m in sys.modules if m.startswith("polymarket_us") and "ws" in m.lower()]:
            mm = sys.modules[modname]
            for name in dir(mm):
                obj = getattr(mm, name, None)
                if _i.isclass(obj) and getattr(obj, "__module__", "") == modname:
                    meths = {m: str(_i.signature(getattr(obj, m)))[:120] for m in dir(obj)
                             if not m.startswith("_") and callable(getattr(obj, m, None))}
                    out.append(f"ws class {modname}.{name}: doc={str(_i.getdoc(obj) or '')[:300]!r} methods={meths}")
    except Exception as e:  # noqa: BLE001
        out.append(f"ws inspect failed: {e}")
    # read-only account history
    for path, args in (("portfolio.positions", ()), ("portfolio.activities", ()), ("orders.list", ()),
                       ("orders.open", ()), ("orders.history", ()), ("portfolio.fills", ()), ("account.activities", ())):
        obj = client
        try:
            for part in path.split("."):
                obj = getattr(obj, part)
        except AttributeError:
            continue
        try:
            res = to_plain(obj(*args))
            if path == "portfolio.activities" and isinstance(res, dict):
                for a in (res.get("activities") or [])[:25]:
                    out.append("activity " + _activity_line(a))
            else:
                out.append(f"{path}: {_jline(res, 3500)}")
        except Exception as e:  # noqa: BLE001
            out.append(f"{path}: error {describe_exc(e)[:300]}")
    return out


def _activity_line(a: Dict[str, Any]) -> str:
    """One account activity in one short line: for a trade, OUR side of it (intent, prices, fill, fee)."""
    def od(o: Dict[str, Any]) -> str:
        g = lambda k: (o.get(k) or {}).get("value") if isinstance(o.get(k), dict) else o.get(k)  # noqa: E731
        md = o.get("marketMetadata") or {}
        return (f"order {o.get('id')} {o.get('createTime', '')[11:19]} {md.get('slug', o.get('marketSlug'))} "
                f"intent={o.get('intent')} action={o.get('action')} outcomeSide={o.get('outcomeSide')} "
                f"mdOutcome={md.get('outcome')} limit={g('price')} qty={o.get('quantity')} filled={o.get('cumQuantity')} "
                f"avgPx={g('avgPx')} tif={o.get('tif')} state={o.get('state')} fee={g('commissionNotionalTotalCollected')} "
                f"manual={o.get('manualOrderIndicator')}")
    t = a.get("trade")
    if isinstance(t, dict):
        mine = []
        for k in ("aggressorExecution", "passiveExecution"):
            ex = t.get(k) or {}
            o = ex.get("order") or {}
            if o.get("manualOrderIndicator") not in (None, "MANUAL_ORDER_INDICATOR_UNDEFINED") or \
                    o.get("intent") not in (None, "ORDER_INTENT_UNDEFINED"):
                lp = ex.get("lastPx") or {}
                mine.append(f"{k[:-9]}: {od(o)} lastShares={ex.get('lastShares')} lastPx={lp.get('value') if isinstance(lp, dict) else lp}")
        return f"{a.get('type')} trade {t.get('id')} | " + (" || ".join(mine) or _jline(t, 600))
    return f"{a.get('type')} " + _jline({k: v for k, v in a.items() if k != "type"}, 700)


def _us_feed_delay(md: Dict[str, Any]) -> None:
    """How old a Polymarket US update already is when it gets here, if the exchange stamps it."""
    t = next((md[k] for k in ("transactTime", "timestamp", "ts", "updateTime", "eventTime") if md.get(k)), None)
    x = speed.stamp_ms(t) if t is not None else None
    if x:
        SPEED["lag"].add("US feed delay ms", speed.now_ms() - x)
    elif not SPEED["shown"]:
        SPEED["shown"] = True
        print("SPEED US update has no known time field, keys: " + ", ".join(sorted(md)), flush=True)


async def us_ws_task() -> None:
    """Polymarket US's market-data WebSocket: subscribe to this round's and the next round's order book, so US prices
    arrive the moment they change, from the first second of a round (REST lookups only work ~1 minute in).
    Read-only. Falls back silently to REST lookups whenever the stream is down."""
    await asyncio.sleep(15)
    if not (POLY_SDK and os.environ.get("POLYMARKET_KEY_ID") and os.environ.get("POLYMARKET_SECRET_KEY")):
        return
    delay = 5
    while True:
        mws, closed, tries, shown, md_ws = None, asyncio.Event(), {}, set(), {}

        def touch(*_a: Any) -> None:
            st["us_ws_alive"] = time.time()

        def on_md(d: Any) -> None:
            touch()
            try:
                d = to_plain(d)
                md = d.get("marketData", d) if isinstance(d, dict) else {}
                slug = md.get("marketSlug") or md.get("slug")
                if not slug:
                    return
                bid, ask = _book_top(d)
                # an update that leaves out one side of the book keeps that side as it was (an empty list still
                # means that side is empty); counted per round so USREC shows what the stream really sends
                has_b, has_a = md.get("bids") is not None, (md.get("offers", md.get("asks")) is not None)
                prev = st["us_book"].get(slug) or {}
                if not has_b:
                    bid = prev.get("bid")
                if not has_a:
                    ask = prev.get("ask")
                c = st.setdefault("us_ws_stats", {}).setdefault(slug, Counter())
                c["msgs"] += 1
                c["no_bids"] += not has_b
                c["no_asks"] += not has_a
                c["empty_bids"] += has_b and bid is None
                c["empty_asks"] += has_a and ask is None
                nb, na = len(md.get("bids") or []), len(md.get("offers", md.get("asks")) or [])
                c["levels"] += nb + na
                c["small_msgs"] += (nb + na) <= 3  # a full book has many levels; 1-3 suggests a partial update
                st.setdefault("us_ws_last", {})[slug] = (nb, na)
                st["us_book"][slug] = {
                    "bid": bid, "ask": ask, "ts": time.time(),
                    "bids": _book_levels(md.get("bids"), True) if has_b else prev.get("bids", []),
                    "asks": _book_levels(md.get("offers", md.get("asks")), False) if has_a else prev.get("asks", [])}
                _us_feed_delay(md)
                if slug == "cpc-" + us_event_slug(int(time.time() // 300 * 300)):
                    x = speed.stamp_ms(md.get("transactTime"))
                    if x:
                        SPEED["us_ms"] = x
                        speed.TAPE["us"].append((x, bid, ask))
                SPEED["evt"].set()
                if slug not in shown:
                    shown.add(slug)
                    m = re.search(r"(\d{4})-(\d{2})-(\d{2})-(\d{2})(\d{2})z$", slug)
                    into = ""
                    if m:
                        start = datetime(*map(int, m.groups()), tzinfo=timezone.utc).timestamp()
                        into = f" ({time.time() - start:+.0f}s from the round's start)"
                    print(f"USWS first book for {slug}{into}: bid {bid} ask {ask} | "
                          + json.dumps(d, default=str)[:400], flush=True)
            except Exception as e:  # noqa: BLE001
                print(f"USWS bad message: {e}", flush=True)

        try:
            mws = market_client().ws.markets()
            mws.on("market_data", on_md)
            mws.on("heartbeat", touch)
            mws.on("error", lambda e: print(f"USWS error: {str(e)[:240]}", flush=True))
            mws.on("close", lambda *a: closed.set())
            await mws.connect()
            touch()
            print("USWS connected", flush=True)
            delay = 5
            while not closed.is_set():
                now = time.time()
                ws = window_of(now)
                for w in (ws, ws + WINDOW):
                    slug = "cpc-" + us_event_slug(w)
                    n, last = tries.get(slug, (0, 0.0))
                    # subscribe ahead of the round; only if no book has arrived, again just after it starts and
                    # once more a little later (the exchange answers "already subscribed" otherwise)
                    due = n == 0 or (slug not in st["us_book"] and ((n == 1 and now >= w + 1) or (n == 2 and now >= w + 8)))
                    if due and n < 3 and now - last >= 1:
                        try:
                            await mws.subscribe(f"md-{w}-{n}", "SUBSCRIPTION_TYPE_MARKET_DATA", [slug])
                        except Exception as e:  # noqa: BLE001
                            print(f"USWS subscribe {slug} failed: {str(e)[:160]}", flush=True)
                        tries[slug] = (n + 1, now)
                        md_ws[slug] = w
                keep = {"cpc-" + us_event_slug(w) for w in (ws - WINDOW, ws, ws + WINDOW)}
                for k in [k for k in st["us_book"] if k not in keep]:
                    st["us_book"].pop(k, None)
                for k in [k for k in tries if k not in keep]:
                    n, _ = tries.pop(k)
                    w0 = md_ws.pop(k, None)
                    for i in range(n if w0 else 0):  # finished rounds count against the connection's limit
                        try:
                            await mws.unsubscribe(f"md-{w0}-{i}")
                        except Exception as e:  # noqa: BLE001
                            print(f"USWS unsubscribe {k} failed: {str(e)[:160]}", flush=True)
                if now - st["us_ws_alive"] > 60:
                    print("USWS quiet for 60s, reconnecting", flush=True)
                    break
                await asyncio.sleep(0.5)
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            print(f"USWS failed: {describe_exc(e)[:300]}", flush=True)
            delay = min(120, delay * 2)
        finally:
            if mws is not None:
                try:
                    await mws.close()
                except Exception:  # noqa: BLE001
                    pass
        await asyncio.sleep(delay)


async def poll_us_now() -> None:
    """Shadow mode: this round's Polymarket US price (Up bid/ask), about once a second, for the recording and for
    pricing every paper trade on the US exchange too. Read-only."""
    ws = window_of(time.time())
    slug0 = "cpc-" + us_event_slug(ws)
    top = us_ws_top(slug0)
    if top is not None and top[0] is not None and top[1] is not None and st["us_long_is"] == "UP":
        # the stream has this round from its first second (LONG = Up on this exchange, learned and remembered)
        st["us_now"] = {"ws": ws, "slug": slug0, "ub": top[0], "ua": top[1], "ts": time.time(), "via": "stream"}
        return
    if time.time() - ws < 2:
        return
    route = st["us_routes"].get(ws)
    if not (route and route.get("ok")):
        if time.time() - st.get("us_route_try", 0.0) < 5:
            return
        st["us_route_try"] = time.time()
        try:
            route = await asyncio.to_thread(us_find_route, ws)
        except Exception:  # noqa: BLE001
            return
    slug, inst = route["UP"]
    try:
        bid, ask = await asyncio.to_thread(us_bbo, slug)
    except Exception:  # noqa: BLE001
        return
    if bid is None or ask is None:
        return
    ub, ua = (bid, ask) if inst == "LONG" else (round(1 - ask, 4), round(1 - bid, 4))
    st["us_now"] = {"ws": ws, "slug": slug, "ub": ub, "ua": ua, "ts": time.time()}


async def us_live_task() -> None:
    """Shadow mode: this round's Polymarket US price about once a second. While a live trade is open: its market
    about twice a second (its exits use those prices), and every 20 s a check that the exchange still shows exactly
    that position."""
    last_rec = last_us = 0.0
    keys = bool(POLY_SDK and os.environ.get("POLYMARKET_KEY_ID") and os.environ.get("POLYMARKET_SECRET_KEY"))
    while True:
        await asyncio.sleep(0.5)
        now = time.time()
        if keys and now - last_us >= 1.0:
            last_us = now
            try:
                await poll_us_now()
            except Exception:  # noqa: BLE001
                pass
        for slug, exp in list(st["us_watch"].items()):
            if now > exp:
                st["us_watch"].pop(slug, None)
                st["usq"].pop(slug, None)
                continue
            try:
                bid, ask = await asyncio.to_thread(us_bbo, slug)
                st["usq"][slug] = {"ts": time.time(), "bid": bid, "ask": ask}
            except Exception:  # noqa: BLE001
                pass
        if now - last_rec < 20:
            continue
        last_rec = now
        async with as_user(OWNER):
            pos = dict(st["position"]) if st["position"] else None
            client = st["client"] if pos and pos.get("mode") == "live" else None
        if not client or not pos or now - pos["opened_at"] < 10:
            continue
        try:
            net = await asyncio.to_thread(us_position, pos["slug"], client)
        except Exception:  # noqa: BLE001
            continue
        sign = 1 if pos.get("inst", "LONG") == "LONG" else -1
        if net is not None and abs(net - sign * pos["shares"]) > 1e-6:
            async with as_user(OWNER):
                if st["position"] and st["position"].get("id") == pos["id"]:
                    live_halt(f"the exchange shows a position of {net:+g} (+ Up / - Down) but Winston's open trade is "
                              f"{pos['shares']:g} {pos['side']}. Check the Polymarket app.")


async def us_check_task() -> None:
    """Every 30 s: the stream's best bid/ask for this round next to a fresh full order book from the REST API (USCHK
    lines), to catch a stream that is being read wrong. The US paper account trades on the stream's prices."""
    await asyncio.sleep(90)
    while True:
        await asyncio.sleep(30)
        ws = st["window_start"]
        if not (POLY_SDK and os.environ.get("POLYMARKET_KEY_ID")) or not ws:
            continue
        slug = "cpc-" + us_event_slug(ws)
        before = dict(st["us_book"].get(slug) or {})
        try:
            t_ask = time.time()
            rest = await asyncio.to_thread(lambda: _book_top(to_plain(market_client().markets.book(slug))))
            trip = (time.time() - t_ask) * 1000
        except Exception as e:  # noqa: BLE001
            print(f"USCHK {slug}: REST book failed: {describe_exc(e)[:160]}", flush=True)
            continue
        after = st["us_book"].get(slug) or {}
        age = round(time.time() - before["ts"], 1) if before.get("ts") else None
        print(f"USCHK +{int(time.time() - ws)}s: stream bid {before.get('bid')} ask {before.get('ask')} ({age}s old; "
              f"last update had {(st.get('us_ws_last') or {}).get(slug)} bid/ask levels) -> after the fetch "
              f"{after.get('bid')}/{after.get('ask')} | REST full book bid {rest[0]} ask {rest[1]} in {trip:.0f} ms", flush=True)


US_RES_FILE = DATA_DIR / "us_results.jsonl"  # one line per round: the exchange's own result, for the US lab


def _res_walk(o: Any, out: List[Tuple[str, Any]], path: str = "") -> None:
    if isinstance(o, dict):
        for k, v in o.items():
            _res_walk(v, out, f"{path}.{k}" if path else str(k))
    elif isinstance(o, list):
        for i, v in enumerate(o[:20]):
            _res_walk(v, out, f"{path}[{i}]")
    else:
        out.append((path.lower(), o))


def us_long_won(raw: Dict[str, Any]) -> Optional[bool]:
    """Did LONG win? From the market record once it is resolved (seen Dec 2: status MARKET_STATUS_RESOLVED, and
    marketSides lists the long side and the other with price "1" for the winner and "0" for the loser; outcomePrices
    says the same as a JSON string). Only exactly 1 / 0 on a resolved market counts."""
    m = raw.get("market") if isinstance(raw.get("market"), dict) else {}
    if m:
        if "RESOLVED" not in str(m.get("status", "")).upper():
            return None
        for sd in m.get("marketSides") or []:
            if isinstance(sd, dict) and sd.get("long") is True:
                try:
                    px = float(sd.get("price"))
                except (TypeError, ValueError):
                    break
                if px >= 0.999:
                    return True
                if px <= 0.001:
                    return False
                return None
        try:  # outcomePrices: '["1","0"]' in the order of outcomes '["Yes","No"]' (Yes = the long side)
            outs, prices = json.loads(m.get("outcomes") or "[]"), json.loads(m.get("outcomePrices") or "[]")
            yes = [float(p) for o, p in zip(outs, prices) if str(o).lower() == "yes"]
            if yes and yes[0] >= 0.999:
                return True
            if yes and yes[0] <= 0.001:
                return False
        except (TypeError, ValueError):
            pass
        return None
    leaves: List[Tuple[str, Any]] = []
    _res_walk(raw, leaves)
    for k, v in leaves:  # still open or trading: no result yet, whatever else it says
        if ("state" in k or "status" in k) and any(w in str(v).lower() for w in ("open", "active", "trading")):
            return None
    # a list of outcome labels ("outcomes": ["Yes", "No"]) or a position's metadata label is not a result
    leaves = [(k, v) for k, v in leaves if "[" not in k and "metadata" not in k]
    for k, v in leaves:
        if not any(w in k for w in ("outcome", "result", "winner", "winning", "resolution", "resolved")):
            continue
        t = str(v).strip().lower()
        if t in ("yes", "up", "long", "outcome_side_yes", "true"):
            return True
        if t in ("no", "down", "short", "outcome_side_no", "false"):
            return False
    for k, v in leaves:
        if "settle" in k and ("price" in k or k.endswith(".value")):
            try:
                x = float(v)
            except (TypeError, ValueError):
                continue
            if x >= 0.99:
                return True
            if x <= 0.01:
                return False
    return None


def us_round_result(ws: int) -> Tuple[Optional[bool], Dict[str, Any]]:
    """The exchange's own result for a finished round: (Up won?, what it returned)."""
    slug, raw = "cpc-" + us_event_slug(ws), {}
    try:
        raw["settlement"] = to_plain(market_client().markets.settlement(slug))
    except Exception as e:  # noqa: BLE001
        raw["settlement_error"] = describe_exc(e)[:200]
    try:
        md = to_plain(market_client().markets.retrieve_by_slug(slug))
        raw["market"] = md.get("market", md) if isinstance(md, dict) else md
        if isinstance(raw["market"], dict):  # keep it small: the long rules text isn't needed
            raw["market"].pop("description", None)
    except Exception as e:  # noqa: BLE001
        raw["market_error"] = describe_exc(e)[:200]
    lw = us_long_won(raw)
    if lw is None or st["us_long_is"] not in ("UP", "DOWN"):
        return None, raw
    return (lw if st["us_long_is"] == "UP" else not lw), raw


async def us_result_task() -> None:
    """Every 30 s: the official result of each recent round on Polymarket US (USRES lines, saved to us_results.jsonl),
    so the US lab can score hold-to-the-end trades on the exchange's own outcome instead of a Coinbase estimate."""
    done: Dict[int, bool] = {}
    try:
        for line in US_RES_FILE.read_text().splitlines()[-500:]:
            r = json.loads(line)
            if r.get("v") == 2:  # earlier lines came from a looser reader (Dec 2, 2 rounds): not trusted
                done[int(r["ws"])] = bool(r["up_won"])
    except Exception:  # noqa: BLE001
        pass
    shown_raw, agree = False, Counter()
    await asyncio.sleep(120)
    while True:
        await asyncio.sleep(30)
        if not (POLY_SDK and os.environ.get("POLYMARKET_KEY_ID")):
            continue
        now = time.time()
        for ws in sorted(st["us_T"]):
            if ws in done or not (ws + WINDOW + 30 <= now <= ws + WINDOW + 1800):
                continue
            try:
                up, raw = await asyncio.to_thread(us_round_result, ws)
            except Exception as e:  # noqa: BLE001
                print(f"USRES round {ws}: lookup failed ({describe_exc(e)[:160]})", flush=True)
                continue
            if not shown_raw:  # the response format, once per run
                shown_raw = True
                print("USRES raw " + json.dumps(raw, default=str)[:1500], flush=True)
            if up is None:
                continue  # not settled yet (or a format this doesn't read yet): try again in 30 s
            done[ws] = up
            est = usp_outcome(ws)
            if est is not None:
                agree["same" if est == up else "different"] += 1
            try:
                with US_RES_FILE.open("a") as f:
                    f.write(json.dumps({"ws": ws, "up_won": up, "est": est, "v": 2}) + "\n")
            except Exception:  # noqa: BLE001
                pass
            print(f"USRES round {ws}: {'Up' if up else 'Down'} won on Polymarket US"
                  + (f" | Winston's estimate said {'Up' if est else 'Down'}" if est is not None else "")
                  + f" | estimate right {agree['same']} of {agree['same'] + agree['different']} so far", flush=True)
        for k in [k for k in done if k < now - 86400 * 3]:
            done.pop(k, None)


# ================================================================ EDGES ==
# Forward paper test of the Dec 29 research (edges.py): PAPER ONLY, its own ledger, no link to any account's trades.
EDGES: Dict[str, Any] = {"led": None, "err": ""}
EDGE_BOARD = [
    ("ksnap_wkend", "Weekend snap-back, 5 coins", "Kalshi 15-minute rounds on BTC, ETH, SOL, XRP and DOGE. After a breakout or 5 candles the same way, bets on a reversal one minute in, at 57c or less."),
    ("ksnap_wkday", "Weekday snap-back, 5 coins", "The same on weekdays, for comparison. It should come out around zero or lose."),
    ("brain", "Winston's brain", "Weighs both sites' prices, buys when it sees a 7+ point edge after fees, gets out early when overpaid."),
    ("brainfast", "Brain, faster orders", "The same, if orders landed in 0.3 seconds instead of 1."),
    ("gap6", "Big gap, 5 minutes", "Main Polymarket is 6+ points ahead of Polymarket US for 3 seconds."),
    ("gap3", "Gap, 5 minutes", "The same with a gap of 3+ points."),
    ("gap6x", "Big gap + smart exit", "The same buys as the big gap, but sells early when Polymarket US pays more than the bet is worth."),
    ("gap3x", "Gap + smart exit", "The same buys as the 3+ point gap, with that early exit."),
    ("us15", "Gap, 15 minutes", "3+ point gap on Polymarket US's 15-minute rounds."),
    ("us1h", "Gap, 1 hour", "3+ point gap on Polymarket US's 1-hour rounds."),
    ("kal5", "Kalshi gap, 5 minutes", "Main Polymarket is 3+ points ahead of Kalshi."),
    ("kal15", "Kalshi gap, 15 minutes", "The same on Kalshi's 15-minute rounds."),
    ("snap_wkend", "Weekend snap-back", "After a breakout or 5 candles the same way, bets on a reversal. 15 minutes, weekends."),
    ("snap_wkday", "Weekday snap-back", "The same on weekdays, for comparison."),
]


def _edge_quotes(ws: int) -> Tuple[Any, Any, Any, Any]:
    """Live Up bid/ask on Polymarket US and on the main site, or Nones when either stream isn't fresh."""
    b, q, now = st["us_book"].get("cpc-" + us_event_slug(ws)) or {}, st["last_quote"] or {}, time.time()
    if now - st["us_ws_alive"] > 3 or now - st["pm_last_msg"] > 3 or st["us_long_is"] != "UP" \
            or not str(q.get("source", "")).startswith("polymarket-ws"):
        return None, None, None, None
    return b.get("bid"), b.get("ask"), q.get("up_bid"), q.get("up_ask")


async def edges_gap_task() -> None:
    await asyncio.sleep(60)
    EDGES["led"] = EDGES["led"] or edges.Ledger(DATA_DIR / "edges.json")
    led, rules = EDGES["led"], {k: edges.GapRule(v) for k, v in edges.GAPS.items()}
    rules.update({k: edges.BrainRule(v) for k, v in edges.BRAINS.items()})
    first_ws = st["window_start"]  # joined late: start with the next round
    twin: Dict[str, Dict[str, Any]] = {}
    while True:
        await asyncio.sleep(0.25)
        try:
            ws, now = st["window_start"], time.time()
            if not ws or ws == first_ws or not 0 <= now - ws < WINDOW:
                continue
            quotes, slug = _edge_quotes(ws), "cpc-" + us_event_slug(ws)
            for name, w in list(twin.items()):  # the twins sell when US overpays; the order lands a second later
                row, side = w["row"], w["row"]["side"]
                if w["ws"] != ws or "won" in row:
                    twin.pop(name)
                    continue
                if w["due"]:
                    if now >= w["due"]:
                        got = us_depth_px(side, "sell", edges.STAKE / row["px"], ws)
                        w["due"] = None
                        if got and quotes[0] is not None and now - ws < WINDOW - 2:
                            led.sell(row, got[0])
                            print(f"EDGES {name}: sold {side} at {got[0]:.3f}, bought {row['px']:.3f}, "
                                  f"${row['pnl']:+.2f} {slug}", flush=True)
                    continue
                bid = quotes[0] if side == "UP" else (1 - quotes[1] if quotes[1] is not None else None)
                if now - ws < WINDOW - 4 and edges.overpays(bid, quotes[2], quotes[3], side, w["need"]):
                    w["due"] = now + w["wait"]
            for name, rule in rules.items():
                d = rule.step(ws, now, *quotes)
                if not d or led.has(name, slug):
                    continue
                r = us_depth_px(d["side"], "buy", edges.STAKE / max(0.05, d["seen"]), ws)
                if r is None or not edges.PX_LO <= r[0] <= edges.PX_HI or r[0] > d["limit"]:
                    print(f"EDGES {name}: missed {d['side']} on {slug}: wanted {d['seen']:.2f}, book {r}", flush=True)
                    continue
                row = led.add(name, slug, ws + WINDOW, d["side"], r[0], gap=d["gap"], t=int(now - ws))
                if name in edges.BRAINS:  # the brain's own trades use the early exit
                    twin[name] = {"row": row, "ws": ws, "due": None, "need": edges.BRAIN_OUT, "wait": edges.BRAINS[name]}
                else:
                    twin[edges.TWINS[name]] = {"row": led.add(edges.TWINS[name], slug, ws + WINDOW, d["side"], r[0],
                                                              gap=d["gap"], t=int(now - ws)),
                                               "ws": ws, "due": None, "need": edges.OVERPAY, "wait": 1.0}
                print(f"EDGES {name}: paper buy {d['side']} at {r[0]:.3f} (gap {d['gap'] * 100:.1f} pts) {slug}", flush=True)
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            EDGES["err"] = describe_exc(e)[:200]
            await asyncio.sleep(5)


def _edge_candles(before: int) -> List[Tuple[float, float, float, float]]:
    """The 21+ finished 15-minute Coinbase candles before this moment, oldest first."""
    r = requests.get("https://api.exchange.coinbase.com/products/BTC-USD/candles", params={"granularity": 900},
                     headers={"User-Agent": "winston"}, timeout=6)
    r.raise_for_status()
    rows = sorted((x for x in r.json() if x[0] < before), key=lambda x: x[0])[-30:]
    if len(rows) < 21 or rows[-1][0] != before - 900 or any(b[0] - a[0] != 900 for a, b in zip(rows, rows[1:])):
        return []
    return [(x[3], x[2], x[1], x[4]) for x in rows]


async def _edge_book(slug: str, wait: float = 20.0) -> Dict[str, Any]:
    """A round's full book from the live stream, on its own short connection. The REST lookup answers "not found" for
    the first minute or two of a round (seen Dec 30), the stream has it from the first second."""
    got: "asyncio.Future[Dict[str, Any]]" = asyncio.get_running_loop().create_future()

    def on_md(d: Any) -> None:
        d = to_plain(d)
        md = d.get("marketData") if isinstance(d, dict) else None
        if md and md.get("marketSlug") == slug and md.get("bids") and md.get("offers") and not got.done():
            got.set_result(d)

    mws = market_client().ws.markets()
    mws.on("market_data", on_md)
    mws.on("error", lambda e: None)  # "already subscribed" on a retry is expected
    await mws.connect()
    try:
        for i in range(max(1, int(wait / 4))):
            await mws.subscribe(f"edge-{i}", "SUBSCRIPTION_TYPE_MARKET_DATA", [slug])
            try:
                return await asyncio.wait_for(asyncio.shield(got), 4)
            except asyncio.TimeoutError:
                continue
        raise RuntimeError(f"no stream book for {slug} in {wait:.0f}s")
    finally:
        await mws.close()


async def edges_snap_task() -> None:
    await asyncio.sleep(70)
    EDGES["led"] = EDGES["led"] or edges.Ledger(DATA_DIR / "edges.json")
    led, said, probed = EDGES["led"], 0.0, False
    while True:
        try:
            now = time.time()
            ws = int(now // 900 * 900) + 900
            for slug in led.due(now):  # official results while waiting for the next round
                lw = us_long_won({"market": (lambda m: m.get("market", m))(
                    to_plain(await asyncio.to_thread(market_client().markets.retrieve_by_slug, slug)))})
                if lw is not None:
                    for r in led.settle(slug, lw):
                        print(f"EDGES {r['rule']}: {r['side']} {'WON' if r['won'] else 'lost'} ${r['pnl']:+.2f} {slug}", flush=True)
            if now - said > 3600:
                said = now
                print("EDGES report " + json.dumps(edges.report(led.rows)), flush=True)
            wait = ws + 4 - time.time()
            if wait > 35:
                await asyncio.sleep(30)
                continue
            await asyncio.sleep(max(0.0, wait))
            c: List[Any] = []
            for _ in range(4):  # the candle that just finished can take a few seconds to show up
                c = await asyncio.to_thread(_edge_candles, ws)
                if c:
                    break
                await asyncio.sleep(3)
            side, why = edges.snap_signal(c)
            if not side:
                if not c:
                    print("EDGES snap: no finished candle in time, round skipped", flush=True)
                if not probed:  # once per start: prove the stream lookup works without waiting for a signal
                    probed = True
                    b = await _edge_book(("cpc-" + us_event_slug(ws)).replace("-5m-", "-15m-"))
                    print(f"EDGES check: 15-minute book read {time.time() - ws:.0f}s into the round, Up costs "
                          f"{edges.side_levels(b, 'UP')[0][0]:.2f}, Down costs {edges.side_levels(b, 'DOWN')[0][0]:.2f}", flush=True)
                continue
            d0 = datetime.fromtimestamp(ws, timezone.utc)
            rule = "snap_wkend" if d0.weekday() >= 5 else "snap_wkday"
            slug = "cpc-btc-updown-15m-" + d0.strftime("%Y-%m-%d-%H%M") + "z"
            book = await _edge_book(slug)
            lv = edges.side_levels(book, side)
            px = edges.walk(lv, edges.STAKE / lv[0][0]) if lv else None
            late = time.time() - ws
            if px is None or px > edges.SNAP_MAX_ASK or px < 0.2 or late > 40:
                print(f"EDGES {rule}: {side} signal ({why}) not bought: price {px}, {late:.0f}s in, {slug}", flush=True)
                continue
            if not led.has(rule, slug):
                led.add(rule, slug, ws + 900, side, px, why=why, t=int(late))
                print(f"EDGES {rule}: paper buy {side} at {px:.3f} ({why}), {late:.0f}s in, {slug}", flush=True)
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            EDGES["err"] = describe_exc(e)[:200]
            print("EDGES error: " + EDGES["err"], flush=True)
            await asyncio.sleep(15)



# ================================================================== WEB ==
# The gap idea on more rounds and venues (web.py): PAPER ONLY, its own ledger. Reads Polymarket US and main Polymarket
# by stream and Kalshi's public order book once a second (their /markets prices are cached for seconds: never use them).
WEB: Dict[str, Any] = {"led": None, "us": {}, "main": {}, "kal": {}, "tok": {}, "us_alive": 0.0, "main_alive": 0.0,
                       "low": {}, "err": ""}
KAL_API = "https://api.elections.kalshi.com/trade-api/v2/markets/"


def _web_slug(frame: str, ws: int) -> str:
    return ("cpc-" + us_event_slug(ws)).replace("-5m-", f"-{frame}-")


def _web_rounds() -> Dict[str, Tuple[str, int]]:
    """This and the next 15-minute and 1-hour rounds on Polymarket US: slug -> (frame, start)."""
    now = int(time.time())
    return {_web_slug(f, w): (f, w) for f in ("15m", "1h") for w in
            (now // web.FRAMES[f] * web.FRAMES[f], now // web.FRAMES[f] * web.FRAMES[f] + web.FRAMES[f])}


async def web_us_task() -> None:
    await asyncio.sleep(40)
    while POLY_SDK and os.environ.get("POLYMARKET_KEY_ID"):
        mws, closed, subs = None, asyncio.Event(), {}

        def on_md(d: Any) -> None:
            WEB["us_alive"] = time.time()
            d = to_plain(d)
            md = d.get("marketData") if isinstance(d, dict) else None
            if md and md.get("marketSlug"):
                p = WEB["us"].get(md["marketSlug"]) or {"bids": [], "asks": []}
                bids = _book_levels(md["bids"], True) if md.get("bids") is not None else p["bids"]
                asks = _book_levels(md["offers"], False) if md.get("offers") is not None else p["asks"]
                WEB["us"][md["marketSlug"]] = {
                    "bids": bids, "asks": asks, "ts": time.time(), "bid": bids[0][0] if bids else None,
                    "ask": asks[0][0] if asks else None, "UP": asks, "DOWN": [(round(1 - p_, 4), q) for p_, q in bids]}
                SPEED["evt"].set()

        def alive(*_a: Any) -> None:
            WEB["us_alive"] = time.time()

        try:
            WEB["us"].clear()
            mws = market_client().ws.markets()
            mws.on("market_data", on_md)
            mws.on("heartbeat", alive)
            mws.on("error", lambda e: None)  # "already subscribed" on a retry is expected
            mws.on("close", lambda *a: closed.set())
            await mws.connect()
            alive()
            while not closed.is_set() and time.time() - WEB["us_alive"] < 60:
                want, now = _web_rounds(), time.time()
                for slug, (_f, w) in want.items():
                    n, last = subs.get(slug, (0, 0.0))
                    if n == 0 or (slug not in WEB["us"] and now >= w + 1 and now - last >= 6 and n < 8):
                        await mws.subscribe(f"web-{slug}-{n}", "SUBSCRIPTION_TYPE_MARKET_DATA", [slug])
                        subs[slug] = (n + 1, now)
                for slug in [x for x in subs if x not in want]:
                    for i in range(subs.pop(slug)[0]):
                        await mws.unsubscribe(f"web-{slug}-{i}")
                    WEB["us"].pop(slug, None)
                await asyncio.sleep(1)
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            WEB["err"] = "us stream: " + describe_exc(e)[:160]
        finally:
            if mws is not None:
                try:
                    await mws.close()
                except Exception:  # noqa: BLE001
                    pass
        await asyncio.sleep(10)


def _web_token(frame: str, ws: int) -> Optional[str]:
    r = requests.get("https://gamma-api.polymarket.com/events", params={"slug": f"btc-updown-{frame}-{ws}"}, timeout=8)
    r.raise_for_status()
    d = r.json()
    m = d[0]["markets"][0] if d else {}
    outs, ids = json.loads(m.get("outcomes") or "[]"), json.loads(m.get("clobTokenIds") or "[]")
    return next((t for o, t in zip(outs, ids) if str(o).lower() == "up"), None)


async def web_main_task() -> None:
    """Main Polymarket's Up price for the 15-minute and 1-hour rounds, by stream."""
    await asyncio.sleep(45)
    while True:
        helper = None
        try:
            async with websockets.connect(PM_WS_URL, ping_interval=None, max_size=2 ** 22) as ws:
                WEB["main"].clear()
                sub: set = set()

                async def keep() -> None:
                    beat = 0
                    while True:
                        want = set(_web_rounds().values())
                        for k in want - set(WEB["tok"]):
                            try:
                                t = await asyncio.to_thread(_web_token, *k)
                            except Exception:  # noqa: BLE001
                                t = None
                            if t:
                                WEB["tok"][k] = t
                        for k in [k for k in WEB["tok"] if k not in want]:
                            old = WEB["tok"].pop(k)
                            WEB["main"].pop(old, None)
                            if old in sub:
                                sub.discard(old)
                                await ws.send(json.dumps({"assets_ids": [old], "operation": "unsubscribe"}))
                        fresh = sorted(set(WEB["tok"].values()) - sub)
                        if fresh:
                            await ws.send(json.dumps({"assets_ids": fresh, "operation": "subscribe"} if sub
                                                     else {"assets_ids": fresh, "type": "market"}))
                            sub.update(fresh)
                        beat += 1
                        if beat % 3 == 0:
                            await ws.send("PING")
                        await asyncio.sleep(3)

                helper = asyncio.create_task(keep())
                async for raw in ws:
                    if raw in ("PONG", b"PONG"):
                        continue
                    WEB["main_alive"] = time.time()
                    data = json.loads(raw)
                    for m in (data if isinstance(data, list) else [data]):
                        if not isinstance(m, dict):
                            continue
                        if m.get("event_type") == "book":
                            b = [float(x["price"]) for x in m.get("bids", []) if float(x.get("size", 0)) > 0]
                            a = [float(x["price"]) for x in m.get("asks", []) if float(x.get("size", 0)) > 0]
                            WEB["main"][m.get("asset_id")] = (max(b) if b else None, min(a) if a else None)
                        elif m.get("event_type") == "price_change":
                            for c in m.get("price_changes", []):
                                WEB["main"][c.get("asset_id")] = (_f(c.get("best_bid")), _f(c.get("best_ask")))
                    SPEED["evt"].set()
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            WEB["err"] = "main stream: " + describe_exc(e)[:160]
        finally:
            if helper:
                helper.cancel()
        await asyncio.sleep(10)


async def web_kal_task() -> None:
    """Kalshi's live order book for the current 5- and 15-minute rounds, about once a second each. No key needed."""
    await asyncio.sleep(50)
    s, wait = requests.Session(), 1.0
    while True:
        t0 = time.time()
        for f in web.KAL_SERIES:
            w = int(t0 // web.FRAMES[f] * web.FRAMES[f])
            tick = web.kal_ticker(f, w)
            try:
                asked = time.time()
                r = await asyncio.to_thread(lambda: s.get(KAL_API + tick + "/orderbook", params={"depth": 10}, timeout=4))
                if r.status_code == 429:
                    wait = min(20.0, wait * 2)
                    WEB["err"] = f"kalshi asked us to slow down: every {wait:.0f}s now"
                    break
                r.raise_for_status()
                bk = {**web.kal_book(r.json()), "ts": asked, "ws": w, "tick": tick}
                u = _web_us(f, w, time.time())  # the US book at this same moment, for the both-sides rule
                bk["us"] = {"UP": list(u["UP"]), "DOWN": list(u["DOWN"])} if u else None
                WEB["kal"][f] = bk
                wait = max(1.0, wait * 0.98)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001
                WEB["err"] = "kalshi: " + describe_exc(e)[:160]
        await asyncio.sleep(max(0.2, wait - (time.time() - t0)))


def _web_us(frame: str, ws: int, now: float) -> Optional[Dict[str, Any]]:
    """Polymarket US's live book for a round, in the same shape as Kalshi's."""
    if st["us_long_is"] != "UP":
        return None
    if frame != "5m":
        return WEB["us"].get(_web_slug(frame, ws)) if now - WEB["us_alive"] < 3 else None
    b = st["us_book"].get("cpc-" + us_event_slug(ws))
    if not b or now - st["us_ws_alive"] > 3:
        return None
    return {"bid": b.get("bid"), "ask": b.get("ask"), "ts": b["ts"], "UP": b.get("asks") or [],
            "DOWN": [(round(1 - p, 4), q) for p, q in b.get("bids") or []]}


def _web_main(frame: str, ws: int, now: float) -> Tuple[Any, Any]:
    if frame == "5m":
        q = st["last_quote"] or {}
        ok = now - st["pm_last_msg"] <= 3 and str(q.get("source", "")).startswith("polymarket-ws") and st["window_start"] == ws
        return (q.get("up_bid"), q.get("up_ask")) if ok else (None, None)
    return WEB["main"].get(WEB["tok"].get((frame, ws)), (None, None)) if now - WEB["main_alive"] <= 3 else (None, None)


def _web_result(venue: str, slug: str) -> Optional[bool]:
    if venue == "us":
        m = to_plain(market_client().markets.retrieve_by_slug(slug))
        return us_long_won({"market": m.get("market", m)})
    r = requests.get(KAL_API + slug, timeout=8)
    r.raise_for_status()
    return {"yes": True, "no": False}.get(str((r.json().get("market") or {}).get("result", "")).lower())


async def web_task() -> None:
    await asyncio.sleep(70)
    led = WEB["led"] = web.Ledger(DATA_DIR / "web.json")
    gaps, arbs = {k: web.Gap(f) for k, (_v, f) in web.GAP_RULES.items()}, {k: web.Arb() for k in web.ARB_RULES}
    said, checked, shown = time.time() - 3300, 0.0, 0
    late = {f: int(time.time() // n * n) for f, n in web.FRAMES.items()}  # joined mid-round: start with the next one
    while True:
        await asyncio.sleep(0.25)
        try:
            now = time.time()
            for frame, secs in web.FRAMES.items():
                ws = int(now // secs * secs)
                if ws == late[frame]:
                    continue
                us, k = _web_us(frame, ws, now), WEB["kal"].get(frame)
                k = k if k and k["ws"] == ws and now - k["ts"] <= 3 else None
                mb, ma = _web_main(frame, ws, now)
                for name, (venue, f) in web.GAP_RULES.items():
                    if f != frame:
                        continue
                    bk = us if venue == "us" else k
                    rule = gaps[name]
                    if rule.due and venue == "kal" and rule.ws == ws and (not k or k["ts"] < rule.due["at"]):
                        continue  # fill only on a Kalshi book fetched after the order would have arrived
                    d = rule.step(ws, now, *((bk["bid"], bk["ask"]) if bk else (None, None)), mb, ma)
                    if not d or led.has(name, ws + secs):
                        continue
                    n = web.STAKE / max(0.05, d["seen"])
                    px = edges.walk(bk[d["side"]], n) if bk else None
                    if px is None or not edges.PX_LO <= px <= edges.PX_HI or px > d["limit"]:
                        print(f"WEB {name}: missed {d['side']}, wanted {d['seen']:.2f}, got {px}", flush=True)
                        continue
                    slug = _web_slug(frame, ws) if venue == "us" else k["tick"]
                    led.add(name, ws + secs, [[venue, slug, d["side"], round(px, 4)]], n, gap=d["gap"], t=int(now - ws))
                    print(f"WEB {name}: paper buy {d['side']} at {px:.3f} (gap {d['gap'] * 100:.1f} pts) {slug}", flush=True)
                for name, f in web.ARB_RULES.items():
                    if f != frame or not k or not k.get("us") or not 5 <= now - ws <= secs - 10:
                        continue
                    if arbs[name].stamp != k["ts"]:
                        best = web.pair_cost(k["us"], k)
                        if best:
                            lo = WEB["low"].setdefault(frame, {"cheapest_after_fees": 9.0, "looks": 0, "locks": 0})
                            lo["cheapest_after_fees"] = min(lo["cheapest_after_fees"], best[0])
                            lo["looks"] += 1
                            lo["locks"] += best[0] <= web.ARB_MAX
                    d = arbs[name].step(ws, k)
                    if not d or led.has(name, ws + secs):
                        continue
                    bk = {"us": k["us"], "kal": k}
                    n = web.STAKE * 2
                    a, b = edges.walk(bk[d["up_at"]]["UP"], n), edges.walk(bk[d["dn_at"]]["DOWN"], n)
                    if a is None or b is None:
                        print(f"WEB {name}: missed, book too thin", flush=True)
                        continue
                    ids = {"us": _web_slug(frame, ws), "kal": k["tick"]}
                    r = led.add(name, ws + secs, [[d["up_at"], ids[d["up_at"]], "UP", round(a, 4)],
                                                  [d["dn_at"], ids[d["dn_at"]], "DOWN", round(b, 4)]], n, seen=d["seen"],
                                t=int(now - ws))
                    print(f"WEB {name}: paper pair Up {d['up_at']} {a:.3f} + Down {d['dn_at']} {b:.3f}, all-in "
                          f"{r['cost'] / n:.3f} (seen {d['seen']:.3f})", flush=True)
            q = int(now // 900 * 900)
            if q != shown and now - q > 90:  # once a round: every feed side by side, so a dead one is easy to spot
                shown = q
                line = {}
                for f, secs in web.FRAMES.items():
                    w = int(now // secs * secs)
                    u, kb = _web_us(f, w, now) or {}, WEB["kal"].get(f) or {}
                    line[f] = {"us": [u.get("bid"), u.get("ask")], "main": list(_web_main(f, w, now)),
                               "kalshi": [kb.get("bid"), kb.get("ask")] if kb.get("ws") == w else None}
                print("WEB feeds " + json.dumps(line), flush=True)
            if now - checked > 45:
                checked = now
                for venue, slug in led.due(now)[:6]:
                    up = await asyncio.to_thread(_web_result, venue, slug)
                    if up is not None:
                        for r in led.result(venue, slug, up):
                            print(f"WEB {r['rule']}: ${r['pnl']:+.2f} {slug}", flush=True)
            if now - said > 3600:
                said = now
                print("WEB report " + json.dumps({"rules": web.report(led.rows), "pairs": WEB["low"],
                                                  "err": WEB["err"]}), flush=True)
                WEB["low"], WEB["err"] = {}, ""
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            WEB["err"] = describe_exc(e)[:200]
            await asyncio.sleep(5)



# ================================================================ SPEED ==
def _speed_cost(frame: str, ws: int, side: str, px: float) -> Optional[float]:
    """What $5 of a side costs on Polymarket US right now, through the real book."""
    bk = _web_us(frame, ws, time.time())
    return edges.walk(bk[side], edges.STAKE / max(0.05, px)) if bk and bk.get(side) else None


async def _speed_follow(frame: str, ws: int, d: Dict[str, Any], slug: str, trig: float = 0.0, by: str = "") -> None:
    t0, path = time.time(), []
    for lag in speed.LAGS:
        await asyncio.sleep(max(0.0, t0 + lag - time.time()))
        p = _speed_cost(frame, ws, d["side"], d["ask"]) if time.time() < ws + speed.FRAMES[frame] - 1 else None
        path.append(None if p is None else round(p, 4))
    SPEED["led"].add(frame, slug, ws + speed.FRAMES[frame], d["side"], d["ask"], gap=round(d["edge"], 4), t=int(t0 - ws), path=path, region=speed.REGION,
                     **({**speed.race(d["side"], d["ask"], trig), "by": by} if trig else {}))
    print(f"SPEED {frame}: {d['side']} seen at {d['ask']:.2f} (edge {d['edge'] * 100:.1f}), price after "
          + " ".join(f"{x:g}s={'-' if p is None else format(p, '.2f')}" for x, p in zip(speed.LAGS, path))
          + (f" | window {SPEED['led'].rows[-1].get('window')} ms, started by {by}, Bitcoin moved {SPEED['led'].rows[-1].get('btc')} ms before" if trig else ""),
          flush=True)


# ============================================== WEEKEND SNAP-BACK, KALSHI ==
SNAPK: Dict[str, Any] = {"led": None, "err": "", "seen": Counter()}


def _snapk_candles(coin: str, ws: int) -> Dict[int, Tuple[float, float, float, float]]:
    """Coinbase 1-minute candles for the 21 quarter hours before ws (300 at most per call)."""
    out: Dict[int, Tuple[float, float, float, float]] = {}
    for a, b in ((ws - 18900, ws - 9000), (ws - 9000, ws)):
        x = requests.get(f"https://api.exchange.coinbase.com/products/{coin}-USD/candles", timeout=8, params={
            "granularity": 60, "start": datetime.fromtimestamp(a, timezone.utc).isoformat(),
            "end": datetime.fromtimestamp(b - 60, timezone.utc).isoformat()})
        x.raise_for_status()
        out.update({int(t): (float(o), float(h), float(lo), float(c)) for t, lo, h, o, c, *_ in x.json() if int(t) < ws})
        time.sleep(0.15)
    return out


async def _snapk_bet(led: Any, coin: str, ws: int, side: str) -> None:
    tick, rule = snapk.ticker(coin, ws), snapk.rule_for(ws)
    if any(x["legs"][0][1] == tick for x in led.rows[-80:]):
        return
    for _ in range(3):
        try:
            x = await asyncio.to_thread(lambda: requests.get(KAL_API + tick + "/orderbook", params={"depth": 20}, timeout=5))
            x.raise_for_status()
            px, n, why = snapk.order(web.kal_book(x.json()), side)
            break
        except Exception as e:  # noqa: BLE001
            px, n, why = None, 0, describe_exc(e)[:80]
            await asyncio.sleep(1.5)
    if px is None:
        SNAPK["seen"]["skipped"] += 1
        print(f"SNAPK {rule}: {coin} {side} skipped, {why} {tick}", flush=True)
        return
    SNAPK["seen"]["bought"] += 1
    led.add(rule, ws + 900, [["kal", tick, side, px]], n, t=int(time.time() - ws))
    print(f"SNAPK {rule}: paper buy {coin} {side} {n} at {px:.3f}, {int(time.time() - ws)}s in {tick}", flush=True)


async def snapk_task() -> None:
    """PAPER ONLY. Reads the signal as a round starts, buys one minute in, settles on Kalshi's own result."""
    await asyncio.sleep(25)
    led = SNAPK["led"] = snapk.load(DATA_DIR / "snapk.json")
    done, sigs, got, said, checked = 0, {}, 0, time.time() - 3400, 0.0
    while True:
        await asyncio.sleep(1)
        try:
            now = time.time()
            ws = int(now // 900 * 900)
            into = now - ws
            if got != ws and 8 <= into <= 50:  # Coinbase needs a few seconds to close the last candle
                new = {}
                for c in snapk.COINS:
                    for k in range(3):
                        s = snapk.signal(await asyncio.to_thread(_snapk_candles, c, ws), ws, 300 if k == 2 else 60)
                        if s is not None:
                            break
                        await asyncio.sleep(3)
                    new[c] = s
                got, sigs = ws, new
                SNAPK["seen"]["rounds"] += 1
                SNAPK["seen"]["no candles"] += sum(s is None for s in new.values())
            if done != ws and got == ws and 60 <= into <= 90:
                done = ws
                await asyncio.gather(*(_snapk_bet(led, c, ws, "UP" if s > 0 else "DOWN") for c, s in sigs.items() if s))
            if now - checked > 40:
                checked = now
                for venue, slug in led.due(now)[:8]:
                    up = await asyncio.to_thread(_web_result, venue, slug)
                    if up is not None:
                        for x in led.result(venue, slug, up):
                            print(f"SNAPK {x['rule']}: {'WON' if x['pnl'] > 0 else 'lost'} ${x['pnl']:+.2f} {slug}", flush=True)
            if now - said > 3600:
                said = now
                print("SNAPK report " + json.dumps({"rules": snapk.report(led.rows), "seen": dict(SNAPK["seen"]),
                                                    "err": SNAPK["err"]}), flush=True)
                SNAPK["err"] = ""
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            SNAPK["err"] = describe_exc(e)[:200]
            await asyncio.sleep(3)


async def speed_task() -> None:
    """Checks the brain the moment any price changes, on every Polymarket US timeframe. One signal a round each."""
    await asyncio.sleep(75)
    SPEED["led"] = speed.load(DATA_DIR / "speed.json")
    used = {f: int(time.time() // n * n) for f, n in speed.FRAMES.items()}  # joined mid-round: start with the next one
    follow: set = set()
    while True:
        try:
            await SPEED["evt"].wait()
            SPEED["evt"].clear()
            now = time.time()
            for f, n in speed.FRAMES.items():
                ws = int(now // n * n)
                if used[f] == ws:
                    continue
                bk = _web_us(f, ws, now)
                if not bk:
                    continue
                if f == "5m":
                    q = ws_quote(f"btc-updown-5m-{ws}", now, diag=False) or {}
                    mb, ma = (q.get("up_bid"), q.get("up_ask")) if now - st["pm_last_msg"] <= 3 else (None, None)
                else:
                    mb, ma = _web_main(f, ws, now)
                d = speed.signal(f, ws, now, bk["bid"], bk["ask"], mb, ma)
                if d:
                    used[f] = ws
                    mm, um = SPEED.get("main_ms", 0), SPEED.get("us_ms", 0)
                    t = asyncio.create_task(_speed_follow(f, ws, d, _web_slug(f, ws), *(
                        (max(mm, um), "main" if mm >= um else "us") if f == "5m" and mm and um else ())))
                    follow.add(t)
                    t.add_done_callback(follow.discard)
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            SPEED["err"] = describe_exc(e)[:200]
            await asyncio.sleep(5)


async def speed_report_task() -> None:
    """Settles the signals, times uncached read-only calls to the exchange, and writes the all-timeframes recording."""
    await asyncio.sleep(90)
    probed, said, settled, day, f_out = 0.0, time.time() - 3000, 0.0, "", None
    while True:
        try:
            now = time.time()
            # one line a second: every timeframe's bid/ask on all three sites, plus Bitcoin
            row: Dict[str, Any] = {"t": int(now), "btc": st.get("btc")}
            for f, n in web.FRAMES.items():
                ws = int(now // n * n)
                u, k = _web_us(f, ws, now) or {}, WEB["kal"].get(f) or {}
                k = k if k.get("ws") == ws and now - k.get("ts", 0) < 4 else {}
                row[f] = [u.get("bid"), u.get("ask"), *_web_main(f, ws, now), k.get("bid"), k.get("ask")]
            d = datetime.fromtimestamp(now, timezone.utc).strftime("%Y%m%d")
            if d != day:
                if f_out:
                    f_out.close()
                day, f_out = d, (DATA_DIR / f"webticks-{d}.jsonl").open("a", buffering=1 << 16)
                threading.Thread(target=_zip_webticks, args=(d,), daemon=True).start()
            f_out.write(speed.dumps(row) + "\n")
            if now - probed > 600:
                probed = now

                def probe() -> None:
                    for name, call in (("balance call ms", lambda: market_client().account.balances()),
                                       ("open orders call ms", lambda: market_client().orders.list())):
                        for i in range(4):
                            t = time.time()
                            call()
                            if i:  # the first one may open a connection
                                SPEED["lag"].add(name, (time.time() - t) * 1000)
                await asyncio.to_thread(probe)
            led = SPEED["led"]
            if led and now - settled > 60:
                settled = now
                for slug in led.due(now)[:6]:
                    m = to_plain(await asyncio.to_thread(market_client().markets.retrieve_by_slug, slug))
                    lw = us_long_won({"market": m.get("market", m)})
                    if lw is not None:
                        led.settle(slug, lw)
            if led and now - said > 3600:
                said = now
                f_out.flush()
                print("SPEED delays " + json.dumps(SPEED["lag"].flush()), flush=True)
                print("SPEED curve " + json.dumps({"from": speed.REGION, "rows": speed.curve(speed.here(led.rows)), "reach": speed.reach(led.rows), "err": SPEED["err"]}), flush=True)
                SPEED["err"] = ""
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            SPEED["err"] = "report: " + describe_exc(e)[:180]
            await asyncio.sleep(5)
        await asyncio.sleep(max(0.05, 1 - (time.time() - now)))


def _zip_webticks(today: str) -> None:
    """Zip finished days of the all-timeframes recording and keep the last 10."""
    try:
        for p in DATA_DIR.glob("webticks-*.jsonl"):
            if p.stem != f"webticks-{today}":
                with p.open("rb") as f, gzip.open(p.with_suffix(".jsonl.gz"), "wb") as g:
                    shutil.copyfileobj(f, g)
                p.unlink()
        for p in sorted(DATA_DIR.glob("webticks-*.jsonl.gz"))[:-10]:
            p.unlink()
    except Exception as e:  # noqa: BLE001
        print(f"webticks not zipped: {type(e).__name__}", flush=True)



HIRES_FILE = DATA_DIR / "hires.jsonl"  # the speed test's data: 10 samples a second (see usfast.py)
HIRES_MAX = int(os.environ.get("HIRES_MAX_MB", "40")) * 1024 * 1024  # rotated to hires.jsonl.1 past this size


SPEED_TEST = os.environ.get("SPEED_TEST", "0") == "1"  # answered in December; off to save CPU and memory


async def hires_task() -> None:
    """Speed test: every 100 ms, when anything changed, Coinbase's BTC price, Polymarket US's best bid/ask for this
    round and the main feed's Up bid/ask. The US lab (usfast.py) measures from it who moves first when BTC jumps,
    by how much, and whether a fast order could beat the fee."""
    if not SPEED_TEST:
        return
    last, buf, flushed = None, [], time.time()
    while True:
        await asyncio.sleep(0.1)
        ws = st["window_start"]
        if not ws or not (POLY_SDK and os.environ.get("POLYMARKET_KEY_ID")) or not st["btc"]:
            continue
        b = st["us_book"].get("cpc-" + us_event_slug(ws)) or {}
        q = st["last_quote"] or {}
        row = (round(st["btc"], 2), b.get("bid"), b.get("ask"), q.get("up_bid"), q.get("up_ask"))
        if row != last:
            last = row
            buf.append(json.dumps({"t": round(time.time(), 2), "ws": ws, "b": row[0], "ub": row[1], "ua": row[2],
                                   "mb": row[3], "ma": row[4]}, separators=(",", ":")))
        if buf and time.time() - flushed >= 5:
            lines, buf, flushed = buf, [], time.time()
            try:
                if HIRES_FILE.exists() and HIRES_FILE.stat().st_size > HIRES_MAX:
                    HIRES_FILE.replace(HIRES_FILE.with_name("hires.jsonl.1"))
                with HIRES_FILE.open("a") as f:
                    f.write("\n".join(lines) + "\n")
            except Exception as e:  # noqa: BLE001
                print(f"HIRES write failed: {describe_exc(e)[:160]}", flush=True)


async def fast_task() -> None:
    """The speed test once an hour (first after 40 minutes of 10-per-second data); its USFAST lines go to the log."""
    if not SPEED_TEST:
        return
    await asyncio.sleep(float(os.environ.get("FAST_START_DELAY_SEC", "2400")))
    while True:
        if POLY_SDK and os.environ.get("POLYMARKET_KEY_ID") and HIRES_FILE.exists() and not LAB_PROC_LOCK.locked():
            try:
                await run_lab_process("--fast")
            except Exception as e:  # noqa: BLE001
                print(f"USFAST run failed: {describe_exc(e)[:200]}", flush=True)
        await asyncio.sleep(3600)


async def us_audit_task() -> None:
    await asyncio.sleep(40)
    async with as_user(OWNER):
        ok = linked()
    if not ok:
        return
    try:
        for line in await asyncio.to_thread(us_audit):
            print("USAUDIT " + line, flush=True)
    except Exception as e:  # noqa: BLE001
        print(f"USAUDIT failed: {describe_exc(e)[:300]}", flush=True)


# ============================================================ US PAPER ==
# The owner's second paper account: the same signals, traded on Polymarket US by its own rules (real fees, resting
# orders that only fill when the price trades through them, the US start price). One engine, uslab.USPaper, runs
# both this account (live, every second) and the US lab (on recorded rounds), so the two can't disagree.
USP_FILE = DATA_DIR / "us_paper.json"
USP_OVR = ("rev_exit_pct", "take_profit", "stop_loss", "min_entry_price", "max_entry_price", "hold_to_settle_price",
           "max_tp_price")
# buy and sell with main Winston, resting its take-profit sells at the ask for 3 s first: the US lab's best on Dec 1
USP_DEFAULT_V = {"decide": "fair", "fair_edge": 0.07, "fair_stop": 0.25}  # the US lab's best (Dec 11, 77 h):
# every scalp/follow style lost to fees there; only holding to the end stayed positive
USP: Dict[str, Any] = {"enabled": True, "v": dict(USP_DEFAULT_V), "stake": None, "eng": None, "ws": None,
                       "last_t": None, "saved_n": 0, "started": None}
USP_VER = 5  # 2: buys the moment main Winston buys; 3: sells with it too (each drops the earlier results once); 4: rests
# its take-profit sells for 3 s; 5: skips buys 5+ pts dearer on US than main (4 and 5 keep the results)
USLAB: Dict[str, Any] = {"running": False, "status": "not run yet"}
USLAB_FILE = DATA_DIR / "us_lab_report.json"


def usp_clean_v(raw: Dict[str, Any], base: Dict[str, Any]) -> Dict[str, Any]:
    """Validated US trading style (unknown keys and out-of-range values are ignored)."""
    v = {**uslab.DEFAULT_V, **{k: val for k, val in base.items() if k != "cfg"}, "cfg": dict(base.get("cfg") or {})}
    if raw.get("decide") in ("main", "us", "fair"):
        v["decide"] = raw["decide"]
    if raw.get("entry") in ("taker", "maker"):
        v["entry"] = raw["entry"]
    if raw.get("exit_on") in ("us", "main", "main_rules"):
        v["exit_on"] = raw["exit_on"]
    if raw.get("tp") in ("taker", "maker", "none"):
        v["tp"] = raw["tp"]
    for k, lo, hi in (("maker_wait", 2, 120), ("improve", 0.0, 0.05), ("max_gap", 0.0, 0.5), ("exit_maker_wait", 0, 30),
                      ("early_stop", 0.0, 0.5), ("fair_edge", 0.0, 0.5), ("fair_from", 0, 299), ("fair_to", 0, 299),
                      ("fair_min", 0.01, 0.99), ("fair_max", 0.01, 0.99), ("fair_stop", 0.0, 0.5)):
        if isinstance(raw.get(k), (int, float)):
            v[k] = max(lo, min(hi, raw[k]))
    if isinstance(raw.get("strict"), bool):
        v["strict"] = raw["strict"]
    if isinstance(raw.get("exit_maker_guard"), bool):
        v["exit_maker_guard"] = raw["exit_maker_guard"]
    for k, val in (raw.get("cfg") or {}).items():
        if k in USP_OVR and isinstance(val, (int, float)):
            lo, hi = RANGES.get(k, (0.0, 1.5))
            v["cfg"][k] = max(lo, min(hi, float(val)))
        elif k in USP_OVR and val is None:
            v["cfg"].pop(k, None)
    return v


def usp_load() -> None:
    try:
        d = json.loads(USP_FILE.read_text())
    except Exception:  # noqa: BLE001
        return
    USP["enabled"] = bool(d.get("enabled", True))
    USP["v"] = usp_clean_v(d.get("v") or {}, USP_DEFAULT_V) if d.get("v") else dict(USP_DEFAULT_V)
    if int(d.get("ver") or 1) < 5:
        USP["v"] = usp_clean_v(USP_DEFAULT_V, USP["v"])  # the lab's best so far
    USP["stake"] = d.get("stake")
    USP["started"] = d.get("started")
    eng = uslab.USPaper({**cfg}, USP["v"], USP["stake"])
    eng.fair_lag = 0  # live: the stream's price is the fill price (the lab fills a second later instead)
    eng.depth = lambda side, kind, c: us_depth_px(side, kind, c, USP["ws"])  # fills walk the real US book
    if int(d.get("ver") or 1) < 3:
        USP["started"] = int(time.time())
        add_log("[US PAPER] Updated: it now buys and sells the moment main Winston does. Starting a fresh count.")
    else:
        eng.trades = list(d.get("trades") or [])[-1000:]
        eng.load(d.get("engine") or {})
    USP["eng"], USP["saved_n"] = eng, len(eng.trades)


def usp_save() -> None:
    eng = USP["eng"]
    try:
        payload = {"ver": USP_VER, "enabled": USP["enabled"], "v": USP["v"], "stake": USP["stake"], "started": USP["started"],
                   "trades": eng.trades[-1000:] if eng else [], "engine": eng.dump() if eng else {}}
        tmp = USP_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps(payload, default=str))
        tmp.replace(USP_FILE)
        USP["saved_n"] = len(eng.trades) if eng else 0
    except Exception as e:  # noqa: BLE001
        print(f"US paper: could not save ({e})", flush=True)


def usp_outcome(ws: int) -> Optional[bool]:
    """Did Up win this round on Polymarket US? Its rule: the average of the last minute vs the average of the minute
    before the round (estimated from the recorded Coinbase price)."""
    T = st["us_T"].get(ws)
    pts = [p for t, p in st["history"] if ws + WINDOW - 60 <= t < ws + WINDOW]
    if not T or len(pts) < 30:
        return None
    return sum(pts) / len(pts) >= T


def usp_tick(q: Dict[str, Any], elapsed: float, ws: int) -> None:
    """Once a second, as the owner: feed the US paper account this second's prices."""
    if not USP["enabled"] or not (POLY_SDK and os.environ.get("POLYMARKET_KEY_ID")):
        return
    if USP["eng"] is None:
        USP["eng"] = uslab.USPaper({**cfg}, USP["v"], USP["stake"])
        USP["eng"].fair_lag = 0
        USP["eng"].depth = lambda side, kind, c: us_depth_px(side, kind, c, USP["ws"])
        USP["started"] = USP["started"] or int(time.time())
    eng = USP["eng"]
    if USP["ws"] != ws:
        if USP["ws"] is not None:
            eng.end_round(usp_outcome(USP["ws"]))
        eng.set_cfg({**cfg}, USP["v"], USP["stake"])  # follow the owner's current settings, round by round
        eng.new_round(ws, st["window_open"], st["us_T"].get(ws))
        # like main Winston: no new trades in a round it joined late (after a restart or a fresh start)
        eng.sit_out = bool(st["partial"]) or elapsed > 5
        if eng.sit_out:
            add_log("[US PAPER] Joined this round late: sitting it out.")
        USP["ws"] = ws
        usp_save()
    eng.target = st["window_open"]  # Terry's price-to-beat can replace the feed's open a few seconds in
    if eng.usT is None:
        eng.usT = st["us_T"].get(ws)
    t = int(elapsed)
    if USP["last_t"] == (ws, t) or not 0 <= t < WINDOW:
        return
    USP["last_t"] = (ws, t)
    eng.step(t, usp_row(q, ws))
    usp_flush(eng)


def usp_row(q: Dict[str, Any], ws: int) -> Dict[str, Any]:
    """Right now's prices for the US paper account: the main feed, and Polymarket US's book straight from the
    stream (newest), else the once-a-second US price."""
    real = q.get("source") != "estimated"
    ub = ua = None
    top = us_ws_top("cpc-" + us_event_slug(ws)) if st["us_long_is"] == "UP" else None
    if top and top[0] is not None and top[1] is not None:
        ub, ua = top
    else:
        u = us_now_fresh(ws)
        if u:
            ub, ua = u["ub"], u["ua"]
    return {"btc": btc_adj(), "raw": st["btc"], "up": q.get("up"), "down": q.get("down"),
            "ub": q.get("up_bid") if real else None, "ua": q.get("up_ask") if real else None,
            "db": q.get("down_bid") if real else None, "da": q.get("down_ask") if real else None,
            "usb": ub, "usa": ua}


def usp_flush(eng) -> None:
    for e in eng.events:
        add_log(f"[US PAPER] {e}")
    eng.events.clear()
    key = (len(eng.trades), (eng.pos or {}).get("opened_at"), (eng.pend or {}).get("t"))
    if key != USP.get("saved_key"):  # save when something changed, not every second
        USP["saved_key"] = key
        usp_save()


def usp_follow(kind: str, ws: int, arg: str) -> None:
    """Main Winston (the owner's) just bought (arg = side) or sold (arg = its reason): the US paper account does
    the same on Polymarket US in the same instant, at the stream's newest price."""
    try:
        eng = USP["eng"]
        if not USP["enabled"] or ACTIVE["uid"] != OWNER or eng is None or USP["ws"] != ws:
            return
        qm, qu = eng.quotes(usp_row(st["last_quote"] or {}, ws))
        t = max(0, min(WINDOW - 1, int(time.time() - ws)))
        if kind == "buy":
            eng.follow_buy(t, arg, qm, qu)
        else:
            eng.follow_sell(t, arg, qu)
        usp_flush(eng)
    except Exception as e:  # noqa: BLE001  (never let the US paper account break a real trade)
        print(f"US paper follow error: {describe_exc(e)[:300]}", flush=True)


def usp_totals(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    return {"n": len(rows), "pnl": round(sum(t["pnl"] for t in rows), 2), "fees": round(sum(t["fee"] for t in rows), 2),
            "wins": sum(t["pnl"] > 0 for t in rows),
            "maker_in": sum(1 for t in rows if t.get("maker_in")), "maker_out": sum(1 for t in rows if t.get("maker_out"))}


def usp_view() -> Dict[str, Any]:
    eng = USP["eng"]
    trades = eng.trades if eng else []
    today = datetime.now(TZ).date()
    tday = [t for t in trades if datetime.fromtimestamp(t.get("closed_at") or t["ws"], TZ).date() == today]
    ws = st["window_start"]
    u = us_now_fresh(ws, 5)
    q = st["last_quote"] or {}
    pos = dict(eng.pos) if eng and eng.pos else None
    if pos and u:
        b = u["ub"] if pos["side"] == "UP" else round(1 - u["ua"], 4)
        pos["now_bid"] = b
        pos["value"] = round(pos["shares"] * b, 2)
        pos["unrealized"] = round(pos["shares"] * (b - pos["entry"]) - pos["fee_in"] - uslab.fee(pos["shares"], b), 2)
    stats = dict(eng.stats) if eng else {}
    dn = stats.get("depth_n") or 0
    depth = {"n": dn, "buy": {s_: round(stats.get(f"slip_in_{s_}", 0) / dn, 2) for s_ in (10, 25, 50, 100)} if dn else {},
             "sell": round(stats["slip_out"] / stats["slip_out_n"], 2) if stats.get("slip_out_n") else None}
    try:
        lab = json.loads(USLAB_FILE.read_text())
    except Exception:  # noqa: BLE001
        lab = None
    usT, tgt = st["us_T"].get(ws), st["window_open"]
    return {
        "enabled": USP["enabled"], "v": USP["v"], "stake": USP["stake"] or cfg["stake_usd"], "started": USP["started"],
        "position": pos, "pending": eng.pend if eng else None,
        "today": usp_totals(tday), "all": usp_totals(trades), "recent": list(reversed(trades[-40:])),
        "stats": stats, "depth": depth, "base": {k: cfg[k] for k in USP_OVR if k in cfg},
        "now": {"us_up_bid": u["ub"] if u else None, "us_up_ask": u["ua"] if u else None,
                "main_up_bid": q.get("up_bid"), "main_up_ask": q.get("up_ask"),
                "stream": "live" if time.time() - st["us_ws_alive"] < 15 else "down",
                "us_start": round(usT + st["basis"], 2) if usT else None, "main_start": tgt,
                "btc": btc_adj(), "seconds_left": round(WINDOW - (time.time() - ws)) if ws else None},
        "lab": lab, "lab_running": USLAB["running"], "lab_status": USLAB["status"],
    }


async def run_us_lab() -> None:
    """The US lab, after any other lab run that is going (one lab process at a time)."""
    if USLAB["running"]:
        return
    USLAB["running"] = True
    USLAB["status"] = "waiting for the paper lab to finish first" if LAB_PROC_LOCK.locked() else "running"
    try:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        async with as_user(OWNER):
            inp = {"config": {**cfg, "live_trading": False}, "presets": PRESET_LIST + st["my_presets"]}

        def go() -> None:  # its turn: the paper lab may have written its own input meanwhile
            (DATA_DIR / "lab_input.json").write_text(json.dumps(inp, default=str))
            USLAB["status"] = "running"
        rc = await run_lab_process("--us", on_start=go)
        USLAB["status"] = lab_done_status(rc)
    except Exception as e:  # noqa: BLE001
        USLAB["status"] = f"failed: {e}"
    finally:
        USLAB["running"] = False


USLAB_EVERY = max(1.0, float(os.environ.get("USLAB_EVERY_HOURS", "24"))) * 3600


async def us_lab_task() -> None:
    """The US lab once a day (its data grows every round), first a minute after boot (before the main lab)."""
    await asyncio.sleep(float(os.environ.get("USLAB_START_DELAY_SEC", "60")))
    while True:
        if POLY_SDK and os.environ.get("POLYMARKET_KEY_ID"):
            await run_us_lab()  # waits its turn if another lab is running
        await asyncio.sleep(USLAB_EVERY)


async def engine() -> None:
    """Event-driven: wakes on every price / order-book update, with a 250ms heartbeat for timers."""
    log_shared(f"{BOT_NAME}'s 24/7 engine started (paper mode).")
    while True:
        try:
            await asyncio.wait_for(st["evt"].wait(), 0.25)
        except asyncio.TimeoutError:
            pass
        st["evt"].clear()
        try:
            await tick()
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            log_shared(f"Engine error: {type(e).__name__}: {e}")
            log_event("error", where="engine", error=f"{type(e).__name__}: {e}")
        await asyncio.sleep(0.02)  # coalesce bursts of ticks


@asynccontextmanager
async def lifespan(_app: FastAPI):
    st["lock"], st["evt"], st["acct_evt"] = asyncio.Lock(), asyncio.Event(), asyncio.Event()
    st["ctx_lock"] = asyncio.Lock()
    load_state()
    load_shared()
    usp_load()
    hold_load()
    hold_preset_once()
    fav_load()
    for u in ACC.users():
        load_user(u["id"])
    if ACC.users():
        log_shared(f"Loaded {len(ACC.users())} user account(s).")
    for problem in check_schema():
        log_shared(f"SCHEMA PROBLEM: {problem}")
    say("sys", "boot", f"{BOT_NAME} is online · paper mode", "sys")
    if not ADMIN_TOKEN_ENV:
        print(f"\n*** ADMIN_TOKEN not set. Temporary dashboard password for this run: {ADMIN_TOKEN}\n"
              f"*** Set ADMIN_TOKEN in your environment to keep it (required for live trading).\n", flush=True)
    tasks = [asyncio.create_task(f()) for f in
             (feed_task, rest_task, pm_ws_task, terry_task, gamma_task, clob_task, account_task, engine,
              lab_task, us_scan_task, us_audit_task, us_live_task, us_ws_task, us_lab_task, us_check_task,
              us_result_task, us_target_task, hires_task, fast_task, fav_task, fav_ws_task,
              edges_gap_task, edges_snap_task, web_us_task, web_main_task, web_kal_task, web_task, snapk_task, speed_task,
              speed_report_task)]
    try:
        yield
    finally:
        for t in tasks:
            t.cancel()


# ================================================================== API ==
app = FastAPI(title=f"{BOT_NAME} · 5-Minute BTC Up/Down Desk", version="11.0", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_credentials=False,
                   allow_methods=["*"], allow_headers=["*"])
app.add_middleware(GZipMiddleware, minimum_size=1500)  # the dashboard polls every second; compressed it is ~8x smaller


def who(token: str) -> str:
    """Whose Winston this request is for: the owner (admin token) or a logged-in person (session token)."""
    if token and hmac.compare_digest(token.encode(), ADMIN_TOKEN.encode()):
        return OWNER
    uid = ACC.session_uid(token or "")
    if uid and uid in CTX:
        return uid
    raise HTTPException(status_code=401, detail="Please log in.")


def require_auth(token: str) -> None:
    """Owner-only endpoints (lab, data export, diagnostics)."""
    if who(token) != OWNER:
        raise HTTPException(status_code=403, detail="Only the owner can do that.")


def per_user(fn):
    """Endpoint decorator: run the handler as the caller's own Winston (owner or logged-in person)."""
    @functools.wraps(fn)
    async def wrapper(*args, **kwargs):
        uid = who(kwargs.get("x_admin_token", ""))
        async with as_user(uid):
            result = await fn(*args, **kwargs)
            # copy while this person's Winston is still active: the response is serialized after the swap back,
            # and `cfg` (and friends) are shared objects whose contents change on every swap
            if isinstance(result, (dict, list)):
                result = json.loads(json.dumps(result, default=str))
            return result
    return wrapper


def client_ip(request: Optional[Request]) -> str:
    if request is None:
        return ""
    fwd = request.headers.get("x-forwarded-for", "")
    return (fwd.split(",")[0].strip() if fwd else (request.client.host if request.client else ""))[:64]


# Built FROM DEFAULT_CONFIG, so a setting can never exist in the bot but be rejected by POST /config.
ConfigUpdate = create_model("ConfigUpdate", __base__=BaseModel,
                            **{k: (Optional[Any], None) for k in DEFAULT_CONFIG}, confirm_live=(Optional[str], None))


class ManualTrade(BaseModel):
    side: str
    stake_usd: Optional[float] = None
    force: bool = False


class LinkAccount(BaseModel):
    key_id: str
    secret_key: str


def dump(model: BaseModel) -> Dict[str, Any]:
    fn = getattr(model, "model_dump", None) or model.dict
    return {k: v for k, v in fn().items() if v is not None}


def position_view() -> Optional[Dict[str, Any]]:
    pos = st["position"]
    if not pos:
        return None
    q = st["last_quote"] or {}
    if pos["mode"] == "live":
        q = us_quote(pos) or q  # what it's really worth: Polymarket US, where it would be sold
    k = pos["side"].lower()
    view = dict(pos)
    view["current"] = q.get(k)
    view["held_sec"] = round(time.time() - pos["opened_at"], 1)
    view["tp_price"] = round(min(cfg["max_tp_price"], 0.99, pos["entry"] + cfg["take_profit"]), 2)
    view["sl_price"] = round(max(0.01, pos["entry"] - cfg["stop_loss"]), 2)
    view["hands_off"] = bool(pos.get("manual") and cfg["manual_hands_off"])
    if q.get(k) is not None:
        sell = fill_px(q, pos["side"], "sell")
        fee = pos["stake"] * pos["fee_pct"] / 100.0
        view["value"] = round(pos["shares"] * sell, 2)
        view["unrealized_pnl"] = round(pos["shares"] * (sell - pos["entry"]) - fee, 2)
        view["unrealized_pct"] = round(view["unrealized_pnl"] / pos["stake"] * 100, 1) if pos["stake"] else 0.0
    return view


def markers_view(since: float) -> list:
    out = []
    for t in st["trades"][-60:]:
        if t["opened_at"] >= since:
            out.append({"time": int(t["opened_at"]), "kind": "enter", "side": t["side"], "price": t["entry"],
                        "id": t.get("id")})
        if t["closed_at"] >= since:
            out.append({"time": int(t["closed_at"]), "kind": "exit", "side": t["side"],
                        "price": t["exit"], "pnl": t["pnl"], "id": t.get("id")})
    p = st["position"]
    if p and p["opened_at"] >= since:
        out.append({"time": int(p["opened_at"]), "kind": "enter", "side": p["side"], "price": p["entry"],
                    "id": p.get("id"), "open": True})
    return out


def me_view() -> Dict[str, Any]:
    if ACTIVE["uid"] == OWNER:
        return {"id": OWNER, "username": "owner", "role": "owner", "live_approved": True, "live_risk_accepted": True,
                "terms_version": ACC.terms_version, "created": None, "needs_terms": False}
    u = ACC.get(ACTIVE["uid"])
    return ACC.public(u) if u else {}


def balance_view() -> Dict[str, Any]:
    a = st["account"]
    return {"linked": linked(), "status": a.get("status", "not linked"), "cash": a.get("cash"),
            "buying_power": a.get("buying_power"), "portfolio_value": a.get("portfolio_value"),
            "age": round(time.time() - a["ts"], 1) if a.get("ts") else None,
            "error": a.get("error", ""), "fields": a.get("fields", [])}


def track_summary() -> Dict[str, Any]:
    r = st["rounds"]
    th, tt = strat.track_record(r, "terry")
    mh, mt = strat.track_record(r, "mom")
    return {"terry": [th, tt], "winston": [mh, mt], "up_share": strat.recent_up_share(r),
            "last": [x["outcome"] for x in r[-8:]]}


def static_rev() -> str:
    """Changes only when the controls schema or the preset list changes, so the dashboard can cache them."""
    blob = json.dumps([SCHEMA_JSON, PRESET_LIST, st["my_presets"], st["shared_presets"], ACTIVE["uid"] == OWNER],
                      sort_keys=True, default=str)
    return hashlib.md5(blob.encode()).hexdigest()[:10]


def build_state(since: Optional[int] = None, have_rev: str = "") -> Dict[str, Any]:
    now = time.time()
    ws = st["window_start"] or window_of(now)
    left = max(0.0, WINDOW - (now - ws))
    open_price, btc = st["window_open"], btc_adj()
    q = st["last_quote"] or {}
    ok, why = live_ready()
    mode = "live" if cfg["live_trading"] else "paper"
    floor = ws - WINDOW
    full = since is None or since < floor
    lo = floor if full else since + 1
    up, dn = q.get("up"), q.get("down")
    tot = (up + dn) if up is not None and dn is not None else None
    n_win = st["win_trades"].get(ws, 0)
    sk = streak_info(mode)
    rev = static_rev()
    out = {
        "name": BOT_NAME, "version": "11.1", "server_time": now, "server_time_ms": int(now * 1000), "mode": mode,
        "btc_price": btc, "btc_raw": st["btc"], "basis": round(st["basis"], 2), "window_start": ws, "window_end": ws + WINDOW,
        "window_start_ms": ws * 1000, "window_end_ms": (ws + WINDOW) * 1000, "seconds_left": round(left, 3),
        "window_open": open_price, "open_source": st["open_source"], "partial": st["partial"],
        "delta_pct": round(st["last_move"], 4),
        "delta_usd": round(btc - open_price, 2) if btc and open_price else 0.0,
        "feed": {"source": st["feed_source"], "age": round(now - st["btc_ts"], 1) if st["btc_ts"] else None,
                 "latency_ms": round(st["latency_ms"]) if st["latency_ms"] is not None else None,
                 "polymarket_ws": st["pm_status"]},
        "prices": {"up": up, "down": dn, "source": q.get("source", "none"), "age": q.get("age"),
                   "up_bid": q.get("up_bid"), "up_ask": q.get("up_ask"),
                   "down_bid": q.get("down_bid"), "down_ask": q.get("down_ask"),
                   "norm_up": round(up / tot * 100, 1) if tot else None,
                   "norm_down": round(dn / tot * 100, 1) if tot else None},
        "odds_diag": {"ws_reason": st["ws_reason"], "ws_status": st["pm_status"], "subscribed": len(st["pm_sub"]),
                      "books": len(st["books"]), "rejects_this_round": dict(st["ws_rej"]),
                      "sources_this_round": dict(st["src_count"])},
        "signal": st["signal"], "track": track_summary(), "gates": st["gates"], "eval": st["eval"],
        "terry": {"enabled": bool(os.environ.get("TERRY_API_KEY", "").strip()), "status": st["terry_status"]},
        "polymarket": {"status": st["gamma_status"], "live": st["clob_status"], "ws": st["pm_status"]},
        "position": position_view(),
        "scoreboard": scoreboard(mode),
        "thinking": st["now_thinking"],
        "chat": sorted(st["chat"][-60:] + st["chat_shared"][-30:], key=lambda m: m["ts"])[-60:],
        "recent_trades": list(reversed(st["trades"][-30:])),
        "markers": markers_view(floor),
        "history_full": full,
        "history": [[p[0], p[1] + st["basis"]] for p in st["history"] if p[0] >= lo],
        "odds_history": [p for p in st["odds_hist"] if p[0] >= lo],
        "config": cfg, "config_version": cfg_meta["version"], "static_rev": rev,
        "live": {"enabled": cfg["live_trading"], "ready": ok, "reason": why, "error": st["live_error"],
                 "pnl_today": round(live_pnl_today(), 2), "slug": live_slug(),
                 "loss_budget_left": round(loss_budget_left(), 2)},
        "balance": balance_view(),
        "risk": {"trades_this_window": n_win, "max_trades_per_window": cfg["max_trades_per_window"],
                 "cooldown_left": round(max(0.0, cfg["reentry_cooldown_sec"] - (now - st["last_exit_ts"])), 1),
                 "loss_streak": st["loss_streak"], "pause_left": round(max(0.0, st["pause_until"] - now), 1),
                 "streak": sk, "last10": sk["last10"]},
        "logs": sorted(st["logs"][:30] + st["logs_shared"][:30], reverse=True)[:30],
        "lab": {"status": st["lab_status"], "running": st["lab_running"]},
        "me": me_view(), "prefs": st["prefs"], "shadow": shadow_view(),
    }
    if have_rev != rev:  # first load, or the schema / presets changed
        out["schema"], out["preset_keys"] = SCHEMA_JSON, PRESET_KEYS
        built_in = PRESET_LIST if ACTIVE["uid"] == OWNER else [
            {**p, "label": "Owner's settings", "blurb": "The owner's own settings."} if p["id"] == "mine" else p
            for p in PRESET_LIST]
        owner = ACTIVE["uid"] == OWNER
        out["presets"] = (built_in + [{**p, "shared": True, "can_unshare": owner} for p in st["shared_presets"]]
                          + [{**p, "custom": True, "can_share": owner} for p in st["my_presets"]])
    return out


@app.get("/")
async def index():
    return FileResponse(BASE_DIR / "index.html", headers={"Cache-Control": "no-cache, must-revalidate"})  # always fetch the latest page after an update


@app.get("/export")
async def export_data(x_admin_token: str = Header(default="")):
    """One zip with the recorded ticks, trade events and saved state, for backtesting and review."""
    require_auth(x_admin_token)
    files = [TICK_FILE, TICK_FILE.with_suffix(".jsonl.1"), EVENT_FILE, STATE_FILE,
             *(DATA_DIR / n for n in ("edges.json", "web.json", "speed.json", "snapk.json")),  # the live rule tests
             *sorted(DATA_DIR.glob("webticks-*.jsonl*")), *sorted(DATA_DIR.glob("oldticks-*.jsonl.gz"))]

    def build() -> bytes:
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
            for p in files:
                try:
                    z.write(p, p.name, zipfile.ZIP_STORED if p.suffix == ".gz" else zipfile.ZIP_DEFLATED)
                except FileNotFoundError:  # rotated or zipped while we were reading
                    continue
        return buf.getvalue()
    return Response(await asyncio.to_thread(build), media_type="application/zip",  # off the main loop: bets keep running
                    headers={"Content-Disposition": "attachment; filename=winston-data.zip"})


@app.get("/community")
async def community_report(x_admin_token: str = Header(default="")):
    """Owner only: the Community report (everyone else's accounts), separate from the owner's Lab report."""
    require_auth(x_admin_token)
    try:
        rep_ = json.loads(COMMUNITY_FILE.read_text())
    except Exception:  # noqa: BLE001
        rep_ = None
    return {"status": st["community_status"], "running": st["community_running"], "report": rep_}


@app.post("/community/run")
async def community_run(x_admin_token: str = Header(default="")):
    require_auth(x_admin_token)
    if st["community_running"] or st["lab_running"]:
        return {"status": "already running"}
    asyncio.create_task(run_community())
    return {"status": "started"}


@app.get("/export/community")
async def export_community(x_admin_token: str = Header(default="")):
    """Owner only: other accounts' settings, trades and events in one zip. No passwords, emails or exchange keys
    (users.json is never included); people appear by username only."""
    require_auth(x_admin_token)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("usernames.json", json.dumps({u["id"]: u["username"] for u in ACC.users()}, indent=1))
        for u in ACC.users():
            p = user_file(u["id"])
            if p.exists():
                z.write(p, f"accounts/{u['username']}.json")
        for p in (COMMUNITY_EVENTS, COMMUNITY_FILE):
            if p.exists():
                z.write(p, p.name)
    return Response(buf.getvalue(), media_type="application/zip",
                    headers={"Content-Disposition": "attachment; filename=winston-community.zip"})


@app.get("/health")
async def health():
    return {"ok": True, "name": BOT_NAME, "version": "11.0", "feed": st["feed_source"], "pm_ws": st["pm_status"],
            "odds_source": (st["last_quote"] or {}).get("source"), "ws_reason": st["ws_reason"],
            "mode": "live" if cfg["live_trading"] else "paper"}


@app.get("/state")
@per_user
async def get_state(since: Optional[int] = None, rev: str = "", x_admin_token: str = Header(default="")):
    return build_state(since, rev)


@app.get("/debug/alignment")
async def debug_alignment(gamma: bool = True, x_admin_token: str = Header(default="")):
    """One call that shows whether Winston's target / price / odds line up with Polymarket, and why not.
    The dashboard shows the same data under the gear icon (Run alignment check)."""
    require_auth(x_admin_token)
    now = time.time()
    ws = st["window_start"] or window_of(now)
    slug = f"btc-updown-5m-{ws}"
    q, t = st["last_quote"] or {}, st["terry"]
    ptb = None
    if t and terry_matches(t, WINDOW - (now - ws)):
        try:
            ptb = float(t["item"].get("price_to_beat"))
        except (TypeError, ValueError):
            ptb = None
    adj = btc_adj()
    tok = (st["gamma"].get(slug) or {}).get("tokens") or {}
    out = {
        "window": {"slug": slug, "seconds_left": round(WINDOW - (now - ws), 1)},
        "target": {"used": st["window_open"], "source": st["open_source"], "terry_price_to_beat": ptb,
                   "polymarket_price_to_beat": (st["gamma"].get(f"btc-updown-5m-{st['window_start']}") or {}).get("ptb"),
                   "recent_basis": [round(b, 2) for b in st["pm_basis"]], "live_feed_check": feed_check() or "ok",
                   "used_minus_terry": None if ptb is None or st["window_open"] is None else round(st["window_open"] - ptb, 2)},
        "btc": {"coinbase_raw": st["btc"], "basis": round(st["basis"], 2), "shown_on_chart": adj,
                "gap_usd": None if adj is None or st["window_open"] is None else round(adj - st["window_open"], 2),
                "feed": st["feed_source"], "age": round(now - st["btc_ts"], 1) if st["btc_ts"] else None},
        "odds": {"source": q.get("source"), "age": q.get("age"), "up": q.get("up"), "down": q.get("down"),
                 "up_bid": q.get("up_bid"), "up_ask": q.get("up_ask"), "down_bid": q.get("down_bid"),
                 "down_ask": q.get("down_ask"), "why_stream_not_used": st["ws_reason"],
                 "stream_status": st["pm_status"], "seconds_since_stream_msg": round(now - st["pm_last_msg"], 1),
                 "tokens_cached_for_window": bool(tok), "tokens_subscribed": len(st["pm_sub"]),
                 "books_known": len(st["books"]), "book_rejects_this_round": dict(st["ws_rej"]),
                 "sources_this_round": dict(st["src_count"])},
        "statuses": {"gamma": st["gamma_status"], "clob_rest": st["clob_status"], "terry": st["terry_status"]},
        "note": ("If target.source is not 'terrycalls price-to-beat', the target is Coinbase's price at the round "
                 "open, which can differ from Polymarket's own target by tens of dollars."),
    }
    if gamma:
        out["gamma_probe"] = await asyncio.to_thread(probe_gamma, slug)
    return out


@app.post("/config")
@per_user
async def update_config(update: ConfigUpdate, x_admin_token: str = Header(default="")):
    data = dump(update)
    confirm = data.pop("confirm_live", None)
    try:  # check every value first, so a bad one can't leave half the change applied
        for key, value in data.items():
            if key != "live_trading":
                clean_value(key, value)
    except (ValueError, TypeError) as e:
        raise HTTPException(status_code=400, detail=str(e))
    try:
        for key, value in data.items():
            if key == "live_trading":
                if value:
                    if confirm != "GO LIVE":
                        raise ValueError("Live mode needs the confirmation. Use the GO LIVE button.")
                    if LIVE_LOCK:
                        raise ValueError(LIVE_LOCK)
                    ok, why = live_ready()
                    if not ok:
                        raise ValueError(f"Live mode isn't ready: {why}.")
                    if live_pnl_today() <= -cfg["max_daily_loss"]:
                        raise ValueError("Today's live loss limit is already hit. Try again tomorrow or raise it.")
                    set_cfg(key, True)
                    st["live_error"] = ""
                    st["acct_evt"].set()
                    add_log("*** LIVE TRADING ENABLED: REAL MONEY ***")
                    log_event("live_on", stake=cfg["stake_usd"], cap=cfg["max_live_stake"], limit=cfg["max_daily_loss"])
                    think("golive", "🔴 Live mode is ON. From here I'm placing real orders.", "go")
                else:
                    set_cfg(key, False)
                    add_log("Live trading switched OFF (paper mode).")
                    log_event("live_off")
                    think("gopaper", "Back to paper mode. No real orders from me.", "info")
            else:
                set_cfg(key, value)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    save_state()
    log_event("config", changed=data)
    return {"status": "success", "config": cfg, "config_version": cfg_meta["version"],
            "live_trading": cfg["live_trading"]}


class PresetSave(BaseModel):
    name: str


class PresetDelete(BaseModel):
    id: str


@app.post("/presets/save")
@per_user
async def save_preset(body: PresetSave, x_admin_token: str = Header(default="")):
    name = " ".join(body.name.split())[:24]
    if not name:
        raise HTTPException(status_code=400, detail="Give the preset a name first.")
    keys = list(PRESET_KEYS) + ["stake_usd"]
    values = {k: cfg[k] for k in keys if k in cfg}
    pid = "my-" + "".join(ch for ch in name.lower() if ch.isalnum())[:16]
    lst = [p for p in st["my_presets"] if p["id"] != pid]  # same name = overwrite
    if len(lst) >= 30:
        raise HTTPException(status_code=400, detail="You have 30 saved presets. Delete one first.")
    lst.append({"id": pid, "label": name, "blurb": "Saved by you. Includes your stake.", "values": values})
    st["my_presets"] = lst
    save_state()
    add_log(f"Saved preset '{name}'.")
    return {"status": "success", "id": pid}


def preset_blurb(v: Dict[str, Any]) -> str:
    """A one-line description built from the preset's own numbers."""
    bits = []
    if v.get("take_profit") is not None:
        bits.append(f"take profit {round(v['take_profit'] * 100)} pts")
    if v.get("rev_exit_pct"):
        bits.append(f"quick exit {v['rev_exit_pct']:g}% in {int(v.get('rev_window_sec', 3))}s")
    if v.get("stop_loss") is not None:
        bits.append(f"stop {v['stop_loss'] * 100:g} pts")
    if v.get("entry_min_sec") is not None and v.get("entry_max_sec") is not None:
        bits.append(f"enters {int(v['entry_min_sec'])}-{int(v['entry_max_sec'])}s")
    if v.get("min_entry_price") is not None and v.get("max_entry_price") is not None:
        bits.append(f"at {round(v['min_entry_price'] * 100)}-{round(v['max_entry_price'] * 100)}%")
    return ("Shared by the owner: " + ", ".join(bits) + ".")[:160] if bits else "Shared by the owner."


def save_shared() -> None:
    try:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        tmp = SHARED_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps({"presets": st["shared_presets"], "migrated": st.get("shared_migrated", False)}))
        tmp.replace(SHARED_FILE)
    except Exception as e:  # noqa: BLE001
        print(f"Could not save shared presets: {e}", flush=True)


def share_preset(p: Dict[str, Any], label: str) -> Dict[str, Any]:
    """Copy one of the owner's presets for everyone (without the owner's stake)."""
    values = {k: v for k, v in (p.get("values") or {}).items() if k != "stake_usd"}
    label = " ".join(label.split())[:24] or p.get("label", "Shared preset")
    pid = "shared-" + "".join(ch for ch in label.lower() if ch.isalnum())[:16]
    item = {"id": pid, "label": label, "blurb": preset_blurb(values), "values": values}
    st["shared_presets"] = [x for x in st["shared_presets"] if x["id"] != pid] + [item]
    save_shared()
    log_shared(f"Owner shared the preset '{label}' with everyone: {json.dumps(values, default=str)}")
    return item


def load_shared() -> None:
    """Load shared presets; once, share the owner's 'lab settings 1' as 'Lab Pick: Quick Exit' (asked 11/30)."""
    try:
        d = json.loads(SHARED_FILE.read_text()) if SHARED_FILE.exists() else {}
        st["shared_presets"] = [p for p in d.get("presets", []) if isinstance(p, dict) and p.get("values")]
        st["shared_migrated"] = bool(d.get("migrated"))
    except Exception:  # noqa: BLE001
        st["shared_presets"], st["shared_migrated"] = [], False
    if not st["shared_migrated"]:
        src = next((p for p in st["my_presets"] if " ".join(str(p.get("label", "")).lower().split()) == "lab settings 1"), None)
        st["shared_migrated"] = True
        if src:
            share_preset(src, "Lab Pick: Quick Exit")
        else:
            save_shared()


class PresetShare(BaseModel):
    id: str
    name: str = ""


@app.post("/presets/share")
@per_user
async def preset_share(body: PresetShare, x_admin_token: str = Header(default="")):
    if ACTIVE["uid"] != OWNER:
        raise HTTPException(status_code=403, detail="Only the owner can share presets with everyone.")
    src = next((p for p in st["my_presets"] if p["id"] == body.id), None)
    if not src:
        raise HTTPException(status_code=404, detail="That preset wasn't found.")
    item = share_preset(src, body.name or src["label"])
    return {"status": "success", "id": item["id"]}


@app.post("/presets/unshare")
@per_user
async def preset_unshare(body: PresetDelete, x_admin_token: str = Header(default="")):
    if ACTIVE["uid"] != OWNER:
        raise HTTPException(status_code=403, detail="Only the owner can remove shared presets.")
    st["shared_presets"] = [p for p in st["shared_presets"] if p["id"] != body.id]
    save_shared()
    return {"status": "success"}


@app.post("/presets/delete")
@per_user
async def delete_preset(body: PresetDelete, x_admin_token: str = Header(default="")):
    st["my_presets"] = [p for p in st["my_presets"] if p["id"] != body.id]
    save_state()
    return {"status": "success"}


@app.get("/live-check")
@per_user
async def live_check(x_admin_token: str = Header(default="")):
    """Safe read-only check of the live setup: credentials, balance, this round's market on the exchange. Places NO order."""
    out: Dict[str, Any] = {"live_trading": cfg["live_trading"], "sdk_installed": PolymarketUS is not None}
    ok, reason = live_ready()
    out["live_ready"], out["live_ready_reason"] = ok, reason
    ws = st["window_start"] or window_of(time.time())
    try:
        r = await asyncio.to_thread(us_find_route, ws)
        out["market_found"] = True
        out["round"] = {k: r.get(k) for k in ("event", "title", "UP", "DOWN")}
        for side in ("UP", "DOWN"):
            slug, inst = r[side]
            try:
                out[f"{side.lower()}_price_on_us"] = {
                    "buy": await asyncio.to_thread(us_side_px, slug, inst, "buy"),
                    "sell": await asyncio.to_thread(us_side_px, slug, inst, "sell")}
            except Exception as e:  # noqa: BLE001
                out[f"{side.lower()}_price_error"] = describe_exc(e)[:300]
        q = st["last_quote"] or {}
        out["signal_feed_prices"] = {"up_ask": q.get("up_ask"), "down_ask": q.get("down_ask"), "source": q.get("source")}
    except Exception as e:  # noqa: BLE001
        out["market_found"] = False
        out["market_error"] = str(e)[:400]
        out["details"] = st["us_last_miss"]
    try:
        out["account"] = await asyncio.to_thread(fetch_account)
        st["account"] = {**out["account"], "ts": time.time(), "status": "ok", "error": ""}
    except Exception as e:  # noqa: BLE001
        out["account_error"] = describe_exc(e)
    out["live_lock"] = LIVE_LOCK
    out["direction_learned"] = os.environ.get("PM_US_LONG_IS", "").strip().upper() or st["us_long_is"]
    # judge the stake against the most Winston would ever pay (its max entry price), not this second's price:
    # near the end of a round one side sits at 99% and a $1 stake would look too small for no reason
    ref = float(cfg["max_entry_price"])
    stake, limiter = live_stake(ref)
    out["live_stake"] = {"usd": round(stake, 2), "limited_by": limiter, "enough_for_one": stake >= ref + LIVE_SLIPPAGE,
                         "max_price": round(ref + LIVE_SLIPPAGE, 2)}
    return out


@app.get("/lab")
async def lab_report(x_admin_token: str = Header(default="")):
    """The latest lab report (trade analytics + market replays), or its status if none exists yet."""
    require_auth(x_admin_token)
    err = None
    try:
        rep = json.loads(LAB_FILE.read_text())
    except FileNotFoundError:
        rep = None
    except Exception as e:  # noqa: BLE001
        rep, err = None, f"the saved report could not be read ({type(e).__name__}); the next run replaces it"
    us = None
    try:
        u = json.loads(USLAB_FILE.read_text())
        hold_tests = [{k: x.get(k) for k in ("label", "n", "pnl", "fees", "win_rate", "older", "newer", "breakeven_fee")}
                      for x in u.get("tests") or [] if (x.get("v") or {}).get("decide") == "fair"]
        worst = min((x for x in u.get("tests") or [] if not x.get("check")), key=lambda x: x.get("pnl", 0), default=None)
        us = {"generated": u.get("generated"), "hours": u.get("hours"), "rounds": u.get("rounds"),
              "best": (u.get("best") or {}).get("label"), "hold_tests": sorted(hold_tests, key=lambda x: -(x["pnl"] or 0)),
              "worst": None if not worst else {"label": worst["label"], "pnl": worst.get("pnl"), "fees": worst.get("fees")},
              "running": USLAB["running"], "status": USLAB["status"]}
    except Exception:  # noqa: BLE001
        pass
    async with as_user(OWNER):
        hv = {"engine": cfg["engine"], "paper": hold_record(mode="paper"), "live": hold_record()}
    out = {"status": st["lab_status"], "running": st["lab_running"], "report": rep, "error": err, "us": us, "hold": hv}
    return json.loads(json.dumps(out, default=str).replace("NaN", "null").replace("Infinity", "null"))


@app.post("/lab/run")
async def lab_run(x_admin_token: str = Header(default="")):
    require_auth(x_admin_token)
    if st["lab_running"]:
        return {"status": "already running", "note": "The lab is already " + ("waiting its turn." if "waiting" in
                                                                             st["lab_status"] else "running.")}
    queued = LAB_PROC_LOCK.locked()
    asyncio.create_task(run_lab())
    return {"status": "queued" if queued else "started"}


@app.get("/why")
@per_user
async def why(t: int, x_admin_token: str = Header(default="")):
    """The bot's decision at (or just before) second t: what blocked it, with one-tap setting fixes."""
    near = [d for d in st["decisions"] if abs(d["t"] - t) <= 2]
    if not near:
        return {"found": False, "note": "No entry decision was recorded for that second. Winston was probably holding "
                                         "a position, paused, or that round is older than the last 25 minutes."}
    d = min(near, key=lambda x: abs(x["t"] - t))
    keys = {kk for g in d["gates"] if "fix" in g for kk in g["fix"]["set"]}
    return {"found": True, "decision": d, "holding": bool(st["position"]), "cfg": {k: cfg[k] for k in keys}}


class TradeRef(BaseModel):
    id: str


class Prefs(BaseModel):
    view: Optional[str] = None


def _find_trade(tid: str) -> Optional[Dict[str, Any]]:
    return next((dict(t) for t in reversed(st["trades"]) if t.get("id") == tid), None)


@app.get("/trade/story")
async def trade_story(id: str, x_admin_token: str = Header(default="")):
    """One trade, explained: why it entered, what BTC and the odds did while it was held, why it sold, and what
    other exit rules would have done with the exact same entry. Your own trades only."""
    uid = who(x_admin_token)
    async with as_user(uid):  # copy what we need, then do the file reading without holding up the engine
        tr = _find_trade(id)
        pos = st["position"]
        is_open = tr is None and pos is not None and pos.get("id") == id
        c = {**cfg, "live_trading": False}
        buf = list(st["tick_buf"])
    if is_open:
        return {"open": True, "id": id, "note": "This trade is still open. Tap its result dot once it closes to see "
                                                "the whole story."}
    if tr is None or not tr.get("entry") or tr.get("window_start") is None:
        raise HTTPException(status_code=404, detail="That trade isn't in your history any more.")
    ws = int(tr["window_start"])
    story = await asyncio.to_thread(lambda: build_story(tr, c, ticks_between(ws, ws + WINDOW, buf)))
    story["fix"] = fix_view(uid, id)
    return json.loads(json.dumps(story, default=str))


@app.post("/trade/fix")
async def trade_fix(body: TradeRef, x_admin_token: str = Header(default="")):
    """Start 'Test a fix for moments like this' for one of your trades (takes a minute or two)."""
    uid = who(x_admin_token)
    if FIX["running"]:
        if FIX["running"] == uid and FIX["id"] == body.id:
            return {"status": "running"}
        return {"status": "busy", "note": "Another test is running right now. Try again in a minute."}
    if st["lab_running"] or st["community_running"]:
        return {"status": "busy", "note": "The lab is running its regular check right now. Try again in a few minutes."}
    if time.time() - FIX["last"].get(uid, 0) < 15:
        return {"status": "busy", "note": "Give it a few seconds before the next test."}
    async with as_user(uid):
        tr = _find_trade(body.id)
        c = {**cfg, "live_trading": False}
        real = [{k: t.get(k) for k in ("id", "window_start", "opened_at", "closed_at", "side", "entry", "pnl", "reason",
                                       "stake")}
                for t in st["trades"][-600:] if t.get("entry") and "pnl" in t and t.get("window_start") is not None]
        buf = list(st["tick_buf"])
    if tr is None or not tr.get("entry") or tr.get("window_start") is None:
        raise HTTPException(status_code=404, detail="That trade isn't in your history any more.")
    ws = int(tr["window_start"])

    def kind_now() -> Optional[str]:
        W = A.window_from_ticks(ws, ticks_between(ws, ws + WINDOW, buf))
        if W is None:
            return None
        return A.classify(W, round(tr["opened_at"] - ws), round(tr["closed_at"] - ws), tr["side"], float(tr["entry"]),
                          float(tr["pnl"]), str(tr.get("reason", "")))["kind"]
    kind = await asyncio.to_thread(kind_now)
    if not kind:
        return {"status": "error", "note": "This trade's round wasn't recorded second by second, so there's nothing to "
                                           "compare it with."}
    safe = re.sub(r"[^A-Za-z0-9_-]", "", uid)
    FIX_DIR.mkdir(parents=True, exist_ok=True)
    (FIX_DIR / f"{safe}.json").unlink(missing_ok=True)
    keep = ("id", "window_start", "opened_at", "closed_at", "side", "entry", "pnl", "reason", "stake")
    (FIX_DIR / f"{safe}.in.json").write_text(json.dumps(
        {"trade": {k: tr.get(k) for k in keep}, "config": c, "real": real, "kind": kind}, default=str))
    FIX["running"], FIX["id"] = uid, body.id
    asyncio.create_task(run_fix(uid))
    return {"status": "started", "kind": kind}


@app.get("/trade/fix")
async def trade_fix_status(id: str, x_admin_token: str = Header(default="")):
    return fix_view(who(x_admin_token), id)


@app.post("/prefs")
@per_user
async def set_prefs(body: Prefs, x_admin_token: str = Header(default="")):
    """Dashboard preferences for your account (Simple or Pro view)."""
    st["prefs"] = clean_prefs(dump(body), st["prefs"])
    save_state()
    return {"prefs": st["prefs"]}


class USPSettings(BaseModel):
    enabled: Optional[bool] = None
    decide: Optional[str] = None
    entry: Optional[str] = None
    tp: Optional[str] = None
    maker_wait: Optional[float] = None
    improve: Optional[float] = None
    max_gap: Optional[float] = None
    strict: Optional[bool] = None
    cfg: Optional[Dict[str, Optional[float]]] = None
    stake: Optional[float] = None
    use_lab_best: Optional[bool] = None
    use_lab_label: Optional[str] = None
    reset: Optional[bool] = None
    exit_on: Optional[str] = None
    exit_maker_wait: Optional[float] = None
    exit_maker_guard: Optional[bool] = None
    early_stop: Optional[float] = None
    fair_edge: Optional[float] = None
    fair_from: Optional[float] = None
    fair_to: Optional[float] = None
    fair_min: Optional[float] = None
    fair_max: Optional[float] = None
    fair_stop: Optional[float] = None


class HoldSettings(BaseModel):
    enabled: Optional[bool] = None
    stake: Optional[float] = None
    profile: Optional[str] = None
    fee_k: Optional[float] = None
    slip_buffer: Optional[float] = None
    min_ask: Optional[float] = None
    max_ask: Optional[float] = None
    confirm_sec: Optional[float] = None
    terry_veto: Optional[bool] = None
    terry_min_conf: Optional[float] = None


@app.get("/us")
async def us_view(x_admin_token: str = Header(default="")):
    """Owner only: the Polymarket US section (US paper account, live US vs main prices, US lab report)."""
    require_auth(x_admin_token)
    async with as_user(OWNER):  # the owner's settings, never someone else's mid-swap
        return json.loads(json.dumps(usp_view(), default=str))


@app.post("/us/settings")
async def us_settings(body: USPSettings, x_admin_token: str = Header(default="")):
    require_auth(x_admin_token)
    async with as_user(OWNER):
        return usp_apply({k: v for k, v in dump(body).items() if v is not None})


def usp_apply(raw: Dict[str, Any]) -> Dict[str, Any]:
    applied = None
    if raw.get("use_lab_best") or raw.get("use_lab_label"):
        try:
            rep_ = json.loads(USLAB_FILE.read_text())
        except Exception:  # noqa: BLE001
            rep_ = {}
        if raw.get("use_lab_label"):  # one named test from the report (falls back to the code's list of tests)
            lab = raw["use_lab_label"].strip()
            pick = next(({"label": x["label"], "v": x["v"]} for x in rep_.get("tests") or [] if x.get("label") == lab), None) \
                or next(({"label": lb, "v": v} for lb, v in uslab.VARIANTS if lb == lab), None)
            if not pick or pick["v"].get("venue") == "main":
                raise HTTPException(status_code=400, detail=f"No US lab test named '{lab}'.")
        else:
            pick = rep_.get("best") or None
        if not pick or not pick.get("v"):
            raise HTTPException(status_code=400, detail="The US lab has no best setup yet.")
        # start from the defaults, not the current style, so nothing from the old setup leaks into the test
        USP["v"] = usp_clean_v(pick["v"], uslab.DEFAULT_V)
        applied = {"label": pick.get("label"), "v": USP["v"]}
    else:
        USP["v"] = usp_clean_v(raw, USP["v"])
    if "enabled" in raw:
        USP["enabled"] = bool(raw["enabled"])
    if raw.get("stake"):
        USP["stake"] = max(1.0, min(5000.0, float(raw["stake"])))
    if raw.get("reset"):
        USP["eng"], USP["ws"], USP["started"] = None, None, int(time.time())
        add_log("[US PAPER] Results reset: starting a fresh test with these settings.")
    elif USP["eng"]:
        USP["eng"].set_cfg({**cfg}, USP["v"], USP["stake"])
    usp_save()
    add_log(f"[US PAPER] Settings: {json.dumps(USP['v'])} stake ${USP['stake'] or cfg['stake_usd']:.0f}"
            f"{'' if USP['enabled'] else ' (paused)'}" + (f" | applied lab test: {applied['label']}" if applied else ""))
    out = json.loads(json.dumps(usp_view(), default=str))
    out["applied"] = applied  # clear confirmation of exactly what the US paper account now runs
    out["saved_ok"] = USP_FILE.exists()
    return out


@app.get("/us/hold")
async def us_hold_view(x_admin_token: str = Header(default="")):
    """Owner only: the live hold-to-the-end engine (settings, stake cap, last decision, live record)."""
    require_auth(x_admin_token)
    async with as_user(OWNER):
        return json.loads(json.dumps(hold_view(), default=str))


@app.post("/us/hold")
async def us_hold_settings(body: HoldSettings, x_admin_token: str = Header(default="")):
    require_auth(x_admin_token)
    raw = {k: v for k, v in dump(body).items() if v is not None}
    if "enabled" in raw:
        HOLD["enabled"] = bool(raw["enabled"])
    if "stake" in raw:
        HOLD["stake"] = max(1.0, min(5000.0, float(raw["stake"])))
    HOLD["v"] = ushold.clean(raw, HOLD["v"])
    hold_save()
    add_log(f"[LIVE HOLD] Settings: {'on' if HOLD['enabled'] else 'OFF (live uses Winston scalps)'}, "
            f"stake ${HOLD['stake']:g}, {json.dumps(HOLD['v'])}")
    async with as_user(OWNER):
        return json.loads(json.dumps(hold_view(), default=str))


class FavSettings(BaseModel):
    enabled: Optional[bool] = None
    reset: Optional[bool] = None


@app.get("/favs")
async def favs_view(x_admin_token: str = Header(default="")):
    """Owner only: the Favorites paper test (pretend waiting orders on pregame favorites on Polymarket US)."""
    require_auth(x_admin_token)
    return json.loads(json.dumps(fav_view(), default=str))


@app.get("/edges")
async def edges_view(x_admin_token: str = Header(default="")):
    """Owner only: the forward paper test of the Dec 29 research rules (edges.py)."""
    require_auth(x_admin_token)
    rows, wrows = EDGES["led"].rows if EDGES["led"] else [], WEB["led"].rows if WEB["led"] else []
    e, w = edges.report(rows), {**web.report(wrows), **snapk.report(SNAPK["led"].rows if SNAPK["led"] else [])}
    return {"report": e, "recent": rows[-50:], "error": EDGES["err"], "web": w, "web_error": WEB["err"],
            "speed": speed.curve(speed.here(SPEED["led"].rows)) if SPEED["led"] else {},
            "reach": speed.reach(SPEED["led"].rows) if SPEED["led"] else {}, "need": edges.NEED,
            "board": [{"rule": k, "name": n, "what": x, "verdict": edges.verdict(s), "n": s.get("n", 0),
                       "won": s["won"] if "won" in s else round(s.get("win_rate", 0) * s.get("n", 0) / 100),
                       "open": s.get("open", 0), "pnl": s.get("pnl", 0.0), "staked": s.get("staked", 0.0)}
                      for k, n, x in EDGE_BOARD for s in [{**e, **w}.get(k, {})]]}


@app.post("/favs/settings")
async def favs_settings(body: FavSettings, x_admin_token: str = Header(default="")):
    require_auth(x_admin_token)
    if body.enabled is not None:
        FAV["enabled"] = bool(body.enabled)
        FAV["eng"].note("Placing new orders: " + ("on" if FAV["enabled"] else "paused"))
    if body.reset:
        FAV["eng"] = favs.Favs({k: FAV["eng"].cfg[k] for k in ("lo", "hi", "stake")})
        FAV["eng"].note("Started a fresh count")
    fav_save()
    return json.loads(json.dumps(fav_view(), default=str))


@app.post("/us/lab/run")
async def us_lab_run(x_admin_token: str = Header(default="")):
    require_auth(x_admin_token)
    if USLAB["running"]:
        return {"status": "busy", "note": "The US lab is already " + ("waiting its turn." if "waiting" in USLAB["status"]
                                                                       else "running.")}
    queued = LAB_PROC_LOCK.locked()
    asyncio.create_task(run_us_lab())
    return {"status": "queued" if queued else "started",
            "note": "The paper lab is running. The US lab starts by itself as soon as it finishes." if queued else ""}


@app.post("/cashout")
@per_user
async def cashout(x_admin_token: str = Header(default="")):
    pos = st["position"]
    if not pos:
        raise HTTPException(status_code=400, detail="No active position to cash out.")
    q = st["last_quote"] or {}
    if q.get(pos["side"].lower()) is None:
        raise HTTPException(status_code=400, detail="No live price available right now.")
    trade = await close_position(fill_px(q, pos["side"], "sell"), "cash out (manual)", raise_on_fail=True)
    if trade is None:
        raise HTTPException(status_code=400, detail="Position was already closed.")
    return {"status": "success", "pnl": round(trade["pnl"], 2), "exit": trade["exit"]}


@app.post("/manual-trade")
@per_user
async def manual_trade(req: ManualTrade, x_admin_token: str = Header(default="")):
    side = norm_side(req.side)
    if side is None:
        raise HTTPException(status_code=400, detail="side must be UP or DOWN.")
    if st["position"] is not None:
        raise HTTPException(status_code=400, detail="You already have an open position. Cash out first.")
    q = st["last_quote"]
    if not q or st["window_open"] is None:
        raise HTTPException(status_code=400, detail="No live price yet. Try again in a moment.")
    if cfg["live_trading"] and q["source"] == "estimated":
        raise HTTPException(status_code=400, detail="No real market price available, so live orders are blocked.")
    if not req.force:  # warn (409) instead of silently allowing a trade the gates would have refused
        ask, warns = fill_px(q, side, "buy"), []
        if ask > cfg["max_entry_price"]:
            warns.append(f"{side} costs {round(ask * 100)}%, above your max entry price of "
                         f"{round(cfg['max_entry_price'] * 100)}%.")
        if ask + cfg["take_profit"] > cfg["max_tp_price"]:
            warns.append(f"At {round(ask * 100)}% the +{round(cfg['take_profit'] * 100)} pt take-profit can't be reached "
                         f"(sell target is capped at {round(cfg['max_tp_price'] * 100)}%).")
        if q["source"] == "estimated":
            warns.append("This price is an ESTIMATE, not a real market price.")
        if warns:
            raise HTTPException(status_code=409, detail=" ".join(warns))
    stake = None if req.stake_usd is None else clean_value("stake_usd", req.stake_usd)
    try:
        pos = await open_position(side, q, manual=True, confidence=None, move_pct=st["last_move"],
                                  stake=stake, why="You told me to buy this one.")
    except Exception as e:  # noqa: BLE001
        raise HTTPException(status_code=400, detail=str(e))
    return {"status": "success", "position": pos}


@app.post("/kill")
@per_user
async def kill(x_admin_token: str = Header(default="")):
    """Emergency stop: pause entries, live OFF, and try to flatten any open position."""
    set_cfg("paused", True)
    set_cfg("live_trading", False)
    log_event("kill")
    add_log("KILL SWITCH: paused, live OFF.")
    pos, q = st["position"], st["last_quote"] or {}
    if pos and q.get(pos["side"].lower()) is not None:
        await close_position(fill_px(q, pos["side"], "sell"), "kill switch")
    save_state()
    return {"status": "success", "position_open": st["position"] is not None}


@app.get("/account")
@per_user
async def account(x_admin_token: str = Header(default="")):
    st["acct_evt"].set()
    return balance_view()


@app.post("/account/link")
@per_user
async def account_link(req: LinkAccount, x_admin_token: str = Header(default="")):
    """Link keys at runtime. They are kept in memory only (lost on restart). For a permanent link,
    set POLYMARKET_KEY_ID / POLYMARKET_SECRET_KEY as Railway variables."""
    if not POLY_SDK:
        raise HTTPException(status_code=400, detail="polymarket-us SDK is not installed on this server.")
    old_creds, old_client = st["creds"], st["client"]
    st["creds"], st["client"] = (req.key_id.strip(), req.secret_key.strip()), None
    try:
        data = await asyncio.to_thread(fetch_account)
    except Exception as e:  # noqa: BLE001
        st["creds"], st["client"] = old_creds, old_client
        raise HTTPException(status_code=400, detail=f"Could not verify those keys: {str(e)[:160]}")
    st["account"] = {**data, "ts": time.time(), "status": "ok", "error": ""}
    if ACTIVE["uid"] != OWNER:
        try:
            ACC.store_keys(ACTIVE["uid"], st["creds"][0], st["creds"][1])  # encrypted at rest
        except acc_mod.AuthError as e:
            log_event("account_link_memory_only", reason=str(e))
    log_event("account_linked", user=user_name(ACTIVE["uid"]))
    return balance_view()


@app.post("/account/unlink")
@per_user
async def account_unlink(x_admin_token: str = Header(default="")):
    st["creds"], st["client"], st["account"] = None, None, {"status": "not linked"}
    if ACTIVE["uid"] != OWNER:
        ACC.clear_keys(ACTIVE["uid"])
    if not creds():
        set_cfg("live_trading", False)
        save_state()
    return balance_view()


# ================================================================ ACCOUNTS API ==
RESERVED_NAMES = {"owner", "admin", "winston", "root", "support"}


class SignUp(BaseModel):
    username: str
    password: str
    email: str = ""
    accept_terms: bool = False
    terms_version: str = ""
    remember: bool = True


class LogIn(BaseModel):
    username: str
    password: str
    remember: bool = True


class Version(BaseModel):
    version: str


class Approve(BaseModel):
    id: str
    approved: bool


class UserId(BaseModel):
    id: str


def auth_fail(e: "acc_mod.AuthError"):
    raise HTTPException(status_code=e.status, detail=str(e))


@app.get("/terms")
async def terms():
    return TERMS


@app.post("/auth/signup")
async def auth_signup(req: SignUp, request: Request):
    if req.username.strip().lower() in RESERVED_NAMES:
        raise HTTPException(status_code=400, detail="That username is reserved. Pick another.")
    try:
        tok, exp, u = await asyncio.to_thread(ACC.signup, req.username, req.password, req.email, req.accept_terms,
                                              req.terms_version, req.remember, client_ip(request))
    except acc_mod.AuthError as e:
        auth_fail(e)
    load_user(u["id"])
    log_shared(f"NEW SIGN-UP: {u['username']} ({u.get('email') or 'no email'}) - {len(ACC.users())} account(s) now.")
    log_event("signup", user=u["username"], uid=u["id"])
    asyncio.create_task(asyncio.to_thread(lambda: print(acc_mod.notify_signup(u, len(ACC.users())), flush=True)))
    return {"token": tok, "expires": exp, "user": ACC.public(u)}


@app.post("/auth/login")
async def auth_login(req: LogIn, request: Request):
    try:
        tok, exp, u = await asyncio.to_thread(ACC.login, req.username, req.password, req.remember, client_ip(request))
    except acc_mod.AuthError as e:
        auth_fail(e)
    if u["id"] not in CTX:
        load_user(u["id"])
    return {"token": tok, "expires": exp, "user": ACC.public(u)}


@app.post("/auth/logout")
async def auth_logout(x_admin_token: str = Header(default="")):
    ACC.logout(x_admin_token)
    return {"status": "ok"}


@app.get("/auth/me")
@per_user
async def auth_me(x_admin_token: str = Header(default="")):
    me = me_view()
    return {"user": me, "terms_current": ACC.terms_version, "needs_terms": me.get("needs_terms", False)}


@app.post("/auth/accept-terms")
@per_user
async def auth_accept_terms(req: Version, request: Request, x_admin_token: str = Header(default="")):
    if ACTIVE["uid"] != OWNER:
        try:
            ACC.accept_terms(ACTIVE["uid"], req.version, client_ip(request))
        except acc_mod.AuthError as e:
            auth_fail(e)
    return {"status": "ok"}


@app.post("/auth/accept-live-risk")
@per_user
async def auth_accept_live(req: Version, x_admin_token: str = Header(default="")):
    if ACTIVE["uid"] != OWNER:
        try:
            ACC.accept_live_risk(ACTIVE["uid"], req.version)
        except acc_mod.AuthError as e:
            auth_fail(e)
        log_event("live_risk_accepted", user=user_name(ACTIVE["uid"]))
    return {"status": "ok"}


def user_row(u: Dict[str, Any]) -> Dict[str, Any]:
    c = CTX.get(u["id"]) or {}
    trades = (c.get("st") or {}).get("trades", [])
    pnl = {m: round(sum(t["pnl"] for t in trades if t.get("mode") == m), 2) for m in ("paper", "live")}
    return {"id": u["id"], "username": u["username"], "email": u.get("email", ""), "created": u.get("created"),
            "last_login": u.get("last_login"), "live_approved": bool(u.get("live_approved")),
            "live_risk_accepted": u.get("live_risk_version") == ACC.live_version, "has_keys": bool(u.get("keys")),
            "mode": "live" if (c.get("cfg") or {}).get("live_trading") else "paper",
            "pnl_paper": pnl["paper"], "pnl_live": pnl["live"], "trades": len(trades)}


@app.get("/owner/users")
async def owner_users(x_admin_token: str = Header(default="")):
    if who(x_admin_token) != OWNER:
        raise HTTPException(status_code=403, detail="Only the owner can see accounts.")
    async with as_user(OWNER):  # everyone else is parked, so their numbers are stable to read
        rows = [user_row(u) for u in sorted(ACC.users(), key=lambda x: x.get("created") or 0, reverse=True)]
    return {"users": rows}


@app.post("/owner/users/approve")
async def owner_approve(req: Approve, x_admin_token: str = Header(default="")):
    if who(x_admin_token) != OWNER:
        raise HTTPException(status_code=403, detail="Only the owner can approve live trading.")
    async with as_user(OWNER):
        try:
            ACC.set_live(req.id, req.approved)
        except acc_mod.AuthError as e:
            auth_fail(e)
        c = CTX.get(req.id)
        if not req.approved and c and c["cfg"].get("live_trading"):
            c["cfg"]["live_trading"] = False  # approval withdrawn: back to paper right away
        log_shared(f"Owner {'approved' if req.approved else 'removed'} live trading for {user_name(req.id)}.")
    return {"status": "ok"}


@app.post("/owner/users/delete")
async def owner_delete(req: UserId, x_admin_token: str = Header(default="")):
    if who(x_admin_token) != OWNER:
        raise HTTPException(status_code=403, detail="Only the owner can remove accounts.")
    async with as_user(OWNER):
        name = user_name(req.id)
        try:
            ACC.delete(req.id)
        except acc_mod.AuthError as e:
            auth_fail(e)
        CTX.pop(req.id, None)
        try:
            user_file(req.id).unlink()
        except FileNotFoundError:
            pass
        log_shared(f"Owner removed the account {name}.")
    return {"status": "ok"}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))