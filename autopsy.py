"""
autopsy.py -- what happened in one trade, and which moments are "like it".

Pure functions shared by bot.py (the trade story you see when you tap a trade dot) and lab.py (the
"Test a fix for moments like this" replay). Everything works on a recorded round: a dict
{"ws": round start, "target": price to beat, "sec": [300 per-second rows]} where each row is
{"btc", "up", "down", "ub", "ua", "db", "da"} (the same shape lab.py and backtest.py replay).
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional

import strategy as S

WINDOW = S.WINDOW

# Exit-side settings: a change to only these can be replayed on a single trade (same entry, different exit).
EXIT_KEYS = {"stop_loss", "take_profit", "rev_exit_pct", "rev_window_sec", "inval_hold_sec", "inval_buffer_pct",
             "hold_to_settle_price", "force_exit_sec", "trail_pct", "scalp_mode", "min_hold_sec", "max_tp_price",
             "exit_confirm_sec"}
SETTLED = ("settled", "window expired", "round ended")


# ------------------------------------------------------------------ rounds ----
def row_of(r: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """One line of ticks.jsonl -> the fields a replay needs (gap to that row's own target), or None if unusable."""
    if r.get("partial") or r.get("src") in (None, "estimated") or r.get("up") is None or not r.get("target"):
        return None
    if r.get("btc") is None or r.get("ws") is None:
        return None
    return {"gap": r["btc"] + (r.get("basis") or 0) - r["target"], "up": r["up"], "down": r["down"],
            "ub": r.get("ub"), "ua": r.get("ua"), "db": r.get("db"), "da": r.get("da")}


def build_window(ws: int, rows: Dict[int, Dict[str, Any]], target: float, min_rows: int = 240,
                 need_open: bool = True) -> Optional[Dict[str, Any]]:
    """Rows keyed by second-in-round -> a replayable round. Each row's gap is re-based on the round's FINAL target
    (Terry's price-to-beat can replace the feed's open price a few seconds in). Small gaps are forward-filled."""
    if not rows or len(rows) < min_rows or (need_open and min(rows) > 10):
        return None
    for row in rows.values():
        if "gap" in row:
            row["btc"] = row.pop("gap") + target
    sec: List[Optional[Dict[str, Any]]] = []
    last = None
    for i in range(WINDOW):
        last = rows.get(i, last)
        sec.append(last)
    if need_open and sec[0] is None:
        return None
    return {"ws": ws, "target": target, "sec": sec}


def window_from_ticks(ws: int, ticks: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """Raw tick lines (any order, any rounds) -> the round starting at ws, even if only part of it was recorded."""
    rows: Dict[int, Dict[str, Any]] = {}
    target = None
    for r in ticks:
        if r.get("ws") != ws:
            continue
        i = int(r["ts"] - ws)
        row = row_of(r)
        if row is None or not 0 <= i < WINDOW:
            continue
        rows[i] = row
        target = r["target"]
    return build_window(ws, rows, target, min_rows=1, need_open=False) if target else None


# -------------------------------------------------------------------- replay ----
def _quote(r: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    if S.valid_book(r.get("ub"), r.get("ua"), r.get("db"), r.get("da"), 0.08):
        return {"up": r["up"], "down": r["down"], "up_bid": r["ub"], "up_ask": r["ua"], "down_bid": r["db"],
                "down_ask": r["da"], "source": "sim"}
    if r.get("up") is not None:  # no usable book: exits still run on the midpoint (same as backtest.simulate)
        return {"up": r["up"], "down": r["down"], "source": "sim"}
    return None


def replay_hold(cfg: Dict[str, Any], W: Dict[str, Any], t_in: int, side: str, entry: float,
                stake: Optional[float] = None) -> Dict[str, Any]:
    """Hold ONE position bought at second t_in for `entry` through the recorded round, using cfg's exit rules
    (strategy.exit_reason, the same code the bot runs). Returns where and why it would have been sold."""
    sec, ws, target = W["sec"], W["ws"], W["target"]
    stake = float(stake or cfg.get("stake_usd") or 10.0)
    entry = float(entry)
    pos = {"side": side, "entry": entry, "shares": stake / entry, "stake": stake, "opened_at": ws + t_in,
           "peak": entry, "inval_since": None}
    fee = stake * float(cfg.get("fee_pct", 0) or 0) / 100.0
    prices = [s["btc"] for s in sec[:t_in + 1] if s]

    def done(t: int, px: float, reason: str) -> Dict[str, Any]:
        return {"t_out": t, "exit": round(px, 4), "reason": reason, "pnl": round(pos["shares"] * (px - entry) - fee, 2)}

    for t in range(t_in + 1, WINDOW):
        r = sec[t]
        if r is None:
            continue
        prices.append(r["btc"])
        q = _quote(r)
        if q is None:
            continue
        move = (r["btc"] - target) / target * 100
        reason, _ = S.exit_reason(cfg, pos, q, t, move, ws + t, True, prices[-12:])
        if reason:
            return done(t, S.fill_px(q, side, "sell"), reason)
    last = next((s for s in reversed(sec) if s), None)
    if last is None:
        return done(WINDOW, entry, "no data")
    won = (side == "UP") == (last["btc"] >= target)
    return done(WINDOW, 1.0 if won else 0.0, "round ended " + ("(won)" if won else "(lost)"))


# ------------------------------------------------------------------ classify ----
KINDS = {
    "slow slide": ("A slow slide",
                   "BTC drifted against the trade over several seconds. Each step was small, so the quick exit "
                   "(which watches for a fast move) didn't fire, and the regular stop sold it late."),
    "sudden drop": ("A sudden drop",
                    "BTC jumped against the trade within a couple of seconds. The odds fell faster than any exit "
                    "rule could sell."),
    "gave back a gain": ("Was winning, then turned",
                         "The trade was ahead first, then BTC turned around and it ended as a loss."),
    "odds fell on their own": ("Odds fell, BTC didn't",
                               "BTC barely moved, but other traders pushed the price of this side down anyway."),
    "ended on the wrong side": ("Ended on the wrong side",
                                "The trade was still open when the round ended, and BTC finished on the wrong side "
                                "of the price to beat, so it paid nothing."),
    "clean win": ("A clean win", "BTC kept moving the trade's way and Winston sold for a profit."),
    "won at the end": ("Won at the round end", "The trade was held to the end of the round and BTC finished on its "
                                               "side, so it paid the full $1 per contract."),
}


def _bid(r: Dict[str, Any], side: str) -> Optional[float]:
    q = _quote(r)
    return S.fill_px(q, side, "sell") if q else None


def classify(W: Dict[str, Any], t_in: int, t_out: int, side: str, entry: float, pnl: float,
             reason: str = "") -> Dict[str, Any]:
    """Name the pattern of one trade from what BTC and its odds did while it was held."""
    sec = W["sec"]
    sgn = 1 if side == "UP" else -1
    span = [(t, sec[t]) for t in range(max(0, t_in), min(int(t_out), WINDOW - 1) + 1) if sec[t]]
    out: Dict[str, Any] = {"kind": None, "recorded": bool(span)}
    if not span:
        return out
    b0 = span[0][1]["btc"]
    fav = [(s["btc"] - b0) / b0 * 100 * sgn for _, s in span]  # % in the trade's favour since the entry
    i_worst = min(range(len(fav)), key=fav.__getitem__)
    against = max(0.0, -fav[i_worst])
    best = max(0.0, max(fav))
    drop2 = max([fav[i - k] - fav[i] for i in range(1, len(fav)) for k in (1, 2) if i - k >= 0] or [0.0])
    bids = [b for b in (_bid(s, side) for _, s in span) if b is not None]
    peak_bid = max(bids) if bids else entry
    low_bid = min(bids) if bids else entry
    settled = str(reason).startswith(SETTLED)
    if pnl > 0:
        kind = "won at the end" if settled else "clean win"
    elif settled:
        kind = "ended on the wrong side"
    elif peak_bid - entry >= 0.03:
        kind = "gave back a gain"
    elif against < 0.01:
        kind = "odds fell on their own"
    elif drop2 >= 0.5 * against:
        kind = "sudden drop"
    else:
        kind = "slow slide"
    usd = b0 / 100.0
    out.update({"kind": kind, "title": KINDS[kind][0], "text": KINDS[kind][1],
                "against_pct": round(against, 4), "against_usd": round(against * usd, 2),
                "against_sec": span[i_worst][0] - span[0][0], "best_usd": round(best * usd, 2),
                "drop2_pct": round(drop2, 4), "drop2_usd": round(drop2 * usd, 2),
                "peak_bid": round(peak_bid, 3), "low_bid": round(low_bid, 3), "btc_entry": round(b0, 2)})
    return out


# ---------------------------------------------------------------- candidates ----
def _r(x: float, n: int = 3) -> float:
    return round(x + 0.0, n)


def candidates(kind: Optional[str], cfg: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Small, plain changes worth testing for a pattern. Each is {"label", "change", "exit_only"}."""
    sl, tp = float(cfg["stop_loss"]), float(cfg["take_profit"])
    rev = float(cfg.get("rev_exit_pct") or 0.0)
    out: List[Dict[str, Any]] = []

    def add(label: str, change: Dict[str, Any]) -> None:
        change = {k: v for k, v in change.items() if cfg.get(k) != v}
        if not change or any(c["change"] == change for c in out):
            return
        out.append({"label": label, "change": change, "exit_only": set(change) <= EXIT_KEYS})

    pts = lambda x: f"{round(x * 100):g}"  # noqa: E731
    if kind == "slow slide":
        add("Quick exit watches 5 seconds", {"rev_exit_pct": max(rev, 0.02), "rev_window_sec": 5})
        add("Quick exit 0.03% over 8 seconds", {"rev_exit_pct": 0.03, "rev_window_sec": 8})
        if sl - 0.01 >= 0.02:
            add(f"Stop {pts(sl - 0.01)} pts instead of {pts(sl)}", {"stop_loss": _r(sl - 0.01)})
        if sl - 0.02 >= 0.02:
            add(f"Stop {pts(sl - 0.02)} pts instead of {pts(sl)}", {"stop_loss": _r(sl - 0.02)})
        add("Sell 1 second after BTC crosses the target", {"inval_hold_sec": 1.0})
        add("Sell as soon as BTC crosses the target", {"inval_hold_sec": 0.0, "inval_buffer_pct": 0.0})
    elif kind == "sudden drop":
        add("Quick exit 0.015% in 2 seconds", {"rev_exit_pct": 0.015, "rev_window_sec": 2})
        add("Quick exit 0.015% in 1 second", {"rev_exit_pct": 0.015, "rev_window_sec": 1})
        add("Quick exit 0.02% in 1 second", {"rev_exit_pct": 0.02, "rev_window_sec": 1})
        add("Skip trading when BTC is very jumpy", {"max_vol_5m": 0.16})
        add("Skip trading when BTC is jumpy", {"max_vol_5m": 0.13})
        if cfg["max_entry_price"] - 0.05 > cfg["min_entry_price"]:
            add(f"Pay at most {pts(cfg['max_entry_price'] - 0.05)}%",
                {"max_entry_price": _r(cfg["max_entry_price"] - 0.05, 2)})
    elif kind == "gave back a gain":
        if tp - 0.02 >= 0.02:
            add(f"Take profit at {pts(tp - 0.02)} pts instead of {pts(tp)}", {"take_profit": _r(tp - 0.02)})
        if tp - 0.04 >= 0.02:
            add(f"Take profit at {pts(tp - 0.04)} pts instead of {pts(tp)}", {"take_profit": _r(tp - 0.04)})
        add("Quick exit 0.02% in 2 seconds", {"rev_exit_pct": 0.02, "rev_window_sec": 2})
        add("Quick exit watches 5 seconds", {"rev_exit_pct": max(rev, 0.02), "rev_window_sec": 5})
        add("Sell 1 second after BTC crosses the target", {"inval_hold_sec": 1.0})
    elif kind == "odds fell on their own":
        if sl - 0.01 >= 0.02:
            add(f"Stop {pts(sl - 0.01)} pts instead of {pts(sl)}", {"stop_loss": _r(sl - 0.01)})
        if sl - 0.02 >= 0.02:
            add(f"Stop {pts(sl - 0.02)} pts instead of {pts(sl)}", {"stop_loss": _r(sl - 0.02)})
        add(f"Need a {pts(min(0.9, cfg['min_win_prob'] + 0.04))}% win chance",
            {"min_win_prob": _r(min(0.9, cfg["min_win_prob"] + 0.04), 2)})
        if cfg["max_entry_price"] - 0.05 > cfg["min_entry_price"]:
            add(f"Pay at most {pts(cfg['max_entry_price'] - 0.05)}%",
                {"max_entry_price": _r(cfg["max_entry_price"] - 0.05, 2)})
    elif kind == "ended on the wrong side":
        add("Never ride a trade to the end", {"hold_to_settle_price": 1.0})
        add("Close everything 60s before the end", {"force_exit_sec": min(int(cfg["force_exit_sec"]), 240)})
        add("Close everything 100s before the end", {"force_exit_sec": min(int(cfg["force_exit_sec"]), 200)})
        if sl - 0.01 >= 0.02:
            add(f"Stop {pts(sl - 0.01)} pts instead of {pts(sl)}", {"stop_loss": _r(sl - 0.01)})
    elif kind in ("clean win", "won at the end"):
        add(f"Take profit at {pts(tp + 0.02)} pts instead of {pts(tp)}", {"take_profit": _r(tp + 0.02)})
        add(f"Take profit at {pts(tp + 0.04)} pts instead of {pts(tp)}", {"take_profit": _r(tp + 0.04)})
        if tp - 0.02 >= 0.02:
            add(f"Take profit at {pts(tp - 0.02)} pts instead of {pts(tp)}", {"take_profit": _r(tp - 0.02)})
        add("2 trades per round", {"max_trades_per_window": max(2, int(cfg["max_trades_per_window"]))})
    return out[:6]
