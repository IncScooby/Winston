"""
snapk.py -- the weekend snap-back on Kalshi's 15-minute rounds. PAPER ONLY, nothing here can place an order.

Rule, locked Jan 2 2027 before its second exam and never tuned since:
  Coins BTC, ETH, SOL, XRP, DOGE. Saturday and Sunday (UTC). At a round's start look at the coin's last 15-minute candle:
  it closed beyond the range of the 20 before it, or the last 5 all went the same way -> bet the other way.
  One minute into the round, buy on Kalshi at the real asking price if that is 57c or less. $5 a bet, held to the end.

Replay on Kalshi's own price history, fees included: +6.8c a contract on Dec 2025 - May 2026 (903 bets, t 3.3), which the coin
list and price cap were not chosen on; +5.4c over the whole year (2,826 bets, t 4.5). Weekdays were about zero and run as the control.
t is counted per moment, not per bet: the coins move together.
"""
from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import web

COINS = ("BTC", "ETH", "SOL", "XRP", "DOGE")
CAP, FLOOR, STAKE = 0.57, 0.05, 5.0
WIDE = 0.05
RULES = ("ksnap_wkend", "ksnap_wkday")
ET = ZoneInfo("America/New_York")


def rule_for(ws: int) -> str:
    return RULES[0] if datetime.fromtimestamp(ws, timezone.utc).weekday() >= 5 else RULES[1]


def ticker(coin: str, ws: int) -> str:
    d = datetime.fromtimestamp(ws + 900, ET)
    return f"KX{coin}15M-{d:%y}{d:%b}".upper() + f"{d:%d%H%M}-{d:%M}"


def signal(minutes: Dict[int, Tuple[float, float, float, float]], ws: int, quiet: int = 60) -> Optional[int]:
    """minutes: start second -> (open, high, low, close). +1 buy Up, -1 buy Down, 0 no signal, None when candles are missing.
    quiet: how old the last candle may be; a minute without a trade has no candle, so the last try allows 5 minutes."""
    q = []
    for k in range(21, 0, -1):  # the 21 quarter hours before ws, oldest first
        m = [(t, minutes[t]) for t in range(ws - 900 * k, ws - 900 * (k - 1), 60) if t in minutes]
        if len(m) < 8 or (k == 1 and m[-1][0] < ws - quiet):
            return None
        q.append((max(x[1][1] for x in m), min(x[1][2] for x in m), sum(m[-1][1]) / 4))
    hi, lo, cl = max(x[0] for x in q[:-1]), min(x[1] for x in q[:-1]), [x[2] for x in q]
    if cl[-1] > hi:
        return -1
    if cl[-1] < lo:
        return 1
    d = [int(cl[i] > cl[i - 1]) - int(cl[i] < cl[i - 1]) for i in range(-5, 0)]
    return -d[0] if abs(sum(d)) == 5 else 0


def order(book: Dict[str, Any], side: str) -> Tuple[Optional[float], int, str]:
    """(average price, whole contracts, why not) for $5 through the real book."""
    lv = book.get(side) or []
    if not lv or book["bid"] is None or book["ask"] is None or book["ask"] - book["bid"] > WIDE + 1e-9:
        return None, 0, "no tight book"
    if not FLOOR < lv[0][0] <= CAP + 1e-9:
        return None, 0, f"price {lv[0][0]:.2f} is over the limit" if lv[0][0] > CAP else "price too low"
    n = max(1, int(STAKE / lv[0][0]))
    need, cost = float(n), 0.0
    for p, q in lv:
        x = min(need, q)
        cost, need = cost + x * p, need - x
        if need <= 1e-9:
            return round(cost / n, 4), n, ""
    return None, 0, "book too thin"


def report(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for name in RULES:
        a = [r for r in rows if r["rule"] == name]
        d = [(r["end"], r["pnl"] / r["n"] * 100) for r in a if "pnl" in r]
        n = len(d)
        if not n:
            out[name] = {"n": 0, "open": len(a)}
            continue
        m, g, h = sum(x for _, x in d) / n, {}, n // 2
        for e, x in d:
            g[e] = g.get(e, 0.0) + x - m
        s = math.sqrt(sum(x * x for x in g.values()))
        out[name] = {"n": n, "moments": len(g), "open": len(a) - n, "won": sum(x > 0 for _, x in d), "net_cents": round(m, 2),
                     "t": round(m * n / s, 2) if s else 0.0,
                     "halves": [round(sum(x for _, x in d[:h]) / h, 2) if h else 0.0, round(sum(x for _, x in d[h:]) / (n - h), 2)],
                     "pnl": round(sum(r["pnl"] for r in a if "pnl" in r), 2), "staked": round(sum(r["cost"] for r in a if "pnl" in r), 2)}
    return out


def load(path: Any) -> web.Ledger:
    return web.Ledger(path)
