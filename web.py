"""
web.py -- the "spider web": the gap idea on more rounds and more venues. PAPER ONLY, nothing here can place an order.

Rules were fixed on Dec 30 2026 BEFORE any of these trades happened. Don't tune them on the results.

  us15 / us1h   the gap3 rule on Polymarket US's 15-minute and 1-hour rounds: main Polymarket 3+ pts above the US ask for 3 s.
  kal5 / kal15  the same, buying on Kalshi's 5- and 15-minute rounds.
  arb5s / arb15s  (Dec 30, replaces arb5 / arb15) Up on one of Polymarket US / Kalshi plus Down on the other, when both together cost 99c or less after fees.
                Both settle on the same number (60-second BRTI averages), so one side always pays $1. The risk is the fill:
                the second leg can move first. Both books are read at the same moment (the US book is copied when Kalshi's
                arrives); a lock seen once is filled on the next pair of books, about a second later, at whatever it costs.

Main Polymarket settles on Chainlink's 60-second average, not BRTI: close, but not the same number.
Fees per contract: Polymarket US 0.0695 p(1-p) (API rate), Kalshi 0.07 p(1-p) rounded up to the cent per order.
"""
from __future__ import annotations

import json
import math
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import edges

FRAMES = {"5m": 300, "15m": 900, "1h": 3600}
GAP = 0.03
ARB_MAX = 0.99
STAKE = 5.0
KAL_SERIES = {"5m": "KXBTC5M", "15m": "KXBTC15M"}
GAP_RULES = {"us15": ("us", "15m"), "us1h": ("us", "1h"), "kal5": ("kal", "5m"), "kal15": ("kal", "15m")}
ARB_RULES: Dict[str, str] = {}
# Dec 31: arb5s and arb15s stopped. 201 pairs, -$71.52, -4.0c and -2.3c a pair (t -14 and -5): the cheap side is gone before
# the second order lands. arb5 / arb15, the first try, compared a live US price with a Kalshi book up to 3 s old, so its cheap pairs weren't real
ET = ZoneInfo("America/New_York")


def kal_ticker(frame: str, ws: int) -> str:
    """Kalshi names a round by its New York closing time: KXBTC15M-26DEC300130-30."""
    d = datetime.fromtimestamp(ws + FRAMES[frame], ET)
    return f"{KAL_SERIES[frame]}-{d:%y}{d:%b}".upper() + f"{d:%d%H%M}-{d:%M}"


def kal_book(d: Dict[str, Any]) -> Dict[str, Any]:
    """Kalshi lists resting Yes bids and No bids. Buying Yes takes the No bids at 1 - price, and the other way round."""
    b = d.get("orderbook_fp") or d.get("orderbook") or {}
    lv = lambda k: sorted(((float(p), float(q)) for p, q in b.get(k) or [] if float(q) > 0), reverse=True)  # noqa: E731
    yes, no = lv("yes_dollars"), lv("no_dollars")
    return {"bid": yes[0][0] if yes else None, "ask": round(1 - no[0][0], 4) if no else None,
            "UP": [(round(1 - p, 4), q) for p, q in no], "DOWN": [(round(1 - p, 4), q) for p, q in yes]}


def fee(venue: str, px: float, n: float) -> float:
    """Dollars for a whole order."""
    if venue == "kal":
        return math.ceil(round(0.07 * n * px * (1 - px) * 100, 6)) / 100
    return 0.0695 * n * px * (1 - px)


class Gap(edges.GapRule):
    """The gap3 rule with its time window stretched to the round's length (10 s in, until 20 s before the end)."""

    def __init__(self, frame: str):
        super().__init__(GAP)
        self.t_to = FRAMES[frame] - 20


def pair_cost(us: Dict[str, Any], kal: Dict[str, Any], n: float = 10.0) -> Optional[Tuple[float, str, str]]:
    """Cheapest all-in cost of $1 for sure: (cost per contract after fees, where to buy Up, where to buy Down)."""
    out = []
    for up_at, u, dn_at, d in (("us", us, "kal", kal), ("kal", kal, "us", us)):
        if u["UP"] and d["DOWN"]:
            a, b = u["UP"][0][0], d["DOWN"][0][0]
            out.append((round(a + b + (fee(up_at, a, n) + fee(dn_at, b, n)) / n, 4), up_at, dn_at))
    return min(out) if out else None


class Arb:
    """A lock at ARB_MAX or less in one pair of same-moment books is filled on the next pair, whatever it costs then."""

    def __init__(self) -> None:
        self.ws, self.stamp, self.due, self.done = None, None, None, False

    def step(self, ws: int, kal: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """kal["us"] is the US book copied when this Kalshi book arrived."""
        if ws != self.ws:
            self.__init__()
            self.ws = ws
        if self.done or kal["ts"] == self.stamp or not kal.get("us"):
            return None
        self.stamp = kal["ts"]
        if self.due:
            d, self.due, self.done = self.due, None, True
            return d
        best = pair_cost(kal["us"], kal)
        if best and best[0] <= ARB_MAX:
            self.due = {"up_at": best[1], "dn_at": best[2], "seen": best[0]}
        return None


class Ledger:
    """One row per trade: legs = [[venue, slug or ticker, side, price]], n contracts of each."""

    def __init__(self, path: Path):
        self.path = path
        try:
            self.rows: List[Dict[str, Any]] = json.loads(path.read_text())
        except Exception:  # noqa: BLE001
            self.rows = []

    def save(self) -> None:
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.rows, separators=(",", ":")))
        tmp.replace(self.path)

    def add(self, rule: str, end: int, legs: List[List[Any]], n: float, **extra: Any) -> Dict[str, Any]:
        r = {"rule": rule, "end": end, "legs": legs, "n": round(n, 4), "at": round(time.time(), 1), **extra}
        r["cost"] = round(sum(n * x[3] + fee(x[0], x[3], n) for x in legs), 4)
        self.rows.append(r)
        self.save()
        return r

    def has(self, rule: str, end: int) -> bool:
        return any(r["rule"] == rule and r["end"] == end for r in self.rows[-600:])

    def due(self, now: float) -> List[Tuple[str, str]]:
        return sorted({(x[0], x[1]) for r in self.rows if "pnl" not in r and r["end"] + 60 <= now <= r["end"] + 4 * 86400
                       for x in r["legs"] if f"{x[0]}:{x[1]}" not in r.get("res", {})})

    def result(self, venue: str, slug: str, up_won: bool) -> List[Dict[str, Any]]:
        out, k = [], f"{venue}:{slug}"
        for r in self.rows:
            if "pnl" in r or not any(x[0] == venue and x[1] == slug for x in r["legs"]):
                continue
            r.setdefault("res", {})[k] = up_won
            if all(f"{x[0]}:{x[1]}" in r["res"] for x in r["legs"]):
                paid = sum(r["n"] for x in r["legs"] if (x[2] == "UP") == r["res"][f"{x[0]}:{x[1]}"])
                r["pnl"] = round(paid - r["cost"], 4)
                out.append(r)
        self.save()
        return out


def report(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    out = {}
    for name in [*GAP_RULES, *ARB_RULES]:
        a = [r for r in rows if r["rule"] == name]
        d = [r["pnl"] / r["n"] * 100 for r in a if "pnl" in r]
        n = len(d)
        if not n:
            out[name] = {"n": 0, "open": len(a)}
            continue
        m, h = sum(d) / n, n // 2
        sd = math.sqrt(sum((x - m) ** 2 for x in d) / (n - 1)) if n > 1 else 0.0
        out[name] = {"n": n, "open": len(a) - n, "won": sum(x > 0 for x in d), "net_cents": round(m, 2),
                     "t": round(m / sd * math.sqrt(n), 2) if sd else 0.0,
                     "halves": [round(sum(d[:h]) / h, 2) if h else 0.0, round(sum(d[h:]) / (n - h), 2)],
                     "pnl": round(sum(r["pnl"] for r in a if "pnl" in r), 2),
                     "staked": round(sum(r["cost"] for r in a if "pnl" in r), 2)}
    return out
