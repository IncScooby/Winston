"""
edges.py -- forward paper test of the two leads from the Dec 29 2026 research. PAPER ONLY: nothing here can place an order.

Rules were fixed BEFORE any of these trades happened. Don't tune them on the results; add a new rule under a new name.

  gap3 / gap6  5-minute rounds. The main Polymarket site prices a side 3+ (6+) points above what Polymarket US asks,
               for 3 seconds in a row. Buy it on US a second later through the real book, hold to the result.
               Research: 3 days of recordings, gap3 +8.2c a contract after fees (330 trades, t 3.6); on the older rounds
               not used to find it the effect pointed the same way but was much weaker (5+ pts: +2.9c, t 1.0).
  snap_wkend   15-minute rounds starting on a weekend (UTC). The last 15-minute candle closed beyond the previous 20
               candles' high/low, or was the 5th in a row the same way: buy the snap-back at the start of the next round.
               Research: right 55-62% every year 2018-2026; real buys on the main site paid 55c (about +2.7c after fees).
  snap_wkday   The same on weekdays: a comparison, expected to be about break-even or worse.

Fee: 0.0695 x contracts x p x (1-p), the API rate that applies to orders sent by a program. `rebate` figures use the 70%
API rebate that is published through Dec 31 2026 only.
"""
from __future__ import annotations

import json
import math
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

FEE = 0.0695
REBATE = 0.70
STAKE = 5.0
GAPS = {"gap3": 0.03, "gap6": 0.06}
HOLD_SEC, DELAY_SEC, SLIP = 3.0, 1.0, 0.03
T_FROM, T_TO, PX_LO, PX_HI, MAX_SPREAD = 10, 280, 0.05, 0.95, 0.03
SNAP_MAX_ASK = 0.57  # 59% wins minus the fee leaves nothing above this
NEED = 300           # settled trades before a verdict


def fee(p: float, k: float = FEE) -> float:
    return k * p * (1 - p)


TWINS = {"gap3": "gap3x", "gap6": "gap6x"}  # Dec 30: the same buys, but with the smart exit below
OVERPAY = 0.04


# The brain (Dec 30): win chance from both sites' prices, weights learned on Dec 23-26 (861 rounds) and then frozen.
# It says: believe the main site almost fully, and lean slightly further the way both already point. Bigger models
# (20 signals, boosted trees) did worse than the price itself. With buys docked 5c and sells 4c for real fills, the
# 7-point edge with a 6-point early exit made +8.7c a contract on Dec 23-26 (178 bets, t 3.5) and +5.0c on Dec 29-30,
# which it had never seen (41 bets, t 0.9). At 2-3 s of delay most of it is gone. About a dozen settings were tried.
BRAIN_US, BRAIN_GAP, BRAIN_EDGE, BRAIN_OUT = 1.09, 0.96, 0.07, 0.06
BRAINS = {"brain": 1.0, "brainfast": 0.3}  # seconds until an order lands


def brain_p(ub: Optional[float], ua: Optional[float], mb: Optional[float], ma: Optional[float]) -> Optional[float]:
    if not (ok_book(ub, ua, 0.04) and ok_book(mb, ma, 0.04)):
        return None
    lg = lambda p: math.log(min(0.99, max(0.01, p)) / (1 - min(0.99, max(0.01, p))))  # noqa: E731
    u, m = lg((ub + ua) / 2), lg((mb + ma) / 2)
    return 1 / (1 + math.exp(-(BRAIN_US * u + BRAIN_GAP * (m - u))))


def brain_pick(ub, ua, mb, ma) -> Optional[Dict[str, Any]]:
    """The better side and its edge after the fee: {side, p, ask, edge}. None when either book can't be trusted."""
    p = brain_p(ub, ua, mb, ma)
    if p is None:
        return None
    up, dn = p - ua - fee(ua), (1 - p) - (1 - ub) - fee(1 - ub)
    return {"side": "UP", "p": p, "ask": ua, "edge": up} if up >= dn else \
        {"side": "DOWN", "p": 1 - p, "ask": round(1 - ub, 4), "edge": dn}


def overpays(bid: Optional[float], mb: Optional[float], ma: Optional[float], side: str, need: float = 0.04) -> bool:
    """The smart exit: Polymarket US would pay 4+ points more than the main site says this side is worth, after the
    sell fee. Replayed on Dec 23-26: +2.1% per dollar vs holding on Winston's own trades with much smaller swings and
    +4.9% on gap6, but -5% on gap3; none beyond luck yet. Every fixed price stop did worse than holding on the gap trades."""
    if bid is None or not 0 < bid < 1 or not ok_book(mb, ma):
        return False
    m = (mb + ma) / 2
    return bid - fee(bid) - (m if side == "UP" else 1 - m) >= need - 1e-9


def ok_book(b: Optional[float], a: Optional[float], wide: float = MAX_SPREAD) -> bool:
    return b is not None and a is not None and 0 < b <= a < 1 and a - b <= wide + 1e-9


def gap(ub, ua, mb, ma) -> Tuple[Optional[str], float]:
    """(side that is cheaper on US than the main site says it's worth, by how much)."""
    if not (ok_book(ub, ua) and ok_book(mb, ma)):
        return None, 0.0
    m = (mb + ma) / 2
    up, dn = m - ua, ub - m
    return ("UP", up) if up >= dn else ("DOWN", dn)


class GapRule:
    """One gap rule on one round at a time: the gap must hold HOLD_SEC, the fill comes DELAY_SEC later."""

    def __init__(self, need: float):
        self.need, self.ws, self.t_to = need, None, T_TO
        self.reset(None)

    def reset(self, ws) -> None:
        self.ws, self.since, self.side, self.due, self.done = ws, None, None, None, False

    def step(self, ws: int, now: float, ub, ua, mb, ma) -> Optional[Dict[str, Any]]:
        """Returns the order to fill right now ({side, limit, gap}) or None."""
        if ws != self.ws:
            self.reset(ws)
        t = now - ws
        if self.done:
            return None
        if self.due:
            if now < self.due["at"]:
                return None
            d, self.due, self.done = self.due, None, True
            return d
        side, g = gap(ub, ua, mb, ma)
        if side is None or g < self.need - 1e-9 or not T_FROM <= t <= self.t_to:
            self.side = self.since = None
            return None
        if side != self.side:
            self.side, self.since = side, now
        if now - self.since >= HOLD_SEC:
            ask = ua if side == "UP" else 1 - ub
            self.due = {"side": side, "limit": round(ask + SLIP, 4), "gap": round(g, 4), "at": now + DELAY_SEC,
                        "seen": round(ask, 4)}
        return None


class BrainRule:
    """Buys once a round when the brain sees BRAIN_EDGE or more after the fee; the order lands `delay` seconds later."""

    def __init__(self, delay: float):
        self.delay, self.ws, self.due, self.done = delay, None, None, False

    def step(self, ws: int, now: float, ub, ua, mb, ma) -> Optional[Dict[str, Any]]:
        if ws != self.ws:
            self.ws, self.due, self.done = ws, None, False
        if self.done:
            return None
        if self.due:
            if now < self.due["at"]:
                return None
            d, self.due, self.done = self.due, None, True
            return d
        d = brain_pick(ub, ua, mb, ma) if 12 <= now - ws <= 284 else None
        if d and d["edge"] >= BRAIN_EDGE - 1e-9:
            self.due = {"side": d["side"], "seen": round(d["ask"], 4), "limit": round(d["ask"] + SLIP, 4),
                        "gap": round(d["edge"], 4), "at": now + self.delay}
        return None


def snap_signal(c: List[Tuple[float, float, float, float]]) -> Tuple[Optional[str], str]:
    """c = finished candles oldest first (open, high, low, close), at least 21. (side to buy, why)."""
    if len(c) < 21:
        return None, "not enough candles"
    o, _, _, cl = c[-1]
    hi, lo = max(x[1] for x in c[-21:-1]), min(x[2] for x in c[-21:-1])
    if cl > hi:
        return "DOWN", "closed above the last 20 candles"
    if cl < lo:
        return "UP", "closed below the last 20 candles"
    if all(x[3] > x[0] for x in c[-5:]):
        return "DOWN", "5 up candles in a row"
    if all(x[3] <= x[0] for x in c[-5:]):
        return "UP", "5 down candles in a row"
    return None, "no signal"


def walk(levels: List[Tuple[float, float]], contracts: float) -> Optional[float]:
    """Average price to take this many contracts from (price, size) levels, best first. None if the book is too thin."""
    left, cost = contracts, 0.0
    for p, q in levels:
        k = min(left, q)
        cost += k * p
        left -= k
        if left <= 1e-9:
            return cost / contracts
    return None


def side_levels(book: Dict[str, Any], side: str) -> List[Tuple[float, float]]:
    """What buying a side costs, from the exchange's Up book: Up takes the offers, Down takes the bids at 1 - price."""
    d = book.get("marketData", book)
    raw = d.get("offers" if side == "UP" else "bids") or []
    lv = [(float(x["px"]["value"]), float(x["qty"])) for x in raw]
    return sorted((p if side == "UP" else round(1 - p, 4), q) for p, q in lv)


class Ledger:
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

    def add(self, rule: str, slug: str, end: int, side: str, px: float, **extra: Any) -> Dict[str, Any]:
        r = {"rule": rule, "slug": slug, "end": end, "side": side, "px": round(px, 4), "at": round(time.time(), 1), **extra}
        self.rows.append(r)
        self.save()
        return r

    def has(self, rule: str, slug: str) -> bool:
        return any(r["rule"] == rule and r["slug"] == slug for r in self.rows[-400:])

    def due(self, now: float) -> List[str]:
        return sorted({r["slug"] for r in self.rows if "won" not in r and r["end"] + 45 <= now <= r["end"] + 4 * 86400})

    def sell(self, r: Dict[str, Any], px: float) -> None:
        """Sold before the end: the sell pays a fee too."""
        n = STAKE / r["px"]
        r.update(sold=round(px, 4), out=round(px - fee(px), 5), won=px - fee(px) > r["px"] + fee(r["px"]))
        r["pnl"] = round(n * (r["out"] - r["px"] - fee(r["px"])), 4)
        k = FEE * (1 - REBATE)
        r["pnl_rebate"] = round(n * (px - fee(px, k) - r["px"] - fee(r["px"], k)), 4)
        self.save()

    def settle(self, slug: str, up_won: bool) -> List[Dict[str, Any]]:
        out = []
        for r in self.rows:
            if r["slug"] == slug and "won" not in r:
                r["won"] = (r["side"] == "UP") == up_won
                n = STAKE / r["px"]
                r["pnl"] = round(n * (float(r["won"]) - r["px"] - fee(r["px"])), 4)
                r["pnl_rebate"] = round(n * (float(r["won"]) - r["px"] - fee(r["px"], FEE * (1 - REBATE))), 4)
                out.append(r)
        if out:
            self.save()
        return out


def score(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    d = [r for r in rows if "won" in r]
    n = len(d)
    if not n:
        return {"n": 0, "open": len(rows)}
    c = [(r.get("out", float(r["won"])) - r["px"] - fee(r["px"])) * 100 for r in d]
    m = sum(c) / n
    sd = math.sqrt(sum((x - m) ** 2 for x in c) / (n - 1)) if n > 1 else 0.0
    h = n // 2
    first, second = (sum(c[:h]) / h if h else 0.0), sum(c[h:]) / (n - h)
    t = m / sd * math.sqrt(n) if sd else 0.0
    return {"n": n, "open": len(rows) - n, "win_rate": round(sum(r["won"] for r in d) / n * 100, 1),
            "avg_paid": round(sum(r["px"] for r in d) / n * 100, 1), "net_cents": round(m, 2), "t": round(t, 2),
            "halves": [round(first, 2), round(second, 2)], "pnl": round(sum(r["pnl"] for r in d), 2),
            "pnl_rebate": round(sum(r["pnl_rebate"] for r in d), 2),
            "staked": round(n * STAKE, 2),
            "passed": n >= NEED and t >= 2.0 and first > 0 and second > 0}


def verdict(s: Dict[str, Any]) -> str:
    """Plain words for a rule's score. The bar was fixed before the test: 300 bets, up in both halves, t of 2 or more."""
    n, t = s.get("n", 0), s.get("t", 0.0)
    if n >= NEED:
        return "Passed" if t >= 2.0 and min(s["halves"]) > 0 and s["pnl"] > 0 else "Did not pass"
    if n >= 100 and t <= -1.5:
        return "Failing"
    return "Too early to tell" if n < 100 else "Still testing"


def report(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    names = [*BRAINS, *GAPS, *TWINS.values(), "snap_wkend", "snap_wkday"]
    return {k: score([r for r in rows if r["rule"] == k]) for k in names}
