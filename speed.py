"""
speed.py -- how much is being fast worth? PAPER ONLY, nothing here can place an order.

Jan 1 2027: over 289 brain signals the 0.3 s and 1 s versions did the same on the bets both caught. The gain was all in the 36
bets where the price ran away before the 1 s version could buy (+37% per dollar, t 2.7); 106 more ran away inside 0.3 s and would
have made +21% at 3c over the price seen. So every signal is now followed for 2 seconds and scored at every order speed at once.

The signal is the frozen brain (edges.py), checked the moment either site's price changes. A bet at a given speed fills if $5
of the side still costs no more than 3c above the price seen, and is held to the end.
"""
from __future__ import annotations

import json
import math
import os
import time
from collections import deque
from pathlib import Path
from typing import Any, Dict, List, Optional

import edges

FRAMES = {"5m": 300, "15m": 900, "1h": 3600}
REGION = os.environ.get("RAILWAY_REPLICA_REGION", "sfo")  # where this server runs; delays differ a lot by place
LAGS = (0.0, 0.05, 0.1, 0.2, 0.3, 0.5, 1.0, 2.0)


def signal(frame: str, ws: int, now: float, ub, ua, mb, ma) -> Optional[Dict[str, Any]]:
    if not 12 <= now - ws <= FRAMES[frame] - 16:
        return None
    d = edges.brain_pick(ub, ua, mb, ma)
    return d if d and d["edge"] >= edges.BRAIN_EDGE - 1e-9 and edges.PX_LO <= d["ask"] <= edges.PX_HI else None


class Ledger(edges.Ledger):
    """edges.Ledger rows with the price at each speed: path[i] = what $5 cost LAGS[i] seconds after the signal."""

    def settle(self, slug: str, up_won: bool) -> List[Dict[str, Any]]:
        out = [r for r in self.rows if r["slug"] == slug and "won" not in r]
        for r in out:
            r["won"] = (r["side"] == "UP") == up_won
        if out:
            self.save()
        return out


def curve(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    """For every timeframe and speed: bets filled, dollars on $5 bets, percent per dollar and t."""
    out: Dict[str, Any] = {}
    for f in FRAMES:
        d = [r for r in rows if r["rule"] == f and "won" in r and len(r.get("path") or []) == len(LAGS)]
        out[f] = {"signals": len(d), "at": {}}
        for i, lag in enumerate(LAGS):
            v = [(float(r["won"]) - p - edges.fee(p)) / p for r in d for p in [r["path"][i]]
                 if p is not None and p <= r["px"] + edges.SLIP + 1e-9 and edges.PX_LO <= p <= edges.PX_HI]
            n = len(v)
            m = sum(v) / n if n else 0.0
            sd = math.sqrt(sum((x - m) ** 2 for x in v) / (n - 1)) if n > 1 else 0.0
            out[f]["at"][f"{lag:g}s"] = {"n": n, "pnl": round(sum(v) * edges.STAKE, 2), "pct": round(m * 100, 1),
                                         "t": round(m / sd * math.sqrt(n), 2) if sd else 0.0}
    return out


def here(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Only the signals seen from this server location (rows before Jan 2 2027 have no tag: all San Francisco)."""
    return [r for r in rows if r.get("region", "sfo") == REGION]


NEEDS = (40, 60, 80, 100, 125, 150, 200, 300)  # ms from the exchanges' own clocks; San Francisco needs about 125, Virginia about 50
TAPE: Dict[str, deque] = {k: deque(maxlen=6000) for k in ("main", "us", "btc")}  # (exchange ms, bid, ask) of the live 5m round


def race(side: str, px: float, trig: float, tape: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """How long a mispricing really lasted, on the exchanges' clocks so our own distance doesn't matter.
    window = ms from the update that made it to the US price leaving (None: still there 2 s later);
    btc = ms Bitcoin's own move (half of it) came before that update."""
    tape = tape or TAPE
    win = next((round(t - trig) for t, b, a in list(tape["us"]) if t >= trig and t <= trig + 2000
                and ((a if side == "UP" else None if b is None else 1 - b) or 1) > px + edges.SLIP + 1e-9), None)
    x = [(t, b) for t, b, _ in list(tape["btc"]) if trig - 2000 <= t <= trig]
    lead = None
    if len(x) > 1 and abs(x[-1][1] - x[0][1]) >= 2:
        half, up = (x[-1][1] + x[0][1]) / 2, x[-1][1] > x[0][1]
        lead = next((round(trig - t) for t, p in x if (p >= half if up else p <= half)), None)
    return {"window": win, "btc": lead}


def reach(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    """What a server that needs N ms from an update to a landed order would have caught: $5 bets held to the end, 1c over the price seen."""
    d = [r for r in rows if "won" in r and "window" in r]
    out: Dict[str, Any] = {"signals": len(d), "stayed": sum(r["window"] is None for r in d),
                           "btc_first": sorted(r["btc"] for r in d if r.get("btc") is not None)[::max(1, len(d) // 12)]}
    for n in NEEDS:
        g = [r for r in d if r["window"] is None or r["window"] > n]
        v = [(float(r["won"]) - p - edges.fee(p)) / p for r in g for p in [r["px"] + 0.01]]
        out[f"{n}ms"] = [len(v), round(sum(v) * edges.STAKE, 2)]
    return out


class Lag:
    """Running delays in milliseconds, summarised and cleared once an hour."""

    def __init__(self) -> None:
        self.v: Dict[str, List[float]] = {}

    def add(self, k: str, ms: float) -> None:
        a = self.v.setdefault(k, [])
        if len(a) < 20000:
            a.append(ms)

    def flush(self) -> Dict[str, Any]:
        out = {}
        for k, a in self.v.items():
            a.sort()
            out[k] = {"n": len(a), "half_under": round(a[len(a) // 2]), "90pct_under": round(a[int(len(a) * 0.9)])}
        self.v = {}
        return out


def stamp_ms(v: Any) -> Optional[float]:
    """A feed's own timestamp as epoch milliseconds: digits (s, ms, us or ns) or an ISO time."""
    try:
        if isinstance(v, str) and "T" in v:
            from datetime import datetime
            head, _, frac = v.rstrip("Z").partition(".")
            return datetime.fromisoformat(head + "+00:00").timestamp() * 1000 + (float("0." + frac) * 1000 if frac else 0)
        x = float(v)
        while x > 1e14:
            x /= 1000
        return x * 1000 if x < 1e11 else x
    except (TypeError, ValueError):
        return None


def now_ms() -> float:
    return time.time() * 1000


def load(path: Path) -> Ledger:
    return Ledger(path)


def dumps(x: Any) -> str:
    return json.dumps(x, separators=(",", ":"))
