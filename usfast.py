"""Speed test for Polymarket US: when BTC jumps, has the US market already moved, and does it keep moving long enough
for a fast order to profit after Polymarket US's fees?

Reads hires.jsonl (10 samples a second, written by bot.hires_task: Coinbase BTC, the US best bid/ask for the round,
the main feed's Up bid/ask). On a 100 ms grid it finds BTC jumps (a move of at least X% within one second, at most one
every 3 s) and measures, in the jump's direction:
  - how far the US price (mid) had already moved during that second, and how far it moves 0.3 s to 10 s later;
  - the same for the main Polymarket feed (who is slower?);
  - a fast trade: buy the jump's side at the US ask 0.3 s after the jump (an order takes time), then sell at the bid
    after 1-10 s or hold to the round's end, paying the taker fee each time a trade is taken.
Prices in points (cents per contract). On a $50 stake at about 50c, 1 pt is about $1.
"""
import json
import os
from collections import defaultdict
from pathlib import Path
from typing import Any, Dict, List, Optional

WINDOW = 300
STEP = 0.1  # grid spacing, seconds
FEE = float(os.environ.get("US_FEE_COEF", "0.11"))
LAT = 3  # order delay in grid steps (0.3 s)
JUMPS = (0.01, 0.02, 0.04)  # % move of BTC within 1 s
AFTER = (3, 5, 10, 20, 50, 100)  # grid steps: 0.3 s ... 10 s
HOLDS = (10, 20, 50, 100)  # grid steps after the fill: 1, 2, 5, 10 s


def load(d: Path) -> Dict[int, List[Dict[str, Any]]]:
    rounds: Dict[int, List[Dict[str, Any]]] = defaultdict(list)
    for name in ("hires.jsonl.1", "hires.jsonl"):
        p = d / name
        if not p.exists():
            continue
        with p.open() as f:
            for line in f:
                try:
                    r = json.loads(line)
                except ValueError:
                    continue
                if r.get("ws") and r.get("t"):
                    rounds[int(r["ws"])].append(r)
    return rounds


def grid(rows: List[Dict[str, Any]], ws: int) -> List[Optional[Dict[str, Any]]]:
    """The round on a 100 ms grid, each point carrying the latest sample (forward-filled)."""
    rows.sort(key=lambda r: r["t"])
    out: List[Optional[Dict[str, Any]]] = []
    j, cur = 0, None
    for i in range(int(WINDOW / STEP)):
        tt = ws + i * STEP
        while j < len(rows) and rows[j]["t"] <= tt:
            cur = rows[j]
            j += 1
        out.append(cur)
    return out


def _mid(r: Optional[Dict[str, Any]], b: str, a: str) -> Optional[float]:
    if not r or r.get(b) is None or r.get(a) is None:
        return None
    return (r[b] + r[a]) / 2


def _side_px(r: Optional[Dict[str, Any]], up: bool, kind: str) -> Optional[float]:
    """US price of the jump's side: buying Up pays the Up ask; buying Down pays 1 - Up bid. Selling is the mirror."""
    if not r:
        return None
    if up:
        return r.get("ua") if kind == "buy" else r.get("ub")
    v = r.get("ub") if kind == "buy" else r.get("ua")
    return None if v is None else 1 - v


def _fee(p: float) -> float:
    return FEE * p * (1 - p)


def _avg(xs: List[float]) -> Optional[float]:
    return round(sum(xs) / len(xs), 2) if xs else None


def official(d: Path) -> Dict[int, bool]:
    out: Dict[int, bool] = {}
    try:
        for line in (d / "us_results.jsonl").read_text().splitlines():
            o = json.loads(line)
            if o.get("v") == 2:  # only results read from the resolved market's 1/0 prices
                out[int(o["ws"])] = bool(o["up_won"])
    except Exception:  # noqa: BLE001
        pass
    return out


def run(d: Path, say=print) -> Dict[str, Any]:
    rounds = load(d)
    res = official(d)
    grids = {ws: grid(rows, ws) for ws, rows in rounds.items() if len(rows) >= 300}
    rep: Dict[str, Any] = {"rounds": len(grids), "hours": round(len(grids) * WINDOW / 3600, 1), "jumps": {}}
    if rep["hours"] < 0.5:
        rep["note"] = "Not enough 10-per-second data yet (needs half an hour)."
        say(f"USFAST {rep['note']}")
        return rep
    say(f"USFAST {rep['rounds']} rounds ({rep['hours']} h) recorded 10 times a second")
    for th in JUMPS:
        ev_before, ev_after = [], defaultdict(list)
        m_before, m_after = [], defaultdict(list)
        trade = defaultdict(list)
        held, n_ev = [], 0
        for ws, g in grids.items():
            last_ev = -999
            for i in range(10, len(g)):
                r, r0 = g[i], g[i - 10]
                if not r or not r0 or not r.get("b") or not r0.get("b") or i - last_ev < 30:
                    continue
                ret = (r["b"] - r0["b"]) / r0["b"] * 100
                if abs(ret) < th:
                    continue
                last_ev, up, n_ev = i, ret > 0, n_ev + 1
                sgn = 1 if up else -1
                u0, u_1 = _mid(r, "ub", "ua"), _mid(r0, "ub", "ua")
                if u0 is not None and u_1 is not None:
                    ev_before.append(sgn * (u0 - u_1) * 100)
                    for k in AFTER:
                        if i + k < len(g):
                            u = _mid(g[i + k], "ub", "ua")
                            if u is not None:
                                ev_after[k].append(sgn * (u - u0) * 100)
                m0, m_1 = _mid(r, "mb", "ma"), _mid(r0, "mb", "ma")
                if m0 is not None and m_1 is not None:
                    m_before.append(sgn * (m0 - m_1) * 100)
                    for k in AFTER:
                        if i + k < len(g):
                            m = _mid(g[i + k], "mb", "ma")
                            if m is not None:
                                m_after[k].append(sgn * (m - m0) * 100)
                # the fast trade: fill 0.3 s after the jump, inside a sensible price range
                fi = i + LAT
                if fi >= len(g):
                    continue
                buy = _side_px(g[fi], up, "buy")
                if buy is None or not 0.10 <= buy <= 0.90:
                    continue
                for h in HOLDS:
                    if fi + h < len(g):
                        sell = _side_px(g[fi + h], up, "sell")
                        if sell is not None:
                            trade[h].append((sell - buy - _fee(buy) - _fee(sell)) * 100)
                if ws in res:  # hold to the end on the exchange's own result: no exit fee
                    won = res[ws] == up
                    held.append(((1.0 if won else 0.0) - buy - _fee(buy)) * 100)
        J = {"events": n_ev, "us_before": _avg(ev_before), "us_after": {k / 10: _avg(v) for k, v in ev_after.items()},
             "main_before": _avg(m_before), "main_after": {k / 10: _avg(v) for k, v in m_after.items()},
             "trade": {h / 10: {"n": len(v), "avg_pts": _avg(v), "positive_pct": round(sum(x > 0 for x in v) / len(v) * 100)
                                if v else None} for h, v in trade.items()},
             "hold_to_end": {"n": len(held), "avg_pts": _avg(held)}}
        rep["jumps"][th] = J
        say(f"USFAST BTC jumps of {th:.2f}%+ in 1 s: {n_ev} | US had already moved {J['us_before']} pts in that second, "
            f"then " + ", ".join(f"{s:g}s {v:+}" for s, v in J["us_after"].items() if v is not None)
            + f" | main Polymarket: {J['main_before']} before, then "
            + ", ".join(f"{s:g}s {v:+}" for s, v in J["main_after"].items() if v is not None))
        say(f"USFAST   fast trade (fill 0.3 s after the jump, {FEE} fee in and out): " + " | ".join(
            f"sell after {s:g}s: {t['avg_pts']:+} pts ({t['positive_pct']}% made money, n{t['n']})"
            for s, t in J["trade"].items() if t["n"]) + (
            f" | hold to the end: {J['hold_to_end']['avg_pts']:+} pts (n{J['hold_to_end']['n']})"
            if held else " | hold to the end: no official results yet"))
    best = None
    for th, J in rep["jumps"].items():
        for s, t in J["trade"].items():
            if t["n"] >= 50 and t["avg_pts"] is not None and (best is None or t["avg_pts"] > best[2]):
                best = (th, s, t["avg_pts"], t["n"])
    rep["best"] = best
    if best:
        verdict = ("worth building: a fast order beats the fee" if best[2] >= 1.0 else
                   "not worth it yet: after the fee a fast order makes " + f"{best[2]:+} pts at best")
        say(f"USFAST verdict: {verdict} (BTC jumps {best[0]}%+, sell after {best[1]:g}s, n{best[3]})")
    return rep
