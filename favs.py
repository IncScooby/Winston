"""Winston Favorites: a PAPER test of the one pattern prediction-market research keeps finding.

The idea (Bürgi, Deng & Whelan, "Makers and Takers: The Economics of the Kalshi Prediction Market", 300,000+ contracts):
cheap long shots win less often than their price says, expensive favorites win a little more often, and traders who
wait in the book (makers) do much better than traders who take the price on offer (takers). So this test only ever
WAITS: before a game starts it puts a pretend buy order on the heavy favorite at the best bid and counts it as filled
only when a seller really comes down to that price. Nothing here talks to the exchange and nothing places an order:
bot.py feeds it real Polymarket US prices and results, and it keeps score.

Three scores side by side, all from the same games:
  * Waiting buys (the test): only the pretend orders a seller reached, at their own price, no fee, plus the maker rebate.
  * Buying right away: the same favorites bought at the ask the moment we saw them, paying the taker fee.
  * Price check: how often favorites at each price really won (the long-shot pattern on this exchange).
"""
from __future__ import annotations

import math
import os
import time
from typing import Any, Dict, List, Optional, Tuple

TAKER_K = float(os.environ.get("US_FEE_COEF", "0.11"))  # fee per contract = k * p * (1 - p): 0.11 is what we were charged
MAKER_REBATE = float(os.environ.get("US_MAKER_REBATE", "0.0125"))  # Polymarket US support: maker rebate 0.0125 * p(1 - p)

DEFAULT_CFG: Dict[str, Any] = {
    "lo": 0.80,            # the favorite's price (middle of bid and ask) must be at least this...
    "hi": 0.95,            # ...and at most this
    "stake": 10.0,         # pretend dollars per order
    "max_spread": 0.05,    # skip books wider than this (too thin to trust)
    "place_until": 15,     # stop placing new orders this many minutes before the start
    "cancel_at": 2,        # cancel orders still waiting this many minutes before the start
    "max_open": 400,       # most orders waiting at once
    "per_game": 1,         # orders per game (its main market first), so every result is a separate game
    "pass_n": 300,         # the bar before real money: this many filled and settled...
}

BUCKETS = ((0.80, 0.85), (0.85, 0.90), (0.90, 0.951))


def side_book(side: str, bid: Optional[float], ask: Optional[float]) -> Tuple[Optional[float], Optional[float]]:
    """Best bid / ask for buying this side, from the market's one book in LONG terms (the other side is 1 - price)."""
    if side == "long":
        return bid, ask
    return (None if ask is None else round(1 - ask, 4)), (None if bid is None else round(1 - bid, 4))


def taker_fee(contracts: float, p: float, k: Optional[float] = None) -> float:
    return contracts * (TAKER_K if k is None else k) * p * (1 - p)


def rebate(contracts: float, p: float) -> float:
    return contracts * MAKER_REBATE * p * (1 - p)


class Favs:
    def __init__(self, cfg: Optional[Dict[str, Any]] = None):
        self.cfg: Dict[str, Any] = {**DEFAULT_CFG, **(cfg or {})}
        self.orders: List[Dict[str, Any]] = []
        self.markets: Dict[str, Dict[str, Any]] = {}  # slug -> what we know about it (title, sides, start)
        self.skips: Dict[str, int] = {}
        self.started = int(time.time())
        self.seq = 0
        self.events: List[str] = []  # short log lines for the dashboard
        self.traded: Dict[str, float] = {}  # slug -> contracts traded so far (from the exchange's stats), to spot trades
        self.dirty = False

    # ------------------------------------------------------------------ storage
    def dump(self) -> Dict[str, Any]:
        live = {o["slug"] for o in self.orders}
        return {"cfg": self.cfg, "orders": self.orders[-6000:], "started": self.started, "seq": self.seq,
                "skips": self.skips, "events": self.events[-60:],
                "markets": {k: v for k, v in self.markets.items() if k in live}}

    def load(self, d: Dict[str, Any]) -> None:
        self.cfg = {**DEFAULT_CFG, **(d.get("cfg") or {})}
        self.orders = list(d.get("orders") or [])
        self.markets = dict(d.get("markets") or {})
        self.skips = dict(d.get("skips") or {})
        self.started = int(d.get("started") or time.time())
        self.seq = int(d.get("seq") or len(self.orders))
        self.events = list(d.get("events") or [])

    def note(self, text: str, now: Optional[float] = None) -> None:
        self.events.append(f"{int(now or time.time())}|{text}")
        self.events = self.events[-60:]
        self.dirty = True

    def skip(self, why: str) -> None:
        self.skips[why] = self.skips.get(why, 0) + 1

    # ------------------------------------------------------------------ orders
    def waiting(self) -> List[Dict[str, Any]]:
        return [o for o in self.orders if o["status"] == "resting"]

    def has_order(self, slug: str) -> bool:
        return any(o["slug"] == slug for o in self.orders)

    def consider(self, m: Dict[str, Any], bid: Optional[float], ask: Optional[float], now: float) -> Optional[Dict[str, Any]]:
        """A market seen before its game starts, with its book's best LONG bid / ask. Places a pretend waiting buy
        on its favorite if the favorite is in the price band. m: slug, title, event, start (unix), names {long, short}."""
        c = self.cfg
        slug = m["slug"]
        if self.has_order(slug):
            return None
        start = m.get("start")
        if not start:
            self.skip("no start time")
            return None
        if now > start - c["place_until"] * 60:
            self.skip("starts too soon")
            return None
        if bid is None or ask is None or ask <= bid:
            self.skip("no two-sided book")
            return None
        if ask - bid > c["max_spread"] + 1e-9:
            self.skip("book too wide")
            return None
        mid = (bid + ask) / 2
        side = "long" if c["lo"] <= mid <= c["hi"] else "short" if c["lo"] <= 1 - mid <= c["hi"] else None
        if side is None:
            self.skip("no favorite in the band")
            return None
        ev = m.get("event")
        if ev and sum(1 for o in self.orders if o.get("event") == ev) >= c["per_game"]:
            self.skip("game already has an order")
            return None
        if len(self.waiting()) >= c["max_open"]:
            self.skip("too many waiting")
            return None
        sb, sa = side_book(side, bid, ask)
        px = round(sb, 4)
        self.seq += 1
        o = {"id": self.seq, "slug": slug, "event": m.get("event"), "title": m.get("title") or slug,
             "kind": m.get("kind") or "", "side": side, "name": (m.get("names") or {}).get(side) or side,
             "start": start, "end": m.get("end"), "fee_k": m.get("fee_k"), "px": px, "contracts": max(1, int(c["stake"] / px)),
             "bid0": px, "ask0": round(sa, 4), "mid0": round((sb + sa) / 2, 4), "placed": int(now),
             "status": "resting", "repegs": 0}
        self.orders.append(o)
        self.markets[slug] = {k: m.get(k) for k in ("title", "event", "start", "end", "names", "kind")}
        self.note(f"Waiting to buy {o['name']} at {px * 100:.0f}c ({o['title']})", now)
        return o

    def on_book(self, slug: str, bid: Optional[float], ask: Optional[float], now: float,
                last_px: Optional[float] = None, traded: Optional[float] = None) -> List[Dict[str, Any]]:
        """New best LONG bid / ask for a market (plus, when known, its last trade price and contracts traded so far).
        A waiting order fills when a real seller would have reached it:
          * the side's ask comes down to its price (a sell there would have hit our order), or
          * a trade printed below its price, or at its price while that whole price level disappeared.
        If other buyers raise the bid, the order moves up to stay at the front (never above the band).
        Returns orders filled now."""
        new_trade = None
        if traded is not None:
            before = self.traded.get(slug)
            self.traded[slug] = traded
            if before is not None and traded > before + 1e-9 and last_px is not None:
                new_trade = last_px
        filled = []
        for o in self.orders:
            if o["slug"] != slug or o["status"] != "resting":
                continue
            if now >= o["start"] - self.cfg["cancel_at"] * 60:
                continue  # too close to the start (or past it): never filled, tick() cancels it
            sb, sa = side_book(o["side"], bid, ask)
            how = None
            if sa is not None and sa <= o["px"] + 1e-9:
                how = "ask"
            elif new_trade is not None:
                tp = new_trade if o["side"] == "long" else round(1 - new_trade, 4)
                if tp < o["px"] - 1e-9:
                    how = "trade below"
                elif tp <= o["px"] + 1e-9 and (sb is None or sb < o["px"] - 1e-9):
                    how = "level swept"
            if how:
                o.update(status="filled", filled=int(now), fill_px=o["px"], ask_at_fill=sa, fill_how=how)
                filled.append(o)
                self.note(f"Filled: {o['name']} at {o['px'] * 100:.0f}c ({o['title']})", now)
                continue
            if sb is not None and sb > o["px"] + 1e-9 and sb <= self.cfg["hi"] + 1e-9 and (sa is None or sb < sa):
                o["px"] = round(sb, 4)
                o["contracts"] = max(1, int(self.cfg["stake"] / o["px"]))
                o["repegs"] = o.get("repegs", 0) + 1
                self.dirty = True
        if filled:
            self.dirty = True
        return filled

    def tick(self, now: float) -> List[Dict[str, Any]]:
        """Cancel orders still waiting close to the start (games move fast once they begin)."""
        out = []
        for o in self.orders:
            if o["status"] == "resting" and now >= o["start"] - self.cfg["cancel_at"] * 60:
                o.update(status="missed", closed=int(now))
                out.append(o)
        if out:
            self.dirty = True
            self.note(f"{len(out)} order(s) not filled before the start: cancelled", now)
        return out

    def cancel(self, o: Dict[str, Any], why: str, now: float) -> None:
        """Cancel a waiting order early (its game went live before its listed start, or left the pregame list)."""
        if o["status"] == "resting":
            o.update(status="missed", closed=int(now), why=why)
            self.note(f"Cancelled {o['name']} ({o['title']}): {why}", now)

    def to_settle(self, now: float) -> List[str]:
        """Markets whose result we still need (any order on them, filled or not, once the game should be over)."""
        slugs = []
        for o in self.orders:
            if o["status"] != "resting" and "won" not in o and o.get("void") is None:
                due = (o.get("end") or (o["start"] + 3 * 3600))
                if now >= min(due, o["start"] + 3 * 3600) and o["slug"] not in slugs:
                    slugs.append(o["slug"])
        return slugs

    def settle(self, slug: str, long_won: Optional[bool], now: float) -> int:
        """The exchange's result for a market (did LONG win). Scores every order on it. None = no result yet;
        after 4 days without one an order is counted as void (money back)."""
        n = 0
        for o in self.orders:
            if o["slug"] != slug or o["status"] == "resting" or "won" in o or o.get("void"):
                continue
            if long_won is None:
                if now - o["start"] > 4 * 86400:
                    o["void"], o["settled"] = True, int(now)
                    n += 1
                continue
            won = long_won if o["side"] == "long" else not long_won
            o["won"], o["settled"] = bool(won), int(now)
            # buying right away at the ask we saw, paying the taker fee (same dollars as the waiting order)
            ca = self.cfg["stake"] / o["ask0"]
            o["taker_pnl"] = round(ca * ((1 - o["ask0"]) if won else -o["ask0"]) - taker_fee(ca, o["ask0"], o.get("fee_k")), 4)
            if o["status"] == "filled":
                p, c = o["fill_px"], o["contracts"]
                o["pnl"] = round(c * ((1 - p) if won else -p) + rebate(c, p), 4)
                self.note(f"{'Won' if won else 'Lost'} {o['name']} ({o['title']}): {o['pnl']:+.2f}", now)
            n += 1
        if n:
            self.dirty = True
        return n

    # ------------------------------------------------------------------ scores
    def view(self, now: Optional[float] = None) -> Dict[str, Any]:
        now = now or time.time()
        c = self.cfg
        fills = sorted([o for o in self.orders if o["status"] == "filled" and "won" in o], key=lambda o: o["filled"])
        n = len(fills)
        pnl = sum(o["pnl"] for o in fills)
        staked = sum(o["fill_px"] * o["contracts"] for o in fills)
        h = n // 2
        p1, p2 = sum(o["pnl"] for o in fills[:h]), sum(o["pnl"] for o in fills[h:])
        wins = sum(o["won"] for o in fills)
        avg_px = sum(o["fill_px"] for o in fills) / n if n else None
        done = [o for o in self.orders if o["status"] in ("filled", "missed")]
        settled = [o for o in self.orders if "won" in o]
        missed = [o for o in settled if o["status"] == "missed"]
        tk = sum(o["taker_pnl"] for o in settled)
        buckets = []
        for lo, hi in BUCKETS:
            b = [o for o in settled if lo <= o["mid0"] < hi]
            if b:
                avg = sum(o["mid0"] for o in b) / len(b)
                wr = sum(o["won"] for o in b) / len(b)
                buckets.append({"band": f"{lo * 100:.0f}-{min(hi, 0.95) * 100:.0f}c", "n": len(b), "price": round(avg, 4),
                                "won": round(wr, 4), "edge_pts": round((wr - avg) * 100, 1)})
            else:
                buckets.append({"band": f"{lo * 100:.0f}-{min(hi, 0.95) * 100:.0f}c", "n": 0})
        pass_checks = {"enough": n >= c["pass_n"], "profit": pnl > 0, "halves": n >= 2 and p1 > 0 and p2 > 0}
        wait = sorted(self.waiting(), key=lambda o: o["start"])
        hold = sorted([o for o in self.orders if o["status"] == "filled" and "won" not in o and not o.get("void")],
                      key=lambda o: o["start"])
        recent = sorted(settled, key=lambda o: o["settled"], reverse=True)[:40]
        slim = lambda o: {k: o.get(k) for k in ("id", "title", "name", "kind", "px", "fill_px", "contracts", "start",  # noqa: E731
                                                  "status", "won", "pnl", "taker_pnl", "mid0", "ask0", "placed", "filled")}
        return {
            "cfg": c, "started": self.started,
            "maker": {"placed": len(self.orders), "waiting": len(wait), "filled": len([o for o in self.orders
                                                                                       if o["status"] == "filled"]),
                      "fill_rate": round(len([o for o in done if o["status"] == "filled"]) / len(done), 4) if done else None,
                      "n": n, "wins": wins, "win_rate": round(wins / n, 4) if n else None,
                      "avg_px": round(avg_px, 4) if avg_px else None, "pnl": round(pnl, 2), "staked": round(staked, 2),
                      "roi": round(pnl / staked, 4) if staked else None, "per_trade": round(pnl / n, 3) if n else None,
                      "half1": round(p1, 2), "half2": round(p2, 2)},
            "taker": {"n": len(settled), "wins": sum(o["won"] for o in settled), "pnl": round(tk, 2),
                      "roi": round(tk / (c["stake"] * len(settled)), 4) if settled else None},
            "missed": {"n": len(missed), "win_rate": round(sum(o["won"] for o in missed) / len(missed), 4) if missed else None},
            "buckets": buckets, "pass": pass_checks, "passed": all(pass_checks.values()),
            "waiting": [slim(o) for o in wait[:40]], "holding": [slim(o) for o in hold[:40]],
            "recent": [slim(o) for o in recent], "skips": dict(sorted(self.skips.items(), key=lambda x: -x[1])),
            "events": self.events[-20:][::-1],
            "fees": {"taker_k": TAKER_K, "maker_rebate": MAKER_REBATE},
            "fill_how": {h: sum(1 for o in self.orders if o.get("fill_how") == h) for h in ("ask", "trade below", "level swept")},
        }
