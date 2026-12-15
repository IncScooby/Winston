"""
ushold.py -- "Hold to the end" on Polymarket US: the only way of trading the US lab found net-positive after fees.

US lab, Dec 11 2026 (925 rounds, 77 h, $50 stake, fills a second late, 0.11 fee):
  * every scalp / follow-Winston variant lost $1,000-$3,900, nearly all of it fees (break-even fee rate ~0.01-0.04)
  * "Hold to the end: 7+ pts, sell if the model drops under 25%": 252 trades, +$591, both halves positive
  * "Hold to the end: model beats the US price by 4+ pts (60-240s)": 395 trades, +$488, both halves positive
Holding to settlement pays ONE taker fee (the buy) instead of two, and the edge must clear that fee up front.

Pure decision logic (no network, no globals) so bot.py's live engine and tests use exactly the same math as
uslab.USPaper._fair. Prices are in each side's own terms (Down ask = 1 - Up bid).
"""
from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional, Tuple

import strategy as S

WINDOW = S.WINDOW
EST_VOL = 0.10
APP_FEE = 0.11      # Polymarket US taker fee coefficient (app/web): fee = k * contracts * p * (1 - p)
API_FEE = 0.0695    # API taker rate (Nov 25 schedule); a temporary API rebate may lower it further, paid later

# The two setups that stayed net-positive in both halves of the US lab. "stop25" is the lab's current best.
PROFILES: Dict[str, Dict[str, Any]] = {
    "stop25": {"label": "Hold to the end: 7+ pts, sell if the model drops under 25%",
               "edge": 0.07, "from": 60, "to": 240, "stop": 0.25},
    "edge4": {"label": "Hold to the end: model beats the US price by 4+ pts (60-240s)",
              "edge": 0.04, "from": 60, "to": 240, "stop": 0.0},
}

DEFAULTS: Dict[str, Any] = {
    "profile": "stop25",
    "fee_k": APP_FEE,        # gate on the app rate even though orders go through the API: room to spare
    "slip_buffer": 0.01,     # extra points the edge must clear on top of the fee and the walked-book price
    "min_ask": 0.30, "max_ask": 0.85,  # Dec 15: 85c cap beat 90c in every US lab reading (risk $36 to win $9 at 84c)
    "confirm_sec": 1,        # seconds in a row the edge must hold (1 = act now; the lab filled a second later)
    "terry_veto": True,      # skip when Terry has CALLED the other side with at least terry_min_conf
    "terry_min_conf": 60.0,
    "max_feed_age": 3.0,     # seconds: BTC price must be this fresh
    "max_book_age": 5.0,     # seconds: US order-book stream must be this fresh
    # Dec 11: Lukas's exits. Selling at 93c costs only ~0.7 pt of fee, so cashing out beats riding to 100%.
    "price_stop": 0.0,       # sell when the US bid is this many points under the entry (0 = off). Off: untested in
                             # the lab and 113 paper stops at 12 pts lost $1,666 with 0% win (Dec 12)
    "take_at": 1.0,          # sell when the US bid reaches this (1 = ride to the end). Dec 14: 93c was untested in the
                             # lab and halved the wins (same rounds settled at $1: +$9 vs +$4, +$42 vs +$8)
    "stop_min_hold": 5,      # seconds held before the price stop can fire (skips the first-second wobble)
}


def fee(contracts: float, p: float, k: float = APP_FEE) -> float:
    return k * contracts * p * (1 - p) if 0 < p < 1 else 0.0


def p_up(raws: List[float], usT: Optional[float], t: float, est_vol: float = EST_VOL) -> Optional[float]:
    """Chance Up wins on Polymarket US (same math as uslab.USPaper.fair_p_up): Coinbase BTC (this round's per-second
    prices) vs the US start price, settled on the average of the last minute (moves about a third as much)."""
    if not usT or not raws:
        return None
    left = WINDOW - t
    eff = (left - 40.0) if left > 60 else left / 3.0
    sig = S.sigma_rem_pct(raws, max(3.0, eff), 120, est_vol)
    g = (raws[-1] - usT) / usT * 100
    return min(0.98, max(0.02, S.norm_cdf(g / max(1e-9, sig))))


def net_edge(p: float, px: float, k: float, buffer: float) -> float:
    """Win chance minus what one contract really costs: price + taker fee per contract + a safety buffer."""
    return p - px - k * px * (1 - px) - buffer


def decide(c: Dict[str, Any], t: float, p: Optional[float], ask: Dict[str, Optional[float]],
           depth: Optional[Callable[[str, float], Optional[float]]], stake: float,
           terry: Optional[Tuple[str, float]] = None) -> Dict[str, Any]:
    """One second's verdict. ask = {"UP": best ask, "DOWN": best ask}; depth(side, contracts) = average price to buy
    that many contracts walking the real book (None: unknown, use the best ask). terry = (called side, confidence).
    Returns {"ok", "side", "px", "p", "edge", "why"}."""
    prof = PROFILES[c["profile"]]
    out: Dict[str, Any] = {"ok": False, "side": None, "px": None, "p": None, "edge": None, "why": ""}
    if not (prof["from"] <= t <= prof["to"]):
        out["why"] = f"outside the {prof['from']}-{prof['to']}s window"
        return out
    if p is None:
        out["why"] = "no model price (US start price or BTC history missing)"
        return out
    side = "UP" if p >= 0.5 else "DOWN"
    ps = p if side == "UP" else 1 - p
    a = ask.get(side)
    out.update(side=side, p=round(ps, 4))
    if a is None or not 0 < a < 1:
        out["why"] = f"no {side} ask on Polymarket US"
        return out
    px = a
    if depth is not None:
        d = depth(side, stake / a)
        if d is not None:
            px = d  # what this stake really pays, through the book
    out["px"] = round(px, 4)
    if not (c["min_ask"] <= px <= c["max_ask"]):
        out["why"] = f"{side} costs {px:.2f}, outside {c['min_ask']:.2f}-{c['max_ask']:.2f}"
        return out
    e = net_edge(ps, px, c["fee_k"], c["slip_buffer"])
    out["edge"] = round(e, 4)
    if e < prof["edge"]:
        out["why"] = f"edge {e * 100:+.1f} pts after fee and buffer, needs {prof['edge'] * 100:.0f}"
        return out
    if c.get("terry_veto") and terry and terry[0] and terry[0] != side and (terry[1] or 0) >= c["terry_min_conf"]:
        out["why"] = f"Terry called {terry[0]} at {terry[1]:.0f}%: skipping {side}"
        return out
    out["ok"] = True
    out["why"] = f"model {ps * 100:.0f}% vs {side} at {px:.2f}: {e * 100:+.1f} pts after fee and buffer"
    return out


def should_stop(c: Dict[str, Any], side: str, p: Optional[float]) -> bool:
    """The profile's stop: sell when the model's chance for the held side falls under it (0 = hold no matter what)."""
    stop = PROFILES[c["profile"]]["stop"]
    if not stop or p is None:
        return False
    ps = p if side == "UP" else 1 - p
    return ps < stop


def price_exit(c: Dict[str, Any], entry: float, bid: Optional[float], held: float) -> Optional[str]:
    """Price-based exits on the held side's US bid: take profit near the top, or a hard stop under the entry."""
    if bid is None:
        return None
    if c.get("take_at", 1) < 1 and bid >= c["take_at"]:
        return f"took profit at {bid * 100:.0f}c"
    if c.get("price_stop", 0) > 0 and held >= c.get("stop_min_hold", 0) and bid <= entry - c["price_stop"]:
        return f"stop loss ({(entry - bid) * 100:.0f} pts under entry)"
    return None


def clean(raw: Dict[str, Any], base: Dict[str, Any]) -> Dict[str, Any]:
    """Validated settings (unknown keys and out-of-range values are ignored)."""
    v = {**DEFAULTS, **base}
    if raw.get("profile") in PROFILES:
        v["profile"] = raw["profile"]
    for k, lo, hi in (("fee_k", 0.0, 0.5), ("slip_buffer", 0.0, 0.10), ("min_ask", 0.05, 0.95),
                      ("max_ask", 0.05, 0.95), ("confirm_sec", 1, 10), ("terry_min_conf", 0.0, 100.0),
                      ("max_feed_age", 1.0, 20.0), ("max_book_age", 1.0, 30.0),
                      ("price_stop", 0.0, 0.5), ("take_at", 0.5, 1.0), ("stop_min_hold", 0, 60)):
        if isinstance(raw.get(k), (int, float)) and not isinstance(raw.get(k), bool):
            v[k] = max(lo, min(hi, float(raw[k])))
    if isinstance(raw.get("terry_veto"), bool):
        v["terry_veto"] = raw["terry_veto"]
    if v["min_ask"] > v["max_ask"]:
        v["min_ask"], v["max_ask"] = v["max_ask"], v["min_ask"]
    return v
