"""
uslab.py -- Winston on Polymarket US, by Polymarket US's own rules.

One engine (USPaper) that runs a second at a time, used in two places so they can never disagree:
  * the US lab: replays every round recorded with Polymarket US prices (ticks.jsonl columns usb/usa/usT, recorded
    every second since Dec 1 2026) and compares ways of trading it
  * the US paper account in bot.py: the same engine fed the live US order book every second

Polymarket US rules it follows (all checked against the owner's real account history, Nov 30 2026):
  * taking a price (buying at the ask, selling at the bid) pays 0.11 x contracts x p x (1 - p) per order
  * a resting (maker) order pays nothing. Here it only counts as filled when the price trades THROUGH it (one cent
    past), because Winston can't see its place in the queue: deliberately pessimistic
  * a US round starts at the average price of the minute before it (usT) and settles on the average of its last
    minute; held-to-the-end trades are settled that way (approximately: Coinbase stands in for the BRTI index)
"""
from __future__ import annotations

import json
import os
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Dict, List, Optional

import autopsy as A
import strategy as S

WINDOW = S.WINDOW
EST_VOL = 0.10
US_FEE = float(os.environ.get("US_FEE_COEF", "0.11"))  # app/web tier 1; the API rate is 0.0695 (Nov 25 schedule)
API_FEE = 0.0695
API_REBATE = 0.70  # temporary API taker rebate, Nov 21 - Dec 31 2026 (third-party summary of the US fee schedule)

# How to trade Polymarket US. Every key is something the US paper account and the lab can change.
DEFAULT_V: Dict[str, Any] = {
    "decide": "main",     # "main": buy when main Winston buys (the same second), "us": Winston's rules on US prices
    "entry": "taker",     # "taker": buy at the ask now (pays the fee), "maker": rest a buy at the bid (free, may not fill)
    "maker_wait": 10,     # seconds a resting buy waits before it's cancelled
    "improve": 0.0,       # rest the buy this much above the best bid (still below the ask)
    "tp": "taker",        # "taker": sell at the bid when the target is reached, "maker": rest a sell AT the target (free),
                          # "none": no target at all (sell only on the stop/time rules, or hold to the end)
    "max_gap": 0.0,       # skip when the US price is more than this far from the main feed (0 = off)
    "exit_on": "us",      # "us": Winston's exit rules on the US book, "main": sell when main Winston sells,
                          # "main_rules": Winston's exit rules with this account's changes, on the main market's prices
                          # (only with decide "main"; a resting sell at the target can still fill first)
    "strict": True,       # resting orders fill only when the price trades a cent through them
    # decide "fair": buy when the model's win chance beats the US ask (after the fee) by fair_edge, between fair_from
    # and fair_to seconds into the round, once a round, at a US ask between fair_min and fair_max; hold to the end
    "fair_edge": 0.07, "fair_from": 60, "fair_to": 240, "fair_min": 0.30, "fair_max": 0.90, "fair_stop": 0.0,
    "cfg": {},            # strategy settings changed for Polymarket US (take_profit, stop_loss, rev_exit_pct, ...)
}


def fee(contracts: float, p: float, k: Optional[float] = None) -> float:
    return (US_FEE if k is None else k) * contracts * p * (1 - p) if 0 < p < 1 else 0.0


def us_quote(r: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """The US book in both sides' terms (Up = the LONG contract; Down's bid/ask mirror it)."""
    if not r:
        return None
    b, a = r.get("usb"), r.get("usa")
    if b is None or a is None or not (0 < b <= a < 1):
        return None
    m = (b + a) / 2
    return {"up": m, "down": 1 - m, "up_bid": b, "up_ask": a, "down_bid": round(1 - a, 4),
            "down_ask": round(1 - b, 4), "source": "polymarket-us"}


def main_quote(r: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    if not r or r.get("up") is None:
        return None
    if S.valid_book(r.get("ub"), r.get("ua"), r.get("db"), r.get("da"), 0.08):
        return {"up": r["up"], "down": r["down"], "up_bid": r["ub"], "up_ask": r["ua"], "down_bid": r["db"],
                "down_ask": r["da"], "source": "sim"}
    return None


class USPaper:
    """One Winston trading Polymarket US, a second at a time (see the module docstring)."""

    def __init__(self, cfg: Dict[str, Any], v: Optional[Dict[str, Any]] = None, stake: Optional[float] = None):
        self.set_cfg(cfg, v, stake)
        self.trades: List[Dict[str, Any]] = []
        self.events: List[str] = []
        self.stats: Counter = Counter()
        self.loss_streak, self.pause_until = 0, 0.0
        self.since_exit, self.last_exit_loss = 1e9, False
        self.rets: List[float] = []
        self.outcomes: List[str] = []
        self.prev_ws: Optional[int] = None
        self.pos: Optional[Dict[str, Any]] = None
        self.pend: Optional[Dict[str, Any]] = None
        self.ws: Optional[int] = None
        self.target = self.usT = None

    def set_cfg(self, cfg: Dict[str, Any], v: Optional[Dict[str, Any]] = None, stake: Optional[float] = None) -> None:
        """(Re)apply the strategy settings and the US trading style; the open trade and history are kept."""
        if v is not None or not hasattr(self, "v"):
            self.v = {**DEFAULT_V, **(v or {})}
        self.cfg = {**cfg, **self.v.get("cfg", {}), "live_trading": False, "signal_source": "momentum"}
        if stake is not None or not hasattr(self, "stake"):
            self.stake = float(stake or self.cfg.get("stake_usd") or 50.0)
        # the take-profit rule is replaced by the resting sell when tp = maker
        self.ecfg = dict(self.cfg)
        if self.v["tp"] in ("maker", "none"):  # entries still pass the normal "room to profit" check
            self.ecfg.update(take_profit=1.0, max_tp_price=1.5, scalp_mode=True)

    # ---------------------------------------------------------------- state ----
    def dump(self) -> Dict[str, Any]:
        return {"loss_streak": self.loss_streak, "pause_until": self.pause_until, "pos": self.pos, "pend": self.pend,
                "stats": dict(self.stats), "outcomes": self.outcomes[-10:]}

    def load(self, d: Dict[str, Any]) -> None:
        self.loss_streak = int(d.get("loss_streak") or 0)
        self.pause_until = float(d.get("pause_until") or 0.0)
        self.pos, self.pend = d.get("pos"), d.get("pend")
        self.stats = Counter(d.get("stats") or {})
        self.outcomes = list(d.get("outcomes") or [])

    # ---------------------------------------------------------------- round ----
    def new_round(self, ws: int, target: float, usT: Optional[float]) -> None:
        if self.prev_ws is not None and ws - self.prev_ws != WINDOW:
            self.rets, self.outcomes = [], []
        self.prev_ws, self.ws, self.target, self.usT = ws, ws, target, usT
        self.n_tr = self.n_loss = 0
        self.sit_out = False  # set by the live account when it joins a round late (restart or fresh test)
        self.blocked: set = set()
        self.side_since = {"side": None, "t": 0}
        self.prices: List[float] = []
        self.raws: List[float] = []
        self.hist: List[Optional[Dict[str, Any]]] = []
        self.last_qu: Optional[Dict[str, Any]] = None
        self.fair_pend = None
        if self.pos and self.pos.get("ws") != ws:  # a trade from an earlier round (restart): drop it
            self.pos = None
        if self.pend and self.pend.get("ws") != ws:
            self.pend = None

    def end_round(self, up_won: Optional[bool]) -> None:
        """Settle anything still open at the end of the round (no fee: settlement isn't a trade)."""
        if self.pend:
            self.stats["maker_entry_missed"] += 1
            self.events.append(f"resting buy {self.pend['side']} at {self.pend['px']:.2f} expired with the round")
            self.pend = None
        if self.pos:
            if up_won is None:
                q = self.last_qu
                px = q[self.pos["side"].lower() + "_bid"] if q else self.pos["entry"]
                self._close(px, "round ended (outcome unknown)", WINDOW, taker=False)
            else:
                won = (self.pos["side"] == "UP") == up_won
                self._close(1.0 if won else 0.0, "settled " + ("win" if won else "loss"), WINDOW, taker=False)
        if up_won is not None:
            self.outcomes.append("UP" if up_won else "DOWN")
            del self.outcomes[:-10]

    # ----------------------------------------------------------------- step ----
    def _fee(self, c: float, p: float) -> float:
        return 0.0 if self.v.get("venue") == "main" else fee(c, p, self.v.get("fee_k"))

    def quotes(self, r: Optional[Dict[str, Any]]):
        qm = main_quote(r)
        qu = qm if self.v.get("venue") == "main" else us_quote(r)  # venue "main": the lab's sanity check
        return qm, qu

    def step(self, t: int, r: Optional[Dict[str, Any]], buy: Optional[str] = None,
             sell: Optional[str] = None) -> None:
        """One second: r = {btc (vs the main target), raw (Coinbase), main quote fields, usb/usa (US Up bid/ask)}.
        buy / sell: main Winston bought that side / sold (with its reason) this second (the lab's recorded trades;
        the live account gets them the moment they happen through follow_buy / follow_sell instead)."""
        if r is None or self.ws is None:
            return
        x = r["btc"]
        if self.prices and self.prices[-1]:
            self.rets.append((x - self.prices[-1]) / self.prices[-1] * 100)
            del self.rets[:-120]
        self.prices.append(x)
        self.raws.append(r.get("raw") or x)
        qm, qu = self.quotes(r)
        if qu:
            self.last_qu = qu
        self.last_qm = qm
        decide_us = self.v["decide"] == "us"
        self.hist.append(qu if decide_us else qm)
        if decide_us and self.usT and r.get("raw"):
            move = (r["raw"] - self.usT) / self.usT * 100
        else:
            move = (x - self.target) / self.target * 100
        now = self.ws + t
        self.since_exit += 1
        acted = False
        if sell:
            acted = self.follow_sell(t, sell, qu)
        if buy:
            self.follow_buy(t, buy, qm, qu)
            acted = True
        if acted:
            return
        if self.v["decide"] == "fair":
            self._fair(t, qu)
            return
        if self.pend:
            self._pending(t, now, qu)
        elif self.pos:
            self._manage(t, now, qu, move)
        elif decide_us:
            self._maybe_enter(t, now, qm, qu, move)

    # ----------------------------------------------------- fair value, held to the end ----
    def fair_p_up(self, t: int) -> Optional[float]:
        """Chance Up wins on Polymarket US: BTC (Coinbase, tracking BRTI) vs the US start price, with the round settled
        on the AVERAGE of its last minute (which moves about a third as much as one price over that minute)."""
        if not self.usT or not self.raws:
            return None
        left = WINDOW - t
        eff = (left - 40.0) if left > 60 else left / 3.0
        sig = S.sigma_rem_pct(self.raws, max(3.0, eff), 120, EST_VOL)
        g = (self.raws[-1] - self.usT) / self.usT * 100
        return min(0.98, max(0.02, S.norm_cdf(g / max(1e-9, sig))))

    def _fair(self, t: int, qu) -> None:
        """Buy the side the model gives a better chance than Polymarket US's ask (after the fee) by fair_edge, once a
        round, inside the time window; hold it to settlement (no fee there). Optional stop: sell if the model's chance
        for the side falls below fair_stop."""
        v, p_up = self.v, self.fair_p_up(t)
        if self.pos:
            if v.get("fair_stop") and p_up is not None and qu is not None:
                p = p_up if self.pos["side"] == "UP" else 1 - p_up
                if p < v["fair_stop"]:
                    self._close(qu[self.pos["side"].lower() + "_bid"], "model turned against it", t, taker=True)
            return
        fp = getattr(self, "fair_pend", None)
        if fp:  # decided last second: fill at this second's price (a real order lands after the decision)
            self.fair_pend = None
            if qu is None:
                self.stats["no_us_price"] += 1
                return
            ask = qu[fp["side"].lower() + "_ask"]
            if ask is None or ask > fp["ask"] + 0.03 or not (v["fair_min"] <= ask <= v["fair_max"]):
                self.stats["skipped_us_price"] += 1
                return
            self._open(fp["side"], ask, t, self.ws + t, fp["p"], fp["edge"], taker=True)
            return
        if self.sit_out or self.n_tr >= 1 or not (v["fair_from"] <= t <= v["fair_to"]) or p_up is None or qu is None:
            return
        side = "UP" if p_up >= 0.5 else "DOWN"
        p, ask = (p_up if side == "UP" else 1 - p_up), qu[side.lower() + "_ask"]
        if ask is None or not (v["fair_min"] <= ask <= v["fair_max"]):
            return
        edge = p - ask - (v.get("fee_k") if v.get("fee_k") is not None else US_FEE) * ask * (1 - ask)
        if edge < v["fair_edge"]:
            return
        self.n_tr += 1
        self.stats["signals"] += 1
        if getattr(self, "fair_lag", 1):
            self.fair_pend = {"side": side, "ask": ask, "p": round(p, 3), "edge": round(edge, 3)}
        else:  # live: the stream's price is the price right now
            self._open(side, ask, t, self.ws + t, round(p, 3), round(edge, 3), taker=True)

    # ------------------------------------------------------- following Winston ----
    def follow_buy(self, t: int, side: str, qm, qu) -> None:
        """Main Winston just bought `side`: do the same on Polymarket US, this second, in this account's style."""
        if self.v["decide"] != "main" or self.sit_out:
            return
        if self.pos or self.pend:
            self.stats["busy"] += 1  # still holding the last one on US (exit_on "us" can sell later than main)
            self.events.append(f"skipped Winston's {side} buy: still holding the last trade on US")
            return
        self.stats["signals"] += 1
        self.last_qm = qm
        self._enter(t, self.ws + t, side, qm, qu, None, None)

    def follow_sell(self, t: int, why: str, qu) -> bool:
        """Main Winston just sold. A resting buy that hasn't filled is cancelled; with exit_on "main" the US
        position is sold now (at the bid), unless its resting sell already filled."""
        if self.v["decide"] != "main":
            return False
        if self.pend:
            self.stats["maker_entry_missed"] += 1
            self.events.append(f"resting buy {self.pend['side']} at {self.pend['px']:.2f} cancelled: Winston already sold")
            self.pend = None
            return True
        if self.pos and self.v["exit_on"] == "main":
            if qu is None:
                self.pos["sell_asap"] = why  # no US price this second: sell on the next one that has one
                return True
            sd = self.pos["side"].lower()
            if self.v.get("exit_maker_wait") and why.startswith("take profit"):
                # the price is rising: rest the sell at the ask (no fee) and only take the bid if it hasn't filled
                self.pos["exit_pend"] = {"px": qu[sd + "_ask"], "bid0": qu[sd + "_bid"], "t": t, "why": why}
                return True
            self._close(qu[sd + "_bid"], f"sold with Winston ({why})", t, taker=True)
            return True
        return False

    def _maybe_enter(self, t: int, now: float, qm, qu, move: float) -> None:
        """decide = "us": Winston's entry rules on Polymarket US's own prices and start price."""
        cfg = self.cfg
        left = WINDOW - t
        lean = "UP" if move >= cfg["min_btc_move"] else "DOWN" if move <= -cfg["min_btc_move"] else None
        if self.side_since["side"] != lean:
            self.side_since = {"side": lean, "t": t}
        if self.sit_out or not (cfg["entry_min_sec"] <= t <= cfg["entry_max_sec"]) \
                or self.n_tr >= cfg["max_trades_per_window"]:
            return
        if self.pause_until and now >= self.pause_until:
            self.pause_until, self.loss_streak = 0.0, 0
        q = qu
        if q is None:
            return
        sig = S.momentum_signal(cfg, move, left, EST_VOL)
        k = int(cfg["knife_window_sec"])
        prev = self.hist[-1 - k] if len(self.hist) > k else None
        drop = {s: ((prev[s.lower()] - q[s.lower()]) if prev else 0.0) for s in ("UP", "DOWN")}
        ctx = {"elapsed": t, "move": move, "signal": sig, "quote": q, "prices": self.raws[-150:],
               "target": self.usT, "rets": self.rets, "recent_outcomes": self.outcomes[-5:],
               "side_held": (t - self.side_since["t"]) if self.side_since["side"] == sig["side"] and sig["side"] else 0.0,
               "odds_drop": drop, "n_trades": self.n_tr, "n_losses": self.n_loss, "last_exit_loss": self.last_exit_loss,
               "since_exit": self.since_exit, "side_blocked": self.blocked, "position": False, "paused": False,
               "partial": False, "entry_blocked": False, "pause_left": max(0.0, self.pause_until - now), "live": False,
               "est_vol_pct": EST_VOL}
        side, p, edge, G, _ = S.evaluate_entry(cfg, ctx)
        if any(not g["ok"] for g in G):
            return
        self.n_tr += 1
        self.stats["signals"] += 1
        self._enter(t, now, side, qm, qu, p, edge)

    def _enter(self, t: int, now: float, side: str, qm, qu, p, edge) -> None:
        cfg = self.cfg
        if qu is None:
            self.stats["no_us_price"] += 1
            self.events.append(f"skipped Winston's {side} buy: no Polymarket US price right now")
            return
        ask, bid = qu[side.lower() + "_ask"], qu[side.lower() + "_bid"]
        # skip only when US costs more than main (a cheaper US price is a better buy, not a reason to skip)
        m_ask = S.fill_px(qm, side, "buy") if qm else None
        if self.v["max_gap"] and m_ask is not None and ask - m_ask > self.v["max_gap"] + 1e-9:
            self.stats["skipped_gap"] += 1
            self.events.append(f"skipped Winston's {side} buy: US asks {ask:.2f}, {round((ask - m_ask) * 100)} pts "
                               f"above main's {m_ask:.2f}")
            return
        if not (cfg["min_entry_price"] <= ask <= cfg["max_entry_price"]):
            self.stats["skipped_us_price"] += 1
            self.events.append(f"skipped Winston's {side} buy: US asks {ask:.2f}, outside "
                               f"{cfg['min_entry_price']:.2f}-{cfg['max_entry_price']:.2f}")
            return
        if self.v["entry"] == "maker":
            px = round(min(bid + self.v["improve"], ask - 0.01), 2)
            if px <= 0.01:
                return
            self.pend = {"side": side, "px": px, "t": t, "p": p, "edge": edge, "ws": self.ws}
            self.stats["maker_entry_posted"] += 1
            self.events.append(f"resting buy {side} at {px:.2f} (ask {ask:.2f})")
        else:
            self._open(side, ask, t, now, p, edge, taker=True)

    def _pending(self, t: int, now: float, qu) -> None:
        pd = self.pend
        if qu is not None:
            ask = qu[pd["side"].lower() + "_ask"]
            if ask <= pd["px"] - (0.01 if self.v["strict"] else 0.0) + 1e-9:
                self.pend = None
                self.stats["maker_entry_filled"] += 1
                self._open(pd["side"], pd["px"], t, now, pd["p"], pd["edge"], taker=False)
                return
        if t - pd["t"] >= self.v["maker_wait"]:
            self.pend = None
            self.stats["maker_entry_missed"] += 1
            self.events.append(f"resting buy {pd['side']} at {pd['px']:.2f} not filled in {self.v['maker_wait']}s, cancelled")

    def _open(self, side: str, px: float, t: int, now: float, p, edge, taker: bool) -> None:
        top = px
        dp = getattr(self, "depth", None)  # live account: fill through the real book (the lab has only the top)
        if taker and dp:
            r = dp(side, "buy", self.stake / px)
            if r:
                px = r[0]
            for s_ in (10, 25, 50, 100):  # what other stake sizes would have paid above the best price, in pts
                r2 = dp(side, "buy", s_ / top)
                if r2:
                    self.stats[f"slip_in_{s_}"] += (r2[0] - r2[1]) * 100
            self.stats["depth_n"] += 1
        c = self.stake / px
        self.pos = {"side": side, "entry": round(px, 4), "shares": c, "stake": self.stake, "opened_at": now, "peak": px,
                    "top_in": round(top, 4),
                    "inval_since": None, "t_in": t, "p": p, "edge": edge, "ws": self.ws,
                    "fee_in": round(self._fee(c, px), 4) if taker else 0.0, "maker_in": not taker}
        m = getattr(self, "last_qm", None)
        ref = S.fill_px(m, side, "buy") if m else px  # the same buy on the main market, for exit_on "main_rules"
        self.pos["ref"] = {"side": side, "entry": round(ref, 4), "opened_at": now, "peak": ref, "inval_since": None,
                           "tp_since": None}
        if self.v["tp"] == "maker":
            self.pos["tp_px"] = round(min(px + self.cfg["take_profit"], 0.99), 2)
        self.events.append(f"BUY {side} at {px:.2f} ({'resting order, no fee' if not taker else 'taking the ask'})"
                           + (f", resting sell at {self.pos['tp_px']:.2f}" if self.pos.get("tp_px") else ""))

    def _manage(self, t: int, now: float, qu, move: float) -> None:
        pos = self.pos
        if qu is None:  # can't see the US book this second
            return
        bid = qu[pos["side"].lower() + "_bid"]
        if pos.get("sell_asap"):
            self._close(bid, f"sold with Winston ({pos['sell_asap']})", t, taker=True)
            return
        xp = pos.get("exit_pend")
        if xp:
            if bid >= xp["px"] + (0.01 if self.v["strict"] else 0.0) - 1e-9:
                self.stats["maker_exit_filled"] += 1
                self._close(xp["px"], self._why(xp["why"], resting=True), t, taker=False)
            elif t - xp["t"] >= self.v["exit_maker_wait"] or (
                    self.v.get("exit_maker_guard") and bid < xp.get("bid0", 0.0) - 1e-9):
                # waited long enough, or (guard) the bid is slipping below where it was when Winston sold
                self.stats["maker_exit_missed"] += 1
                self._close(bid, self._why(xp["why"]), t, taker=True)
            return
        if pos.get("tp_px") and bid >= pos["tp_px"] + (0.01 if self.v["strict"] else 0.0) - 1e-9:
            self._close(pos["tp_px"], "take profit (resting sell)", t, taker=False)
            self.stats["maker_tp_filled"] += 1
            return
        if self.v["decide"] == "main" and self.v["exit_on"] == "main":
            es, qm = self.v.get("early_stop"), getattr(self, "last_qm", None)
            if es and qm and pos["ref"]["entry"] - qm[pos["side"].lower()] >= es - 1e-9:
                # the US book falls further than main in a drop: get out once main is es points down
                self._close(bid, "early stop (main price down)", t, taker=True)
            return  # else it sells when main Winston sells (or the resting sell fills first, or the round settles)
        recent = (self.raws if self.v["decide"] == "us" else self.prices)[-12:]
        if self.v["exit_on"] == "main_rules" and self.v["decide"] == "main":
            # Winston's exit rules (with this account's changes) judged on the main market's prices, sold on US
            qm = getattr(self, "last_qm", None)
            if qm is None:
                return
            reason, _ = S.exit_reason(self.ecfg, pos["ref"], qm, t, move, now, True, recent)
            if reason and self.v.get("exit_maker_wait") and reason.startswith("take profit"):
                pos["exit_pend"] = {"px": qu[pos["side"].lower() + "_ask"], "bid0": bid, "t": t, "why": reason}
                return
        else:
            reason, _ = S.exit_reason(self.ecfg, pos, qu, t, move, now, True, recent)
        if reason:
            self._close(bid, reason, t, taker=True)

    def _why(self, why: str, resting: bool = False) -> str:
        if self.v["exit_on"] == "main":
            return f"sold with Winston ({why}{', resting sell' if resting else ''})"
        return why + (" (resting sell)" if resting else "")

    def _close(self, px: float, reason: str, t: int, taker: bool) -> Dict[str, Any]:
        pos = self.pos
        dp = getattr(self, "depth", None)
        if taker and dp:  # selling the whole position walks down the bids
            r = dp(pos["side"], "sell", pos["shares"])
            if r:
                self.stats["slip_out"] += (r[1] - r[0]) * 100
                self.stats["slip_out_n"] += 1
                px = r[0]
        fee_out = self._fee(pos["shares"], px) if taker else 0.0
        pnl = pos["shares"] * (px - pos["entry"]) - pos["fee_in"] - fee_out
        tr = {"side": pos["side"], "entry": pos["entry"], "exit": round(px, 4), "pnl": round(pnl, 4),
              "fee": round(pos["fee_in"] + fee_out, 4), "stake": pos["stake"], "reason": reason, "t_in": pos["t_in"],
              "t_out": t, "ws": pos["ws"], "maker_in": pos.get("maker_in", False), "maker_out": not taker,
              "opened_at": pos["opened_at"], "closed_at": pos["ws"] + t}
        self.trades.append(tr)
        self.last_exit_loss, self.since_exit = pnl < 0, 0
        if pnl > 0:
            self.loss_streak = 0
        else:
            self.loss_streak += 1
            self.n_loss += 1
            self.blocked.add(pos["side"])
            if self.cfg["streak_pause_windows"] > 0 and self.loss_streak >= self.cfg["loss_streak_pause"]:
                self.pause_until = pos["ws"] + (1 + self.cfg["streak_pause_windows"]) * WINDOW
        self.events.append(f"SELL {pos['side']} at {px:.2f} ({reason}) ${pnl:+.2f} after ${tr['fee']:.2f} fees")
        self.pos = None
        return tr


# ------------------------------------------------------------------- data ----
def load_us_windows(paths: List[Path], min_us: int = 150) -> List[Dict[str, Any]]:
    """Rounds recorded with Polymarket US prices: every second carries the main feed (btc re-based on the main
    target, as in lab.py), the raw Coinbase price, and the US Up bid/ask when known (kept up to 3 s)."""
    by: Dict[int, Dict[int, Dict[str, Any]]] = defaultdict(dict)
    targets: Dict[int, float] = {}
    usT: Dict[int, float] = {}
    for path in paths:
        if not path.exists():
            continue
        with path.open() as f:
            for line in f:
                if '"usb"' not in line and '"usT"' not in line:
                    continue
                try:
                    r = json.loads(line)
                except ValueError:
                    continue
                ws = r.get("ws")
                if ws is None or r.get("btc") is None:
                    continue
                i = int(r["ts"] - ws)
                if not 0 <= i < WINDOW:
                    continue
                rec = by[ws].setdefault(i, {})
                row = A.row_of(r)
                if row:
                    rec.update(row)
                    targets[ws] = r["target"]
                rec["raw"] = r["btc"]
                if r.get("usb") is not None and r.get("usa") is not None:
                    rec["usb"], rec["usa"] = r["usb"], r["usa"]
                if r.get("usT"):
                    usT[ws] = r["usT"]
    official: Dict[int, bool] = {}  # the exchange's own results (us_results.jsonl, written by Winston since Dec 2)
    for path in paths:
        try:
            for line in (path.parent / "us_results.jsonl").read_text().splitlines():
                o = json.loads(line)
                if o.get("v") == 2:  # only results read from the resolved market's 1/0 prices
                    official[int(o["ws"])] = bool(o["up_won"])
        except Exception:  # noqa: BLE001
            pass
        break
    wins = []
    for ws in sorted(by):
        rows = by[ws]
        if ws not in targets or ws not in usT or sum(1 for x in rows.values() if "usb" in x) < min_us:
            continue
        T = targets[ws]
        sec: List[Optional[Dict[str, Any]]] = []
        main = us = None
        us_t, raw = -99, None
        for i in range(WINDOW):
            x = rows.get(i, {})
            if "gap" in x:
                main = {"btc": x["gap"] + T, "up": x["up"], "down": x["down"], "ub": x["ub"], "ua": x["ua"],
                        "db": x["db"], "da": x["da"]}
            if "usb" in x:
                us, us_t = (x["usb"], x["usa"]), i
            if "raw" in x:
                raw = x["raw"]
            if main is None:
                sec.append(None)
                continue
            fresh = us if i - us_t <= 3 else None
            sec.append({**main, "raw": raw, "usb": fresh[0] if fresh else None, "usa": fresh[1] if fresh else None})
        last = [s["raw"] for s in sec[WINDOW - 60:] if s and s.get("raw")]
        est = (sum(last) / len(last) >= usT[ws]) if len(last) >= 30 else None
        off = official.get(ws)
        wins.append({"ws": ws, "target": T, "usT": usT[ws], "sec": sec, "est_up_won": est,
                     "up_won": off if off is not None else est, "official": off is not None})
    return wins


def load_follow(d: Path, wins: List[Dict[str, Any]]) -> Dict[int, Dict[str, Any]]:
    """Main Winston's real trades (the owner's, from desk_state.json) in the recorded rounds: the second it bought
    each side and the second it sold (with its reason), so the lab buys and sells exactly when it did."""
    try:
        trades = json.loads((d / "desk_state.json").read_text()).get("trades", [])
    except Exception:  # noqa: BLE001
        trades = []
    have = {W["ws"] for W in wins}
    out: Dict[int, Dict[str, Any]] = {}
    for tr in trades:
        if tr.get("manual") or tr.get("mode") not in ("paper", "live") or not tr.get("opened_at"):
            continue
        ws = int(tr.get("window_start") or tr["opened_at"] // WINDOW * WINDOW)
        if ws not in have:
            continue
        f = out.setdefault(ws, {"buy": {}, "sell": {}, "pnl": 0.0, "n": 0})
        f["buy"][int(tr["opened_at"] - ws)] = tr["side"]
        if tr.get("closed_at") and tr["closed_at"] - ws < WINDOW and not tr.get("settled"):
            f["sell"][int(tr["closed_at"] - ws)] = str(tr.get("reason") or "sold")
        f["pnl"] += float(tr.get("pnl") or 0.0)
        f["n"] += 1
    return out


# Winston's buys and sells are filled at the first US price recorded AFTER them (the next second). The recorded
# price for the same second is a snapshot from up to a second earlier, and in the fast moves where Winston trades
# it was 1-2.5 pts too kind on each side (Dec 2: US paper account on the live stream vs the same seconds' snapshot).
FOLLOW_LAG = 1


def replay(wins: List[Dict[str, Any]], cfg: Dict[str, Any], v: Dict[str, Any],
           follow: Optional[Dict[int, Dict[str, Any]]] = None, lag: int = FOLLOW_LAG) -> USPaper:
    eng = USPaper(cfg, v)
    for W in wins:
        eng.new_round(W["ws"], W["target"], W["usT"])
        f = (follow or {}).get(W["ws"]) or {"buy": {}, "sell": {}}
        for t in range(WINDOW):
            eng.step(t, W["sec"][t], f["buy"].get(t - lag), f["sell"].get(t - lag))
        eng.end_round(W["up_won"])
    return eng


# ------------------------------------------------------------------- lab ----
NOQ = {"rev_exit_pct": 0.0}
WITH = {"exit_on": "main"}
CHECK = "Check: Winston's real trades replayed on the main market (no fees)"
VARIANTS: List[tuple] = [
    (CHECK, {"venue": "main", "exit_on": "main"}),
    ("Like shadow mode: instant buy, sell when Winston sells", {**WITH}),
    ("Instant buy, resting sell at the target, else sell with Winston", {**WITH, "tp": "maker"}),
    ("Instant buy, resting sell, US exit rules, no quick exit", {"tp": "maker", "cfg": NOQ}),
    ("Instant buy, resting sell, US exit rules", {"tp": "maker"}),
    ("Instant buy and sell, US exit rules", {}),
    ("Sell with Winston, take profits with a resting sell at the ask (3s)", {**WITH, "exit_maker_wait": 3}),
    ("Sell with Winston, resting take-profit sell (3s), sell at once if the bid slips",
     {**WITH, "exit_maker_wait": 3, "exit_maker_guard": True}),
    ("Winston's exit rules on main prices", {"exit_on": "main_rules"}),
    ("Winston's exit rules on main prices, no quick exit", {"exit_on": "main_rules", "cfg": NOQ}),
    ("Resting buy at the bid (10s), resting sell, else sell with Winston",
     {**WITH, "entry": "maker", "maker_wait": 10, "tp": "maker"}),
    ("Resting buy (10s), resting sell, US exit rules, no quick exit",
     {"entry": "maker", "maker_wait": 10, "tp": "maker", "cfg": NOQ}),
    ("Resting sell at 15 pts, else sell with Winston", {**WITH, "tp": "maker", "cfg": {"take_profit": 0.15}}),
    ("Skip when US costs 2+ pts more, resting sell, else sell with Winston",
     {**WITH, "tp": "maker", "max_gap": 0.02}),
    ("Skip when US costs 5+ pts more, sell with Winston, profit sells rest 3s",
     {**WITH, "max_gap": 0.05, "exit_maker_wait": 3}),
    ("Skip when US costs 8+ pts more, sell with Winston, profit sells rest 3s",
     {**WITH, "max_gap": 0.08, "exit_maker_wait": 3}),
    ("Skip 5+ pts dearer, rest profit sells 3s, early stop when main is 3 pts down",
     {**WITH, "max_gap": 0.05, "exit_maker_wait": 3, "early_stop": 0.03}),
    ("Skip 5+ pts dearer, rest profit sells 3s, early stop when main is 4 pts down",
     {**WITH, "max_gap": 0.05, "exit_maker_wait": 3, "early_stop": 0.04}),
    ("Only buy at 65%+ on US, resting sell, else sell with Winston",
     {**WITH, "tp": "maker", "cfg": {"min_entry_price": 0.65}}),
    ("Hold to the end: model beats the US price by 4+ pts (60-240s)", {"decide": "fair", "fair_edge": 0.04}),
    ("Hold to the end: model beats the US price by 7+ pts (60-240s)", {"decide": "fair", "fair_edge": 0.07}),
    ("Hold to the end: model beats the US price by 10+ pts (60-240s)", {"decide": "fair", "fair_edge": 0.10}),
    ("Hold to the end: model beats the US price by 15+ pts (60-240s)", {"decide": "fair", "fair_edge": 0.15}),
    ("Hold to the end: 7+ pts, late (150-270s)", {"decide": "fair", "fair_edge": 0.07, "fair_from": 150, "fair_to": 270}),
    ("Hold to the end: 7+ pts, early (20-150s)", {"decide": "fair", "fair_edge": 0.07, "fair_from": 20, "fair_to": 150}),
    ("Hold to the end: 7+ pts, sell if the model drops under 25%",
     {"decide": "fair", "fair_edge": 0.07, "fair_stop": 0.25}),
    ("Hold to the end: 7+ pts, stop under 25%, US price 85c max",
     {"decide": "fair", "fair_edge": 0.07, "fair_stop": 0.25, "fair_max": 0.85}),
    ("Hold to the end: 7+ pts, stop under 35%, US price 85c max",
     {"decide": "fair", "fair_edge": 0.07, "fair_stop": 0.35, "fair_max": 0.85}),
    ("Hold to the end: 7+ pts, stop under 45%, US price 85c max",
     {"decide": "fair", "fair_edge": 0.07, "fair_stop": 0.45, "fair_max": 0.85}),
    ("Hold to the end: 7+ pts, no stop, US price 85c max",
     {"decide": "fair", "fair_edge": 0.07, "fair_max": 0.85}),
    ("Hold to the end: 4+ pts (60-240s), US price 85c max", {"decide": "fair", "fair_edge": 0.04, "fair_max": 0.85}),
    ("Decide on Polymarket US itself, instant", {"decide": "us"}),
    ("Decide on Polymarket US itself, resting sell, no quick exit", {"decide": "us", "tp": "maker", "cfg": NOQ}),
]


def summarize(eng: USPaper, wins: List[Dict[str, Any]]) -> Dict[str, Any]:
    T = eng.trades
    half = wins[len(wins) // 2]["ws"] if wins else 0

    def part(rows):
        return {"n": len(rows), "pnl": round(sum(t["pnl"] for t in rows), 2)}
    st = eng.stats
    ex: Dict[str, Dict[str, Any]] = {}
    for t in T:
        k = t["reason"]
        if k.startswith("sold with Winston ("):  # by Winston's own reason: which of its sells work on US
            k = "with Winston: " + k[len("sold with Winston ("):].rstrip(")").split(",")[0]
            if t.get("maker_out"):
                k += " (resting)"
        e = ex.setdefault(k, {"n": 0, "pnl": 0.0})
        e["n"] += 1
        e["pnl"] = round(e["pnl"] + t["pnl"], 2)
    out = {"n": len(T), "pnl": round(sum(t["pnl"] for t in T), 2), "fees": round(sum(t["fee"] for t in T), 2),
           "win_rate": round(sum(t["pnl"] > 0 for t in T) / len(T) * 100, 1) if T else 0.0,
           "avg": round(sum(t["pnl"] for t in T) / len(T), 2) if T else 0.0,
           "older": part([t for t in T if t["ws"] < half]), "newer": part([t for t in T if t["ws"] >= half]),
           "exits": dict(sorted(ex.items(), key=lambda kv: -kv[1]["n"])[:8]),
           "avg_entry": round(sum(t["entry"] for t in T) / len(T), 3) if T else None,
           "maker_buys": {"posted": st["maker_entry_posted"], "filled": st["maker_entry_filled"]},
           "maker_sells": st["maker_tp_filled"] + st["maker_exit_filled"],
           "maker_exit": {"filled": st["maker_exit_filled"], "missed": st["maker_exit_missed"]},
           "no_us_price": st["no_us_price"],
           "skipped": st["skipped_gap"] + st["skipped_us_price"], "busy": st["busy"]}
    return out


def calibration(wins: List[Dict[str, Any]]) -> Dict[int, Dict[str, Any]]:
    """Who predicts US rounds better at a given second: the model (BTC vs the US start, recent volatility) or the US
    market's own price (mid)? Brier score: the average squared miss, lower is better (always saying 50% scores 0.25).
    If the market scores better, a 'model beats the price' edge is mostly the model being wrong."""
    out: Dict[int, Dict[str, Any]] = {}
    for t in (60, 120, 180, 240, 280):
        bm = bk = 0.0
        n = 0
        for W in wins:
            if W["up_won"] is None or not W.get("usT"):
                continue
            r = W["sec"][t]
            if not r or r.get("usb") is None or r.get("usa") is None or not r.get("raw"):
                continue
            eng = USPaper.__new__(USPaper)  # just the model: no account needed
            eng.usT = W["usT"]
            eng.raws = [x["raw"] for x in W["sec"][:t + 1] if x and x.get("raw")]
            pm = eng.fair_p_up(t)
            if pm is None:
                continue
            o = 1.0 if W["up_won"] else 0.0
            bm += (pm - o) ** 2
            bk += ((r["usb"] + r["usa"]) / 2 - o) ** 2
            n += 1
        if n:
            out[t] = {"n": n, "model": round(bm / n, 4), "market": round(bk / n, 4)}
    return out


def run(d: Path, cfg: Dict[str, Any], say=print) -> Dict[str, Any]:
    t0 = time.time()
    wins = load_us_windows([d / "ticks.jsonl.1", d / "ticks.jsonl"])
    rep: Dict[str, Any] = {"generated": int(time.time()), "rounds": len(wins), "tests": []}
    if not wins:
        rep["note"] = "No rounds recorded with Polymarket US prices yet."
        return rep
    rep["from"], rep["to"] = wins[0]["ws"], wins[-1]["ws"] + WINDOW
    rep["hours"] = round(len(wins) * WINDOW / 3600, 1)
    cal = calibration(wins)
    rep["calibration"] = cal
    if cal:
        say("USLAB who predicts US rounds better (Brier, lower is better; 0.25 = coin flip): " + " | ".join(
            f"{t}s model {c['model']:.3f} vs US market {c['market']:.3f} (n{c['n']})" for t, c in cal.items()))
    follow = load_follow(d, wins)
    offs = [W for W in wins if W.get("official")]
    if offs:
        same = sum(1 for W in offs if W["est_up_won"] == W["up_won"])
        rep["official"] = {"n": len(offs), "estimate_right": same}
        say(f"USLAB official Polymarket US results for {len(offs)} of {len(wins)} rounds (used instead of the estimate); "
            f"Winston's estimate matched {same} of them")
    real_n, real_pnl = sum(f["n"] for f in follow.values()), round(sum(f["pnl"] for f in follow.values()), 2)
    rep["real"] = {"n": real_n, "pnl": real_pnl}
    say(f"USLAB {len(wins)} rounds with Polymarket US prices ({rep['hours']} h); main Winston traded {real_n} times "
        f"in them for ${real_pnl:+.2f} (paper)")
    for label, v in VARIANTS:
        eng = replay(wins, cfg, v, follow)
        s = summarize(eng, wins)
        # the fee rate at which this way of trading breaks even: profit before fees / fees per unit of fee rate
        gross = s["pnl"] + s["fees"]
        s["breakeven_fee"] = round(gross / (s["fees"] / US_FEE), 4) if s["fees"] > 0 and gross > 0 else (
            None if s["fees"] <= 0 else 0.0)
        if label.startswith(("Like shadow", "Skip when US costs 5+")):
            # by time of day (Pacific, 4-hour blocks): profit before fees shows where the edge is, after fees what's left
            blocks: Dict[str, List[float]] = {}
            for tr in eng.trades:
                h = int(((tr["opened_at"] - 8 * 3600) // 3600) % 24) // 4 * 4
                b = blocks.setdefault(f"{h % 12 or 12}{'a' if h < 12 else 'p'}", [0, 0.0, 0.0])
                b[0] += 1
                b[1] += tr["pnl"]
                b[2] += tr["pnl"] + tr["fee"]
            s["by_time"] = {k: {"n": b[0], "pnl": round(b[1], 2), "before_fees": round(b[2], 2)} for k, b in blocks.items()}
            say(f"USLAB {label[:40]} by time of day (Pacific, 4 h from): " + " | ".join(
                f"{k} n{b['n']} ${b['pnl']:+.0f} (before fees ${b['before_fees']:+.0f})" for k, b in s["by_time"].items()))
        rep["tests"].append({"label": label, "v": v, **s, "check": label == CHECK})
        say(f"USLAB {label}: {s['n']} trades ${s['pnl']:+.2f} (fees ${s['fees']:.2f}, win {s['win_rate']}%, "
            f"halves ${s['older']['pnl']:+.0f}/${s['newer']['pnl']:+.0f}, avg buy {s['avg_entry']})"
            + (f" | resting buys filled {s['maker_buys']['filled']}/{s['maker_buys']['posted']}"
               if s['maker_buys']['posted'] else "")
            + (f" | resting sells filled {s['maker_sells']}" if s["maker_sells"] else "")
            + (f" | no US price {s['no_us_price']}, skipped {s['skipped']}" if s["no_us_price"] or s["skipped"] else "")
            + " | " + ", ".join(f"{k} n{e['n']} ${e['pnl']:+.0f}" for k, e in s["exits"].items())
            + ("" if label == CHECK or s.get("breakeven_fee") is None else
               " | loses even with no fees" if s["breakeven_fee"] == 0 else
               f" | breaks even at fee rate {s['breakeven_fee']}"))
    # the best: most money, positive in both halves, enough trades to mean something (the check isn't tradable)
    ok = [x for x in rep["tests"] if not x["check"] and x["n"] >= 20 and x["older"]["pnl"] > 0 and x["newer"]["pnl"] > 0]
    best = max(ok, key=lambda x: x["pnl"]) if ok else None
    rep["best"] = None if best is None else {"label": best["label"], "v": best["v"]}
    if best is not None:  # how much of the best result rests on the pessimistic fill rule
        opt = summarize(replay(wins, cfg, {**best["v"], "strict": False}, follow), wins)
        rep["best_if_fills_easier"] = {"pnl": opt["pnl"], "n": opt["n"]}
    # the old, too-kind timing (the snapshot from the same second), for comparison
    for x in rep["tests"]:
        if x["v"].get("decide") == "fair":
            continue  # its own buys already fill a second after the decision
        if x["label"].startswith("Like shadow") or (rep["best"] and x["label"] == rep["best"]["label"]):
            x["same_second"] = summarize(replay(wins, cfg, x["v"], follow, lag=0), wins)["pnl"]
            say(f"USLAB {x['label'][:60]}: ${x['pnl']:+.2f} filled a second later (used above) vs "
                f"${x['same_second']:+.2f} at the same second's snapshot")
    # the same trades at the API fee rate, and with the temporary 70% API rebate
    rep["fee_rates"] = {"now": US_FEE, "api": API_FEE, "api_rebate": round(API_FEE * (1 - API_REBATE), 4)}
    for x in rep["tests"]:
        if x["check"]:
            continue
        a = summarize(replay(wins, cfg, {**x["v"], "fee_k": API_FEE}, follow), wins)
        b = summarize(replay(wins, cfg, {**x["v"], "fee_k": API_FEE * (1 - API_REBATE)}, follow), wins)
        x["at_api"], x["at_api_rebate"] = a["pnl"], b["pnl"]
    say("USLAB at the API fee rate (0.0695) / with the 70% API rebate: " + " | ".join(
        f"{x['label'][:38]} ${x['at_api']:+.0f} / ${x['at_api_rebate']:+.0f}" for x in rep["tests"] if "at_api" in x))
    rep["note"] = ("Each test buys and sells when main Winston really did, filled at Polymarket US's first recorded "
                   "price after that moment (a second later), with its real fees; the first line replays the same "
                   "trades on the main market as a check. Resting orders count as filled only when the price moves a cent past them. The best is "
                   "the one that made the most while making money in both the older and the newer half of the data.")
    if rep["hours"] < 48:
        rep["note"] += f" Only {rep['hours']} hours recorded so far: treat this as early."
    try:  # the speed test (10-per-second data)
        import usfast
        rep["fast"] = usfast.run(d, say)
    except Exception as e:  # noqa: BLE001
        say(f"USFAST failed: {type(e).__name__}: {str(e)[:200]}")
    rep["runtime_sec"] = round(time.time() - t0, 1)
    say(f"USLAB best: {rep['best']['label'] if rep['best'] else 'none made money in both halves'} "
        f"({rep['runtime_sec']}s)")
    return rep


def main(d: Path) -> None:
    sys.path.insert(0, str(Path(__file__).parent))
    import lab  # noqa: E402  (shares the lab's way of reading the owner's settings)
    inp = d / "lab_input.json"
    try:
        cfg = lab.sim_cfg(json.loads(inp.read_text())["config"])
    except Exception:  # noqa: BLE001
        cfg = lab.sim_cfg({})
    rep = run(d, cfg)
    tmp = d / "us_lab_report.tmp"
    tmp.write_text(json.dumps(rep, default=str))
    tmp.replace(d / "us_lab_report.json")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
