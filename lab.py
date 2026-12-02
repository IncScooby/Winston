#!/usr/bin/env python3
"""
lab.py -- Winston's built-in research lab.

bot.py starts this in its OWN low-priority process (so it can never slow the trading engine), a couple of minutes
after boot and then twice a day. It reads what Winston has recorded in DATA_DIR and writes DATA_DIR/lab_report.json,
which the dashboard shows (Log tab, "Lab report") and GET /lab returns. A short summary is printed with a "LAB" prefix
so it also lands in the Railway logs.

What it answers
  1. Where the money is made and lost in the REAL paper/live trade history: by exit reason, entry price, entry
     second, side, time of day.
  2. How the market's odds react to BTC: at how many seconds of lag Polymarket's Up price follows a BTC move.
     A lag of 0 means the market is efficient at 1-second resolution and the edge must come from somewhere else.
  3. Replays of the recorded market (ticks.jsonl) through the SAME strategy.py code with the current settings, every
     preset, and one-change-at-a-time variants, each split into two halves (older / newer) so a lucky half shows up.

Honest limits (also written into the report): replays fill at the recorded bid/ask with no queue or latency,
the smart/Terry signal is replayed as momentum (Terry's history isn't recorded per second), and a few days of data is
a small sample. Treat a variant as better only if it wins in BOTH halves.

Usage: python lab.py DATA_DIR
"""
from __future__ import annotations

import json
import math
import sys
import time
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

import autopsy as A
import backtest as B
import strategy as S

WINDOW = S.WINDOW
TZ = ZoneInfo("America/Los_Angeles")
MAX_WINDOWS = 2500  # most recent rounds replayed (about 8-9 days)


def say(msg: str) -> None:
    print("LAB " + msg, flush=True)


# ------------------------------------------------------------------ trades ----
def _bucket(v: float, edges: List[float], fmt) -> str:
    for lo, hi in zip(edges, edges[1:]):
        if lo <= v < hi:
            return fmt(lo, hi)
    return fmt(edges[-2], edges[-1])


def _order(label: str):
    """Sort bucket labels by their first number ('45-90s' before '150-220s'), text labels after."""
    num = ""
    for ch in str(label):
        if ch.isdigit() or (ch == "." and num):
            num += ch
        elif num:
            break
    return (0, float(num)) if num else (1, str(label))


def _agg(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    n = len(rows)
    if not n:
        return {"n": 0}
    w = [t for t in rows if t["pnl"] > 0]
    l = [t for t in rows if t["pnl"] <= 0]
    stake = sum(t.get("stake") or 0 for t in rows) or 1.0
    pnl = sum(t["pnl"] for t in rows)
    return {"n": n, "win_rate": round(len(w) / n * 100, 1), "pnl": round(pnl, 2), "roi_pct": round(pnl / stake * 100, 2),
            "avg_win": round(sum(t["pnl"] for t in w) / max(1, len(w)), 2),
            "avg_loss": round(sum(t["pnl"] for t in l) / max(1, len(l)), 2),
            "avg_entry": round(sum(t["entry"] for t in rows) / n, 3)}


def trade_report(trades: List[Dict[str, Any]]) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for mode in ("paper", "live"):
        T = [t for t in trades if t.get("mode") == mode and t.get("entry") and "pnl" in t]
        if not T:
            continue
        for t in T:
            t["_sec"] = max(0.0, (t.get("opened_at") or 0) - (t.get("window_start") or 0))
        groups = {
            "exit reason": lambda t: str(t.get("reason", "?")).split(" (")[0],
            "entry price": lambda t: _bucket(t["entry"], [0, .5, .6, .7, .8, .9, 1.01],
                                             lambda a, b: f"{int(a * 100)}-{min(100, int(b * 100))}%"),
            "entry second": lambda t: _bucket(t["_sec"], [0, 15, 45, 90, 150, 220, 301], lambda a, b: f"{a}-{b}s"),
            "side": lambda t: t.get("side", "?"),
            "time of day (PT)": lambda t: _bucket(datetime.fromtimestamp(t["closed_at"], TZ).hour, [0, 6, 12, 18, 24],
                                                  lambda a, b: f"{a:02d}-{b:02d}h"),
            "signal": lambda t: t.get("signal_source", "?"),
            "price source": lambda t: t.get("price_source", "?"),
            # bought, then sold at 97c+ within 10 s: in a 5-minute market that is almost always a stale entry price
            "jump to 97c+ in 10s": lambda t: "yes" if (t.get("exit") or 0) >= 0.97 and (t.get("held_sec") or 99) <= 10
            else "no",
        }
        m: Dict[str, Any] = {"all": _agg(T), "last 50": _agg(T[-50:])}
        for name, fn in groups.items():
            g = defaultdict(list)
            for t in T:
                g[fn(t)].append(t)
            m[name] = {k: _agg(v) for k, v in sorted(g.items(), key=lambda kv: _order(kv[0]))}
        losers = sorted((t for t in T if t["pnl"] <= 0), key=lambda t: t["pnl"])[:8]
        m["worst"] = [{"pnl": round(t["pnl"], 2), "entry": round(t["entry"], 3), "exit": round(t.get("exit") or 0, 3), "reason": t.get("reason"),
                       "sec": round(t["_sec"]), "held": t.get("held_sec"), "side": t.get("side")} for t in losers]
        out[mode] = m
    return out


# ------------------------------------------------------------------- ticks ----
def load_windows(paths: List[Path], max_windows: int = MAX_WINDOWS) -> List[Dict[str, Any]]:
    """Memory-friendly version of backtest.load_ticks: keeps only the fields the simulator reads."""
    by: Dict[int, Dict[int, dict]] = defaultdict(dict)
    targets: Dict[int, float] = {}
    for p in paths:
        if not p.exists():
            continue
        with p.open() as f:
            for line in f:
                try:
                    r = json.loads(line)
                except ValueError:
                    continue
                row = A.row_of(r)  # gap to this row's own target (Terry's target may be adopted later); re-based below
                if row is None:
                    continue
                ws, i = r["ws"], int(r["ts"] - r["ws"])
                if not 0 <= i < WINDOW:
                    continue
                targets[ws] = r["target"]  # last row wins: the round's final target
                by[ws][i] = row
    wins = []
    for ws in sorted(by)[-max_windows:]:
        W = A.build_window(ws, by.pop(ws), targets[ws])
        if W is not None:
            wins.append(W)
    return wins


def streak_study(wins: List[Dict[str, Any]], rounds: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Do past rounds predict the next one? Hit rates of simple 'next round goes the same way' guesses
    (50% = no better than a coin flip)."""
    outs, prev = [], None
    seqs: List[List[str]] = []
    for W in wins:
        if prev is not None and W["ws"] - prev != WINDOW:
            seqs.append(outs)
            outs = []
        prev = W["ws"]
        outs.append("UP" if W["sec"][-1]["btc"] >= W["target"] else "DOWN")
    seqs.append(outs)

    def rate(n: int, fade: bool = False):
        hit = tot = 0
        for sq in seqs:
            for i in range(n, len(sq)):
                lean = S.recent_lean(sq[i - n:i], None, n)
                if lean is None:
                    continue
                guess = lean if not fade else ("DOWN" if lean == "UP" else "UP")
                tot += 1
                hit += guess == sq[i]
        return {"right": round(hit / tot * 100, 1) if tot else None, "rounds": tot}
    res = {"same as last round": rate(1), "same as last 3 (majority)": rate(3), "same as last 5 (majority)": rate(5),
           "up share": round(sum(o == "UP" for sq in seqs for o in sq) / max(1, sum(len(sq) for sq in seqs)) * 100, 1)}
    # Terry's final lean in round t vs the result of round t+1 (only rounds where it was recorded, back to back)
    hit = tot = 0
    for a, b in zip(rounds, rounds[1:]):
        if b.get("ws", 0) - a.get("ws", 0) == WINDOW and a.get("terry_lean") in ("UP", "DOWN") and b.get("outcome"):
            tot += 1
            hit += a["terry_lean"] == b["outcome"]
    res["Terry's last lean -> next round"] = {"right": round(hit / tot * 100, 1) if tot else None, "rounds": tot}
    return res


def vol_profile(wins: List[Dict[str, Any]]) -> Dict[str, Any]:
    """How jumpy BTC was per round (same measure as the 'Skip when BTC is jumpy' setting), overall vs the last 3h."""
    per = []
    for W in wins:
        p = [s["btc"] for s in W["sec"] if s]
        r = [(b - a) / a * 100 for a, b in zip(p, p[1:]) if a]
        v = S.vol_5m(r)
        if v is not None:
            per.append(v)

    def pct(xs, q):
        xs = sorted(xs)
        return round(xs[min(len(xs) - 1, int(q * len(xs)))], 4) if xs else None
    recent = per[-36:]
    return {"median_all": pct(per, 0.5), "p80_all": pct(per, 0.8), "median_last_3h": pct(recent, 0.5),
            "p80_last_3h": pct(recent, 0.8)}


def lag_study(wins: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Correlation between a 1-second BTC move and the Up price change L seconds later (L = 0..6).
    The L with the highest correlation is how long the market takes to react."""
    xs: Dict[int, List[float]] = {L: [] for L in range(7)}
    ys: Dict[int, List[float]] = {L: [] for L in range(7)}
    for W in wins:
        sec = W["sec"]
        for t in range(1, WINDOW - 7):
            a, b = sec[t - 1], sec[t]
            if not a or not b or not a["btc"]:
                continue
            d_btc = (b["btc"] - a["btc"]) / a["btc"] * 100
            if d_btc == 0:
                continue
            for L in range(7):
                c, d = sec[t + L - 1], sec[t + L]
                if c and d:
                    xs[L].append(d_btc)
                    ys[L].append(d["up"] - c["up"])

    def corr(x, y):
        n = len(x)
        if n < 50:
            return None
        mx, my = sum(x) / n, sum(y) / n
        sxy = sum((a - mx) * (b - my) for a, b in zip(x, y))
        sx = math.sqrt(sum((a - mx) ** 2 for a in x))
        sy = math.sqrt(sum((b - my) ** 2 for b in y))
        return round(sxy / (sx * sy), 3) if sx and sy else None

    cs = {L: corr(xs[L], ys[L]) for L in range(7)}
    valid = {L: c for L, c in cs.items() if c is not None}
    peak = max(valid, key=valid.get) if valid else None
    return {"corr_by_lag_sec": cs, "peak_lag_sec": peak, "samples": len(xs[0]),
            "meaning": ("Highest correlation at lag 0 = the odds move in the same second as BTC (little lag to exploit). "
                        "A peak at 1-3s = the odds trail BTC, which is the edge a fast scalper lives on.")}


# --------------------------------------------------------------- backtests ----
def sim_cfg(base: Dict[str, Any]) -> Dict[str, Any]:
    c = {**B.V7, **base}
    c["signal_source"] = "momentum"  # replay can only rebuild the momentum signal
    c["live_trading"] = False
    c["paused"] = False
    return c


def run(wins: List[Dict[str, Any]], cfg: Dict[str, Any]) -> Dict[str, Any]:
    half = len(wins) // 2
    out = {}
    parts = [("all", wins), ("older half", wins[:half]), ("newer half", wins[half:]), ("last 3 hours", wins[-36:])]
    for name, part in parts:
        r = B.simulate(part, cfg)
        s = B.summarize(r)
        out[name] = {"n": s["n"], "win_rate": round(s["wr"] * 100, 1), "roi_pct": round(s["roi"] * 100, 2),
                     "pnl": round(s["pnl"], 2), "max_dd": round(s["dd"], 2), "avg_win": round(s["avg_w"], 2),
                     "avg_loss": round(s["avg_l"], 2), "breakeven_wr": round(s["be"] * 100, 1),
                     "trades_per_round": round(s["per_win"], 2)}
        if name == "all":
            out["exits"] = dict(Counter(t["reason"] for t in r["trades"]).most_common(6))
            ev = max(1, r["evals"])
            out["blocked_by"] = {k: round(v / ev * 100) for k, v in r["rejects"].most_common(5)}
    return out


VARIANTS = [  # (label, change) applied one at a time to the CURRENT settings
    ("stop 4 pts", {"stop_loss": 0.04}), ("stop 8 pts", {"stop_loss": 0.08}), ("stop 12 pts", {"stop_loss": 0.12}),
    ("take profit 4 pts", {"take_profit": 0.04}), ("take profit 8 pts", {"take_profit": 0.08}),
    ("take profit 10 pts", {"take_profit": 0.10}),
    ("max price 70%", {"max_entry_price": 0.70}), ("max price 78%", {"max_entry_price": 0.78}),
    ("min price 45%", {"min_entry_price": 0.45}),
    ("gap exit after 0.5s", {"inval_hold_sec": 0.5}), ("gap exit after 3s", {"inval_hold_sec": 3.0}),
    ("gap exit buffer 0", {"inval_buffer_pct": 0.0}), ("gap exit buffer 0.03%", {"inval_buffer_pct": 0.03}),
    ("enter only first 120s", {"entry_max_sec": 120}), ("enter only first 200s", {"entry_max_sec": 200}),
    ("win chance 70%+", {"min_win_prob": 0.70}), ("edge 5 pts+", {"min_edge": 0.05}),
    ("confirm 1s", {"confirm_sec": 1.0}), ("confirm 4s", {"confirm_sec": 4.0}),
    ("2 trades per round", {"max_trades_per_window": 2}), ("min BTC move 0.01%", {"min_btc_move": 0.01}),
    ("start entering at 30s", {"entry_min_sec": 30}), ("start entering at 45s", {"entry_min_sec": 45}),
    ("quick exit 0.02% in 2s", {"rev_exit_pct": 0.02, "rev_window_sec": 2}),
    ("quick exit 0.03% in 3s", {"rev_exit_pct": 0.03, "rev_window_sec": 3}),
    ("quick exit 0.04% in 3s", {"rev_exit_pct": 0.04, "rev_window_sec": 3}),
    ("quick exit 0.05% in 5s", {"rev_exit_pct": 0.05, "rev_window_sec": 5}),
    ("quick exit 0.03% + stop 8", {"rev_exit_pct": 0.03, "rev_window_sec": 3, "stop_loss": 0.08}),
    ("follow last 1 round", {"follow_recent_rounds": 1}), ("follow last 2 rounds", {"follow_recent_rounds": 2}),
    ("follow last 3 rounds", {"follow_recent_rounds": 3}), ("follow last 5 rounds", {"follow_recent_rounds": 5}),
    ("fade last 1 round", {"follow_recent_rounds": 1, "recent_fade": True}),
    ("fade last 3 rounds", {"follow_recent_rounds": 3, "recent_fade": True}),
    ("skip jumpy BTC > 0.06%", {"max_vol_5m": 0.06}), ("skip jumpy BTC > 0.08%", {"max_vol_5m": 0.08}),
    ("skip jumpy BTC > 0.10%", {"max_vol_5m": 0.10}), ("skip jumpy BTC > 0.13%", {"max_vol_5m": 0.13}),
    ("skip jumpy BTC > 0.16%", {"max_vol_5m": 0.16}), ("skip jumpy BTC > 0.20%", {"max_vol_5m": 0.20}),
    ("pause 6 rounds after 3 losses", {"loss_streak_pause": 3, "streak_pause_windows": 6}),
    ("pause 4 rounds after 2 losses", {"loss_streak_pause": 2, "streak_pause_windows": 4}),
    ("jumpy > 0.16% + pause 6 after 3", {"max_vol_5m": 0.16, "loss_streak_pause": 3, "streak_pause_windows": 6}),
]


def backtest_suite(wins, cfg_now: Dict[str, Any], presets: List[Dict[str, Any]]) -> Dict[str, Any]:
    base = sim_cfg(cfg_now)
    res: Dict[str, Any] = {"current settings": run(wins, base)}
    for p in presets:
        res[f"preset: {p.get('label', p.get('id'))}"] = run(wins, sim_cfg({**cfg_now, **(p.get("values") or {})}))
    ref = res["current settings"]
    variants = {}
    for label, change in VARIANTS:
        r = run(wins, {**base, **change})
        r["beats_current_in_both_halves"] = _beats(r, ref)
        r["change"] = change
        variants[label] = r
    res["variants"] = variants
    res["suggestion"] = suggest(wins, base, ref, variants)
    return res


def _beats(a: Dict[str, Any], b: Dict[str, Any]) -> bool:
    """Better in BOTH halves by a real margin: at least 10% of the old result and 10 cents per trade, so noise-level
    'wins' (which any search finds on random data) don't count."""
    def margin(h):
        return max(0.10 * abs(b[h]["pnl"]), 0.10 * max(a[h]["n"], b[h]["n"]), 1.0)
    return (all(a[h]["pnl"] - b[h]["pnl"] >= margin(h) for h in ("older half", "newer half"))
            and a["all"]["n"] >= 20)


def suggest(wins, base: Dict[str, Any], ref: Dict[str, Any], variants: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Greedy combination of the one-at-a-time winners: add the best change first, then each further change only if
    the combination still beats the previous step in BOTH halves. Returns None when nothing survives."""
    groups: Dict[frozenset, Any] = {}
    for label, r in variants.items():
        if not r["beats_current_in_both_halves"]:
            continue
        key = frozenset(r["change"])
        if key not in groups or r["all"]["pnl"] > groups[key][1]["all"]["pnl"]:
            groups[key] = (label, r)
    order = sorted(groups.values(), key=lambda x: -x[1]["all"]["pnl"])
    change: Dict[str, Any] = {}
    labels: List[str] = []
    best = ref
    for label, r in order[:6]:
        trial = {**change, **r["change"]}
        res = run(wins, {**base, **trial}) if change else r
        if _beats(res, best):
            change, best = trial, res
            labels.append(label)
    if not change:
        return None
    return {"change": change, "labels": labels, "result": best,
            "current": {h: ref[h] for h in ("all", "older half", "newer half", "last 3 hours")},
            "note": ("Picked on past rounds and required to win clearly in both the older and the newer half. It is "
                     "still fitted to the past: watch the next day of paper trades before trusting it with money.")}


# -------------------------------------------------------------------- main ----
def main() -> None:
    d = Path([a for a in sys.argv[1:] if not a.startswith("--")][0] if len(sys.argv) > 1 else ".")
    t0 = time.time()
    state = {}
    try:
        state = json.loads((d / "desk_state.json").read_text())
    except Exception as e:  # noqa: BLE001
        say(f"no saved state ({e})")
    inp = {}
    try:
        inp = json.loads((d / "lab_input.json").read_text())
    except Exception:  # noqa: BLE001
        pass
    cfg_now = inp.get("config") or state.get("config") or {}
    limits = " ".join(__doc__.split("Honest limits")[1].split("Usage")[0].split()).split("): ", 1)[-1]
    report: Dict[str, Any] = {"generated": int(time.time()), "limits": "Limits: " + limits}

    keys = ("signal_source", "stake_usd", "entry_min_sec", "entry_max_sec", "min_win_prob", "min_edge", "min_entry_price",
            "max_entry_price", "take_profit", "stop_loss", "rev_exit_pct", "rev_window_sec", "max_vol_5m",
            "follow_recent_rounds", "loss_streak_pause", "streak_pause_windows", "max_trades_per_window")
    say("owner settings now: " + ", ".join(f"{k}={cfg_now.get(k)}" for k in keys))
    report["trades"] = trade_report(list(state.get("trades", [])))
    p = report["trades"].get("paper", {})
    if p:
        a = p["all"]
        say(f"paper trades {a['n']}: win {a['win_rate']}%, P&L ${a['pnl']:+.2f}, ROI {a['roi_pct']:+.2f}%, "
            f"avg win ${a['avg_win']:+.2f}, avg loss ${a['avg_loss']:+.2f}")
        for g in ("exit reason", "entry price", "entry second", "price source", "jump to 97c+ in 10s"):
            say(f"  by {g}: " + " | ".join(f"{k} n{v['n']} {v['win_rate']}% ${v['pnl']:+.0f}" for k, v in p[g].items()))
        say("  worst: " + " | ".join(f"${w['pnl']:+.1f} {w['reason']} in@{w['entry']} out@{w['exit']} s{w['sec']} held{w['held']}"
                                     for w in p["worst"][:5]))

    wins = load_windows([d / "ticks.jsonl.1", d / "ticks.jsonl"])
    report["data"] = {"rounds": len(wins),
                      "from": wins[0]["ws"] if wins else None, "to": wins[-1]["ws"] if wins else None}
    say(f"recorded rounds usable for replay: {len(wins)}")
    if len(wins) >= 30:
        report["lag"] = lag_study(wins)
        say(f"odds reaction: corr by lag {report['lag']['corr_by_lag_sec']} -> peak {report['lag']['peak_lag_sec']}s")
        report["streaks"] = ss = streak_study(wins, list(state.get("rounds", [])))
        say("does the last round predict the next? " + " | ".join(
            f"{k}: {v['right']}% of {v['rounds']}" if isinstance(v, dict) else f"{k}: {v}%" for k, v in ss.items()))
        report["volatility"] = vp = vol_profile(wins)
        say(f"BTC jumpiness (5-min swing %): usual median {vp['median_all']} / 80th pct {vp['p80_all']} | "
            f"last 3h median {vp['median_last_3h']} / 80th pct {vp['p80_last_3h']}")
        presets = [x for x in inp.get("presets", []) if isinstance(x, dict)]
        report["backtest"] = bt = backtest_suite(wins, cfg_now, presets)
        for name, r in bt.items():
            if name in ("variants", "suggestion"):
                continue
            a = r["all"]
            say(f"replay {name}: n{a['n']} win {a['win_rate']}% (needs {a['breakeven_wr']}%) ROI {a['roi_pct']:+.2f}% "
                f"P&L ${a['pnl']:+.0f} dd ${a['max_dd']:.0f} | halves ${r['older half']['pnl']:+.0f}/${r['newer half']['pnl']:+.0f} "
                f"| last 3h ${r['last 3 hours']['pnl']:+.0f} (n{r['last 3 hours']['n']}) | exits {r['exits']}")
        sg = bt.get("suggestion")
        if sg:
            say(f"SUGGESTION {sg['change']} ({', '.join(sg['labels'])}): P&L ${sg['result']['all']['pnl']:+.0f} vs current "
                f"${sg['current']['all']['pnl']:+.0f}, halves ${sg['result']['older half']['pnl']:+.0f}/"
                f"${sg['result']['newer half']['pnl']:+.0f}, last 3h ${sg['result']['last 3 hours']['pnl']:+.0f} vs "
                f"${sg['current']['last 3 hours']['pnl']:+.0f}")
        else:
            say("SUGGESTION none: no change beat the current settings in both halves")
        for label, r in bt["variants"].items():
            a = r["all"]
            say(f"  variant {label}: n{a['n']} win {a['win_rate']}% ROI {a['roi_pct']:+.2f}% P&L ${a['pnl']:+.0f} "
                f"halves ${r['older half']['pnl']:+.0f}/${r['newer half']['pnl']:+.0f} last 3h ${r['last 3 hours']['pnl']:+.0f}"
                + ("  <-- better in both halves" if r["beats_current_in_both_halves"] else ""))
    else:
        say("not enough recorded rounds yet for replays (need 30)")
    report["runtime_sec"] = round(time.time() - t0, 1)
    tmp = d / "lab_report.tmp"
    tmp.write_text(json.dumps(report, default=str))
    tmp.replace(d / "lab_report.json")
    say(f"done in {report['runtime_sec']}s")


# ---------------------------------------------------------------- community ----
COMMUNITY_KEYS = ("signal_source", "stake_usd", "entry_min_sec", "entry_max_sec", "min_win_prob", "min_edge",
                  "min_entry_price", "max_entry_price", "take_profit", "stop_loss", "rev_exit_pct", "rev_window_sec",
                  "max_vol_5m", "follow_recent_rounds", "max_trades_per_window", "paused")


def community_main(d: Path) -> None:
    """Separate from the owner's own lab: how everyone ELSE's Winston is doing, and how each person's current
    settings would have done on the same recorded market. Usernames only (no emails, passwords or keys).
    Writes DATA_DIR/community_report.json and prints COMMUNITY lines."""
    t0 = time.time()

    def say_c(msg: str) -> None:
        print("COMMUNITY " + msg, flush=True)

    names = {}
    try:
        users = json.loads((d / "users.json").read_text()).get("users", {})
        names = {uid: u.get("username", uid) for uid, u in users.items()}
    except Exception:  # noqa: BLE001
        pass
    people = []
    for p in sorted((d / "users").glob("*.json")) if (d / "users").exists() else []:
        uid = p.stem
        if uid not in names:
            continue  # removed account
        try:
            data = json.loads(p.read_text())
        except Exception:  # noqa: BLE001
            continue
        people.append({"uid": uid, "name": names[uid], "trades": list(data.get("trades", [])),
                       "config": data.get("config") or {}})
    report: Dict[str, Any] = {"generated": int(time.time()), "people": [], "pooled": {}, "note":
                              "Other accounts only, kept apart from the owner's Lab report. Replays use the same "
                              "recorded market and the same limits as the Lab."}
    say_c(f"{len(people)} account(s) with saved data")
    wins = load_windows([d / "ticks.jsonl.1", d / "ticks.jsonl"]) if people else []
    all_trades = []
    for person in people[:25]:
        tr = [t for t in person["trades"] if t.get("entry") and "pnl" in t]
        all_trades += [{**t, "_who": person["name"]} for t in tr]
        stats = {m: _agg([t for t in tr if t.get("mode") == m]) for m in ("paper", "live")}
        row: Dict[str, Any] = {"name": person["name"], "paper": stats["paper"], "live": stats["live"],
                               "settings": {k: person["config"].get(k) for k in COMMUNITY_KEYS}}
        if len(wins) >= 30:
            r = run(wins, sim_cfg(person["config"]))
            row["replay"] = {h: {"n": r[h]["n"], "win_rate": r[h]["win_rate"], "pnl": r[h]["pnl"],
                                 "roi_pct": r[h]["roi_pct"]} for h in ("all", "older half", "newer half", "last 3 hours")}
        report["people"].append(row)
        rp = row.get("replay", {}).get("all", {})
        say_c(f"{person['name']}: paper {stats['paper'].get('n', 0)} trades P&L ${stats['paper'].get('pnl', 0):+.2f} | "
              f"live {stats['live'].get('n', 0)} trades | their settings replayed: ${rp.get('pnl', 0):+.0f} "
              f"over {rp.get('n', 0)} trades")
    if all_trades:
        pooled = trade_report([{k: v for k, v in t.items() if k != "_who"} for t in all_trades]).get("paper", {})
        report["pooled"] = {k: pooled.get(k) for k in ("all", "exit reason", "entry price", "entry second")}
    report["people"].sort(key=lambda r: -(r.get("replay", {}).get("all", {}).get("pnl") or 0))
    report["runtime_sec"] = round(time.time() - t0, 1)
    tmp = d / "community_report.tmp"
    tmp.write_text(json.dumps(report, default=str))
    tmp.replace(d / "community_report.json")
    say_c(f"done in {report['runtime_sec']}s")


# ------------------------------------------------------------- one trade ----
def _parts(trades: List[Dict[str, Any]], wins: List[Dict[str, Any]]) -> Dict[str, Any]:
    """One replay split the same way as run(): all / older half / newer half / last 3 hours (by round)."""
    half_ws = wins[len(wins) // 2]["ws"]
    last_ws = wins[-min(36, len(wins))]["ws"]
    groups = {"all": trades, "older half": [t for t in trades if t["ws"] < half_ws],
              "newer half": [t for t in trades if t["ws"] >= half_ws],
              "last 3 hours": [t for t in trades if t["ws"] >= last_ws]}
    return {k: {"n": len(v), "pnl": round(sum(t["pnl"] for t in v), 2),
                "win_rate": round(sum(t["pnl"] > 0 for t in v) / len(v) * 100, 1) if v else 0.0}
            for k, v in groups.items()}


def fix_main(d: Path, uid: str) -> None:
    """'Test a fix for moments like this': name the tapped trade's pattern, find every replayed trade (and every
    real trade of this person) with the same pattern, and replay a few small changes on them AND on every recorded
    round. A change is only offered if it helps those moments AND beats the current settings overall, by the same
    margin rule as the Lab suggestion, in both the older and the newer half of the data."""
    t0 = time.time()
    fdir = d / "fixes"
    inp = json.loads((fdir / f"{uid}.in.json").read_text())
    trade = inp["trade"]
    report: Dict[str, Any] = {"id": trade["id"], "generated": int(time.time())}

    def finish(**kw: Any) -> None:
        report.update(kw)
        report["runtime_sec"] = round(time.time() - t0, 1)
        tmp = fdir / f"{uid}.tmp"
        tmp.write_text(json.dumps(report, default=str))
        tmp.replace(fdir / f"{uid}.json")

    cfg = sim_cfg(inp["config"])
    wins = load_windows([d / "ticks.jsonl.1", d / "ticks.jsonl"])
    if len(wins) < 30:
        return finish(error="Not enough recorded rounds yet to test changes (Winston needs at least 30).")
    by_ws = {W["ws"]: W for W in wins}
    ws = int(trade["window_start"])
    side, entry, pnl = trade["side"], float(trade["entry"]), float(trade["pnl"])
    kind = inp.get("kind")
    W = by_ws.get(ws)
    if W is not None:
        kind = A.classify(W, round(trade["opened_at"] - ws), round(trade["closed_at"] - ws), side, entry, pnl,
                          trade.get("reason", ""))["kind"] or kind
    if not kind:
        return finish(error="This trade's round wasn't recorded second by second, so there's nothing to compare it to.")
    report["kind"], report["title"] = kind, A.KINDS[kind][0]
    cands = A.candidates(kind, cfg)
    if not cands:
        return finish(error="There are no small changes to test for this kind of trade with your settings.")

    def kind_of(t: Dict[str, Any]) -> Optional[str]:
        Wt = by_ws.get(t["ws"])
        return A.classify(Wt, t["t_in"], t["t_out"], t["side"], t["entry"], t["pnl"], t["reason"])["kind"] if Wt else None

    key = lambda t: (t["ws"], t["side"], t["t_in"])  # noqa: E731
    base = B.simulate(wins, cfg)["trades"]
    base_parts = _parts(base, wins)
    similar = [t for t in base if kind_of(t) == kind]
    sim_before = round(sum(t["pnl"] for t in similar), 2)

    real = []  # this person's own trades with the same pattern (only rounds that were recorded)
    for rt in inp.get("real", []):
        Wt = by_ws.get(int(rt.get("window_start") or 0))
        if Wt is None or not rt.get("entry"):
            continue
        ti, to = round(rt["opened_at"] - Wt["ws"]), round(rt["closed_at"] - Wt["ws"])
        if A.classify(Wt, ti, to, rt["side"], rt["entry"], rt["pnl"], rt.get("reason", ""))["kind"] == kind:
            real.append((Wt, ti, rt))
    real_actual = round(sum(rt["pnl"] for _, _, rt in real), 2)
    real_now = round(sum(A.replay_hold(cfg, Wt, ti, rt["side"], rt["entry"], rt.get("stake"))["pnl"]
                         for Wt, ti, rt in real), 2)
    report.update({"rounds": len(wins), "similar_n": len(similar), "similar_pnl": sim_before,
                   "current": base_parts, "real_n": len(real), "real_pnl": real_actual, "real_replayed": real_now})
    rows = []
    for c in cands:
        fcfg = {**cfg, **c["change"]}
        tr = B.simulate(wins, fcfg)["trades"]
        parts = _parts(tr, wins)
        got = {key(t): t["pnl"] for t in tr}
        after = round(sum(got.get(key(t), 0.0) for t in similar), 2)
        real_after = (round(sum(A.replay_hold(fcfg, Wt, ti, rt["side"], rt["entry"], rt.get("stake"))["pnl"]
                                for Wt, ti, rt in real), 2) if c["exit_only"] and real else None)
        beats = _beats(parts, base_parts)
        # helps moments like this: the replayed look-alikes plus (for exit changes) this person's own look-alikes
        gain = after - sim_before + ((real_after - real_now) if real_after is not None else 0.0)
        scale = abs(sim_before) + (abs(real_now) if real_after is not None else 0.0)
        helps = bool(similar or real_after is not None) and gain >= max(1.0, 0.05 * scale)
        rows.append({**c, "similar_after": after, "skipped": sum(1 for t in similar if key(t) not in got),
                     "real_after": real_after, "result": parts, "beats_overall": beats, "helps_moments": helps})
    good = [r for r in rows if r["beats_overall"] and r["helps_moments"]]
    best = max(good, key=lambda r: r["result"]["all"]["pnl"]) if good else None
    if uid == "owner":
        say(f"fix test for a {kind} trade: {len(similar)} similar replayed trades (${sim_before:+.0f}); "
            + " | ".join(f"{r['label']}: moments ${r['similar_after']:+.0f}, all ${r['result']['all']['pnl']:+.0f} vs "
                         f"${base_parts['all']['pnl']:+.0f}{' <-- offered' if r is best else ''}" for r in rows))
    finish(tests=rows, best=None if best is None else {"label": best["label"], "change": best["change"]},
           note=("Replays use the recorded market with your settings now. A change is only offered if it helps "
                 "moments like this AND does better on all recorded rounds, in both the older and the newer half."))


if __name__ == "__main__":
    if "--us" in sys.argv:
        import uslab
        uslab.main(Path(sys.argv[1]))
    elif "--fast" in sys.argv:  # just the speed test (light: runs hourly)
        import usfast
        _d = Path(sys.argv[1])
        (_d / "us_fast_report.json").write_text(json.dumps(usfast.run(_d), default=str))
    elif "--fix" in sys.argv:
        fix_main(Path(sys.argv[1]), sys.argv[sys.argv.index("--fix") + 1])
    elif "--community" in sys.argv:
        community_main(Path([a for a in sys.argv[1:] if not a.startswith("--")][0]))
    else:
        main()
