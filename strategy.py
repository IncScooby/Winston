"""
strategy.py -- Winston's decision logic as PURE functions (no I/O, no globals, no clock).   [v8]

The live bot (bot.py) and the backtester (backtest.py) both call exactly this code, so what you backtest is what
trades. Everything the decision needs is passed in through `cfg` (settings) and `c` (the context snapshot).

v8 changes
  * New gate `room`: the take-profit target must fit under max_tp_price (default 97%), so the bot can't buy at 95%
    and then wait for a 99% cash-out that never comes.
  * Take profit is clamped to max_tp_price and only counts when the bid is above the entry price.
  * exit_confirm_sec: optional "the take-profit has to stay hit for N seconds" (default 0 = off).
  * manual_hands_off: positions YOU open by hand are never auto-sold by Winston (you use Cash out).
  * allow_reentry_after_loss / allow_flip: optional rules for trading again in a round after a loss.
  * book_problem(): says WHY a quote pair was rejected (used for the odds diagnostics).
  * New keys are read with defaults, so old config dicts (and backtest.py) keep working unchanged.

Entry context `c` (dict)
  elapsed       seconds since the window opened
  move          % BTC is from the target (basis-adjusted; + means above target)
  signal        {"side": "UP"|"DOWN"|None, "confidence": 0-100|None, "detail": str}
  quote         {"up","down","up_bid","up_ask","down_bid","down_ask","source"}
  prices        list of per-second BTC prices, basis-adjusted, oldest -> newest (last ~120s is enough)
  target        the window's price-to-beat (same basis as `prices`)
  side_held     seconds the BTC gap has stayed on the signal's side of the target
  odds_drop     {"UP": pts, "DOWN": pts} how far each contract fell over the knife window (0 if unknown)
  n_trades, n_losses     trades / losses already taken this window
  last_exit_loss, since_exit   was the last exit a loss, and seconds since it
  side_blocked  set of sides that already lost this window
  position      True when a position is open
  paused, partial, entry_blocked, pause_left      engine flags
  live          True in live mode (requires a real market price)
  est_vol_pct   long-run 5-minute volatility used as the floor for realized vol
"""
from __future__ import annotations

import math
import statistics
from typing import Any, Dict, List, Optional, Tuple

WINDOW = 300

# Fallbacks for settings added in v8. Missing keys behave like the v7 bot did (re-buying the losing side stays
# blocked, flipping to the other side is allowed), so older configs and backtest.py are unaffected.
V8_FALLBACK = {"allow_reentry_after_loss": False, "allow_flip": True, "max_tp_price": 0.97,
               "exit_confirm_sec": 0.0, "manual_hands_off": True}


def opt(cfg: Dict[str, Any], key: str):
    return cfg.get(key, V8_FALLBACK[key])


# ------------------------------------------------------------------ maths ----
def norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def norm_ppf(p: float) -> float:
    """Inverse normal CDF by bisection (plenty fast for one call per tick)."""
    p = min(0.9999, max(0.0001, p))
    lo, hi = -6.0, 6.0
    for _ in range(40):
        mid = (lo + hi) / 2
        if norm_cdf(mid) < p:
            lo = mid
        else:
            hi = mid
    return (lo + hi) / 2


NO_BOOK_HALF_SPREAD = 0.01  # when only a midpoint is known, assume the book is 2 pts wide (1 pt each side)


def fill_px(q: Dict[str, Any], side: str, kind: str) -> float:
    """Realistic fill: buys pay the ask, sells hit the bid. With only a midpoint, a 1-pt half-spread is charged
    so paper results are never better than a real two-sided book would give."""
    k = side.lower()
    v = q.get(f"{k}_ask") if kind == "buy" else q.get(f"{k}_bid")
    if v:
        return float(v)
    mid = float(q[k])
    return min(0.99, mid + NO_BOOK_HALF_SPREAD) if kind == "buy" else max(0.01, mid - NO_BOOK_HALF_SPREAD)


def book_problem(ub, ua, db, da, tol: float) -> Optional[str]:
    """Why a two-sided Polymarket quote pair is not usable, or None when it is fine. A binary market obeys:
         0 < bid <= ask < 1 on each side,
         mid_up + mid_down ~ 1,
         ask_up ~ 1 - bid_down and ask_down ~ 1 - bid_up  (buying UP == selling DOWN).
    Anything that breaks these is stale or from a different market, and is never traded on."""
    if None in (ub, ua, db, da):
        return "one side of the book is missing"
    if not (0 < ub <= ua < 1 and 0 < db <= da < 1):
        return f"book empty/crossed/out of range (up bid {ub} ask {ua}, down bid {db} ask {da})"
    s = (ub + ua) / 2 + (db + da) / 2
    if abs(s - 1) > tol:
        return f"Up+Down mids sum to {s:.3f}, not ~1 (tolerance {tol})"
    if abs(ua - (1 - db)) > tol or abs(da - (1 - ub)) > tol:
        return (f"complement check failed: ask_up {ua} vs 1-bid_down {1 - db:.3f}, "
                f"ask_down {da} vs 1-bid_up {1 - ub:.3f} (tolerance {tol})")
    return None


def valid_book(ub, ua, db, da, tol: float) -> bool:
    return book_problem(ub, ua, db, da, tol) is None


def sigma_rem_pct(prices: List[float], left: float, lookback: int, est_vol_pct: float) -> float:
    """1-sigma BTC move (in %) expected over the time left, from realized per-second volatility, floored at half the
    long-run vol so one quiet minute can't make the model overconfident."""
    h = prices[-int(lookback):]
    rets = [(h[i] - h[i - 1]) / h[i - 1] * 100 for i in range(1, len(h)) if h[i - 1]]
    long_run = est_vol_pct / math.sqrt(WINDOW)
    s1 = max(statistics.pstdev(rets) if len(rets) >= 15 else long_run, 0.5 * long_run)
    return s1 * math.sqrt(max(left, 3.0))


def recent_lean(outcomes: Optional[List[str]], terry: Optional[List[Optional[str]]], n: int) -> Optional[str]:
    """Which way the last n rounds leaned: their results, plus Terry's final lean in each round when it was recorded
    (one vote each). None when it's a tie or there isn't enough history."""
    outs = [o for o in (outcomes or [])[-n:] if o in ("UP", "DOWN")]
    if len(outs) < n:
        return None
    votes = outs + [t for t in (terry or [])[-n:] if t in ("UP", "DOWN")]
    up = sum(1 for v in votes if v == "UP")
    dn = len(votes) - up
    return "UP" if up > dn else "DOWN" if dn > up else None


def vol_5m(rets: Optional[List[float]]) -> Optional[float]:
    """How jumpy BTC has been: realized 1-second volatility over the recent returns, scaled to 5 minutes (in %).
    None when there are fewer than 30 returns to judge from."""
    if not rets or len(rets) < 30:
        return None
    return statistics.pstdev(rets) * math.sqrt(WINDOW)


def target_crosses(prices: List[float], target: float, lookback: int) -> int:
    """How many times price crossed the target in the last `lookback` seconds. A price that keeps stepping
    over the line is noise, not momentum."""
    h = prices[-int(lookback):]
    n, prev = 0, 0
    for p in h:
        s = 1 if p > target else -1 if p < target else 0
        if s and prev and s != prev:
            n += 1
        if s:
            prev = s
    return n


def win_probability(edge_move_pct: float, sigma_pct: float, conf: Optional[float], terry: bool,
                    terry_weight: float) -> Tuple[float, float]:
    """(blended p, model p). Drift-free random-walk model: P(win) = Phi(gap / sigma_remaining). In Terry mode it is
    blended with Terry's own confidence. This is a sanity check on the price, not a proven edge."""
    p_model = min(0.98, max(0.02, norm_cdf(edge_move_pct / sigma_pct)))
    p = terry_weight * conf / 100 + (1 - terry_weight) * p_model if terry and conf is not None else p_model
    return p, p_model


# ------------------------------------------------------------------ entry ----
def _ceil(x: float) -> int:
    """Round UP to a whole number, ignoring float noise (0.07 * 100 is 7.000000000000001)."""
    import math
    return math.ceil(round(x, 6))


def evaluate_entry(cfg: Dict[str, Any], c: Dict[str, Any]):
    """Every entry rule as a named gate. A trade needs ALL gates green.
    Returns (side, p_win, edge, gates, info). `gates` is also what the dashboard renders."""
    elapsed, move, sig, q = c["elapsed"], c["move"], c["signal"], c["quote"]
    side, conf = sig.get("side"), sig.get("confidence")
    terry = cfg["signal_source"] in ("terrycalls", "smart")
    left = WINDOW - elapsed
    G: List[Dict[str, Any]] = []

    def gate(key: str, label: str, ok: bool, note: str = "", fix: Optional[Dict[str, Any]] = None) -> None:
        g = {"key": key, "label": label, "ok": bool(ok), "note": note}
        if fix and not ok:  # the smallest setting change that would have let this gate pass right now
            g["fix"] = fix
        G.append(g)

    def lower(k: str, v: float, text: str) -> Dict[str, Any]:
        return {"set": {k: v}, "text": text}

    n, losses, lost = c["n_trades"], c["n_losses"], c["side_blocked"]
    cd = cfg["after_loss_cooldown_sec"] if c["last_exit_loss"] else cfg["reentry_cooldown_sec"]
    block = ("paused" if c["paused"] else "a position is already open" if c["position"] else
             "joined late, target unreliable" if c["partial"] else
             f"standing down after a losing streak ({c['pause_left']:.0f}s)" if c.get("pause_left", 0) > 0 else
             f"already took {n} trade(s) this round (max {int(cfg['max_trades_per_window'])})"
             if n >= cfg["max_trades_per_window"] else
             f"{losses} losses this round" if losses >= cfg["max_window_losses"] else
             "cooling down after the last exit" if n and c["since_exit"] < cd else
             "recent order error, pausing briefly" if c["entry_blocked"] else "")
    if not block and losses > 0 and side is not None:  # optional re-entry / flip rules after a loss
        if side in lost and not opt(cfg, "allow_reentry_after_loss"):
            block = f"already lost on {side} this round; buying it again is off (setting: re-enter after a loss)"
        elif lost and side not in lost and not opt(cfg, "allow_flip"):
            block = f"already lost this round; flipping to {side} is off (setting: flip after a loss)"
    gate("allowed", "Free to trade", not block, block)
    wfix = (lower("entry_min_sec", int(elapsed), f"Start entering at {int(elapsed)}s") if elapsed < cfg["entry_min_sec"]
            else lower("entry_max_sec", min(299, int(elapsed) + 1), f"Keep entering until {min(299, int(elapsed) + 1)}s"))
    gate("window", f"Entry window {cfg['entry_min_sec']}-{cfg['entry_max_sec']}s (now {elapsed:.0f}s)",
         cfg["entry_min_sec"] <= elapsed <= cfg["entry_max_sec"], "", wfix)
    ok_sig = side is not None and conf is not None and conf >= cfg["min_confidence"]
    gate("signal", f"Signal {side or '-'} {'' if conf is None else f'{conf:.0f}%'} (needs {cfg['min_confidence']:.0f}%)",
         ok_sig, "" if ok_sig else sig.get("detail", ""),
         lower("min_confidence", float(int(conf)), f"Lower min confidence to {int(conf)}%") if side and conf is not None else None)
    if side is None or conf is None:
        return None, None, None, G, {}

    n_rec = int(cfg.get("follow_recent_rounds", 0) or 0)
    if n_rec > 0:  # v11: only trade the way the last few rounds have been going (Terry's leans included, when known)
        lean = recent_lean(c.get("recent_outcomes"), c.get("recent_terry"), n_rec)
        want = lean if not cfg.get("recent_fade") else ({"UP": "DOWN", "DOWN": "UP"}.get(lean) if lean else None)
        gate("recent", f"Recent rounds lean {lean or 'mixed'} (last {n_rec})" + (" - fading it" if cfg.get("recent_fade") else ""),
             want is None or side == want, "", lower("follow_recent_rounds", 0, "Stop following the recent rounds"))

    k = side.lower()
    edge_move = move if side == "UP" else -move
    gate("gap", f"BTC {edge_move:+.3f}% on {side}'s side (needs {cfg['min_btc_move']:.3f}%)",
         edge_move >= cfg["min_btc_move"] or (terry and not cfg["winston_veto"]), "",
         lower("min_btc_move", max(0.0, int(edge_move * 1000) / 1000), f"Lower min BTC move to {max(0.0, int(edge_move * 1000) / 1000):.3f}%"))

    prices = c["prices"]
    slope_ok = len(prices) < 9 or (prices[-1] - prices[-9]) * (1 if side == "UP" else -1) >= 0
    gate("confirm", f"Held {c['side_held']:.0f}s of {cfg['confirm_sec']:.0f}s, last 8s slope "
                    f"{'with' if slope_ok else 'AGAINST'} {side}", c["side_held"] >= cfg["confirm_sec"] and slope_ok, "",
         lower("confirm_sec", float(int(c["side_held"] * 2) / 2), f"Confirm for only {int(c['side_held'] * 2) / 2:.1f}s") if slope_ok else None)

    mv = float(cfg.get("max_vol_5m", 0.0) or 0.0)
    if mv > 0:  # v11: optional "too jumpy" filter (off when 0)
        v = vol_5m(c.get("rets"))
        gate("calm", "BTC calm enough: " + ("not enough data yet" if v is None else f"{v:.3f}% 5-min swing")
             + f" (max {mv:.3f}%)", v is None or v <= mv, "",
             lower("max_vol_5m", 0.0 if v is None else round(v + 0.001, 3), "Allow jumpier BTC"))

    crosses = target_crosses(prices, c["target"], int(cfg["chop_lookback_sec"]))
    gate("chop", f"Crossed the target {crosses}x in {cfg['chop_lookback_sec']:.0f}s (max {int(cfg['max_chop_crosses'])})",
         crosses <= cfg["max_chop_crosses"], "", lower("max_chop_crosses", crosses, f"Allow {crosses} target crosses"))

    mid, ask, bid = q[k], fill_px(q, side, "buy"), fill_px(q, side, "sell")
    spread = (ask - bid) if q.get(k + "_ask") and q.get(k + "_bid") else None
    gate("odds", f"Market agrees: {side} at {round(mid * 100)}% (needs {round(cfg['align_min_odds'] * 100)}%+)",
         mid >= cfg["align_min_odds"], "",
         lower("align_min_odds", max(0.3, int(mid * 1000) / 1000), f"Accept odds down to {max(0.3, int(mid * 1000) / 1000) * 100:.1f}%"))
    gate("price", f"Entry price {round(ask * 100)}% inside {round(cfg['min_entry_price'] * 100)}-"
                  f"{round(cfg['max_entry_price'] * 100)}%", cfg["min_entry_price"] <= ask <= cfg["max_entry_price"], "",
         lower("max_entry_price", min(1.0, _ceil(ask * 100) / 100), f"Allow paying up to {min(1.0, _ceil(ask * 100) / 100) * 100:.0f}%")
         if ask > cfg["max_entry_price"] else lower("min_entry_price", int(ask * 100) / 100, f"Allow prices down to {int(ask * 100)}%"))
    cap = opt(cfg, "max_tp_price")
    need = ask + cfg["take_profit"]
    gate("room", f"Room to profit: {round(ask * 100)}% + {round(cfg['take_profit'] * 100)} pts = {round(need * 100)}% "
                 f"(sell target can't pass {round(cap * 100)}%)", need <= cap + 1e-9, "", lower("max_tp_price", min(0.995, _ceil(need * 100) / 100), "Let the sell target go higher"))
    gate("spread", "Spread " + ("n/a" if spread is None else f"{spread * 100:.0f} pts") + f" (max {cfg['max_spread'] * 100:.0f})",
         spread is None or spread <= cfg["max_spread"], "",
         lower("max_spread", _ceil((spread or 0) * 100) / 100, f"Allow a {_ceil((spread or 0) * 100):.0f} pt spread"))
    drop = c["odds_drop"].get(side, 0.0)
    gate("knife", f"{side} moved {-drop * 100:+.0f} pts in {cfg['knife_window_sec']:.0f}s (max drop {cfg['knife_pts'] * 100:.0f})",
         drop < cfg["knife_pts"], "", lower("knife_pts", min(0.5, (int(round(drop * 100, 6)) + 1) / 100), f"Allow a {int(round(drop * 100, 6)) + 1} pt drop"))

    sigma = sigma_rem_pct(prices, left, int(cfg["vol_lookback_sec"]), c["est_vol_pct"])
    p, p_model = win_probability(edge_move, sigma, conf, terry, cfg["terry_weight"])
    cost = ask * (1 + cfg["fee_pct"] / 100)
    edge = p - cost
    gate("edge", f"Win chance {p * 100:.0f}% vs cost {cost * 100:.0f}% = {edge * 100:+.1f} pts "
                 f"(needs +{cfg['min_edge'] * 100:.0f} and {cfg['min_win_prob'] * 100:.0f}%+)",
         edge >= cfg["min_edge"] and p >= cfg["min_win_prob"],
         f"model {p_model * 100:.0f}%" + (f", Terry {conf:.0f}%" if terry else ""),
         {"set": {**({"min_edge": max(0.0, int(edge * 100) / 100)} if edge < cfg["min_edge"] else {}),
                  **({"min_win_prob": max(0.0, int(p * 100) / 100)} if p < cfg["min_win_prob"] else {})},
          "text": "Accept this win chance / edge"})
    if c["live"]:
        gate("real", "Real market price (live)", q["source"] != "estimated")

    # market-implied gap: the BTC distance the contract's own price is pricing in (diagnostic only)
    implied_z = norm_ppf(q["up"] / max(1e-9, q["up"] + q["down"]))
    info = {"side": side, "p": round(p, 3), "p_model": round(p_model, 3), "edge": round(edge, 4),
            "sigma_rem_pct": round(sigma, 4), "confirm_sec": round(c["side_held"], 1), "crosses": crosses,
            "market_gap_pct": round(implied_z * sigma, 4), "our_gap_pct": round(move, 4), "cost": round(cost, 4)}
    return side, p, edge, G, info


# ------------------------------------------------------------------- exit ----
def btc_reversal(side: str, recent: Optional[List[float]], secs: int) -> float:
    """How far (in %) BTC moved AGAINST `side` over the last `secs` per-second prices (negative = moved with it)."""
    if not recent or len(recent) <= secs or not recent[-1 - secs]:
        return 0.0
    d = (recent[-1] - recent[-1 - secs]) / recent[-1 - secs] * 100
    return -d if side == "UP" else d


def exit_reason(cfg: Dict[str, Any], pos: Dict[str, Any], q: Dict[str, Any], elapsed: float, move: float,
                now: float, same_class: bool = True, recent: Optional[List[float]] = None) -> Tuple[Optional[str], str]:
    """Exit rules in priority order. Mutates pos['peak'] / pos['inval_since'] / pos['tp_since'].
    Returns (reason|None, state label).
      0. manual hands-off  positions you opened by hand are never auto-sold (Cash out, or they settle)
      1. gap invalidated   BTC on the wrong side of the target by > inval_buffer_pct for inval_hold_sec
      1b. BTC reversed     (v11, off when rev_exit_pct = 0) BTC moved rev_exit_pct against me within rev_window_sec.
                           The odds trail BTC by about a second, so this sells before the contract price drops.
      2. emergency stop    contract mid fell stop_loss below entry (after min_hold_sec)
      3. take profit       bid >= min(entry + take_profit, max_tp_price), above entry, held exit_confirm_sec
      4. profit locked     (trailing mode) after the peak armed, price dropped trail_pct or the gap flipped
      5. time exit         at force_exit_sec, unless riding a near-certain winner to settlement"""
    side = pos["side"]
    mid, bid = q[side.lower()], fill_px(q, side, "sell")
    held = now - pos["opened_at"]
    pos["peak"] = max(pos.get("peak", pos["entry"]), mid)
    if pos.get("manual") and opt(cfg, "manual_hands_off"):
        return None, "manual position, hands-off"
    edge = move if side == "UP" else -move
    cap = opt(cfg, "max_tp_price")
    tp_target = min(pos["entry"] + cfg["take_profit"], cap)
    if edge < -cfg["inval_buffer_pct"]:
        pos["inval_since"] = pos.get("inval_since") or now
    else:
        pos["inval_since"] = None
    riding = mid >= cfg["hold_to_settle_price"] and edge > 0
    armed = pos["peak"] >= pos["entry"] + cfg["take_profit"] and not cfg["scalp_mode"]
    tp_hit = same_class and bid > pos["entry"] and bid >= tp_target - 1e-9 and (cfg["scalp_mode"] or bid >= cap)
    pos["tp_since"] = (pos.get("tp_since") or now) if tp_hit else None
    tp_ready = tp_hit and now - pos["tp_since"] >= opt(cfg, "exit_confirm_sec")
    reason = None
    rev = float(cfg.get("rev_exit_pct", 0.0) or 0.0)
    if pos["inval_since"] and now - pos["inval_since"] >= cfg["inval_hold_sec"]:
        reason = "gap invalidated"
    elif (rev > 0 and held >= 1.0 and not riding
          and btc_reversal(side, recent, int(cfg.get("rev_window_sec", 3))) >= rev):
        reason = "BTC reversed"
    elif same_class and held >= cfg["min_hold_sec"] and pos["entry"] - mid >= cfg["stop_loss"]:
        reason = "emergency stop"
    elif tp_ready:
        reason = "take profit"
    elif same_class and armed and not riding and (pos["peak"] - mid >= cfg["trail_pct"] or edge <= 0):
        reason = "profit locked" if bid > pos["entry"] else "gave back profit"
    elif elapsed >= cfg["force_exit_sec"] and not riding:
        reason = "time exit"
    label = "riding to settlement" if riding else ("trailing a winner" if armed else "holding")
    return reason, label


# ----------------------------------------------------------------- signal ----
def momentum_signal(cfg: Dict[str, Any], move: float, left: float, est_vol_pct: float) -> Dict[str, Any]:
    """Momentum source: BTC's move from the target plus a drift-free probability model."""
    sigma = est_vol_pct * math.sqrt(max(left, 3.0) / WINDOW)
    p_up = min(0.98, max(0.02, norm_cdf(move / sigma)))
    lean = "UP" if move >= 0 else "DOWN"
    conf = round(max(p_up, 1 - p_up) * 100, 1)
    strong = abs(move) >= cfg["min_btc_move"]
    detail = (f"BTC is {move:+.3f}% from the target. My model gives {lean} a {conf:.0f}% chance." if strong else
              f"BTC is only {move:+.3f}% from the target. I need at least +/-{cfg['min_btc_move']:.3f}% "
              f"before I consider a trade.")
    return {"source": "momentum", "side": lean if strong else None, "lean": lean, "confidence": conf,
            "status": "ready" if strong else "waiting", "detail": detail}

# ------------------------------------------------------------ smart signal ----
def track_record(rounds: List[Dict[str, Any]], key: str, n: int = 24) -> Tuple[int, int]:
    """(hits, total) for a signal ('terry' or 'mom') over the last n finished rounds where it made a call."""
    seen = [r for r in rounds if r.get(key) and r.get("outcome")][-n:]
    return sum(1 for r in seen if r[key] == r["outcome"]), len(seen)


def smoothed_acc(hits: int, total: int, prior: float = 0.55, weight: int = 6) -> float:
    """Hit rate pulled toward a prior so 2 lucky calls don't count as a track record."""
    return (hits + prior * weight) / (total + weight)


def recent_up_share(rounds: List[Dict[str, Any]], n: int = 5) -> Optional[float]:
    last = [r["outcome"] for r in rounds if r.get("outcome")][-n:]
    return None if len(last) < 3 else sum(1 for o in last if o == "UP") / len(last)


def fuse_signal(cfg: Dict[str, Any], mom: Dict[str, Any], terry: Optional[Dict[str, Any]],
                rounds: List[Dict[str, Any]], terry_lean: Optional[str] = None) -> Dict[str, Any]:
    """Smart source: BTC momentum is the base; Terry's call is trusted in proportion to how often he has been right
    lately. If Terry is late, silent or wrong too often, momentum trades alone. If Terry and the BTC gap disagree,
    the gap wins (that is real price evidence), unless the gap is still too small to count."""
    th, tt = track_record(rounds, "terry")
    mh, mt = track_record(rounds, "mom")
    acc_t, acc_m = smoothed_acc(th, tt), smoothed_acc(mh, mt)
    share = recent_up_share(rounds)
    tilt = cfg.get("lean_tilt", 0.03)
    m_side, m_conf = mom.get("side"), mom.get("confidence")
    if m_side and m_conf is not None and share is not None and tilt:
        pull = (share - 0.5) * 2 * tilt * 100  # at most +/- tilt points, toward the side the last rounds favoured
        m_conf = min(95.0, max(50.0, m_conf + (pull if m_side == "UP" else -pull)))
    rec = f"Terry {th}/{tt}" if tt else "Terry no record yet"
    rec += f", momentum {mh}/{mt}" if mt else ""

    def out(side, conf, status, detail):
        return {"source": "smart", "side": side, "lean": side or mom.get("lean"), "confidence": conf, "status": status,
                "detail": detail, "terry_acc": round(acc_t, 3), "mom_acc": round(acc_m, 3), "record": rec}

    t_side = (terry or {}).get("side")
    t_conf = (terry or {}).get("confidence")
    if t_side and t_conf is not None and acc_t >= 0.5:
        shrink = min(1.0, max(0.0, (acc_t - 0.5) / 0.15))  # Terry at 50% accuracy counts for nothing, 65% for full
        t_p = 50.0 + (t_conf - 50.0) * shrink
        if m_side and m_side != t_side:
            return out(m_side, m_conf, "conflict",
                       f"Terry says {t_side} but BTC is on the {m_side} side of the target. Following BTC ({rec}).")
        if m_side == t_side:
            return out(t_side, min(95.0, max(t_p, m_conf or 0) + 3), "agree",
                       f"Terry and BTC both say {t_side} ({rec}).")
        return out(t_side, t_p if t_p > 50 else None, "terry",
                   f"Terry says {t_side} and BTC hasn't moved against it yet ({rec}).")
    if m_side:
        why = ("Terry has no call yet" if not t_side else f"Terry has been right only {th}/{tt} lately, so I'm ignoring him")
        return out(m_side, m_conf, "momentum", f"{why}. BTC momentum says {m_side} ({rec}).")
    base = mom.get("detail", "Waiting for a clear move.")
    hint = f" Terry leans {terry_lean}." if terry_lean else ""
    return out(None, None, "waiting", base + hint)
