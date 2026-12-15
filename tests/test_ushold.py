import random, sys
sys.path.insert(0, __import__("os").path.join(__import__("os").path.dirname(__file__), ".."))
import ushold as H, uslab as U, strategy as S

C = dict(H.DEFAULTS)
def depth_none(side, n): return None

# 1. fee math: 0.11 * c * p(1-p)
assert abs(H.fee(100, 0.5) - 2.75) < 1e-9
# 2. net edge clears fee + buffer
assert abs(H.net_edge(0.80, 0.70, 0.11, 0.01) - (0.80-0.70-0.11*0.21-0.01)) < 1e-12
# 2b. defaults ride to the end (lab-tested); the optional exits still work when set
assert H.price_exit(C, 0.70, 0.99, 30) is None and H.price_exit(C, 0.70, 0.10, 30) is None
X = {**C, "take_at": 0.93, "price_stop": 0.12}
assert H.price_exit(X, 0.70, 0.94, 30).startswith("took profit")
assert H.price_exit(X, 0.70, 0.57, 30).startswith("stop loss")
assert H.price_exit(X, 0.70, 0.57, 2) is None and H.price_exit(X, 0.70, 0.62, 30) is None
# 2c. entries only in the lab-tested 60-240s window
assert not H.decide(C, 30, 0.95, {"UP": 0.60, "DOWN": 0.42}, None, 2)["ok"]
# 3. window / thresholds
d = H.decide(C, 10, 0.9, {"UP": 0.6, "DOWN": 0.42}, None, 2)
assert not d["ok"] and "window" in d["why"]
d = H.decide(C, 120, 0.85, {"UP": 0.70, "DOWN": 0.32}, None, 2)   # edge .85-.70-.0231-.01 = .117 >= .07
assert d["ok"] and d["side"] == "UP", d
d = H.decide(C, 120, 0.76, {"UP": 0.70, "DOWN": 0.32}, None, 2)   # .76-.70-.023-.01 = .027 < .07
assert not d["ok"]
# 4. Down side uses 1-p and Down ask
d = H.decide(C, 120, 0.15, {"UP": 0.32, "DOWN": 0.70}, None, 2)
assert d["ok"] and d["side"] == "DOWN" and abs(d["p"] - 0.85) < 1e-9
# 5. depth walk can kill the edge
d = H.decide(C, 120, 0.85, {"UP": 0.70, "DOWN": 0.32}, lambda s, n: 0.78, 50)
assert not d["ok"] and d["px"] == 0.78
# 6. price band
d = H.decide(C, 120, 0.99, {"UP": 0.93, "DOWN": 0.08}, None, 2)
assert not d["ok"] and "outside" in d["why"]
# 7. Terry veto only when he CALLED the other side confidently
d = H.decide(C, 120, 0.85, {"UP": 0.70, "DOWN": 0.32}, None, 2, ("DOWN", 70))
assert not d["ok"] and "Terry" in d["why"]
assert H.decide(C, 120, 0.85, {"UP": 0.70, "DOWN": 0.32}, None, 2, ("DOWN", 40))["ok"]
assert H.decide(C, 120, 0.85, {"UP": 0.70, "DOWN": 0.32}, None, 2, ("UP", 90))["ok"]
# 8. stop
assert H.should_stop(C, "UP", 0.20) and not H.should_stop(C, "UP", 0.30) and H.should_stop(C, "DOWN", 0.80)
assert not H.should_stop({**C, "profile": "edge4"}, "UP", 0.01)
# 9. clean
v = H.clean({"profile": "edge4", "fee_k": 9, "max_ask": 0.2, "min_ask": 0.5, "junk": 1}, H.DEFAULTS)
assert v["profile"] == "edge4" and v["fee_k"] == 0.5 and v["min_ask"] == 0.2 and v["max_ask"] == 0.5 and "junk" not in v

# 10. same model as the lab: p_up == USPaper.fair_p_up on random rounds
random.seed(3)
for _ in range(200):
    usT = 90000 + random.uniform(-200, 200)
    raws = [usT]
    for i in range(random.randint(30, 280)):
        raws.append(raws[-1] * (1 + random.gauss(0, 0.0004)))
    t = len(raws) - 1
    e = U.USPaper.__new__(U.USPaper); e.usT = usT; e.raws = raws
    assert abs(H.p_up(raws, usT, t) - e.fair_p_up(t)) < 1e-12

# 11. same entries as the lab's _fair (buffer 0, no depth, no terry, edge from the profile) on synthetic rounds
agree = total = 0
for r in range(300):
    usT = 90000.0; raws = [usT]; vol = random.choice([0.0002, 0.0004, 0.0008])
    ua = 0.5
    e = U.USPaper({"stake_usd": 50, "min_btc_move": 0.01, "streak_pause_windows": 0, "loss_streak_pause": 99}, {"decide": "fair", "fair_edge": 0.07, "fair_stop": 0.25})
    e.fair_lag = 0; e.new_round(1_000_000 + r * 300, usT, usT)
    c = {**C, "slip_buffer": 0.0}
    lab_t = mine_t = None
    for t in range(0, 300):
        raws.append(raws[-1] * (1 + random.gauss(0, vol)))
        p = H.p_up(raws[1:], usT, t)
        ua = min(0.97, max(0.03, (p or 0.5) + random.gauss(0, 0.06)))
        row = {"btc": raws[-1], "raw": raws[-1], "usb": round(ua - 0.01, 2), "usa": round(ua, 2)}
        n0 = len(e.trades) + (1 if e.pos else 0)
        e.step(t, row)
        if e.pos and lab_t is None: lab_t = t
        if mine_t is None and lab_t is None or (mine_t is None):
            q = U.us_quote(row)
            if q and p is not None and mine_t is None:
                d = H.decide(c, t, p, {"UP": q["up_ask"], "DOWN": q["down_ask"]}, None, 50)
                if d["ok"]: mine_t = t
    total += 1
    agree += (lab_t == mine_t)
print(f"entry-second agreement with the lab engine: {agree}/{total}")
assert agree / total > 0.97
print("ALL OK")
