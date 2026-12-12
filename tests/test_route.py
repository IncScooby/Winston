import asyncio, time, bot as B
st, cfg = B.st, B.cfg
hit = []
async def no_scalp(*a, **k): hit.append("scalp")
async def hold(*a, **k): hit.append("hold")
B.consider_entry, B.hold_consider = no_scalp, hold
B.signal_snapshot = lambda m, l: {"side": None, "confidence": None}
B.evaluate_entry = lambda q, e, m: (None, None, None, [])
async def go():
    ws = B.window_of(time.time()); st["user_ws"] = ws; st["window_start"] = ws
    for live, enabled in ((True, True), (False, True), (True, False)):
        cfg["live_trading"] = live; B.HOLD["enabled"] = enabled; hit.clear()
        await B.tick_user({}, 30, 0.0, ws)
        print(f"live={live} hold_engine={enabled} -> {hit}")
        assert hit == (["hold"] if live and enabled else ["scalp"])
asyncio.run(go()); print("ROUTE OK")
