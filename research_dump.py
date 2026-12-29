"""One-off, read-only: print Winston's recorded market data to the private Railway log in compressed chunks (RDUMP lines)
so it can be studied offline. Prints prices, results and paper trades only: no keys, accounts or emails."""
import base64, json, os, sys, time, zlib
from collections import defaultdict
from pathlib import Path

D = Path(os.environ.get("DATA_DIR", "/data"))


def emit(tag, obj, size=12000):
    b = base64.b85encode(zlib.compress(json.dumps(obj, separators=(",", ":")).encode(), 9)).decode()
    parts = [b[i:i + size] for i in range(0, len(b), size)]
    for i, p in enumerate(parts):
        print(f"RDUMP {tag} {i} {len(parts)} {p}", flush=True)
        time.sleep(0.02)


def main():
    print("RDUMP-FILES " + json.dumps({p.name: p.stat().st_size for p in D.iterdir() if p.is_file()}), flush=True)
    by = defaultdict(lambda: [[None] * 300 for _ in range(5)])
    meta = {}
    for f in ("ticks.jsonl.1", "ticks.jsonl"):
        if not (D / f).exists():
            continue
        for line in (D / f).open():
            try:
                r = json.loads(line)
                i = int(r["ts"] - r["ws"])
            except Exception:
                continue
            if not 0 <= i < 300:
                continue
            a = by[r["ws"]]
            for j, k in enumerate(("btc", "usb", "usa", "ub", "ua")):
                a[j][i] = r.get(k)
            meta[r["ws"]] = [r.get("usT") or (meta.get(r["ws"]) or [None])[0], r.get("target")]
    ks = sorted(by)
    for n in range(0, len(ks), 25):
        emit(f"ticks{n // 25}", {k: [meta[k], by[k]] for k in ks[n:n + 25]})
    del by
    try:
        emit("res", [json.loads(x) for x in (D / "us_results.jsonl").read_text().splitlines()])
    except Exception as e:
        print("RDUMP-ERR res", type(e).__name__, flush=True)
    keep = ("window_start", "opened_at", "closed_at", "side", "entry", "exit", "entry_price", "exit_price", "pnl", "stake",
            "fee", "fees", "reason", "mode", "engine", "settled", "manual", "p", "edge", "contracts", "shares")
    try:
        tr = json.loads((D / "desk_state.json").read_text()).get("trades", [])
        print("RDUMP-KEYS " + json.dumps(sorted(tr[-1]) if tr else []), flush=True)
        emit("trades", [{k: t[k] for k in keep if k in t} for t in tr])
    except Exception as e:
        print("RDUMP-ERR trades", type(e).__name__, flush=True)
    try:
        f = json.loads((D / "favorites.json").read_text())
        print("RDUMP-FAVKEYS " + json.dumps({k: type(v).__name__ for k, v in f.items()}), flush=True)
        emit("favs", f)
    except Exception as e:
        print("RDUMP-ERR favs", type(e).__name__, flush=True)
    for name in ("us_lab_report.json", "us_hold.json"):
        try:
            emit(name, json.loads((D / name).read_text()))
        except Exception as e:
            print("RDUMP-ERR", name, type(e).__name__, flush=True)
    print("RDUMP-DONE", flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print("RDUMP-ERR", type(e).__name__, str(e)[:200], flush=True)
