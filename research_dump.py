"""One-off, read-only: print Winston's recorded market data to the private Railway log in compressed chunks (RDUMP3 lines)
so it can be studied offline. Prints prices, results and paper trades only: no keys, accounts or emails."""
import base64, json, os, sys, time, zlib
from collections import defaultdict
from pathlib import Path

D = Path(os.environ.get("DATA_DIR", "/data"))


def emit(tag, obj, size=12000):
    b = base64.b85encode(zlib.compress(json.dumps(obj, separators=(",", ":")).encode(), 9)).decode()
    parts = [b[i:i + size] for i in range(0, len(b), size)]
    for i, p in enumerate(parts):
        print(f"RDUMP3 {tag} {i} {len(parts)} {p}", flush=True)
        time.sleep(0.02)


def main():
    print("RDUMP3-FILES " + json.dumps({p.name: p.stat().st_size for p in D.iterdir() if p.is_file()}), flush=True)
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
            if r["ws"] < 1798580000:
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
        print("RDUMP3-ERR res", type(e).__name__, flush=True)
    print("RDUMP3-DONE", flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print("RDUMP3-ERR", type(e).__name__, str(e)[:200], flush=True)
