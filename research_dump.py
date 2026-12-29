"""One-off, read-only: print Winston's 10-per-second price recording (prices only) to the private Railway log in
compressed chunks (RDUMP2 lines) for offline research, on a half-second grid."""
import base64, json, os, sys, time, zlib
from pathlib import Path

D = Path(os.environ.get("DATA_DIR", "/data"))


def main():
    rounds, stats = {}, {}
    for f in ("hires.jsonl.1", "hires.jsonl"):
        n, lo, hi = 0, None, None
        if (D / f).exists():
            for line in (D / f).open():
                try:
                    r = json.loads(line)
                    ws, i = int(r["ws"]), int((r["t"] - r["ws"]) * 2 + 0.999)  # value known at or before grid point i
                except Exception:
                    continue
                n += 1
                lo, hi = lo or r["t"], r["t"]
                if 0 <= i < 600:
                    rounds.setdefault(ws, {})[i] = [r.get(k) for k in ("b", "ub", "ua", "mb", "ma")]
        stats[f] = [n, lo, hi]
    print("RDUMP2-STATS " + json.dumps(stats) + f" rounds {len(rounds)}", flush=True)
    ks = sorted(rounds)
    for c in range(0, len(ks), 10):
        obj = {k: [[i, *rounds[k][i]] for i in sorted(rounds[k])] for k in ks[c:c + 10]}
        b = base64.b85encode(zlib.compress(json.dumps(obj, separators=(",", ":")).encode(), 9)).decode()
        parts = [b[i:i + 12000] for i in range(0, len(b), 12000)]
        for i, p in enumerate(parts):
            print(f"RDUMP2 h{c // 10} {i} {len(parts)} {p}", flush=True)
            time.sleep(0.03)
    print("RDUMP2-DONE", flush=True)


try:
    main()
except Exception as e:
    print("RDUMP2-ERR", type(e).__name__, str(e)[:200], flush=True)
