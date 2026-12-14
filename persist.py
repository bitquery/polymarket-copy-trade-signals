"""Did the ranked traders keep winning? Their real profit, exits included, on the markets that
resolved in the days after the ranking window.

  python persist.py --ranking data/ranking-2026-12-03.json --until 2026-12-11T12:00:00Z    # about 20 minutes
"""
import argparse
import json
import os
import time

from bq import T0, clock, left, log, save
from rank import exact_batch, resolved_between, score


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ranking", required=True)
    ap.add_argument("--until", required=True, help="end of the follow window, an ISO time")
    ap.add_argument("--out", default="data")
    a = ap.parse_args()
    rk = json.load(open(a.ranking))
    start = rk["meta"]["end"]
    wallets = [r["wallet"] for r in rk["followed"]]
    log(f"persist.py: the {len(wallets)} wallets' real profit on markets that resolved from {start[:10]} to {a.until[:16]}. "
        "About 20 minutes.")
    log("[1/3] Reading the markets that resolved in that window")
    # The cache may run past --until; keep only the markets resolved inside the window.
    res = {c: m for c, m in resolved_between(start, a.until, a.out).items() if start <= m["time"] < a.until}
    log(f"      {len(res):,} markets")
    log("[2/3] Reading each wallet's full trading history, 10 wallets a query. The slow step.")
    flows, started = {}, time.time()
    for i in range(0, len(wallets), 10):
        flows.update(exact_batch(wallets[i:i + 10], start, a.until))
        n = min(i + 10, len(wallets))
        log(f"  {n}/{len(wallets)} wallets read{left(n, len(wallets), started)}")
    log("[3/3] Scoring each wallet on those markets")
    after = {w: score(w, flows[w], res) for w in wallets}
    rows = [{"wallet": r["wallet"], "follow_rank": r["follow_rank"], "pnl_before": r["pnl"],
             "pnl_after": after[r["wallet"]]["pnl"], "markets_after": after[r["wallet"]]["markets"]} for r in rk["followed"]]
    active = [r for r in rows if r["markets_after"] > 0]
    summary = {"window": [start, a.until], "followed": len(rows), "traded_after": len(active),
               "profitable_after": sum(r["pnl_after"] > 0 for r in active),
               "pnl_after_total": round(sum(r["pnl_after"] for r in active), 2),
               "pnl_before_total": round(sum(r["pnl_before"] for r in rows), 2)}
    save(os.path.join(a.out, f"persist-{start[:10]}.json"), {"summary": summary, "rows": rows})
    log(f"Done in {clock(time.time() - T0)}. Saved {os.path.join(a.out, f'persist-{start[:10]}.json')}.\n")
    print(json.dumps(summary, indent=1))


if __name__ == "__main__":
    main()
