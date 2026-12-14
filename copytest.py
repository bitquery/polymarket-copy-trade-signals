"""Would copying the ranked traders have paid? An out-of-sample test.

  python copytest.py --ranking data/ranking-2026-12-03.json --days 7    # about 40 minutes

Takes the followed wallets of a ranking and every buy they filled in the days after its
window. For each buy in a market that has since resolved, it compares two holds to the
result: the trader's, at the trader's price, and a copier's, buying the same outcome at
the first price anyone paid after a delay (2, 10, 30 and 60 seconds after the trader's
block). The gap between the two prices is what the delay costs.

Prices come from the fills of that outcome token, so the copier is assumed to get the
next price anyone got, for the same size. On a thin book a large copy would pay more.
"""
import argparse
import bisect
import csv
import json
import os
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from bq import CONTRACTS, POLYMARKET, T0, clock, left, log, query, save
from rank import resolved_between

DELAYS = (2, 10, 30, 60)


def ts(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def followed_fills(wallets, start, end):
    """Every order the wallets filled in [start, end), oldest first, paged by time."""
    rows, since = [], start
    while True:
        d = query(f"""query($w: [String!], $since: DateTime, $till: DateTime) {{ EVM(dataset: combined, network: matic) {{
          PredictionTrades(limit: {{count: 10000}} orderBy: [{{ascending: Block_Time}}, {{ascending: Log_Index}}]
            where: {{TransactionStatus: {{Success: true}}, Trade: {{{POLYMARKET}, OutcomeTrade: {{Seller: {{in: $w}}}}}},
                    Block: {{Time: {{since: $since, till: $till}}}}}}) {{
            Block {{ Time }} Transaction {{ Hash }} Log {{ Index }}
            Trade {{ OutcomeTrade {{ Seller Buyer IsOutcomeBuy Amount CollateralAmount Price }}
                     Prediction {{ ConditionId Outcome {{ Index Label }} OutcomeToken {{ AssetId }} Question {{ Title }} }} }} }} }} }}""",
                  {"w": wallets, "since": since, "till": end})
        page = d["PredictionTrades"]
        rows += page
        log(f"  {len(rows):,} orders read")
        if len(page) < 10000:
            break
        since = page[-1]["Block"]["Time"]  # repeats on the boundary second are dropped below
    seen, out = set(), []
    for r in rows:
        k = (r["Transaction"]["Hash"], r["Log"]["Index"])
        if k not in seen:
            seen.add(k); out.append(r)
    return out


def tape(asset, since, till):
    """(time, price) of every fill of one outcome token in the window, as the owner's own price."""
    d = query(f"""query($a: String, $since: DateTime, $till: DateTime) {{ EVM(dataset: combined, network: matic) {{
      PredictionTrades(limit: {{count: 25000}} orderBy: {{ascending: Block_Time}}
        where: {{Trade: {{{POLYMARKET}, Prediction: {{OutcomeToken: {{AssetId: {{is: $a}}}}}}}},
                Block: {{Time: {{since: $since, till: $till}}}}}}) {{
        Block {{ Time }} Trade {{ OutcomeTrade {{ Seller Price }} }} }} }} }}""", {"a": asset, "since": since, "till": till})
    return [(ts(r["Block"]["Time"]), float(r["Trade"]["OutcomeTrade"]["Price"]), r["Trade"]["OutcomeTrade"]["Seller"].lower())
            for r in d["PredictionTrades"] if r["Trade"]["OutcomeTrade"]["Price"]]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ranking", required=True)
    ap.add_argument("--days", type=int, default=7)
    ap.add_argument("--out", default="data")
    a = ap.parse_args()
    rk = json.load(open(a.ranking))
    wallets = [r["wallet"] for r in rk["followed"]]
    start = rk["meta"]["end"]
    end = iso(ts(start) + a.days * 86400)
    log(f"copytest.py: holds every buy the {len(wallets)} wallets made in the {a.days} days after their ranking to the result, "
        "at their price and at a copier's price 2 to 60 seconds later. About 40 minutes for 7 days.")
    log(f"[1/3] Reading every order the wallets filled from {start[:10]} to {end[:10]}")
    fills = followed_fills(wallets, start, end)
    log(f"      {len(fills):,} orders")
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:00:00Z")
    log("[2/3] Reading every market resolved since then, to know what each buy paid")
    res = resolved_between(start, now, a.out)  # every market resolved since the follow window began

    buys = []
    for f in fills:
        o, p = f["Trade"]["OutcomeTrade"], f["Trade"]["Prediction"]
        m = res.get(p["ConditionId"])
        if not o["IsOutcomeBuy"] or not m or not m["title"]:
            continue
        payout = (1.0 if m["winner"] == p["Outcome"]["Index"] else 0.0) if m["winner"] is not None else 0.5
        buys.append({"t": ts(f["Block"]["Time"]), "wallet": o["Seller"].lower(), "asset": p["OutcomeToken"]["AssetId"],
                     "price": float(o["Price"]), "usd": float(o["CollateralAmount"]), "shares": float(o["Amount"]),
                     "taker": o["Buyer"].lower() in CONTRACTS, "payout": payout, "title": p["Question"]["Title"],
                     "outcome": p["Outcome"]["Label"], "tx": f["Transaction"]["Hash"]})
    log(f"      {len(buys):,} buys in markets resolved by now")

    by_asset = defaultdict(list)
    for b in buys:
        by_asset[b["asset"]].append(b)
    log(f"[3/3] Reading the next prices after each buy: one query per outcome token, {len(by_asset):,} tokens. The slow step.")
    started, last_log = time.time(), 0.0
    for n, (asset, bs) in enumerate(by_asset.items(), 1):
        t0, t1 = min(b["t"] for b in bs), max(b["t"] for b in bs) + max(DELAYS) + 120
        fills_of = tape(asset, iso(t0), iso(t1))
        times = [x[0] for x in fills_of]
        for b in bs:
            for d in DELAYS:
                # the first fill by someone else in a block after the delay
                i = bisect.bisect_left(times, b["t"] + d)
                while i < len(fills_of) and fills_of[i][2] == b["wallet"]:
                    i += 1
                b[f"copy_{d}"] = fills_of[i][1] if i < len(fills_of) else None
        if time.time() - last_log >= 15 or n == len(by_asset):
            last_log = time.time()
            log(f"  {n:,}/{len(by_asset):,} tokens read{left(n, len(by_asset), started)}")

    path = os.path.join(a.out, f"copytest-{start[:10]}.csv")
    cols = ["t", "wallet", "asset", "price", "usd", "shares", "taker", "payout", "title", "outcome", "tx"] + [f"copy_{d}" for d in DELAYS]
    with open(path, "w", newline="") as fh:
        w = csv.DictWriter(fh, cols); w.writeheader(); w.writerows(buys)

    def ret(rows, key):
        """Profit per dollar of a hold to the result, buying at the price in `key`, same dollars as the trader."""
        spent = sum(r["usd"] for r in rows)
        got = sum(r["usd"] / r[key] * r["payout"] for r in rows if r[key])
        return (got - spent) / spent if spent else 0

    full = [b for b in buys if all(b[f"copy_{d}"] for d in DELAYS)]
    summary = {"start": start, "end": end, "wallets": len(wallets), "orders": len(fills), "buys": len(buys),
               "buys_priced": len(full), "trader_return": round(ret(full, "price"), 4)}
    for d in DELAYS:
        moves = [b[f"copy_{d}"] - b["price"] for b in full]
        summary[f"copy_{d}_return"] = round(ret(full, f"copy_{d}"), 4)
        summary[f"copy_{d}_median_move"] = round(sorted(moves)[len(moves) // 2], 4) if moves else None
        summary[f"copy_{d}_worse_1c"] = round(sum(m >= 0.01 for m in moves) / len(moves), 4) if moves else None
    save(os.path.join(a.out, f"copytest-{start[:10]}.json"), summary)
    log(f"Done in {clock(time.time() - T0)}. Saved {path} and the summary below.\n")
    print(json.dumps(summary, indent=1))


if __name__ == "__main__":
    main()
