"""Rank Polymarket traders by profit on the markets that resolved in a window.

  python rank.py --end 2026-12-03 --days 30      # the article's run: about 5 hours
  python rank.py --days 3 --shortlist 200        # a quick test: about 10 minutes

Progress prints as it goes, and every step is saved in data/: stop it and run the same
command again, and it carries on where it stopped.

Profit of one wallet on one market = cash in and out from its own fills, splits and merges
over the market's life, plus the shares it still held at resolution times what each share
paid, minus the fees it paid. Only markets that resolved inside the window count, so every
position in the ranking is closed and no open bet is guessed at.

Three steps:
  1. shortlist  the wallets that took the most money back in the window (own sells, payouts)
  2. first pass their cash flow in the window, summed on the server: a few batched queries
  3. exact      per-market profit for every wallet that takes liquidity

Needs the Polymarket history add-on: a market that resolves in the window may have opened
months before it, and the plans alone keep 12 hours to 4 days of fills.
"""
import argparse
import concurrent.futures as cf
import json
import os
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from bq import CONTRACTS, HISTORY_START, POLYMARKET, T0, clock, left, log, query, save

PM = POLYMARKET
# Payouts are redeemed by this helper contract and credited to the trader as Beneficiary:
# $117 million of the $120 million paid in pUSD on 9 Dec 2026. Reading only these also drops
# the redemptions on unregistered conditions, which are direct: 19,686 records of over
# $1 million each on that day, $21.7 billion that never existed.
HELPER = "0xa1200000d0002264c9a1698e001292d00e1b00af"
GROUP_CAP = 100000  # rows one grouped query returns at most
LOOKBACK_DAYS = 60  # history read before the window for wallets too busy to read in full
HEAVY = 20000       # window orders above which a wallet is read on its own
BATCH_ORDERS = 15000  # window orders per batch of light wallets


def fmt(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def parse(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


# ---- 1. shortlist ---------------------------------------------------------------------

def shortlist(start, end, n):
    """Wallets that took the most money back in the window: their own sells, and the payouts
    credited to them. A wallet's profit cannot exceed the money that came back to it, so the
    run checks at the end that nobody off the list could have out-earned the last of the top."""
    d = query(f"""query($since: DateTime, $till: DateTime) {{ EVM(dataset: combined, network: matic) {{
      sells: PredictionTrades(limit: {{count: {n}}} orderBy: {{descendingByField: "usd"}}
        where: {{Trade: {{{PM}, OutcomeTrade: {{IsOutcomeBuy: false}}}}, Block: {{Time: {{since: $since, till: $till}}}}}}) {{
        Trade {{ OutcomeTrade {{ Seller }} }} usd: sum(of: Trade_OutcomeTrade_CollateralAmount) }}
      payouts: PredictionSettlements(limit: {{count: {n}}} orderBy: {{descendingByField: "usd"}}
        where: {{Settlement: {{{PM}, EventType: {{is: "Redemption"}}, IsRepeat: false, Holder: {{is: "{HELPER}"}}}},
                 Block: {{Time: {{since: $since, till: $till}}}}}}) {{
        Settlement {{ Beneficiary }} usd: sum(of: Settlement_Amounts_CollateralAmount) }}
    }} }}""", {"since": start, "till": end})
    sells = {r["Trade"]["OutcomeTrade"]["Seller"]: float(r["usd"]) for r in d["sells"]}
    pays = {r["Settlement"]["Beneficiary"]: float(r["usd"]) for r in d["payouts"]}
    floor = (min(sells.values()) if len(sells) == n else 0) + (min(pays.values()) if len(pays) == n else 0)
    return sorted((set(sells) | set(pays)) - set(CONTRACTS) - {""}), floor


# ---- 2. first pass: window cash flow, many wallets per query ---------------------------

FLOW = f"""query($w: [String!], $since: DateTime, $till: DateTime, $contracts: [String!]) {{
  EVM(dataset: combined, network: matic) {{
    trades: PredictionTrades(limit: {{count: 5000}}
      where: {{Trade: {{{PM}, OutcomeTrade: {{Seller: {{in: $w}}}}}}, Block: {{Time: {{since: $since, till: $till}}}}}}) {{
      Trade {{ OutcomeTrade {{ Seller IsOutcomeBuy }} }}
      usd: sum(of: Trade_OutcomeTrade_CollateralAmount) fee: sum(of: Trade_OutcomeTrade_Fee_Amount) orders: count }}
    taker: PredictionTrades(limit: {{count: 5000}}
      where: {{Trade: {{{PM}, OutcomeTrade: {{Seller: {{in: $w}}, Buyer: {{in: $contracts}}}}}}, Block: {{Time: {{since: $since, till: $till}}}}}}) {{
      Trade {{ OutcomeTrade {{ Seller }} }} usd: sum(of: Trade_OutcomeTrade_CollateralAmount) }}
    pays: PredictionSettlements(limit: {{count: 5000}}
      where: {{Settlement: {{{PM}, EventType: {{is: "Redemption"}}, IsRepeat: false, Holder: {{is: "{HELPER}"}}, Beneficiary: {{in: $w}}}},
              Block: {{Time: {{since: $since, till: $till}}}}}}) {{
      Settlement {{ Beneficiary }} usd: sum(of: Settlement_Amounts_CollateralAmount) }}
    own: PredictionSettlements(limit: {{count: 5000}}
      where: {{Settlement: {{{PM}, IsRepeat: false, Holder: {{in: $w}}}}, Block: {{Time: {{since: $since, till: $till}}}}}}) {{
      Settlement {{ Holder EventType }} usd: sum(of: Settlement_Amounts_CollateralAmount) }}
  }}
}}"""


def first_pass(wallets, start, end, batch=200):
    """{wallet: cash flow in the window, window volume, orders, taker share}."""
    out = {w: {"sells": 0.0, "buys": 0.0, "fees": 0.0, "orders": 0, "taker": 0.0, "pays": 0.0,
               "splits": 0.0, "merges": 0.0, "direct": 0.0} for w in wallets}
    since_t = time.time()
    for i in range(0, len(wallets), batch):
        d = query(FLOW, {"w": wallets[i:i + batch], "since": start, "till": end, "contracts": CONTRACTS})
        for r in d["trades"]:
            o = r["Trade"]["OutcomeTrade"]; x = out[o["Seller"]]
            x["buys" if o["IsOutcomeBuy"] else "sells"] += float(r["usd"])
            x["fees"] += float(r["fee"] or 0); x["orders"] += int(r["orders"])
        for r in d["taker"]:
            out[r["Trade"]["OutcomeTrade"]["Seller"]]["taker"] += float(r["usd"])
        for r in d["pays"]:
            out[r["Settlement"]["Beneficiary"]]["pays"] += float(r["usd"])
        for r in d["own"]:
            s = r["Settlement"]; key = {"Split": "splits", "Merge": "merges", "Redemption": "direct"}[s["EventType"]]
            out[s["Holder"]][key] += float(r["usd"])
        n = min(i + batch, len(wallets))
        log(f"  {n:,}/{len(wallets):,} wallets{left(n, len(wallets), since_t)}")
    for x in out.values():
        x["volume"] = x["buys"] + x["sells"]
        x["taker_share"] = x["taker"] / x["volume"] if x["volume"] else 0
        x["cash_flow"] = x["sells"] - x["buys"] - x["fees"] + x["pays"] + x["direct"] + x["merges"] - x["splits"]
    return out


# ---- 3. exact profit per market --------------------------------------------------------

OWN = f"""query($w: String!, $since: DateTime, $till: DateTime) {{ EVM(dataset: combined, network: matic) {{
  PredictionTrades(limit: {{count: {GROUP_CAP}}}
    where: {{Trade: {{{PM}, OutcomeTrade: {{Seller: {{is: $w}}}}}}, Block: {{Time: {{since: $since, till: $till}}}}}}) {{
    Trade {{ OutcomeTrade {{ IsOutcomeBuy }} Prediction {{ ConditionId Outcome {{ Index }} }} }}
    shares: sum(of: Trade_OutcomeTrade_Amount) usd: sum(of: Trade_OutcomeTrade_CollateralAmount)
    fee: sum(of: Trade_OutcomeTrade_Fee_Amount) }} }} }}"""

SETS = f"""query($w: String!, $since: DateTime, $till: DateTime) {{ EVM(dataset: combined, network: matic) {{
  PredictionSettlements(limit: {{count: {GROUP_CAP}}}
    where: {{any: [{{Settlement: {{Holder: {{is: $w}}}}}}, {{Settlement: {{Beneficiary: {{is: $w}}}}}}],
            Settlement: {{{PM}, EventType: {{in: ["Split", "Merge"]}}, IsRepeat: false}},
            Block: {{Time: {{since: $since, till: $till}}}}}}) {{
    Settlement {{ EventType Prediction {{ ConditionId }} }}
    shares: sum(of: Settlement_Amounts_Amount) usd: sum(of: Settlement_Amounts_CollateralAmount) }} }} }}"""


def grouped(q, w, start, end):
    """One grouped query over the whole history if it fits under the row cap; otherwise the
    LOOKBACK_DAYS before the window plus the window, in weekly pieces added up here."""
    try:
        rows = list(query(q, {"w": w, "since": HISTORY_START, "till": end}, tries=2).values())[0]
        if len(rows) < GROUP_CAP:
            return rows, "full"
    except RuntimeError:
        pass  # too big to send back in one piece
    rows, t, stop = [], parse(start) - timedelta(days=LOOKBACK_DAYS), parse(end)
    while t < stop:
        u = min(t + timedelta(days=7), stop)
        piece = list(query(q, {"w": w, "since": fmt(t), "till": fmt(u)}).values())[0]
        if len(piece) >= GROUP_CAP:
            raise RuntimeError(f"{w}: more than {GROUP_CAP} groups in one week")
        rows += piece
        t = u
    return rows, f"{LOOKBACK_DAYS}d"


def exact(w, start, end, pool):
    own, sets = pool.submit(grouped, OWN, w, start, end), pool.submit(grouped, SETS, w, start, end)
    (o, mode_o), (s, mode_s) = own.result(), sets.result()
    return {"own": o, "sets": s, "history": mode_o if mode_o == mode_s else f"{mode_o}/{mode_s}"}


OWN_BATCH = f"""query($w: [String!], $till: DateTime) {{ EVM(dataset: combined, network: matic) {{
  PredictionTrades(limit: {{count: {GROUP_CAP}}}
    where: {{Trade: {{{PM}, OutcomeTrade: {{Seller: {{in: $w}}}}}}, Block: {{Time: {{since: "{HISTORY_START}", till: $till}}}}}}) {{
    Trade {{ OutcomeTrade {{ Seller IsOutcomeBuy }} Prediction {{ ConditionId Outcome {{ Index }} }} }}
    shares: sum(of: Trade_OutcomeTrade_Amount) usd: sum(of: Trade_OutcomeTrade_CollateralAmount)
    fee: sum(of: Trade_OutcomeTrade_Fee_Amount) }} }} }}"""

SETS_BATCH = f"""query($w: [String!], $till: DateTime) {{ EVM(dataset: combined, network: matic) {{
  PredictionSettlements(limit: {{count: {GROUP_CAP}}}
    where: {{any: [{{Settlement: {{Holder: {{in: $w}}}}}}, {{Settlement: {{Beneficiary: {{in: $w}}}}}}],
            Settlement: {{{PM}, EventType: {{in: ["Split", "Merge"]}}, IsRepeat: false}},
            Block: {{Time: {{since: "{HISTORY_START}", till: $till}}}}}}) {{
    Settlement {{ Holder Beneficiary EventType Prediction {{ ConditionId }} }}
    shares: sum(of: Settlement_Amounts_Amount) usd: sum(of: Settlement_Amounts_CollateralAmount) }} }} }}"""


def exact_batch(ws, start, end):
    """Whole-history fills, splits and merges of many wallets in two queries, split per wallet
    here. A batch that hits the row cap, or is too big to send, is halved and read again."""
    try:
        own = query(OWN_BATCH, {"w": ws, "till": end}, tries=2)["PredictionTrades"]
        sets = query(SETS_BATCH, {"w": ws, "till": end}, tries=2)["PredictionSettlements"]
        if len(own) < GROUP_CAP and len(sets) < GROUP_CAP:
            out = {w: {"own": [], "sets": [], "history": "full"} for w in ws}
            for r in own:
                out[r["Trade"]["OutcomeTrade"]["Seller"]]["own"].append(r)
            for r in sets:
                s = r["Settlement"]
                for w in {s["Holder"], s["Beneficiary"]} & set(ws):
                    out[w]["sets"].append(r)
            return out
    except RuntimeError:
        pass
    if len(ws) == 1:  # too big on its own: read the weeks before and in the window instead
        o, mode_o = grouped(OWN, ws[0], start, end)
        s, mode_s = grouped(SETS, ws[0], start, end)
        return {ws[0]: {"own": o, "sets": s, "history": mode_o if mode_o == mode_s else f"{mode_o}/{mode_s}"}}
    half = len(ws) // 2
    return {**exact_batch(ws[:half], start, end), **exact_batch(ws[half:], start, end)}


def resolved_between(start, end, out_dir):
    """Every market that resolved in [start, end): condition -> time, winner, title. Cached."""
    path = os.path.join(out_dir, f"resolved-{start[:10]}-{end[:10]}.json")
    if os.path.exists(path):
        log(f"      loaded from {path}")
        return json.load(open(path))
    res, since = {}, start
    while True:
        d = query(f"""query($since: DateTime, $till: DateTime) {{ EVM(dataset: combined, network: matic) {{
          PredictionManagements(limit: {{count: 10000}} orderBy: {{ascending: Block_Time}}
            where: {{Management: {{EventType: {{is: "Resolved"}}, {PM}}}, Block: {{Time: {{since: $since, till: $till}}}}}}) {{
            Block {{ Time }} Management {{ Prediction {{ Condition {{ Id }} Outcome {{ Index Label }} Question {{ Title }} }} }} }} }} }}""",
                  {"since": since, "till": end})
        page = d["PredictionManagements"]
        for m in page:
            p = m["Management"]["Prediction"]
            res[p["Condition"]["Id"]] = {"time": m["Block"]["Time"], "winner": p["Outcome"]["Index"] if p["Outcome"]["Label"] else None,
                                         "label": p["Outcome"]["Label"], "title": p["Question"]["Title"]}
        if len(page) < 10000:
            break
        since = page[-1]["Block"]["Time"]  # the boundary second is read twice; the dict keeps one
        done = (parse(since) - parse(start)) / (parse(end) - parse(start))
        log(f"  {len(res):,} markets so far, read up to {since[:16].replace('T', ' ')} ({min(done, 1):.0%} of the window)")
    save(path, res)
    return res


def score(w, flows, res):
    cash, fee = defaultdict(float), defaultdict(float)
    shares = defaultdict(lambda: defaultdict(float))
    for r in flows["own"]:
        p = r["Trade"]["Prediction"]
        c, i, buy = p["ConditionId"], p["Outcome"]["Index"], r["Trade"]["OutcomeTrade"]["IsOutcomeBuy"]
        cash[c] += -float(r["usd"]) if buy else float(r["usd"])
        shares[c][i] += float(r["shares"]) if buy else -float(r["shares"])
        fee[c] += float(r["fee"] or 0)
    for r in flows["sets"]:
        c, split = r["Settlement"]["Prediction"]["ConditionId"], r["Settlement"]["EventType"] == "Split"
        sh, usd = float(r["shares"]), float(r["usd"])
        for i in (0, 1):  # a split mints one share of each outcome; a merge burns one of each
            shares[c][i] += sh if split else -sh
        cash[c] += -usd if split else usd
    markets, short = [], 0
    for c in set(cash) | set(shares):
        m = res.get(c)
        if not m or not m["title"]:  # resolved outside the window, or not a registered market
            continue
        payout = {m["winner"]: 1.0} if m["winner"] is not None else {0: 0.5, 1: 0.5}  # no single winner: half each
        gross = cash[c] + sum(sh * payout.get(i, 0.0) for i, sh in shares[c].items())
        short += any(sh < -0.01 for sh in shares[c].values())  # sold shares bought before the history read
        markets.append({"title": m["title"], "pnl": gross - fee[c], "fee": fee[c]})
    best = max(markets, key=lambda m: m["pnl"], default=None)
    return {"pnl": round(sum(m["pnl"] for m in markets), 2), "fees": round(sum(m["fee"] for m in markets), 2),
            "markets": len(markets), "winning_markets": sum(m["pnl"] > 0 for m in markets),
            "best_market": best["title"] if best else "", "best_market_pnl": round(best["pnl"], 2) if best else 0,
            "markets_short": short, "history": flows["history"]}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--end", default=datetime.now(timezone.utc).strftime("%Y-%m-%d"), help="window end, a UTC date")
    ap.add_argument("--days", type=int, default=30)
    ap.add_argument("--shortlist", type=int, default=5000, help="wallets taken from each of the two inflow lists")
    ap.add_argument("--top", type=int, default=100)
    ap.add_argument("--min-markets", type=int, default=5, help="resolved markets a ranked wallet traded")
    ap.add_argument("--min-taker", type=float, default=0.5, help="share of its volume that took liquidity")
    ap.add_argument("--max-orders", type=int, default=3000, help="orders in the window a followed wallet placed at most")
    ap.add_argument("--workers", type=int, default=4, help="wallets scored at once, two requests each")
    ap.add_argument("--out", default="data")
    a = ap.parse_args()
    end_dt = datetime.strptime(a.end, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    start, end = fmt(end_dt - timedelta(days=a.days)), fmt(end_dt)

    size = ("about 5 hours" if a.days >= 20 and a.shortlist >= 3000 else
            "about 10 minutes" if a.days <= 3 and a.shortlist <= 300 else "minutes to hours, depending on --days and --shortlist")
    log(f"rank.py: ranks Polymarket traders by profit on the markets that resolved from {start[:10]} to {end[:10]}.")
    log(f"Four steps; this run should take {size}. Each step is saved in {a.out}/, so you can stop "
        "and rerun the same command to carry on.")
    log(f"[1/4] Shortlist: the {a.shortlist:,} wallets that sold the most and the {a.shortlist:,} that received the most "
        "in payouts (one query)")
    wallets, floor = shortlist(start, end, a.shortlist)
    log(f"      {len(wallets):,} wallets on the shortlist")
    fp_path = os.path.join(a.out, f"firstpass-{a.end}-{a.days}d.json")
    if os.path.exists(fp_path):
        log(f"[2/4] First pass: loaded from {fp_path}")
        flow = json.load(open(fp_path))
    else:
        log(f"[2/4] First pass: each wallet's money in and out in the window, and how often it takes liquidity, "
            f"{-(-len(wallets) // 200)} queries")
        flow = first_pass(wallets, start, end)
        save(fp_path, flow)
    for x in flow.values():
        x["inflow"] = x["sells"] + x["pays"] + x["direct"]  # money that came back in the window
    # Only wallets that take liquidity can be copied. A market maker's fills are its quotes
    # being hit, and its shares come from splits and conversions a trade feed never shows.
    takers = sorted((w for w in wallets if flow[w]["taker_share"] >= a.min_taker), key=lambda w: -flow[w]["cash_flow"])
    makers = [w for w in wallets if flow[w]["taker_share"] < a.min_taker]
    log(f"      {len(takers):,} take liquidity on at least {a.min_taker:.0%} of their volume and will be scored; "
        f"{len(makers):,} mostly quote prices and are left out")
    log("[3/4] Resolved markets: every market that resolved in the window, and its winner")
    res = resolved_between(start, end, a.out)
    log(f"      {len(res):,} markets resolved in the window")

    # Exact profit for every wallet that takes liquidity. No cheaper measure finds the top:
    # window cash flow misses payouts that do not go through the helper, and money returned
    # rewards busy traders over profitable ones. Light wallets are read in batches; wallets
    # with more than HEAVY orders in the window are read one at a time.
    cache_path = os.path.join(a.out, f"scored-{a.end}-{a.days}d.jsonl")
    scored = {}
    if os.path.exists(cache_path):
        for line in open(cache_path):
            x = json.loads(line); scored[x["wallet"]] = x["score"]
        log(f"      {len(scored):,} wallets already scored in {cache_path}; carrying on from there")
    cache = open(cache_path, "a")
    failed = []
    todo = sorted((w for w in takers if w not in scored), key=lambda w: flow[w]["orders"])
    heavy = [w for w in todo if flow[w]["orders"] > HEAVY]
    batches, cur, size = [], [], 0
    for w in (w for w in todo if flow[w]["orders"] <= HEAVY):
        if cur and (size + flow[w]["orders"] > BATCH_ORDERS or len(cur) >= 40):
            batches.append(cur); cur, size = [], 0
        cur.append(w); size += flow[w]["orders"]
    if cur:
        batches.append(cur)
    log(f"[4/4] Scoring: each wallet's full history since {HISTORY_START[:10]}, profit on every market that resolved. "
        f"The slow step.")
    log(f"      {len(todo):,} wallets to score, in {len(batches):,} groups of light wallets and {len(heavy):,} heavy "
        "ones read on their own")

    def keep(w, flows):
        scored[w] = score(w, flows, res)
        cache.write(json.dumps({"wallet": w, "score": scored[w]}) + "\n"); cache.flush()

    pool = cf.ThreadPoolExecutor(a.workers * 2)
    # Time left is paced by orders, not wallets: the busiest wallets are read last and take longest.
    started, last_log, done_w, done_o = time.time(), 0.0, 0, 0
    total_o = sum(flow[w]["orders"] for w in todo) or 1
    with cf.ThreadPoolExecutor(a.workers) as ex:
        futs = {ex.submit(exact_batch, b, start, end): b for b in batches}
        futs.update({ex.submit(exact, w, start, end, pool): [w] for w in heavy})
        for n, f in enumerate(cf.as_completed(futs), 1):
            ws = futs[f]
            try:
                got = f.result()
                if len(ws) == 1 and "own" in got:
                    keep(ws[0], got)
                else:
                    for w, flows in got.items():
                        keep(w, flows)
            except RuntimeError as exc:
                failed += ws; log(f"  could not score {len(ws)} wallet(s), skipped: {str(exc)[:120]}")
            done_w += len(ws)
            done_o += sum(flow[w]["orders"] for w in ws)
            if time.time() - last_log >= 15 or n == len(futs):  # a line every 15 s at most
                last_log = time.time()
                log(f"  {done_w:,}/{len(todo):,} wallets scored{left(done_o, total_o, started)}")
    cf_rank = {w: i for i, w in enumerate(takers, 1)}
    rows = []
    for w, s in scored.items():
        f = flow[w]
        if w not in cf_rank:
            continue  # scored in an earlier run under other settings
        rows.append({"wallet": w, **s, "cash_flow_rank": cf_rank[w], "cash_flow": round(f["cash_flow"], 2),
                     "inflow": round(f["inflow"], 2), "volume": round(f["volume"], 2),
                     "orders": f["orders"], "taker_share": round(f["taker_share"], 4)})
    rows.sort(key=lambda r: -r["pnl"])
    for i, r in enumerate(rows, 1):
        r["rank"] = i
    # Followed: profitable over several markets, and slow enough to copy. A wallet placing
    # more than --max-orders orders in the window is a bot no copier can keep up with.
    followed = [r for r in rows if r["pnl"] > 0 and r["markets"] >= a.min_markets and r["orders"] <= a.max_orders][:a.top]
    for i, r in enumerate(followed, 1):
        r["follow_rank"] = i
    cut = followed[-1]["pnl"] if len(followed) == a.top else 0
    meta = {"start": start, "end": end, "shortlist": len(wallets), "takers": len(takers), "makers": len(makers),
            "scored": len(scored), "failed": failed, "markets_resolved": len(res),
            "inflow_floor": round(floor, 2), "top_cut_pnl": round(cut, 2),
            "shortlist_complete": cut >= floor,  # nobody off the shortlist can out-earn the last of the top
            "deepest_cash_flow_rank_in_top": max((r["cash_flow_rank"] for r in followed), default=0),
            "min_markets": a.min_markets, "min_taker": a.min_taker, "max_orders": a.max_orders,
            "lookback_days": LOOKBACK_DAYS}
    save(os.path.join(a.out, f"ranking-{a.end}.json"), {"meta": meta, "followed": followed, "wallets": rows,
                                                        "first_pass": flow})
    log(f"Done in {clock(time.time() - T0)}. {len(rows):,} wallets scored, {sum(r['pnl'] > 0 for r in rows):,} made money; "
        f"{len(followed)} make the list (profitable over {a.min_markets}+ markets, {a.max_orders:,} orders or fewer).")
    log(f"Saved {os.path.join(a.out, f'ranking-{a.end}.json')}. Next: python signals.py follows them live.\n")
    print(f"{'#':>3}  {'wallet':42}  {'profit':>12}  {'markets':>7}  {'won':>5}  {'taker':>5}  best market")
    for r in followed:
        print(f"{r['follow_rank']:>3}  {r['wallet']}  {r['pnl']:>12,.0f}  {r['markets']:>7}  {r['winning_markets']:>5}  "
              f"{r['taker_share']:>5.0%}  {r['best_market'][:40]}")


if __name__ == "__main__":
    main()
