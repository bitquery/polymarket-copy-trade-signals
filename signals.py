"""Live signal feed: every order the ranked Polymarket traders fill, the second it settles.

  python signals.py                                   # the top 100 from the newest ranking
  python signals.py --ranking data/ranking-2026-12-03.json --top 50 --log data/signals.csv
  python signals.py --minutes 60                      # stop after an hour
  python signals.py --clock-offset 0.55               # your clock's offset, from `sntp time.apple.com`

One WebSocket subscription, filtered on the server to the wallets you follow, so the socket
carries their orders only. A wallet's own orders are the rows where it is the Seller field:
see README, "Buyer is not the buyer". Data and signals only: this script places no orders.
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import glob
import json
import os
import sys
import time
from datetime import datetime

import websockets

from bq import CONTRACTS, POLYMARKET, TOKEN, WS, clock, log, query

# A filtered subscription sends nothing while the followed wallets are quiet, keep-alives
# included, so silence is not a sign of a dead socket. WebSocket pings check the line instead.
PING_INTERVAL, PING_TIMEOUT = 20, 20
ROW = """
      Block { Time Number }
      Transaction { Hash }
      Log { Index }
      Trade {
        OutcomeTrade { Seller Buyer IsOutcomeBuy Amount CollateralAmount Price }
        Prediction { ConditionId Question { Title } Outcome { Label } OutcomeToken { AssetId } }
      }"""


def where(wallets):
    return (f'{{TransactionStatus: {{Success: true}}, Trade: {{{POLYMARKET}, '
            f'OutcomeTrade: {{Seller: {{in: {json.dumps(wallets)}}}}}}}}}')


def block_epoch(row):
    return datetime.fromisoformat(row["Block"]["Time"].replace("Z", "+00:00")).timestamp()


class Signals:
    def __init__(self, ranked, log_path, clock_offset=0.0):
        self.clock_offset = clock_offset  # seconds the local clock is behind true time (sntp says)
        self.rank = {r["wallet"]: r["follow_rank"] for r in ranked}
        self.wallets = list(self.rank)
        self.seen = {}  # (tx hash, log index) -> block number
        self.last_block = 0
        self.bytes = 0
        self.last_print, self.started = time.time(), time.time()
        self.log = None
        if log_path:
            os.makedirs(os.path.dirname(log_path) or ".", exist_ok=True)
            new = not os.path.exists(log_path)
            self.log_file = open(log_path, "a", newline="")
            self.log = csv.writer(self.log_file, lineterminator="\n")
            if new:
                self.log.writerow(["received_unix", "block_time_unix", "block", "tx_hash", "log_index", "wallet", "rank",
                                   "side", "taker", "outcome", "asset_id", "price", "shares", "usd", "condition_id", "title",
                                   "source"])

    def on_row(self, t, received, source):
        key = (t["Transaction"]["Hash"], int(t["Log"]["Index"]))
        if key in self.seen:
            return
        block = int(t["Block"]["Number"])
        self.seen[key] = block
        self.last_block = max(self.last_block, block)
        o, p = t["Trade"]["OutcomeTrade"], t["Trade"]["Prediction"]
        wallet = o["Seller"].lower()
        side = "BUY " if o["IsOutcomeBuy"] else "SELL"
        taker = o["Buyer"].lower() in CONTRACTS  # the other side of a taker's own row is a contract
        # Price comes back empty on the stream, so work it out: USDC paid per share.
        usd, shares = float(o["CollateralAmount"]), float(o["Amount"])
        price = usd / shares if shares else 0.0
        lag = received - block_epoch(t) + self.clock_offset
        if self.last_print == self.started:
            print(f"{'time':8}  {'#':4} {'wallet':42}  side {'outcome':12}   {'price':5}  {'dollars':>11}  side   lag        market",
                  flush=True)
        self.last_print = time.time()
        print(f"{t['Block']['Time'][11:19]}  #{self.rank.get(wallet, '?'):<3} {wallet}  {side} "
              f"{(p['Outcome']['Label'] or '?')[:12]:<12} @ {price:.3f}  ${usd:>10,.2f}  "
              f"{'taker' if taker else 'maker'}  lag {lag:4.1f}s  {(p['Question']['Title'] or '?')[:60]}", flush=True)
        if self.log:
            self.log.writerow([f"{received:.3f}", int(block_epoch(t)), block, key[0], key[1], wallet, self.rank.get(wallet, ""),
                               side.strip(), int(taker), p["Outcome"]["Label"], p["OutcomeToken"]["AssetId"], f"{price:.6f}",
                               o["Amount"], o["CollateralAmount"], p["ConditionId"], p["Question"]["Title"], source])

    def backfill(self):
        """After a reconnect, read the followed wallets' orders since the last block seen."""
        if not self.last_block:
            return
        d = query(f"""{{ EVM(network: matic) {{ PredictionTrades(limit: {{count: 10000}}
              orderBy: [{{ascending: Block_Number}}, {{ascending: Log_Index}}]
              where: {{TransactionStatus: {{Success: true}}, Block: {{Number: {{ge: "{self.last_block}"}}}},
                      Trade: {{{POLYMARKET}, OutcomeTrade: {{Seller: {{in: {json.dumps(self.wallets)}}}}}}}}}) {{{ROW}
            }} }} }}""")
        now = time.time()
        for t in d["PredictionTrades"]:
            self.on_row(t, now, "backfill")

    async def read(self, ws, queue):
        while True:
            raw = await ws.recv()
            queue.put_nowait((time.time(), raw))  # stamp on arrival; parse elsewhere
            self.bytes += len(raw)

    async def handle(self, queue):
        while True:
            received, raw = await queue.get()
            msg = json.loads(raw)
            if msg["type"] == "data":
                if msg["payload"].get("errors"):
                    raise RuntimeError(msg["payload"]["errors"][0]["message"])
                for t in msg["payload"]["data"]["EVM"].get("PredictionTrades") or []:
                    self.on_row(t, received, "stream")
                if self.log:
                    self.log_file.flush()
            elif msg["type"] == "connection_ack":
                log("Connected. Each order prints the moment it fills, about a second after its block.")
            elif msg["type"] in ("error", "connection_error"):
                raise RuntimeError(str(msg.get("payload")))

    async def heartbeat(self):
        """Say so when the screen has been quiet for a while: the wallets may simply not be trading."""
        while True:
            await asyncio.sleep(60)
            if time.time() - self.last_print >= 60:
                log(f"Still listening: {len(self.seen):,} orders so far in {clock(time.time() - self.started)}. "
                    "Nothing is wrong; the followed wallets are quiet.")

    async def run_once(self):
        sub = f"subscription {{ EVM(network: matic) {{ PredictionTrades(where: {where(self.wallets)}) {{{ROW} }} }} }}"
        log("Connecting to Bitquery's stream")
        async with websockets.connect(f"{WS}?token={TOKEN}", subprotocols=["graphql-ws"],
                                      max_size=None, ping_interval=PING_INTERVAL, ping_timeout=PING_TIMEOUT) as ws:
            await ws.send(json.dumps({"type": "connection_init"}))
            await ws.send(json.dumps({"id": "1", "type": "start", "payload": {"query": sub}}))
            await asyncio.to_thread(self.backfill)
            queue = asyncio.Queue()
            tasks = {asyncio.create_task(self.read(ws, queue)), asyncio.create_task(self.handle(queue)),
                     asyncio.create_task(self.heartbeat())}
            try:
                done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
                for task in done:
                    task.result()
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

    async def run(self, minutes):
        deadline = time.time() + minutes * 60 if minutes else None
        while True:
            remaining = deadline - time.time() if deadline else None
            if remaining is not None and remaining <= 0:
                return
            try:
                await asyncio.wait_for(self.run_once(), timeout=remaining)
            except asyncio.TimeoutError:
                return  # the --minutes deadline
            except (websockets.ConnectionClosed, OSError, RuntimeError) as exc:
                log(f"Connection lost ({str(exc)[:80]}); reconnecting and reading the orders missed meanwhile")
                await asyncio.sleep(1)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ranking", help="a ranking from rank.py, or the CSV in results/ "
                                      "(default: the newest data/ranking-*.json, else results/followed-*.csv)")
    ap.add_argument("--top", type=int, default=100)
    ap.add_argument("--log", help="CSV file for each signal and its lag")
    ap.add_argument("--minutes", type=float)
    ap.add_argument("--clock-offset", type=float, default=0.0,
                    help="seconds your clock is behind true time, from `sntp time.apple.com`; added to the printed lag")
    a = ap.parse_args()
    # A fresh clone has no data/: fall back to the list we published in results/.
    path = a.ranking or max(glob.glob("data/ranking-*.json"), default=None) or max(glob.glob("results/followed-*.csv"), default=None)
    if not path:
        sys.exit("No ranking found: run rank.py first")
    if path.endswith(".csv"):
        ranked = [{"wallet": r["wallet"], "follow_rank": int(r["follow_rank"])} for r in csv.DictReader(open(path))][:a.top]
    else:
        ranked = json.load(open(path))["followed"][:a.top]
    until = (f"for {a.minutes:g} minutes (until {time.strftime('%H:%M', time.localtime(time.time() + a.minutes * 60))} your time)"
             if a.minutes else "until you press Ctrl-C")
    log(f"signals.py: prints every order the {len(ranked)} wallets in {path} fill. Runs {until}.")
    log("These traders place a few orders an hour each, so the screen can stay empty for minutes.")
    if path.endswith(".csv"):
        log("That list ships with the repo. rank.py builds a fresh one (hours for 30 days; see README).")
    s = Signals(ranked, a.log, a.clock_offset)
    try:
        asyncio.run(s.run(a.minutes))
    except KeyboardInterrupt:
        pass
    log(f"Stopped: {len(s.seen):,} orders printed, {s.bytes / 1e6:.2f} MB of stream data."
        + (f" Every order is in {a.log}." if a.log else ""))


if __name__ == "__main__":
    main()
