# Polymarket copy-trade signals

Rank Polymarket traders by real profit, then follow the top 100 live: one line per order
they fill, about a second after it settles on Polygon. Built on the
[Bitquery Polymarket API](https://bitquery.io/products/polymarket-api).

Walkthrough: [Polymarket copy trading: the top 100 traders made $17.7M, then lost $1.09M in the next 8 days](https://bitquery.io/blog/polymarket-copy-trading-signals)

```
16:00:54  #41  0xfbe66593e49c4e7a7180a2582f041158bfb800f8  BUY  Yes          @ 0.670  $  1,315.35  taker  lag  0.7s  Will the Fed increase interest rates by 25 bps after the Jan
16:02:57  #29  0x24ded84d901a743cfee095f8082b0f9f647183cb  BUY  No           @ 0.770  $     38.50  maker  lag  0.7s  Will AI solve the Riemann Hypothesis in 2026?
16:04:07  #72  0xa29a95714f8dd50a11ef1d80ce5b5485fa408264  SELL Spirit       @ 0.419  $ 10,154.34  taker  lag  1.2s  Counter-Strike: FURIA vs Spirit (BO3) - PGL Major Singapore
```

What we found, ranking on markets resolved 3 November to 3 December 2026:

- The 100 traders on the list made $17.7M. In the next eight days the same 100 lost $1.09M, and 39 of the 77 with a result stayed profitable (`persist.py`).
- Their next 10,013 buys, held to the result, lost 3.9% at their own prices and 3.3% for a copier two seconds behind (`copytest.py`).
- A signal reached our script 0.99 seconds after its block at the median (`signals.py`, one hour on 11 Dec 2026).

The list itself is in [`results/`](results).

This repository reads data only. It places no orders and holds no keys.

## Run it

```bash
git clone https://github.com/bitquery/polymarket-copy-trade-signals && cd polymarket-copy-trade-signals
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env        # then put your token in .env
python signals.py --minutes 10
```

**The ranking is already done.** The 100 wallets we ranked on markets resolved from
3 November to 3 December 2026 ship in [`results/followed-2026-12-03.csv`](results), and
`signals.py` follows them out of the box. It starts in seconds. These traders place a few
orders an hour each, so the screen can stay empty for minutes; the script says when it is
still listening.

**Re-ranking takes time.** To rank traders on newer markets, run `rank.py` first:

| Command | What it ranks | Time |
|---|---|---|
| `python rank.py --days 3 --shortlist 200` | A quick test: 3 days, a few hundred wallets | about 10 minutes |
| `python rank.py --days 30` | The full run, as in the article: 30 days, about 8,000 wallets | about 5 hours |

Most of the time goes to scoring, which reads each wallet's full history since September 2025.
`rank.py` prints each step with the time left, and saves its progress in `data/`: stop it and
run the same command again, and it carries on. Once it finishes, `signals.py` follows the new
list automatically. The test scripts need a ranking too: `copytest.py` takes about 40 minutes
and `persist.py` about 20.

Get a token at [account.bitquery.io](https://account.bitquery.io/auth/signup). The live feed
needs a plan with streams, and the 30-day ranking needs the Polymarket history add-on.

| Script | What it does |
|---|---|
| `rank.py` | Profit of every large wallet that takes liquidity, on the markets that resolved in the window, and the 100 to follow |
| `signals.py` | One WebSocket subscription, filtered on the server to those wallets; prints each order they fill |
| `persist.py` | The followed wallets' profit, exits included, on the markets that resolved after the window |
| `copytest.py` | The followed wallets' buys after the window, held to the result at their price and at a copier's price 2 to 60 seconds later |

`signals.py --clock-offset 0.55` adds your clock's offset to the printed lag. Read it with
`sntp time.apple.com`: a laptop clock half a second slow makes every lag look half a second short.

## How profit is counted

For each market that resolved in the window, a wallet's profit is the cash in and out of its
own fills, splits and merges over the market's life, plus the shares it held at the end times
what each share paid, minus its trading fees. Every position in the ranking is closed, so
nothing is guessed at. The followed list keeps wallets that take liquidity on at least half
their volume, traded five or more resolved markets and place 100 orders a day or fewer.

## What the code handles

1. **`Buyer` is not the buyer.** On a Polymarket fill, the wallet whose order filled is the
   `Seller` field, and `IsOutcomeBuy` says whether that wallet bought or sold. Count a
   wallet's own orders as the rows where it is `Seller`, or most trades flip sign.
2. **Cash flow hides profit.** 60 of the 100 had negative cash flow in the window. Value each
   position at the market's result instead.
3. **Unregistered conditions.** On 9 Dec 2026, 19,686 redemption records worth $21.7B sat on
   conditions with no market title. Score only registered markets.
4. **Payouts go through a helper contract.** Most redemptions have
   `0xa1200000d0002264c9a1698e001292d00e1b00af` as `Holder`; the trader is `Beneficiary`.
5. **Market makers and bots.** Wallets that mostly quote, or place hundreds of orders a day,
   are left out of the followed list: there is nothing a person can copy.
6. **The stream.** `Price` comes back empty on the stream, so the feed works it out from the
   dollars and shares. A filtered subscription sends nothing while the wallets are quiet, so the
   feed checks the line with WebSocket pings instead of a silence timer.

## Cost

The live feed is one stream: the Pro plan, $99 a month or $69 billed yearly. Ranking 30 days
needs the Polymarket history add-on, $150 a month or $105 billed yearly: the plans keep 12
hours to 4 days of on-chain data. Prices read on the Bitquery pricing page on 14 Dec 2026.

MIT licence.
