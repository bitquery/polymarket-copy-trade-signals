"""Bitquery API client and the Polymarket facts the other scripts share."""
import json
import os
import sys
import time

import requests

HTTP = "https://streaming.bitquery.io/graphql"
WS = "wss://streaming.bitquery.io/graphql"
HISTORY_START = "2025-09-01T00:00:00Z"  # first day of the Polymarket history add-on

POLYMARKET = 'Prediction: {Marketplace: {ProtocolName: {is: "polymarket"}}}'

# The other side of a taker's own row is one of these: the exchange that emitted the fill,
# or the router the transaction was sent to. Read from the data, 10 Nov to 10 Dec 2026.
CONTRACTS = [
    "0xe111180000d2663c0091e4f400237545b87b996b",  # exchange
    "0x862f1cff1bd6246a2585e3622137e6f961b34e55",  # exchange (sends no market id)
    "0xe2222d279d744050d28e00520010520000310f59",  # exchange
    "0xe3333700ca9d93003f00f0f71f8515005f6c00aa",  # router in front of 0x862f
    "0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e",  # CTF exchange, older
    "0xc5d563a36ae78145c45a50134d48a1215220f80a",  # neg-risk CTF exchange, older
]


def load_token():
    token = os.environ.get("BITQUERY_TOKEN", "")
    if not token and os.path.exists(".env"):
        for line in open(".env"):
            if line.startswith("BITQUERY_TOKEN="):
                token = line.split("=", 1)[1].strip()
    if not token:
        sys.exit("Set BITQUERY_TOKEN in .env (see .env.example)")
    return token


TOKEN = load_token()


# ---- progress on the terminal -----------------------------------------------------------
# Progress goes to stderr, so the tables on stdout stay clean if you pipe them to a file.
T0 = time.time()


def clock(seconds):
    m, s = divmod(int(seconds), 60)
    h, m = divmod(m, 60)
    return f"{h}:{m:02d}:{s:02d}" if h else f"{m}:{s:02d}"


def log(msg):
    """One progress line, stamped with the time since the script started."""
    print(f"[{clock(time.time() - T0)}] {msg}", file=sys.stderr, flush=True)


def left(done, total, since):
    """'about 4 min left', from the pace so far."""
    if not done or done >= total:
        return ""
    secs = (time.time() - since) / done * (total - done)
    return f", about {max(1, round(secs / 60))} min left" if secs >= 60 else f", about {int(secs) + 1} s left"


def query(q, variables=None, tries=4):
    """Run one GraphQL query and return data["EVM"]. Retries on timeouts and 5xx."""
    for attempt in range(tries):
        try:
            r = requests.post(HTTP, json={"query": q, "variables": variables or {}},
                              headers={"Authorization": f"Bearer {TOKEN}"}, timeout=600)
            body = r.json()
        except (requests.RequestException, ValueError) as exc:
            err = str(exc)[:200]
        else:
            if not body.get("errors"):
                return body["data"]["EVM"]
            err = body["errors"][0]["message"][:300]
        if tries > 2 and attempt < tries - 1:  # tries=2 marks a probe whose failure the caller handles
            log(f"  API call failed ({err[:90]}); retrying in {3 * (attempt + 1)} s")
        time.sleep(3 * (attempt + 1))
    raise RuntimeError(f"query failed after {tries} tries: {err}")


def save(path, obj):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w") as fh:
        json.dump(obj, fh, indent=1)
