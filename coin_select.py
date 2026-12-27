#!/usr/bin/env python3
"""Would another coin beat the live Lighter/Hyperliquid one? One paper review per recorded day.

  python coin_select.py          # reviews the newest whole day of SCREENER/data-tokyo (~1 min, Docker)
  python coin_select.py --show   # the last review (`python vps.py check` prints it too)

`python vps.py pull` runs it daily. Each Lighter/Hyperliquid pair is replayed over the last DAYS days
with the live bot's rules (SCREENER report, `--set` below), the public hourly funding of what it held
is added, and a coin scores its mean $/day without its best day. ALERT: the same coin leads two days
running by over EDGE_USD_DAY what the live coin made, on paper or for real, and zero. Every review is
one line of LOG. Nothing is traded, unless vps.env holds AUTO_SWITCH=1: an alert then runs `vps.py live
switch`, if the live bot is up and has kept its coin for DAYS days.

Why shadow only: over 27 days (2026-11-29 to 12-25) one thin coin (XTEN) made nearly all of what any
switching rule gained; without it, switching did not beat staying. Paper flatters: on HYPE without
confirm_ms, 2026-12-12 to 12-25, it kept 5.7 bps a trade where the dry run lost 0.2.
"""
from __future__ import annotations

import json
import re
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone

import vps

DAYS = 7
# The live coin's closing cost, ~$0.18 on its $87 a side (2026-12-26), comes back in two days.
EDGE_USD_DAY = 0.15
# Coins whose funding is fetched, by score before funding (two requests a coin).
SHORTLIST = 10
# bot.toml: CASHCAT-LH's clip and confirm_ms; the position its $25 margin buffer leaves on ~$113 a
# venue; $130 at the top of book, the depth the collector records ($20 x 6.5).
RULES = ["report.clip_usd=20", "report.depth_multiple=6.5", "report.taker.confirm_ms=500", "report.taker.max_position_usd=90"]
# The bot refuses a coin whose size step is worth more ([taker.risk] max_position_mismatch_usd).
MAX_STEP_USD = 3
LOG = vps.ROOT / "LIGHTER_ASTER_BOT" / "runs" / "coin_select.jsonl"
HOUR, DAY = 3_600_000, 86_400_000


def get(url, body=None):
    request = urllib.request.Request(url, json.dumps(body).encode() if body else None, {"Content-Type": "application/json", "User-Agent": "python"})
    for wait in (2, 10, 0):
        try:
            with urllib.request.urlopen(request, timeout=20) as reply:
                return json.load(reply)
        except OSError:
            if not wait:
                raise
            time.sleep(wait)


def hyperliquid(body):
    return get("https://api.hyperliquid.xyz/info", body)


def lighter(path):
    return get(f"https://mainnet.zklighter.elliot.ai/api/v1/{path}")


def funding(coin, market_id, start, end):
    """{hour: bps received long Lighter, short Hyperliquid} at each settlement of [start, end) ms."""
    rates = {}
    for r in hyperliquid({"type": "fundingHistory", "coin": coin, "startTime": start, "endTime": end - 1}):
        hour = r["time"] // HOUR
        rates[hour] = rates.get(hour, 0) + float(r["fundingRate"]) * 1e4
    # Percent, unsigned; `direction` is the side that pays.
    rows = lighter(f"fundings?market_id={market_id}&resolution=1h&start_timestamp={start // 1000}&end_timestamp={end // 1000 - 1}&count_back=0")
    for r in rows["fundings"]:
        hour = r["timestamp"] * 1000 // HOUR
        rates[hour] = rates.get(hour, 0) - float(r["rate"]) * 100 * (1 if r["direction"] == "long" else -1)
    return rates


def score(taker, rates, start):
    """Mean $/day over DAYS from `start` (ms) without the best day: the report's trades (`log`: time,
    Lighter base bought, mid, cash), its inventory closed on the last day, and `rates` on what was held."""
    days = [0.0] * DAYS
    log = taker.get("log", [])
    for t, _, _, cash in log:
        days[(t - start) // DAY] += cash
    days[-1] += taker["pnl_usd"] - sum(row[3] for row in log)
    held = mid = i = 0
    for hour in sorted(rates):
        while i < len(log) and log[i][0] < hour * HOUR:
            held, mid, i = held + log[i][1], log[i][2], i + 1
        if start <= hour * HOUR < start + DAYS * DAY:
            days[(hour * HOUR - start) // DAY] += held * mid * rates[hour] / 1e4
    return (sum(days) - max(days)) / (DAYS - 1)


def decide(row, before):
    """Adds the verdict: `ahead` if its leader beats the bar by EDGE_USD_DAY, `alert` if `before`, the
    review of the day before, already said so of the same coin."""
    bar = max(0.0, *(x for x in (row["live_paper"], row["live_actual"]) if x is not None))
    leader, usd = next(iter(row["top"].items()), (None, 0.0))
    row["ahead"] = usd - bar > EDGE_USD_DAY
    day_before = str(datetime.strptime(row["day"], "%Y-%m-%d").date() - timedelta(days=1))
    row["alert"] = bool(row["ahead"] and before and before["day"] == day_before and before["ahead"] and next(iter(before["top"])) == leader)
    return row


def reviews():
    return [json.loads(line) for line in LOG.read_text().splitlines()] if LOG.exists() else []


def show(row):
    usd = lambda x: "-" if x is None else f"{x:+.3f}"
    print(f"coin review {row['day']}, $/day over {DAYS} days without the best one, funding included: live {row['live']} "
          f"paper {usd(row['live_paper'])}, real {usd(row['live_actual'])}; best {', '.join(f'{c} {usd(x)}' for c, x in list(row['top'].items())[:5])}")
    if row["alert"]:
        leader = next(iter(row["top"]))
        print(f"*** ALERT: {leader} led by over ${EDGE_USD_DAY}/day two days running. To move the live bot: python vps.py live switch {leader} ***")


def live_actual(market, since):
    """The live account's equity change per day since then; None without samples."""
    out = subprocess.run([sys.executable, str(vps.ROOT / "combined_pnl.py"), "--market", market, "--runs", str(vps.RUNS_COPY), "--json",
                          "--since", since.strftime("%Y-%m-%dT%H:%M:%SZ")], capture_output=True, text=True)
    equity = json.loads(out.stdout).get("equity") if out.returncode == 0 else None
    if not equity:
        return None
    days = (vps._parse_ts(equity["until"]) - vps._parse_ts(equity["from"])).total_seconds() / 86_400
    return float(equity["change_usdc"]) / days if days >= 1 else None


def review(day):
    first = day - timedelta(days=DAYS - 1)
    out = subprocess.run(["docker", "compose", "run", "--rm", "-T", "report", *(x for rule in RULES for x in ("--set", rule)), "--json", "--taker-only",
                          "--data", "data-tokyo", "--pairs", "L-H:", "--since", str(first.date()), "--until", str(day.date())],
                         cwd=vps.ROOT / "SCREENER", check=True, capture_output=True, text=True).stdout
    live = vps.LIVE_MARKET.removesuffix("-LH")
    start = int(first.timestamp() * 1000)
    meta, prices = hyperliquid({"type": "metaAndAssetCtxs"})
    step_usd = {a["name"]: float(p["markPx"] or 0) / 10 ** a["szDecimals"] for a, p in zip(meta["universe"], prices)}
    # Two days short of the window is too little to judge. A k coin counts thousands on one venue.
    pairs = {p["pair"][4:]: p["taker_gated"] for p in json.loads(out)["pairs"] if p["days"] >= DAYS - 2}
    pairs = {c: t for c, t in pairs.items() if c == live or (step_usd.get(c, 99) <= MAX_STEP_USD and not re.match("k[A-Z]", c))}
    best = sorted(pairs, key=lambda c: -score(pairs[c], {}, start))[:SHORTLIST]
    ids = {m["symbol"]: m["market_id"] for m in lighter("orderBooks")["order_books"]}
    scores = {c: round(score(pairs[c], funding(c, ids[c], start, start + DAYS * DAY), start), 4) for c in {*best, live} & {*pairs}}
    actual = live_actual(vps.LIVE_MARKET, first)
    return {"day": str(day.date()), "live": live, "live_paper": scores.pop(live, None), "live_actual": actual and round(actual, 4),
            "top": dict(sorted(scores.items(), key=lambda s: -s[1]))}


def main():
    done = reviews()
    if "--show" in sys.argv[1:]:
        return show(done[-1]) if done else print("no coin review yet (python coin_select.py)")
    newest = max((p.name[:10] for p in (vps.ROOT / "SCREENER" / "data-tokyo").glob("*.screen.zst")), default=None)
    if newest is None or (done and done[-1]["day"] >= newest):
        return print(f"coin review: no day after {done[-1]['day'] if done else '-'}")
    row = decide(review(datetime.strptime(newest, "%Y-%m-%d").replace(tzinfo=timezone.utc)), done[-1] if done else None)
    LOG.parent.mkdir(exist_ok=True)
    with LOG.open("a") as f:
        f.write(json.dumps(row) + "\n")
    show(row)
    if row["alert"] and vps.ENV.get("AUTO_SWITCH") == "1":
        kept = [r["live"] for r in [*done, row][-DAYS:]]
        if kept == [row["live"]] * DAYS and vps.live_active():
            vps.switch(next(iter(row["top"])))
        else:
            print("no automatic switch: the live bot is down, or took its coin under a week ago")


if __name__ == "__main__":
    main()
