#!/usr/bin/env python3
"""The screener's best pairs so far: python3 screener_summary.py [--top N] [--min-days D] [--local] [report options].
Its trades against the live bot's: python3 screener_summary.py --live [--since YYYY-MM-DD].

It scores the Tokyo VPS's recording (SCREENER/data-tokyo, pulled daily by `python vps.py pull`;
in the format the report reads from 2026-12-27) unless --local picks this PC's (SCREENER/data). It
runs SCREENER's report in Docker with the live bot's rules (SCREENER/screener.toml) and prints the
best pairs. Report options (--since, --until, --latency 2, --pair-groups, --pairs, --taker-only) pass
through; SCREENER/README.md explains them.

--live replays the live coin alone and compares each trade with the VPS live bot's (its daily copy in
LIGHTER_ASTER_BOT/runs/tokyo), from a day after the recording starts: the replay's gate needs samples.
It also prices every real order on the recorded books, at the replay's delays and at the order's own.
"""
from __future__ import annotations

import argparse
import json
import statistics
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import vps

SCREENER = Path(__file__).resolve().parent / "SCREENER"


def report(data: str, options: list[str]) -> dict:
    return json.loads(subprocess.run(["docker", "compose", "run", "--rm", "-T", "report", "--json", "--data", data, *options],
                                     cwd=SCREENER, check=True, capture_output=True, text=True).stdout)


def found(live: list, paper: list, seconds: float) -> float:
    """The share of the live trades that a paper trade the same way matches within `seconds`, each used once."""
    left, n = list(paper), 0
    for t, buy, *_ in live:
        near = min((p for p in left if p[1] == buy and abs(p[0] - t) <= seconds), key=lambda p: abs(p[0] - t), default=None)
        if near:
            left.remove(near)
            n += 1
    return n / len(live)


def real_orders(path: Path, since_ms: float) -> list[tuple]:
    """Each real trade's (ms, bought Lighter?, USD, both legs' delays to the fill, their prices), the
    delays by the venues' own fill times."""
    orders = {}
    for line in path.read_text().splitlines():
        x = json.loads(line)
        legs = [x.get(k) or {} for k in ("aster_confirmation", "lighter_confirmation")]
        times = [[e["event_time_ms"] for e in leg.get("fee_evidence") or [] if e.get("event_time_ms")] for leg in legs]
        at = int(x["execution_id"].split("-")[0]) // 1_000_000
        if x.get("economic_status") == "confirmed" and all(times) and at >= since_ms:
            fills = [leg["fill"] for leg in legs]
            orders[x["execution_id"]] = (at, "BUY_LIGHTER" in x["direction"], float(fills[0]["notional"]),
                                         [max(t) - at for t in times], [float(f["vwap"]) for f in fills])
    return list(orders.values())


def fill_errors(orders: list[tuple], priced: list) -> tuple[list, list]:
    """How much better than the real fills the replay's are, bps per leg (Lighter, Hyperliquid), for
    each order recorded: at the replay's delays, then at the order's own."""
    errors = ([], [])
    for (_, buy, _, _, real), at in zip(orders, priced):
        if None not in at[0] + at[1]:
            for kind, prices in zip(errors, at):
                kind.append([(r / p - 1) * (1e4 if b else -1e4) for r, p, b in zip(real, prices, (buy, not buy))])
    return errors


def against_live(data: str, options: list[str]) -> None:
    coin, fee = vps.LIVE_MARKET.removesuffix("-LH"), 4.5
    orders = real_orders(vps.RUNS_COPY / f"executions_{vps.LIVE_MARKET}.jsonl", 1798374954000)  # the format's first file
    fills = ",".join(f"{t}:{buy:d}:{usd:.2f}:{lags[0]}:{lags[1]}" for t, buy, usd, lags, _ in orders)
    pair = next((p for p in report(data, ["--pairs", f"L-H:{coin}", "--taker-only", *(["--fills", fills] if fills else []), *options])["pairs"]
                 if p["pair"] == f"L-H:{coin}"), None)
    first = min((p.name[:17] for p in (SCREENER / data).glob("*.screen.zst") if p.name >= "2026-12-27T12"), default=None)
    if not pair or not first:
        return print(f"no {coin} recorded yet in the format of 2026-12-27")
    start = max(pair["span_ms"][0] / 1e3, datetime.strptime(first, "%Y-%m-%dT%H%M%S").replace(tzinfo=timezone.utc).timestamp() + 86_400)
    end = pair["span_ms"][1] / 1e3 + 300
    # (decided at, bought Lighter?, USD, expected and realized gross bps, net USD)
    live = []
    for line in (vps.RUNS_COPY / f"trades_{vps.LIVE_MARKET}.jsonl").read_text().splitlines():
        x = json.loads(line)
        if x.get("economic_status") == "confirmed":
            usd = float(x["aster_fill"]["notional"])
            live.append((int(x["execution_id"].split("-")[0]) / 1e9, "BUY_LIGHTER" in x["direction"], usd,
                         float(x["expected_net_usd"]) / usd * 1e4 + fee, float(x["actual_gross_usd"]) / usd * 1e4, float(x["actual_net_usd"])))
    paper = [(t / 1e3, base > 0, abs(base) * mid, edge, net / (abs(base) * mid) * 1e4 + fee, net) for t, base, mid, net, edge in pair["taker_gated"].get("log", [])]
    live, paper = ([x for x in side if start <= x[0] < end] for side in (live, paper))
    day = lambda s: datetime.fromtimestamp(s, timezone.utc).strftime("%Y-%m-%d %H:%M")
    if start >= end:
        return print(f"{vps.LIVE_MARKET}: nothing to compare yet, the recording is replayed from {day(start)} UTC on")
    print(f"{vps.LIVE_MARKET}, {day(start)} to {day(end)} UTC, before funding")
    for name, side in (("live", live), ("screener", paper)):
        usd = sum(x[2] for x in side) or 1
        print(f"  {name:<9}{len(side):>4} trades  expected {sum(x[2] * x[3] for x in side) / usd:>6.2f} bps  realized {sum(x[2] * x[4] for x in side) / usd:>6.2f} bps  net {sum(x[5] for x in side):>+8.3f} USD")
    if live:
        print(f"  found by the screener, same way: {found(live, paper, 2):.0%} within 2 s, {found(live, paper, 60):.0%} within 60 s")
    for name, errors in zip(("its delays", "the orders' own delays"), fill_errors(orders, pair.get("fills", []))):
        if errors:
            both = [sum(e) for e in errors]
            spread = f" +-{2 * statistics.stdev(both) / len(both) ** 0.5:.1f}" if len(both) > 1 else ""
            print(f"  {len(errors)} real orders priced at {name}: {statistics.mean(both):+.1f}{spread} bps too kind "
                  f"(Lighter {statistics.mean(e[0] for e in errors):+.1f}, Hyperliquid {statistics.mean(e[1] for e in errors):+.1f}; median {statistics.median(both):+.1f})")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--top", type=int, default=15)
    parser.add_argument("--min-days", type=float, default=1.0, help="Hide routes with less data (default 1 day).")
    parser.add_argument("--local", action="store_true", help="Score this PC's recording instead of the Tokyo VPS's.")
    parser.add_argument("--live", action="store_true", help="Compare with the live bot's trades instead.")
    args, options = parser.parse_known_args()
    data = "data" if args.local else "data-tokyo"
    print(f"data: SCREENER/{data} ({'this PC' if args.local else 'Tokyo VPS'})")
    if args.live:
        against_live(data, options)
        return 0
    result = report(data, options)
    pairs = sorted(result["pairs"], key=lambda p: p["best_usd_day"], reverse=True)
    shown = [p for p in pairs if p["days"] >= args.min_days]
    most_days = max((p["days"] for p in pairs), default=0)
    print(f"{len(pairs)} pairs, up to {most_days:.1f} days; ${result['clip_usd']:g} orders, ${result['max_position_usd']:g} cap, confirm {result['confirm_ms']} ms, latency x{result['latency']}, "
          f"day-to-day rank correlation {result['day_to_day_rank_correlation']}; {len(pairs) - len(shown)} pairs under {args.min_days} day hidden")
    print(f"{'pair':<16}{'days':>6}{'$/day':>8}{'+days':>6}{'trades/d':>10}{'order $':>9}{'expected':>10}{'realized':>10}{'unfilled':>10}{'thin%':>7}   (bps before fees)")
    for p in shown[:args.top]:
        tk = p["taker_gated"]
        print(f"{p['pair']:<16}{p['days']:>6.2f}{p['best_usd_day']:>8.3f}{p['best_days_positive']:>6}{tk['trades'] / max(p['days'], 1e-9):>10.1f}{tk['order_usd']:>9.0f}"
              f"{tk['expected_bps']:>10.1f}{tk['realized_bps']:>10.1f}{tk['unresolved']:>10}{100 * (p['thin'] or 0):>7.0f}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
