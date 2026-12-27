#!/usr/bin/env python3
"""The screener's best routes so far: python3 screener_summary.py [--top N] [--min-days D] [--local] [report options].

It scores the Tokyo VPS's recording (SCREENER/data-tokyo, pulled daily by `python vps.py pull`;
in the format the report reads from 2026-12-27) unless --local picks this PC's (SCREENER/data). It
runs SCREENER's report in Docker with the live bot's rules (SCREENER/screener.toml) and prints the
best pairs. Report options (--since, --until, --latency 2, --pair-groups, --pairs, --taker-only) pass
through; SCREENER/README.md explains them.
"""
from __future__ import annotations

import argparse
import json
import math
import subprocess
import sys
from pathlib import Path

SCREENER = Path(__file__).resolve().parent / "SCREENER"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--top", type=int, default=15)
    parser.add_argument("--min-days", type=float, default=1.0, help="Hide routes with less data (default 1 day).")
    parser.add_argument("--local", action="store_true", help="Score this PC's recording instead of the Tokyo VPS's.")
    args, report_args = parser.parse_known_args()
    data = "data" if args.local else "data-tokyo"
    if not any(a.startswith("--pair-groups") for a in report_args):
        # ~21x the files in memory (HYPE, 32 days: 9.2 GB for 0.43). The passes are uneven, hence ~4 GB
        # on average. Ponytail: counts every file the report reads (from 2026-12-27), so a
        # --since/--until window gets more passes than it needs (slower, not wrong).
        gb = sum(p.stat().st_size for p in (SCREENER / data).glob("*.screen.zst") if p.name >= "2026-12-27") / 1e9
        report_args += ["--pair-groups", str(max(1, math.ceil(21 * gb / 4)))]
    print(f"data: SCREENER/{data} ({'this PC' if args.local else 'Tokyo VPS'})")
    out = subprocess.run(["docker", "compose", "run", "--rm", "-T", "report", "--json", "--data", data, *report_args],
                         cwd=SCREENER, check=True, capture_output=True, text=True).stdout
    report = json.loads(out)
    pairs = sorted(report["pairs"], key=lambda p: p["best_usd_day"], reverse=True)
    shown = [p for p in pairs if p["days"] >= args.min_days]
    most_days = max((p["days"] for p in pairs), default=0)
    print(f"{len(pairs)} pairs, up to {most_days:.1f} days; ${report['clip_usd']:g} orders, ${report['max_position_usd']:g} cap, confirm {report['confirm_ms']} ms, latency x{report['latency']}, "
          f"day-to-day rank correlation {report['day_to_day_rank_correlation']}; {len(pairs) - len(shown)} pairs under {args.min_days} day hidden")
    print(f"{'pair':<16}{'days':>6}{'$/day':>8}{'+days':>6}{'trades/d':>10}{'order $':>9}{'expected':>10}{'realized':>10}{'unfilled':>10}{'thin%':>7}   (bps before fees)")
    for p in shown[:args.top]:
        tk = p["taker_gated"]
        print(f"{p['pair']:<16}{p['days']:>6.2f}{p['best_usd_day']:>8.3f}{p['best_days_positive']:>6}{tk['trades'] / max(p['days'], 1e-9):>10.1f}{tk['order_usd']:>9.0f}"
              f"{tk['expected_bps']:>10.1f}{tk['realized_bps']:>10.1f}{tk['unresolved']:>10}{100 * (p['thin'] or 0):>7.0f}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
