#!/usr/bin/env python3
"""Plot marked account equity, execution-only PnL, and daily trade activity.

Defaults to the Tokyo VPS live copy (`CASHCAT-LH` in `LIGHTER_ASTER_BOT/runs/tokyo/`):

  python equity_plot.py                         # live CASHCAT-LH -> runs/tokyo/equity_CASHCAT-LH.png
  python equity_plot.py --format 4x5            # 4:5 vertical (1200x1500) for YouTube posts
  python equity_plot.py --format square         # 1:1 (1200x1200) square
  python equity_plot.py --format 5x4            # 5:4 (1280x1024) slightly horizontal
  python equity_plot.py --pull                  # refresh runs/ from VPS first, then plot
  python equity_plot.py --session               # plot only the current running session
  python equity_plot.py --since 2026-11-11      # custom UTC start date or RFC3339 timestamp
  python equity_plot.py --dry-run --market HYPE # plot a Tokyo dry-run market
  python equity_plot.py --show                  # also open interactive matplotlib window
"""
from __future__ import annotations

import argparse
import collections
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from combined_pnl import copy_end, iter_jsonl, parse_dt, report_runs, utc_now


ROOT = Path(__file__).resolve().parent
DEFAULT_LIVE_RUNS = ROOT / "LIGHTER_ASTER_BOT" / "runs" / "tokyo"


def _parse_since(raw: str) -> datetime:
    s = raw.strip()
    if len(s) == 10 and s[4] == "-" and s[7] == "-":
        return datetime.fromisoformat(s).replace(tzinfo=timezone.utc)
    return parse_dt(s)


def _venue_labels(market: str) -> tuple[str, str]:
    if market.endswith("-LH"):
        return "Lighter", "Hyperliquid"
    if market.endswith("-HL"):
        return "Aster", "Hyperliquid"
    return "Aster", "Lighter"


def _load_state(runs: Path, market: str) -> dict[str, Any]:
    path = runs / f"bot-{market}.state.json"
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def _load_equity(
    path: Path, since: datetime | None, until: datetime, bucket_minutes: int
) -> tuple[list[tuple[datetime, float, float, float]], float | None]:
    """Return downsampled (ts, total_eq, leg1_eq, leg2_eq) and max drawdown in USD."""
    if not path.exists():
        raise FileNotFoundError(f"equity log not found: {path}")
    bucket_sec = max(1, bucket_minutes * 60)
    buckets: dict[int, tuple[datetime, float, float, float]] = {}
    first_pt = last_pt = None
    peak: float | None = None
    max_dd = 0.0

    for _, row in iter_jsonl(path):
        ts_raw = row.get("timestamp")
        eq_raw = row.get("total_equity_usd")
        if not ts_raw or eq_raw is None:
            continue
        ts = parse_dt(ts_raw)
        if since is not None and ts < since:
            continue
        if ts > until:
            continue
        eq = float(eq_raw)
        leg1 = float(row.get("aster_equity_usd") or 0.0)
        leg2 = float(row.get("lighter_equity_usd") or 0.0)
        pt = (ts, eq, leg1, leg2)
        if first_pt is None:
            first_pt = pt
        last_pt = pt
        if peak is None or eq > peak:
            peak = eq
        elif peak - eq > max_dd:
            max_dd = peak - eq
        buckets[int(ts.timestamp()) // bucket_sec] = pt

    if first_pt is None or last_pt is None:
        return [], None
    series = [first_pt]
    for key in sorted(buckets):
        pt = buckets[key]
        if pt[0] != first_pt[0] and pt[0] != last_pt[0]:
            series.append(pt)
    if last_pt[0] != first_pt[0]:
        series.append(last_pt)
    return series, max_dd


def _load_trades(
    path: Path, since: datetime | None, until: datetime
) -> tuple[list[tuple[datetime, float]], dict[str, tuple[int, float]], int, int]:
    """Return (cum_net_series, daily {YYYY-MM-DD: (count, net)}, total_trades, wins)."""
    cum_pts: list[tuple[datetime, float]] = []
    daily_count: dict[str, int] = collections.defaultdict(int)
    daily_net: dict[str, float] = collections.defaultdict(float)
    cum = 0.0
    total = wins = 0
    if not path.exists():
        return cum_pts, {}, 0, 0
    for _, row in iter_jsonl(path):
        ts_raw = row.get("timestamp")
        if not ts_raw:
            continue
        ts = parse_dt(ts_raw)
        if since is not None and ts < since:
            continue
        if ts > until:
            continue
        total += 1
        day = ts.date().isoformat()
        daily_count[day] += 1
        net_raw = row.get("actual_net_usd")
        if net_raw is not None:
            net = float(net_raw)
            if net > 0:
                wins += 1
            cum += net
            daily_net[day] += net
            cum_pts.append((ts, cum))
    daily = {d: (daily_count[d], daily_net[d]) for d in sorted(daily_count)}
    return cum_pts, daily, total, wins


def _cagr_pct(start_eq: float, end_eq: float, start_ts: datetime, end_ts: datetime) -> float | None:
    days = (end_ts - start_ts).total_seconds() / 86400.0
    if days <= 0 or start_eq <= 0 or end_eq <= 0:
        return None
    return ((end_eq / start_eq) ** (365.0 / days) - 1.0) * 100.0


def build_plot(args: argparse.Namespace) -> Path:
    import matplotlib
    if not args.show:
        matplotlib.use("Agg")
    import matplotlib.dates as mdates
    import matplotlib.pyplot as plt
    from matplotlib.ticker import FormatStrFormatter

    runs: Path = args.runs
    market: str = args.market
    state = _load_state(runs, market)
    session_since_raw = (state.get("trades") or {}).get("since")
    session_since = parse_dt(session_since_raw) if session_since_raw else None

    since: datetime | None = None
    if args.since:
        since = _parse_since(args.since)
    elif args.session and session_since is not None:
        since = session_since

    until_raw = args.now or copy_end(runs)
    until = parse_dt(until_raw) if until_raw else utc_now()

    eq_series, max_dd = _load_equity(
        runs / f"bot-{market}.equity.jsonl", since, until, args.bucket_minutes
    )
    if not eq_series:
        raise SystemExit(f"no equity rows found for {market} in {runs} within the requested window")

    start_ts, start_eq, _, _ = eq_series[0]
    end_ts, end_eq, end_leg1, end_leg2 = eq_series[-1]
    cum_pts, daily, total_trades, wins = _load_trades(
        runs / f"trades_{market}.jsonl", start_ts, end_ts
    )

    change = end_eq - start_eq
    cagr = _cagr_pct(start_eq, end_eq, start_ts, end_ts)
    days = (end_ts - start_ts).total_seconds() / 86400.0
    v1, v2 = _venue_labels(market)

    # Styling
    bg = "#0f1419"
    panel = "#151c24"
    grid_c = "#263241"
    fg = "#e6edf3"
    muted = "#8b949e"
    eq_color = "#38bdf8"
    exec_color = "#a78bfa"
    pos_color = "#34d399"
    neg_color = "#f87171"
    warn_color = "#f59e0b"

    fmt = args.format
    compact = fmt in ("square", "4x5", "5x4")
    if fmt == "4x5":
        figsize, margins = (7.5, 9.375), {"left": 0.145, "right": 0.955, "top": 0.875, "bottom": 0.065}
        ratios, xticks = [3.2, 1.0], (4, 6)
    elif fmt == "square":
        figsize, margins = (7.5, 7.5), {"left": 0.135, "right": 0.96, "top": 0.875, "bottom": 0.08}
        ratios, xticks = [3.1, 1.0], (4, 6)
    elif fmt == "5x4":
        figsize, margins = (8.0, 6.4), {"left": 0.125, "right": 0.965, "top": 0.87, "bottom": 0.09}
        ratios, xticks = [3.2, 1.0], (4, 6)
    else:
        figsize, margins = (11.5, 6.4), {"left": 0.085, "right": 0.98, "top": 0.92, "bottom": 0.09}
        ratios, xticks = [3.4, 1.0], (6, 10)

    fig, (ax1, ax2) = plt.subplots(
        2, 1, figsize=figsize, dpi=160, sharex=True,
        gridspec_kw={"height_ratios": ratios, "hspace": 0.08},
    )
    fig.patch.set_facecolor(bg)
    for ax in (ax1, ax2):
        ax.set_facecolor(panel)
        ax.tick_params(colors=muted, labelsize=9.5 if compact else 9)
        ax.grid(True, color=grid_c, linestyle="-", linewidth=0.6, alpha=0.7)
        for spine in ax.spines.values():
            spine.set_color(grid_c)

    # Top panel: marked equity curve
    xs = [p[0] for p in eq_series]
    ys = [p[1] for p in eq_series]
    ymin = min(ys)
    ymax = max(ys)

    if cum_pts:
        ex_xs = [start_ts] + [p[0] for p in cum_pts] + [end_ts]
        ex_ys = [start_eq] + [start_eq + p[1] for p in cum_pts] + [start_eq + cum_pts[-1][1]]
        ymin = min(ymin, min(ex_ys))
        ymax = max(ymax, max(ex_ys))

    pad_lo = max(0.35, (ymax - ymin) * (0.16 if compact else 0.14))
    pad_hi = max(0.45, (ymax - ymin) * (0.24 if compact else 0.14))
    ax1.set_ylim(ymin - pad_lo, ymax + pad_hi)

    ax1.axhline(start_eq, color=muted, linestyle=":", linewidth=1.0, alpha=0.8, zorder=1)
    ax1.fill_between(xs, ys, ymin - pad_lo, color=eq_color, alpha=0.12, zorder=2)
    ax1.plot(
        xs, ys, color=eq_color, linewidth=2.1 if compact else 1.9,
        label="Marked equity (incl. funding)" if compact else "Marked account equity (incl. funding)",
        zorder=4,
    )

    if cum_pts:
        ax1.step(
            ex_xs, ex_ys, where="post", color=exec_color, linestyle="--", linewidth=1.4 if compact else 1.3,
            alpha=0.9,
            label="Execution-only (net trade PnL)" if compact else "Execution-only equity (start + net trade PnL)",
            zorder=3,
        )

    # Highlight current session start if strictly inside the window
    if session_since and start_ts + timedelta(hours=12) < session_since < end_ts:
        ax1.axvline(session_since, color=muted, linestyle="--", linewidth=0.9, alpha=0.7, zorder=2)
        ax1.text(
            session_since, ymin - pad_lo * 0.80, " Session start",
            color=muted, fontsize=8.5, va="bottom", ha="left", parse_math=False,
        )

    # Shade idle tail if > 24 h since last trade
    if cum_pts:
        last_trade_ts = cum_pts[-1][0]
        idle_days = (end_ts - last_trade_ts).total_seconds() / 86400.0
        if idle_days >= 1.0:
            ax1.axvspan(last_trade_ts, end_ts, color=warn_color, alpha=0.08, zorder=1)
            ax2.axvspan(last_trade_ts, end_ts, color=warn_color, alpha=0.08, zorder=1)
            ax1.axvline(last_trade_ts, color=warn_color, linestyle=":", linewidth=1.0, alpha=0.7, zorder=2)
            ax1.text(
                last_trade_ts, ymax + pad_hi * 0.82, f" Idle {idle_days:.1f}d",
                color=warn_color, fontsize=8.5, va="top", ha="left", parse_math=False,
            )

    # Stats callout
    mode_lbl = "DRY-RUN" if args.dry_run else "LIVE"
    cagr_s = f"{cagr:+.2f}% CAGR" if cagr is not None else "n/a"
    wr_s = f"{100.0 * wins / total_trades:.1f}%" if total_trades else "-"
    stats_lines = [
        f"Equity:  ${start_eq:.2f} -> ${end_eq:.2f} ({change:+.2f}, {cagr_s})",
        f"Max DD:  -${max_dd or 0.0:.2f}  |  Trades: {total_trades} ({wr_s} wins)",
        f"Venues:  {v1} ${end_leg1:.2f} / {v2} ${end_leg2:.2f}",
    ]
    ax1.text(
        0.02 if compact else 0.015, 0.965, "\n".join(stats_lines),
        transform=ax1.transAxes, va="top", ha="left", fontsize=8.8 if compact else 9,
        color=fg, family="monospace", parse_math=False,
        bbox={"facecolor": bg, "edgecolor": grid_c, "boxstyle": "round,pad=0.45", "alpha": 0.90},
        zorder=5,
    )

    ax1.set_ylabel("Equity (USDC)", color=fg, fontsize=10.5 if compact else 10)
    ax1.yaxis.set_major_formatter(FormatStrFormatter("$%.2f"))
    ax1.legend(
        loc="lower right", frameon=True, facecolor=bg, edgecolor=grid_c,
        labelcolor=fg, fontsize=8.5,
    )
    if compact:
        title_y = 0.958 if fmt == "4x5" else 0.955
        sub_y = 0.924 if fmt == "4x5" else 0.918
        fig.text(
            margins["left"], title_y, f"{market} ({mode_lbl}) — Account Equity",
            color=fg, fontsize=14.5 if fmt == "4x5" else 13.5, fontweight="bold", ha="left", va="top", parse_math=False,
        )
        fig.text(
            margins["left"], sub_y,
            f"{v1} × {v2}  ·  {start_ts:%b %d} – {end_ts:%b %d, %Y} ({days:.1f}d)",
            color=muted, fontsize=10.5 if fmt == "4x5" else 10, ha="left", va="top", parse_math=False,
        )
    else:
        ax1.set_title(
            f"{market} ({mode_lbl}) — Account Equity  [{start_ts:%Y-%m-%d} -> {end_ts:%Y-%m-%d}, {days:.1f}d]",
            color=fg, fontsize=12, fontweight="bold", pad=12, loc="left",
        )

    # Bottom panel: daily trades colored by net day PnL
    if daily:
        d_xs = [datetime.fromisoformat(d).replace(tzinfo=timezone.utc) + timedelta(hours=12) for d in daily]
        d_counts = [daily[d][0] for d in daily]
        d_colors = [pos_color if daily[d][1] >= 0 else neg_color for d in daily]
        ax2.bar(d_xs, d_counts, width=0.72, color=d_colors, alpha=0.82, zorder=3)
    ax2.set_ylabel("Trades / day", color=fg, fontsize=10 if compact else 9.5)
    ax2.xaxis.set_major_locator(mdates.AutoDateLocator(minticks=xticks[0], maxticks=xticks[1]))
    ax2.xaxis.set_major_formatter(mdates.DateFormatter("%b %d"))
    ax2.set_xlim(start_ts - timedelta(hours=12), end_ts + timedelta(hours=18))

    out_path: Path = args.out
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.subplots_adjust(**margins)
    fig.savefig(out_path, dpi=160, facecolor=bg)
    w_px, h_px = int(figsize[0] * 160), int(figsize[1] * 160)
    print(f"saved {out_path} ({w_px}x{h_px}px, {len(eq_series)} pts, ${start_eq:.4f} -> ${end_eq:.4f}, {change:+.4f})")
    if args.show:
        plt.show()
    plt.close(fig)
    return out_path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate an equity curve PNG from bot equity and trade logs.")
    parser.add_argument("--market", default="CASHCAT-LH", help="Market id (default: CASHCAT-LH).")
    parser.add_argument("--dry-run", action="store_true", help="Plot the Tokyo VPS dry-run copy instead of live.")
    parser.add_argument("--runs", type=Path, default=None, help="Runs directory (default: Tokyo VPS live or dry-run copy).")
    parser.add_argument("--since", default=None, help="UTC start date (YYYY-MM-DD) or RFC3339 timestamp.")
    parser.add_argument("--now", default=None, help="UTC end timestamp (default: pulled_at.txt or now).")
    parser.add_argument("--session", action="store_true", help="Start at the current session's start time from state.json.")
    parser.add_argument("--format", choices=["wide", "4x5", "square", "5x4"], default="wide",
                        help="Aspect ratio: wide (1840x1024), 4x5 (1200x1500 vertical), square (1200x1200), or 5x4 (1280x1024).")
    parser.add_argument("--bucket-minutes", type=int, default=60, help="Downsample equity into N-minute buckets (default: 60).")
    parser.add_argument("--out", type=Path, default=None, help="Output PNG path (default: <runs>/equity_<MARKET>.png).")
    parser.add_argument("--pull", action="store_true", help="Refresh runs/ from the Tokyo VPS via vps.py before plotting.")
    parser.add_argument("--show", action="store_true", help="Open an interactive matplotlib window.")
    args = parser.parse_args()
    if args.runs is None:
        args.runs = report_runs(ROOT, True) if args.dry_run else DEFAULT_LIVE_RUNS
    if args.out is None:
        suffix = ("_session" if args.session else "") + (f"_{args.format}" if args.format != "wide" else "")
        args.out = args.runs / f"equity_{args.market}{suffix}.png"
    return args


def main() -> int:
    args = parse_args()
    if args.pull:
        import vps
        vps.pull_runs(False)
    build_plot(args)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
