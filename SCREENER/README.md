# Pair screener

Which Lighter/Hyperliquid pairs suit the live taker-taker bot, and what would another order size,
latency or gate have earned? The screener answers from public data. It needs no credentials, sends
no orders, and runs apart from the bot, with its own crate, image, container and data.

<!-- ft-facts: container=aster-lighter-screener image=aster_lighter_screener:latest -->

- **`collect`** (`xemm-screener` on the Tokyo VPS) follows the books of every pair and records only
  the moments that could matter: each state whose edge covers the fees plus the 2 bps margin (6.5 bps)
  for a $20 order on books under 2 s old, the 1.5 s before it and the 4 s after it. A state holds both best prices and
  sizes, the average price of 16 order sizes from $20 to $10,000 on each side of each book, and each
  book's age against its venue's clock. No raw order book is kept: a replay needs nothing else.
- **`report`** replays the bot's own rules on those moments and ranks the pairs: order cut to the
  position room and to a tenth of the depth, entry gate (90th percentile of 72 h of samples, at least
  the required edge plus 0.5 bps), `confirm_ms`, `max_prior_move_bps`, stale-book limit, cooldown,
  position cap. Each order then fills at its average price on its venue's book, at the live bot's
  measured delay; one that slipped over 30 bps fills later, as the bot's retry does.
- **One recording, any setting.** `screener.toml` `[report]` holds the live CASHCAT-LH rules;
  `--set` changes any of them for one replay: orders from $10.5 to $1,000 (times `depth_multiple` 10
  = $10,000 of book), latency to x2 (`--latency`), gate, hold, cap, the Lighter tier. The report
  refuses what the recording does not cover. A test replays 21 such settings on the full stream and
  on its recording: the same trades, prices and results.
- **Aster and XEMM are parked** (2026-12-27), code kept: add `"A-L"`, `"A-H"` to `[collect] routes`
  and set `[report.xemm] enabled = true`, then restart the collector. XEMM quotes both sides, fills
  only when trades print through the quote, and ignores the queue and our own impact.

## Against real trades

Checked on 2026-12-27 on data already recorded (times matched within 2 s, same direction):

| Check | Real or dry run | Screener |
|---|---|---|
| CASHCAT live, 2026-10-27 to 12-25: the bot's own edge samples through the screener's rules | 247 trades, 17.65 bps expected | 282 trades, 17.68 bps; 78% of the real trades found, daily count correlation 0.98 |
| HYPE-LH dry run, 2026-11-30 to 12-26: the raw tapes through `backfill` and `report` | 711 trades, 12.41 bps expected, 0.03 realized, -$4.01 | 820 trades, 12.02 bps, 0.81 realized, -$3.94; 67% found within 2 s, 81% within 60 s; daily correlation 0.97 (trades), 0.95 ($) |

- The first line tests the decisions only: no continuous CASHCAT book was recorded before
  2026-12-26. The live trades kept 11.7 of their 17.7 bps.
- The second tests everything, from raw books to dollars, less the 10 h of 12-05 when the dry run
  was halted (64 more screener trades). A gate at the 90th percentile picks peaks,
  so two feeds a few ms apart do not always pick the same one: the dry-run twin of CASHCAT finds 64%
  of the live bot's trades. The 0.8 bps the screener keeps more come mostly from the Hyperliquid leg:
  the dry run fills it as if 50 to 150 ms after the time it states. The median difference is 0.
- Most of the 15% more CASHCAT trades come from the test: one sample a second cannot show that a gap
  closed and came back, which restarts the bot's 500 ms hold. In 61 of the 66 the bot had logged the
  gap as good and sent nothing. On HYPE, 153 of the 241 were gaps the dry run never saw: it re-times
  the feeds, and has no hold to filter the brief ones.
- **Prices.** Of the real CASHCAT trades, 13 to 15 have recorded books: the fill model is 1.6 to 4 bps a trade
  too kind on average, exact at the median. At the time each order really filled, 12 of 13 Lighter
  prices and 10 of 13 Hyperliquid ones are exact: the error is in when three slow or crowded orders
  filled. Replaying the 233 real delays instead of their medians changes nothing over 3,303 moments
  (0.15 bps), so the medians stay. `screener_summary.py --live` measures this on every new real order;
  about 250 are needed to know it within 1 bps.

## Run

```bash
docker compose run --rm report --data data-tokyo                       # the ranking, live rules
docker compose run --rm report --data data-tokyo --pairs L-H:CASHCAT --taker-only --json   # each trade (`log`)
docker compose run --rm report --data data-tokyo --set report.clip_usd=500 --set report.taker.max_position_usd=2000
docker compose run --rm report --data data-tokyo --latency 2           # every delay doubled
docker compose run --rm screener universe                              # today's pairs
docker compose run --rm -v <tapes>:/tape:ro screener backfill --coin HYPE=24 --out /app/data/hype /tape/<file>...
```

`python screener_summary.py` runs the first one on the VPS's recording; with `--live`, it compares
the screener's CASHCAT trades with the live bot's, as `vps.py pull` does daily (`data-tokyo/pull.log`).
`backfill` puts the bot's raw tapes through the recorder, the check of the table's second line. Give it
every tape since one where the recorder started (not named `T000000Z`): one that opens mid-connection
has no Lighter snapshot, and hours pass before its books are known.

`report` is its own service (profile `report`, never started by `up`). It reads the files and scores
the pairs on as many threads as its container has CPUs (4), and holds the scored days in memory.
On 2026-12-27, 10 days of HYPE, one of the busiest coins, took 6 s and 2 GB; 32 days, 17 s and 9 GB.
For many pairs it reads the files several times, scoring a share of the pairs each time, to stay
under 8 GB (`--pair-groups` sets how many): the same report.

## Reading the report

- **Pair.** `L-H`: left Lighter, right Hyperliquid. `A` is Aster.
- **Units.** $/day at the configured order, over the time both books were known (`days`). Results
  exclude funding.
- **`tk`.** Trades a day, the mean order (under the clip where the books or the cap leave less), realized over expected gross edge (`kept`), $/day. `unres` counts the fills
  that met an unknown book, left out. The JSON adds the split by direction, the retried trades, the
  daily results and, with `--taker-only`, each trade.
- **Inventory.** The bot trades through the 72 h before `--since` too, uncounted, so it starts with a
  position and a gate, as the live one. What it holds is valued at the mean basis of the first and
  last 5 minutes, without fees: a standing basis is paid back, not earned.
- **Comparison.** Same complete UTC days for every pair, at least a week, and `--latency 0.5`, `1`,
  `2`. Routes are alternatives, not additive profits.

## Known limits

- **Constant delays.** Lighter fills 322 ms and Hyperliquid 527 ms after the decision, the live
  medians. Real orders vary (Hyperliquid p5 454, p95 1,268 ms): `--latency` bounds what it costs.
- **No market impact** beyond the levels an order takes, and nobody reacts to our orders. The
  larger the order, the kinder the result.
- **20 levels a side.** On Hyperliquid, the 5 levels of the full book, then 5 buckets of 4 digits and 5
  of 3 (`nSigFigs`), each as fast: exact totals at each bucket's price, and a price too high by less
  than a bucket between two. The live bot reads the 5 full levels only: enough for its $20 orders,
  rarely for $300, where it would need these books too. Files before 2026-12-27 13:56 UTC hold the 5.
- **No funding,** neither its cost nor the bot's `funding_guard`. `coin_select.py` (../VPS.md, "Coin review") adds it. It can outweigh the trades:
  from 2026-12-12 to 12-26 the live CASHCAT pair paid ~$0.68 net against $0.11 of trades.
- **Position cap.** The live bot's follows its free margin; the report's is constant
  (`max_position_usd`).
- **Venue clocks.** Each book is judged and filled on its venue's own stamps, decisions on arrival at
  the recording host: the feeds' own delays cannot be changed in a replay, only the orders'.
- **Run starts.** A run ends at each UTC midnight; the 1.5 s before it are not carried over.

## Pairs and outages

- **Pairs.** Same name on both venues (or a verified `kPEPE`/`1000PEPE` scale), prices within 2%, at
  least $10k of 24 h volume on both, the 150 most liquid. Refreshed at UTC midnight.
- **Traded coins.** `--always CASHCAT,HYPE` follows those coins whatever their volume, with prices
  within 50%; `vps.py` passes the live and dry-run coins.
- **Outages.** A venue missing at discovery is retried every 5 minutes. A silent connection is dropped
  after 30 s; its books are unknown until it returns. A missed Lighter update (its nonce chain)
  resubscribes the book.
- **Restarts.** systemd restarts it on the VPS. The writer flushes every 30 s.

Hyperliquid's `bbo` gives the touch and `l2Book`, subscribed `fast`, the 5 levels every ~0.54 s;
Lighter's `order_book` gives whole books every 50 ms.

## Files

`data/<YYYY-MM-DD>T<HHMMSS>Z.screen.zst`: one file per run, zstd-compressed tab-separated lines, the
format in `src/collect.rs`. This version (5) starts 2026-12-27. The report skips the older ones, which
held the best prices only: git `0b3cbda` still scores them.

The collector runs on the Tokyo VPS (VPS.md), never here at the same time, and `python vps.py pull`
copies its closed files to `data-tokyo/` daily.

The image build runs `cargo test --release --locked` before building the release binary.
