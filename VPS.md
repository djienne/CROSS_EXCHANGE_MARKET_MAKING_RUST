# VPS (Tokyo dry runs, data collection, the live bot)

| | |
|---|---|
| Connect | `ssh -i ~/.ssh/id_rsa root@<VPS_IP>`; the address is in the local, git-ignored `vps.env` (`VPS_HOST=root@<ip>`), which `vps.py` reads |
| Key | `~/.ssh/id_rsa` on the Windows box (never commit it) |
| Host | Tokyo, Ubuntu 22.04 (kernel 5.15.0-203), 1 vCPU, ~1 GB RAM + 2.5 GB swap (`/swapfile2g` + a 0.5 GB partition), 25 GB disk; no snapd, fwupd masked (2026-10-19) |
| Toolchain | None needed: since 2026-12-05 `vps.py` builds the binaries on the Windows box, in an Ubuntu 22.04 + Rust 1.92 container, and uploads them. rustup, Rust 1.92 and build-essential are still installed; no Docker |
| Code | `/root/xemm/LIGHTER_ASTER_BOT` (git-tracked files only), plus `lighter.env` and `hyperliquid.env` at mode 600 once `vps.py live creds` sent them |
| Services | `xemm-dryrun`, `xemm-dryrun-hl`, `xemm-dryrun-lh`, `xemm-dryrun-cashcat-lh` (systemd): `run --market HYPE` / `HYPE-HL` / `HYPE-LH` / `CASHCAT-LH` `--mode dry-run --ack-breaker` (Aster-Lighter, Aster-Hyperliquid, Lighter-Hyperliquid twice), 512 MB cap each, SIGINT stop; their simulated venues take free ports (`[dry_run]` ports 0). Off since 2026-12-27 (user), on demand: `vps.py dryrun start` |
| Live | `xemm-live`: `run --market XTEN-LH --mode live` since 2026-12-28, `CASHCAT-LH` before (the market `live switch` last set: `LIVE_MARKET` in `vps.env`), REAL orders. `vps.py live start` starts it, never `sync`; a halt, a crash or `live stop` leaves it stopped. Since 2026-12-28 (user) it starts again after a reboot if it was running, with the checks under [Reboot](#reboot). 512 MB cap, SIGINT stop (460 s), niced above the rest |
| Output | `/root/xemm/LIGHTER_ASTER_BOT/runs/dry-run/` and the live bot's `runs/`, copied daily to `LIGHTER_ASTER_BOT/runs/tokyo/` (`dry-run/` there is the reports' `--dry-run` default) |
| Collectors | `xemm-screener` (`screener collect`, 400 MB cap) → `SCREENER/data/`, enabled at boot; `xemm-recorder` (`record --market HYPE`, 256 MB cap) → `LIGHTER_ASTER_BOT/data/HYPE/`, off since 2026-12-27 (user), on demand: `vps.py tape start` then `stop`; both niced below the dry run |

Since 2026-10-10 the VPS collects and the Windows PC stores: this PC's route to Tokyo stalls for
tens of seconds, which leaves holes in what it records, while the VPS's feeds are clean.

Disk use is ~0.15 GB/day, ~50 days of slack on the free disk if no pull happens:

- the tape, when it runs, 0.15-0.23 GB/day more;
- the screener ~0.1 GB/day (11 MB in its first 2 h 50 with Hyperliquid's deeper books, 2026-12-27);
- the dry runs' logs in `runs/dry-run` (journals, book sanity, diagnostics, equity) ~75 MB/day
  for the three HYPE markets together (1 GB in 13.7 days to 2026-10-24, mostly HYPE's journal);
- the live bot's `runs/` ~2 MB/day (11 MB of equity log in 6.7 days to 2026-11-02), never
  archived: years of the disk.

`sync` and `pull` set up everything that keeps it bounded:

- `python vps.py pull` copies every closed file (all but the newest of each directory) to
  `LIGHTER_ASTER_BOT/data-tokyo/` and `SCREENER/data-tokyo/` at ~2 MB/s, file by file. It accepts
  a copy only when its SHA-256 equals the VPS's (`pulled.json` beside them lists the verified
  files), and deletes a VPS file only once verified here and started more than 7 days ago (the
  screener's gate reads 72 h back). `--dry-run` lists what it would copy and delete.
  - **Schedule:** the Windows scheduled task "XEMM Tokyo pull" runs it daily at 04:00 UTC all year
    (06:00 CEST in summer, 05:00 CET in winter): after the 00:00 UTC rotations and outside the
    06-09 UTC stall window. Its output is appended to `LIGHTER_ASTER_BOT/data-tokyo/pull.log`.
  - **Retries:** a dropped connection (ssh gives up after ~1 min) starts it over, up to three
    attempts in all, 5 min apart; every step is idempotent.
- `pull` then copies the VPS's `runs/` (the live bot's files, `runs/dry-run/` and each
  `runs/archive/` batch not here yet) whole, gzipped, into `LIGHTER_ASTER_BOT/runs/tokyo/` and
  writes the time to `pulled_at.txt` there, where the reports end their window.
- The daily timer `xemm-dryrun-archive` (03:30 UTC) stops both collectors below 4 GB free, so the
  dry runs keep their disk; the next `pull` starts those enabled again once there is room.
- The same timer acts once those logs pass 1 GB (about every two weeks, e.g. 2026-10-24). It
  stops the dry runs that run, moves the logs to `runs/archive/<UTC time>/`, restarts them and
  gzips the logs (13x smaller, ~6 MB/day: years of the 25 GB disk). Nothing is deleted. The bot
  appends to these logs and never reads them back, so they move only while it is stopped.
- journald is capped at 200 MB.
- The apt cache is cleared.

`/usr/local/sbin/xemm-dryrun-archive 1` archives now (the argument is the threshold in MB).

## Sync after code changes

From the repository root on Windows:

```
python vps.py sync      # build here, upload the binary and tracked files (uncommitted edits too), restart the tape recorder and the dry runs, those that run
python vps.py dryrun start CASHCAT-LH   # try a new bot version on paper; `dryrun stop` ends it
python vps.py tape start                # record HYPE's raw feeds, to check the screener or a new version; `tape stop`
python vps.py status    # services, memory, disk, runs/ and data sizes
python vps.py check     # status + live summary + dry-run summary (--pull refreshes runs/, --offline skips SSH, --live-only skips dry runs)
python vps.py pull      # bring the collectors' closed files home (also daily, scheduled)
python vps.py logs 100 HYPE-LH   # a dry run's journal tail (default 50 lines, HYPE)
python vps.py latency   # TCP and HTTPS round trips to Aster, Lighter, Hyperliquid
python vps.py live creds|start|stop|status|logs   # the live bot (REAL orders)
python vps.py live switch STRK                    # move it to another coin (REAL orders)
```

`sync` never restarts the live bot: `live stop`, then `live start`, puts it on the new build.
After a breaker halt, review `runs/bot-CASHCAT-LH.breaker.json`, then `live start --ack-breaker`
starts it once with `--ack-breaker` (add `--reset-breaker-baseline` after an equity-drawdown halt);
the unit is rewritten without the flags once started, so a later start cannot reuse them.
`live creds` sends the Lighter and Hyperliquid env files (the live route has no Aster leg); never
let one Lighter API key trade from two hosts at once (its nonces are per process).

The VPS does not compile. `sync` and `screener` build the release binary on the Windows box with
Docker, in a container of the VPS's own OS and compiler (image `xemm-vps-build:ubuntu22.04-rust1.92`,
built on first use; the working tree mounted read-only; cargo's registry and target dir in the
Docker volumes `xemm-vps-*`), upload it beside the old one, check that it loads there (`--help`) and
only then move it into place. Running services keep the old file until restarted. `BUILD_CPUS=8
python vps.py sync` gives the build more than its default 4 CPUs. Before 2026-12-05 the VPS built
it: 8 minutes at load 2.7 and into swap for a two-line change, on the CPU the live bot trades on.
The Windows box's WSL Ubuntu is 24.04; a binary built there needs a newer glibc than the VPS's 2.35.
The VPS's old build trees were deleted on 2026-12-05 (0.87 GB); each `target/release/` there now
holds only the binary its units run.

## Reboot

`xemm-live` starts again by itself after a reboot if it was running when the server went down (user
decision, 2026-12-28; before, only `live start` started it). `/usr/local/sbin/xemm-live-guard`, written
by `live start`, runs before every start and refuses unless:

- this coin, binary and signer are in `runs/paper_ok` (their paper trade). After a `sync` with a new
  binary, a reboot therefore leaves the live bot stopped until `vps.py paper <MARKET>`, then `live start`;
- the clock is synced and its last measured offset is under 10 ms (it is over 1 s off at boot); it waits
  up to 5 min.

The bot itself refuses to start on a breaker or an unclean session (RUNBOOK, "Halts and recovery"), such
as after a power cut. Any stop but the server's own shutdown (`live stop`, a halt, a crash, a refused
start) disables the start at boot until the next `live start`. `systemctl disable xemm-live` turns it off
without stopping the bot. After a reboot, run `python VPS\check.py` from the parent workspace.

## Coin review and `live switch`

After each daily `pull`, `coin_select.py` replays the last 7 days of every Lighter/Hyperliquid pair
with the live bot's rules, adds the public funding, and appends the ranking to
`LIGHTER_ASTER_BOT/runs/coin_select.jsonl` (git-ignored). `python vps.py check` prints the last one.
It alerts when one coin leads by over $0.15/day two days running; its header has the exact rule and
what to expect: over 27 days nearly all the gain of any switching rule came from one coin.

`python vps.py live switch <COIN>` adds `<COIN>-LH` to `bot.toml` if it is missing (a copy of
CASHCAT-LH's settings: commit it), stops the live bot, sets the new coin to 1x cross on both venues
and checks that its orders can be signed (refused: back on the old coin), closes the old pair at market
(reduce-only, checked flat), saves `LIVE_MARKET` in `vps.env` and starts. A failure from the close on
leaves the bot stopped and says so. Before all that, `vps.py paper` makes a paper trade of the coin, or
nothing is touched; `live start` too refuses a coin, a binary or a signer library without one. The new
market's entry gate waits for its 50 first samples, so the first trade can take a day or more. `AUTO_SWITCH=1` in `vps.env`
lets an alert run it, if the live bot is up and has kept its coin for 7 reviews. On since 2026-12-28
(user); delete the line to stop it. It closes at market whatever the moment costs, needs this PC on for
the daily `pull`, and writes to `data-tokyo/pull.log`.

## Screener collector

`python vps.py screener` builds the screener here, uploads it with the tracked `SCREENER/` files and (re)starts the pair
screener's collector as `xemm-screener`: 400 MB cap, niced below the dry run, enabled at boot. The coins of the live bot and the dry runs are always followed, whatever
their volume (`--always`); `live start` updates that list when the live market changed. `pull`
copies its files to `SCREENER/data-tokyo/` (git-ignored), which `python screener_summary.py`
scores by default (SCREENER/README.md, "Files").

## Latency from the VPS (2026-10-10)

| Venue host | TCP connect p50 | HTTPS request p50 (keep-alive) |
|---|---|---|
| fapi.asterdex.com | 2.1 ms | 7.3 ms |
| fstream.asterdex.com | 2.3 ms | - |
| mainnet.zklighter.elliot.ai | 2.2 ms | 3.6 ms |
| api.hyperliquid.xyz | 2.8 ms | 14.1 ms |

All three venues are a few ms away, consistent with the Tokyo scenario `[dry_run]` in
`LIGHTER_ASTER_BOT/bot.toml` models (its order RTTs include venue processing, not just network).

## By hand on the VPS

```
systemctl status xemm-dryrun      # -hl, -lh, -cashcat-lh: the Hyperliquid routes; xemm-live
journalctl -u xemm-dryrun -f
systemctl stop xemm-dryrun        # SIGINT, graceful
```
