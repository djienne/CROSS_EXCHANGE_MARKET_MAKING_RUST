"""Run the dry runs, the market-data collectors and the live bot on the Tokyo VPS; bring their data home.

  python vps.py sync      # build here, upload the binary and tracked files (working tree),
                          # restart the tape recorder and the dry runs, those that run
  python vps.py latency   # TCP-connect and HTTPS round trips to the venues, from the VPS
  python vps.py status    # services, memory, disk, runs/ and data sizes
  python vps.py check [--pull] [--offline] [--live-only] [--since RFC3339]
                          # one-shot status + live summary + summary of the dry runs that run
  python vps.py logs [N] [MARKET]  # last N journal lines of a dry run (default 50, HYPE)
  python vps.py dryrun start|stop [MARKET ...]  # off unless asked: the screener replays
                          # the live rules; start one to try a new bot version before real money
  python vps.py tape start|stop  # HYPE's raw feeds (~0.19 GB/day), off unless asked: to check the
                          # screener or a new bot version against them
  python vps.py screener  # build here, upload and (re)start the pair screener's collector
  python vps.py pull [--dry-run]  # copy closed data files home, verify, prune the VPS's old ones
                                  # and the oldest local ones past LOCAL_CAP_BYTES;
                                  # copy the VPS's runs/ (live and dry runs) to LIGHTER_ASTER_BOT/runs/tokyo/
                                  # then the day's coin review (coin_select.py) and the screener against
                                  # the live trades (screener_summary.py --live)
  python vps.py live creds|start|stop|logs|status  # the live bot, its own unit apart from the dry runs
  python vps.py live switch COIN  # REAL ORDERS: stop it, close its pair, restart it on COIN-LH

Only git-tracked files go up (uncommitted edits included, untracked files and *.env never); the
live bot's Lighter and Hyperliquid env files go up only by `live creds`, at mode 600. Ponytail:
files deleted locally stay on the VPS; if that ever matters, wipe ~/xemm/LIGHTER_ASTER_BOT/src
before extracting.

Since 2026-10-10 the VPS collects and this PC stores (this PC's route to Tokyo stalls for tens of
seconds): the dry runs, the tape recorder and the screener's collector run there and nowhere
else, and a Windows scheduled task runs `pull` daily (VPS.md). Disk stays bounded: journald 200 MB, a daily timer gzips the dry run's logs past 1 GB and stops the collectors below 4 GB
free, and `pull` deletes a VPS file only once copied, verified and KEEP_DAYS old.
"""
import hashlib
import io
import json
import os
import posixpath
import re
import shlex
import subprocess
import sys
import tarfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
# The address stays out of git: vps.env (ignored by *.env) holds `VPS_HOST=root@<ip>`, the live
# market once `live switch` changed it, and AUTO_SWITCH=1 to let coin_select.py call that itself.
ENV_FILE = ROOT / "vps.env"
ENV = dict(l.split("=", 1) for l in ENV_FILE.read_text().split() if "=" in l)
HOST = ENV["VPS_HOST"]
KEY = Path.home() / ".ssh" / "id_rsa"
REMOTE = "~/xemm/LIGHTER_ASTER_BOT"
SERVICE = "xemm-dryrun"
# Each dry run's unit and market: Aster-Lighter, Aster-Hyperliquid, Lighter-Hyperliquid.
DRY_RUNS = {SERVICE: "HYPE", f"{SERVICE}-hl": "HYPE-HL", f"{SERVICE}-lh": "HYPE-LH", f"{SERVICE}-cashcat-lh": "CASHCAT-LH"}
UNITS = " ".join(DRY_RUNS)
SCREENER = "xemm-screener"
RECORDER = "xemm-recorder"
# Below this much free disk the collectors stop, so the dry run keeps its disk.
FLOOR_MB = 4096
# A VPS file is deleted only once pulled, verified and older than this (the screener's gate reads 72 h).
KEEP_DAYS = 7
# The local copies (both PULLS together) are capped here; the oldest go first (user 2026-12-27: 30 GB
# at most).
LOCAL_CAP_BYTES = 30e9
# Remote data dir, local copy, file pattern; names start with their UTC start (YYYY-MM-DDTHHMMSSZ).
PULLS = [("/root/xemm/LIGHTER_ASTER_BOT/data", ROOT / "LIGHTER_ASTER_BOT" / "data-tokyo", "*/*.tape.zst"),
         ("/root/xemm/SCREENER/data", ROOT / "SCREENER" / "data-tokyo", "*.screen.zst")]
# The VPS's runs/ comes here: the live bot's files at its top, the dry runs' in dry-run/ (the
# reports' default).
RUNS_COPY = ROOT / "LIGHTER_ASTER_BOT" / "runs" / "tokyo"

UNIT = """[Unit]
Description=XEMM {market} dry run (simulated venues, no credentials)
After=network-online.target
Wants=network-online.target

[Service]
WorkingDirectory=/root/xemm/LIGHTER_ASTER_BOT
ExecStart=/root/xemm/LIGHTER_ASTER_BOT/target/release/lighter_aster_bot run --market {market} --mode dry-run --ack-breaker
Restart=always
RestartSec=10
KillSignal=SIGINT
TimeoutStopSec=460
MemoryMax=512M

[Install]
WantedBy=multi-user.target
"""

# {coins}: the live and dry-run coins, recorded whatever their volume. CASHCAT, live, fell under the
# $200k floor on Lighter and went unrecorded from 2026-12-08 to 12-26.
SCREENER_UNIT = """[Unit]
Description=Pair screener collector (public data)
After=network-online.target
Wants=network-online.target

[Service]
WorkingDirectory=/root/xemm/SCREENER
ExecStart=/root/xemm/SCREENER/target/release/screener --always {coins} collect
Restart=always
RestartSec=10
KillSignal=SIGINT
MemoryMax=400M
# Below the dry run, whose timing matters more.
Nice=10
CPUWeight=20

[Install]
WantedBy=multi-user.target
"""

# The live bot: sync never starts or restarts it, and a halt, a crash or `live stop` leaves it stopped
# until `live start`, after review. Since 2026-12-28 (user) a reboot starts it again if it was running:
# live_guard() lets it only with a right clock and a paper trade of this coin and binary, and any stop
# but the server's own shutdown ends the start at boot (a refused start too). The bot itself refuses to
# start on a breaker or an unclean session. Above the dry runs and collectors: its timing is real money.
LIVE, LIVE_MARKET = "xemm-live", ENV.get("LIVE_MARKET", "CASHCAT-LH")
LIVE_UNIT = """[Unit]
Description=XEMM {market} LIVE (real orders)
After=network-online.target
Wants=network-online.target

[Service]
WorkingDirectory=/root/xemm/LIGHTER_ASTER_BOT
ExecStartPre=/usr/local/sbin/xemm-live-guard start {market}
ExecStart=/root/xemm/LIGHTER_ASTER_BOT/target/release/lighter_aster_bot run --market {market} --mode live{flags}
ExecStopPost=/usr/local/sbin/xemm-live-guard stopped %n
Restart=no
KillSignal=SIGINT
TimeoutStartSec=400
TimeoutStopSec=460
MemoryMax=512M
Nice=-5

[Install]
WantedBy=multi-user.target
"""

RECORDER_UNIT = """[Unit]
Description=HYPE market-data tape (public Aster, Lighter and Hyperliquid feeds)
After=network-online.target
Wants=network-online.target

[Service]
WorkingDirectory=/root/xemm/LIGHTER_ASTER_BOT
ExecStart=/root/xemm/LIGHTER_ASTER_BOT/target/release/lighter_aster_bot record --market HYPE
Restart=always
RestartSec=10
KillSignal=SIGINT
MemoryMax=256M
# Below the dry run, above the screener: its arrival times are the tape's record of feed latency.
Nice=5
CPUWeight=50

[Install]
WantedBy=multi-user.target
"""

# The dry runs' append-only logs (~75 MB/day for the three HYPE ones, mostly HYPE's journal). The bot appends to them
# without reopening and reads none back at startup (the risk monitor starts at the session start),
# so they move only while it is stopped: copy-and-truncate could drop a line written in between,
# such as a fill. Runs daily; acts only past 1 GB of logs (or the MB given as its argument), about
# every two weeks (e.g. 2026-10-24), at the cost of one restart (drain, then the shift's warm-up).
# The archive grows ~6 MB/day (gzip 13x), which the 25 GB disk holds for years; nothing is deleted.
ARCHIVE = f"""#!/bin/sh
set -eu
# Ponytail: checked daily against ~0.5 GB/day written, so a 4 GB floor leaves days of slack;
# `vps.py pull` starts the collectors again once there is room.
free=$(df -m --output=avail / | tail -1 | tr -d ' ')
[ "$free" -ge {FLOOR_MB} ] || {{ systemctl stop {RECORDER} {SCREENER}; echo "stopped the collectors: $free MB free"; }}
cd /root/xemm/LIGHTER_ASTER_BOT/runs/dry-run
LOGS="bot-*-journal.jsonl book_sanity_*.jsonl bot-*.equity.jsonl sim-*.diag.jsonl"
used=$(du -cm $LOGS 2>/dev/null | tail -1 | cut -f1)
[ "$used" -ge "${{1:-1024}}" ] || exit 0
dest=../archive/$(date -u +%Y%m%dT%H%M%SZ)
mkdir -p "$dest"
up=""
for u in {UNITS}; do if systemctl is-active -q $u; then up="$up $u"; fi; done
[ -z "$up" ] || systemctl stop $up
for f in $LOGS; do if [ -f "$f" ]; then mv "$f" "$dest/"; fi; done
[ -z "$up" ] || systemctl start $up
nice gzip -9 "$dest"/*
echo "archived $used MB of logs to $dest"
"""

ARCHIVE_SERVICE = f"""[Unit]
Description=Archive the XEMM dry run's logs

[Service]
Type=oneshot
ExecStart=/usr/local/sbin/{SERVICE}-archive
"""

ARCHIVE_TIMER = """[Unit]
Description=Archive the XEMM dry run's logs past 1 GB

[Timer]
OnCalendar=*-*-* 03:30:00 UTC
Persistent=true

[Install]
WantedBy=timers.target
"""

LATENCY = r'''
import socket, ssl, statistics, time, http.client
hosts = [("fapi.asterdex.com", "/fapi/v1/ping"), ("fstream.asterdex.com", None),
         ("mainnet.zklighter.elliot.ai", "/"), ("api.hyperliquid.xyz", "/info")]
def q(xs):
    xs = sorted(xs); return "p50 %6.1f  min %6.1f  max %6.1f" % (statistics.median(xs), xs[0], xs[-1])
for host, path in hosts:
    tcp = []
    for _ in range(10):
        t = time.perf_counter(); socket.create_connection((host, 443), 5).close()
        tcp.append((time.perf_counter() - t) * 1e3)
    line = "%-28s tcp %s" % (host, q(tcp))
    if path:
        c = http.client.HTTPSConnection(host, timeout=5, context=ssl.create_default_context())
        rtt = []
        for i in range(21):
            t = time.perf_counter()
            if path == "/info":
                c.request("POST", path, '{"type":"exchangeStatus"}', {"Content-Type": "application/json"})
            else:
                c.request("GET", path)
            c.getresponse().read()
            if i: rtt.append((time.perf_counter() - t) * 1e3)  # first one pays the TLS handshake
        line += "\n%-28s http %s" % ("", q(rtt))
    print(line)
'''


# A dead route fails in ~1 min instead of hanging (a pull once hung 3 h); stalls of tens of seconds
# are ridden out.
OPTS = ["-i", str(KEY), "-o", "IdentitiesOnly=yes", "-o", "BatchMode=yes", "-o", "ConnectTimeout=30",
        "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=4"]
# Seconds for one command or file; minutes are normal. On 2026-12-23 an ssh.exe never exited after its
# command had finished, and Windows ended the whole pull 3 h later.
HANG_S = 900


def ssh(cmd, stdin=None, capture=False):
    return subprocess.run(["ssh", *OPTS, HOST, cmd], input=stdin, check=True, capture_output=capture, text=capture,
                          timeout=HANG_S)


def tracked_tar(folder="LIGHTER_ASTER_BOT"):
    files = subprocess.run(["git", "ls-files", "-z", folder], cwd=ROOT, check=True,
                           capture_output=True).stdout.decode().split("\0")
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tar:
        for f in filter(None, files):
            p = ROOT / f
            if p.is_file() and not p.name.endswith(".env"):
                tar.add(p, arcname=f)
    return buf.getvalue()


# The VPS does not compile (user 2026-12-05): a build there took 8 minutes at load 2.7 and into
# swap, on the one CPU the live bot trades on. Binaries are built on this PC in a container of the
# VPS's own OS and compiler (Ubuntu 22.04, glibc 2.35, Rust 1.92) and uploaded. This PC's WSL
# Ubuntu is 24.04: a binary built there needs a newer glibc than the VPS has.
BUILDER = "xemm-vps-build:ubuntu22.04-rust1.92"
BUILDER_DOCKERFILE = b"""FROM ubuntu:22.04
RUN apt-get update && apt-get install -y --no-install-recommends build-essential ca-certificates curl && rm -rf /var/lib/apt/lists/*
ENV PATH=/root/.cargo/bin:$PATH
RUN curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain 1.92.0
"""
# Docker's share of this PC's CPUs for a build; other work runs here too.
BUILD_CPUS = os.environ.get("BUILD_CPUS", "4")


def build(crate, binary, commit=""):
    """Compiles `crate` here for the VPS and puts its release binary in place there. The working
    tree is mounted read-only at the VPS's own path; cargo's registry and target dir live in Docker
    volumes, so a rebuild after a small change takes a few minutes. The new binary must load on the
    VPS (`--help`) before it replaces the old one; running services keep the old file until restarted."""
    subprocess.run(["docker", "build", "-q", "-t", BUILDER, "-"], input=BUILDER_DOCKERFILE, check=True)
    volume = f"xemm-vps-target-{binary}:/target"
    subprocess.run(["docker", "run", "--rm", "--cpus", BUILD_CPUS, "-v", f"{ROOT}:/root/xemm:ro", "-v", volume,
                    "-v", "xemm-vps-cargo-registry:/root/.cargo/registry", "-v", "xemm-vps-cargo-git:/root/.cargo/git",
                    "-e", "CARGO_TARGET_DIR=/target", "-e", f"GIT_COMMIT={commit}", "-w", f"/root/xemm/{crate}",
                    BUILDER, "cargo", "build", "--release", "--locked", "--bin", binary], check=True)
    data = subprocess.run(["docker", "run", "--rm", "-v", volume, BUILDER, "cat", f"/target/release/{binary}"],
                          check=True, capture_output=True).stdout
    path = f"~/xemm/{crate}/target/release/{binary}"
    ssh(f"mkdir -p $(dirname {path}) && cat > {path}.new && chmod 755 {path}.new"
        f" && {path}.new --help > /dev/null && mv {path}.new {path} && ls -l {path}", stdin=data)


def sync():
    # The binary logs the commit it was built from (`-dirty`: uncommitted edits were built too).
    commit = subprocess.run(["git", "describe", "--always", "--dirty"], cwd=ROOT, check=True, capture_output=True, text=True).stdout.strip()
    ssh("mkdir -p ~/xemm && tar -x -C ~/xemm", stdin=tracked_tar())
    build("LIGHTER_ASTER_BOT", "lighter_aster_bot", commit)
    # The bot logs to stdout -> journald; cap it so the small disk only grows by runs/dry-run.
    ssh("mkdir -p /etc/systemd/journald.conf.d && printf '[Journal]\\nSystemMaxUse=200M\\n'"
        " > /etc/systemd/journald.conf.d/size.conf && systemctl restart systemd-journald")
    for path, text in ((f"/usr/local/sbin/{SERVICE}-archive", ARCHIVE),
                       (f"/etc/systemd/system/{SERVICE}-archive.service", ARCHIVE_SERVICE),
                       (f"/etc/systemd/system/{SERVICE}-archive.timer", ARCHIVE_TIMER)):
        ssh(f"cat > {path} <<'EOF'\n{text}EOF")
    ssh(f"chmod 755 /usr/local/sbin/{SERVICE}-archive && systemctl daemon-reload"
        f" && systemctl enable -q --now {SERVICE}-archive.timer")
    ssh(f"{unit_files()}cat > /etc/systemd/system/{RECORDER}.service <<'EOF'\n{RECORDER_UNIT}EOF\n"
        f"systemctl daemon-reload && systemctl try-restart {RECORDER} {UNITS}"
        f" && sleep 5 && systemctl --no-pager status {UNITS} {RECORDER} | grep -E '^. |Active:'")


def dry_runs(action, markets):
    """Starts or stops the dry runs of `markets` (all of them if none is named), now and at boot."""
    units = " ".join(u for u, m in DRY_RUNS.items() if not markets or m in markets)
    if action not in ("start", "stop") or not units or not set(markets) <= set(DRY_RUNS.values()):
        sys.exit(f"python vps.py dryrun start|stop [{' '.join(DRY_RUNS.values())}]")
    ssh(f"{unit_files()}systemctl daemon-reload; systemctl {'enable' if action == 'start' else 'disable'} -q --now {units}; systemctl is-active {UNITS}; true")


def unit_files():
    """Shell lines that write each dry run's unit file."""
    return "".join(f"cat > /etc/systemd/system/{u}.service <<'EOF'\n{UNIT.format(market=m)}EOF\n" for u, m in DRY_RUNS.items())


def live(action, flags=""):
    """`creds` uploads lighter.env and hyperliquid.env at mode 600 (never printed); `start` (re)writes
    the unit and starts it unless it runs (`start --ack-breaker`: this once, after a breaker halt
    was reviewed; with `--reset-breaker-baseline` too after an equity-drawdown halt); `stop` drains
    it (SIGINT, up to 460 s)."""
    if action == "creds":
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w") as tar:
            for name in ("lighter.env", "hyperliquid.env"):
                path = ROOT / "LIGHTER_ASTER_BOT" / name
                info = tar.gettarinfo(path, arcname=name)
                info.mode = 0o600
                with open(path, "rb") as f:
                    tar.addfile(info, f)
        ssh(f"umask 077 && tar -x --no-same-owner -C {REMOTE} && chmod 600 {REMOTE}/*.env && ls -l {REMOTE}/*.env", stdin=buf.getvalue())
    elif action == "start":
        if ssh(f"grep -qsxF \"$({fingerprint(LIVE_MARKET)})\" {REMOTE}/runs/paper_ok || systemctl is-active -q {LIVE}; echo $?",
               capture=True).stdout.strip() != "0":
            sys.exit(f"live start: this binary has made no paper trade of {LIVE_MARKET}: python vps.py paper {LIVE_MARKET}")

        def unit(flags):
            return (f"cat > /etc/systemd/system/{LIVE}.service <<'EOF'\n{LIVE_UNIT.format(market=LIVE_MARKET, flags=flags)}EOF\n"
                    "systemctl daemon-reload")
        # First, so the coin about to trade is recorded even if the start fails.
        ssh(f"{screener_unit()} || {{ systemctl daemon-reload; systemctl try-restart {SCREENER}; }}")
        try:
            # Enabled before the start: live_guard() disables a start that fails.
            ssh(f"cat > /usr/local/sbin/{LIVE}-guard <<'EOF'\n{live_guard()}EOF\nchmod 755 /usr/local/sbin/{LIVE}-guard\n"
                f"{unit(flags)} && systemctl enable -q {LIVE} && if systemctl is-active -q {LIVE}; then echo already running; else systemctl start {LIVE}; fi"
                f" && sleep 5 && systemctl --no-pager status {LIVE} | head -5")
        finally:
            # The flags are this start's: left in the unit, a later plain `systemctl start` would
            # acknowledge a new breaker unreviewed and drop the drawdown baseline.
            if flags:
                ssh(unit(""))
    elif action == "stop":
        ssh(f"systemctl stop {LIVE}; systemctl disable -q {LIVE}; systemctl --no-pager status {LIVE} | head -3")
    elif action == "logs":
        ssh(f"journalctl -u {LIVE} --no-pager -n 100")
    else:
        ssh(f"systemctl --no-pager status {LIVE} | head -5; true")


def fingerprint(market):
    """Shell: one line for `market` and the exact bot and Lighter signer the live bot would run."""
    return f"cd {REMOTE} && {{ sha256sum target/release/lighter_aster_bot signers/*linux-amd64.so; echo {market}; }} | sha256sum"


def live_guard():
    """The live unit's own checks (sh): `start MARKET` before every start, at boot too; `stopped UNIT` after every stop."""
    return f"""#!/bin/sh
# Written by vps.py `live start`.
HOME=/root
case $1 in
start)
    grep -qsxF "$({fingerprint('"$2"')})" {REMOTE}/runs/paper_ok || {{ echo "refused: no paper trade of $2 with this binary and signer"; exit 1; }}
    # The clock is over 1 s off at boot; its first correction can still leave it off by up to 0.4 s.
    n=0
    until [ "$(timedatectl show -p NTPSynchronized --value)" = yes ] &&
          timedatectl timesync-status | grep -qE 'Offset: [+-]?([0-9.]+us|[0-9](\\.[0-9]+)?ms)$'; do
        n=$((n + 1))
        [ $n -le 60 ] || {{ echo "refused: the clock is not within 10 ms after 5 min"; exit 1; }}
        sleep 5
    done ;;
stopped)
    # Only the server's own shutdown keeps the start at boot; in doubt it goes.
    [ "$(systemctl is-system-running)" = stopping ] || systemctl disable -q "$2" ;;
*) exit 1 ;;
esac
"""


def paper_trade(market, minutes=60):
    """What `live start` demands of a new coin, binary or signer: a dry run of `market`, in a folder of its
    own and its entry rules opened so that it trades soon, fills both legs of a trade with no error first.
    On 2026-12-28 XTEN went live without it, and none of its Lighter orders could be signed."""
    toml = with_market((ROOT / "LIGHTER_ASTER_BOT" / "bot.toml").read_text(encoding="utf-8"), market)
    for old, new in ((r"^margin_bps = .*", 'margin_bps = "0"'), (r"^hyperliquid_taker_fee_bps *= .*", 'hyperliquid_taker_fee_bps = "0"'),
                     (r"^confirm_ms = .*", "confirm_ms = 0"), (r"^funding_guard = .*", "funding_guard = false"),
                     (r"^\[taker\.arb\.entry_gate\]\nenabled = true", "[taker.arb.entry_gate]\nenabled = false")):
        toml, found = re.subn(old, new, toml, flags=re.M)
        assert found, old
    unit, home = f"xemm-paper-{int(time.time())}", "/root/xemm-paper"
    ssh(f"rm -rf {home} && mkdir -p {home}/runs && ln -s /root/xemm/LIGHTER_ASTER_BOT/signers {home}/ && cat > {home}/bot.toml"
        f" && systemd-run -q --collect --unit {unit} -p WorkingDirectory={home} -p MemoryMax=300M -p Nice=10 -p KillSignal=SIGINT"
        f" -p TimeoutStopSec=90 -p RuntimeMaxSec={minutes * 60 + 300} /root/xemm/LIGHTER_ASTER_BOT/target/release/lighter_aster_bot"
        f" run --market {market} --mode dry-run", stdin=toml.encode())
    try:
        for _ in range(minutes * 3):
            time.sleep(20)
            log = ssh(f"journalctl -u {unit} -o cat --no-pager | grep -aE 'ERROR|^Error:|trade report' | head -3; systemctl is-active {unit}; true",
                      capture=True).stdout
            if "ERROR" in log or not log.strip().endswith("\nactive") and log.strip() != "active":
                sys.exit(f"paper trade of {market} FAILED:\n{log}")
            if "trade report" in log:
                ssh(f"line=$({fingerprint(market)}); echo \"$line\" >> {REMOTE}/runs/paper_ok")
                print(f"paper trade of {market} complete:\n{log}")
                return
        sys.exit(f"no paper trade of {market} in {minutes} min: not proven, not allowed live")
    finally:
        ssh(f"systemctl stop {unit} 2>/dev/null; rm -rf {home}")


def live_active():
    return ssh(f"systemctl is-active {LIVE}; true", capture=True).stdout.strip() == "active"


def switch(coin):
    """Moves the live bot to `coin`: a paper trade of it (the live bot runs on), then stops it, sets the coin to 1x cross on both venues and checks that
    its orders can be signed, closes the old pair at market (reduce-only, checked flat) and starts. A
    coin refused at the first step puts the bot back on the old one. A later failure leaves it stopped;
    the same command run again goes on, `live start` goes back to the old market."""
    global LIVE_MARKET
    old, new = LIVE_MARKET, f"{coin}-LH"
    if new == old or not re.fullmatch("[A-Z0-9]+", coin):
        sys.exit(f"live switch: {coin!r} is the live coin or not a coin's name")
    paper_trade(new)
    toml = ROOT / "LIGHTER_ASTER_BOT" / "bot.toml"
    toml.write_text(with_market(toml.read_text(encoding="utf-8"), new), encoding="utf-8", newline="\n")
    ssh(f"cat > {REMOTE}/bot.toml", stdin=toml.read_bytes())
    print(f"== {old} -> {new}: stopping the live bot", flush=True)
    live("stop")
    if live_active():
        sys.exit("live switch: the live bot is still up; nothing closed")
    closing = False
    try:
        for step in (f"probe set-leverage --market {coin}", f"close --market {old}"):
            print(f"== {step}", flush=True)
            closing = step.startswith("close")
            # Its own unit: a dropped ssh does not cut a close in half.
            ssh(f"systemd-run -q --wait --collect --unit {LIVE}-switch -p WorkingDirectory=/root/xemm/LIGHTER_ASTER_BOT"
                f" /root/xemm/LIGHTER_ASTER_BOT/target/release/lighter_aster_bot {step} --i-understand-live; rc=$?;"
                f" journalctl -u {LIVE}-switch --since -10min -o cat --no-pager | tail -25; exit $rc")
    except subprocess.SubprocessError:
        if not closing:
            print(f"== live switch: {coin} refused, nothing closed; back on {old}", flush=True)
            live("start")
            raise
        print(f"== live switch FAILED: the live bot is STOPPED and {old} may still be open. Read the lines above, then run"
              f" the switch again, or `python vps.py live start` to go back to {old}.", flush=True)
        raise
    LIVE_MARKET = ENV["LIVE_MARKET"] = new
    ENV_FILE.write_text("".join(f"{k}={v}\n" for k, v in ENV.items()))
    live("start")
    print(f"== live on {new}. Commit bot.toml if it changed; the entry gate waits for its 50 first samples.")


def with_market(toml, market):
    """bot.toml's text with `market` among the taker's, a copy of CASHCAT-LH's settings."""
    if f'market_id = "{market}"' in toml:
        return toml
    block = re.search(r'\[\[taker\.markets\]\]\nmarket_id = "CASHCAT-LH"\n(?:.+\n)+', toml).group()
    settings = "".join(line for line in block.splitlines(True) if not line.startswith("#"))
    return toml.replace(block, block + "\n" + settings.replace("CASHCAT", market.removesuffix("-LH")))


def screener_unit():
    """Shell that writes the screener's unit file; its status is 0 if the file was already the same."""
    coins = ",".join(sorted({m.split("-")[0] for m in [LIVE_MARKET, *DRY_RUNS.values()]}))
    path = f"/etc/systemd/system/{SCREENER}.service"
    return f"cat > {path}.new <<'EOF'\n{SCREENER_UNIT.format(coins=coins)}EOF\ncmp -s {path}.new {path} && rm {path}.new || {{ mv {path}.new {path}; false; }}"


def screener():
    ssh("mkdir -p ~/xemm && tar -x -C ~/xemm", stdin=tracked_tar("SCREENER"))
    build("SCREENER", "screener")
    ssh(f"{screener_unit()}\n"
        f"systemctl daemon-reload && systemctl enable -q {SCREENER} && systemctl restart {SCREENER}"
        f" && sleep 5 && systemctl --no-pager status {SCREENER} | head -5")


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def started(rel):
    """A data file's UTC start, from its name; None if its name has none."""
    try:
        return datetime.strptime(posixpath.basename(rel)[:18], "%Y-%m-%dT%H%M%SZ").replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def pull(dry_run):
    """Copies each closed data file (every one but the newest of its directory: the collectors only
    append to their newest) that is not here yet, checks its SHA-256 against the VPS's, and deletes
    the VPS's copy once verified and KEEP_DAYS old. File by file, so a stall costs one file's retry;
    ~2 MB/s, to spare the route this PC's live feeds share."""
    now = datetime.now(timezone.utc)
    print(f"{now:%Y-%m-%d %H:%M:%SZ} pull{' --dry-run' if dry_run else ''}", flush=True)
    on_vps = {}
    for src, dest, pattern in PULLS:
        listing = ssh(f"cd {src} 2>/dev/null && stat -c '%s %n' {pattern} 2>/dev/null; true", capture=True).stdout
        sizes = {rel: int(size) for size, rel in (line.split(" ", 1) for line in listing.splitlines())}
        on_vps[dest] = set(sizes)
        newest = {posixpath.dirname(rel): rel for rel in sorted(sizes)}
        closed = sorted(rel for rel in sizes if rel != newest[posixpath.dirname(rel)] and started(rel))
        manifest_path = dest / "pulled.json"
        manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else {}
        todo = [rel for rel in closed if manifest.get(rel, {}).get("size") != sizes[rel]]
        remote = {}
        if todo and not dry_run:
            out = ssh(f"cd {src} && nice sha256sum " + " ".join(shlex.quote(r) for r in todo), capture=True).stdout
            remote = {rel: digest for digest, rel in (line.split("  ", 1) for line in out.splitlines())}
        copied = failed = 0
        for rel in todo:
            if dry_run:
                print(f"  would copy {src}/{rel} ({sizes[rel] / 1e6:.1f} MB)")
                continue
            local = dest / rel
            local.parent.mkdir(parents=True, exist_ok=True)
            part = local.with_name(local.name + ".part")
            # A relative target: scp would read a drive letter (C:) as a host name.
            try:
                copied_ok = subprocess.run(["scp", "-q", "-l", "16000", *OPTS, f"{HOST}:{src}/{rel}", part.name],
                                           cwd=part.parent, timeout=HANG_S).returncode == 0
            except subprocess.TimeoutExpired:
                copied_ok = False
            if not copied_ok or sha256(part) != remote[rel]:
                part.unlink(missing_ok=True)
                failed += 1
                print(f"  FAILED {rel}: copy or checksum; the next pull retries it")
                continue
            part.replace(local)
            copied += 1
            manifest[rel] = {"size": sizes[rel], "sha256": remote[rel]}
            manifest_path.write_text(json.dumps(manifest, indent=1, sort_keys=True))
        old = [rel for rel in closed if manifest.get(rel, {}).get("size") == sizes[rel]
               and (dest / rel).is_file() and (dest / rel).stat().st_size == sizes[rel]
               and started(rel) < now - timedelta(days=KEEP_DAYS)]
        for rel in old:
            print(f"  {'would delete' if dry_run else 'delete'} {src}/{rel}")
        if old and not dry_run:
            ssh(f"cd {src} && rm -- " + " ".join(shlex.quote(r) for r in old))
        print(f"  {src}: {len(sizes)} files, {len(closed)} closed, {len(todo)} to copy"
              f"{'' if dry_run else f' ({copied} copied, {failed} failed)'}, {len(old)} past {KEEP_DAYS} days", flush=True)
    prune_local(on_vps, dry_run)
    try:
        pull_runs(dry_run)
    except (OSError, tarfile.TarError, subprocess.TimeoutExpired) as e:
        print(f"  FAILED runs/ copy ({e}); the next pull retries it", flush=True)
    if not dry_run:
        ssh(f"free=$(df -m --output=avail / | tail -1 | tr -d ' '); echo \"  VPS: $free MB free\";"
            f" [ \"$free\" -lt {FLOOR_MB} ] || for u in {RECORDER} {SCREENER}; do ! systemctl is-enabled -q $u || systemctl start $u; done")


def prune_local(on_vps, dry_run):
    """Deletes the oldest local data files, across all PULLS, until they total LOCAL_CAP_BYTES.
    Only files the VPS no longer has qualify: `pull` deletes a VPS file only while its local copy
    exists, so dropping one the VPS still holds would leave that file on the VPS for good. Their
    manifest entries stay, so they are never pulled again."""
    files = [(started(p.name), p, dest) for _, dest, pattern in PULLS for p in dest.glob(pattern)]
    total = sum(p.stat().st_size for _, p, _ in files)
    gone = sorted((t, p) for t, p, dest in files if t and p.relative_to(dest).as_posix() not in on_vps[dest])
    for _, p in gone:
        if total <= LOCAL_CAP_BYTES:
            break
        size = p.stat().st_size
        print(f"  {'would delete' if dry_run else 'delete'} local {p.relative_to(ROOT)} ({size / 1e6:.0f} MB)")
        if not dry_run:
            p.unlink()
        total -= size
    print(f"  local data: {total / 1e9:.2f} GB{' after the deletions' if dry_run else ''}"
          f" (cap {LOCAL_CAP_BYTES / 1e9:.0f} GB)", flush=True)


def pull_runs(dry_run):
    """Copies the VPS's runs/ (the live bot's files at its top, runs/dry-run/, and each runs/archive/
    batch not here yet) over RUNS_COPY, then writes the copy's time to pulled_at.txt: the reports
    end their window there. Ponytail: the logs come whole each day, gzipped (13x); they reach ~1 GB before
    the archive moves them (~2 weeks), so up to ~80 MB, ~1 min at 2 MB/s.
    Past that, rsync --append would send only the new bytes."""
    have = [p.name for p in (RUNS_COPY / "archive").glob("*")]
    if dry_run:
        print(f"  would copy {REMOTE}/runs (archive/ but {len(have)} batches here) to {RUNS_COPY}")
        return
    at = datetime.now(timezone.utc)
    skip = " ".join(shlex.quote(f"--exclude=archive/{name}") for name in have)
    # tar exits 1 when a log grew while read: the copy holds it up to then.
    ssh(f"rm -f /tmp/runs.tgz; cd {REMOTE}/runs || exit 2; nice tar -czf /tmp/runs.tgz --exclude='*.lock' {skip} dry-run archive"
        " $(find . -maxdepth 1 -type f ! -name '*.lock'); [ $? -le 1 ]")
    RUNS_COPY.mkdir(parents=True, exist_ok=True)
    part = RUNS_COPY / "runs.tgz.part"
    subprocess.run(["scp", "-q", "-l", "16000", *OPTS, f"{HOST}:/tmp/runs.tgz", part.name], cwd=RUNS_COPY, check=True,
                   timeout=HANG_S)
    with tarfile.open(part) as tar:
        files = [m for m in tar.getmembers() if (m.isfile() or m.isdir()) and not m.name.startswith("/") and ".." not in m.name.split("/")]
        tar.extractall(RUNS_COPY, members=files)
    part.unlink()
    (RUNS_COPY / "pulled_at.txt").write_text(f"{at:%Y-%m-%dT%H:%M:%SZ}\n")
    print(f"  {REMOTE}/runs: {sum(m.isfile() for m in files)} files copied to {RUNS_COPY}", flush=True)


def status():
    guards = f"journalctl -u {LIVE} -o cat --no-pager --since -1day | grep -aE"
    ssh(f"systemctl --no-pager status {UNITS} {LIVE} | grep -E '^. |Active:|Memory:'; free -h; df -h /; du -sh {REMOTE}/runs/*; "
        f"systemctl list-timers {SERVICE}-archive.timer --no-pager | head -2; "
        f"echo recorder: $(systemctl is-active {RECORDER}) screener: $(systemctl is-active {SCREENER}); "
        # The live bot's guards: the last reading of each, and what they closed in the last day.
        f"{guards} '(liquidation|funding) guard:' | tail -2; {guards} 'guard reducing' | tail -5; "
        f"du -sh {REMOTE}/data/* ~/xemm/SCREENER/data 2>/dev/null; true")


def _parse_ts(ts):
    # Python 3.10 fromisoformat rejects 9-digit nanosecond fractions.
    ts = re.sub(r"(\.\d{6})\d+", r"\1", ts.strip())
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


def _fmt_age(seconds):
    if seconds < 60:
        return f"{seconds:.0f}s"
    if seconds < 3600:
        return f"{seconds / 60:.1f}m"
    if seconds < 86400:
        return f"{seconds / 3600:.1f}h"
    return f"{seconds / 86400:.1f}d"


def _last_jsonl(path):
    if not path.exists():
        return None
    with path.open("rb") as f:
        f.seek(0, os.SEEK_END)
        size = f.tell()
        if size == 0:
            return None
        chunk = min(size, 65536)
        while True:
            f.seek(size - chunk)
            lines = [l for l in f.read(chunk).splitlines() if l.strip()]
            if len(lines) >= 2 or chunk == size:
                return json.loads(lines[-1].decode("utf-8"))
            chunk = min(size, chunk * 2)


def _margin_buffer_usd():
    cfg = ROOT / "LIGHTER_ASTER_BOT" / "bot.toml"
    if not cfg.exists():
        return None
    m = re.search(r'^\s*margin_buffer_usd\s*=\s*"([^"]+)"', cfg.read_text(encoding="utf-8"), re.M)
    return float(m.group(1)) if m else None


def _venue_names(market, last_trade):
    if last_trade and last_trade.get("first_venue") and last_trade.get("hedge_venue"):
        return last_trade["first_venue"], last_trade["hedge_venue"]
    if market.endswith("-LH"):
        return "lighter", "hyperliquid"
    if market.endswith("-HL"):
        return "aster", "hyperliquid"
    return "aster", "lighter"


def _equity_at_or_after(path, target_ts):
    if not path.exists() or not target_ts:
        return None
    target_prefix = target_ts[:19]
    target = _parse_ts(target_ts)
    with path.open(encoding="utf-8") as f:
        for line in f:
            idx = line.find('"timestamp":"')
            if idx < 0:
                continue
            ts_prefix = line[idx + 13:idx + 32]
            if ts_prefix < target_prefix:
                continue
            row = json.loads(line)
            ts = row.get("timestamp")
            if ts and _parse_ts(ts) >= target and row.get("total_equity_usd") is not None:
                return float(row["total_equity_usd"])
    return None


def live_summary(since=None):
    """Condense live bot state, combined_pnl.py and bot_stats.py for every live market in RUNS_COPY."""
    copied = RUNS_COPY / "pulled_at.txt"
    now = datetime.now(timezone.utc)
    if copied.exists():
        pulled_raw = copied.read_text(encoding="utf-8").strip()
        age = _fmt_age(max(0.0, (now - _parse_ts(pulled_raw)).total_seconds()))
        print(f"the Tokyo VPS's live runs, copied {pulled_raw} ({age} ago)")
    markets = sorted(p.name[len("bot-"):-len(".state.json")] for p in RUNS_COPY.glob("bot-*.state.json"))
    if not markets:
        print(f"no live state in {RUNS_COPY}")
        return
    margin_buf = _margin_buffer_usd()
    for market in markets:
        cmd_tail = ["--market", market, "--runs", str(RUNS_COPY), "--json"] + (["--since", since] if since else [])
        pnl = json.loads(subprocess.run([sys.executable, str(ROOT / "combined_pnl.py"), *cmd_tail],
                                        check=True, capture_output=True, text=True).stdout)
        stats = json.loads(subprocess.run([sys.executable, str(ROOT / "bot_stats.py"), *cmd_tail],
                                          check=True, capture_output=True, text=True).stdout)
        state = json.loads((RUNS_COPY / f"bot-{market}.state.json").read_text(encoding="utf-8"))
        last_tr = _last_jsonl(RUNS_COPY / f"trades_{market}.jsonl")
        last_opp = _last_jsonl(RUNS_COPY / f"opportunities_{market}.jsonl")
        v1, v2 = _venue_names(market, last_tr)
        acct = (state.get("accounts") or {}).get("taker") or (state.get("accounts") or {}).get("xemm") or {}
        pos = (state.get("positions") or {}).get("taker") or (state.get("positions") or {}).get("xemm") or {}
        t, c, eq = stats["taker"], stats["controller"], pnl.get("equity") or {}
        st_tr = state.get("trades") or {}

        print(f"== LIVE {market}: state {state.get('timestamp', '?')[:19]}Z, mode={state.get('run_mode')}, "
              f"rights={state.get('rights')}, halt={state.get('halt')}")
        if eq:
            cagr = f", CAGR {float(eq['cagr_pct']):.2f}%" if eq.get("cagr_pct") is not None else ""
            print(f"  equity: ${float(eq['from_usd']):.4f} -> ${float(eq['until_usd']):.4f} "
                  f"({float(eq['change_usdc']):+.4f}{cagr}) [{eq['from'][:10]} -> {eq['until'][:10]}]")
        if acct:
            a1, a2 = float(acct.get("aster_available_usd", 0)), float(acct.get("lighter_available_usd", 0))
            e1, e2 = float(acct.get("aster_equity_usd", 0)), float(acct.get("lighter_equity_usd", 0))
            flag1 = f" [<= buf ${margin_buf:.0f}!]" if margin_buf is not None and a1 <= margin_buf else ""
            flag2 = f" [<= buf ${margin_buf:.0f}!]" if margin_buf is not None and a2 <= margin_buf else ""
            print(f"  venues: {v1} eq ${e1:.2f} / avail ${a1:.2f}{flag1} | "
                  f"{v2} eq ${e2:.2f} / avail ${a2:.2f}{flag2}")
        if pos:
            print(f"  position: {v1} {pos.get('aster_qty')} / {v2} {pos.get('lighter_qty')} "
                  f"(net {pos.get('net_qty')}), open orders {acct.get('aster_open_orders', 0)}/{acct.get('lighter_open_orders', 0)}")
        tot = pnl["total"]
        wins = t.get("wins", 0)
        confirmed = t.get("trades", 0)
        wr = f"{100 * wins / confirmed:.1f}%" if confirmed else "-"
        est = tot.get("estimated_net_pnl_usdc")
        est_s = f", est recovery {float(est):+.4f}" if est is not None else ""
        print(f"  trades (all): {tot['trades']} total ({confirmed} confirmed, {wins} wins [{wr}], "
              f"{tot['incomplete_trades']} incomplete), known net {float(tot['known_net_pnl_usdc']):+.4f}{est_s}")
        if st_tr:
            sw, st_n = st_tr.get("wins", 0), st_tr.get("trades", 0)
            swr = f"{100 * sw / st_n:.1f}%" if st_n else "-"
            kn = st_tr.get("known_net_pnl_usdc")
            kn_s = f"{float(kn):+.4f}" if kn is not None else "?"
            print(f"  session (since {str(st_tr.get('since', '?'))[:19]}Z): {st_n} trades, {sw} wins [{swr}], "
                  f"known net {kn_s}, incomplete {st_tr.get('incomplete_trades', 0)}")
        exp_m = (t.get("expected_gross_bps") or {}).get("mean")
        real_m = (t.get("realized_gross_bps") or {}).get("mean")
        net_m = (t.get("net_bps") or {}).get("mean")
        fill_p50 = (t.get("lighter_fill_ms") or {}).get("p50")
        gate = t.get("gate") or {}
        gate_thr = gate.get("threshold_bps")
        gate_s = f"{float(gate_thr):.2f} bps" if gate_thr is not None else "n/a"
        fill_s = f"{float(fill_p50):.1f} ms" if fill_p50 is not None else "-"
        print(f"  edge: kept {t.get('edge_kept')}, gross {exp_m}->{real_m} bps, net {net_m} bps, "
              f"fill p50 {fill_s}, gate {gate_s} ({gate.get('history_samples')} samples)")
        for direction, d in (t.get("by_direction") or {}).items():
            print(f"    {direction}: {d['trades']} trades, net {float(d['net_usd']):+.4f}, kept {d['edge_kept']}")
        if last_tr:
            lt_ts = last_tr["timestamp"]
            idle = _fmt_age(max(0.0, (_parse_ts(stats["now"]) - _parse_ts(lt_ts)).total_seconds()))
            drift = ""
            if eq and eq.get("until_usd") is not None:
                eq_then = _equity_at_or_after(RUNS_COPY / f"bot-{market}.equity.jsonl", lt_ts)
                if eq_then is not None:
                    drift = f", equity drift since {float(eq['until_usd']) - eq_then:+.4f}"
            print(f"  last trade: {lt_ts[:19]}Z ({idle} idle){drift}")
        if last_opp:
            print(f"  last opp: {last_opp.get('timestamp', '?')[:19]}Z {last_opp.get('direction')} "
                  f"gross {float(last_opp.get('gross_edge_bps', 0)):.2f} bps decision={last_opp.get('decision')}")
        print(f"  halts: {len(c['halts'])}{' (last ' + c['halts'][-1] + ')' if c['halts'] else ''}, "
              f"network paused {c['network_paused_s']} s")


def check(argv):
    """One-shot VPS checkup: live VPS status, optional runs/ pull, live summary, dry-run summary."""
    do_pull = "--pull" in argv
    offline = "--offline" in argv
    live_only = "--live-only" in argv
    since = argv[argv.index("--since") + 1] if "--since" in argv and argv.index("--since") + 1 < len(argv) else None
    if not offline:
        print("=== VPS STATUS ===", flush=True)
        status()
    if do_pull and not offline:
        print("\n=== PULL RUNS ===", flush=True)
        pull_runs(False)
    print("\n=== LIVE SUMMARY ===", flush=True)
    live_summary(since=since)
    print("\n=== COIN REVIEW ===", flush=True)
    subprocess.run([sys.executable, str(ROOT / "coin_select.py"), "--show"])
    if not live_only and (offline or "active" in ssh(f"systemctl is-active {UNITS}; true", capture=True).stdout.split()):
        print("\n=== DRY-RUN SUMMARY ===", flush=True)
        cmd = [sys.executable, str(ROOT / "dryrun_summary.py")] + (["--since", since] if since else [])
        subprocess.run(cmd, check=True)


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "sync":
        sync()
    elif cmd == "latency":
        ssh("python3 -", stdin=LATENCY.encode())
    elif cmd == "status":
        status()
    elif cmd == "check":
        check(sys.argv[2:])
    elif cmd == "dryrun":
        dry_runs(sys.argv[2] if len(sys.argv) > 2 else "", [m.upper() for m in sys.argv[3:]])
    elif cmd == "tape" and sys.argv[2:] in (["start"], ["stop"]):
        ssh(f"systemctl {'enable' if sys.argv[2] == 'start' else 'disable'} -q --now {RECORDER}; systemctl is-active {RECORDER}; true")
    elif cmd == "paper":
        paper_trade(sys.argv[2].upper())
    elif cmd == "screener":
        screener()
    elif cmd == "live":
        flags = "".join(f" {f}" for f in ("--ack-breaker", "--reset-breaker-baseline") if f in sys.argv[3:])
        if sys.argv[2:3] == ["switch"]:
            return switch(sys.argv[3].upper() if len(sys.argv) > 3 else "")
        live(sys.argv[2] if len(sys.argv) > 2 else "status", flags)
    elif cmd == "pull":
        # It starts over after a dropped or hung connection: every step is idempotent.
        for attempt in range(3):
            if attempt:
                time.sleep(300)
            try:
                pull("--dry-run" in sys.argv[2:])
                break
            except subprocess.SubprocessError as e:
                print(f"  attempt {attempt + 1} failed ({getattr(e, 'returncode', 'hung')}: {e.cmd[-1][:60]})", flush=True)
        else:
            sys.exit(1)
        if "--dry-run" not in sys.argv[2:]:
            # Their failure is their own: the data is home.
            subprocess.run([sys.executable, str(ROOT / "coin_select.py")])
            subprocess.run([sys.executable, str(ROOT / "screener_summary.py"), "--live"])
    elif cmd == "logs":
        n = sys.argv[2] if len(sys.argv) > 2 else "50"
        market = sys.argv[3].upper() if len(sys.argv) > 3 else "HYPE"
        unit = next(u for u, m in DRY_RUNS.items() if m == market)
        ssh(f"journalctl -u {unit} --no-pager -n {int(n)}")
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main()
