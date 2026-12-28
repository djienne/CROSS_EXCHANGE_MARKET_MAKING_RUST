#!/usr/bin/env python3
from __future__ import annotations

import re
import contextlib
import io
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import coin_select  # noqa: E402
import vps  # noqa: E402

DAY, HOUR = coin_select.DAY, coin_select.HOUR


class ScoreTests(unittest.TestCase):
    def test_cash_inventory_and_funding_land_on_their_day_and_the_best_day_is_left_out(self) -> None:
        start = 20_000 * DAY
        # Comes with 1 at $10, buys 1 on day 0 and sells 1 on day 2; the report's days: 0.5, 0.1 and -0.2.
        pair = {"best_by_day": {"20000": 0.5, "20002": 0.1, "20006": -0.2}, "taker_gated": {"opening": [1.0, 10.0],
                "log": [[start + HOUR + 1, 1.0, 10.0, 0.5, 9.0], [start + 2 * DAY + 1, -1.0, 10.0, 0.1, 9.0]]}}
        # Day 0: 10 bps on $10. Day 1: -30 bps on $20. Day 6: 50 bps on $10. After: outside.
        rates = {start // HOUR: 10.0, (start + DAY) // HOUR: -30.0, (start + 6 * DAY) // HOUR: 50.0, (start + 7 * DAY) // HOUR: 99.0}
        self.assertAlmostEqual(coin_select.score(pair, rates, start), (-0.06 + 0.1 - 0.2 + 0.05) / 6)

    def test_an_alert_needs_the_same_leader_far_ahead_two_days_running(self) -> None:
        row = lambda day, top, paper=0.05, actual=-0.1: {"day": day, "live": "CASHCAT", "live_paper": paper, "live_actual": actual, "top": top}
        first = coin_select.decide(row("2026-12-25", {"LIT": 0.21, "STRK": 0.06}), None)
        self.assertEqual((first["ahead"], first["alert"]), (True, False))
        verdict = lambda r, before=first: coin_select.decide(r, before)["alert"]
        self.assertTrue(verdict(row("2026-12-26", {"LIT": 0.21})))
        self.assertFalse(verdict(row("2026-12-26", {"STRK": 0.30, "LIT": 0.21})), "another leader")
        self.assertFalse(verdict(row("2026-12-27", {"LIT": 0.21})), "a day without review between")
        self.assertFalse(verdict(row("2026-12-26", {"LIT": 0.21}, actual=0.07)), "the live coin's real result counts too")
        self.assertFalse(verdict(row("2026-12-26", {"LIT": 0.14}, paper=None, actual=-0.5)), "a losing live coin sets the bar at zero")

    def test_an_alert_moves_the_live_bot_only_if_allowed_up_and_a_week_on_its_coin(self) -> None:
        def moved_to(allowed="1", up=True, days_kept=7, lead=0.9):
            row = lambda d: {"day": f"2027-01-{d:02}", "live": "XTEN" if d > 10 - days_kept else "CASHCAT",
                             "live_paper": 0.1, "live_actual": 0.1, "top": {"LIT": lead}, "ahead": True, "alert": False}
            with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(io.StringIO()):
                data = Path(tmp) / "SCREENER" / "data-tokyo"
                data.mkdir(parents=True)
                (data / "2027-01-10T000000Z.screen.zst").touch()
                log = Path(tmp) / "coin_select.jsonl"
                log.write_text("".join(coin_select.json.dumps(row(d)) + "\n" for d in range(1, 10)))
                with mock.patch.multiple(coin_select, LOG=log, review=lambda day: row(10)), mock.patch.object(sys, "argv", ["coin_select.py"]), \
                        mock.patch.multiple(vps, ROOT=Path(tmp), ENV={"AUTO_SWITCH": allowed}, live_active=lambda: up, switch=mock.DEFAULT) as fake:
                    coin_select.main()
            return [call.args[0] for call in fake["switch"].call_args_list]

        self.assertEqual(moved_to(), ["LIT"])
        for case in ({"allowed": ""}, {"up": False}, {"days_kept": 6}, {"lead": 0.2}):
            with self.subTest(case):
                self.assertEqual(moved_to(**case), [])


class SwitchTests(unittest.TestCase):
    """`vps.switch` against a fake ssh: the order of its steps, and that a failure never starts the new coin."""

    def switch(self, fail: str = "", still_up: bool = False):
        sent = []

        def ssh(cmd, stdin=None, capture=False):
            sent.append(cmd)
            if fail and fail in cmd:
                raise subprocess.CalledProcessError(1, ["ssh", cmd])
            return mock.Mock(stdout="0\n" if "paper_ok" in cmd else "active\n" if still_up else "inactive\n")

        with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(io.StringIO()):
            root = Path(tmp)
            (root / "LIGHTER_ASTER_BOT").mkdir()
            toml = root / "LIGHTER_ASTER_BOT" / "bot.toml"
            toml.write_text((ROOT / "LIGHTER_ASTER_BOT" / "bot.toml").read_text(encoding="utf-8"), encoding="utf-8")
            env = {"VPS_HOST": "root@host"}
            with mock.patch.multiple(vps, ssh=ssh, ROOT=root, ENV_FILE=root / "vps.env", ENV=env, LIVE_MARKET="CASHCAT-LH",
                                     paper_trade=lambda market: sent.append(f"paper {market}")):
                try:
                    vps.switch("STRK")
                    error = None
                except (subprocess.CalledProcessError, SystemExit) as e:
                    error = e
                saved = (root / "vps.env").read_text() if (root / "vps.env").exists() else None
            steps = [name for cmd in sent for name, mark in (
                ("paper", "paper STRK-LH"),
                ("config", "/bot.toml"), ("stop", "systemctl stop xemm-live"), ("close", "close --market CASHCAT-LH --i-understand-live"),
                ("leverage", "probe set-leverage --market STRK --i-understand-live"), ("start", "systemctl start xemm-live"),
                ("recorded", "--always CASHCAT,HYPE,STRK")) if mark in cmd]
            unit = next((cmd for cmd in sent if "systemctl start xemm-live" in cmd), "")
            return steps, saved, error, unit, toml.read_text(encoding="utf-8")

    def test_it_stops_closes_sets_1x_then_starts_on_the_new_coin(self) -> None:
        steps, saved, error, unit, toml = self.switch()
        self.assertIsNone(error)
        self.assertEqual(steps, ["paper", "config", "stop", "leverage", "close", "recorded", "start"])
        self.assertEqual(saved, "VPS_HOST=root@host\nLIVE_MARKET=STRK-LH\n")
        self.assertIn("run --market STRK-LH --mode live", unit)
        self.assertEqual(toml.count('market_id = "STRK-LH"'), 1)

    def test_a_failure_never_trades_the_new_coin(self) -> None:
        # A coin refused before the close: the bot goes back on the old one.
        for fail, steps in (("systemctl stop", ["paper", "config", "stop"]), ("close --market", ["paper", "config", "stop", "leverage", "close"]),
                            ("set-leverage", ["paper", "config", "stop", "leverage", "start"])):
            with self.subTest(fail):
                done, saved, error, *_ = self.switch(fail)
                self.assertEqual((done, saved), (steps, None))
                self.assertIsNotNone(error)
                self.assertNotIn("STRK-LH", self.switch(fail)[3])
        done, saved, error, *_ = self.switch(still_up=True)
        self.assertEqual((done, saved), (["paper", "config", "stop"], None), "a bot still up: nothing closed")
        self.assertIsInstance(error, SystemExit)

    def test_only_a_complete_paper_trade_without_error_opens_the_live_bot(self) -> None:
        def run(log):
            sent = []

            def ssh(cmd, stdin=None, capture=False):
                sent.append(cmd)
                if stdin:  # The bot refuses two different Hyperliquid fees.
                    self.assertEqual(set(re.findall(r"^hyperliquid_taker_fee_bps.*", stdin.decode(), re.M)), {'hyperliquid_taker_fee_bps = "0"'})
                return mock.Mock(stdout=log)

            with mock.patch.multiple(vps, ssh=ssh), mock.patch.object(vps.time, "sleep"), contextlib.redirect_stdout(io.StringIO()):
                try:
                    vps.paper_trade("XTEN-LH", minutes=1)
                except SystemExit:
                    pass
            self.assertIn("systemctl stop xemm-paper", sent[-1])
            return any(">> " in cmd and "paper_ok" in cmd for cmd in sent)

        self.assertTrue(run("INFO trade report count=1\nactive\n"))
        for log in ("active\n", "ERROR arb execution failed\nINFO trade report count=1\nactive\n", "inactive\n"):
            with self.subTest(log):
                self.assertFalse(run(log))

    def test_live_start_refuses_what_made_no_paper_trade(self) -> None:
        sent = []
        with mock.patch.multiple(vps, ssh=lambda cmd, **_: sent.append(cmd) or mock.Mock(stdout="3\n")), self.assertRaises(SystemExit):
            vps.live("start")
        self.assertEqual(len(sent), 1, "nothing started")


if __name__ == "__main__":
    unittest.main()
