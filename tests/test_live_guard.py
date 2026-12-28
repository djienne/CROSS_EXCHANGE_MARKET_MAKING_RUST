"""The live unit's start and stop checks (vps.live_guard), run in sh with the server's commands faked."""
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import vps

SH = shutil.which("sh") or r"C:\Program Files\Git\bin\sh.exe"


class LiveGuard(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.home = Path(folder.name)
        bot = self.home / "xemm" / "LIGHTER_ASTER_BOT"
        for name in ("target/release/lighter_aster_bot", "signers/x-linux-amd64.so", "runs/paper_ok"):
            (bot / name).parent.mkdir(parents=True, exist_ok=True)
            (bot / name).write_text(name)
        self.binary = bot / "target/release/lighter_aster_bot"
        (self.home / "guard").write_text(vps.live_guard().replace("HOME=/root", f"HOME='{self.home.as_posix()}'"), newline="\n")
        proof = self.sh(vps.fingerprint("XTEN-LH").replace("~", self.home.as_posix())).stdout
        (bot / "runs/paper_ok").write_text(proof, newline="\n")

    def sh(self, script, synced="yes", offset="-52us", system="running"):
        fakes = f"""timedatectl() {{ if [ "$1" = show ]; then echo {synced}; else echo '       Offset: {offset}'; fi; }}
systemctl() {{ if [ "$1" = is-system-running ]; then echo {system}; else echo "$@"; fi; }}
sleep() {{ :; }}
"""
        return subprocess.run([SH, "-c", fakes + script], capture_output=True, text=True, env=os.environ)

    def guard(self, *args, **world):
        return self.sh(f"set -- {' '.join(args)}\n. '{(self.home / 'guard').as_posix()}'", **world)

    def test_starts_only_a_proven_coin_and_binary_with_a_right_clock(self):
        self.assertEqual(self.guard("start", "XTEN-LH").returncode, 0)
        self.assertEqual(self.guard("start", "XTEN-LH", offset="+3.21ms").returncode, 0)
        for world in ({"synced": "no"}, {"offset": "+1.234567s"}, {"offset": "-120.5ms"}, {"offset": "+10.1ms"}):
            self.assertIn("refused: the clock", self.guard("start", "XTEN-LH", **world).stdout, world)
        self.assertIn("refused: no paper trade", self.guard("start", "STRK-LH").stdout)
        self.binary.write_text("another build")
        refused = self.guard("start", "XTEN-LH")
        self.assertEqual((refused.returncode, "no paper trade" in refused.stdout), (1, True))

    def test_only_a_shutdown_keeps_the_start_at_boot(self):
        self.assertEqual(self.guard("stopped", "xemm-live.service", system="stopping").stdout, "")
        for system in ("running", "degraded", "''"):
            self.assertEqual(self.guard("stopped", "xemm-live.service", system=system).stdout, "disable -q xemm-live.service\n")


if __name__ == "__main__":
    unittest.main()
