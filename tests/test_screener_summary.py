import json
import tempfile
import unittest
from pathlib import Path

import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import screener_summary as s


class RealOrders(unittest.TestCase):
    def test_a_real_order_is_read_and_compared_leg_by_leg(self):
        leg = lambda usd, px, *times: {"fill": {"notional": usd, "vwap": px}, "fee_evidence": [{"event_time_ms": t} for t in times]}
        row = {"execution_id": "1000000000000-1-2", "economic_status": "confirmed", "direction": "BUY_LIGHTER_SELL_HYPERLIQUID",
               "aster_confirmation": leg("20.0", "100.2", 1_000_320, 1_000_330), "lighter_confirmation": leg("20.1", "100.4", 1_000_520)}
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "x.jsonl"
            path.write_text("\n".join(map(json.dumps, [{**row, "economic_status": "incomplete"}, row, {**row, "execution_id": "5-1-2"}])))
            orders = s.real_orders(path, 1_000_000)
        self.assertEqual(orders, [(1_000_000, True, 20.0, [330, 520], [100.2, 100.4])])
        # Bought 20 bps dearer than the replay at its delays, sold as it; exact at the order's own.
        model, own = s.fill_errors(orders * 2, [[[100.0, 100.4], [100.2, 100.4]], [[None, 1], [1, 1]]])
        self.assertEqual([[round(x, 6) for x in e] for e in model + own], [[20.0, 0.0], [0.0, 0.0]])


if __name__ == "__main__":
    unittest.main()
