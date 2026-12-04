from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import pressure


class FixedPressureTest(unittest.TestCase):
    def assess(self, lags, *, count=800, threshold=8, recovery=3000):
        samples = [{"elapsed_ms": n * 1000, "lag": {"left": lag, "right": 0},
                    "confirmed": {"left": n, "right": n}, "business_committed": n * count // 8,
                    "scored": True} for n, lag in enumerate(lags)]
        return pressure.assess({"rate": 100, "seconds": 8, "samples": samples},
                               {"rate": 100, "measurement_seconds": 8},
                               {"lag_events_per_input": threshold, "recovery_ms": recovery, "reference": {}})

    def test_single_input_remains_behind_while_others_keep_up(self):
        self.assertEqual("regression", self.assess([0, 0, 3, 9, 10, 12, 15, 14, 16])["status"])

    def test_handover_between_lagging_tables_is_two_recoveries(self):
        samples = [{"elapsed_ms": i * 1000, "lag": {"left": left, "right": right}}
                   for i, (left, right) in enumerate([(9, 0), (9, 0), (0, 9), (0, 9), (0, 0)])]
        self.assertEqual((2000, False), pressure.excursions(samples, 8))

    def test_transient_spike_and_unresolved_final_spike(self):
        self.assertEqual("passed", self.assess([0, 0, 9, 12, 0, 0, 0, 0, 0])["status"])
        self.assertEqual("unresolved-at-end", self.assess([0, 0, 0, 0, 0, 0, 0, 10, 12])["status"])

    def test_source_shortfall_and_missing_time_cannot_pass(self):
        self.assertEqual("insufficient-source-load", self.assess([0] * 9, count=700)["status"])
        self.assertEqual("incomplete-window", self.assess([0] * 3)["status"])
