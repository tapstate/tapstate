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


    def test_reference_requires_all_repeats_and_records_its_identity(self):
        load = {"rate": 100, "measurement_seconds": 8, "workload_sha256": "fixture-workload"}
        samples = [{"elapsed_ms": n * 1000, "lag": {"records": 1}, "confirmed": {"records": 100 * n},
                    "business_committed": 100 * n, "scored": True} for n in range(9)]
        row = {"case_id": "copy.live.basic.standard", "case_version": 2, "code_sha": "fixture-main",
               "definition_sha256": "fixture-definition", "effective_load": load,
               "connector_sha256": "fixture-connector", "effective_input_rows": {"records": 10000},
               "status": "completed", "pressure_checks": [{"arm": "single", "status": "awaiting-reference"}],
               "pressure_windows": [{"phase": "measurement", "samples": samples, "rate": 100, "seconds": 8}]}
        report = {"identity": {"code_sha": "fixture-main"}, "environment": "fixture",
                  "manifest_sha256": "fixture-manifest", "results": [dict(row, repeat=i) for i in (1, 2, 3)]}
        limit, = pressure.propose(report)["limits"].values()
        self.assertEqual((1, 1000), (limit["lag_events_per_input"], limit["recovery_ms"]))
        self.assertEqual("fixture-main", limit["reference"]["code_sha"])
        self.assertEqual("passed", pressure.assess(row["pressure_windows"][0], load, limit)["status"])
        report["results"].pop()
        with self.assertRaisesRegex(ValueError, "Three complete repeats"):
            pressure.propose(report)
