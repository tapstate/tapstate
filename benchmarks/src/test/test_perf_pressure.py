from copy import deepcopy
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
        self.assertEqual((1000, 2000, False), pressure.excursions(samples, 8))

    def test_transient_spike_and_unresolved_final_spike(self):
        recovered = self.assess([0, 0, 9, 12, 0, 0, 0, 0, 0])
        self.assertEqual("passed", recovered["status"])
        self.assertEqual(2000, recovered["longest_recovery_ms"])
        self.assertFalse(recovered["recovery_pending"])
        pending = self.assess([0, 0, 0, 0, 0, 0, 0, 10, 12])
        self.assertEqual("pending-observation", pending["status"])
        self.assertIsNone(pending["longest_recovery_ms"])
        self.assertTrue(pending["recovery_pending"])

    def test_recovery_at_deadline_and_open_breach_at_deadline(self):
        self.assertEqual("passed", self.assess([0, 0, 9, 9, 9, 0, 0, 0, 0])["status"])
        self.assertEqual("regression", self.assess([0, 0, 0, 0, 0, 9, 9, 9, 9])["status"])
        self.assertEqual("pending-observation", self.assess([0] * 8 + [9])["status"])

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
        entry = dict(load, scale="formal", case={"workload_spec": {"fixed_pressure": {},
                         "scenario": {"parameters": {}}}})
        traced = dict(row, source_pacing_trace=[])
        evidence, = pressure.checks(traced, entry, {pressure.key(row, row, "single"): limit}, "fixture")
        self.assertEqual(100, evidence["achieved_per_second"])
        self.assertFalse(evidence["reference_matched"])
        traced_report = {**report, "results": [dict(sample, source_pacing_trace=[]) for sample in report["results"]]}
        with self.assertRaisesRegex(ValueError, "diagnostic and cannot calibrate"):
            pressure.propose(traced_report)
        followup = deepcopy(report)
        followup["manifest_sha256"] = "follow-up"
        for extended in followup["results"]:
            extended["effective_load"] = dict(load, measurement_seconds=10, workload_sha256="extended")
            window = extended["pressure_windows"][0]
            window["seconds"] = 10
            window["samples"] = list(samples) + [
                dict(samples[-1], elapsed_ms=9000, business_committed=900, lag={"records": 10}),
                dict(samples[-1], elapsed_ms=10000, business_committed=1000)]
        merged = pressure.propose(report, [followup])["limits"]
        combined = merged[pressure.key(row, row, "single")]
        self.assertEqual(1, combined["lag_events_per_input"])
        self.assertEqual(2000, combined["recovery_ms"])
        self.assertEqual("follow-up", combined["reference"]["followups"][0]["manifest_sha256"])
        for extended in followup["results"]:
            extended["effective_input_rows"] = {"records": 999}
        with self.assertRaisesRegex(ValueError, "Unmatched follow-up conditions"):
            pressure.propose(report, [followup])
        # A censored final observation remains visible through the runner's execution status.
        samples[-1]["lag"]["records"] = 10
        pending = dict(row)
        pressure.evaluate(pending, entry, {pressure.key(row, row, "single"): limit}, "fixture")
        self.assertEqual("completed", pending["status"])
        self.assertEqual("pending-observation", pending["pressure_checks"][0]["status"])
        self.assertEqual(limit["recovery_ms"], pending["pressure_checks"][0]["recovery_limit_ms"])
        report["results"].pop()
        with self.assertRaisesRegex(ValueError, "Three complete repeats"):
            pressure.propose(report)


    def test_regression_and_missing_window_stay_visible_in_the_same_case(self):
        load = {"rate": 100, "measurement_seconds": 8, "workload_sha256": "fixture-workload"}
        samples = [{"elapsed_ms": n * 1000, "lag": {"records": 9}, "confirmed": {"records": 0},
                    "business_committed": 100 * n, "scored": True} for n in range(9)]
        case = {"id": "paired", "tags": ["paired-control"], "workload_spec": {"fixed_pressure": {},
                "scenario": {"parameters": {}}}}
        entry = dict(load, case=case, repeats=3, scale="formal")
        row = {"case_id": "paired", "case_version": 2, "definition_sha256": "definition",
               "effective_load": load, "connector_sha256": "connector", "effective_input_rows": {"records": 10000},
               "status": "completed"}
        windows = [{"phase": "measurement", "samples": samples, "rate": 100, "seconds": 8}]
        row["paired_arms"] = {"hot": dict(row, pressure_windows=windows), "uniform": dict(row)}
        limits = {pressure.key(row, arm, name): {
            "conditions": pressure.conditions(row, arm, "fixture"), "lag_events_per_input": 8,
            "recovery_ms": 3000, "reference": {}
        } for name, arm in row["paired_arms"].items()}

        row["paired_arms"]["uniform"]["pressure_windows"] = windows
        pressure.evaluate(row, entry, limits, "fixture")
        self.assertEqual("completed", row["status"])
        self.assertEqual(["regression", "regression"], [check["status"] for check in row["pressure_checks"]])
        self.assertTrue(all(check["recovery_pending"] for check in row["pressure_checks"]))

        row["paired_arms"]["uniform"].pop("pressure_windows")
        pressure.evaluate(row, entry, limits, "fixture")
        self.assertEqual("measurement-incomplete", row["status"])
        self.assertEqual("incomplete-window", row["reason"])
        row.pop("pressure_checks")
        pressure.evaluate(row, entry, limits, "fixture")
        cases = pressure.case_coverage([dict(row, repeat=i) for i in (1, 2, 3)], [entry])
        self.assertEqual({"reference_matched": True, "complete": False, "status": "regression",
                          "automatic_verdict": True}, cases["paired"])
        row.update(status="measurement-incomplete", last_stage="paired-operator", reason="uniform did not start")
        row["paired_arms"]["uniform"].update(status="failed")
        pressure.evaluate(row, entry, limits, "fixture")
        self.assertEqual("paired-operator", row["last_stage"])
        cases = pressure.case_coverage([dict(row, repeat=i) for i in (1, 2, 3)], [entry])
        self.assertEqual({"reference_matched": False, "complete": False, "status": "regression",
                          "automatic_verdict": True}, cases["paired"])
