import copy
from contextlib import redirect_stderr, redirect_stdout
import hashlib
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import baseline_candidate as verifier


ENV = "ubuntu-24.04-x64-op"
SHA = "a" * 40
DATA = "b" * 40
HEAD = "c" * 40
PUBLIC = "d" * 40
ISSUE = "https://github.com/tapstate/tapstate/issues/71"


class BaselineCandidateTest(unittest.TestCase):
    def test_duplicate_is_keyed_by_issue_and_main_revision(self):
        pr = {"body": f"Performance issue: {ISSUE}\nPerformance main SHA: {SHA}", "state": "open"}
        self.assertIsNone(verifier.duplicate_request([pr], ISSUE, HEAD))
        self.assertIs(pr, verifier.duplicate_request([pr], ISSUE, SHA))
        with self.assertRaisesRegex(ValueError, "Several baseline PRs"):
            verifier.duplicate_request([pr, pr], ISSUE, SHA)

    def test_readback_checks_two_commits_and_detects_a_concurrent_publication(self):
        candidate = {"id": "pipeline", "version": "v2", "environment": ENV, "code_sha": SHA}
        payload = json.dumps(candidate).encode()
        path = f"baselines/{ENV}/v2/baseline.json"
        record = dict(id="pipeline", environment=ENV, code_sha=SHA, commit=DATA, path=path,
                      sha256=hashlib.sha256(payload).hexdigest())
        initial = {"schema_version": 1, "active": {ENV: "v1"}, "versions": {"v1": {"id": "pipeline"}}}
        published = copy.deepcopy(initial)
        published["active"][ENV] = "v2"
        published["versions"]["v2"] = record
        pr = {"number": 41, "head": {"sha": HEAD}}
        refs = {
            f"contents/{path}?ref={DATA}": payload,
            f"contents/{path}?ref={HEAD}": payload,
            f"contents/{verifier.INDEX}?ref={PUBLIC}": json.dumps(initial).encode(),
            f"contents/{verifier.INDEX}?ref={HEAD}": json.dumps(published).encode(),
            f"compare/{DATA}...{HEAD}": {"status": "ahead"},
            "git/ref/heads/main": {"object": {"sha": PUBLIC}},
            "pulls/41": pr,
        }

        def github(_, path, **kwargs):
            return refs[path]

        with patch.object(verifier, "github", github):
            self.assertEqual(record, verifier.readback(candidate, payload, pr, DATA,
                                                      {"release_record_commit": PUBLIC}, []))
            refs["git/ref/heads/main"]["object"]["sha"] = "f" * 40
            with self.assertRaisesRegex(ValueError, "moved during verification"):
                verifier.readback(candidate, payload, pr, DATA, {"release_record_commit": PUBLIC}, [])
            refs[f"contents/{path}?ref={DATA}"] = b"different"
            with self.assertRaisesRegex(ValueError, "different candidate bytes"):
                verifier.readback(candidate, payload, pr, DATA, {"release_record_commit": PUBLIC}, [])

    def test_selected_cases_are_bound_to_qualifying_main_samples(self):
        case_id = "copy.backlog.fixed-iud.standard"
        load = {"rows": 32}
        profile = dict(case_version=1, definition_sha256="e" * 64, connector_sha256="f" * 64,
                       mode="backlog-throughput", scale="formal", effective_load=load,
                       environment={"os": "Linux"}, environment_profile=ENV)
        runner = dict(cpu="CPU", runner_image="image", mongo_images=["mongo@sha256:fixture"])
        row = dict(**profile, case_id=case_id, code_sha=SHA, repeat=1, status="completed",
                   measurement_status="eligible", backlog_probe={"protocol": "mongo-backlog-pdk-ack-v1"},
                   backlog_completion={"status": "eligible", "completion_ms": 23, "clock_resolution_ms": 1})
        metric, value, binding = next(verifier.report.source_metrics(row))
        current = {"conditions": {**profile, "runner": runner},
                   "measurement": dict(run_id=98, attempt=1, code_sha=SHA, manifest_sha256="1" * 64,
                                       measured_on="2026-12-03"),
                   "arms": {"single": {"metrics": {metric: [dict(binding, availability="measured",
                       samples=[{"repeat": 1, "value": value,
                                 "evidence": f"baselines/{ENV}/v2/evidence/copy.json"}],
                       summary={"count": 1, "median": value, "min": value, "max": value, "range": 0})]}}}}
        first = copy.deepcopy(current)
        prior_case = {"case_id": case_id, "case_version": 1, "status": "completed", "first": "current",
                      "current": first}
        prior = {"id": "pipeline", "kind": "accepted", "schema_version": 2, "environment": ENV, "version": "v1",
                 "comparison_rules": {"version": 1, "cases": {}}, "memory_limits": {}, "cases": {case_id: prior_case}}
        candidate = {**prior, "version": "v2", "code_sha": SHA,
                     "cases": {case_id: {**prior_case, "first": first, "current": current}}}
        measurement = dict(environment=ENV, identity={"code_sha": SHA, "source_dirty": False},
                           github_attempt={"run_id": 98, "attempt": 1}, errors=[], selected_ids=[case_id], results=[row],
                           manifest_sha256="1" * 64, case_context={case_id: {"batch": 0}}, batch_evidence={"0": runner})
        source = {"sha": SHA, "run_id": 98, "attempt": 1, "cases": [case_id]}
        verifier.candidate_version(prior, candidate, measurement, source)
        group = current["arms"]["single"]["metrics"][metric][0]
        measurement["results"].append({**row, "repeat": 2})
        with self.assertRaisesRegex(ValueError, "all eligible main repeats"):
            verifier.candidate_version(prior, candidate, measurement, source)
        group["samples"].append({**group["samples"][0], "repeat": 2})
        group["summary"]["count"] = 2
        verifier.candidate_version(prior, candidate, measurement, source)
        group["samples"][0]["value"] = value + 1
        with self.assertRaisesRegex(ValueError, "all eligible main repeats"):
            verifier.candidate_version(prior, candidate, measurement, source)

    def test_only_approved_selected_snapshot_budgets_can_be_rebound(self):
        case_id = "copy.snapshot.basic.wide"
        metric = "snapshot.rss_peak_bytes"
        original = {"budget_version": 1, "limit": 100, "scope": "OP process",
                    "source": "procfs process status", "unit": "B", "window_ref": "snapshot",
                    "conditions": {"effective_input_rows": {"records": 10}}}
        prior = {"memory_limits": {case_id: {"single": {metric: [original]}},
                                   "other": {"single": {metric: [original]}}}}
        measured = {"case_context": {case_id: {"phase": "snapshot"}}}
        new = {**original, "conditions": {"effective_input_rows": {"records": 20}},
               "limit": 150, "budget_version": 2}
        update = {"case_id": case_id, "arm": "single", "budget": new}
        source = {"cases": [case_id]}
        self.assertEqual(prior["memory_limits"], verifier.memory_limits_for(prior, measured, source))
        approved = {**source, "approved_snapshot_memory_limits": [update]}
        result = verifier.memory_limits_for(prior, measured, approved)
        self.assertEqual([new], result[case_id]["single"][metric])
        self.assertEqual([original], result["other"]["single"][metric])
        self.assertEqual([original], prior["memory_limits"][case_id]["single"][metric])
        invalid_budgets = (
            {**new, "conditions": original["conditions"]},
            {**new, "budget_version": 3},
            *({**new, field: "changed"} for field in ("scope", "source", "unit", "window_ref")),
        )
        for bad in ([{**update, "case_id": "other"}], [{**update, "arm": "unmeasured"}],
                    [update, update], *([{**update, "budget": budget}] for budget in invalid_budgets)):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "memory rebind"):
                verifier.memory_limits_for(prior, measured, {**source, "approved_snapshot_memory_limits": bad})
        with self.assertRaisesRegex(ValueError, "selected Snapshot arm"):
            verifier.memory_limits_for(prior, {"case_context": {case_id: {"phase": "cdc"}}}, approved)

    def test_calibration_cli_accepts_only_a_successful_report_attempt(self):
        calibration = {"github_attempt": {"run_id": 97, "attempt": 1}, "errors": []}
        raw = json.dumps(calibration).encode()
        source = {"sha": SHA, "issue": ISSUE, "approved_snapshot_memory_limits": [{}], "cases": [],
                  "snapshot_memory_calibration": {**calibration["github_attempt"],
                                                  "sha256": hashlib.sha256(raw).hexdigest()}}
        with tempfile.TemporaryDirectory() as directory:
            source_path, measured_path, candidate_path, calibration_path = (
                Path(directory) / name for name in ("source.json", "measurement.json", "candidate.json", "calibration.json"))
            source_path.write_text(json.dumps(source))
            measured_path.write_text("{}")
            candidate_path.write_text('{"version": "v2"}')
            calibration_path.write_bytes(raw)
            args = ["baseline_candidate.py", str(source_path), str(measured_path), str(candidate_path),
                    "--calibration-report", str(calibration_path)]
            run = {"head_branch": "main", "head_sha": SHA, "run_attempt": 1, "status": "completed",
                   "event": "workflow_dispatch", "path": ".github/workflows/pipeline-performance.yml"}
            with (patch.object(sys, "argv", args),
                  patch.object(verifier, "verify", return_value={"previous": {}, "receipt": {}}),
                  patch.object(verifier, "github") as github,
                  patch.object(verifier, "candidate_version") as verify_candidate,
                  redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()) as error):
                for conclusion in ("failure", "cancelled"):
                    with self.subTest(conclusion=conclusion):
                        github.return_value = {**run, "conclusion": conclusion}
                        self.assertEqual(1, verifier.main())
                        verify_candidate.assert_not_called()
                self.assertIn("standalone main run", error.getvalue())
                github.return_value = {**run, "conclusion": "success"}
                self.assertEqual(0, verifier.main())
                self.assertEqual(calibration, verify_candidate.call_args.kwargs["calibration"])

    def test_memory_calibration_requires_two_clean_sets_and_the_combined_peak(self):
        case_id = "copy.snapshot.basic.wide"
        mib = 1024 ** 2
        budget = {"limit": 121 * mib}
        source = {"approved_snapshot_memory_limits": [{"case_id": case_id, "arm": "single", "budget": budget}]}
        candidate = {"cases": {case_id: {"current": {}}}}
        rows = [{"case_id": case_id, "status": "completed", "repeat": i, "peak": 99 * mib}
                for i in range(1, 4)]
        measurement = {"identity": {}, "environment": ENV, "github_attempt": {"run_id": 98, "attempt": 1},
                       "case_context": {case_id: {"batch": 0}}, "batch_evidence": {"0": {}}, "results": rows}
        calibration = {**measurement, "github_attempt": {"run_id": 97, "attempt": 1}, "errors": [],
                       "results": [*rows[:2], {**rows[2], "peak": 100 * mib + 1}]}
        with (patch.object(verifier.report, "snapshot_qualified", return_value=True),
              patch.object(verifier.report, "matches_snapshot_tier", return_value=True),
              patch.object(verifier.report, "metric_binding_matches", return_value=True),
              patch.object(verifier.report, "source_metrics", side_effect=lambda row: [
                  ("snapshot.rss_peak_bytes", row["peak"], {}) for _ in range(row.get("samples", 1))
              ])):
            verifier.check_memory_calibration(candidate, measurement, source, calibration)
            for invalid in ({**calibration, "errors": [{"reason": "batch summary binding mismatch"}]},
                            {**calibration, "github_attempt": measurement["github_attempt"]},
                            {**calibration, "workflow": {"cdc_pacing_trace": True}}):
                with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "independent uninstrumented"):
                    verifier.check_memory_calibration(candidate, measurement, source, invalid)
            for incomplete in (rows[:2], [rows[0], rows[1], {**rows[2], "repeat": 4}]):
                with self.subTest(incomplete=incomplete), self.assertRaisesRegex(ValueError, "three repeats"):
                    verifier.check_memory_calibration(candidate, measurement, source,
                                                      {**calibration, "results": incomplete})
            for samples in (0, 2):
                with self.subTest(samples=samples), self.assertRaisesRegex(ValueError, "matching Snapshot RSS"):
                    verifier.check_memory_calibration(candidate, measurement, source, {**calibration, "results": [
                        {**row, "samples": samples} for row in calibration["results"]
                    ]})
            budget["limit"] = 120 * mib
            with self.assertRaisesRegex(ValueError, "rounded up to MiB"):
                verifier.check_memory_calibration(candidate, measurement, source, calibration)

    def test_index_must_preserve_other_publications(self):
        previous = {"active": {ENV: "old", "other": "v1"}, "versions": {"old": {}, "v1": {}}}
        proposed = copy.deepcopy(previous)
        entry = {"environment": ENV, "commit": DATA}
        proposed["active"].update({ENV: "new", "other": "new"})
        proposed["versions"]["new"] = entry
        with self.assertRaisesRegex(ValueError, "another environment"):
            verifier.next_index(previous, proposed, "new", entry)


if __name__ == "__main__":
    unittest.main()
