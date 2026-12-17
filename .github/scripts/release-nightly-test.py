"""Exercise the release gate with GitHub Actions API fixtures."""

import os
import runpy
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch


SCRIPT = runpy.run_path(str(Path(__file__).with_name("release-nightly.py")))
NightlyGate = SCRIPT["NightlyGate"]
SHA = "a" * 40
OTHER_SHA = "b" * 40
WORKFLOW_PATH = ".github/workflows/nightly-test.yml"


class ReleaseRoutingTest(unittest.TestCase):
    def test_maintenance_keeps_the_gate_for_the_pinned_web_and_version(self):
        main = SCRIPT["main"]
        gate = Mock()
        legacy = Mock(return_value=gate)
        suites = Mock()
        with (
            patch.object(sys, "argv", ["release-nightly.py", SHA, "main"]),
            patch.dict(os.environ, {
                "GITHUB_REPOSITORY": "tapstate/tapstate",
                "GITHUB_STEP_SUMMARY": "/unused",
                "MAINTENANCE_TAG": "v0.9.1",
                "WEB_SHA": OTHER_SHA,
                "RELEASE_VERSION": "0.9.2",
            }),
            patch.dict(main.__globals__, {
                "NightlyGate": legacy,
                "split_source": lambda *_: True,
                "require_suites": suites,
            }),
        ):
            main()
        legacy.assert_called_once_with("tapstate/tapstate", "main", SHA, Path("/unused"), maintenance={
            "maintenance-tag": "v0.9.1",
            "maintenance-web-sha": OTHER_SHA,
            "maintenance-version": "0.9.2",
        })
        gate.require.assert_called_once_with()
        suites.assert_not_called()


class NightlyGateTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.summary = Path(directory.name) / "summary"
        self.gate = NightlyGate("tapstate/tapstate", "main", SHA, self.summary)
        self.runs = []
        self.jobs = {}
        self.api = {}
        globals_ = NightlyGate.require.__globals__
        patches = {
            "run_pages": self.read_pages,
            "read_json": self.read_api,
            "gh_api": lambda *_: "jobs:\n" + "".join(f"  {job}:\n" for job in SCRIPT["LEGACY_FULL_JOBS"]),
        }
        mocked = patch.dict(globals_, patches)
        mocked.start()
        self.addCleanup(mocked.stop)

    def read_pages(self, endpoint, key):
        if key == "workflow_runs":
            self.assertEqual(endpoint, f"{self.gate.workflow}/runs")
            return self.runs
        return self.jobs[endpoint]

    def read_api(self, endpoint, *options):
        return self.api[(endpoint, options)]

    def run_record(self, run_id=1, status="completed", conclusion="success", **overrides):
        return {
            "id": run_id, "status": status, "conclusion": conclusion, "run_attempt": 1,
            "event": "workflow_dispatch", "head_branch": "main", "head_sha": OTHER_SHA,
            "display_title": f"Full Nightly Test @ {SHA}", "path": WORKFLOW_PATH,
            "html_url": f"https://github.com/tapstate/tapstate/actions/runs/{run_id}",
            **overrides,
        }

    def set_jobs(self, run_id, names):
        self.jobs[f"{self.gate.runs}/{run_id}/attempts/1/jobs"] = [
            {"name": name, "conclusion": "success"} for name in names
        ]

    def test_reuses_passed_run_for_the_tested_sha_even_if_dispatch_head_differs(self):
        self.runs = [self.run_record(2, conclusion="failure"), self.run_record()]
        self.set_jobs(1, ["verify-full-nightly"])
        self.gate.require()
        self.assertIn("Reused Nightly Test", self.summary.read_text())

    def test_maintenance_requires_the_same_web_revision_and_version(self):
        self.gate = NightlyGate("tapstate/tapstate", "main", SHA, self.summary, maintenance={
            "maintenance-tag": "v0.9.1",
            "maintenance-web-sha": OTHER_SHA,
            "maintenance-version": "0.9.2",
        })
        self.runs = [
            self.run_record(1, display_title=f"Full Nightly Test @ {SHA}"),
            self.run_record(2, display_title=f"Full Nightly Test @ {SHA} / {OTHER_SHA} / 0.9.1"),
            self.run_record(3, display_title=f"Full Nightly Test @ {SHA} / {SHA} / 0.9.2"),
            self.run_record(4, display_title=f"Full Nightly Test @ {SHA} / {OTHER_SHA} / 0.9.2"),
        ]
        self.assertEqual([4], [run["id"] for run, _, _ in self.gate.matching_runs()])
        self.set_jobs(4, ["verify-full-nightly"])
        self.gate.require()
        self.assertIn("/actions/runs/4", self.summary.read_text())

    def test_waits_for_an_active_full_run_without_dispatch(self):
        self.runs = [self.run_record(status="queued", conclusion=None)]
        self.api[(f"{self.gate.runs}/1", ())] = self.run_record()
        self.set_jobs(1, ["verify-full-nightly"])
        self.gate.require()
        self.assertIn("Waiting for Nightly Test", self.summary.read_text())
        self.assertIn("Passed Nightly Test", self.summary.read_text())

    def stage_dispatch(self, result):
        self.api[(
            f"{self.gate.workflow}/dispatches",
            ("-X", "POST", "-H", "X-GitHub-Api-Version: 2026-03-10",
             "-f", "ref=main", "-f", f"inputs[source-sha]={SHA}"),
        )] = {"workflow_run_id": result["id"], "html_url": result["html_url"]}
        self.api[(f"{self.gate.runs}/{result['id']}", ())] = result

    def test_partial_manual_and_wrong_sha_runs_do_not_prevent_a_full_dispatch(self):
        self.runs = [
            self.run_record(2, head_sha=SHA, display_title="Nightly Test"),
            self.run_record(3, display_title=f"Full Nightly Test @ {OTHER_SHA}"),
            self.run_record(4, head_branch="ws/other"),
        ]
        self.jobs[f"{self.gate.runs}/2/attempts/1/jobs"] = [
            {"name": "prepare", "conclusion": "skipped"}
        ]
        self.stage_dispatch(self.run_record())
        self.set_jobs(1, ["verify-full-nightly"])
        self.gate.require()
        self.assertIn("Dispatched Nightly Test", self.summary.read_text())

    def test_dispatched_run_failure_blocks_release(self):
        self.stage_dispatch(self.run_record(conclusion="cancelled"))
        with self.assertRaisesRegex(RuntimeError, "ended with cancelled"):
            self.gate.require()

    def test_waits_for_default_dispatch_title_to_be_replaced_and_run_to_finish(self):
        provisional = self.run_record(status="queued", conclusion=None, display_title="Nightly Test")
        registered = self.run_record(status="in_progress", conclusion=None)
        self.stage_dispatch(provisional)
        self.set_jobs(1, ["verify-full-nightly"])
        observed = iter([provisional, provisional, registered, self.run_record()])

        def read_api(endpoint, *options):
            if endpoint == f"{self.gate.runs}/1":
                return next(observed)
            return self.read_api(endpoint, *options)

        with (
            patch.dict(NightlyGate.require.__globals__, {"read_json": read_api}),
            patch.object(self.gate, "dispatch", wraps=self.gate.dispatch) as dispatch,
            patch("time.sleep"),
        ):
            self.gate.require()
        dispatch.assert_called_once_with()
        self.assertIn("Passed Nightly Test", self.summary.read_text())

    def test_dispatched_run_with_wrong_sha_cannot_pass(self):
        self.stage_dispatch(self.run_record(display_title=f"Full Nightly Test @ {OTHER_SHA}"))
        with patch("time.sleep") as sleep, self.assertRaisesRegex(RuntimeError, "identity does not match"):
            self.gate.require()
        sleep.assert_not_called()

    def test_default_dispatch_title_cannot_pass_if_registration_never_finishes(self):
        self.stage_dispatch(self.run_record(status="queued", conclusion=None, display_title="Nightly Test"))
        with patch("time.monotonic", side_effect=[0, 1, 30]):
            with self.assertRaisesRegex(RuntimeError, "identity does not match"):
                self.gate.require()

    def test_first_attempt_failure_blocks_release_despite_a_green_rerun(self):
        self.runs = [self.run_record(run_attempt=2)]
        self.api[(f"{self.gate.runs}/1/attempts/1", ())] = self.run_record(conclusion="failure")
        with self.assertRaisesRegex(RuntimeError, "No completed full Nightly Test passed"):
            self.gate.require()
        self.assertIn("Blocked by failure", self.summary.read_text())

    def test_workflow_success_without_successful_full_suite_job_blocks_release(self):
        self.runs = [self.run_record()]
        self.set_jobs(1, ["prepare"])
        with self.assertRaisesRegex(RuntimeError, "No completed full Nightly Test passed"):
            self.gate.require()

    def test_legacy_schedule_requires_all_nightly_jobs_and_four_cli_builds(self):
        self.runs = [self.run_record(event="schedule", head_sha=SHA, display_title="Nightly Test")]
        names = SCRIPT["LEGACY_REQUIRED_RESULTS"]
        cli = [f"cli-native / cli-native ({index})" for index in range(4)]
        self.set_jobs(1, [*names, *cli[:3]])
        with self.assertRaisesRegex(RuntimeError, "No completed full Nightly Test passed"):
            self.gate.require()
        self.set_jobs(1, [*names, *cli])
        self.gate.require()
        self.assertIn("Reused Nightly Test", self.summary.read_text())

    def legacy_manual_jobs(self, step_conclusion):
        names = SCRIPT["LEGACY_REQUIRED_RESULTS"]
        cli = [f"cli-native / cli-native ({index})" for index in range(4)]
        return [
            *({"name": name, "conclusion": "success"} for name in [*names, *cli]),
            {
                "name": "real-connectors / connector-jars", "conclusion": "success",
                "steps": [{
                    "name": "Connector JDK compatible with its pinned Lombok",
                    "status": "completed", "conclusion": step_conclusion,
                }],
            },
        ]

    def test_reuses_a_full_legacy_manual_run_with_upstream_evidence(self):
        self.runs = [self.run_record(head_sha=SHA, display_title="Nightly Test")]
        self.jobs[f"{self.gate.runs}/1/attempts/1/jobs"] = self.legacy_manual_jobs("success")
        self.gate.require()
        self.assertIn("Reused Nightly Test", self.summary.read_text())

    def test_waits_for_queued_legacy_manual_run_to_show_its_profile(self):
        queued = self.run_record(status="queued", conclusion=None, head_sha=SHA, display_title="Nightly Test")
        self.runs = [queued]
        self.api[(f"{self.gate.runs}/1", ())] = {**queued, "status": "completed", "conclusion": "success"}
        finished = self.legacy_manual_jobs("success")
        with patch.object(self.gate, "attempt_jobs", side_effect=[[], finished, finished]):
            self.gate.require()
        self.assertIn("Waiting for Nightly Test", self.summary.read_text())
        self.assertIn("Passed Nightly Test", self.summary.read_text())

    def test_legacy_manual_release_connector_mode_does_not_qualify(self):
        self.runs = [self.run_record(2, head_sha=SHA, display_title="Nightly Test")]
        self.jobs[f"{self.gate.runs}/2/attempts/1/jobs"] = self.legacy_manual_jobs("skipped")
        self.stage_dispatch(self.run_record())
        self.set_jobs(1, ["verify-full-nightly"])
        self.gate.require()
        self.assertIn("Dispatched Nightly Test", self.summary.read_text())

    def test_wait_timeout_blocks_release(self):
        self.runs = [self.run_record(status="queued", conclusion=None)]
        with patch("time.monotonic", side_effect=[0, 345 * 60]):
            with self.assertRaisesRegex(RuntimeError, "Timed out"):
                self.gate.require()


if __name__ == "__main__":
    unittest.main()
