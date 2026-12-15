"""Verify official Actions provenance and exact attempt intake."""

import json
from pathlib import Path
import unittest

from github_request import REPOSITORY, fetch
from plan import CATALOG_PATH, ContractError, read_json
from request import CONFIG_PATH, create_request

DRIVER = "a" * 40
RUN_ID = "789"


class ArtifactIntakeTest(unittest.TestCase):
    def setUp(self):
        self.run = {
            "id": int(RUN_ID), "path": ".github/workflows/product-e2e.yml", "head_branch": "main",
            "event": "workflow_dispatch", "head_repository": {"full_name": REPOSITORY},
            "repository": {"full_name": REPOSITORY}, "conclusion": "success", "status": "completed",
            "head_sha": DRIVER, "run_attempt": 2,
        }
        self.manifest = self.plan(trigger="manual", request_id=RUN_ID, environment="op-e2e", test_config="api")
        self.artifact = {"name": f"product-e2e-plan-{RUN_ID}-1", "expired": False, "size_in_bytes": 200,
                         "workflow_run": {"id": int(RUN_ID), "head_sha": DRIVER}}
        self.downloads = 0
        self.jobs = [{"name": "plan", "head_sha": DRIVER, "run_id": int(RUN_ID),
                      "status": "completed", "conclusion": "success"}]

    def plan(self, **fields):
        return create_request(read_json(CATALOG_PATH), read_json(CONFIG_PATH), driver_sha=DRIVER, **fields)

    def call_github(self, *args):
        if args[0] == "api":
            if "/attempts/1/jobs?" in args[1]:
                return json.dumps({"jobs": self.jobs}).encode()
            if "/artifacts?" in args[1]:
                return json.dumps({"artifacts": [self.artifact]}).encode()
            return json.dumps(self.run).encode()
        self.assertEqual(("run", "download", RUN_ID, "--repo", REPOSITORY, "--name", self.artifact["name"]), args[:7])
        self.downloads += 1
        (Path(args[-1]) / "product-e2e-plan.json").write_text(json.dumps(self.manifest), encoding="utf-8")
        return b""

    def test_official_attempt(self):
        self.assertEqual(self.manifest, fetch("test", RUN_ID, self.call_github))
        self.assertEqual(1, self.downloads)

    def test_fork_or_wrong_workflow_never_fetches(self):
        for changes in ({"head_repository": {"full_name": "fork/tapstate"}},
                        {"path": ".github/workflows/unrelated.yml"}):
            with self.subTest(changes=changes):
                self.run = self.run | changes
                with self.assertRaisesRegex(ContractError, "untrusted_workflow_run"):
                    fetch("test", RUN_ID, self.call_github)
        self.assertEqual(0, self.downloads)

    def test_later_artifact_is_not_a_substitute_for_the_original_plan(self):
        self.artifact["name"] = f"product-e2e-plan-{RUN_ID}-2"
        with self.assertRaisesRegex(ContractError, "missing_or_ambiguous_workflow_artifact"):
            fetch("test", RUN_ID, self.call_github)
        self.assertEqual(0, self.downloads)

    def test_wrong_driver_or_artifact_source_is_rejected(self):
        self.manifest["driver_sha"] = "b" * 40
        with self.assertRaisesRegex(ContractError, "artifact_driver_revision_mismatch"):
            fetch("test", RUN_ID, self.call_github)
        self.artifact["workflow_run"]["id"] = int(RUN_ID) + 1
        with self.assertRaisesRegex(ContractError, "artifact_source_mismatch"):
            fetch("test", RUN_ID, self.call_github)

    def test_original_plan_job_must_be_verified_even_when_run_succeeded(self):
        self.jobs = []
        with self.assertRaisesRegex(ContractError, "test_plan_job_unverified"):
            fetch("test", RUN_ID, self.call_github)
        self.assertEqual(0, self.downloads)

    def test_later_attempt_failure_preserves_the_verified_original_manual_request(self):
        self.run["conclusion"] = "failure"
        self.assertEqual(self.manifest, fetch("test", RUN_ID, self.call_github))

    def test_automatic_triggers_and_deployment_requests_are_rejected(self):
        for event in ("schedule", "workflow_run"):
            with self.subTest(event=event):
                self.run["event"] = event
                with self.assertRaisesRegex(ContractError, "untrusted_workflow_run"):
                    fetch("test", RUN_ID, self.call_github)
        with self.assertRaisesRegex(ContractError, "invalid_workflow_request"):
            fetch("deployment", RUN_ID, self.call_github)
        self.assertEqual(0, self.downloads)


if __name__ == "__main__":
    unittest.main()
