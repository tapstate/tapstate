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
        self.artifact = {"name": f"product-e2e-plan-{RUN_ID}-2", "expired": False, "size_in_bytes": 200}
        self.downloads = 0
        self.jobs = []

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

    def test_wrong_attempt_or_driver_is_rejected(self):
        self.artifact["name"] = f"product-e2e-plan-{RUN_ID}-1"
        with self.assertRaisesRegex(ContractError, "test_plan_job_unverified"):
            fetch("test", RUN_ID, self.call_github)
        self.assertEqual(0, self.downloads)
        self.artifact["name"] = f"product-e2e-plan-{RUN_ID}-2"
        self.manifest["driver_sha"] = "b" * 40
        with self.assertRaisesRegex(ContractError, "artifact_driver_revision_mismatch"):
            fetch("test", RUN_ID, self.call_github)

    def test_runner_failure_does_not_prevent_intake_of_the_verified_plan(self):
        self.run["conclusion"] = "failure"
        self.artifact["name"] = f"product-e2e-plan-{RUN_ID}-1"
        with self.assertRaisesRegex(ContractError, "test_plan_job_unverified"):
            fetch("test", RUN_ID, self.call_github)
        self.jobs = [{"name": "cloud-runner", "head_sha": DRIVER, "run_id": int(RUN_ID),
                      "status": "completed", "conclusion": "success"}]
        with self.assertRaisesRegex(ContractError, "test_plan_job_unverified"):
            fetch("test", RUN_ID, self.call_github)
        self.jobs.append(self.jobs[0] | {"name": "plan"})
        self.assertEqual(self.manifest, fetch("test", RUN_ID, self.call_github))

    def test_daily_manifest_uses_original_beijing_slot(self):
        self.run |= {"event": "schedule", "created_at": "2026-12-13T17:10:00Z"}
        self.manifest = self.plan(trigger="daily", day="2026-12-14")
        self.assertEqual(self.manifest, fetch("test", RUN_ID, self.call_github))
        self.manifest = self.plan(trigger="daily", day="2026-12-15")
        with self.assertRaisesRegex(ContractError, "artifact_daily_slot_mismatch"):
            fetch("test", RUN_ID, self.call_github)


if __name__ == "__main__":
    unittest.main()
