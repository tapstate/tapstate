"""Verify official intake, canonical reports, safe check output and uncertain writes."""

import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest

from deployment import create_deployment, verification_request
from github_report import CHECK_NAME, publish
from github_request import REPOSITORY
from plan import CATALOG_PATH, ContractError, read_json
from request import CONFIG_PATH, create_request
from store import Store

SHA = "a" * 40
APP = 10
RECORD = {
    "environment": "op-e2e", "profile": "op", "deployment_id": "original", "generation": "first",
    "product_version": SHA, "image_digest": "sha256:" + "b" * 64,
    "components": {"backend": SHA}, "healthy": True,
}


class Transport:
    def __init__(self):
        self.checks = []
        self.writes = []
        self.lose_response = False

    def read(self, endpoint):
        return {"check_runs": self.checks}

    def write(self, endpoint, method, body):
        self.writes.append((endpoint, method, body))
        if method == "POST":
            check = body | {"id": 11, "app": {"id": APP}}
            self.checks.append(check)
        else:
            check = self.checks[0] | body
            self.checks[0] = check
        if self.lose_response:
            raise subprocess.TimeoutExpired(["gh"], 1)
        return check


class GithubReportTest(unittest.TestCase):
    def setUp(self):
        self.temporary = TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.store = Store(self.root / "state.sqlite")
        self.catalog, self.registry = read_json(CATALOG_PATH), read_json(CONFIG_PATH)
        self.plan = create_request(
            self.catalog, self.registry, trigger="manual", driver_sha=SHA, request_id="123",
            environment="op-e2e", test_config="api",
        )
        self.store.freeze(self.plan)
        self.transport = Transport()
        self.intakes = []

    def fetch(self, kind, run_id):
        self.intakes.append((kind, run_id))
        return self.plan

    def publish(self, **kwargs):
        return publish("test", "123", self.store, self.root / "reporter", APP,
                       transport=self.transport, fetch_request=kwargs.pop("fetch", self.fetch), **kwargs)

    def record(self, plan=None, status="passed", **changes):
        plan = plan or self.plan
        token = self.store.begin("op-e2e", plan["request_key"], "test")
        result = {
            "instance_id": "pipeline.full-cdc/op", "scenario": "pipeline.full-cdc", "profile": "op",
            "environment": "op-e2e", "status": status,
            "reason": "assertion_failed" if status == "failed" else "verified",
            "product_version": SHA, "image_digest": RECORD["image_digest"],
            "components": RECORD["components"], "deployment_sha256": "c" * 64, "evidence_sha256": "d" * 64,
        } | changes
        self.store.record("op-e2e", token, result)
        self.store.finish("op-e2e", token)

    def test_actual_observations_are_published_and_existing_same_app_check_is_updated(self):
        self.record(secret="do-not-export", arbitrary_url="https://private.example")
        first = self.publish()
        second = self.publish()
        self.assertEqual("success", first["conclusion"])
        self.assertEqual(first, second)
        self.assertEqual(["POST", "PATCH"], [item[1] for item in self.transport.writes])
        self.assertEqual([( "test", "123"), ("test", "123")], self.intakes)
        body = self.transport.writes[0][2]
        self.assertEqual(CHECK_NAME, body["name"])
        self.assertEqual("product-e2e:" + self.plan["plan_sha256"], body["external_id"])
        self.assertEqual(SHA, body["head_sha"])
        self.assertEqual("https://github.com/tapstate/tapstate/actions/runs/123", body["details_url"])
        self.assertNotIn("do-not-export", json.dumps(body))
        self.assertNotIn("private.example", json.dumps(body))
        self.assertNotIn("head_sha", self.transport.writes[1][2])

    def test_missing_and_incomplete_proof_cannot_turn_green(self):
        self.assertEqual("neutral", self.publish()["conclusion"])
        self.record(evidence_sha256=None)
        self.assertEqual("neutral", self.publish()["conclusion"])
        summary = self.transport.writes[-1][2]["output"]["summary"]
        self.assertIn("missing_evidence", summary)

    def test_business_assertion_failure_is_a_failed_check(self):
        self.record(status="failed")
        self.assertEqual("failure", self.publish()["conclusion"])

    def test_unknown_publication_is_discovered_before_an_update(self):
        self.record()
        self.transport.lose_response = True
        with self.assertRaises(subprocess.TimeoutExpired):
            self.publish()
        self.transport.lose_response = False
        self.assertEqual("success", self.publish()["conclusion"])
        self.assertEqual(["POST", "PATCH"], [item[1] for item in self.transport.writes])
        self.transport.checks.clear()
        with self.assertRaisesRegex(ContractError, "previous_check_publication_unconfirmed"):
            self.publish()
        self.assertEqual(2, len(self.transport.writes))

    def test_same_daily_slot_uses_canonical_plan_and_preserves_original_action_url(self):
        first = create_request(self.catalog, self.registry, trigger="daily", driver_sha=SHA,
                               main_sha=SHA, day="2026-12-14")
        self.store.freeze(first)
        self.plan = first
        self.publish()
        later = create_request(self.catalog, self.registry, trigger="daily", driver_sha="f" * 40,
                               main_sha="f" * 40, day="2026-12-14")
        publish("test", "124", self.store, self.root / "reporter", APP,
                transport=self.transport, fetch_request=lambda kind, run_id: later)
        self.assertEqual(["POST", "PATCH"], [entry[1] for entry in self.transport.writes])
        body = self.transport.writes[-1][2]
        self.assertEqual("product-e2e:" + first["plan_sha256"], body["external_id"])
        self.assertEqual("https://github.com/tapstate/tapstate/actions/runs/123", body["details_url"])

    def test_deployment_verification_uses_original_installed_record(self):
        deployment = create_deployment(self.registry, request_id="7", driver_sha=SHA,
                                       environment="op-e2e", product_version=SHA,
                                       verify_after=True, test_config="api")
        self.store.freeze(deployment)
        token = self.store.begin("op-e2e", deployment["request_key"], "deployment")
        self.store.install("op-e2e", token, RECORD)
        test = verification_request(deployment, RECORD, self.catalog, self.registry)
        self.store.freeze(test)
        self.record(test)
        result = publish("deployment", "7", self.store, self.root / "reporter", APP,
                         transport=self.transport, fetch_request=lambda kind, run_id: deployment)
        self.assertEqual("success", result["conclusion"])
        self.assertEqual(test["plan_sha256"], result["plan_sha256"])

    def test_untrusted_intake_or_conflicting_app_check_never_overwrites_another_app(self):
        def rejected(kind, run_id):
            raise ContractError("untrusted_workflow_run")
        with self.assertRaisesRegex(ContractError, "untrusted_workflow_run"):
            self.publish(fetch=rejected)
        self.assertEqual([], self.transport.writes)
        self.publish()
        self.transport.checks[0]["app"]["id"] = 999
        with self.assertRaisesRegex(ContractError, "previous_check_publication_unconfirmed"):
            self.publish()
        self.assertEqual(1, len(self.transport.writes))


class RunnerArtifact:
    def __init__(self, plan):
        self.plan = plan
        self.calls = []
        self.available = True
        self.network_error = False
        self.run = {
            "id": 123, "path": ".github/workflows/product-e2e.yml", "head_branch": "main",
            "event": "schedule" if plan["trigger"] == "daily" else "workflow_dispatch",
            "head_repository": {"full_name": REPOSITORY}, "repository": {"full_name": REPOSITORY},
            "head_sha": SHA, "run_attempt": 2, "status": "completed", "conclusion": "success",
        }
        self.job = {"name": "cloud-runner", "run_id": 123, "head_sha": SHA,
                    "run_attempt": 1, "status": "completed", "conclusion": "success"}
        self.value = {
            "execution_id": "123-1", "request_key": plan["request_key"], "plan_sha256": plan["plan_sha256"],
            "trigger": plan["trigger"], "selected": 2, "counts": {"passed": 2}, "passed": True,
            "runner_cleanup": "confirmed", "results": [], "secret": "private-runner-input",
        }
        for entry in plan["instances"]:
            if entry["environment"] != "cloud-runner":
                continue
            self.value["results"].append({
                **{key: entry[key] for key in ("instance_id", "scenario", "profile", "environment")},
                "status": "passed", "reason": "verified", "product_version": SHA,
                "image_digest": "sha256:" + "b" * 64, "deployment_sha256": "c" * 64,
                "evidence_sha256": "d" * 64,
                "components": {name: SHA for name in ("backend", "web", "console", "control-plane", "runtime")},
            })

    def __call__(self, *args):
        self.calls.append(args)
        if self.network_error:
            raise subprocess.TimeoutExpired(["gh"], 1)
        if args[0] == "api":
            if "/attempts/1/jobs?" in args[1]:
                return json.dumps({"jobs": [self.job], "total_count": 1}).encode()
            if "/artifacts?" in args[1]:
                artifact = {"name": "product-e2e-runner-cloud-123-1", "expired": False, "size_in_bytes": 1024,
                            "workflow_run": {"id": 123, "head_sha": SHA}}
                return json.dumps({"artifacts": [artifact] if self.available else []}).encode()
            return json.dumps(self.run).encode()
        assert args[:7] == ("run", "download", "123", "--repo", REPOSITORY,
                            "--name", "product-e2e-runner-cloud-123-1")
        (Path(args[-1]) / "product-e2e-runner-cloud-report.json").write_text(json.dumps(self.value))
        return b""


class RunnerGithubReportTest(unittest.TestCase):
    def setUp(self):
        self.temporary = TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.store = Store(self.root / "state.sqlite")
        self.catalog, self.registry = read_json(CATALOG_PATH), read_json(CONFIG_PATH)
        self.plan = create_request(self.catalog, self.registry, trigger="manual", driver_sha=SHA,
                                   request_id="123", main_sha=SHA, environment=None, test_config="core")
        self.artifact = RunnerArtifact(self.plan)
        self.transport = Transport()

    def publish(self, **kwargs):
        return publish("test", "123", self.store, self.root / "reporter", APP,
                       transport=self.transport, fetch_request=lambda kind, run_id: self.plan,
                       runner_invoke=self.artifact, **kwargs)

    def summary(self):
        body = self.transport.writes[-1][2]["output"]["summary"]
        return json.loads(body.removeprefix("```json\n").removesuffix("\n```"))

    def test_runner_only_request_is_registered_and_exact_first_attempt_results_are_consumed(self):
        self.assertEqual("success", self.publish()["conclusion"])
        rows = self.summary()["results"]
        self.assertEqual(2, len(rows))
        self.assertEqual({"runner-cloud-fixture"}, {row["scope"] for row in rows})
        self.assertNotIn("private-runner-input", json.dumps(self.transport.writes))
        self.assertTrue(any("/attempts/1/jobs?" in args[-1] for args in self.artifact.calls if args[0] == "api"))

    def test_missing_runner_artifact_is_visible_as_missing_evidence(self):
        self.artifact.available = False
        self.assertEqual("neutral", self.publish()["conclusion"])
        self.assertEqual({"missing_evidence"}, {row["status"] for row in self.summary()["results"]})

    def test_unfinished_or_wrong_job_cannot_supply_a_pass(self):
        for changes in ({"status": "in_progress"}, {"run_id": 124}, {"head_sha": "f" * 40}, {"run_attempt": 2}):
            with self.subTest(changes=changes):
                original = self.artifact.job
                self.artifact.job = original | changes
                self.assertEqual("neutral", self.publish()["conclusion"])
                self.artifact.job = original

    def test_wrong_plan_request_attempt_and_instance_set_are_rejected(self):
        for changes in ({"plan_sha256": "f" * 64}, {"request_key": "manual-124"},
                        {"execution_id": "123-2"}, {"results": self.artifact.value["results"][:1]}):
            with self.subTest(changes=changes):
                original = self.artifact.value
                self.artifact.value = original | changes
                self.assertEqual("neutral", self.publish()["conclusion"])
                self.artifact.value = original
        self.artifact.value["results"][1] = self.artifact.value["results"][0]
        self.assertEqual("neutral", self.publish()["conclusion"])

    def test_unconfirmed_cleanup_or_failed_job_cannot_turn_passed_rows_green(self):
        self.artifact.value["runner_cleanup"] = "unconfirmed"
        self.assertEqual("neutral", self.publish()["conclusion"])
        self.artifact.value["runner_cleanup"] = "confirmed"
        self.artifact.job["conclusion"] = "failure"
        self.assertEqual("neutral", self.publish()["conclusion"])

    def test_first_attempt_assertion_failure_keeps_other_proven_case_and_cannot_use_later_green(self):
        self.artifact.value["results"][0] |= {"status": "failed", "reason": "assertion_failed"}
        self.artifact.value |= {"counts": {"passed": 1, "failed": 1}, "passed": False}
        self.artifact.job["conclusion"] = "failure"
        self.assertEqual("failure", self.publish()["conclusion"])
        self.assertEqual({"passed", "failed"}, {row["status"] for row in self.summary()["results"]})
        downloads = [args for args in self.artifact.calls if args[0] == "run"]
        self.assertTrue(all(args[6].endswith("-1") for args in downloads))

    def test_runner_results_cannot_accept_another_backend(self):
        for row in self.artifact.value["results"]:
            row["product_version"] = "e" * 40
            row["components"]["backend"] = "e" * 40
        self.assertEqual("neutral", self.publish()["conclusion"])

    def test_known_first_failure_survives_a_later_artifact_network_outage(self):
        self.artifact.value["results"][0] |= {"status": "failed", "reason": "assertion_failed"}
        self.artifact.value |= {"counts": {"passed": 1, "failed": 1}, "passed": False}
        self.artifact.job["conclusion"] = "failure"
        self.assertEqual("failure", self.publish()["conclusion"])
        self.artifact.network_error = True
        self.assertEqual("failure", self.publish()["conclusion"])
        self.assertEqual("retained_first_attempt", self.summary()["runner_evidence"]["state"])
        self.assertEqual({"passed", "failed"}, {row["status"] for row in self.summary()["results"]})

    def test_cancelled_job_passes_are_downgraded_before_any_retention(self):
        self.artifact.job["conclusion"] = "cancelled"
        self.assertEqual("neutral", self.publish()["conclusion"])
        self.artifact.network_error = True
        self.assertEqual("neutral", self.publish()["conclusion"])
        self.assertEqual({"missing_evidence"}, {row["status"] for row in self.summary()["results"]})

    def test_daily_op_observations_still_publish_when_runner_artifact_read_fails(self):
        self.plan = create_request(self.catalog, self.registry, trigger="daily", driver_sha=SHA,
                                   main_sha=SHA, day="2026-12-15", runner_cloud_daily=True)
        self.artifact = RunnerArtifact(self.plan)
        self.artifact.network_error = True
        self.store.freeze(self.plan)
        token = self.store.begin("op-e2e", self.plan["request_key"], "test")
        for instance in self.plan["instances"]:
            if instance["environment"] == "op-e2e":
                self.store.record("op-e2e", token, instance | {
                    "status": "passed", "reason": "verified", "product_version": SHA,
                    "image_digest": "sha256:" + "b" * 64, "deployment_sha256": "c" * 64,
                    "evidence_sha256": "d" * 64, "components": {"backend": SHA, "web": SHA},
                })
        self.store.finish("op-e2e", token)
        self.assertEqual("neutral", self.publish()["conclusion"])
        rows = self.summary()["results"]
        self.assertEqual(3, sum(row["status"] == "passed" for row in rows))
        self.assertEqual(2, sum(row["status"] == "missing_evidence" for row in rows))

    def test_same_daily_slot_reads_original_runner_attempt_when_a_later_dispatch_arrives(self):
        first = create_request(self.catalog, self.registry, trigger="daily", driver_sha=SHA,
                               main_sha=SHA, day="2026-12-15", runner_cloud_daily=True)
        self.plan = first
        self.artifact = RunnerArtifact(first)
        self.publish()
        later = create_request(self.catalog, self.registry, trigger="daily", driver_sha="f" * 40,
                               main_sha="f" * 40, day="2026-12-15", runner_cloud_daily=True)
        self.artifact.calls.clear()
        reads = []

        def fetch_request(kind, run_id):
            reads.append((kind, run_id))
            return first if run_id == "123" else later

        result = publish("test", "124", self.store, self.root / "reporter", APP,
                         transport=self.transport, fetch_request=fetch_request, runner_invoke=self.artifact)
        self.assertEqual("neutral", result["conclusion"])
        self.assertEqual([("test", "124"), ("test", "123")], reads)
        self.assertEqual("https://github.com/tapstate/tapstate/actions/runs/123",
                         self.transport.writes[-1][2]["details_url"])
        self.assertTrue(all("/runs/123" in args[1] for args in self.artifact.calls if args[0] == "api"))
        self.assertEqual(2, sum(row["status"] == "passed" for row in self.summary()["results"]))


if __name__ == "__main__":
    unittest.main()
