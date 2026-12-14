"""Verify official intake, canonical reports, safe check output and uncertain writes."""

import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest

from deployment import create_deployment, verification_request
from github_report import CHECK_NAME, publish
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


if __name__ == "__main__":
    unittest.main()
