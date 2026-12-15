"""Exercise installed-target admission, ownership and result conservation."""

from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
import unittest

from executor import report, run
from plan import CATALOG_PATH, ContractError, read_json
from request import CONFIG_PATH, create_request
from scenario_errors import Failed
from store import Store

MAIN = "1" * 40
DRIVER = "2" * 40
INSTALLED = "3" * 40
OP = "op-e2e"
OP_URL = "http://127.0.0.1:8080"
CLOUD_URL = "https://cluster.example.test"
CDC = "pipeline.full-cdc/op"
DEPLOYED = {
    "environment": OP, "profile": "op", "deployment_id": "test-op", "generation": "first",
    "product_version": INSTALLED, "image_digest": "sha256:" + "a" * 64,
    "components": {"backend": INSTALLED}, "healthy": True,
}


def observed(deployment=DEPLOYED, target=None):
    return {"deployment": deployment, "target": {"api_url": OP_URL} if target is None else target}


class ExecutorTest(unittest.TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.store_path = self.root / "store.sqlite"
        self.store = Store(self.store_path)
        self.catalog, self.registry = read_json(CATALOG_PATH), read_json(CONFIG_PATH)
        self.calls = []
        profile = self.root / "profile.json"
        profile.write_text(json.dumps({"api_url": OP_URL}), encoding="utf-8")
        profile.chmod(0o600)
        self.config = {"driver_sha": DRIVER, "environments": {
            OP: {"profile": str(self.root / "profile.json"), "observer": ["/test/observer"],
                 "edition": "op", "nonproduction": True, "exclusive": True},
        }}

    def request(self, **overrides):
        fields = {
            "trigger": "manual", "driver_sha": DRIVER, "main_sha": MAIN,
            "request_id": "123", "environment": OP, "test_config": "api",
        }
        return create_request(self.catalog, self.registry, **(fields | overrides))

    def completed_driver(self, profile, lease, journal, edition):
        self.calls.append(edition)
        reservation = read_json(lease)
        events = [{"stage": "registered", **reservation}, {"stage": "completed"}]
        journal.write_text("\n".join(map(json.dumps, events)), encoding="utf-8")
        return CDC

    def run_test(self, plan, observe=None, driver=None, **kwargs):
        return run(
            self.store, plan, self.config, self.root,
            drivers={"pipeline.full-cdc": driver or self.completed_driver},
            observe=observe or (lambda command: observed()),
            **kwargs,
        )

    def test_same_request_cannot_reissue_the_product_mutation(self):
        plan = self.request()
        entered, continue_case = threading.Event(), threading.Event()

        def driver(*args, **kwargs):
            entered.set()
            self.assertTrue(continue_case.wait(5))
            return self.completed_driver(*args, **kwargs)

        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(self.run_test, plan, driver=driver)
            try:
                self.assertTrue(entered.wait(5))
                self.assertEqual({"awaiting_execution": 1}, self.run_test(plan)["counts"])
                with self.assertRaisesRegex(ContractError, "environment_leased"):
                    Store(self.store_path).begin(OP, "other-request", "test")
                result = self.run_test(self.request(request_id="124"))
                self.assertEqual("environment_leased", result["results"][0]["reason"])
                cloud_token = Store(self.store_path).begin("cloud-e2e", "other-cloud", "test")
                self.assertIsNotNone(cloud_token)
            finally:
                continue_case.set()
            result = future.result(timeout=5)
        self.assertEqual({"passed": 1}, result["counts"])
        self.assertEqual("different", result["results"][0]["main_alignment"])
        self.assertEqual(result, self.run_test(plan))
        self.assertEqual(["op"], self.calls)
        self.assertEqual("retained", result["environment_state"])
        self.assertEqual("environment_leased", self.run_test(self.request(request_id="124"))["results"][0]["reason"])
        self.store.disposition(OP, self.store.holder(OP)["token"], "a" * 64)
        self.assertEqual("complete", self.run_test(plan)["environment_state"])
        self.assertTrue(self.run_test(self.request(request_id="124"))["passed"])

    def test_missing_or_unauthorized_registration_blocks_without_observing_or_writing(self):
        def unexpected(_):
            self.fail("An unauthorized installation reached the observer")

        for index, registration in enumerate((None, {"nonproduction": True}, {"edition": "cloud"})):
            if registration is None:
                self.config["environments"].pop(OP)
            else:
                self.config["environments"][OP] = registration
            plan = self.request(request_id=f"rejected-{index}")
            result = self.run_test(plan, observe=unexpected)
            self.assertEqual({"blocked": 1}, result["counts"])
        self.assertFalse(self.calls)

    def test_wrong_version_or_environment_blocks_before_business_writes(self):
        plan = self.request(expected_version=MAIN)
        result = self.run_test(plan)
        self.assertEqual("expected_version_mismatch", result["results"][0]["reason"])
        different = DEPLOYED | {"environment": "different-op"}
        result = self.run_test(self.request(request_id="wrong-target"), observe=lambda _: observed(different))
        self.assertEqual("wrong_deployment_environment", result["results"][0]["reason"])
        self.assertFalse(self.calls)

    def test_cloud_requires_test_account_and_matching_organization_and_cluster(self):
        cloud = "cloud-e2e"
        profile = self.root / "cloud.json"
        binding = {"api_url": CLOUD_URL, "organization_id": "a" * 24, "cluster_id": "b" * 24,
                   "hosted_atlas_binding_sha256": "c" * 64}
        profile.write_text(json.dumps({"account_kind": "test", **binding}), encoding="utf-8")
        profile.chmod(0o600)
        self.config["environments"][cloud] = {
            "profile": str(profile), "observer": ["/test/observer"], "edition": "cloud",
            "nonproduction": True, "exclusive": True,
        }
        deployed = DEPLOYED | {"environment": cloud, "profile": "cloud",
                               "components": dict.fromkeys(("backend", "console", "control-plane", "runtime"), INSTALLED)}
        for field, wrong, reason in (
            ("api_url", "https://another.example.test", "wrong_scenario_api_origin"),
            ("cluster_id", "d" * 24, "wrong_cloud_scenario_binding"),
            ("hosted_atlas_binding_sha256", "f" * 64, "wrong_cloud_scenario_binding"),
        ):
            with self.subTest(field=field):
                result = self.run_test(self.request(environment=cloud, request_id=field),
                                       observe=lambda _: observed(deployed, binding | {field: wrong}))
                self.assertEqual(reason, result["results"][0]["reason"])
        self.assertFalse(self.calls)

    def test_op_scenario_addresses_must_bind_to_the_observed_loopback_endpoint(self):
        profile = Path(self.config["environments"][OP]["profile"])
        for index, route in enumerate(("api_url", "browser_url")):
            profile.write_text(json.dumps({"api_url": OP_URL, route: "http://127.0.0.1:9090"}),
                               encoding="utf-8")
            result = self.run_test(self.request(request_id=f"op-endpoint-{index}"))
            self.assertEqual("wrong_scenario_api_origin", result["results"][0]["reason"])
        self.assertFalse(self.calls)

    def test_post_execution_generation_change_retains_the_environment(self):
        plan = self.request()
        readings = iter(map(observed, (DEPLOYED, DEPLOYED, DEPLOYED | {"generation": "second"})))
        result = self.run_test(plan, observe=lambda command: next(readings))
        self.assertEqual({"missing_evidence": 1}, result["counts"])
        self.assertEqual(["op"], self.calls)
        with self.assertRaisesRegex(ContractError, "environment_leased"):
            self.store.begin(OP, "second-run", "test")
        self.assertEqual(result, self.run_test(plan))

    def test_assertion_failure_preserves_receipt_and_does_not_run_later_cases(self):
        plan = self.request(test_config="core")
        chosen = plan["instances"][0]["scenario"]

        def fail(profile, lease, journal, edition):
            self.calls.append(edition)
            reservation = read_json(lease)
            journal.write_text("\n".join(map(json.dumps, [
                {"stage": "registered", **reservation}, {"stage": "interrupted"},
            ])), encoding="utf-8")
            raise Failed()

        newer = DEPLOYED | {"components": {"backend": INSTALLED, "web": MAIN}}
        result = run(self.store, plan, self.config, self.root, drivers={chosen: fail}, observe=lambda _: observed(newer))
        self.assertEqual({"failed": 1, "blocked": 2}, result["counts"])
        self.assertEqual(["op"], self.calls)
        self.assertEqual("first_failure_retained", result["results"][1]["reason"])
        token = self.store.holder(OP)["token"]
        with self.assertRaisesRegex(ContractError, "stale_environment_holder"):
            self.store.disposition(OP, "wrong-token", "a" * 64)
        self.store.disposition(OP, token, "a" * 64)
        self.assertIsNone(self.store.begin(OP, plan["request_key"], "test"))
        self.assertTrue(self.run_test(self.request(request_id="125"))["passed"])

    def test_generation_change_between_cases_blocks_remaining_writes(self):
        plan = self.request(test_config="core")
        second = DEPLOYED | {"generation": "second"}
        readings = iter(map(observed, (DEPLOYED, DEPLOYED, DEPLOYED, second)))

        def unexpected(*args, **kwargs):
            self.fail("A new installation was used under an earlier request")

        result = run(self.store, plan, self.config, self.root, observe=lambda _: next(readings),
                     drivers={scenario: self.completed_driver if scenario == "pipeline.full-cdc" else unexpected
                              for scenario in ("pipeline.full-cdc", "pipeline.target-protection",
                                               "pipeline.web-delivery")})
        self.assertEqual({"passed": 1, "blocked": 2}, result["counts"])
        self.assertEqual("installed_identity_mismatch", result["results"][1]["reason"])
        self.assertEqual("retained", self.store.holder(OP)["status"])

    def test_recovering_a_lost_holder_cannot_skip_retention(self):
        token = self.store.begin(OP, "abandoned-run", "test")
        reopened = Store(self.store_path)
        self.assertEqual(token, reopened.holder(OP)["token"])
        with self.assertRaisesRegex(ContractError, "stale_environment_holder"):
            reopened.disposition(OP, token, "a" * 64)
        with self.assertRaisesRegex(ContractError, "recovery_request_mismatch"):
            reopened.recover(OP, token, "different-run", "a" * 64)
        reopened.recover(OP, token, "abandoned-run", "a" * 64)
        self.assertEqual("retained", reopened.holder(OP)["status"])
        with self.assertRaisesRegex(ContractError, "environment_leased"):
            self.store.begin(OP, "another-test", "test")
        reopened.disposition(OP, token, "b" * 64)
        self.assertIsNone(reopened.holder(OP))
        self.assertIsNone(reopened.begin(OP, "abandoned-run", "test"))

    def test_conflicting_manual_plan_and_missing_result(self):
        plan = self.request()
        self.store.freeze(plan)
        with self.assertRaisesRegex(ContractError, "request_identity_reused"):
            self.store.freeze(self.request(expected_version="4" * 40))
        result = report(Store(self.store_path), plan, complete=True)
        self.assertEqual({"missing_result": 1}, result["counts"])
        self.assertFalse(result["passed"])


if __name__ == "__main__":
    unittest.main()
