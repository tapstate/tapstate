"""Exercise persistent scheduling, ownership and result conservation."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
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
CDC = "pipeline.full-cdc/op"
DEPLOYED = {
    "environment": OP, "profile": "op", "deployment_id": "test-op", "generation": "first",
    "product_version": INSTALLED, "image_digest": "sha256:" + "a" * 64,
    "components": {"backend": INSTALLED}, "healthy": True,
}


class ExecutorTest(unittest.TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.store_path = self.root / "store.sqlite"
        self.store = Store(self.store_path)
        self.catalog, self.registry = read_json(CATALOG_PATH), read_json(CONFIG_PATH)
        self.calls = []
        self.config = {"driver_sha": DRIVER, "environments": {
            OP: {"profile": str(self.root / "profile.json"), "observer": ["/test/observer"]},
        }}

    def request(self, **overrides):
        fields = {
            "trigger": "manual", "driver_sha": DRIVER, "main_sha": MAIN,
            "request_id": "123", "environment": OP, "test_config": "api",
        }
        return create_request(self.catalog, self.registry, **(fields | overrides))

    def prepare(self):
        token = self.store.begin(OP, "install-1", "deployment")
        self.store.install(OP, token, DEPLOYED)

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
            observe=observe or (lambda command: DEPLOYED),
            **kwargs,
        )

    def test_same_request_cannot_reissue_the_product_mutation(self):
        self.prepare()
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
                    Store(self.store_path).begin(OP, "install-2", "deployment")
            finally:
                continue_case.set()
            result = future.result(timeout=5)
        self.assertEqual({"passed": 1}, result["counts"])
        self.assertEqual("different", result["results"][0]["main_alignment"])
        self.assertEqual(result, self.run_test(plan))
        self.assertEqual(["op"], self.calls)

    def test_first_daily_request_survives_later_deliveries_and_unavailable_cloud(self):
        self.prepare()
        args = {"trigger": "daily", "day": "2026-12-14", "driver_sha": DRIVER}
        first = create_request(self.catalog, self.registry, **args, main_sha=MAIN)
        duplicate = create_request(self.catalog, self.registry, **args, main_sha="4" * 40)
        self.assertEqual(first, self.store.freeze(first))
        self.assertEqual(first, Store(self.store_path).freeze(duplicate))
        result = self.run_test(duplicate, now=datetime(2026, 12, 14, 3, tzinfo=timezone.utc))
        self.assertEqual(5, result["selected"])
        self.assertEqual(first["plan_sha256"], result["plan_sha256"])
        self.assertEqual({"blocked": 4, "passed": 1}, result["counts"])
        self.assertFalse(result["passed"])
        self.assertEqual(["op"], self.calls)

    def test_post_execution_generation_change_retains_the_environment(self):
        self.prepare()
        plan = self.request()
        readings = iter((DEPLOYED, DEPLOYED | {"generation": "second"}))
        result = self.run_test(plan, observe=lambda command: next(readings))
        self.assertEqual({"missing_evidence": 1}, result["counts"])
        self.assertEqual(["op"], self.calls)
        with self.assertRaisesRegex(ContractError, "environment_leased"):
            self.store.begin(OP, "next-install", "deployment")
        self.assertEqual(result, self.run_test(plan))

    def test_assertion_failure_preserves_receipt_and_does_not_run_later_cases(self):
        self.prepare()
        plan = self.request(test_config="core")
        chosen = plan["instances"][0]["scenario"]

        def fail(profile, lease, journal, edition):
            self.calls.append(edition)
            reservation = read_json(lease)
            journal.write_text("\n".join(map(json.dumps, [
                {"stage": "registered", **reservation}, {"stage": "interrupted"},
            ])), encoding="utf-8")
            raise Failed()

        result = run(
            self.store, plan, self.config, self.root,
            drivers={chosen: fail}, observe=lambda command: DEPLOYED | {
                "components": {"backend": INSTALLED, "web": MAIN},
            },
        )
        # A differing Web label does not get silently attributed to the verified deployment.
        self.assertEqual({"blocked": 3}, result["counts"])
        self.assertEqual([], self.calls)
        newer = DEPLOYED | {"components": {"backend": INSTALLED, "web": MAIN}}
        token = self.store.begin(OP, "install-2", "deployment")
        self.store.install(OP, token, newer)
        second = self.request(test_config="core", request_id="124")
        result = run(self.store, second, self.config, self.root, drivers={chosen: fail}, observe=lambda _: newer)
        self.assertEqual({"failed": 1, "blocked": 2}, result["counts"])
        self.assertEqual(["op"], self.calls)
        self.assertEqual("first_failure_retained", result["results"][1]["reason"])

    def test_failed_preparation_does_not_remove_a_healthy_installation(self):
        self.prepare()
        token = self.store.begin(OP, "unavailable-input", "deployment")
        self.store.abandon_preparation(OP, token)
        self.assertEqual(DEPLOYED, self.store.deployment(OP))
        self.assertTrue(self.run_test(self.request())["passed"])

    def test_explicit_disposition_is_bound_to_original_retained_holder(self):
        token = self.store.begin(OP, "failed-step", "deployment")
        self.store.hold(OP, token)
        with self.assertRaisesRegex(ContractError, "stale_environment_holder"):
            self.store.disposition(OP, "wrong-token", "a" * 64)
        self.store.disposition(OP, token, "a" * 64)
        second = self.store.begin(OP, "new-step", "deployment")
        with self.assertRaisesRegex(ContractError, "stale_environment_holder"):
            self.store.install(OP, token, DEPLOYED)
        self.store.install(OP, second, DEPLOYED)
        self.assertIsNone(self.store.begin(OP, "failed-step", "deployment"))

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
            self.store.begin(OP, "another-install", "deployment")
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
