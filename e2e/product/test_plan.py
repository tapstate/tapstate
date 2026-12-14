"""Verify manifest selection and prevent incomplete evidence from passing."""

import unittest

from plan import CATALOG_PATH, ContractError, create_manifest, read_json, report


CATALOG = read_json(CATALOG_PATH)
SHA = "abcdef01" * 5


class ProductPlanTest(unittest.TestCase):
    def daily(self):
        return create_manifest(
            CATALOG, "daily", "2026-12-14", "", SHA, SHA, ("op", "cloud"), [],
            "full", "",
        )

    def selected(self, profiles, scenarios, mode="full", environment=""):
        return create_manifest(
            CATALOG, "manual", "", "1684", SHA, SHA, profiles, scenarios, mode, environment,
        )

    def receipt(self, plan, key, status="passed", reason="verified"):
        receipt = {"plan_sha256": plan["plan_sha256"], "instance_id": key, "status": status, "reason": reason}
        if status in ("passed", "failed"):
            receipt.update({
                "product_version": SHA,
                "image_digest": "sha256:" + "1" * 64,
                "deployment_sha256": "2" * 64,
                "evidence_sha256": "3" * 64,
            })
        return receipt

    def test_daily_freezes_both_independent_denominators(self):
        plan = self.daily()
        self.assertEqual(plan, self.daily())
        self.assertEqual("daily-2026-12-14", plan["request_key"])
        profiles = [row["profile"] for row in plan["instances"]]
        self.assertEqual(3, profiles.count("op"))
        self.assertEqual(2, profiles.count("cloud"))

    def test_selective_keeps_only_applicable_instances(self):
        plan = self.selected(("op", "cloud"), ["pipeline.target-protection"])
        self.assertEqual(["pipeline.target-protection/op"], [row["instance_id"] for row in plan["instances"]])
        self.assertEqual(1, report(plan, CATALOG, [])["selected"])
        with self.assertRaisesRegex(ContractError, "scenario_profile_mismatch"):
            self.selected(("cloud",), ["pipeline.target-protection"])
        with self.assertRaisesRegex(ContractError, "target_requires_one_environment"):
            self.selected(("op", "cloud"), [], "target", "approved-profile")
        with self.assertRaisesRegex(ContractError, "invalid_environment_id"):
            self.selected(("op",), [], "target", "https://example.com")
        with self.assertRaisesRegex(ContractError, "duplicate_scenario_selector"):
            self.selected(("op",), ["pipeline.full-cdc", "pipeline.full-cdc"])

    def test_missing_or_blocked_cloud_preserves_private_evidence(self):
        plan = self.daily()
        receipts = []
        for item in plan["instances"]:
            if item["profile"] == "op":
                receipts.append(self.receipt(plan, item["instance_id"]))
            elif item["scenario"] == "pipeline.full-cdc":
                receipts.append(self.receipt(plan, item["instance_id"], "blocked", "dependency_unavailable"))
        before = report(plan, CATALOG, receipts)
        after = report(plan, CATALOG, receipts, complete=True)
        self.assertEqual({"passed": 3, "blocked": 1, "awaiting_execution": 1}, before["counts"])
        self.assertEqual({"passed": 3, "blocked": 1, "missing_result": 1}, after["counts"])
        self.assertFalse(after["passed"])

    def test_exact_target_and_receipts(self):
        plan = self.selected(("op",), ["pipeline.full-cdc"], "target", "approved-profile")
        receipt = self.receipt(plan, "pipeline.full-cdc/op")
        self.assertTrue(report(plan, CATALOG, [receipt], complete=True)["passed"])
        with self.assertRaisesRegex(ContractError, "duplicate_receipt"):
            report(plan, CATALOG, [receipt, receipt])
        with self.assertRaisesRegex(ContractError, "receipt_product_version_mismatch"):
            report(plan, CATALOG, [{**receipt, "product_version": "d" * 40}])
        with self.assertRaisesRegex(ContractError, "unplanned_receipt"):
            report(plan, CATALOG, [{**receipt, "instance_id": "pipeline.full-cdc/cloud"}])
        with self.assertRaisesRegex(ContractError, "receipt_plan_mismatch"):
            report(plan, CATALOG, [{**receipt, "plan_sha256": "1" * 64}])
        with self.assertRaisesRegex(ContractError, "invalid_receipt_fields"):
            report(plan, CATALOG, [{**receipt, "raw": "internal evidence"}])
        with self.assertRaisesRegex(ContractError, "invalid_evidence_digest"):
            report(plan, CATALOG, [{**receipt, "evidence_sha256": None}])
        with self.assertRaisesRegex(ContractError, "plan_or_catalog_mismatch"):
            report({**plan, "instances": self.daily()["instances"]}, CATALOG, [receipt])

    def test_empty_observations_never_pass(self):
        plan = self.daily()
        self.assertFalse(report(plan, CATALOG, [])["passed"])
        self.assertEqual({"missing_result": 5}, report(plan, CATALOG, [], complete=True)["counts"])


if __name__ == "__main__":
    unittest.main()
