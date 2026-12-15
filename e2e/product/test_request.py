"""Verify test-only selection and deployed identity admission."""

import unittest

from plan import CATALOG_PATH, ContractError, read_json
from request import CONFIG_PATH, admit, create_request, preview, validate_request


CATALOG = read_json(CATALOG_PATH)
REGISTRY = read_json(CONFIG_PATH)
MAIN = "a" * 40
INSTALLED = "b" * 40
DEPLOYMENT = {
    "environment": "op-e2e",
    "profile": "op",
    "deployment_id": "op-build-10",
    "generation": "first-install",
    "product_version": INSTALLED,
    "image_digest": "sha256:" + "c" * 64,
    "components": {"backend": INSTALLED, "web": "d" * 40},
    "healthy": True,
}
OP_CDC = "pipeline.full-cdc/op"


class TestRequestTest(unittest.TestCase):
    def manual(self, **overrides):
        inputs = {
            "trigger": "manual", "driver_sha": MAIN, "main_sha": MAIN, "request_id": "10",
            "environment": "op-e2e", "test_config": "api",
        }
        return create_request(CATALOG, REGISTRY, **(inputs | overrides))

    def test_only_manual_requests_for_one_registered_target(self):
        for trigger in ("daily", "deployment", "schedule"):
            with self.subTest(trigger=trigger), self.assertRaisesRegex(ContractError, "invalid_test_trigger"):
                self.manual(trigger=trigger)
        plan = self.manual()
        validate_request(plan, CATALOG, REGISTRY)
        self.assertEqual(["op-e2e"], plan["environments"])
        self.assertEqual({"awaiting_execution"}, {row["status"] for row in preview(plan)["results"]})
        self.assertEqual("different", admit(plan, OP_CDC, DEPLOYMENT, DEPLOYMENT)["main_alignment"])

    def test_manual_config_and_explicit_scenario_filter(self):
        plan = self.manual(test_config="core", scenarios=("pipeline.full-cdc",))
        self.assertEqual([OP_CDC], [row["instance_id"] for row in plan["instances"]])
        validate_request(plan, CATALOG, REGISTRY)
        self.assertEqual(
            ["pipeline.full-cdc/cloud"],
            [row["instance_id"] for row in self.manual(environment="cloud-e2e")["instances"]],
        )
        with self.assertRaisesRegex(ContractError, "scenario_outside_test_config"):
            self.manual(scenarios=("pipeline.web-delivery",))
        with self.assertRaisesRegex(ContractError, "unregistered_environment"):
            self.manual(environment="unknown")
        with self.assertRaisesRegex(ContractError, "scenario_profile_mismatch"):
            self.manual(environment="cloud-e2e", test_config="core", scenarios=("pipeline.target-protection",))

    def test_blank_literal_urls_and_reserved_targets_are_rejected(self):
        for environment in (None, "", "https://cloud.example.com", "cloud-runner", " ", "production", "stage"):
            with self.subTest(environment=environment):
                with self.assertRaisesRegex(ContractError, "unregistered_environment"):
                    self.manual(environment=environment)

    def test_manual_exact_version_and_unavailable_main_reference(self):
        result = admit(self.manual(expected_version=INSTALLED, main_sha=None), OP_CDC, DEPLOYMENT, DEPLOYMENT)
        self.assertEqual(INSTALLED, result["product_version"])
        self.assertEqual("unknown", result["main_alignment"])
        self.assertEqual(DEPLOYMENT["components"], result["components"])
        with self.assertRaisesRegex(ContractError, "expected_version_mismatch"):
            admit(self.manual(expected_version=MAIN), OP_CDC, DEPLOYMENT, DEPLOYMENT)
        with self.assertRaisesRegex(ContractError, "unresolved_product_version"):
            self.manual(expected_version="main")

    def test_observed_generation_and_health_must_match(self):
        plan = self.manual()
        with self.assertRaisesRegex(ContractError, "installed_identity_mismatch"):
            admit(plan, OP_CDC, DEPLOYMENT, DEPLOYMENT | {"generation": "second-install"})
        with self.assertRaisesRegex(ContractError, "environment_unavailable"):
            admit(plan, OP_CDC, DEPLOYMENT, DEPLOYMENT | {"healthy": False})
        other = DEPLOYMENT | {"environment": "another-op"}
        with self.assertRaisesRegex(ContractError, "wrong_deployment_environment"):
            admit(plan, OP_CDC, other, other)

    def test_component_requirements_follow_the_selected_entry(self):
        plan = self.manual(test_config="core", scenarios=("pipeline.web-delivery",))
        browser = "pipeline.web-delivery/op"
        backend_only = DEPLOYMENT | {"components": {"backend": INSTALLED}}
        admit(plan, browser, DEPLOYMENT, DEPLOYMENT)
        with self.assertRaisesRegex(ContractError, "missing_deployment_component"):
            admit(plan, browser, backend_only, backend_only)

        cloud_plan = self.manual(environment="cloud-e2e")
        cloud = backend_only | {"environment": "cloud-e2e", "profile": "cloud"}
        with self.assertRaisesRegex(ContractError, "missing_deployment_component"):
            admit(cloud_plan, "pipeline.full-cdc/cloud", cloud, cloud)
        components = cloud["components"] | dict.fromkeys(("console", "control-plane", "runtime"), "e" * 40)
        qualified = cloud | {"components": components}
        admit(cloud_plan, "pipeline.full-cdc/cloud", qualified, qualified)

    def test_request_cannot_be_rebuilt_from_modified_configuration_or_payload(self):
        plan = self.manual()
        with self.assertRaisesRegex(ContractError, "test_request_or_registry_mismatch"):
            validate_request(plan | {"instances": []}, CATALOG, REGISTRY)
        with self.assertRaisesRegex(ContractError, "test_request_or_registry_mismatch"):
            validate_request(plan, CATALOG, REGISTRY | {"environments": REGISTRY["environments"] | {"spare": "op"}})


if __name__ == "__main__":
    unittest.main()
