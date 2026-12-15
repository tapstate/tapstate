"""Check version attribution and cleanup of the hosted OP execution path."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from op_runner import OpFixture, cleanup_directory, compose_configuration, execute, save_private, validate_artifact
from plan import CATALOG_PATH, ContractError, read_json
from request import CONFIG_PATH, create_request

SHA = "a" * 40
DRIVER = "b" * 40
WEB = "c" * 40
ARTIFACT = {"product_version": SHA, "image_digest": "sha256:" + "d" * 64,
            "components": {"backend": SHA, "web": WEB}}


def plan():
    return create_request(read_json(CATALOG_PATH), read_json(CONFIG_PATH), driver_sha=DRIVER,
                          request_id="hosted-op", environment="op-e2e", test_config="api", expected_version=SHA)


class Fixture:
    stopped = False
    fail_start = False
    fail_stop = False

    def __init__(self, root, artifact):
        self.root = root
        self.artifact = artifact

    def start(self):
        if self.fail_start:
            raise ContractError("fixture_start_unavailable")
        path = self.root / "profile.json"
        path.write_text(json.dumps({"api_url": "http://127.0.0.1:18080"}))
        path.chmod(0o600)
        return path

    def observe(self, command):
        return {"target": {"api_url": "http://127.0.0.1:18080"}, "deployment": {
            "environment": "op-e2e", "profile": "op", "deployment_id": "candidate", "generation": "one",
            **self.artifact, "healthy": True,
        }}

    def compose(self, *args, **kwargs):
        return "protected fixture logs"

    def stop(self):
        Fixture.stopped = True
        if self.fail_stop:
            raise ContractError("fixture_cleanup_unverified")


class HostedOpTest(unittest.TestCase):
    def setUp(self):
        self.temporary = TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        Fixture.stopped = False
        Fixture.fail_start = False
        Fixture.fail_stop = False

    @staticmethod
    def successful_driver(profile, lease_path, evidence, edition):
        lease = read_json(lease_path)
        evidence.write_text(json.dumps({"stage": "registered", **lease}) + '\n{"stage":"completed"}\n')
        return "pipeline.full-cdc/op"

    def test_real_executor_receipt_is_bound_to_the_requested_artifact_and_cleanup(self):
        with patch("op_runner.full_cdc", self.successful_driver):
            result = execute(plan(), ARTIFACT, self.root, Fixture)
        self.assertTrue(result["passed"])
        self.assertEqual(SHA, result["results"][0]["product_version"])
        self.assertEqual("verified", result["runner"]["cleanup"])
        self.assertTrue(Fixture.stopped)
        self.assertNotIn("password", (self.root / "result.json").read_text())

    def test_setup_failure_still_cleans_only_its_fixture_and_reports_the_selected_denominator(self):
        Fixture.fail_start = True
        result = execute(plan(), ARTIFACT, self.root, Fixture)
        self.assertEqual({"blocked": 1}, result["counts"])
        self.assertFalse(result["passed"])
        self.assertEqual("verified", result["runner"]["cleanup"])
        self.assertTrue(Fixture.stopped)

    def test_cleanup_failure_prevents_a_successful_overall_run(self):
        Fixture.fail_stop = True
        with patch("op_runner.full_cdc", self.successful_driver):
            result = execute(plan(), ARTIFACT, self.root, Fixture)
        self.assertEqual({"passed": 1}, result["counts"])
        self.assertFalse(result["passed"])
        self.assertEqual("unverified", result["runner"]["cleanup"])

    def test_wrong_artifact_is_rejected_before_constructing_resources(self):
        with self.assertRaisesRegex(ContractError, "wrong_op_runner_request"):
            execute(plan(), ARTIFACT | {"product_version": "e" * 40,
                    "components": {"backend": "e" * 40, "web": WEB}}, self.root, Fixture)
        self.assertFalse(list(self.root.iterdir()))
        with self.assertRaisesRegex(ContractError, "invalid_op_artifact"):
            validate_artifact(ARTIFACT | {"image_digest": "latest"})

    def test_compose_resources_are_loopback_and_project_owned_without_builds(self):
        config = compose_configuration("ghcr.io/tapstate/tapstate@" + ARTIFACT["image_digest"], "fixture")
        self.assertEqual({"mongo", "destination", "mysql", "installation"}, set(config["volumes"]))
        for service in config["services"].values():
            self.assertNotIn("build", service)
            self.assertNotIn("container_name", service)
            for port in service.get("ports", []):
                self.assertTrue(port.startswith("127.0.0.1::"))
        self.assertEqual("service:server", config["services"]["browser-gateway"]["network_mode"])

    def test_observer_rejects_another_image_even_when_labels_match(self):
        fixture = OpFixture(self.root, ARTIFACT)
        fixture.container = "e" * 64
        state = {"Config": {"Labels": {"com.docker.compose.project": fixture.project,
                 "com.docker.compose.service": "server"}}, "Image": "wrong"}
        image = {"Id": "expected", "RepoDigests": [fixture.image]}
        with patch.object(fixture, "docker", side_effect=[json.dumps([state]), json.dumps([image])]):
            with self.assertRaisesRegex(ContractError, "wrong_op_runner_image"):
                fixture.observe(None)

    def test_recovery_cleanup_refuses_an_unowned_project_before_docker(self):
        save_private(self.root / "resources.json", {"project": "shared-production"})
        with patch("op_runner.subprocess.run") as external:
            with self.assertRaisesRegex(ContractError, "invalid_op_runner_owner"):
                cleanup_directory(self.root)
        external.assert_not_called()

    def test_recovery_cleanup_is_scoped_and_can_be_repeated(self):
        project = "tapstate-e2e-op-" + "1" * 16
        save_private(self.root / "resources.json", {"project": project})
        commands = []

        def docker(fixture, *arguments, **kwargs):
            commands.append(arguments)
            return ""

        with patch.object(OpFixture, "docker", docker):
            self.assertEqual({"edition": "op", "cleanup": "verified"}, cleanup_directory(self.root))
            cleanup_directory(self.root)
        self.assertEqual(6, len(commands))
        self.assertEqual(("compose", "-p", project, "-f", str(self.root / "compose.json")), commands[0][:5])
        self.assertIn("label=com.docker.compose.project=" + project, commands[1])
        self.assertIn("label=com.docker.compose.project=" + project, commands[2])


if __name__ == "__main__":
    unittest.main()
