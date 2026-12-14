"""Verify isolated OP installation commands and independent installed identity."""

from copy import deepcopy
from contextlib import redirect_stdout
import io
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from deployment import create_deployment
from op_deployment import OpDeployment, OpDeploymentCatalog, main
from plan import ContractError, read_json
from request import CONFIG_PATH

SHA = "a" * 40
WEB = "b" * 40
DIGEST = "sha256:" + "c" * 64
IMAGE_ID = "sha256:" + "d" * 64
REFERENCE = "ghcr.io/tapstate/tapstate@" + DIGEST
CONTAINER = "e" * 64
PROJECT = "tapstate-e2e-fixture"
ARTIFACT = {
    "product_version": SHA, "image_digest": DIGEST,
    "components": {"backend": SHA, "web": WEB},
    "connector_digests": {"mysql": "sha256:" + "f" * 64}, "producer": None,
}
REGISTRY = read_json(CONFIG_PATH)


class OpDeploymentTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        compose = self.root / "compose.yml"
        compose.write_text("services: {}\n")
        receipt = self.root / "artifact.json"
        receipt.write_text(json.dumps(ARTIFACT))
        receipt.chmod(0o600)
        self.configuration = {
            "environment": "op-e2e", "profile": "op", "nonproduction": True, "isolated": True, "initialization_ready": True,
            "project": PROJECT, "docker_context": "desktop-linux", "service": "server",
            "compose_file": str(compose), "compose_sha256": hashlib.sha256(compose.read_bytes()).hexdigest(),
            "artifact_receipt": str(receipt), "image_reference": REFERENCE, "image_id": IMAGE_ID,
        }
        self.effective = {
            "name": PROJECT,
            "services": {"server": {"image": REFERENCE, "volumes": [{"type": "volume", "source": "state"}],
                                    "ports": [{"host_ip": "127.0.0.1"}]}},
            "volumes": {"state": {"name": PROJECT + "_state"}},
            "networks": {"default": {"name": PROJECT + "_default"}},
        }
        self.volume = {"name": PROJECT + "_state", "project": PROJECT}
        self.image = {"image_id": IMAGE_ID, "digests": [REFERENCE], "backend": SHA, "web": WEB}
        self.state = {
            "id": CONTAINER, "image_id": IMAGE_ID, "running": True, "oom_killed": False,
            "started_at": "2026-12-14T10:00:00.123456789Z", "health": "healthy",
            "project": PROJECT, "service": "server",
        }
        self.calls = []
        self.request = create_deployment(
            REGISTRY, request_id="10", driver_sha=SHA, environment="op-e2e", product_version=SHA,
        )

    def docker(self, command, **kwargs):
        self.calls.append(command)
        if "info" in command:
            result = "29.6.1"
        elif "config" in command:
            result = json.dumps(self.effective)
            override = json.loads(kwargs["input"])
            self.assertEqual(REFERENCE, override["services"]["server"]["image"])
            self.assertIn("--env-file", command)
            self.assertIn("/dev/null", command)
        elif "volume" in command:
            result = json.dumps(self.volume)
        elif "image" in command:
            result = json.dumps(self.image)
        elif "up" in command:
            self.assertEqual("server", command[-1])
            for argument in ("--no-deps", "--no-build", "never", "--wait"):
                self.assertIn(argument, command)
            result = ""
        elif "ps" in command:
            result = CONTAINER
        elif "inspect" in command:
            result = json.dumps(self.state)
            self.assertNotIn("{{json .}}", command)
        else:
            self.fail("Unexpected Docker command")
        return subprocess.CompletedProcess(command, 0, result, "")

    def adapter(self):
        return OpDeployment(self.configuration)

    def test_prepare_install_and_readback_bind_actual_cached_image(self):
        with patch("op_deployment.subprocess.run", self.docker):
            adapter = self.adapter()
            artifact = adapter.prepare(self.request, self.root / "prepared.json")
            adapter.install(self.request, artifact)
            record = adapter.observe("op-e2e")
        self.assertEqual(ARTIFACT, artifact)
        self.assertEqual(DIGEST, record["image_digest"])
        self.assertEqual(ARTIFACT["components"], record["components"])
        self.assertEqual("op-" + CONTAINER[:16], record["deployment_id"])
        self.assertEqual(hashlib.sha256((CONTAINER + "\n" + self.state["started_at"]).encode()).hexdigest(),
                         record["generation"])
        self.assertEqual(1, sum("up" in command for command in self.calls))

    def test_changed_configuration_or_image_prevents_install(self):
        self.image["image_id"] = "sha256:" + "0" * 64
        with patch("op_deployment.subprocess.run", self.docker):
            with self.assertRaisesRegex(ContractError, "cached_image_mismatch"):
                self.adapter().install(self.request, ARTIFACT)
        self.assertFalse(any("up" in command for command in self.calls))
        self.image["image_id"] = IMAGE_ID
        Path(self.configuration["compose_file"]).write_text("changed\n")
        with patch("op_deployment.subprocess.run", self.docker):
            with self.assertRaisesRegex(ContractError, "compose_configuration_changed"):
                self.adapter().install(self.request, ARTIFACT)
        self.assertFalse(any("up" in command for command in self.calls))

    def test_shared_volume_bind_mount_and_public_port_are_rejected(self):
        variants = [
            ("shared_compose_resource", lambda: self.effective["volumes"]["state"].update(external=True)),
            ("unregistered_op_volume", lambda: self.effective["services"]["server"]["volumes"][0].update(type="bind")),
            ("nonlocal_op_port", lambda: self.effective["services"]["server"]["ports"][0].update(host_ip="0.0.0.0")),
        ]
        original = deepcopy(self.effective)
        for reason, mutate in variants:
            self.effective = deepcopy(original)
            mutate()
            with patch("op_deployment.subprocess.run", self.docker):
                with self.assertRaisesRegex(ContractError, reason):
                    self.adapter().install(self.request, ARTIFACT)
        self.assertFalse(any("up" in command for command in self.calls))

    def test_unhealthy_oom_and_foreign_container_cannot_publish_identity(self):
        original = dict(self.state)
        for changes, reason in (({"health": "unhealthy"}, "op_environment_unhealthy"),
                                ({"oom_killed": True}, "op_environment_unhealthy"),
                                ({"project": "foreign"}, "wrong_op_container"),
                                ({"image_id": "sha256:" + "0" * 64}, "installed_image_mismatch")):
            self.state = original | changes
            with patch("op_deployment.subprocess.run", self.docker):
                with self.assertRaisesRegex(ContractError, reason):
                    self.adapter().observe("op-e2e")

    def test_initialization_and_actual_volume_ownership_are_required(self):
        with self.assertRaisesRegex(ContractError, "op_initialization_required"):
            OpDeployment(self.configuration | {"initialization_ready": False})
        self.volume["project"] = "foreign"
        with patch("op_deployment.subprocess.run", self.docker):
            with self.assertRaisesRegex(ContractError, "wrong_op_volume_owner"):
                self.adapter().install(self.request, ARTIFACT)
        self.assertFalse(any("up" in command for command in self.calls))

    def catalog(self):
        new_sha = "1" * 40
        new_digest = "sha256:" + "2" * 64
        new_id = "sha256:" + "3" * 64
        new_reference = "ghcr.io/tapstate/tapstate@" + new_digest
        new_artifact = ARTIFACT | {
            "product_version": new_sha, "image_digest": new_digest,
            "components": {"backend": new_sha, "web": "4" * 40},
        }
        receipt = self.root / "new-artifact.json"
        receipt.write_text(json.dumps(new_artifact))
        receipt.chmod(0o600)
        base = {key: value for key, value in self.configuration.items()
                if key not in {"image_reference", "image_id", "artifact_receipt"}}
        base["revisions"] = {
            SHA: {key: self.configuration[key] for key in ("image_reference", "image_id", "artifact_receipt")},
            new_sha: {"image_reference": new_reference, "image_id": new_id, "artifact_receipt": str(receipt)},
        }
        return base, new_artifact, new_reference, new_id

    def test_catalog_selects_requested_revision_and_observes_actual_active_image(self):
        configuration, artifact, reference, image_id = self.catalog()
        request = create_deployment(
            REGISTRY, request_id="next", driver_sha=SHA, environment="op-e2e",
            product_version=artifact["product_version"],
        )
        new_image = {"image_id": image_id, "digests": [reference],
                     "backend": artifact["components"]["backend"], "web": artifact["components"]["web"]}
        self.state["image_id"] = image_id

        def docker(command, **kwargs):
            if "image" in command:
                self.calls.append(command)
                self.assertEqual(reference, command[-1])
                return subprocess.CompletedProcess(command, 0, json.dumps(new_image), "")
            if "config" in command:
                self.calls.append(command)
                effective = deepcopy(self.effective)
                self.assertEqual(reference, json.loads(kwargs["input"])["services"]["server"]["image"])
                effective["services"]["server"]["image"] = reference
                return subprocess.CompletedProcess(command, 0, json.dumps(effective), "")
            return self.docker(command, **kwargs)

        with patch("op_deployment.subprocess.run", docker):
            catalog = OpDeploymentCatalog(configuration)
            prepared = catalog.prepare(request, self.root / "next-prepared.json")
            self.assertEqual(artifact, prepared)
            catalog.install(request, prepared)
            self.calls.clear()
            observed = catalog.observe("op-e2e")
        self.assertEqual(artifact["product_version"], observed["product_version"])
        self.assertEqual(artifact["image_digest"], observed["image_digest"])
        self.assertEqual(1, sum("image" in command for command in self.calls))

    def test_catalog_rejects_unknown_revisions_and_ambiguous_actual_image(self):
        configuration, artifact, reference, image_id = self.catalog()
        catalog = OpDeploymentCatalog(configuration)
        request = create_deployment(
            REGISTRY, request_id="unknown", driver_sha=SHA, environment="op-e2e", product_version="5" * 40,
        )
        with patch("op_deployment.subprocess.run") as docker:
            with self.assertRaisesRegex(ContractError, "unregistered_op_revision"):
                catalog.prepare(request, self.root / "unknown.json")
            docker.assert_not_called()
        configuration["revisions"][artifact["product_version"]]["image_id"] = IMAGE_ID
        with self.assertRaisesRegex(ContractError, "ambiguous_op_revision_image"):
            OpDeploymentCatalog(configuration)
        self.state["image_id"] = "sha256:" + "6" * 64
        with patch("op_deployment.subprocess.run", self.docker):
            with self.assertRaisesRegex(ContractError, "unregistered_installed_op_image"):
                catalog.observe("op-e2e")

    def test_observer_cli_can_return_safe_identity_to_executor_stdout(self):
        configuration = self.root / "operator.json"
        configuration.write_text(json.dumps(self.configuration))
        configuration.chmod(0o600)
        output = io.StringIO()
        with patch("op_deployment.subprocess.run", self.docker), redirect_stdout(output):
            code = main(["--configuration", str(configuration), "observe", "--environment", "op-e2e"])
        self.assertEqual(0, code)
        record = json.loads(output.getvalue())
        self.assertEqual("op-e2e", record["environment"])
        self.assertEqual(SHA, record["product_version"])
        self.assertNotIn("artifact_receipt", record)
        self.assertNotIn("compose_file", record)
        self.assertFalse(any("up" in command for command in self.calls))

    def test_mutable_tag_cannot_be_registered(self):
        with self.assertRaisesRegex(ContractError, "unpinned_op_image"):
            OpDeployment(self.configuration | {"image_reference": "ghcr.io/tapstate/tapstate:latest"})


if __name__ == "__main__":
    unittest.main()
