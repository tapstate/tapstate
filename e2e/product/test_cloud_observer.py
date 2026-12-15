"""Verify Cloud observations with a simulated protected read-only operator."""

from contextlib import redirect_stderr, redirect_stdout
import io
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from cloud_observer import CloudObserver, main
from plan import ContractError

SHA = "a" * 40
ORG = "1" * 24
CLUSTER = "2" * 24
BINDING = "3" * 64
API_URL = "https://cluster.example.test"


class CloudObserverTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.operator = self.root / "observer"
        self.operator.write_text("not executed")
        self.operator.chmod(0o700)
        self.config = {
            "environment": "cloud-e2e", "profile": "cloud", "nonproduction": True, "exclusive": True,
            "api_url": API_URL, "organization_id": ORG, "cluster_id": CLUSTER, "hosted_atlas_binding_sha256": BINDING,
            "observer_command": [str(self.operator)],
        }
        self.record = {
            "environment": "cloud-e2e", "profile": "cloud", "deployment_id": "cloud-fixture",
            "generation": "4" * 64, "product_version": SHA, "image_digest": "sha256:" + "5" * 64,
            "components": {name: SHA for name in ("backend", "web", "console", "control-plane", "runtime")},
            "healthy": True,
        }
        self.observation = {
            "api_url": API_URL, "organization_id": ORG, "cluster_id": CLUSTER,
            "hosted_atlas_binding_sha256": BINDING, "deployment": self.record,
        }

    def operator_read(self, command, **kwargs):
        self.assertEqual([str(self.operator), "observe", "--organization-id", ORG, "--cluster-id", CLUSTER], command)
        self.assertEqual(subprocess.DEVNULL, kwargs["stdin"])
        return subprocess.CompletedProcess(command, 0, json.dumps(self.observation).encode())

    def test_returns_verified_installation_and_target_binding(self):
        with patch("cloud_observer.subprocess.run", self.operator_read):
            record = CloudObserver(self.config).observe("cloud-e2e")
        self.assertEqual(self.record, record["deployment"])
        self.assertEqual(API_URL, record["target"]["api_url"])

    def test_rejects_wrong_target_binding_or_incomplete_installation(self):
        for field, value in (("api_url", "https://foreign.example.test"),
                             ("organization_id", "6" * 24), ("cluster_id", "7" * 24),
                             ("hosted_atlas_binding_sha256", "8" * 64)):
            with self.subTest(field=field):
                original = self.observation[field]
                self.observation[field] = value
                with patch("cloud_observer.subprocess.run", self.operator_read):
                    with self.assertRaisesRegex(ContractError, "wrong_cloud_target"):
                        CloudObserver(self.config).observe("cloud-e2e")
                self.observation[field] = original
        del self.record["components"]["console"]
        with patch("cloud_observer.subprocess.run", self.operator_read):
            with self.assertRaisesRegex(ContractError, "wrong_cloud_deployment"):
                CloudObserver(self.config).observe("cloud-e2e")

    def test_rejects_untrusted_or_nonexclusive_registration(self):
        with self.assertRaisesRegex(ContractError, "unauthorized_cloud_environment"):
            CloudObserver(self.config | {"exclusive": False})
        self.operator.chmod(0o722)
        with self.assertRaisesRegex(ContractError, "untrusted_cloud_observer"):
            CloudObserver(self.config)

    def test_cli_only_returns_installed_identity_and_binding(self):
        config = self.root / "config.json"
        config.write_text(json.dumps(self.config))
        config.chmod(0o600)
        output, errors = io.StringIO(), io.StringIO()
        with patch("cloud_observer.subprocess.run", self.operator_read), redirect_stdout(output), redirect_stderr(errors):
            self.assertEqual(0, main(["--configuration", str(config), "--environment", "cloud-e2e"]))
        observation = json.loads(output.getvalue())
        self.assertEqual(self.record, observation["deployment"])
        self.assertEqual(ORG, observation["target"]["organization_id"])
        self.assertNotIn(str(self.operator), output.getvalue())
        self.assertEqual("", errors.getvalue())


if __name__ == "__main__":
    unittest.main()
