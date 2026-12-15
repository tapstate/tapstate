"""Verify read-only OP observations against simulated Docker responses."""

from contextlib import redirect_stderr, redirect_stdout
import io
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from op_observer import OpObserver, main
from plan import ContractError

SHA = "a" * 40
WEB = "b" * 40
IMAGE = "sha256:" + "c" * 64
REFERENCE = "ghcr.io/tapstate/tapstate@sha256:" + "d" * 64
CONTAINER = "e" * 64
PROJECT = "tapstate-e2e-fixture"


class OpObserverTest(unittest.TestCase):
    def setUp(self):
        self.config = {
            "environment": "op-e2e", "profile": "op", "nonproduction": True, "isolated": True,
            "initialization_ready": True, "project": PROJECT, "service": "server",
            "docker_context": "desktop-linux", "image_reference": REFERENCE,
            "api_url": "http://127.0.0.1:8080",
        }
        self.state = {
            "id": CONTAINER, "image": IMAGE, "running": True, "oom": False, "health": "healthy",
            "started": "2026-12-14T10:00:00.123456789Z", "project": PROJECT, "service": "server",
            "network": PROJECT + "_default", "privileged": False, "pid": "", "devices": None,
            "ports": {"8080/tcp": [{"HostIp": "127.0.0.1", "HostPort": "8080"}]},
            "mounts": [{"type": "volume", "name": PROJECT + "_state"}],
        }
        self.image = {"id": IMAGE, "digests": [REFERENCE], "backend": SHA, "web": WEB}
        self.volume = {"name": PROJECT + "_state", "project": PROJECT}
        self.calls = []

    def docker(self, command, **kwargs):
        self.calls.append(command)
        self.assertEqual(["docker", "--context", "desktop-linux"], command[:3])
        self.assertEqual(subprocess.DEVNULL, kwargs["stdin"])
        args = command[3:]
        if args[0] == "ps":
            self.assertIn("label=com.docker.compose.project=" + PROJECT, args)
            self.assertIn("label=com.docker.compose.service=server", args)
            result = CONTAINER
        elif args[0] == "inspect":
            self.assertEqual(CONTAINER, args[-1])
            result = json.dumps(self.state)
        elif args[:2] == ["image", "inspect"]:
            self.assertEqual(IMAGE, args[-1])
            result = json.dumps(self.image)
        elif args[:2] == ["volume", "inspect"]:
            self.assertEqual(PROJECT + "_state", args[-1])
            result = json.dumps(self.volume)
        else:
            self.fail("Unexpected Docker operation")
        return subprocess.CompletedProcess(command, 0, result.encode())

    def test_observes_only_the_registered_existing_installation(self):
        with patch("op_observer.subprocess.run", self.docker):
            observation = OpObserver(self.config).observe("op-e2e")
        self.assertEqual({"api_url": self.config["api_url"]}, observation["target"])
        record = observation["deployment"]
        self.assertEqual(SHA, record["product_version"])
        self.assertEqual({"backend": SHA, "web": WEB}, record["components"])
        self.assertEqual(REFERENCE.split("@")[1], record["image_digest"])
        self.assertTrue(record["healthy"])
        self.assertEqual(4, len(self.calls))

    def test_rejects_unhealthy_foreign_or_shared_resources(self):
        original = self.state.copy()
        for changes, reason in (
            ({"oom": True}, "op_environment_unhealthy"),
            ({"project": "production"}, "wrong_op_container"),
            ({"network": "host"}, "unsafe_op_container"),
            ({"privileged": True}, "unsafe_op_container"),
            ({"ports": {"8080/tcp": [{"HostIp": "0.0.0.0"}]}}, "nonlocal_op_port"),
            ({"ports": {"8080/tcp": [{"HostIp": "127.0.0.1", "HostPort": "9191"}]}}, "wrong_op_api_port"),
            ({"mounts": [{"type": "bind", "name": ""}]}, "unregistered_op_volume"),
        ):
            with self.subTest(reason=reason):
                self.state = original | changes
                with patch("op_observer.subprocess.run", self.docker):
                    with self.assertRaisesRegex(ContractError, reason):
                        OpObserver(self.config).observe("op-e2e")
        self.state = original
        self.volume["project"] = "foreign"
        with patch("op_observer.subprocess.run", self.docker):
            with self.assertRaisesRegex(ContractError, "wrong_op_volume_owner"):
                OpObserver(self.config).observe("op-e2e")

    def test_rejects_mutable_or_unmatched_images_and_registration(self):
        with self.assertRaisesRegex(ContractError, "unauthorized_op_environment"):
            OpObserver(self.config | {"nonproduction": False})
        with self.assertRaisesRegex(ContractError, "invalid_op_registration"):
            OpObserver(self.config | {"image_reference": "ghcr.io/tapstate/tapstate:latest"})
        self.image["digests"] = []
        with patch("op_observer.subprocess.run", self.docker):
            with self.assertRaisesRegex(ContractError, "installed_image_mismatch"):
                OpObserver(self.config).observe("op-e2e")

    def test_cli_requires_private_configuration_and_prints_only_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            config = Path(directory) / "config.json"
            config.write_text(json.dumps(self.config))
            config.chmod(0o600)
            output, errors = io.StringIO(), io.StringIO()
            with patch("op_observer.subprocess.run", self.docker), redirect_stdout(output), redirect_stderr(errors):
                self.assertEqual(0, main(["--configuration", str(config), "--environment", "op-e2e"]))
            self.assertEqual(SHA, json.loads(output.getvalue())["deployment"]["product_version"])
            self.assertEqual("", errors.getvalue())
            config.chmod(0o644)
            with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                self.assertEqual(2, main(["--configuration", str(config), "--environment", "op-e2e"]))


if __name__ == "__main__":
    unittest.main()
