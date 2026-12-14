"""Verify candidate identity, independent deployment, and unknown-operation retention."""

import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from deployment import create_deployment, execute_deployment, finalize_deployment, validate_deployment
from plan import ContractError, read_json
from request import CONFIG_PATH

REGISTRY = read_json(CONFIG_PATH)
SHA = "a" * 40
WEB = "b" * 40
DIGEST = "sha256:" + "c" * 64
ARTIFACT = {
    "product_version": SHA,
    "image_digest": DIGEST,
    "components": {"backend": SHA, "web": WEB},
    "connector_digests": {"mysql": "sha256:" + "d" * 64},
    "producer": None,
}
RECORD = {
    "environment": "op-e2e", "profile": "op", "deployment_id": "op-10", "generation": "first",
    "product_version": SHA, "image_digest": DIGEST, "components": ARTIFACT["components"], "healthy": True,
}


class MemoryStore:
    def __init__(self):
        self.record = None
        self.original_record = None
        self.abandoned = False
        self.held = False
        self.completed = False
        self.started = []

    def freeze(self, request):
        return request

    def installed(self, environment, request_key):
        return self.original_record

    def abandon_preparation(self, environment, token):
        self.abandoned = True

    def begin(self, environment, request_key, purpose):
        self.started.append((environment, request_key, purpose))
        return None if self.completed else "lease"

    def install(self, environment, token, record):
        self.record = record
        self.original_record = record
        self.completed = True

    def hold(self, environment, token):
        self.held = True

    def deployment(self, environment):
        return self.record


class DeploymentTest(unittest.TestCase):
    def request(self, **values):
        inputs = dict(request_id="10", driver_sha=SHA, environment="op-e2e", product_version=SHA)
        return create_deployment(REGISTRY, **(inputs | values))

    def test_request_freezes_target_and_rejects_mutation(self):
        request = self.request()
        validate_deployment(request, REGISTRY)
        self.assertFalse(request["verify_after"])
        with self.assertRaisesRegex(ContractError, "deployment_request_or_registry_mismatch"):
            validate_deployment(request | {"product_version": WEB}, REGISTRY)
        with self.assertRaisesRegex(ContractError, "unregistered_environment"):
            self.request(environment="https://example.invalid")
        with self.assertRaisesRegex(ContractError, "unresolved_deployment_revision"):
            self.request(product_version="main")

    def test_health_component_and_generation_readbacks_are_required(self):
        request = self.request()
        self.assertEqual(RECORD, finalize_deployment(request, ARTIFACT, RECORD, RECORD))
        with self.assertRaisesRegex(ContractError, "environment_unavailable"):
            finalize_deployment(request, ARTIFACT, RECORD, RECORD | {"healthy": False})
        with self.assertRaisesRegex(ContractError, "deployment_changed_during_verification"):
            finalize_deployment(request, ARTIFACT, RECORD, RECORD | {"generation": "second"})
        with self.assertRaisesRegex(ContractError, "installed_artifact_mismatch"):
            wrong = RECORD | {"components": {"backend": SHA, "web": "e" * 40}}
            finalize_deployment(request, ARTIFACT, wrong, wrong)
        with self.assertRaisesRegex(ContractError, "invalid_deployment_components"):
            finalize_deployment(request, ARTIFACT | {"components": {"backend": SHA}}, RECORD, RECORD)

    def test_exact_producer_and_connector_provenance_are_required(self):
        producer = {"run_id": 10, "attempt": 1, "workflow": ".github/workflows/nightly-feature-test.yml", "source_sha": SHA}
        request = self.request(producer=producer)
        with self.assertRaisesRegex(ContractError, "deployment_producer_mismatch"):
            finalize_deployment(request, ARTIFACT, RECORD, RECORD)
        with self.assertRaisesRegex(ContractError, "invalid_connector_provenance"):
            finalize_deployment(self.request(), ARTIFACT | {"connector_digests": {}}, RECORD, RECORD)
        with self.assertRaisesRegex(ContractError, "invalid_producer_identity"):
            self.request(producer=producer | {"workflow": ".github/workflows/untrusted.yml"})

    def test_fixed_adapter_actions_and_replay_do_not_repeat_install(self):
        store = MemoryStore()
        calls = []
        config = {"environment": "op-e2e", "profile": "op", "nonproduction": True,
                  "deployment_adapter": ["/usr/local/bin/operator"]}

        def adapter(command, **kwargs):
            calls.append(command[1])
            if command[1] == "prepare":
                self.assertEqual([], store.started)
            if command[1] == "install":
                self.assertEqual([("op-e2e", "deploy-10", "deployment")], store.started)
            if "--output" in command:
                output = Path(command[command.index("--output") + 1])
                output.write_text(json.dumps(ARTIFACT if command[1] == "prepare" else RECORD))
                output.chmod(0o600)
            return subprocess.CompletedProcess(command, 0)

        with tempfile.TemporaryDirectory() as folder, patch("deployment.subprocess.run", adapter):
            self.assertEqual(RECORD, execute_deployment(self.request(), REGISTRY, config, store, folder))
            self.assertEqual(RECORD, execute_deployment(self.request(), REGISTRY, config, store, folder))
        self.assertEqual(["prepare", "install", "observe", "observe"], calls)
        self.assertFalse(store.held)

    def test_replay_returns_original_deployment_after_a_later_install(self):
        store = MemoryStore()
        store.completed = True
        store.original_record = RECORD
        store.record = RECORD | {"deployment_id": "replacement", "generation": "second"}
        config = {"environment": "op-e2e", "profile": "op", "nonproduction": True,
                  "deployment_adapter": ["/usr/local/bin/operator"]}
        with tempfile.TemporaryDirectory() as folder, patch("deployment.subprocess.run") as adapter:
            self.assertEqual(RECORD, execute_deployment(self.request(), REGISTRY, config, store, folder))
            adapter.assert_not_called()

    def test_prepare_failure_does_not_acquire_the_environment_lease(self):
        store = MemoryStore()
        config = {"environment": "op-e2e", "profile": "op", "nonproduction": True,
                  "deployment_adapter": ["/usr/local/bin/operator"]}
        with tempfile.TemporaryDirectory() as folder, patch("deployment.subprocess.run") as adapter:
            adapter.return_value = subprocess.CompletedProcess([], 1)
            with self.assertRaisesRegex(ContractError, "deployment_adapter_failed"):
                execute_deployment(self.request(), REGISTRY, config, store, folder)
        self.assertEqual([], store.started)
        self.assertFalse(store.abandoned)
        self.assertFalse(store.held)
        self.assertIsNone(store.record)

    def test_unknown_install_preserves_lease_without_publishing_record(self):
        store = MemoryStore()
        config = {"environment": "op-e2e", "profile": "op", "nonproduction": True,
                  "deployment_adapter": ["/usr/local/bin/operator"]}

        def adapter(command, **kwargs):
            if command[1] == "prepare":
                output = Path(command[command.index("--output") + 1])
                output.write_text(json.dumps(ARTIFACT))
                output.chmod(0o600)
                return subprocess.CompletedProcess(command, 0)
            raise subprocess.TimeoutExpired(command, 5)

        with tempfile.TemporaryDirectory() as folder, patch("deployment.subprocess.run", adapter):
            with self.assertRaisesRegex(ContractError, "deployment_operation_unknown"):
                execute_deployment(self.request(), REGISTRY, config, store, folder)
        self.assertTrue(store.held)
        self.assertIsNone(store.record)
        self.assertFalse(store.completed)


if __name__ == "__main__":
    unittest.main()
