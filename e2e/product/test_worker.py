"""Verify the protected worker reads an existing installation once per request."""

import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from plan import CATALOG_PATH, ContractError, read_json
from request import CONFIG_PATH, create_request
from store import Store
from worker import process

DRIVER, REVISION = "6" * 40, "7" * 40
OP = "op-e2e"
IDENTITY = {
    "environment": OP, "profile": "op", "deployment_id": "candidate",
    "generation": "first", "product_version": REVISION, "image_digest": "sha256:" + "8" * 64,
    "components": {"backend": REVISION, "web": "9" * 40}, "healthy": True,
}
class WorkerHandoffTest(unittest.TestCase):
    def test_installed_environment_can_be_tested_without_deployment_and_is_not_replayed(self):
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            observation = root / "identity.json"
            api_url = "http://127.0.0.1:8080"
            observation.write_text(json.dumps({"deployment": IDENTITY, "target": {"api_url": api_url}}),
                                   encoding="utf-8")
            profile = root / "private-profile.json"
            profile.write_text(json.dumps({"api_url": api_url}), encoding="utf-8")
            profile.chmod(0o600)
            command = [sys.executable, "-c", "import sys; print(open(sys.argv[1]).read())", str(observation)]
            config = {"driver_sha": DRIVER, "environments": {OP: {
                "profile": str(root / "private-profile.json"), "observer": command,
                "edition": "op", "nonproduction": True, "exclusive": True,
            }}}
            request = create_request(
                read_json(CATALOG_PATH), read_json(CONFIG_PATH), request_id="11",
                driver_sha=DRIVER, environment=OP, expected_version=REVISION, test_config="api",
            )
            calls = []

            def driver(profile, lease_path, journal, edition):
                lease = read_json(lease_path)
                calls.append((edition, lease["instance_id"]))
                journal.write_text(json.dumps({"stage": "registered", **lease}) +
                                   '\n{"stage":"completed"}\n', encoding="utf-8")
                return lease["instance_id"]

            with patch("executor.scenario_drivers", return_value={"pipeline.full-cdc": driver}):
                store = Store(root / "state.sqlite")
                first = process("test", request, store, root, config)
                replay = process("test", request, store, root, config)
                with self.assertRaisesRegex(ContractError, "invalid_workflow_request"):
                    process("deployment", request, store, root, config)
            self.assertEqual(first, replay)
            self.assertEqual([("op", "pipeline.full-cdc/op")], calls)
            self.assertEqual("manual", first["test_report"]["trigger"])
            self.assertEqual("candidate", first["test_report"]["results"][0]["deployment_id"])
            self.assertTrue(first["test_report"]["passed"])


if __name__ == "__main__":
    unittest.main()
