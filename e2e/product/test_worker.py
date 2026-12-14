"""Verify a successful deployment hands off to the same durable test executor."""

import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from deployment import create_deployment
from plan import read_json
from request import CONFIG_PATH
from store import Store
from worker import process

DRIVER, REVISION = "6" * 40, "7" * 40
OP = "op-e2e"
IDENTITY = {
    "environment": OP, "profile": "op", "deployment_id": "candidate",
    "generation": "first", "product_version": REVISION, "image_digest": "sha256:" + "8" * 64,
    "components": {"backend": REVISION, "web": "9" * 40}, "healthy": True,
}
ADAPTER = """import json, os, pathlib, sys
root = pathlib.Path(sys.argv[1])
action = sys.argv[2]
identity = json.loads((root / "identity.json").read_text())
if action == "current":
    print(json.dumps(identity))
elif action == "install":
    with (root / "installs").open("a") as output:
        output.write("install\\n")
else:
    if action == "prepare":
        identity = {key: identity[key] for key in ("product_version", "image_digest", "components")}
        identity.update(connector_digests={"mysql": "sha256:" + "a" * 64}, producer=None)
    path = pathlib.Path(sys.argv[sys.argv.index("--output") + 1])
    with os.fdopen(os.open(path, os.O_CREAT | os.O_WRONLY | os.O_EXCL, 0o600), "w") as output:
        json.dump(identity, output)
"""


class WorkerHandoffTest(unittest.TestCase):
    def test_install_and_test_each_run_once_across_replay(self):
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "identity.json").write_text(json.dumps(IDENTITY), encoding="utf-8")
            adapter = root / "adapter.py"
            adapter.write_text(ADAPTER, encoding="utf-8")
            command = [sys.executable, str(adapter), str(root)]
            config = {"driver_sha": DRIVER, "environments": {OP: {
                "profile": str(root / "private-profile.json"), "observer": command + ["current"],
            }}}
            deployment = {"environment": OP, "profile": "op", "nonproduction": True,
                          "deployment_adapter": command}
            request = create_deployment(
                read_json(CONFIG_PATH), request_id="11", driver_sha=DRIVER, environment=OP,
                product_version=REVISION, verify_after=True, test_config="api",
            )
            calls = []

            def driver(profile, lease_path, journal, edition):
                lease = read_json(lease_path)
                calls.append((edition, lease["instance_id"]))
                journal.write_text(json.dumps({"stage": "registered", **lease}) +
                                   '\n{"stage":"completed"}\n', encoding="utf-8")
                return lease["instance_id"]

            with patch("executor.scenario_drivers", return_value={"pipeline.full-cdc": driver}):
                first = process("deployment", request, Store(root / "state.sqlite"), root, config, deployment)
                replay = process("deployment", request, Store(root / "state.sqlite"), root, config, deployment)
            self.assertEqual(first, replay)
            self.assertEqual("install\n", (root / "installs").read_text())
            self.assertEqual([("op", "pipeline.full-cdc/op")], calls)
            self.assertEqual("deployment", first["test_report"]["trigger"])
            self.assertEqual("candidate", first["test_report"]["results"][0]["deployment_id"])
            self.assertTrue(first["test_report"]["passed"])


if __name__ == "__main__":
    unittest.main()
