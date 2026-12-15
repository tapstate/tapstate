"""Check isolated execution, evidence and fixture paths for runner-owned Cloud."""

import io
import json
from pathlib import Path
import tarfile
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from plan import CATALOG_PATH, ContractError, read_json
from request import CONFIG_PATH, RUNNER_CLOUD, create_request
from runner_cloud import execute, extract_bundle, file_digest, seal_failure_evidence

REVISION = "a" * 40


class RunnerCloudTest(unittest.TestCase):
    def request(self, **values):
        args = {
            "trigger": "manual", "request_id": "19", "driver_sha": REVISION,
            "main_sha": REVISION, "test_config": "api",
        }
        return create_request(read_json(CATALOG_PATH), read_json(CONFIG_PATH), **(args | values))

    @staticmethod
    def bundle(path, name="manifest.json"):
        with tarfile.open(path, "w:gz") as file:
            item = tarfile.TarInfo(name)
            item.size = 2
            file.addfile(item, io.BytesIO(b"{}"))

    def test_missing_artifact_marks_only_runner_rows_blocked(self):
        plan = self.request(trigger="daily", request_id=None, test_config=None, day="2026-12-15",
                            runner_cloud_daily=True)
        with TemporaryDirectory() as folder:
            result = execute(plan, None, None, Path(folder), "19-1")
            self.assertEqual([], list(Path(folder).iterdir()))
        self.assertEqual({"blocked": 2}, result["counts"])
        self.assertTrue(all(row["environment"] == RUNNER_CLOUD for row in result["results"]))

    def test_archive_validation_rejects_changed_bytes_and_traversal(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            archive = root / "fixture.tar.gz"
            destination = root / "bundle"
            destination.mkdir()
            self.bundle(archive, "../manifest.json")
            with self.assertRaisesRegex(ContractError, "runner_cloud_bundle_digest_mismatch"):
                extract_bundle(archive, "0" * 64, destination)
            with self.assertRaisesRegex(ContractError, "invalid_runner_cloud_bundle_path"):
                extract_bundle(archive, file_digest(archive), destination)
            self.assertFalse((root / "manifest.json").exists())

    def test_runner_scope_admission_and_cleanup_use_the_same_fixture(self):
        effects = []
        deployment = {
            "deployment_id": "cloud-19-1", "generation": "first", "environment": RUNNER_CLOUD,
            "profile": "cloud", "healthy": True, "product_version": REVISION, "image_digest": "sha256:" + "f" * 64,
            "components": dict.fromkeys(("backend", "web", "console", "control-plane", "runtime"), REVISION),
        }

        class Fixture:
            def __init__(self, manifest, digest, version, root, execution_id):
                case.assertEqual(file_digest(manifest), digest)
                case.assertEqual(REVISION, version)
                case.assertEqual("19-1", execution_id)
                root.mkdir(mode=0o700)
                self.profile = root / "profile.json"
                self.profile.write_text('{"local_fixture": {}}', encoding="utf-8")
                self.profile.chmod(0o600)

            def start(self):
                effects.append("start")
                return self.profile, deployment

            def observe(self):
                effects.append("observe")
                return deployment

            def stop(self):
                effects.append("stop")

        def driver(profile, context, journal, edition):
            effects.append("scenario")
            case.assertEqual("cloud", edition)
            lease = read_json(context)
            case.assertEqual("pipeline.full-cdc/cloud-local", lease["instance_id"])
            journal.write_text(json.dumps({"stage": "registered", **lease, "user": "protected"}) +
                               '\n{"stage":"completed"}\n', encoding="utf-8")
            return lease["instance_id"]

        case = self
        with TemporaryDirectory() as folder:
            root = Path(folder)
            archive = root / "fixture.tar.gz"
            self.bundle(archive)
            with patch("executor.scenario_drivers", return_value={"pipeline.full-cdc": driver}):
                result = execute(self.request(), archive, file_digest(archive), root, "19-1", factory=Fixture)
        self.assertEqual(["start", "observe", "scenario", "observe", "stop"], effects)
        self.assertTrue(result["passed"])
        self.assertEqual("confirmed", result["runner_cleanup"])
        self.assertEqual({"pipeline.full-cdc/cloud-local": ["registered", "completed"]}, result["observed_stages"])
        self.assertNotIn("protected", json.dumps(result))

    def test_failure_snapshot_precedes_cleanup_and_contains_only_selected_files(self):
        effects = []

        class BrokenFixture:
            def __init__(self, manifest, digest, version, root, execution_id):
                self.root = root

            def start(self):
                diagnostics = self.root / "diagnostics"
                diagnostics.mkdir(parents=True)
                (diagnostics / "cluster.log").write_text("protected debug output")
                (diagnostics / "console.log").symlink_to(diagnostics / "cluster.log")
                (self.root / "profile.json").write_text("private profile")
                return self.root / "profile.json", {}

            def stop(self):
                effects.append("stop")

        def seal(mode, source, destination, context, key):
            effects.append("snapshot")
            self.assertEqual("seal", mode)
            self.assertEqual("tapstate/tapstate:19-1:product-e2e-runner-cloud-evidence", context)
            with tarfile.open(source) as archive:
                self.assertEqual(["fixture/diagnostics/cluster.log"], archive.getnames())
            destination.write_bytes(b"sealed output")

        with TemporaryDirectory() as folder:
            root = Path(folder)
            archive = root / "fixture.tar.gz"
            self.bundle(archive)
            destination = root / "evidence.tar.gz.enc"
            with patch("runner_cloud.artifact_transform", side_effect=seal):
                result = execute(self.request(), archive, file_digest(archive), root, "19-1", factory=BrokenFixture,
                                 snapshot=lambda job: seal_failure_evidence(job, destination, "19-1", "ignored"))
            self.assertTrue(destination.is_file())
        self.assertEqual(["snapshot", "stop"], effects)
        self.assertEqual("sealed", result["failure_evidence"])
        self.assertFalse(result["passed"])
        self.assertNotIn("protected", json.dumps(result))


if __name__ == "__main__":
    unittest.main()
