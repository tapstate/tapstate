"""Reject unpinned payloads, remote targets and incorrect runner observations."""

import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from plan import ContractError
from runner_cloud_fixture import bundle, local_target_configuration, observation, operate


BACKEND = "a" * 40
COMPONENTS = {"backend": BACKEND, "runtime": BACKEND, "web": "b" * 40,
              "console": "c" * 40, "control-plane": "d" * 40}


def write(path, value, mode=0o600):
    path.write_text(value if isinstance(value, str) else json.dumps(value))
    path.chmod(mode)
    return path


class RunnerCloudFixtureTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name).resolve()
        self.payload = self.root / "bundle"
        self.payload.mkdir()
        self.launcher = write(self.payload / "launch", "#!/bin/sh\nexit 9\n", 0o700)
        self.manifest = {"schema": 1, "kind": "real-cloud-stack", "components": COMPONENTS,
                         "entrypoint": "launch", "files": {
                             "launch": hashlib.sha256(self.launcher.read_bytes()).hexdigest()}}
        self.path = write(self.payload / "manifest.json", self.manifest)
        self.digest = hashlib.sha256(self.path.read_bytes()).hexdigest()

    def test_changed_payload_is_rejected_before_invocation(self):
        self.launcher.write_text("#!/bin/sh\nexit 0\n")
        with self.assertRaisesRegex(ContractError, "fixture_file_digest_mismatch"):
            bundle(self.path, BACKEND, self.digest)

    def test_an_unlisted_helper_cannot_influence_the_launcher(self):
        write(self.payload / "helper.py", "pass\n")
        with self.assertRaisesRegex(ContractError, "unlisted_fixture_bundle_file"):
            bundle(self.path, BACKEND, self.digest)

    def test_rejects_a_different_expected_backend(self):
        with self.assertRaisesRegex(ContractError, "fixture_bundle_revision_mismatch"):
            bundle(self.path, "e" * 40, self.digest)

    def test_manifest_hash_must_come_from_the_caller(self):
        with self.assertRaisesRegex(ContractError, "fixture_bundle_digest_mismatch"):
            bundle(self.path, BACKEND, "f" * 64)

    def observed(self):
        root = self.root / "running"
        root.mkdir(mode=0o700)
        certificate = write(root / "ca.pem", "fixture certificate bytes")
        profile = {"account_kind": "test", "organization_id": "1" * 24, "cluster_id": "2" * 24,
                   "api_url": "https://localhost:8443", "console_url": "https://localhost:8444",
                   "control_plane_url": "http://127.0.0.1:8081", "local_fixture": {
                       "aliases": [], "ca_file": str(certificate)},
                   "mysql_fixture": {"host": "127.0.0.1", "port": 3306, "database": "fixture"},
                   "mysql_control": {"host": "localhost", "port": 3306, "database": "fixture"},
                   "mongo_observer_uri": "mongodb://localhost:27017/fixture?directConnection=true",
                   "mongo_control_uri": "mongodb://127.0.0.1:27017/fixture?directConnection=true"}
        write(root / "profile.json", profile)
        installed = {"environment": "cloud-runner", "profile": "cloud", "deployment_id": "runner-1",
                     "generation": "boot-1", "product_version": BACKEND, "image_digest": "sha256:" + "e" * 64,
                     "components": COMPONENTS, "healthy": True}
        value = {"execution_id": "run-1", "deployment": installed,
                 "profile": "profile.json", "storage_kind": "local-mongo"}
        return root, profile, value

    def test_remote_control_plane_is_rejected(self):
        root, profile, value = self.observed()
        profile["control_plane_url"] = "https://production.example:443"
        write(root / "profile.json", profile)
        with self.assertRaisesRegex(ContractError, "nonlocal_fixture_origin"):
            observation(root, value, self.manifest, "run-1")

    def test_local_observation_preserves_the_exact_installed_record(self):
        root, _, value = self.observed()
        installed, profile = observation(root, value, self.manifest, "run-1")
        self.assertEqual(value["deployment"], installed)
        self.assertEqual(root / "profile.json", profile)
        self.assertNotIn("status", installed)

    def test_observed_components_must_match_the_pinned_bundle(self):
        root, _, value = self.observed()
        value["deployment"]["components"] = COMPONENTS | {"web": "f" * 40}
        with self.assertRaisesRegex(ContractError, "fixture_installed_revision_mismatch"):
            observation(root, value, self.manifest, "run-1")

    def test_local_storage_observer_cannot_point_at_a_remote_database(self):
        root, profile, value = self.observed()
        profile["mongo_observer_uri"] = "mongodb://database.example:27017/customer"
        write(root / "profile.json", profile)
        with self.assertRaisesRegex(ContractError, "nonlocal_fixture_database"):
            observation(root, value, self.manifest, "run-1")

    def test_connector_control_endpoints_must_belong_to_the_local_fixture(self):
        cases = (
            ("mysql_control", {"host": "production.example", "port": 3306, "database": "fixture"},
             "nonlocal_fixture_database"),
            ("mysql_control", {"host": "mysql-sidecar", "port": 3306, "database": "fixture"},
             "nonlocal_fixture_database"),
            ("mysql_control", {"host": "localhost", "port": 3306, "database": "other"},
             "fixture_source_database_mismatch"),
            ("mysql_control", {"host": "localhost", "port": 3306, "database": "fixture",
                               "jdbcUrl": "jdbc:mysql://production.example/fixture"},
             "unsupported_fixture_source_configuration"),
            ("mysql_fixture", {"host": "localhost", "port": 3306, "database": "fixture",
                               "unix_socket": "/unregistered/database.sock"},
             "unsupported_fixture_source_configuration"),
            ("mongo_control_uri", "mongodb://production.example:27017/fixture", "nonlocal_fixture_database"),
            ("mongo_control_uri", "mongodb+srv://production.example/fixture", "invalid_fixture_target_configuration"),
            ("mongo_control_uri", "mongodb://localhost:27017/other?directConnection=true",
             "fixture_target_database_mismatch"),
            ("mongo_control_uri", "mongodb://localhost:27017/fixture?proxyHost=production.example",
             "redirected_fixture_database"),
        )
        root, profile, value = self.observed()
        for key, replacement, reason in cases:
            with self.subTest(key=key, reason=reason):
                changed = profile | {key: replacement}
                write(root / "profile.json", changed)
                with self.assertRaisesRegex(ContractError, reason):
                    observation(root, value, self.manifest, "run-1")

    def test_real_managed_target_readback_requires_local_address_and_same_database(self):
        local = {"uri": "mongodb://localhost:27017/fixture?directConnection=true", "database": "fixture"}
        self.assertEqual("fixture", local_target_configuration(local, "fixture"))
        self.assertEqual("fixture", local_target_configuration(
            {"uri": "mongodb://[::1]:27017/fixture?directConnection=true"}))
        for configuration, reason in (
            ({"database": "fixture"}, "invalid_fixture_target_configuration"),
            ({"uri": "mongodb://production.example/fixture"}, "nonlocal_fixture_database"),
            ({"uri": "mongodb://localhost:27017/other?directConnection=true"}, "fixture_target_database_mismatch"),
            ({"uri": "mongodb://localhost:27017/fixture"}, "runner_fixture_requires_direct_mongo"),
            ({"uri": "mongodb://localhost:27017,127.0.0.1:27018/fixture?directConnection=true"},
             "runner_fixture_requires_direct_mongo"),
        ):
            with self.subTest(reason=reason):
                with self.assertRaisesRegex(ContractError, reason):
                    local_target_configuration(configuration, "fixture")

    def test_runner_fixture_cannot_select_hosted_atlas_as_local_storage(self):
        root, _, value = self.observed()
        with self.assertRaisesRegex(ContractError, "runner_fixture_requires_local_storage"):
            observation(root, value | {"storage_kind": "hosted-atlas"}, self.manifest, "run-1")

    def test_failed_start_keeps_identity_and_cannot_repeat_its_write(self):
        root = self.root / "failed"
        with patch("runner_cloud_fixture.sys.platform", "linux"), patch(
                "runner_cloud_fixture.subprocess.run", return_value=subprocess.CompletedProcess([], 9)) as run:
            with self.assertRaisesRegex(ContractError, "runner_fixture_operation_failed"):
                operate("start", self.path, self.digest, BACKEND, root, "run-1", 30)
            self.assertTrue((root / "fixture-owner.json").is_file())
            self.assertTrue((root / "start-requested.json").is_file())
            with self.assertRaises(FileExistsError):
                operate("start", self.path, self.digest, BACKEND, root, "run-1", 30)
            self.assertEqual(1, run.call_count)


if __name__ == "__main__":
    unittest.main()
