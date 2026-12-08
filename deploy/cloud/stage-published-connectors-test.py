#!/usr/bin/env python3
"""Published bundle selection and transfer must preserve exact release identities."""
import contextlib
import importlib.util
import io
import json
import os
import shutil
from pathlib import Path
import time
from types import SimpleNamespace
import unittest
from unittest.mock import call, patch


def load(name, filename):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(filename))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


PUBLISHED = load("published_connectors", "stage-published-connectors.py")
FIXTURES = load("published_connector_fixtures", "stage-connectors-test.py")


class PublishedConnectorsTest(unittest.TestCase):
    def setUp(self):
        self.fixture = FIXTURES.StageConnectorsTest(methodName="runTest")
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.selection = []
        for entry in self.fixture.entries:
            if entry["id"] in PUBLISHED.STAGE.PUBLISHED_ONPREM_IDS:
                artifact = "mssql-connector" if entry["id"] == "sqlserver" else entry["id"] + "-connector"
                self.selection.append({"id": entry["id"], "groupId": "io.tapdata", "artifactId": artifact,
                    "version": "2.5.0", "pdkApiVersion": entry["pdkApiVersion"], "sha256": entry["sha256"],
                    "url": "https://maven.example.test/" + entry["id"] + "-connector.jar"})

    def download(self, url, destination):
        shutil.copyfile(self.fixture.jars / url.rsplit("/", 1)[-1], destination)

    def test_cloud_stages_four_maven_coordinates_without_enterprise_inputs(self):
        selected = [entry for entry in self.selection if entry["id"] in PUBLISHED.STAGE.CLOUD_IDS]
        with patch.object(PUBLISHED, "download", side_effect=self.download) as downloaded:
            PUBLISHED.stage(Path("fixture-boot.jar"), "cloud", self.fixture.staged, selection=selected)
        lock = self.fixture.staged / "release/connectors.lock.json"
        entries, licenses = PUBLISHED.STAGE.read_lock(lock, PUBLISHED.STAGE.CLOUD_IDS)
        self.assertEqual(downloaded.call_count, 4)
        self.assertEqual(licenses, [])
        self.assertEqual({entry["id"] for entry in entries}, set(PUBLISHED.STAGE.CLOUD_IDS))
        self.assertTrue(all(entry["groupId"] == "io.tapdata" and entry["version"] == "2.5.0" for entry in entries))

    def test_download_uses_the_shared_512_mb_jar_limit(self):
        with patch.object(PUBLISHED.subprocess, "run", return_value=SimpleNamespace(returncode=0)) as curl:
            PUBLISHED.download("https://maven.example.test/db2-connector.jar", Path("db2-connector.jar"))
        command = curl.call_args.args[0]
        self.assertEqual(command[command.index("--max-filesize") + 1], "512000000")

    def test_op_download_timeout_preserves_safe_diagnostics(self):
        settings = {"TAPSTATE_OP_DOWNLOAD_TIMEOUT_SECONDS": "600", "TAPSTATE_OP_DOWNLOAD_DIAGNOSTICS": "1",
                    "TAPSTATE_OP_DOWNLOAD_RETRY": "0"}
        failure = SimpleNamespace(returncode=28, stdout=b"http=200 bytes=42",
                                  stderr=b"curl: (28) timed out at https://example.test/jar?token=secret")
        output = io.StringIO()
        with patch.dict(os.environ, settings), patch.object(PUBLISHED.subprocess, "run", return_value=failure) as curl:
            with contextlib.redirect_stderr(output), self.assertRaisesRegex(PUBLISHED.STAGE.StageError, "curl exit=28"):
                PUBLISHED.download("https://maven.example.test/db2-connector-2.11.0.jar", Path("db2-connector.jar"))
        command = curl.call_args.args[0]
        self.assertEqual(command[command.index("--max-time") + 1], "600")
        self.assertEqual(curl.call_args.kwargs["timeout"], 605)
        self.assertEqual(curl.call_count, 1)
        self.assertIn("http=200 bytes=42", output.getvalue())
        self.assertIn("curl: (28) timed out at [URL]", output.getvalue())
        self.assertNotIn("token=secret", output.getvalue())

    def test_retry_spaces_download_starts_at_least_thirty_seconds_apart(self):
        for elapsed, expected_delays in ((10, [call(20)]), (30, []), (35, [])):
            with self.subTest(elapsed=elapsed):
                destination = self.fixture.jars.parent / f"download-{elapsed}.jar"
                now = 0
                starts = []

                def curl(*args, **kwargs):
                    nonlocal now
                    self.assertFalse(destination.exists())
                    starts.append(now)
                    if len(starts) == 1:
                        destination.write_bytes(b"partial")
                        now += elapsed
                        return SimpleNamespace(returncode=92)
                    destination.write_bytes(b"complete")
                    return SimpleNamespace(returncode=0)

                def sleep(seconds):
                    nonlocal now
                    now += seconds

                with patch.dict(os.environ, {"TAPSTATE_OP_DOWNLOAD_RETRY": "1", "TAPSTATE_OP_DOWNLOAD_DIAGNOSTICS": "0"}), \
                        patch.object(PUBLISHED.subprocess, "run", side_effect=curl), \
                        patch.object(time, "monotonic", side_effect=lambda: now), \
                        patch.object(time, "sleep", side_effect=sleep) as delay, \
                        contextlib.redirect_stderr(io.StringIO()):
                    PUBLISHED.download("https://maven.example.test/mysql-connector.jar", destination)
                self.assertEqual(starts, [0, max(30, elapsed)])
                self.assertEqual(delay.call_args_list, expected_delays)
                self.assertEqual(destination.read_bytes(), b"complete")

    def test_persistent_failure_stops_after_five_total_attempts(self):
        destination = self.fixture.jars.parent / "download.jar"
        with patch.dict(os.environ, {"TAPSTATE_OP_DOWNLOAD_RETRY": "1", "TAPSTATE_OP_DOWNLOAD_DIAGNOSTICS": "0"}), \
                patch.object(PUBLISHED.subprocess, "run", return_value=SimpleNamespace(returncode=92)) as curl, \
                patch.object(time, "monotonic", return_value=0), \
                patch.object(time, "sleep") as sleep, contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaisesRegex(PUBLISHED.STAGE.StageError, "curl exit=92"):
                PUBLISHED.download("https://maven.example.test/mysql-connector.jar", destination)
        self.assertEqual(curl.call_count, 5)
        self.assertEqual(sleep.call_args_list, [call(30)] * 4)

    def test_retry_policy_distinguishes_transfer_and_http_failures(self):
        settings = {"TAPSTATE_OP_DOWNLOAD_RETRY": "1", "TAPSTATE_OP_DOWNLOAD_DIAGNOSTICS": "0"}
        cases = (
            (22, b"http=404", False),
            (22, b"http=401", False),
            (63, b"http=200", False),
            (60, b"http=000", False),
            (22, b"http=429", True),
            (22, b"http=503", True),
            (18, b"http=200", True),
        )
        for exit_code, metrics, retryable in cases:
            with self.subTest(exit_code=exit_code, metrics=metrics):
                destination = self.fixture.jars.parent / "policy.jar"
                failure = SimpleNamespace(returncode=exit_code, stdout=metrics)
                success = SimpleNamespace(returncode=0, stdout=b"http=200")
                destination.write_bytes(b"partial")
                with patch.dict(os.environ, settings), \
                        patch.object(PUBLISHED.subprocess, "run", side_effect=[failure, success]) as curl, \
                        patch.object(time, "monotonic", return_value=0), \
                        patch.object(time, "sleep") as sleep, contextlib.redirect_stderr(io.StringIO()):
                    if retryable:
                        PUBLISHED.download("https://maven.example.test/mysql-connector.jar", destination)
                    else:
                        with self.assertRaisesRegex(PUBLISHED.STAGE.StageError, f"curl exit={exit_code}"):
                            PUBLISHED.download("https://maven.example.test/mysql-connector.jar", destination)
                self.assertFalse(destination.exists())
                self.assertEqual(curl.call_count, 2 if retryable else 1)
                self.assertEqual(sleep.call_args_list, [call(30)] if retryable else [])
                command = curl.call_args.args[0]
                self.assertEqual(command[command.index("--write-out") + 1], "http=%{http_code}")

    def test_op_keeps_its_licenses_when_the_selection_matches_cloud(self):
        selected = [entry for entry in self.selection if entry["id"] in PUBLISHED.STAGE.CLOUD_IDS]
        with patch.object(PUBLISHED, "download", side_effect=self.download):
            included = PUBLISHED.stage(Path("fixture-boot.jar"), "op", self.fixture.staged,
                                       selection=selected, extra=("mongodb-atlas", "mysql", "postgres"))
        self.assertEqual(set(included), set(PUBLISHED.STAGE.CLOUD_IDS))
        lock = self.fixture.staged / "release/connectors.lock.json"
        _, licenses = PUBLISHED.STAGE.read_lock(lock, included, profile="op")
        self.assertEqual({entry["name"] for entry in licenses}, set(PUBLISHED.STAGE.REQUIRED_LICENSE_FILES))
        with self.assertRaisesRegex(PUBLISHED.STAGE.StageError, "companion license"):
            PUBLISHED.STAGE.read_lock(lock, profile="cloud")

    def test_onprem_includes_dummy_and_companion_terms_and_excludes_db2(self):
        with patch.object(PUBLISHED, "download", side_effect=self.download):
            PUBLISHED.stage(Path("fixture-boot.jar"), "onprem", self.fixture.staged, selection=self.selection)
        entries, licenses = PUBLISHED.STAGE.read_lock(self.fixture.staged / "release/connectors.lock.json",
                                                     PUBLISHED.STAGE.PUBLISHED_ONPREM_IDS)
        self.assertEqual(len(entries), 8)
        self.assertIn("dummy", {entry["id"] for entry in entries})
        self.assertNotIn("db2", {entry["id"] for entry in entries})
        self.assertEqual({entry["name"] for entry in licenses}, set(PUBLISHED.STAGE.REQUIRED_LICENSE_FILES))

    def test_cloud_and_onprem_reuse_verified_jars_by_digest(self):
        cache = self.fixture.root / "cached"
        cloud = [entry for entry in self.selection if entry["id"] in PUBLISHED.STAGE.CLOUD_IDS]
        boot = Path("fixture-boot.jar")
        with patch.object(PUBLISHED, "download", side_effect=self.download) as downloaded:
            PUBLISHED.stage(boot, "onprem", self.fixture.root / "cold", selection=self.selection, cache_dir=cache)
            self.assertEqual([args.args[0] for args in downloaded.call_args_list],
                             [entry["url"] for entry in self.selection])
            downloaded.reset_mock()
            PUBLISHED.stage(boot, "cloud", self.fixture.root / "cloud", selection=cloud, cache_dir=cache)
            PUBLISHED.stage(boot, "onprem", self.fixture.root / "warm", selection=self.selection, cache_dir=cache)
            downloaded.assert_not_called()
            self.assertEqual((self.fixture.root / "cold/release/connectors.lock.json").read_bytes(),
                             (self.fixture.root / "warm/release/connectors.lock.json").read_bytes())

            mysql = next(entry for entry in self.selection if entry["id"] == "mysql")
            postgres = next(entry for entry in self.selection if entry["id"] == "postgres")
            (cache / (mysql["sha256"] + ".jar")).unlink()
            PUBLISHED.stage(boot, "onprem", self.fixture.root / "missing", selection=self.selection, cache_dir=cache)
            self.assertEqual([args.args[0] for args in downloaded.call_args_list], [mysql["url"]])
            downloaded.reset_mock()

            self.fixture.make_jar("postgres", authentication="Beta")
            new_digest = next(entry["sha256"] for entry in self.fixture.entries if entry["id"] == "postgres")
            updated = [dict(entry, sha256=new_digest) if entry == postgres else entry for entry in self.selection]
            self.assertNotEqual(new_digest, postgres["sha256"])
            PUBLISHED.stage(boot, "onprem", self.fixture.root / "changed", selection=updated, cache_dir=cache)
            self.assertEqual([args.args[0] for args in downloaded.call_args_list], [postgres["url"]])
            self.assertFalse((cache / (postgres["sha256"] + ".jar")).exists())

    def test_corrupt_cached_jar_is_replaced_only_after_verification(self):
        cache = self.fixture.root / "cached"
        cache.mkdir()
        selected = [entry for entry in self.selection if entry["id"] in PUBLISHED.STAGE.CLOUD_IDS]
        mysql = next(entry for entry in selected if entry["id"] == "mysql")
        cached = cache / (mysql["sha256"] + ".jar")
        cached.write_bytes(b"corrupt")
        with patch.object(PUBLISHED, "download", side_effect=self.download):
            PUBLISHED.stage(Path("fixture-boot.jar"), "cloud", self.fixture.staged, selection=selected, cache_dir=cache)
        self.assertEqual(PUBLISHED.STAGE.sha256_and_size(cached)[0], mysql["sha256"])

    def test_op_stage_filters_read_jar_labels_and_keep_mongo_and_atlas(self):
        labels = {"mongodb": "GA", "mongodb-atlas": "GA", "mysql": " Ga ",
                  "postgres": "Beta", "oracle": None}
        for connector_id, label in labels.items():
            self.fixture.make_jar(connector_id, authentication=label)
        digests = {entry["id"]: entry["sha256"] for entry in self.fixture.entries}
        selected = [dict(entry, sha256=digests[entry["id"]])
                    for entry in self.selection if entry["id"] in labels]
        core = {"mongodb", "mongodb-atlas"}
        for stage, expected in ((None, set(labels)), ("ga", core | {"mysql"}),
                                ("beta", core | {"postgres"}), ("alpha", core | {"oracle"})):
            with self.subTest(stage=stage), patch.object(PUBLISHED, "download", side_effect=self.download):
                staged = self.fixture.root / f"op-{stage}"
                included = PUBLISHED.stage(Path("fixture-boot.jar"), "op", staged, selection=selected,
                                           extra=("mongodb-atlas", "mysql", "postgres", "oracle"), release_stage=stage)
                self.assertEqual(set(included), expected)
                self.assertEqual({path.name for path in (staged / "connectors").iterdir()},
                                 {f"{connector_id}-connector.jar" for connector_id in expected})

    def test_mismatched_digest_never_publishes_a_stage(self):
        selected = [entry for entry in self.selection if entry["id"] in PUBLISHED.STAGE.CLOUD_IDS]
        selected[0]["sha256"] = "f" * 64
        with patch.object(PUBLISHED, "download", side_effect=self.download):
            with self.assertRaisesRegex(PUBLISHED.STAGE.StageError, "SHA-256 differs"):
                PUBLISHED.stage(Path("fixture-boot.jar"), "cloud", self.fixture.staged, selection=selected)
        self.assertFalse(self.fixture.staged.exists())

    def test_missing_required_selection_never_downloads(self):
        with patch.object(PUBLISHED, "download") as downloaded:
            with self.assertRaisesRegex(PUBLISHED.STAGE.StageError, "incomplete"):
                PUBLISHED.stage(Path("fixture-boot.jar"), "cloud", self.fixture.staged, selection=[])
        downloaded.assert_not_called()
        self.assertFalse(self.fixture.staged.exists())


if __name__ == "__main__":
    unittest.main()
