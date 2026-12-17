#!/usr/bin/env python3
"""Cache coordination must preserve verified bytes and trusted producer identities."""

import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
import unittest
from unittest.mock import patch


def load(name, filename):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(filename))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


CACHE = load("connector_cache", "stage-published-connectors-cache.py")
FIXTURES = load("connector_cache_fixtures", "stage-published-connectors-test.py")


class RepositoryApiTest(unittest.TestCase):
    def test_repository_metadata_uses_the_route_without_a_trailing_slash(self):
        with patch.object(CACHE, "command", return_value='{"default_branch":"main"}') as command:
            self.assertEqual({"default_branch": "main"}, CACHE.api("owner/repo", ""))
        command.assert_called_once_with(["gh", "api", "repos/owner/repo"], input_text=None)

    def test_repository_subresource_keeps_its_path(self):
        with patch.object(CACHE, "command", return_value='{"id":7}') as command:
            self.assertEqual({"id": 7}, CACHE.api("owner/repo", "actions/runs/7"))
        command.assert_called_once_with(["gh", "api", "repos/owner/repo/actions/runs/7"], input_text=None)


class CacheFillTest(unittest.TestCase):
    def setUp(self):
        self.fixture = FIXTURES.PublishedConnectorsTest(methodName="runTest")
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.entry = self.fixture.selection[0]
        self.cache = self.fixture.fixture.root / "cache"
        self.cache.mkdir()

    def test_three_independent_fill_jobs_recheck_after_acquiring_the_digest_queue(self):
        # This models GitHub's per-digest concurrency with independent runner directories.
        # The production mutex is the workflow queue; an in-process lock is only the test boundary.
        queue = threading.Lock()
        remote = self.fixture.fixture.root / "remote"
        outputs = []

        def run():
            with tempfile.TemporaryDirectory() as temporary:
                local = Path(temporary) / "jar"
                with queue:
                    if remote.exists():
                        shutil.copytree(remote, local)
                    changed = CACHE.fill(self.entry, local)
                    if changed:
                        shutil.copytree(local, remote)
                    outputs.append(changed)
                    self.assertTrue(CACHE.verify_cached(self.entry, local))

        with patch.object(CACHE.PUBLISHED, "download", side_effect=self.fixture.download) as downloaded, \
                contextlib.redirect_stdout(io.StringIO()), ThreadPoolExecutor(max_workers=3) as workers:
            list(workers.map(lambda _: run(), range(3)))
        self.assertEqual([True, False, False], outputs)
        self.assertEqual(1, downloaded.call_count)

    def test_valid_same_sha_does_not_rewrite_or_download(self):
        with patch.object(CACHE.PUBLISHED, "download", side_effect=self.fixture.download), \
                contextlib.redirect_stdout(io.StringIO()):
            self.assertTrue(CACHE.fill(self.entry, self.cache))
        cached = self.cache / f"{self.entry['sha256']}.jar"
        before = cached.stat()
        original = cached.read_bytes()
        with patch.object(CACHE.PUBLISHED, "download") as downloaded:
            self.assertFalse(CACHE.fill(self.entry, self.cache))
        downloaded.assert_not_called()
        self.assertEqual(original, cached.read_bytes())
        self.assertEqual((before.st_ino, before.st_mtime_ns), (cached.stat().st_ino, cached.stat().st_mtime_ns))

    def test_corrupt_generation_requires_valid_replacement(self):
        cached = self.cache / f"{self.entry['sha256']}.jar"
        cached.write_bytes(b"bad-archive")
        with patch.object(CACHE.PUBLISHED, "download", side_effect=self.fixture.download) as downloaded, \
                contextlib.redirect_stdout(io.StringIO()):
            self.assertTrue(CACHE.fill(self.entry, self.cache))
            self.assertFalse(CACHE.fill(self.entry, self.cache))
        self.assertEqual(1, downloaded.call_count)
        self.assertTrue(CACHE.verify_cached(self.entry, self.cache))

    def test_original_bundle_bytes_seed_the_digest_cache_without_a_new_download(self):
        old = self.fixture.fixture.root / "bundle"
        old.mkdir()
        cached = old / f"{self.entry['sha256']}.jar"
        self.fixture.download(self.entry["url"], cached)
        original = cached.stat()
        with patch.object(CACHE.PUBLISHED, "download") as downloaded:
            self.assertTrue(CACHE.fill(self.entry, self.cache, old))
            self.assertFalse(CACHE.fill(self.entry, self.cache, old))
        downloaded.assert_not_called()
        self.assertTrue(CACHE.verify_cached(self.entry, self.cache))
        self.assertEqual((original.st_ino, original.st_mtime_ns), (cached.stat().st_ino, cached.stat().st_mtime_ns))

    def test_invalid_migration_seed_cannot_bypass_the_selected_digest(self):
        old = self.fixture.fixture.root / "bundle"
        old.mkdir()
        (old / f"{self.entry['sha256']}.jar").write_bytes(b"corrupt")
        with patch.object(CACHE.PUBLISHED, "download", side_effect=self.fixture.download) as downloaded, \
                contextlib.redirect_stdout(io.StringIO()):
            self.assertTrue(CACHE.fill(self.entry, self.cache, old))
        self.assertEqual(1, downloaded.call_count)
        self.assertTrue(CACHE.verify_cached(self.entry, self.cache))

    def test_failed_writer_leaves_no_published_bytes_and_next_writer_can_fill(self):
        def partial(url, destination):
            destination.write_bytes(b"partial")
            raise CACHE.PUBLISHED.STAGE.StageError("interrupted")

        with patch.object(CACHE.PUBLISHED, "download", side_effect=partial), \
                contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaisesRegex(CACHE.PUBLISHED.STAGE.StageError, "interrupted"):
                CACHE.fill(self.entry, self.cache)
        self.assertFalse(CACHE.verify_cached(self.entry, self.cache))
        with patch.object(CACHE.PUBLISHED, "download", side_effect=self.fixture.download), \
                contextlib.redirect_stdout(io.StringIO()):
            self.assertTrue(CACHE.fill(self.entry, self.cache))
        self.assertTrue(CACHE.verify_cached(self.entry, self.cache))

    def test_fill_keeps_other_digests_for_overlapping_selections(self):
        other = self.fixture.selection[1]
        with patch.object(CACHE.PUBLISHED, "download", side_effect=self.fixture.download) as downloaded, \
                contextlib.redirect_stdout(io.StringIO()):
            CACHE.fill(self.entry, self.cache)
            CACHE.fill(other, self.cache)
            downloaded.reset_mock()
            self.assertFalse(CACHE.fill(self.entry, self.cache))
            self.assertFalse(CACHE.fill(other, self.cache))
        downloaded.assert_not_called()
        self.assertTrue(CACHE.verify_cached(self.entry, self.cache))
        self.assertTrue(CACHE.verify_cached(other, self.cache))

    def test_untrusted_parent_cannot_populate_a_default_branch_cache(self):
        repository = dict(id=1, default_branch="main")
        parent = dict(id=7, run_attempt=1, head_branch="pull-request",
                      head_repository={"id": 1}, path=".github/workflows/nightly-feature-test.yml")
        with patch.dict(os.environ, {"GITHUB_REF": "refs/heads/main"}), \
                patch.object(CACHE, "api", side_effect=[repository, parent]), \
                patch.object(CACHE, "command") as download:
            with self.assertRaisesRegex(ValueError, "trusted default-branch"):
                CACHE.receive_parent("owner/repo", 7, 1, "onprem", self.cache)
        download.assert_not_called()

    def test_parent_attempt_profile_and_workflow_are_bound_before_download(self):
        repository = dict(id=1, default_branch="main")
        parent = dict(id=7, run_attempt=1, head_branch="main",
                      head_repository={"id": 1}, path=".github/workflows/nightly-feature-test.yml")
        for changes in (dict(id=8), dict(run_attempt=2), dict(head_repository={"id": 2}),
                        dict(path=".github/workflows/unrelated.yml")):
            with self.subTest(changes=changes), patch.dict(os.environ, {"GITHUB_REF": "refs/heads/main"}), \
                    patch.object(CACHE, "api", side_effect=[repository, dict(parent, **changes)]), \
                    patch.object(CACHE, "command") as download:
                with self.assertRaisesRegex(ValueError, "trusted default-branch"):
                    CACHE.receive_parent("owner/repo", 7, 1, "onprem", self.cache)
                download.assert_not_called()

    def test_plan_groups_identical_bytes_and_binds_the_prior_bundle_key(self):
        result = self.cache / "output.txt"
        with patch.dict(os.environ, {"GITHUB_OUTPUT": str(result)}), \
                patch.object(CACHE, "receive_parent", return_value=self.fixture.selection):
            CACHE.plan("owner/repo", 7, 1, "onprem", self.cache / "plan")
        output = json.loads(result.read_text().removeprefix("matrix="))
        expected = CACHE.hashlib.sha256(
            "".join(entry["sha256"] + "\n" for entry in sorted(
                self.fixture.selection, key=lambda entry: entry["sha256"])).encode()).hexdigest()
        self.assertEqual(len(self.fixture.selection), len(output["include"]))
        self.assertTrue(all(row["bundle_key"] == "published-connector-jars-v1-" + expected
                            for row in output["include"]))
        self.assertEqual({entry["sha256"] for entry in self.fixture.selection},
                         {row["sha256"] for row in output["include"]})

    def test_lost_dispatch_response_reuses_observed_fill_run(self):
        selection = self.cache / "selection.json"
        selection.write_text(json.dumps(self.fixture.selection))
        title = CACHE.fill_title(7, 1, "onprem")
        run = dict(id=9, status="completed", conclusion="failure", path=CACHE.WORKFLOW,
                   head_branch="main", display_title=title, event="workflow_dispatch")
        with patch.dict(os.environ, {"GITHUB_REF": "refs/heads/main"}), \
                patch.object(CACHE, "api", side_effect=[
                    {"default_branch": "main"}, subprocess.TimeoutExpired("gh", 30),
                    {"total_count": 1, "workflow_runs": [run]}, run]) as api:
            with self.assertRaisesRegex(ValueError, "fill 9 did not succeed"):
                CACHE.hydrate("owner/repo", 7, 1, "onprem", selection, self.cache)
        posts = [call for call in api.call_args_list if len(call.args) == 3]
        self.assertEqual(1, len(posts))

    def test_denied_dispatch_fails_without_waiting_or_local_recovery_download(self):
        selection = self.cache / "selection.json"
        selection.write_text(json.dumps(self.fixture.selection))
        refused = subprocess.CalledProcessError(1, "gh", stderr="Forbidden (HTTP 403)")
        with patch.dict(os.environ, {"GITHUB_REF": "refs/heads/main"}), \
                patch.object(CACHE, "api", side_effect=[{"default_branch": "main"}, refused]), \
                patch.object(CACHE.time, "sleep") as sleep, \
                patch.object(CACHE.PUBLISHED, "download") as download:
            with self.assertRaises(subprocess.CalledProcessError):
                CACHE.hydrate("owner/repo", 7, 1, "onprem", selection, self.cache)
        sleep.assert_not_called()
        download.assert_not_called()

    def hydrate_fixture(self, *, changed_receipt=None, changed_bytes=False):
        selection = self.cache / "selection.json"
        selection.write_text(json.dumps(self.fixture.selection))
        run = dict(id=9, status="completed", conclusion="success", path=CACHE.WORKFLOW,
                   head_branch="main", display_title=CACHE.fill_title(7, 1, "onprem"),
                   event="workflow_dispatch")
        entries = {entry["sha256"]: entry for entry in self.fixture.selection}

        def download(arguments, **kwargs):
            name = arguments[arguments.index("--name") + 1]
            digest = name.removeprefix("published-connector-jar-")
            entry = entries[digest]
            destination = Path(arguments[arguments.index("--dir") + 1])
            destination.mkdir()
            receipt = dict(entry)
            if changed_receipt:
                receipt.update(changed_receipt)
            (destination / "entry.json").write_text(json.dumps(receipt))
            jar = destination / f"{digest}.jar"
            self.fixture.download(entry["url"], jar)
            if changed_bytes:
                jar.write_bytes(b"invalid")
            return ""

        return selection, run, download

    def test_hydrate_logs_only_the_first_successful_lookup(self):
        selection, run, download = self.hydrate_fixture()
        queued = dict(run, status="queued", conclusion=None, created_at="2026-12-06T17:37:54Z")
        output = ("HTTP/2.0 200 OK\nX-Github-Request-Id: 1234:ABCD:5678\n"
                  "Set-Cookie: secret-value\n\n" + json.dumps(queued))
        responses = iter(['{"default_branch":"main"}', '{"workflow_run_id":9}', json.dumps(queued), json.dumps(run)])

        def respond(arguments, **kwargs):
            if arguments[:3] == ["gh", "run", "download"]:
                return download(arguments)
            response = next(responses)
            return output if "--include" in arguments else response

        with patch.dict(os.environ, {"GITHUB_REF": "refs/heads/main", "TAPSTATE_CACHE_SOURCE_SHA": "a" * 40}), \
                patch.object(CACHE, "command", side_effect=respond) as command, \
                patch.object(CACHE.time, "sleep") as wait, \
                contextlib.redirect_stderr(io.StringIO()) as stderr:
            CACHE.hydrate("owner/repo", 7, 1, "onprem", selection, self.cache)
        self.assertEqual(1, len(stderr.getvalue().splitlines()))
        calls = [call.args[0] for call in command.call_args_list]
        self.assertEqual(1, sum("--method" in args for args in calls))
        self.assertEqual(["gh", "api", "repos/owner/repo/actions/runs/9", "--include"], calls[2])
        self.assertEqual(["gh", "api", "repos/owner/repo/actions/runs/9"], calls[3])
        wait.assert_called_once()
        record = json.loads(stderr.getvalue().split(": ", 1)[1])
        self.assertEqual("a" * 40, record.pop("source_sha"))
        self.assertIn("lookup_at", record)
        self.assertEqual(
            {"parent_run": 7, "parent_attempt": 1, "profile": "onprem", "child_run": 9,
             "http_status": 200, "github_request_id": "1234:ABCD:5678",
             "child_created_at": "2026-12-06T17:37:54Z"},
            {key: value for key, value in record.items() if key != "lookup_at"})
        self.assertNotIn("secret-value", stderr.getvalue())

    def test_hydrate_retries_first_404_with_dispatch_id_and_uses_its_verified_artifacts(self):
        selection, run, download = self.hydrate_fixture()
        address = "repos/owner/repo/actions/runs/9"
        requests = iter([
            '{"default_branch":"main"}', '{"workflow_run_id":9}',
            subprocess.CalledProcessError(
                1, "gh", output="HTTP/2.0 404 Not Found\nX-Github-Request-Id: 1234:ABCD:5678\n\n{}"),
            "HTTP/2.0 200 OK\nX-Github-Request-Id: 1234:ABCD:5679\n\n" + json.dumps(run),
        ])

        def respond(arguments, **kwargs):
            if arguments[:3] == ["gh", "run", "download"]:
                return download(arguments)
            response = next(requests)
            if isinstance(response, Exception):
                raise response
            return response

        with patch.dict(os.environ, {"GITHUB_REF": "refs/heads/main"}), \
                patch.object(CACHE, "command", side_effect=respond) as command, \
                patch.object(CACHE.time, "sleep") as sleep, \
                contextlib.redirect_stderr(io.StringIO()) as stderr:
            CACHE.hydrate("owner/repo", 7, 1, "onprem", selection, self.cache)
        calls = [call.args[0] for call in command.call_args_list]
        self.assertEqual(1, sum("--method" in args for args in calls))
        self.assertEqual([["gh", "api", address, "--include"]] * 2, calls[2:4])
        self.assertTrue(all(args[:6] == ["gh", "run", "download", "9", "--repo", "owner/repo"]
                            for args in calls[4:]))
        self.assertEqual(len(self.fixture.selection), len(calls[4:]))
        sleep.assert_called_once_with(5)
        first, retry = stderr.getvalue().splitlines()
        self.assertIn("first run lookup", first)
        self.assertIn("run lookup retry", retry)
        first, retry = [json.loads(line.split(": ", 1)[1]) for line in (first, retry)]
        self.assertEqual((9, 404, "1234:ABCD:5678"),
                         (first["child_run"], first["http_status"], first["github_request_id"]))
        self.assertEqual((9, 200, "1234:ABCD:5679", 1),
                         (retry["child_run"], retry["http_status"], retry["github_request_id"], retry["lookup_retry"]))
        self.assertTrue(all(CACHE.verify_cached(entry, self.cache) for entry in self.fixture.selection))

    def test_hydrate_stops_retrying_persistent_404_at_the_visibility_deadline(self):
        selection, _, _ = self.hydrate_fixture()
        refused = subprocess.CalledProcessError(1, "gh", output="HTTP/2.0 404 Not Found\n\n{}")
        now = 100

        def sleep(seconds):
            nonlocal now
            now += seconds

        with patch.dict(os.environ, {"GITHUB_REF": "refs/heads/main"}), \
                patch.object(CACHE, "command", side_effect=[
                    '{"default_branch":"main"}', '{"workflow_run_id":9}', *[refused] * 6]) as command, \
                patch.object(CACHE.time, "monotonic", side_effect=lambda: now), \
                patch.object(CACHE.time, "sleep", side_effect=sleep), \
                contextlib.redirect_stderr(io.StringIO()) as stderr:
            with self.assertRaises(subprocess.CalledProcessError) as caught:
                CACHE.hydrate("owner/repo", 7, 1, "onprem", selection, self.cache)
        self.assertIs(refused, caught.exception)
        self.assertEqual(125, now)
        calls = [call.args[0] for call in command.call_args_list]
        self.assertEqual(1, sum("--method" in args for args in calls))
        self.assertEqual([["gh", "api", "repos/owner/repo/actions/runs/9", "--include"]] * 6, calls[2:])
        self.assertEqual(6, len(stderr.getvalue().splitlines()))
        self.assertFalse(list(self.cache.glob("*.jar")))

    def test_hydrate_does_not_start_another_lookup_if_the_runner_oversleeps(self):
        selection, _, _ = self.hydrate_fixture()
        refused = subprocess.CalledProcessError(1, "gh", output="HTTP/2.0 404 Not Found\n\n{}")
        with patch.dict(os.environ, {"GITHUB_REF": "refs/heads/main"}), \
                patch.object(CACHE, "command", side_effect=[
                    '{"default_branch":"main"}', '{"workflow_run_id":9}', refused, refused]) as command, \
                patch.object(CACHE.time, "monotonic", side_effect=[100, 100, 100, 100, 113, 113]), \
                patch.object(CACHE.time, "sleep") as sleep, \
                contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(subprocess.CalledProcessError) as caught:
                CACHE.hydrate("owner/repo", 7, 1, "onprem", selection, self.cache, wait_seconds=12)
        self.assertIs(refused, caught.exception)
        self.assertEqual(3, command.call_count)
        sleep.assert_called_once_with(5)

    def test_hydrate_does_not_retry_a_404_after_a_successful_read(self):
        selection, run, _ = self.hydrate_fixture()
        run.update(status="queued", conclusion=None)
        refused = subprocess.CalledProcessError(1, "gh", stderr="Not Found (HTTP 404)")
        with patch.dict(os.environ, {"GITHUB_REF": "refs/heads/main"}), \
                patch.object(CACHE, "command", side_effect=[
                    '{"default_branch":"main"}', '{"workflow_run_id":9}',
                    "HTTP/2.0 200 OK\n\n" + json.dumps(run), refused]) as command, \
                patch.object(CACHE.time, "sleep") as sleep, \
                contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(subprocess.CalledProcessError) as caught:
                CACHE.hydrate("owner/repo", 7, 1, "onprem", selection, self.cache)
        self.assertIs(refused, caught.exception)
        self.assertEqual(4, command.call_count)
        sleep.assert_called_once_with(10)

    def test_hydrate_logs_http_and_transport_failures_without_an_extra_call(self):
        selection, _, _ = self.hydrate_fixture()
        for error, expected in (
            (subprocess.CalledProcessError(
                1, "gh", output="HTTP/2.0 403 Forbidden\nX-Github-Request-Id: 1234:ABCD:5678\n\nsecret-value",
                stderr="secret-value"), {"http_status": 403, "github_request_id": "1234:ABCD:5678"}),
            (subprocess.CalledProcessError(1, "gh", stderr="dial tcp: connection reset by peer: secret-value"),
             {"transport_error": "connection"}),
            (subprocess.TimeoutExpired("gh", 60, output=b"secret-value"), {"transport_error": "timeout"}),
            (subprocess.TimeoutExpired(
                "gh", 60, output=b"HTTP/2.0 200 OK\r\nX-Github-Request-Id: 1234:ABCD:5678\r\n"
                b"Set-Cookie: secret-value\r\n\r\npartial-body-\xff"),
             {"http_status": 200, "github_request_id": "1234:ABCD:5678", "transport_error": "timeout"}),
        ):
            with self.subTest(expected=expected), \
                    patch.dict(os.environ, {"GITHUB_REF": "refs/heads/main", "TAPSTATE_CACHE_SOURCE_SHA": ""}), \
                    patch.object(CACHE, "command", side_effect=[
                        '{"default_branch":"main"}', '{"workflow_run_id":9}', error]) as command, \
                    patch.object(CACHE.time, "sleep") as wait, \
                    contextlib.redirect_stderr(io.StringIO()) as stderr:
                with self.assertRaises(type(error)) as caught:
                    CACHE.hydrate("owner/repo", 7, 1, "onprem", selection, self.cache)
            self.assertIs(error, caught.exception)
            self.assertEqual(3, command.call_count)
            self.assertEqual(1, sum("--method" in call.args[0] for call in command.call_args_list))
            wait.assert_not_called()
            self.assertEqual(1, len(stderr.getvalue().splitlines()))
            self.assertEqual(["gh", "api", "repos/owner/repo/actions/runs/9", "--include"], command.call_args.args[0])
            record = json.loads(stderr.getvalue().split(": ", 1)[1])
            self.assertIn("lookup_at", record)
            self.assertEqual({"parent_run": 7, "parent_attempt": 1, "profile": "onprem", "child_run": 9, **expected},
                             {key: value for key, value in record.items() if key != "lookup_at"})
            self.assertNotIn("secret-value", stderr.getvalue())
            self.assertNotIn("partial-body", stderr.getvalue())

    def test_hydrate_verifies_receipts_and_populates_only_selected_digests(self):
        selection, run, download = self.hydrate_fixture()
        with patch.dict(os.environ, {"GITHUB_REF": "refs/heads/main"}), \
                patch.object(CACHE, "api", side_effect=[
                    {"default_branch": "main"}, {"workflow_run_id": 9}, run]), \
                patch.object(CACHE, "command", side_effect=download), \
                patch.object(CACHE.PUBLISHED, "download") as upstream:
            CACHE.hydrate("owner/repo", 7, 1, "onprem", selection, self.cache)
        upstream.assert_not_called()
        self.assertEqual({f"{entry['sha256']}.jar" for entry in self.fixture.selection},
                         {path.name for path in self.cache.glob("*.jar")})
        self.assertTrue(all(CACHE.verify_cached(entry, self.cache) for entry in self.fixture.selection))

    def test_dispatch_response_can_precede_evaluation_of_the_run_name(self):
        selection, run, download = self.hydrate_fixture()
        queued = dict(run, status="queued", conclusion=None, display_title="Fill published connector cache")
        with patch.dict(os.environ, {"GITHUB_REF": "refs/heads/main"}), \
                patch.object(CACHE, "api", side_effect=[
                    {"default_branch": "main"}, {"workflow_run_id": 9}, queued, run]), \
                patch.object(CACHE, "command", side_effect=download), \
                patch.object(CACHE.time, "sleep") as wait:
            CACHE.hydrate("owner/repo", 7, 1, "onprem", selection, self.cache)
        wait.assert_called_once()
        self.assertTrue(all(CACHE.verify_cached(entry, self.cache) for entry in self.fixture.selection))

    def test_hydrate_rejects_another_selection_or_corrupt_returned_bytes(self):
        for changed_receipt, changed_bytes in (({"version": "99.0"}, False), (None, True)):
            with self.subTest(changed_receipt=changed_receipt, changed_bytes=changed_bytes):
                selection, run, download = self.hydrate_fixture(
                    changed_receipt=changed_receipt, changed_bytes=changed_bytes)
                with patch.dict(os.environ, {"GITHUB_REF": "refs/heads/main"}), \
                        patch.object(CACHE, "api", side_effect=[
                            {"default_branch": "main"}, {"workflow_run_id": 9}, run]), \
                        patch.object(CACHE, "command", side_effect=download):
                    with self.assertRaises((ValueError, CACHE.PUBLISHED.STAGE.StageError)):
                        CACHE.hydrate("owner/repo", 7, 1, "onprem", selection, self.cache)
                self.assertEqual([], list(self.cache.glob("*.jar")))

    def test_workflow_owns_one_digest_queue_and_verifies_remote_publication(self):
        root = Path(__file__).resolve().parents[2]
        workflow = (root / ".github/workflows/connector-cache-fill.yml").read_text()
        self.assertIn("group: published-connector-fill-v2-${{ github.ref }}-${{ matrix.sha256 }}", workflow)
        self.assertIn("queue: max", workflow)
        self.assertNotIn("cancel-in-progress: true", workflow)
        self.assertLess(workflow.index("concurrency:"), workflow.index("Restore after acquiring"))
        self.assertLess(workflow.index("actions/cache/save@v4"), workflow.index("Read back the exact published"))
        self.assertIn("fail-on-cache-miss: true", workflow)
        self.assertIn('test "$CACHE_HIT" = true', workflow)
        self.assertIn('stage-published-connectors-cache.py verify', workflow)


if __name__ == "__main__":
    unittest.main()
