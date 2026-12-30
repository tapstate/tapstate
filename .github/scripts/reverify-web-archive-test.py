#!/usr/bin/env python3
"""Reject substituted producers, modes and archive bytes before accepting reuse."""

from copy import deepcopy
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch
import zipfile

ROOT = Path(__file__).resolve().parents[2]


def load(name, file):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(file))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


reuse = load("reuse", "reverify-web-archive.py")
feature = load("feature", "nightly-source.py")
base = load("fixture", "web-artifact-verification-test.py")


class ReverificationTests(unittest.TestCase):
    def setUp(self):
        self.fixture = base.PackagedWebVerificationTest(methodName="runTest")
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.root = self.fixture.root
        self.env = dict(self.fixture.env, GITHUB_EVENT_NAME="workflow_dispatch", GITHUB_REF="refs/heads/ws/test",
                        GITHUB_WORKFLOW_REF="tapstate/tapstate/.github/workflows/nightly-feature-test.yml@refs/heads/ws/test",
                        GITHUB_RUN_ID="9000", VERIFICATION_MODE="verify-only", DIAGNOSTIC_CANDIDATE="true")
        old_env = dict(self.env, GITHUB_RUN_ID="1234", GITHUB_RUN_ATTEMPT="1")
        self.old = reuse.verification.create_receipt(self.fixture.archive, "nightly", old_env)
        self.inputs = {"reverify-run-id": "1234", "reverify-attempt": "1", "reverify-artifact-id": "4321",
                       "candidate-op-verifier-sha": "d" * 40}
        self.event = {"repository": {"default_branch": "main"}, "inputs": self.inputs}
        self.run = {"id": 1234, "run_attempt": 1, "status": "completed", "conclusion": "failure",
                    "repository": {"full_name": reuse.REPO}, "head_repository": {"full_name": reuse.REPO},
                    "path": reuse.WORKFLOW, "event": "workflow_dispatch", "head_branch": "ws/test", "head_sha": "a" * 40}
        self.source = {"nightly-source.json": {"profile": "partial", "tested_sha": self.old["runtime"],
            "head_sha": self.run["head_sha"], "run_id": 1234, "attempt": 1, "candidate_web_sha": self.old["web"],
            "diagnostic_only": True, "formal_acceptance": False, "repository": reuse.REPO,
            "workflow": reuse.WORKFLOW, "event": "workflow_dispatch", "eligible": True}}
        self.evidence = {"web-browser-receipt.json": self.old, "web-browser-contract.json": {
            "mode": "verify-only", "suite": "nightly", "runtime": self.old["runtime"], "web": self.old["web"],
            "run": "1234", "attempt": "1", "verifier": "b" * 40, "contract": "op-current-v1"}}
        for phase in ("checks", "browser"):
            value = {"phase": phase, "sourceRevision": self.old["web"], "contract": "op-current-v1",
                     "checks": [["real", "source", "command"]], "passed": True}
            if phase == "checks":
                value["unitTests"] = {app: {"discoveredFiles": 1, "executedFiles": 1, "passedTests": 1,
                    "knownConditionalSkips": 0} for app in ("web", "cloud")}
            self.evidence["web-source-" + phase + ".json"] = value
        self.zips = {}
        self.artifacts = []
        for identifier, name, entries in (
            (4321, "server-image", {"server-image.tar": self.fixture.archive.read_bytes()}),
            (4322, "nightly-source-1", {k: json.dumps(v).encode() for k, v in self.source.items()}),
            (4323, "packaged-web-browser-verify-only-nightly-1", {"_temp/" + k: json.dumps(v).encode() for k, v in self.evidence.items()}),
        ):
            output = io.BytesIO()
            with zipfile.ZipFile(output, "w") as zipped:
                for path, data in entries.items():
                    zipped.writestr(path, data)
            data = output.getvalue()
            self.zips[identifier] = data
            self.artifacts.append({"id": identifier, "name": name, "expired": False, "size_in_bytes": len(data),
                "digest": "sha256:" + hashlib.sha256(data).hexdigest(), "workflow_run": {
                    "id": 1234, "head_sha": self.run["head_sha"], "head_branch": "ws/test"}})
        self.inventory = {"total_count": 3, "artifacts": self.artifacts}

    def test_only_explicit_manual_internal_diagnostic_mode_is_admitted(self):
        self.assertEqual(reuse.context(self.event, self.env), self.inputs)
        for updates in ({"GITHUB_REF": "refs/heads/main"}, {"GITHUB_EVENT_NAME": "push"},
                        {"GITHUB_REPOSITORY": "fork/tapstate"}, {"GITHUB_REF": "refs/tags/v1.0.0"}):
            with self.subTest(updates=updates), self.assertRaises(ValueError):
                reuse.context(self.event, dict(self.env, **updates))
        for key, value in (("reverify-run-id", ""), ("candidate-op-verifier-sha", "main"),
                           ("candidate-op-web-sha", "b" * 40), ("connector-only", "true")):
            event = deepcopy(self.event)
            event["inputs"][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                reuse.context(event, self.env)

    def test_original_api_identity_and_exact_artifact_are_required(self):
        reuse.original(self.run, self.inventory, self.inputs)
        repeated = deepcopy(self.inventory)
        repeated["artifacts"].append(dict(repeated["artifacts"][0], id=9999))
        repeated["total_count"] += 1
        self.assertEqual(reuse.original(self.run, repeated, self.inputs)[0]["id"], 4321)
        for key, value in (("id", 999), ("run_attempt", 2), ("status", "in_progress"),
                           ("path", ".github/workflows/release.yml"), ("event", "push")):
            run = dict(self.run, **{key: value})
            with self.subTest(key=key), self.assertRaises(ValueError):
                reuse.original(run, self.inventory, self.inputs)
        for mutate in (
            lambda value: value["artifacts"][0].update(id=999),
            lambda value: value["artifacts"][0]["workflow_run"].update(id=999),
            lambda value: value["artifacts"][0].update(expired=True),
            lambda value: value.update(total_count=4),
        ):
            inventory = deepcopy(self.inventory)
            mutate(inventory)
            with self.assertRaises(ValueError):
                reuse.original(self.run, inventory, self.inputs)

    def test_web_only_feature_source_is_bound_to_the_original_receipt(self):
        inputs = {"candidate-op-web-sha": self.old["web"], "candidate-op-verifier-sha": "b" * 40}
        event = dict(self.event, inputs=inputs)
        env = dict(self.env, NIGHTLY_LANE="feature", GITHUB_RUN_ID="1234", GITHUB_RUN_ATTEMPT="1",
                   GITHUB_SHA=self.run["head_sha"], GITHUB_WORKFLOW_SHA=self.run["head_sha"])
        result = {"sha": self.old["runtime"], "eligible": "true"}
        source = feature.source_record(event, env, result)
        reuse.validate_evidence(self.run, self.artifacts[0], {"nightly-source.json": source}, self.evidence)
        for key in inputs:
            malformed = dict(event, inputs=dict(inputs, **{key: "invalid"}))
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, key):
                feature.source_record(malformed, env, result)
        self.assertEqual(source["verifier_sha"], inputs["candidate-op-verifier-sha"])
        source["verifier_sha"] = "f" * 40
        with self.assertRaisesRegex(ValueError, "verifier identity"):
            reuse.validate_evidence(self.run, self.artifacts[0], {"nightly-source.json": source}, self.evidence)

    def test_legacy_feature_record_without_candidate_identity_cannot_be_replayed(self):
        record = self.source["nightly-source.json"]
        for field in ("diagnostic_only", "formal_acceptance", "candidate_web_sha"):
            del record[field]
        with self.assertRaisesRegex(ValueError, "Unsupported.*candidate-op-runtime-sha"):
            reuse.validate_evidence(self.run, self.artifacts[0], self.source, self.evidence)

    def test_nightly_candidate_source_upload_satisfies_attempt_inventory(self):
        workflow = (ROOT / ".github/workflows/nightly-test.yml").read_text()
        job = workflow.split("  source:\n", 1)[1].split("  maven-inputs:", 1)[0]
        run = dict(self.run, path=".github/workflows/nightly-test.yml")
        items = deepcopy(self.inventory)
        items["artifacts"].pop(1)
        items["total_count"] -= 1
        with self.assertRaisesRegex(ValueError, "Expected one exact original nightly-source-1"):
            reuse.original(run, items, self.inputs)
        for step in job.split("\n      - ")[1:]:
            if "uses: actions/upload-artifact@" in step and "path: ${{ runner.temp }}/nightly-source.json" in step:
                self.assertIn("if-no-files-found: error", step)
                name = step.split("          name: ", 1)[1].splitlines()[0]
                items["artifacts"].append(dict(self.artifacts[1], name=name.replace("${{ github.run_attempt }}", "1")))
                items["total_count"] += 1
        self.assertEqual(reuse.original(run, items, self.inputs)[1]["id"], 4322)

    def test_nightly_candidate_helper_emits_replayable_source_with_and_without_override(self):
        run = dict(self.run, path=".github/workflows/nightly-test.yml")
        self.old["workflow"] = "nightly-test.yml"
        for runtime in ("", self.old["runtime"]):
            with self.subTest(runtime=runtime):
                event = dict(self.event, inputs={"candidate-op-runtime-sha": runtime,
                    "candidate-op-web-sha": self.old["web"], "candidate-op-verifier-sha": "b" * 40})
                event_path = self.root / "event.json"
                event_path.write_text(json.dumps(event))
                env = dict(self.env, GITHUB_SHA=self.run["head_sha"], GITHUB_RUN_ID="1234",
                           GITHUB_RUN_ATTEMPT="1", GITHUB_EVENT_PATH=str(event_path),
                           GITHUB_OUTPUT=str(self.root / "output"), GITHUB_STEP_SUMMARY=str(self.root / "summary"),
                           RUNNER_TEMP=str(self.root))
                helper = load("candidate", "nightly_candidate_source.py")
                with patch.dict(os.environ, env), patch.object(helper, "candidate_source", return_value=runtime or None):
                    helper.main()
                path = self.root / "nightly-source.json"
                source = json.loads(path.read_text())
                path.unlink()
                reuse.validate_evidence(run, self.artifacts[0], {path.name: source}, self.evidence)
                self.assertEqual(source["verifier_sha"], "b" * 40)

    def test_original_source_receipt_and_admission_cannot_be_substituted(self):
        reuse.validate_evidence(self.run, self.artifacts[0], self.source, self.evidence)
        for path, field, value in (("source", "candidate_web_sha", "c" * 40),
                                   ("source", "formal_acceptance", True), ("source", "run_id", 999),
                                   ("web-browser-contract.json", "mode", "formal"),
                                   ("web-browser-contract.json", "contract", "unknown-profile"),
                                   ("web-browser-receipt.json", "artifact", "999")):
            source, evidence = deepcopy(self.source), deepcopy(self.evidence)
            target = source["nightly-source.json"] if path == "source" else evidence[path]
            target[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                reuse.validate_evidence(self.run, self.artifacts[0], source, evidence)

    def test_zip_digest_and_size_are_checked_before_parsing(self):
        path = self.root / "input.zip"
        path.write_bytes(self.zips[4321])
        with reuse.checked_zip(path, self.artifacts[0]):
            pass
        path.write_bytes(path.read_bytes()[:-1] + b"x")
        with self.assertRaisesRegex(ValueError, "ZIP digest"):
            reuse.checked_zip(path, self.artifacts[0])

    def fetch(self):
        output = self.root / "reuse"
        output.mkdir()
        downloads = []
        def download(item, directory):
            downloads.append(item["id"])
            path = directory / (str(item["id"]) + ".zip")
            path.write_bytes(self.zips[item["id"]])
            return path
        with patch.object(reuse, "api", side_effect=[self.run, self.inventory]), patch.object(reuse, "download", side_effect=download):
            reuse.fetch(self.inputs, self.env, output)
        self.assertEqual(downloads, [4322, 4323, 4321])
        return output, json.loads((output / "web-browser-receipt.json").read_text())

    def test_same_archive_is_rebound_to_new_run_with_complete_original_provenance(self):
        output, receipt = self.fetch()
        self.assertEqual(receipt["run"], "9000")
        self.assertEqual(receipt["artifact"], "4321")
        self.assertEqual(receipt["archive"], self.old["archive"])
        self.assertEqual(receipt["origin"]["receipt"], self.old)
        self.assertEqual(receipt["origin"]["run"], "1234")
        self.assertEqual(set(receipt["platforms"]), {"amd64", "arm64"})
        self.assertFalse((output / "4321.zip").exists())
        reuse.verification.validate_origin(receipt["origin"], receipt)
        for key in ("archive", "artifact", "web"):
            changed = deepcopy(receipt)
            changed[key] = "0" * 64
            with self.subTest(key=key), self.assertRaises(ValueError):
                reuse.verification.validate_origin(changed["origin"], changed)

    def refresh_evidence_zip(self):
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as archive:
            for name, value in self.evidence.items():
                archive.writestr("_temp/" + name, json.dumps(value))
        data = buffer.getvalue()
        self.zips[4323] = data
        self.artifacts[2].update(size_in_bytes=len(data), digest="sha256:" + hashlib.sha256(data).hexdigest())

    def run_cli(self, fail_at):
        event = self.root / "event.json"
        event.write_text(json.dumps(self.event))
        (self.root / "run.json").write_text(json.dumps(self.run))
        (self.root / "items.json").write_text(json.dumps(self.inventory))
        for identifier in (4322, 4323):
            (self.root / str(identifier)).write_bytes(self.zips[identifier])
        gh = self.root / "gh"
        gh.write_text("""#!/bin/sh
case "$2" in
    */attempts/1)
        if [ "$FAIL_AT" = run ]; then
            echo 'gh: Not Found (HTTP 404)' >&2
            exit 4
        fi
        if [ "$FAIL_AT" = limit ]; then
            echo "gh: API rate limit exceeded (HTTP 429) $GH_TOKEN" >&2
            exit 1
        fi
        /bin/cat run.json ;;
    */artifacts"?"per_page=100) /bin/cat items.json ;;
    */4322/zip)
        if [ "$FAIL_AT" = download ]; then
            echo 'gh: Forbidden (HTTP 403) https://example.invalid/archive?sig=private' >&2
            exit 6
        fi
        /bin/cat 4322 ;;
    */4323/zip) /bin/cat 4323 ;;
    *) echo 'Unexpected request' >&2; exit 9 ;;
esac
""")
        gh.chmod(0o700)
        output = self.root / fail_at
        result = subprocess.run([sys.executable, "-B", reuse.__file__, "--output", output],
                                cwd=self.root, capture_output=True, text=True,
                                env=dict(self.env, PATH=str(self.root), GITHUB_EVENT_PATH=str(event),
                                         GH_TOKEN="test-only-marker", FAIL_AT=fail_at))
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("Archive reverification refused", result.stderr)
        self.assertFalse((output / "4321.zip").exists())
        self.assertFalse((output / "web-browser-receipt.json").exists())
        return result.stderr

    def test_cli_reports_failed_request_and_exit_without_signed_urls(self):
        for stage, endpoint, reason, code in (
            ("run", "actions/runs/1234/attempts/1", "Not Found (HTTP 404)", 4),
            ("limit", "actions/runs/1234/attempts/1", "API rate limit exceeded (HTTP 429)", 1),
            ("download", "actions/artifacts/4322/zip", "Forbidden (HTTP 403)", 6),
        ):
            with self.subTest(stage=stage):
                log = self.run_cli(stage)
                self.assertIn(endpoint, log)
                self.assertIn(reason, log)
                self.assertIn("exit " + str(code), log)
                self.assertNotIn("sig=private", log)
                self.assertNotIn("test-only-marker", log)

    def test_cli_names_missing_evidence_before_image_download(self):
        del self.evidence["web-source-browser.json"]
        self.refresh_evidence_zip()
        self.assertIn("web-source-browser.json", self.run_cli("missing"))

    def test_incomplete_source_checks_stop_before_the_large_image_download(self):
        self.evidence["web-source-checks.json"]["passed"] = False
        self.refresh_evidence_zip()
        downloads = []
        def download(item, directory):
            downloads.append(item["id"])
            path = directory / (str(item["id"]) + ".zip")
            path.write_bytes(self.zips[item["id"]])
            return path
        output = self.root / "incomplete"
        output.mkdir()
        with patch.object(reuse, "api", side_effect=[self.run, self.inventory]), patch.object(reuse, "download", side_effect=download):
            with self.assertRaisesRegex(ValueError, "identity or outcome"):
                reuse.fetch(self.inputs, self.env, output)
        self.assertEqual(downloads, [4322, 4323])

    def test_original_receipt_cannot_hide_an_oci_with_a_different_runtime(self):
        self.fixture.write_archive({"org.opencontainers.image.revision": "f" * 40})
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as archive:
            archive.writestr("server-image.tar", self.fixture.archive.read_bytes())
        data = buffer.getvalue()
        self.zips[4321] = data
        self.artifacts[0].update(size_in_bytes=len(data), digest="sha256:" + hashlib.sha256(data).hexdigest())
        with self.assertRaisesRegex(ValueError, "OCI configuration"):
            self.fetch()

    def test_report_requires_the_new_run_and_exact_request_origin_and_rejects_formal_mode(self):
        output, receipt = self.fetch()
        self.fixture.receipt = receipt
        self.fixture.env.update(self.env)
        report = self.fixture.report("nightly")
        report.update(receipt=receipt, revision="d" * 40)
        report["ci"].update(run="9000", workflow="Release")
        directory = output / "reports/one"
        directory.mkdir(parents=True)
        (directory / "report.json").write_text(json.dumps(report))
        env = dict(self.env, VERIFIER_SHA="d" * 40, ORIGIN_RUN="1234", ORIGIN_ATTEMPT="1", ORIGIN_ARTIFACT="4321",
                   ORIGIN_ZIP_SHA256=receipt["origin"]["zipSha256"])
        self.assertFalse(reuse.verification.verify_report(directory.parent, receipt, "nightly", env)["formalAcceptance"])
        for updates in ({"ORIGIN_RUN": "999"}, {"ORIGIN_ARTIFACT": "999"}, {"ORIGIN_ZIP_SHA256": "0" * 64},
                        {"VERIFICATION_MODE": "formal"}, {"GITHUB_RUN_ID": "1234"}):
            with self.subTest(updates=updates), self.assertRaises(ValueError):
                reuse.verification.verify_report(directory.parent, receipt, "nightly", dict(env, **updates))

    def test_activation_retains_and_validates_the_original_producer_instead_of_relabeling_it(self):
        _, receipt = self.fetch()
        policy = json.loads((ROOT / ".github/web-browser-compatibility.json").read_text())
        current = policy["contracts"]["op-current-v1"]
        capability = self.root / current["runtimeCapability"]["path"]
        capability.parent.mkdir(parents=True)
        capability.write_text(current["runtimeCapability"]["marker"])
        item = {"kind": "candidate-archive-reverify", "contract": "op-current-v1", "passed": True,
                "cleanup": "complete", "repository": reuse.REPO, "workflow": "nightly-feature-test.yml",
                "executedSuite": "nightly", "caseCount": 3, "sourceChecksPassed": True, "run": "9000",
                "attempt": 2, "artifact": receipt["artifact"], "runtime": receipt["runtime"], "web": receipt["web"],
                "verifier": "d" * 40, "archive": receipt["archive"], "origin": receipt["origin"],
                "evidence": "https://github.com/tapstate/tapstate/actions/runs/9000"}
        current.update(activated=True, evidence=[item])
        self.assertEqual(reuse.verification.select_contract(self.root, policy, "formal", self.fixture.env)["contract"], "op-current-v1")
        for mutate in (lambda value: value.pop("origin"),
                       lambda value: value.update(kind="candidate-verify-only"),
                       lambda value: value["origin"].update(run="9000"),
                       lambda value: value["origin"]["receipt"].update(web="f" * 40),
                       lambda value: value["origin"]["sourceArtifact"].update(name="wrong-source")):
            changed = deepcopy(policy)
            mutate(changed["contracts"]["op-current-v1"]["evidence"][0])
            with self.assertRaises((ValueError, KeyError)):
                reuse.verification.select_contract(self.root, changed, "formal", self.fixture.env)

    def test_workflow_reuses_only_this_manual_registered_path_and_never_uploads_the_oci(self):
        text = (ROOT / ".github/workflows/nightly-feature-test.yml").read_text()
        job = text.split("  reverify-archive:\n", 1)[1].split("  maven-inputs:\n", 1)[0]
        self.assertIn("actions: read", job)
        self.assertIn("--verification-mode verify-only", job)
        self.assertNotIn("docker/build-push-action", job)
        self.assertNotIn("mvn ", job)
        upload = job.split("name: Retain only small origin", 1)[1]
        self.assertIn("web-reverify/*.json", upload)
        self.assertNotIn("server-image.tar", upload)


if __name__ == "__main__":
    unittest.main()
