#!/usr/bin/env python3
"""Exercise candidate identity and complete browser evidence acceptance."""

from copy import deepcopy
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import tarfile
import subprocess
import sys
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("web_artifact_verification", Path(__file__).with_name("web-artifact-verification.py"))
verification = importlib.util.module_from_spec(spec)
spec.loader.exec_module(verification)
ROOT = Path(__file__).resolve().parents[2]


class PackagedWebVerificationTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.env = {
            "GITHUB_REPOSITORY": "tapstate/tapstate", "GITHUB_RUN_ID": "1234",
            "GITHUB_RUN_ATTEMPT": "2", "GITHUB_WORKFLOW": "Release",
            "GITHUB_WORKFLOW_REF": "tapstate/tapstate/.github/workflows/release.yml@refs/heads/main",
            "SOURCE_SHA": "a" * 40, "WEB_SHA": "b" * 40, "WEB_FILES_SHA256": "c" * 64,
            "RELEASE_VERSION": "0.11.0", "SERVER_ARTIFACT_ID": "4321", "VERIFIER_SHA": "b" * 40,
            "COMPATIBILITY_CONTRACT": "op-current-v1", "VERIFICATION_MODE": "formal",
        }
        self.archive = self.root / "server-image.tar"
        self.write_archive()
        self.receipt = verification.create_receipt(self.archive, "release", self.env)

    def write_archive(self, changes=None, architectures=("amd64", "arm64")):
        files = {}

        def blob(value):
            data = json.dumps(value).encode()
            digest = hashlib.sha256(data).hexdigest()
            files["blobs/sha256/" + digest] = data
            return {"digest": "sha256:" + digest, "size": len(data)}

        manifests = []
        for arch in architectures:
            labels = {
                "org.opencontainers.image.revision": self.env["SOURCE_SHA"],
                "org.opencontainers.image.version": self.env["RELEASE_VERSION"],
                "io.tapstate.web.revision": self.env["WEB_SHA"],
                "io.tapstate.web.files.sha256": self.env["WEB_FILES_SHA256"],
                "io.tapstate.distribution": "onprem", "io.tapstate.web.profile": "onprem",
            }
            labels.update(changes or {})
            config = blob({"os": "linux", "architecture": arch, "config": {"Labels": labels}})
            descriptor = blob({"config": config, "layers": []})
            descriptor["platform"] = {"os": "linux", "architecture": arch}
            manifests.append(descriptor)
        root = blob({"manifests": manifests})
        files["index.json"] = json.dumps({"manifests": [root]}).encode()
        with tarfile.open(self.archive, "w") as archive:
            for name, data in files.items():
                info = tarfile.TarInfo(name)
                info.size = len(data)
                archive.addfile(info, io.BytesIO(data))

    def report(self, suite="release"):
        scenarios = ["positive", "interrupt", "positive"] if suite == "nightly" else ["positive"]
        return {
            "receipt": self.receipt, "revision": self.env["WEB_SHA"], "suite": suite,
            "compatibilityContract": self.env["COMPATIBILITY_CONTRACT"], "diagnosticOnly": False,
            "formalAcceptance": self.env["VERIFICATION_MODE"] == "formal",
            "scenarios": scenarios, "cases": [
                {"scenario": name, "passed": True, "cleanup": "complete", "runId": str(index)}
                for index, name in enumerate(scenarios)
            ], "passed": True, "fullAcceptance": True, "cleanup": "complete", "failure": "",
            "ci": {"repository": "tapstate/tapstate", "run": "1234", "attempt": "2", "workflow": "Release"},
            "build": {"runtime": self.env["SOURCE_SHA"], "web": self.env["WEB_SHA"],
                      "webFiles": self.env["WEB_FILES_SHA256"], "version": self.env["RELEASE_VERSION"],
                      "arch": "amd64"},
        }

    def check_report(self, report, suite="release"):
        directory = self.root / "live" / "run"
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "report.json").write_text(json.dumps(report))
        return verification.verify_report(directory.parent, self.receipt, suite, self.env)

    def test_release_receipt_records_exact_archive_and_both_platforms(self):
        self.assertEqual(self.receipt["archive"], hashlib.sha256(self.archive.read_bytes()).hexdigest())
        self.assertEqual(self.receipt["artifact"], "4321")
        self.assertEqual(set(self.receipt["platforms"]), {"amd64", "arm64"})
        self.assertTrue(self.check_report(self.report())["fullAcceptance"])

    def test_truthful_nightly_entry_workflows_are_accepted(self):
        for name in ("nightly-batch.yml", "nightly-feature-test.yml", "nightly-test.yml"):
            with self.subTest(workflow=name):
                env = dict(self.env, GITHUB_WORKFLOW_REF="tapstate/tapstate/.github/workflows/" + name + "@refs/heads/main")
                receipt = verification.create_receipt(self.archive, "nightly", env)
                self.assertEqual(receipt["workflow"], name)

    def test_untrusted_or_wrong_stage_workflow_is_refused(self):
        for values, suite in [
            ({"GITHUB_WORKFLOW_REF": "tapstate/tapstate/.github/workflows/ci.yml@refs/pull/1/merge"}, "release"),
            ({"GITHUB_WORKFLOW_REF": "other/repo/.github/workflows/release.yml@refs/heads/main"}, "release"),
            ({"GITHUB_REPOSITORY": "other/repo"}, "release"),
            ({"GITHUB_RUN_ATTEMPT": "0"}, "release"),
            ({}, "nightly"),
            ({"SERVER_ARTIFACT_ID": ""}, "release"),
        ]:
            with self.subTest(values=values, suite=suite), self.assertRaises(verification.VerificationError):
                verification.create_receipt(self.archive, suite, dict(self.env, **values))

    def test_wrong_revision_version_profile_or_web_digest_is_refused(self):
        for key, value in [
            ("org.opencontainers.image.revision", "d" * 40),
            ("org.opencontainers.image.version", "0.10.0"),
            ("io.tapstate.web.revision", "e" * 40),
            ("io.tapstate.web.files.sha256", "f" * 64),
            ("io.tapstate.web.profile", "cloud"),
        ]:
            with self.subTest(key=key):
                self.write_archive({key: value})
                with self.assertRaises(verification.VerificationError):
                    verification.create_receipt(self.archive, "release", self.env)

    def test_missing_or_duplicated_native_platform_is_refused(self):
        for arches in (("amd64",), ("amd64", "amd64", "arm64")):
            with self.subTest(architectures=arches):
                self.write_archive(architectures=arches)
                with self.assertRaises(verification.VerificationError):
                    verification.create_receipt(self.archive, "release", self.env)

    def test_mutated_oci_metadata_digest_is_refused(self):
        with tarfile.open(self.archive, "r:") as source:
            files = [(item.name, source.extractfile(item).read()) for item in source]
        with tarfile.open(self.archive, "w") as target:
            for index, (name, data) in enumerate(files):
                if index == 0:
                    data = data.replace(b"linux", b"other", 1)
                item = tarfile.TarInfo(name)
                item.size = len(data)
                target.addfile(item, io.BytesIO(data))
        with self.assertRaisesRegex(verification.VerificationError, "digest mismatch"):
            verification.create_receipt(self.archive, "release", self.env)

    def test_report_failures_missing_cases_wrong_receipt_and_cleanup_are_refused(self):
        changes = [
            ("receipt", dict(self.receipt, artifact="9999")), ("revision", "e" * 40),
            ("suite", "main"), ("scenarios", []), ("cases", []),
            ("passed", False), ("fullAcceptance", False), ("formalAcceptance", False), ("cleanup", "failed"),
            ("failure", "request failed"), ("ci", {"repository": "tapstate/tapstate", "run": "1222"}),
        ]
        for key, value in changes:
            with self.subTest(key=key):
                report = self.report()
                report[key] = value
                with self.assertRaises(verification.VerificationError):
                    self.check_report(report)
        report = self.report()
        report["cases"][0]["cleanup"] = "not completed"
        with self.assertRaisesRegex(verification.VerificationError, "resources"):
            self.check_report(report)

    def test_nightly_needs_all_three_scenarios_with_distinct_positive_runs(self):
        self.env["GITHUB_WORKFLOW_REF"] = "tapstate/tapstate/.github/workflows/nightly-batch.yml@refs/heads/main"
        self.receipt = verification.create_receipt(self.archive, "nightly", self.env)
        report = self.report("nightly")
        self.assertTrue(self.check_report(report, "nightly")["passed"])
        for mutate in (
            lambda value: value["cases"].pop(),
            lambda value: value["cases"].insert(0, value["cases"].pop(1)),
            lambda value: value["cases"][2].update(runId=value["cases"][0]["runId"]),
            lambda value: value["cases"][1].update(passed=False),
        ):
            with self.subTest(mutation=mutate):
                changed = deepcopy(report)
                mutate(changed)
                with self.assertRaises(verification.VerificationError):
                    self.check_report(changed, "nightly")

    def test_missing_or_multiple_reports_are_refused(self):
        with self.assertRaisesRegex(verification.VerificationError, "exactly one"):
            verification.verify_report(self.root / "absent", self.receipt, "release", self.env)
        self.check_report(self.report())
        second = self.root / "live" / "another"
        second.mkdir()
        (second / "report.json").write_text(json.dumps(self.report()))
        with self.assertRaisesRegex(verification.VerificationError, "exactly one"):
            self.check_report(self.report())

    def test_stale_receipt_and_matching_report_cannot_replay_in_another_producer(self):
        report = self.report()
        for key, value in (("GITHUB_RUN_ID", "9999"), ("GITHUB_RUN_ATTEMPT", "3"),
                           ("SOURCE_SHA", "d" * 40), ("WEB_SHA", "e" * 40),
                           ("SERVER_ARTIFACT_ID", "9998"), ("RELEASE_VERSION", "0.11.1"),
                           ("WEB_FILES_SHA256", "f" * 64)):
            with self.subTest(input=key):
                original = self.env[key]
                self.env[key] = value
                with self.assertRaisesRegex(verification.VerificationError, "current inputs"):
                    self.check_report(report)
                self.env[key] = original
        with self.assertRaisesRegex(verification.VerificationError, "does not match"):
            self.check_report(self.report("nightly"), "nightly")

    def test_trusted_verifier_can_differ_from_embedded_candidate_source(self):
        self.env["VERIFIER_SHA"] = "d" * 40
        report = self.report()
        report["revision"] = self.env["VERIFIER_SHA"]
        result = self.check_report(report)
        self.assertEqual(result["runnerRevision"], "d" * 40)
        self.assertEqual(result["receipt"]["web"], "b" * 40)
        report["revision"] = "b" * 40
        with self.assertRaisesRegex(verification.VerificationError, "pinned verifier"):
            self.check_report(report)

    def test_proven_contract_activation_and_legacy_ancestry_are_required(self):
        policy = json.loads((ROOT / ".github/web-browser-compatibility.json").read_text())
        current = policy["contracts"]["op-current-v1"]
        current.update(activated=False, evidence=[])
        capability = self.root / current["runtimeCapability"]["path"]
        capability.parent.mkdir(parents=True)
        capability.write_text(current["runtimeCapability"]["marker"])
        with self.assertRaisesRegex(verification.VerificationError, "not been activated"):
            verification.select_contract(self.root, policy, "formal", self.env)
        current["activated"] = True
        with self.assertRaisesRegex(verification.VerificationError, "lacks actual"):
            verification.select_contract(self.root, policy, "formal", self.env)
        current["evidence"] = [{"contract": "op-current-v1", "runtime": "a" * 40,
            "web": "b" * 40, "verifier": "d" * 40, "archive": "f" * 64,
            "passed": True, "cleanup": "complete", "kind": "candidate-verify-only",
            "repository": "tapstate/tapstate", "workflow": "nightly-feature-test.yml",
            "executedSuite": "nightly", "caseCount": 3, "sourceChecksPassed": True,
            "run": "1234", "attempt": 1, "artifact": "4321",
            "evidence": "https://github.com/tapstate/tapstate/actions/runs/1234"}]
        self.assertEqual(verification.select_contract(self.root, policy, "formal", self.env)["contract"], "op-current-v1")
        current["evidence"][0]["kind"] = "local-diagnostic"
        with self.assertRaisesRegex(verification.VerificationError, "complete candidate"):
            verification.select_contract(self.root, policy, "formal", self.env)
        current["evidence"][0]["kind"] = "candidate-verify-only"
        capability.write_text("old single-task contract")
        oldenv = dict(self.env, RELEASE_VERSION="0.10.3")
        legacy = policy["contracts"]["op-0.10-v1"]
        legacy["activated"] = True
        legacy["evidence"] = [dict(current["evidence"][0], contract="op-0.10-v1")]
        calls = []
        def compare(repo, baseline, head):
            calls.append((repo, baseline, head))
            return True
        self.assertEqual(verification.select_contract(self.root, policy, "formal", oldenv, compare)["contract"], "op-0.10-v1")
        self.assertEqual(len(calls), 2)
        with self.assertRaisesRegex(verification.VerificationError, "does not descend"):
            verification.select_contract(self.root, policy, "formal", oldenv, lambda *args: False)
        with self.assertRaisesRegex(verification.VerificationError, "No supported"):
            verification.select_contract(self.root, policy, "formal", self.env)

    def test_verify_only_cannot_satisfy_formal_release_or_full_nightly(self):
        policy = json.loads((ROOT / ".github/web-browser-compatibility.json").read_text())
        current = policy["contracts"]["op-current-v1"]
        current.update(activated=False, evidence=[])
        capability = self.root / current["runtimeCapability"]["path"]
        capability.parent.mkdir(parents=True)
        capability.write_text(current["runtimeCapability"]["marker"])
        for values in ({}, {"DIAGNOSTIC_CANDIDATE": "true"}):
            with self.assertRaisesRegex(verification.VerificationError, "explicitly diagnostic"):
                verification.select_contract(self.root, policy, "verify-only", dict(self.env, **values))
        env = dict(self.env, SUITE="nightly", DIAGNOSTIC_CANDIDATE="true",
            GITHUB_WORKFLOW_REF="tapstate/tapstate/.github/workflows/nightly-feature-test.yml@refs/heads/ws/candidate")
        result = verification.select_contract(self.root, policy, "verify-only", env)
        self.assertEqual(result["contract"], "op-current-v1")
        self.assertEqual(result["mode"], "verify-only")
        self.assertFalse(result["activated"])
        self.assertEqual(result["runtime"], self.env["SOURCE_SHA"])
        self.env.update(env)
        self.env["VERIFICATION_MODE"] = "verify-only"
        self.receipt = verification.create_receipt(self.archive, "nightly", self.env)
        result = self.check_report(self.report("nightly"), "nightly")
        self.assertFalse(result["formalAcceptance"])
        self.assertEqual(result["suite"], "verify-only")
        wrong_mode = self.report("nightly")
        wrong_mode["formalAcceptance"] = True
        with self.assertRaisesRegex(verification.VerificationError, "mismatched"):
            self.check_report(wrong_mode, "nightly")
        report = self.report("nightly")
        report["compatibilityContract"] = "op-0.10-v1"
        with self.assertRaisesRegex(verification.VerificationError, "contract mismatch"):
            self.check_report(report, "nightly")
        report = self.report("nightly")
        report["diagnosticOnly"] = True
        with self.assertRaisesRegex(verification.VerificationError, "Diagnostic"):
            self.check_report(report, "nightly")

    def test_original_source_evidence_is_bound_to_actual_candidate_and_both_phases(self):
        paths = []
        for phase in ("checks", "browser"):
            path = self.root / (phase + ".json")
            path.write_text(json.dumps({"phase": phase, "passed": True, "contract": "op-current-v1",
                "sourceRevision": self.receipt["web"], "checks": [["pnpm", "original-check"]],
                "unitTests": {app: {"discoveredFiles": 1, "executedFiles": 1, "passedTests": 1, "knownConditionalSkips": 0}
                              for app in ("web", "cloud")} if phase == "checks" else {}}))
            paths.append(path)
        verification.verify_source_results(paths, self.receipt, "op-current-v1")
        for field, value in (("passed", False), ("sourceRevision", "e" * 40), ("phase", "browser"),
                             ("contract", "op-0.9-v1"), ("checks", []), ("unitTests", {})):
            with self.subTest(field=field):
                original = json.loads(paths[0].read_text())
                changed = dict(original, **{field: value})
                paths[0].write_text(json.dumps(changed))
                with self.assertRaises(verification.VerificationError):
                    verification.verify_source_results(paths, self.receipt, "op-current-v1")
                paths[0].write_text(json.dumps(original))

    def test_admission_cannot_replay_or_activate_a_disabled_formal_contract(self):
        result = self.check_report(self.report())
        admission = {"contract": result["compatibilityContract"], "mode": "formal", "suite": "release",
            "runtime": self.receipt["runtime"], "web": self.receipt["web"], "verifier": result["runnerRevision"],
            "run": self.receipt["run"], "attempt": str(self.receipt["attempt"]), "activated": True}
        verification.verify_admission(admission, self.receipt, result, self.env)
        for key, value in (("activated", False), ("verifier", "f" * 40), ("run", "9999"),
                           ("attempt", "1"), ("mode", "verify-only"), ("contract", "op-0.9-v1")):
            with self.subTest(field=key), self.assertRaises(verification.VerificationError):
                verification.verify_admission(dict(admission, **{key: value}), self.receipt, result, self.env)

    def test_full_mock_browser_inventory_requires_every_case_once(self):
        def report(ids, status="passed", results=None):
            return {"suites": [{"specs": [
                {"id": identity, "tests": [{"projectId": "chromium", "expectedStatus": "passed",
                  "status": "expected", "results": results or [{"status": status}]}]}
                for identity in ids
            ]}]}
        discovery = report(["parameter-1", "parameter-2"])
        execution = report(["parameter-1", "parameter-2"])
        self.assertEqual(verification.verify_smoke(discovery, execution), 2)
        invalid = [report([]), report(["parameter-1"]), report(["parameter-1", "different"]),
                   report(["parameter-1", "parameter-1"]),
                   report(["parameter-1", "parameter-2"], status="skipped"),
                   report(["parameter-1", "parameter-2"], results=[{"status": "failed"}, {"status": "passed"}])]
        for value in invalid:
            with self.subTest(execution=value), self.assertRaises(verification.VerificationError):
                verification.verify_smoke(discovery, value)
        execution["errors"] = [{"message": "collection failed"}]
        with self.assertRaisesRegex(verification.VerificationError, "errors"):
            verification.verify_smoke(discovery, execution)
        with self.assertRaisesRegex(verification.VerificationError, "inventory"):
            verification.verify_smoke(report([]), report([]))

    def test_cli_preserves_failed_verification_as_nonzero_exit(self):
        receipt = self.root / "receipt.json"
        command = [sys.executable, "-B", str(Path(__file__).with_name("web-artifact-verification.py")),
                   "receipt", "--suite", "release", "--archive", str(self.archive), "--receipt", str(receipt)]
        created = subprocess.run(command, env=dict(os.environ, **self.env), text=True, capture_output=True)
        self.assertEqual(created.returncode, 0, created.stderr)
        self.assertEqual(json.loads(receipt.read_text()), self.receipt)
        refused = subprocess.run(command, env=dict(os.environ, **dict(self.env, SOURCE_SHA="d" * 40)),
                                 text=True, capture_output=True)
        self.assertEqual(refused.returncode, 1)
        self.assertIn("pinned release inputs", refused.stderr)

    def test_workflow_has_unconditional_verification_after_exact_artifact_upload(self):
        text = (ROOT / ".github/workflows/release-images.yml").read_text()
        server = text.split("  server-image:\n", 1)[1].split("  cloud-server-jar:\n", 1)[0]
        self.assertLess(server.index("id: server-artifact"), server.index("id: web-live"))
        self.assertIn("SERVER_ARTIFACT_ID: ${{ steps.server-artifact.outputs.artifact-id }}", server)
        self.assertIn('--archive "$RUNNER_TEMP/server-image.tar"', server)
        self.assertIn('test "$(docker info --format', server)
        self.assertIn("playwright install --only-shell --with-deps chromium", server)
        self.assertIn("web-source-verification.py", server)
        self.assertIn('git -C "$verifier" rev-parse HEAD', server)
        self.assertIn('web-verification-mode: formal', (ROOT / ".github/workflows/release.yml").read_text())
        self.assertIn("pnpm --filter @tapstate-web/e2e test", server)
        live = server.split("id: web-live", 1)[1].split("      - name:", 1)[0]
        self.assertNotIn("skip-smoke", live)
        self.assertNotIn("continue-on-error", live)
        for name, suite in [("release.yml", "release"), ("nightly-feature-test.yml", "nightly"), ("nightly-test.yml", "nightly")]:
            workflow = (ROOT / ".github/workflows" / name).read_text()
            block = workflow.split("uses: ./.github/workflows/release-images.yml", 1)[1].split("    secrets:", 1)[0]
            self.assertIn("web-verification-suite: " + suite, block)
            gates = workflow.split("  gates:" if name == "release.yml" else "  verify-full-", 1)[1]
            self.assertRegex(gates, r"needs:.*release-images")


if __name__ == "__main__":
    unittest.main()
