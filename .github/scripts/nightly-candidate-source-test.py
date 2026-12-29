#!/usr/bin/env python3
"""Protect partial candidate source selection from formal Nightly admission."""

import subprocess
from pathlib import Path
import unittest

from nightly_candidate_source import BASELINES, candidate_release_version, candidate_source


class HistoricalRuntimeCandidateTests(unittest.TestCase):
    def setUp(self):
        self.source = BASELINES["0.9"]
        self.event = {"repository": {"default_branch": "main"}, "inputs": {
            "candidate-op-runtime-sha": self.source, "candidate-op-web-sha": "eb2e1bfc8fb8881f90973f2c6947c8961581fcb3",
        }}
        self.environment = {"GITHUB_REPOSITORY": "tapstate/tapstate", "GITHUB_EVENT_NAME": "workflow_dispatch",
                            "GITHUB_REF": "refs/heads/ws/verification", "GITHUB_SHA": "a" * 40}

    def test_exact_supported_tag_ancestor_is_allowed_only_as_a_partial_candidate(self):
        calls = []
        def ancestor(base, head):
            calls.append((base, head))
            return True
        self.assertEqual(candidate_source(self.event, self.environment, ancestor), self.source)
        self.assertEqual(calls, [(self.source, "a" * 40)])
        self.assertIsNone(candidate_source({"inputs": {}}, self.environment))

    def test_published_candidates_use_release_identity_even_when_the_tag_pom_lags(self):
        published = {
            "0.9": ("0.9.0", "eb2e1bfc8fb8881f90973f2c6947c8961581fcb3"),
            "0.10": ("0.10.2", "92793c2068350b9c6e53ad5f014a640dd24c7ae5"),
        }
        for family, (version, web) in published.items():
            with self.subTest(family=family):
                self.assertEqual(candidate_release_version(BASELINES[family], web), version)
                with self.assertRaisesRegex(ValueError, "Web"):
                    candidate_release_version(BASELINES[family], "b" * 40)
        self.assertEqual(candidate_release_version("c" * 40, "b" * 40), "")

    def test_formal_default_branch_forks_and_mixed_modes_are_refused(self):
        for update in ({"GITHUB_REF": "refs/heads/main"}, {"GITHUB_EVENT_NAME": "push"},
                       {"GITHUB_REF": "refs/tags/v0.9.0"}, {"GITHUB_REPOSITORY": "fork/tapstate"},
                       {"NIGHTLY_BATCH_SOURCE": "a" * 40}):
            with self.subTest(update=update), self.assertRaises(ValueError):
                candidate_source(self.event, dict(self.environment, **update), lambda *args: True)
        for key, value in (("candidate-op-runtime-sha", "v0.9.0"), ("candidate-op-web-sha", ""),
                           ("source-sha", "a" * 40), ("maintenance-tag", "v0.9.0"),
                           ("maintenance-web-sha", "b" * 40), ("maintenance-version", "0.9.1"),
                           ("connector-only", "true"), ("reactor-only", "true"), ("connector-inputs", "release")):
            with self.subTest(input=key), self.assertRaises(ValueError):
                event = dict(self.event, inputs=dict(self.event["inputs"], **{key: value}))
                candidate_source(event, self.environment, lambda *args: True)

    def test_historical_runtime_workflow_seals_inputs_and_keeps_formal_gate_excluded(self):
        root = Path(__file__).resolve().parents[2]
        for name in ("nightly-feature-test.yml", "nightly-test.yml"):
            text = (root / ".github/workflows" / name).read_text()
            self.assertIn("candidate-op-runtime-sha:", text)
            self.assertIn("candidate-version: ${{ steps.pin.outputs.candidate-version }}", text)
            self.assertIn("CANDIDATE_VERSION: ${{ needs.source.outputs.candidate-version }}", text)
            maven = text.split("  maven-inputs:\n", 1)[1].split("\n  reactor-regression:", 1)[0]
            self.assertIn("inputs.candidate-op-runtime-sha != ''", maven)
            self.assertIn("image-only: ${{ inputs.candidate-op-runtime-sha != '' }}", maven)
            images = text.split("  release-images:\n", 1)[1].split("\n  gate-selftests:", 1)[0]
            self.assertIn("inputs.candidate-op-runtime-sha == '' || needs.maven-inputs.result == 'success'", images)
            self.assertIn("maven-input-id: ${{ needs.maven-inputs.outputs.artifact-id }}", images)
            self.assertIn("inputs.candidate-op-web-sha != '' && 'verify-only' || 'formal'", images)
            full = text.split("  verify-full-", 1)[1]
            self.assertRegex(full, r"!inputs[.]candidate-op-web-sha")
        maven_workflow = (root / ".github/workflows/nightly-maven.yml").read_text()
        self.assertIn("default: false", maven_workflow.split("image-only:", 1)[1].split("existing-artifact-id:", 1)[0])
        self.assertIn('if [[ "$IMAGE_ONLY" == true ]]; then phase=prepare-image; fi', maven_workflow)
        source = (root / ".github/scripts/nightly-source.py").read_text()
        self.assertIn("candidate_source(event, os.environ)", source)
        self.assertIn("record['diagnostic_only'] = True", source)

    def test_other_supported_maintenance_requires_protected_branch_and_both_ancestries(self):
        self.source = "c" * 40
        self.event["inputs"]["candidate-op-runtime-sha"] = self.source
        calls = []
        def api(path):
            calls.append(path)
            if "/branches/" in path:
                return {"protected": True, "commit": {"sha": "d" * 40}}
            return {"status": "ahead"}
        self.assertEqual(candidate_source(self.event, self.environment, lambda *args: False, api), self.source)
        self.assertIn("repos/tapstate/tapstate/compare/" + BASELINES["0.9"] + "..." + self.source, calls)
        self.assertIn("repos/tapstate/tapstate/compare/" + self.source + "..." + "d" * 40, calls)
        def unrelated(path):
            return {"protected": True, "commit": {"sha": "d" * 40}} if "/branches/" in path else {"status": "diverged"}
        with self.assertRaisesRegex(ValueError, "outside"):
            candidate_source(self.event, self.environment, lambda *args: False, unrelated)
        with self.assertRaisesRegex(ValueError, "outside"):
            candidate_source(self.event, self.environment, lambda *args: False,
                             lambda path: {"protected": False, "commit": {"sha": "d" * 40}})
        def unavailable(path):
            raise subprocess.CalledProcessError(1, ["gh", "api", path])
        with self.assertRaisesRegex(ValueError, r"Could not verify protected maintenance ancestry.*exit 1"):
            candidate_source(self.event, self.environment, lambda *args: False, unavailable)
        def failed_comparison(path):
            if "/branches/" in path:
                return {"protected": True, "commit": {"sha": "d" * 40}}
            raise subprocess.CalledProcessError(2, ["gh", "api", path])
        with self.assertRaisesRegex(ValueError, r"Could not verify protected maintenance ancestry.*exit 2"):
            candidate_source(self.event, self.environment, lambda *args: False, failed_comparison)


if __name__ == "__main__":
    unittest.main()
