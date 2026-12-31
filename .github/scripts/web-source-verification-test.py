#!/usr/bin/env python3
"""Keep historical source coverage independent of newer verifier infrastructure."""

import importlib.util
import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("web_source_verification", Path(__file__).with_name("web-source-verification.py"))
verification = importlib.util.module_from_spec(spec)
spec.loader.exec_module(verification)


class PinnedFrontendSourceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.manifest(".", "tapstate-web", ["typecheck", "lint", "ui:docs:check"])
        for app in ("web", "cloud"):
            self.manifest("apps/" + app, app, ["i18n:check", "test", "build"])
        self.manifest("packages/ui", "@tapstate-web/ui", ["typecheck", "storybook:build"])

    def manifest(self, path, name, scripts):
        directory = self.root / path
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "package.json").write_text(json.dumps({
            "name": name, "scripts": {script: "existing-source-command" for script in scripts},
        }))

    def test_old_source_runs_both_original_app_suites_and_its_storybook_build(self):
        checks = verification.commands(self.root, "op-0.9-v1", "checks")
        self.assertIn(["pnpm", "typecheck"], checks)
        self.assertIn(["pnpm", "lint"], checks)
        for app in ("web", "cloud"):
            self.assertIn(["pnpm", "--filter", app, "test", "--maxWorkers=2"], checks)
            self.assertIn(["pnpm", "--filter", app, "i18n:check"], checks)
        browser = verification.commands(self.root, "op-0.9-v1", "browser")
        self.assertEqual(browser, [["pnpm", "--filter", "@tapstate-web/ui", "storybook:build"]])
        self.assertFalse(any("@tapstate-web/e2e" in command for command in checks))

    def test_newer_legacy_source_retains_its_actual_ui_browser_and_docs_tests(self):
        self.manifest("packages/ui", "@tapstate-web/ui", ["typecheck", "test"])
        self.manifest("packages/ui-docs", "@tapstate-web/ui-docs", ["build"])
        browser = verification.commands(self.root, "op-0.10-v1", "browser")
        self.assertIn(["pnpm", "--filter", "@tapstate-web/ui", "test", "--maxWorkers=2"], browser)
        self.assertIn(["pnpm", "--filter", "@tapstate-web/ui-docs", "build"], browser)
        self.assertTrue(any("playwright" in command for command in browser))

    def test_current_contract_cannot_ignore_missing_new_source_suites(self):
        with self.assertRaisesRegex(verification.SourceError, "test:runner"):
            verification.commands(self.root, "op-current-v1", "checks")
        self.manifest("e2e", "@tapstate-web/e2e", ["test", "test:runner"])
        with self.assertRaisesRegex(verification.SourceError, "full browser"):
            verification.commands(self.root, "op-current-v1", "checks")
        (self.root / "e2e/playwright.config.ts").write_text("existing full source suite")
        checks = verification.commands(self.root, "op-current-v1", "checks")
        self.assertIn(["pnpm", "--filter", "@tapstate-web/e2e", "test:runner"], checks)
        with self.assertRaisesRegex(verification.SourceError, "build"):
            verification.commands(self.root, "op-current-v1", "browser")

    def test_full_vitest_inventory_and_only_the_existing_java_fixture_skip_are_accepted(self):
        paths = ["features/a.test.ts", "features/pipelines/components/reference-wizard/PipelineAiCopilot.test.tsx"]
        discovery = [{"file": str(self.root / "apps/web" / path)} for path in paths]
        report = {"success": True, "numFailedTests": 0, "numFailedTestSuites": 0,
            "numPassedTests": 2, "testResults": [
                {"name": str(self.root / "apps/web" / path), "assertionResults": [{"title": "a real assertion", "status": "passed"}]}
                for path in paths]}
        report["testResults"][1]["assertionResults"].append({"title": "consumes a Java-produced stream through the real AI SDK client", "status": "pending"})
        result = verification.verify_vitest(discovery, report, self.root, "web")
        self.assertEqual(result, {"discoveredFiles": 2, "executedFiles": 2, "passedTests": 2, "knownConditionalSkips": 1})
        for mutate in (
            lambda value: value["testResults"].pop(),
            lambda value: value["testResults"][0]["assertionResults"].clear(),
            lambda value: value["testResults"][0]["assertionResults"].append({"title": "new skip", "status": "pending"}),
            lambda value: value.update(numPassedTests=3),
        ):
            with self.subTest(mutation=mutate):
                changed = copy.deepcopy(report)
                mutate(changed)
                with self.assertRaises(verification.SourceError):
                    verification.verify_vitest(discovery, changed, self.root, "web")
        for files in ([], [discovery[0], discovery[0]], [{"file": "../cloud/other.test.ts"}]):
            with self.subTest(discovery=files), self.assertRaises(verification.SourceError):
                verification.verify_vitest(files, report, self.root, "web")

    def test_cli_preserves_vitest_discovery_error_and_stops_before_execution(self):
        git = self.root / "git"
        git.write_text("#!/bin/sh\necho " + "a" * 40 + "\n")
        git.chmod(0o700)
        pnpm = self.root / "pnpm"
        pnpm.write_text("""#!/bin/sh
if [ "$5" = list ]; then
    echo 'Unknown option --filesOnly' >&2
    exit 7
fi
if [ "$3" = test ]; then echo started > executed; fi
""")
        pnpm.chmod(0o700)
        output = self.root / "checks.json"
        result = subprocess.run([sys.executable, "-B", verification.__file__, "--root", self.root,
                                 "--contract", "op-0.9-v1", "--phase", "checks", "--output", output],
                                env={"PATH": str(self.root)}, capture_output=True, text=True)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("Unknown option --filesOnly", result.stderr)
        self.assertIn("exit status 7", result.stderr)
        self.assertFalse((self.root / "executed").exists())
        report = json.loads(output.read_text())
        self.assertFalse(report["passed"])
        self.assertEqual(report["unitTests"], {})

    def test_unknown_baseline_and_removed_original_tests_are_refused(self):
        with self.assertRaisesRegex(verification.SourceError, "Unknown"):
            verification.commands(self.root, "op-0.8-v1", "checks")
        self.manifest("apps/cloud", "cloud", ["i18n:check", "build"])
        with self.assertRaisesRegex(verification.SourceError, "test"):
            verification.commands(self.root, "op-0.9-v1", "checks")
        self.manifest("apps/cloud", "cloud", ["i18n:check", "test", "build"])
        self.manifest("packages/ui", "@tapstate-web/ui", ["typecheck"])
        with self.assertRaisesRegex(verification.SourceError, "no complete browser"):
            verification.commands(self.root, "op-0.9-v1", "browser")


if __name__ == "__main__":
    unittest.main()
