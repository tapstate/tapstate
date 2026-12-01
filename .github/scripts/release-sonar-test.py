"""Exercise release SonarQube dispatch, retries and the recorded analysis result offline."""

import importlib.util
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch


HERE = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("release_sonar", HERE / "release-sonar.py")
sonar = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(sonar)
REPO = "repos/example/tapstate"
TAG = "v1.2.3"
SHA = "a" * 40


def run(status, conclusion, attempt=1, sha=SHA, run_id=42):
    return {
        "id": run_id,
        "html_url": f"https://example.invalid/runs/{run_id}",
        "event": "workflow_dispatch",
        "head_branch": TAG,
        "head_sha": sha,
        "path": ".github/workflows/ci.yml",
        "display_title": f"Release SonarQube {TAG}",
        "run_attempt": attempt,
        "status": status,
        "conclusion": conclusion,
    }


class ReleaseSonarDispatchTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.summary = Path(self.temp.name) / "summary"
        self.calls = []
        self.latest = TAG
        self.existing = []
        self.artifacts = [
            {"artifacts": [{"name": "ci-snapshot-lock", "expired": False}]},
            {"artifacts": [{"name": "ci-shard-plan", "expired": False}]},
        ]
        self.replies = iter([run("completed", "success")])
        self.dispatched_id = 42

    def api(self, endpoint, *options):
        self.calls.append((endpoint, options))
        if endpoint == f"{REPO}/releases/latest":
            return json.dumps({"tag_name": self.latest})
        if endpoint.startswith(f"{REPO}/actions/workflows/ci.yml/runs?"):
            return json.dumps({"workflow_runs": self.existing})
        if endpoint == f"{REPO}/actions/workflows/ci.yml/dispatches":
            self.assertIn(f"ref={TAG}", options)
            self.assertIn("inputs[release-sonar]=true", options)
            return json.dumps({"workflow_run_id": self.dispatched_id,
                               "html_url": f"https://example.invalid/runs/{self.dispatched_id}"})
        if endpoint == f"{REPO}/actions/runs/42/artifacts?per_page=100":
            self.assertEqual(("--paginate", "--slurp"), options)
            return json.dumps(self.artifacts)
        if endpoint == f"{REPO}/actions/runs/42/rerun-failed-jobs":
            return ""
        if endpoint == f"{REPO}/actions/runs/42":
            return json.dumps(next(self.replies))
        if endpoint == f"{REPO}/actions/runs/{self.dispatched_id}":
            return json.dumps(run("completed", "success", run_id=self.dispatched_id))
        self.fail(f"Unexpected API call: {endpoint}")

    def refresh(self):
        with patch.object(sonar, "gh_api", side_effect=self.api), patch.object(sonar.time, "sleep"):
            sonar.refresh(REPO, TAG, SHA, self.summary)

    def test_dispatches_for_the_published_tag(self):
        self.refresh()
        self.assertIn("Started SonarQube CI", self.summary.read_text())
        self.assertIn("SonarQube CI passed", self.summary.read_text())

    def test_superseded_retry_makes_no_actions_request(self):
        self.latest = "v1.2.4"
        self.refresh()
        self.assertEqual([(f"{REPO}/releases/latest", ())], self.calls)
        self.assertIn("skipped", self.summary.read_text())

    def test_reuses_active_and_successful_runs(self):
        for existing in (run("in_progress", None), run("completed", "success")):
            with self.subTest(existing=existing):
                self.calls.clear()
                self.existing = [existing]
                self.replies = iter([run("completed", "success")])
                self.refresh()
                self.assertFalse(any(path.endswith(("dispatches", "rerun-failed-jobs")) for path, _ in self.calls))
        self.assertIn("Reusing SonarQube CI", self.summary.read_text())

    def test_retry_waits_for_a_new_attempt_of_the_same_run(self):
        failed = run("completed", "failure")
        self.existing = [failed]
        self.replies = iter([failed, run("in_progress", None, 2), run("completed", "success", 2)])
        self.refresh()
        self.assertIn((f"{REPO}/actions/runs/42/rerun-failed-jobs", ("-X", "POST")), self.calls)
        self.assertFalse(any(path.endswith("/dispatches") for path, _ in self.calls))
        self.assertIn("SonarQube CI passed", self.summary.read_text())

    def test_retry_starts_a_full_run_when_an_input_artifact_is_unavailable(self):
        failed = run("completed", "failure")
        self.existing = [failed]
        self.dispatched_id = 43
        for artifacts in (
            [{"name": "ci-shard-plan", "expired": False}],
            [{"name": "ci-shard-plan", "expired": False}, {"name": "ci-snapshot-lock", "expired": True}],
        ):
            with self.subTest(artifacts=artifacts):
                self.artifacts = [{"artifacts": artifacts}]
                self.calls.clear()
                self.replies = iter([run("completed", "failure", 2)])
                self.summary.unlink(missing_ok=True)
                self.refresh()
                self.assertFalse(any(path.endswith("/rerun-failed-jobs") for path, _ in self.calls))
                self.assertTrue(any(path.endswith("/dispatches") for path, _ in self.calls))
                self.assertIn("[CI run 43]", self.summary.read_text())

    def test_failed_ci_does_not_report_a_refresh(self):
        self.replies = iter([run("completed", "failure")])
        with self.assertRaisesRegex(RuntimeError, "concluded failure"):
            self.refresh()
        self.assertNotIn("passed", self.summary.read_text())

    def test_refuses_a_run_at_another_commit(self):
        self.replies = iter([run("completed", "success", sha="b" * 40)])
        with self.assertRaisesRegex(RuntimeError, "did not match"):
            self.refresh()


class SonarVersionTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root = Path(self.temp.name)
        self.summary = root / "summary"
        self.output = root / "output"
        self.env = dict(os.environ, PATH=f"{root}{os.pathsep}{os.environ['PATH']}", RUNNER_TEMP=str(root),
                        SONAR_HOST_URL="https://sonar.example.invalid", SONAR_TOKEN="fixture",
                        GITHUB_STEP_SUMMARY=str(self.summary), GITHUB_OUTPUT=str(self.output))
        curl = root / "curl"
        curl.write_text("""#!/usr/bin/env bash
case "$*" in
  */project_analyses/search*)
    printf '{"analyses":[{"events":[{"category":"VERSION","name":"%s"}]}]}' "$FIXTURE_VERSION"
    ;;
  */ce/task*)
    printf '{"task":{"status":"SUCCESS","analysisId":"fixture-analysis"}}'
    ;;
  */qualitygates/project_status*)
    printf '{"projectStatus":{"status":"%s"}}' "$FIXTURE_GATE"
    ;;
  *) exit 2 ;;
esac
""")
        curl.chmod(0o755)
        maven = root / "mvn"
        maven.write_text("""#!/usr/bin/env bash
set -e
[[ " $* " == *' -Dsonar.branch.name=main '* ]]
[[ " $* " == *' -Dsonar.projectVersion=1.2.3 '* ]]
[[ " $* " == *" -Dsonar.scm.revision=$FIXTURE_SHA "* ]]
[[ "$FIXTURE_UPLOAD" = yes ]] || exit 1
for arg; do
  if [[ "$arg" == -Dsonar.scanner.metadataFilePath=* ]]; then
    printf 'ceTaskId=fixture-task\n' > "${arg#*=}"
  fi
done
[[ "$FIXTURE_GATE" = OK ]]
""")
        maven.chmod(0o755)

    def command(self, *args, upload="yes", gate="OK", version="1.2.3"):
        environment = dict(self.env, FIXTURE_SHA=SHA, FIXTURE_UPLOAD=upload, FIXTURE_GATE=gate, FIXTURE_VERSION=version)
        return subprocess.run(["bash", str(HERE / "sonar-version.sh"), *args], env=environment,
                              text=True, capture_output=True, timeout=15)

    def test_reads_the_recorded_version_for_regular_main_analysis(self):
        result = self.command("current")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual("1.2.3", result.stdout.strip())

    def test_records_a_published_analysis(self):
        result = self.command("release", "1.2.3", SHA)
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn(f"commit `{SHA}`", self.summary.read_text())
        self.assertEqual("release-status=recorded\n", self.output.read_text())

    def test_rejects_a_missing_version_event(self):
        result = self.command("release", "1.2.3", SHA, version="1.2.2")
        self.assertNotEqual(0, result.returncode)
        self.assertIn("main version event is missing", result.stdout)

    def test_distinguishes_an_upload_failure_from_a_gate_failure(self):
        result = self.command("release", "1.2.3", SHA, upload="no")
        self.assertNotEqual(0, result.returncode)
        self.assertIn("upload did not complete", result.stdout)
        result = self.command("release", "1.2.3", SHA, gate="ERROR")
        self.assertNotEqual(0, result.returncode)
        self.assertIn("recorded 1.2.3, but the quality gate", result.stdout)
        self.assertIn("fixture-analysis", self.summary.read_text())


if __name__ == "__main__":
    unittest.main()
