"""Exercise the release API boundary without publishing or submitting scans."""

from importlib.util import module_from_spec, spec_from_file_location
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
SHA = "a" * 40


def script(name):
    spec = spec_from_file_location(name, HERE / (name + ".py"))
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


release = script("release-sonar")
freeze = script("release-freeze")


class MainHistory(release.Sonar):
    def __init__(self):
        self.project = "fixture"
        self.rows = []
        self.baseline = None
        self.writes = []
        self.failed = set()
        self.break_set = False
        self.break_readback = False

    def scan(self, sha):
        # Sonar moves the rolling version event to the new main analysis.
        for row in self.rows:
            row["events"] = [e for e in row["events"] if e["name"] != "main-SNAPSHOT"]
        key = str(len(self.rows) + 1)
        self.rows.insert(0, dict(key=key, revision=sha, projectVersion="main-SNAPSHOT",
                                 events=[dict(key="event" + key, category="VERSION", name="main-SNAPSHOT")]))
        return key

    def call(self, path, post=False, **args):
        if post:
            self.writes.append(path)
        if path == "project_analyses/search":
            assert not post and args["project"] == self.project and args["branch"] == "main"
            offset = (args["p"] - 1) * args["ps"]
            return dict(paging=dict(total=len(self.rows)), analyses=[
                dict(row, manualNewCodePeriodBaseline=row["key"] == self.baseline)
                for row in self.rows[offset:offset + args["ps"]]])
        if path == "qualitygates/project_status":
            assert not post
            return dict(projectStatus=dict(status="ERROR" if args["analysisId"] in self.failed else "OK"))
        if path == "new_code_periods/show":
            assert not post
            if "branch" not in args:
                return dict(type="PREVIOUS_VERSION", inherited=True)
            return dict(branchKey=args["branch"], type="SPECIFIC_ANALYSIS",
                        value="wrong" if self.break_readback else self.baseline)
        assert post
        if path == "project_analyses/update_event":
            row = next(r for r in self.rows if any(e["key"] == args["event"] for e in r["events"]))
            row["events"][0]["name"] = row["projectVersion"] = args["name"]
        elif path == "project_analyses/create_event":
            row = next(r for r in self.rows if r["key"] == args["analysis"])
            assert not row["events"] and args["category"] == "VERSION"
            row["events"].append(dict(key="new", category="VERSION", name=args["name"]))
            row["projectVersion"] = args["name"]
        elif path == "new_code_periods/set":
            assert args["type"] == "SPECIFIC_ANALYSIS" and args["project"] == self.project and args["branch"] == "main"
            if self.break_set:
                raise TimeoutError()
            self.baseline = args["value"]
        else:
            raise AssertionError(path)


class ReleaseSonarTest(unittest.TestCase):
    def setUp(self):
        self.server = MainHistory()
        self.first = self.server.scan(SHA)

    def test_two_releases_and_intervening_main(self):
        s = self.server
        s.record("v1.0.0", SHA, self.first)
        s.scan("b" * 40)
        second = s.scan("c" * 40)
        self.assertEqual(self.first, s.baseline)
        s.record("v1.1.0", "c" * 40, second)
        s.scan("d" * 40)
        self.assertEqual(second, s.baseline)
        self.assertEqual(["main-SNAPSHOT", "1.1.0", "1.0.0"],
                         [event["name"] for row in s.rows for event in row["events"]])
        self.assertEqual(4, len(s.writes))

    def test_expired_wrong_sha_or_red_gate_never_writes(self):
        s = self.server
        for sha, key in [(SHA, "expired"), ("c" * 40, self.first)]:
            with self.assertRaises(ValueError):
                s.record("v1.0.0", sha, key)
        s.failed.add(self.first)
        with self.assertRaises(ValueError):
            s.resolve(SHA)
        self.assertFalse(s.writes)

    def test_partial_write_retry_and_readback(self):
        s = self.server
        s.scan("b" * 40)
        s.break_set = True
        with self.assertRaises(TimeoutError):
            s.record("v1.0.0", SHA, self.first)
        s.break_set = False
        s.break_readback = True
        with self.assertRaises(ValueError):
            s.record("v1.0.0", SHA, self.first)
        s.break_readback = False
        s.record("v1.0.0", SHA, self.first)
        self.assertEqual(["project_analyses/create_event", "new_code_periods/set", "new_code_periods/set"], s.writes)
        with self.assertRaisesRegex(ValueError, "historical"):
            s.record("v1.1.0", SHA, self.first)

    def test_approval_must_recheck_the_original_analysis(self):
        with patch.object(release, "Sonar", return_value=self.server):
            release.main("verify", "v1.0.0", SHA, self.first)
            self.server.scan(SHA)
            self.server.rows.pop()
            with self.assertRaises(ValueError):
                release.main("verify", "v1.0.0", SHA, self.first)
            self.assertFalse(self.server.writes)

    @patch.dict(os.environ, SONAR_HOST_URL="http://example.invalid")
    def test_administration_refuses_plain_http(self):
        with patch.object(release, "Sonar") as sonar, patch.object(release, "github") as github:
            for operation in ("record", "retry"):
                with self.assertRaisesRegex(ValueError, "HTTPS"):
                    release.main(operation, "v1.0.0", SHA, self.first)
            sonar.assert_not_called()
            github.assert_not_called()

    @patch.dict(os.environ, SONAR_HOST_URL="https://example.invalid")
    def test_superseded_or_moved_tag_cannot_write(self):
        with patch.object(release, "Sonar") as sonar, patch.object(release, "report"), patch.object(
                release, "github", side_effect=[dict(tag_name="v2.0.0"), dict(tag_name="v1.0.0"), dict(sha="b"*40)]):
            release.main("retry", "v1.0.0", SHA)
            with self.assertRaises(ValueError):
                release.main("record", "v1.0.0", SHA, self.first)
            sonar.assert_not_called()

    def test_missing_emergency_evidence(self):
        for required in ("true", "false"):
            with tempfile.TemporaryDirectory() as d:
                result = subprocess.run(["python3", str(HERE / "release-sonar.py"), "resolve", "v1.0.0", SHA],
                                        env={"PATH": os.environ["PATH"], "CHECK_MAIN_CI": required,
                                             "GITHUB_STEP_SUMMARY": d + "/summary"}, capture_output=True, text=True)
                self.assertEqual(required == "false", result.returncode == 0)
                if required == "false":
                    self.assertIn("::warning::", result.stdout)


class ReleaseWaitTest(unittest.TestCase):
    def test_waits_then_verifies_required_checks_on_the_pin(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ["release-wait-checks.sh", "checks-on-commit.sh"]:
                (root / name).write_bytes((HERE / name).read_bytes())
            for name, body in {
                "sleep": "touch polled",
                "gh": """case "$*" in
  *actions/workflows/ci.yml/runs*)
    [[ "$*" == *"event=push"* && "$*" == *"head_sha=$SHA"* ]] || exit 2
    if [[ "$MODE" == missing ]]; then exit 0; fi
    if [[ -f polled ]]; then echo completed; else echo queued; fi ;;
  *rules/branches/main*) echo build ;;
  *"commits/$SHA/check-runs"*)
    if [[ "$MODE" != absent ]]; then
      printf 'build\\tcompleted\\t%s\\t2026-01-01\\n' "$MODE"
    fi ;;
  *) exit 2 ;;
esac"""
            }.items():
                (root / name).write_text("#!/bin/bash\nset -eu\n" + body)
                (root / name).chmod(0o755)
            for mode in ("success", "failure", "missing", "absent"):
                (root / "polled").unlink(missing_ok=True)
                env = dict(PATH=tmp + os.pathsep + os.environ["PATH"], MODE=mode,
                           SHA=SHA, GITHUB_REPOSITORY="fixture/repo")
                run = subprocess.run(["bash", "release-wait-checks.sh", SHA, "main"], cwd=root,
                                     env=env, capture_output=True, timeout=5, text=True)
                self.assertEqual(mode == "success", run.returncode == 0, run.stdout + run.stderr)
                self.assertEqual(mode != "missing", (root / "polled").exists())


class FreezeTest(unittest.TestCase):
    def setUp(self):
        self.rule = dict(name="release-freeze", target="branch", enforcement="disabled", bypass_actors=[],
                         conditions=dict(ref_name=dict(include=["refs/heads/main"], exclude=[])),
                         rules=[dict(type="update")])
        self.writes = []
        def api(path, changes=None):
            if path == "rulesets/7":
                if changes:
                    self.writes.append(changes)
                    self.rule.update(changes)
                return self.rule.copy()
            if path == "rules/branches/main":
                return [dict(type="update", ruleset_id=7)] if self.rule["enforcement"] == "active" else []
            if path == "git/ref/heads/main":
                return dict(object=dict(sha=SHA))
            raise AssertionError(path)
        self.api = patch.object(freeze, "github", side_effect=api)
        self.api.start()
        self.addCleanup(self.api.stop)

    def test_race_and_recovery(self):
        with self.assertRaisesRegex(RuntimeError, "Main changed"):
            freeze.change("freeze", "7", "1-1", "b"*40)
        freeze.change("unfreeze", "7", "1-1", SHA)
        freeze.change("freeze", "7", "1-2", SHA)
        freeze.change("unfreeze", "7", "1-1", SHA)
        self.assertEqual("active", self.rule["enforcement"])
        with self.assertRaises(ValueError):
            freeze.change("freeze", "7", "2-1", SHA)
        freeze.change("unfreeze", "7", "1-2", SHA)
        freeze.change("unfreeze", "7", "1-2", SHA)
        self.assertEqual("disabled", self.rule["enforcement"])
        self.assertEqual(4, len(self.writes))

    def test_preserve_foreign_or_misconfigured_rule(self):
        for field, value in [("name", "other"), ("enforcement", "active"), ("bypass_actors", [{}]),
                             ("rules", []), ("conditions", {})]:
            with patch.dict(self.rule, {field: value}), self.assertRaises(ValueError):
                freeze.change("freeze", "7", "1-1", SHA)
        self.assertFalse(self.writes)


if __name__ == "__main__":
    unittest.main()
