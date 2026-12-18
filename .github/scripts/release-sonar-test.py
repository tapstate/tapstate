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

    @patch.dict(os.environ, SONAR_TOKEN="fixture")
    def test_administration_uses_configured_http_or_https(self):
        for scheme in ("http", "https"):
            for operation in ("record", "retry"):
                host = f"{scheme}://sonar.example.invalid:9000/sonar"
                with (
                    self.subTest(operation=operation, scheme=scheme),
                    patch.dict(os.environ, SONAR_HOST_URL=host),
                    patch.object(release, "github", side_effect=[dict(tag_name="v1.0.0"), dict(sha=SHA)]),
                    patch.object(release, "build_opener") as opener,
                ):
                    # Stop at the first API request without contacting any server.
                    opener.return_value.open.side_effect = TimeoutError()
                    with self.assertRaises(TimeoutError):
                        release.main(operation, "v1.0.0", SHA, self.first)
                    request = opener.return_value.open.call_args.args[0]
                    self.assertEqual(request.full_url.split("?")[0], host + "/api/project_analyses/search")

    def test_administration_rejects_invalid_urls_before_access(self):
        with patch.object(release, "Sonar") as sonar, patch.object(release, "github") as github:
            for host in ("ftp://localhost", "https:///missing-host", "sonar.example.invalid"):
                with patch.dict(os.environ, SONAR_HOST_URL=host), self.assertRaises(ValueError):
                    release.main("record", "v1.0.0", SHA, self.first)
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
        self.ids = {"org/tapstate": "7", "org/tapstate-web": "8", "org/tapstate-skills": "9"}
        self.heads = dict(zip(self.ids, [SHA, "b" * 40, "c" * 40]))
        self.rules = {repo: dict(name="release-freeze", target="branch", enforcement="disabled",
                                 bypass_actors=[], rules=[dict(type="update")],
                                 conditions=dict(ref_name=dict(include=["refs/heads/main"], exclude=[])))
                      for repo in self.ids}
        self.writes = []
        self.offline = None
        self.lost_reply = None
        self.moved = None
        api = patch.object(freeze, "github", side_effect=self.api)
        api.start()
        self.addCleanup(api.stop)

    def api(self, repo, path, changes=None):
        rule = self.rules[repo]
        if repo == self.offline:
            raise subprocess.CalledProcessError(1, "gh")
        if path == "rulesets/" + self.ids[repo]:
            if changes:
                self.writes.append((repo, changes["enforcement"]))
                rule.update(changes)
                if repo == self.moved:
                    self.heads[repo] = "d" * 40
                if repo == self.lost_reply and changes["enforcement"] == "active":
                    raise subprocess.TimeoutExpired("gh", 15)
            return rule.copy()
        if path == "rules/branches/main":
            return [dict(type="update", ruleset_id=int(self.ids[repo]))] if rule["enforcement"] == "active" else []
        if path == "git/ref/heads/main":
            return dict(object=dict(sha=self.heads[repo]))
        raise AssertionError(path)

    def active(self):
        return {repo for repo, rule in self.rules.items() if rule["enforcement"] == "active"}

    def test_all_three_heads_and_stale_recovery(self):
        self.assertEqual(("b" * 40, "c" * 40), freeze.acquire_all(self.ids, "1-2", SHA))
        freeze.release_all(self.ids, "1-1")
        self.assertEqual(set(self.ids), self.active())
        with self.assertRaisesRegex(RuntimeError, "unavailable"):
            freeze.acquire_all(self.ids, "2-1", SHA)
        self.assertEqual(set(self.ids), self.active())
        freeze.release_all(self.ids, "1-2")
        freeze.release_all(self.ids, "1-2")
        self.assertFalse(self.active())
        self.assertEqual(6, len(self.writes))

    def test_changed_head_aborts_and_releases_the_attempt(self):
        for self.moved in self.ids:
            with self.subTest(repo=self.moved), self.assertRaisesRegex(RuntimeError, "Main changed"):
                freeze.acquire_all(self.ids, "1-1", SHA)
            self.assertFalse(self.active())
            self.heads["org/tapstate"] = SHA

    def test_partial_failure_does_not_release_a_foreign_freeze(self):
        self.rules["org/tapstate-skills"].update(name="release-freeze-9-1", enforcement="active")
        with self.assertRaisesRegex(RuntimeError, "unavailable"):
            freeze.acquire_all(self.ids, "1-1", SHA)
        self.assertEqual({"org/tapstate-skills"}, self.active())
        self.assertEqual(4, len(self.writes))

    def test_lost_put_reply_still_rolls_back(self):
        self.lost_reply = "org/tapstate-web"
        with self.assertRaisesRegex(RuntimeError, "tapstate-web"):
            freeze.acquire_all(self.ids, "1-1", SHA)
        self.assertFalse(self.active())
        self.assertEqual(4, len(self.writes))

    def test_failed_unlock_does_not_strand_other_repositories(self):
        freeze.acquire_all(self.ids, "1-1", SHA)
        self.offline = "org/tapstate-skills"
        with self.assertRaisesRegex(RuntimeError, "tapstate-skills"):
            freeze.release_all(self.ids, "1-1")
        self.assertEqual({self.offline}, self.active())
        self.offline = None
        freeze.release_all(self.ids, "1-1")
        self.assertFalse(self.active())

    def test_preserve_foreign_or_misconfigured_rule(self):
        for field, value in [("name", "other"), ("enforcement", "active"), ("bypass_actors", [{}]),
                             ("rules", []), ("conditions", {})]:
            with patch.dict(self.rules["org/tapstate"], {field: value}), self.assertRaises(RuntimeError):
                freeze.acquire_all(self.ids, "1-1", SHA)
        with patch.dict(self.ids, {"org/tapstate-web": ""}), self.assertRaises(ValueError):
            freeze.acquire_all(self.ids, "1-1", SHA)
        self.assertFalse(self.writes)


if __name__ == "__main__":
    unittest.main()
