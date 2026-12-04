import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import release_performance as notes


ENV = "ubuntu-24.04-x64-op"
CASE = "nest.snapshot.basic.standard"
METRIC = "completion_ms"
VERSION = "new"
BEFORE, DATA, MERGED, LATEST = (letter * 40 for letter in "bcde")
URL = "https://github.com/tapstate/tapstate/issues/71"
BODY = f"Performance issue: {URL}"
RAW = f"https://raw.githubusercontent.com/{notes.PUBLICATION}"


class PerformanceReleaseTest(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        before = Path.cwd()
        os.chdir(scratch.name)
        self.addCleanup(os.chdir, before)
        self.git("init", "-q")
        self.git("config", "user.email", "local@example.com")
        self.git("config", "user.name", "Test")
        self.base = self.commit("base", "tree", "base")
        self.first = self.commit("First round (#11)", "operator", "first")
        self.last = self.commit("Second round (#12)", "operator", "both")
        self.release = self.commit("Maintenance (#13)", "install", "fixed")
        self.reverted = self.commit("Revert second round (#14)", "operator", "first")
        rounds = {
            f"https://github.com/{notes.CODE}/pull/{number}": {
                "merge": sha, "verified_tree": self.git("rev-parse", f"{sha}^{{tree}}"), "disposition": "retained"
            } for number, sha in ((11, self.first), (12, self.last))
        }

        entry1, raw1 = self.baseline("old", BEFORE, self.base, 97, 100)
        entry2, raw2 = self.baseline(VERSION, DATA, self.last, 98, 80)
        previous = dict(schema_version=1, active={ENV: "old"}, versions={"old": entry1})
        published = dict(schema_version=1, active={ENV: VERSION}, versions={"old": entry1, VERSION: entry2})
        self.record = {"decision": "complete", "rounds": rounds,
                       "baseline": {**entry2, "version": VERSION,
                                    "pr": f"https://github.com/{notes.PUBLICATION}/pull/50"},
                       "main_reports": {notes.CODE: {"sha": self.last, "run_id": 98, "attempt": 1}}}
        self.issue = {"labels": [{"name": "performance"}], "state": "closed", "state_reason": "completed",
                      "body": self.issue_body()}
        self.files = {
            f"{RAW}/{BEFORE}/{entry1['path']}": raw1,
            f"{RAW}/{DATA}/{entry2['path']}": raw2,
            f"{RAW}/{BEFORE}/{notes.baseline.RELEASE_RECORD}": json.dumps(previous).encode(),
            f"{RAW}/{MERGED}/{notes.baseline.RELEASE_RECORD}": json.dumps(published).encode(),
            f"{RAW}/{LATEST}/{notes.baseline.RELEASE_RECORD}": json.dumps(published).encode(),
        }
        self.responses = {
            (notes.CODE, "issues/71"): self.issue,
            (notes.CODE, "pulls/11"): {"merged": True, "merge_commit_sha": self.first, "body": BODY},
            (notes.CODE, "pulls/12"): {"merged": True, "merge_commit_sha": self.last, "body": BODY},
            (notes.PUBLICATION, "pulls/50"): {"merged": True, "merge_commit_sha": MERGED, "base": {"ref": "main"},
                                             "body": f"{BODY}\nPerformance main SHA: {self.last}"},
            (notes.PUBLICATION, f"git/commits/{MERGED}"): {"parents": [{"sha": BEFORE}, {"sha": DATA}]},
            (notes.PUBLICATION, "commits/main"): {"sha": LATEST},
        }
        for start, end in ((MERGED, LATEST), (DATA, MERGED), (BEFORE, LATEST), (DATA, LATEST)):
            self.responses[notes.PUBLICATION, f"compare/{start}...{end}"] = {"status": "ahead"}

    def git(self, *args):
        return subprocess.check_output(["git", *args], text=True).strip()

    def commit(self, subject, name, value):
        Path(name).write_text(value + "\n")
        self.git("add", "--", name)
        self.git("commit", "-qm", subject)
        return self.git("rev-parse", "HEAD")

    def issue_body(self):
        return ("Private notes: /home/user/private, https://private.invalid/a?token=SECRET\n"
                f"<!-- tapstate-performance-closeout {json.dumps(self.record)} -->")

    def baseline(self, version, commit, source, run, value):
        path = f"baselines/{ENV}/{version}/baseline.json"
        conditions = dict(case_version=1, definition_sha256="a" * 64, connector_sha256="b" * 64,
                          mode="snapshot", scale="formal", effective_load={"rows": 300},
                          environment={"os": "Linux"}, environment_profile=ENV,
                          runner={"cpu": "Fixture CPU", "runner_image": "fixture", "mongo_images": ["mongo"]})
        measurement = {"run_id": run, "attempt": 1, "code_sha": source, "manifest_sha256": "c" * 64,
                       "measured_on": "2026-12-03"}
        group = {"availability": "measured", "conditions": {"protocol": "fixture"}, "scope": "pipeline",
                 "source": "fixture", "unit": "ms", "window_ref": "completion",
                 "summary": {"count": 2, "median": value, "min": value, "max": value, "range": 0},
                 "samples": [{"repeat": i, "value": value, "evidence": f"baselines/{ENV}/{version}/evidence/{i}.json"}
                             for i in (1, 2)]}
        reference = {"conditions": conditions, "measurement": measurement,
                     "arms": {"single": {"metrics": {METRIC: [group]}}}}
        policy = {"version": 1, "cases": {CASE: {METRIC: {
            "worse": "higher", "minimum_repeats": 2, "observe_ratio": 0.1, "suspect_ratio": 0.2,
            "minimum_absolute": 1, "baseline_noise": 1,
        }}}}
        data = {"schema_version": 2, "id": "sync", "version": version, "code_sha": source,
                "environment": ENV, "kind": "accepted", "comparison_rules": policy, "memory_limits": {},
                "cases": {CASE: {"case_id": CASE, "case_version": 1, "status": "completed",
                                 "first": "current", "current": reference}}}
        body = json.dumps(data).encode()
        return {"path": path, "code_sha": source, "commit": commit, "environment": ENV,
                "id": "sync", "sha256": hashlib.sha256(body).hexdigest()}, body

    def render(self, release, bodies=(BODY,), *, base=None):
        def response(repo, endpoint):
            return self.responses[repo, endpoint]

        def content(url):
            return self.files[url]

        with patch.object(notes, "read", side_effect=response) as read, \
             patch.object(notes.baseline, "get_bytes", side_effect=content):
            result = notes.section(bodies, base or self.base, release)
        return result, read.call_count

    def test_only_the_version_with_both_rounds_gets_the_cumulative_improvement(self):
        self.assertEqual("", self.render(self.first)[0])
        result, _ = self.render(self.release, (BODY, BODY))
        self.assertIn("## Performance improvements", result)
        self.assertIn("300 rows", result)
        self.assertIn("100 to 80 ms", result)
        self.assertEqual(1, result.count(f"`{CASE}`"))
        self.assertIn(f"/blob/{DATA}/baselines/{ENV}/{VERSION}/baseline.json", result)
        self.assertIn(URL, result)
        for private in ("private.invalid", "/home/user/private", "SECRET"):
            self.assertNotIn(private, result)
        self.assertEqual("", self.render(self.release, base=self.last)[0])

    def test_reverted_content_is_excluded_even_when_its_commits_are_ancestors(self):
        self.assertEqual("", self.render(self.reverted)[0])

    def test_unpublished_or_unreadable_evidence_never_supplies_numbers(self):
        publication = self.responses[notes.PUBLICATION, "pulls/50"]
        for phase in ("not merged", "corrupt data", "missing issue"):
            with self.subTest(phase=phase):
                if phase == "not merged":
                    publication["merged"] = False
                elif phase == "corrupt data":
                    publication["merged"] = True
                    self.files[f"{RAW}/{DATA}/baselines/{ENV}/{VERSION}/baseline.json"] = b"{}"
                else:
                    del self.responses[notes.CODE, "issues/71"]
                result, _ = self.render(self.release)
                self.assertIn(notes.UNAVAILABLE, result)
                self.assertNotIn("100 to 80", result)

    def test_release_entrypoint_preserves_existing_sections_with_missing_performance_evidence(self):
        driver = Path(notes.__file__).resolve().parents[1] / ".github/scripts/release-notes.sh"
        binary = Path("bin").resolve()
        binary.mkdir()
        gh = binary / "gh"
        gh.write_text("""#!/bin/sh
case "$3" in
  11) printf '%s\n' 'Performance issue: https://private.invalid/issues/71?token=SECRET' ;;
  12) printf '%s\n' '### Release note' '**Kind:** fix' 'A regular release note.' ;;
esac
""")
        gh.chmod(0o755)
        env = {**os.environ, "PATH": f"{binary}:{os.environ['PATH']}"}
        result = subprocess.check_output(["bash", str(driver), "--version", "1.2.3", "--base",
                                          self.base, "--sha", self.release], text=True, env=env)
        self.assertIn("## Fixes\n\n* A regular release note.", result)
        self.assertIn(notes.UNAVAILABLE, result)
        self.assertIn("## Known limits in this preview", result)
        self.assertNotIn("private.invalid", result)
        self.assertNotIn("SECRET", result)
        self.assertNotIn("## What's Changed", result)

    def test_ordinary_release_avoids_publication_lookups(self):
        self.assertEqual(("", 0), self.render(self.release, ("Ordinary issue reference #71", f"```\n{BODY}\n```")))


if __name__ == "__main__":
    unittest.main()
