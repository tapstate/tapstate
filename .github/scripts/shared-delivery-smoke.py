#!/usr/bin/env python3
"""Exercise the receipts accepted by the required pull request check."""

from copy import deepcopy
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

CHECKER = Path(__file__).with_name("shared-delivery.py")
SPEC = spec_from_loader("shared_delivery", SourceFileLoader("shared_delivery", str(CHECKER)))
gate = module_from_spec(SPEC)
SPEC.loader.exec_module(gate)

REPO = "example/project"
HEAD, BASE, MERGE = "1" * 40, "2" * 40, "3" * 40
PRIMARY, PR = 11, 22


def marker(kind, value, number, login="maintainer"):
    time = f"2026-01-01T00:00:0{number}Z"
    return {"body": f"<!-- tapstate-shared-{kind} {json.dumps(value)} -->", "id": number,
            "created_at": time, "updated_at": time, "user": {"login": login, "type": "User"}}


class SharedDelivery(unittest.TestCase):
    def setUp(self):
        self.issues = {"11": ["A", "B"], "12": ["A", "B"], "13": ["A", "B", "C"], "14": ["A"]}
        self.scope = {"primary": PRIMARY, "issues": self.issues}
        self.verification = {"scope": 1, "head": HEAD, "base": BASE, "results": {
            number: {target: {"verdict": "passed", "evidence": "https://github.com/example/project/actions/runs/1"}
                     for target in targets} for number, targets in self.issues.items()}}
        self.ready = {"scope": 1, "verification": 2, "head": HEAD, "base": BASE,
                      "scope_digest": gate.sha256(self.scope), "verification_digest": gate.sha256(self.verification)}
        self.pr = {"body": gate.INTENT, "user": {"login": "maintainer"}, "number": PR, "state": "open",
                   "head": {"sha": HEAD, "repo": {"full_name": REPO}},
                   "base": {"sha": BASE, "repo": {"full_name": REPO}, "ref": "main"}}
        self.event = {"pull_request": deepcopy(self.pr)}

    def comments(self):
        return [marker("scope", self.scope, 1), marker("verification", self.verification, 2),
                marker("ready", self.ready, 3)]

    def github(self, path, *args):
        if path.endswith(f"/pulls/{PR}"):
            return self.pr
        if path.endswith("/comments?per_page=100"):
            return [self.comments()[:1], self.comments()[1:]]
        if path.endswith("/maintainer/permission"):
            return {"permission": "write"}
        if path.endswith("/reader/permission"):
            return {"permission": "read"}
        if path.endswith("/ref/heads/main"):
            return {"object": {"sha": self.pr["base"]["sha"]}}
        if path == "graphql":
            return {"data": {"repository": self.development()}}
        self.fail(path)

    def development(self):
        def pair(path):
            edge = {"totalCount": 1, "nodes": [{"url": f"https://github.com/{REPO}/{path}"}]}
            return {"state": "OPEN", "all": edge, "manual": edge}
        members = {f"member{num}": {"state": "OPEN", "all": {"totalCount": 0}} for num in (12, 13, 14)}
        return dict(members, primary=pair(f"pull/{PR}"),
                    delivery=dict(pair(f"issues/{PRIMARY}"), headRefOid=self.pr["head"]["sha"]))

    def check(self):
        base, head = (self.event["pull_request"][key]["sha"] for key in ("base", "head"))
        with patch.object(gate, "gh", side_effect=self.github), \
             patch.object(gate.subprocess, "check_output", return_value=f"{MERGE} {base} {head}"), \
             patch.object(gate.subprocess, "run", return_value=type("Result", (), {"returncode": 0})()):
            gate.check(REPO, self.event, MERGE)

    def test_all_eight_targets(self):
        self.check()

    def test_missing_target_refuses_before_ready_receipt(self):
        del self.verification["results"]["13"]["B"]
        with self.assertRaisesRegex(gate.Refusal, "Issue #13 does not have evidence for every approved target"):
            self.check()

    def test_a_failed_target_blocks_all_delivery(self):
        self.verification["results"]["14"]["A"]["verdict"] = "failed"
        with self.assertRaisesRegex(gate.Refusal, "Issue #14 has a target without passing evidence"):
            self.check()

    def test_an_advancing_candidate_or_main_invalidates_old_receipt(self):
        for side in ("head", "base"):
            with self.subTest(side=side):
                self.pr[side]["sha"] = self.event["pull_request"][side]["sha"] = "4" * 40
                with self.assertRaisesRegex(gate.Refusal, "No shared verification matches"):
                    self.check()
                self.pr[side]["sha"] = self.event["pull_request"][side]["sha"] = HEAD if side == "head" else BASE

    def test_fresh_verification_with_stale_seal_refuses(self):
        self.verification["results"]["14"]["A"]["evidence"] += "2"
        with self.assertRaisesRegex(gate.Refusal, "No Ready receipt matches"):
            self.check()

    def test_second_development_link_refuses(self):
        data = self.development()
        data["member14"]["all"]["totalCount"] = 1
        with patch.object(self, "development", return_value=data), \
             self.assertRaisesRegex(gate.Refusal, "Shared member #14"):
            self.check()

    def test_authorized_records_keep_gate_when_body_marker_is_deleted(self):
        self.pr["body"] = ""
        del self.verification["results"]["14"]
        with self.assertRaisesRegex(gate.Refusal, "every approved issue"):
            self.check()

    def test_ordinary_markdown_examples_are_ignored(self):
        self.pr["body"] = f"```markdown\n{gate.INTENT}\n```"
        with patch.object(self, "comments", return_value=[]):
            self.check()

    def test_edited_record_needs_its_marker_withdrawn(self):
        comments = self.comments()
        edited = dict(comments[0], updated_at="2026-01-01T00:00:05Z")
        with patch.object(self, "comments", return_value=[edited, *comments[1:]]), \
             self.assertRaisesRegex(gate.Refusal, "Remove the record marker"):
            self.check()

    def test_untrusted_evidence_does_not_pass(self):
        comments = self.comments()
        comments[1]["user"]["login"] = "reader"
        with patch.object(self, "comments", return_value=comments), \
             self.assertRaisesRegex(gate.Refusal, "No shared verification matches"):
            self.check()



class VerificationDraft(unittest.TestCase):
    def setUp(self):
        spec = spec_from_loader("shared_verification", SourceFileLoader(
            "shared_verification", str(CHECKER.with_name("shared-delivery-verification.py"))))
        self.verifier = module_from_spec(spec)
        spec.loader.exec_module(self.verifier)
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.evidence = Path(temp.name) / "raw"
        self.output = Path(temp.name) / "review"
        self.suite = self.evidence / "junit/app/target/failsafe-reports/TEST-io.tapstate.ExampleIT.xml"
        self.suite.parent.mkdir(parents=True)
        self.target = "ExampleIT#verify(boolean)[1]"
        self.plan = dict(repo=REPO, pr=PR, head=HEAD, base=BASE,
                         scope=1, primary=PRIMARY, issues={"11": [self.target], "12": [self.target]})
        self.verifier.dump(self.evidence / "targets.json", {
            self.target: dict(module="app", kind="it", **{"class": "io.tapstate.ExampleIT"},
                              name="verify(boolean)[1]", method="verify"),
        })
        self.verifier.dump(self.evidence / "execution.json", dict(head=HEAD, base=BASE, exit_code=0, run="100", attempt="1"))

    def record(self, cases):
        self.suite.write_text('<testsuite name="io.tapstate.ExampleIT">' + ''.join(
            f'<testcase classname="io.tapstate.ExampleIT" name="{name}">{outcome}</testcase>'
            for name, outcome in cases
        ) + '</testsuite>')

    def render(self, candidate):
        self.output = Path(self.evidence.parent) / f"review-{len(list(self.evidence.parent.glob('review-*')))}"
        target = dict(module="app", kind="it", **{"class": "io.tapstate.ExampleIT"},
                      name="verify(boolean)[1]", method="verify")
        with patch.object(self.verifier, "snapshot", return_value=candidate), \
             patch.object(self.verifier, "resolve_targets", return_value={self.target: target}), \
             patch.object(self.verifier.subprocess, "check_output", return_value=HEAD), \
             patch.dict(os.environ, dict(GITHUB_RUN_ID="100", GITHUB_RUN_ATTEMPT="2")):
            self.verifier.report(self.plan, self.evidence.parent, self.evidence, self.output)

    def test_rendered_receipt_reuses_exact_instance_across_issues(self):
        self.record([("verify(boolean)[1]", ""), ("verify(boolean)[2]", "")])
        self.render(self.plan)
        draft = self.verifier.load(self.output / "verification-draft.json")
        self.assertEqual((draft["head"], draft["base"], draft["scope"]), (HEAD, BASE, 1))
        self.assertEqual(draft["results"]["11"], draft["results"]["12"])
        self.assertEqual(set(draft["results"]["11"]), {self.target})
        self.assertTrue(draft["results"]["11"][self.target]["evidence"].endswith("/100/attempts/1"))

    def test_candidate_input_cannot_remap_the_approved_junit_instance(self):
        self.record([("verify(boolean)[2]", "")])
        path = self.evidence / "targets.json"
        targets = self.verifier.load(path)
        targets[self.target]["name"] = "verify(boolean)[2]"
        self.verifier.dump(path, targets)
        with self.assertRaisesRegex(ValueError, "inventory differs"):
            self.render(self.plan)
        self.assertFalse((self.output / "verification-draft.json").exists())
        self.assertEqual(self.verifier.load(self.output / "acceptance.json")["status"], "execution_error")

    def test_advisory_report_has_exact_per_issue_results(self):
        self.record([("verify(boolean)[1]", "")])
        self.render(self.plan)
        result = self.verifier.load(self.output / "acceptance.json")
        self.assertEqual(result["status"], "passed")
        self.assertEqual(result["candidate"], self.plan)
        self.assertEqual(result["attempt"], 1)
        self.assertEqual(result["issues"]["11"], dict(primary=True, targets={self.target: "passed"}))
        self.assertEqual(result["issues"]["12"], dict(primary=False, targets={self.target: "passed"}))

    def test_refuses_missing_skipped_failed_and_duplicate_instances(self):
        examples = {
            "missing": [("verify(boolean)[2]", "")],
            "skipped": [("verify(boolean)[1]", "<skipped/>")],
            "failed": [("verify(boolean)[1]", "<error/>")],
            "duplicate": [("verify(boolean)[1]", ""), ("verify(boolean)[1]", "")],
        }
        for status, cases in examples.items():
            with self.subTest(status=status):
                self.record(cases)
                with self.assertRaisesRegex(ValueError, "incomplete or outdated"):
                    self.render(self.plan)
                self.assertIn(f"| {status} |", (self.output / "review.md").read_text())
                self.assertFalse((self.output / "verification-draft.json").exists())

    def test_raw_artifact_cannot_supply_a_draft_or_summary_on_report_failure(self):
        (self.evidence / "review.md").write_text("raw review")
        (self.evidence / "verification-draft.json").mkdir()
        (self.evidence / "verification-draft.md").write_text("raw draft")
        (self.evidence / "execution.json").unlink()
        with self.assertRaises(FileNotFoundError):
            self.render(self.plan)
        self.assertEqual(list(self.output.iterdir()), [self.output / "acceptance.json"])
        self.assertEqual(self.verifier.load(self.output / "acceptance.json")["status"], "execution_error")

    def test_stale_candidate_or_scope_never_produces_draft(self):
        self.record([("verify(boolean)[1]", "")])
        for field, value in dict(head="4" * 40, base="5" * 40, scope=2).items():
            with self.subTest(field=field):
                with self.assertRaisesRegex(ValueError, "incomplete or outdated"):
                    self.render(dict(self.plan, **{field: value}))
        self.assertFalse((self.output / "verification-draft.json").exists())

    def test_maven_failure_keeps_target_and_unrelated_outcomes_separate(self):
        self.record([("verify(boolean)[1]", ""), ("verify(boolean)[2]", "<failure/>")])
        self.verifier.dump(self.evidence / "execution.json", dict(head=HEAD, base=BASE, exit_code=1, run="100", attempt="1"))
        with self.assertRaisesRegex(ValueError, "incomplete or outdated"):
            self.render(self.plan)
        summary = (self.output / "review.md").read_text()
        self.assertIn("Other failing cases: 1", summary)
        self.assertIn("| passed |", summary)

    def test_ordinary_and_unapproved_pulls_create_no_plan(self):
        state = dict(state="open", body="", user=dict(login="maintainer"),
                     head=dict(sha=HEAD, repo=dict(full_name=REPO)),
                     base=dict(sha=BASE, repo=dict(full_name=REPO), ref="main"))
        def github(path, *_args):
            return state if path.endswith(f"/pulls/{PR}") else [[]]

        with patch.dict(self.verifier.GATE, gh=github):
            self.assertEqual(self.verifier.candidate(REPO, PR), ("ordinary", None))
            state["body"] = gate.INTENT
            self.assertEqual(self.verifier.candidate(REPO, PR), ("missing_scope", None))

    def test_manual_dispatch_requires_the_published_pull_request_branch(self):
        state = dict(state="open", body="", user=dict(login="maintainer"),
                     head=dict(ref="ws/verification", sha=HEAD, repo=dict(full_name=REPO)),
                     base=dict(sha=BASE, repo=dict(full_name=REPO), ref="main"))

        def github(path, *_args):
            return state if path.endswith(f"/pulls/{PR}") else [[]]

        with patch.dict(self.verifier.GATE, gh=github):
            for branch in ("main", "ws/unrelated"):
                with self.subTest(branch=branch), self.assertRaisesRegex(ValueError, "pull request branch"):
                    self.verifier.snapshot(REPO, PR, branch)
            self.assertIsNone(self.verifier.snapshot(REPO, PR, "ws/verification"))


if __name__ == "__main__":
    unittest.main()
