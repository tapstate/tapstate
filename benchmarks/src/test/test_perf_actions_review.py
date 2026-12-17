import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import actions_review as review
import catalog
import runner


REPO = "tapstate/tapstate"
MAIN, HEAD, CANDIDATE, TREE = (letter * 40 for letter in "abcd")
ATTEMPT = {"run_id": 98, "attempt": 1}
CASE = "copy.snapshot.basic.standard"
BRANCH = "ws/optimization"


class ActionsReviewTest(unittest.TestCase):
    def setUp(self):
        body = ("### Optimization target\n\nPipeline\n\n### Acceptance cases\n\n"
                f"<!-- tapstate-performance-round {json.dumps(dict(repo=REPO, branch=BRANCH, cases=[CASE + '@1']))} -->\n")
        self.responses = {
            "actions/runs/98/attempts/1": dict(
                id=98, run_attempt=1, event="workflow_dispatch", head_branch="main", head_sha=MAIN,
                path=review.WORKFLOW, display_title=f"Performance review | {REPO}#42",
                actor={"login": "owner"}, triggering_actor={"login": "owner"}),
            "collaborators/owner/permission": {"permission": "write", "role_name": "maintain"},
            "pulls/42": dict(state="open", draft=False, mergeable=True, merge_commit_sha=CANDIDATE,
                             head={"sha": HEAD, "ref": BRANCH}, base={"sha": MAIN, "ref": "main",
                             "repo": {"full_name": REPO}},
                             body=f"Performance issue: https://github.com/{REPO}/issues/71"),
            "git/ref/heads/main": {"object": {"sha": MAIN}},
            f"git/commits/{CANDIDATE}": {"tree": {"sha": TREE}, "parents": [{"sha": MAIN}, {"sha": HEAD}]},
            "issues/71": dict(state="open", labels=[{"name": "performance"}], body=body),
        }

    def test_pins_current_main_and_candidate_parents(self):
        bindings, cases, _ = review.review_inputs(REPO, "42", MAIN, ATTEMPT, self.responses.__getitem__)
        self.assertEqual([CASE + "@1"], cases)
        self.assertEqual((MAIN, HEAD, CANDIDATE, TREE),
                         tuple(bindings[key] for key in ("main_sha", "head", "candidate_sha", "candidate_tree")))
        self.responses[f"git/commits/{CANDIDATE}"]["parents"][0]["sha"] = HEAD
        with self.assertRaisesRegex(ValueError, "candidate parents"):
            review.review_inputs(REPO, "42", MAIN, ATTEMPT, self.responses.__getitem__)

    def test_rejects_wrong_actor_draft_and_fenced_reference(self):
        for endpoint, key, value, message in (
            ("collaborators/owner/permission", "role_name", "write", "administrator or maintainer"),
            ("pulls/42", "draft", True, "Ready pull request"),
            ("pulls/42", "body", f"```\nPerformance issue: https://github.com/{REPO}/issues/71\n```",
             "explicit Tapstate performance issue"),
        ):
            with self.subTest(key=key), patch.dict(self.responses[endpoint], {key: value}):
                with self.assertRaisesRegex(ValueError, message):
                    review.review_inputs(REPO, "42", MAIN, ATTEMPT, self.responses.__getitem__)

    def test_plans_and_collects_both_original_reports_for_same_version(self):
        attempt = {"GITHUB_RUN_ID": "98", "GITHUB_RUN_ATTEMPT": "1"}
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, attempt):
            root = Path(tmp)
            inputs, manifests, batches, output = (root / name for name in ("inputs", "manifests", "batches", "output"))
            inputs.mkdir()
            bindings, cases, _ = review.review_inputs(REPO, "42", MAIN, ATTEMPT, self.responses.__getitem__)
            receipt = {"status": "unavailable", "reason": "fixture"}
            runner.write_json(inputs / "review.json", bindings)
            runner.write_json(inputs / "cases.json", cases)
            runner.write_json(inputs / "baseline-receipt.json", receipt)
            runner.write_json(inputs / "run.json", {"github_attempt": ATTEMPT, "timing": {},
                                                       "baseline_receipt_sha256": catalog.digest(receipt)})
            definition = {"id": CASE, "case_version": 1, "definition_sha256": "f" * 64, "tags": [], "operators": []}
            workload = {"rows": 32}
            batches.mkdir()
            identity = {"code_sha": CANDIDATE, "source_dirty": False}
            fixture = dict(identity=identity, github_attempt=ATTEMPT, selected_ids=[CASE], unallocated=[],
                           environment="fixture", batches=[{"index": 0, "entries": [
                               {"case": definition, "repeats": 1, **workload}]}])
            fixture["manifest_sha256"] = catalog.digest(fixture)

            def allocate(command, **_):
                self.assertIn(CASE + "@1", command)
                runner.write_json(Path(command[-1]), fixture)

            with patch.object(review.actions_run, "remaining_seconds", return_value=10000), \
                 patch.object(review, "append_outputs") as outputs, \
                 patch.object(review.subprocess, "run", side_effect=allocate):
                review.plan(inputs, manifests, root / "candidate")
                outputs.assert_called_once_with(batches="[0]")

            for label, profile, expected, status in (
                ("matching", "fixture", 0, "completed"),
                ("mismatched", "wrong-profile", 1, "invalid"),
            ):
                with self.subTest(label=label):
                    for arm, sha in (("main", MAIN), ("candidate", CANDIDATE)):
                        manifest = catalog.read_json(manifests / arm / "manifest.json")
                        self.assertEqual(sha, manifest["identity"]["code_sha"])
                        folder = batches / label / f"performance-review-{arm}-1-0" / "run"
                        folder.mkdir(parents=True)
                        row = dict(case_id=CASE, case_version=1, repeat=1, status="completed", code_sha=sha,
                                   run_id=arm, definition_sha256=definition["definition_sha256"],
                                   effective_load=workload, environment_profile="fixture" if arm == "main" else profile)
                        runner.write_json(folder / "summary.json", dict(
                            identity=manifest["identity"], github_attempt=ATTEMPT, batch=0,
                            manifest_sha256=manifest["manifest_sha256"], run_id=arm, process_exit=0, results=[row]))
                    self.assertEqual(expected, review.collect(inputs, manifests, batches / label, output / label,
                                                              root / "artifacts.json"))
                    bundle = catalog.read_json(output / label / "performance-review.json")
                    for arm, sha, result in (("main", MAIN, "completed"), ("candidate", CANDIDATE, status)):
                        original = bundle[arm]
                        self.assertEqual(receipt, original["report"]["baseline"])
                        self.assertEqual(sha, original["manifest"]["identity"]["code_sha"])
                        self.assertEqual(result, original["report"]["results"][0]["status"])


if __name__ == "__main__":
    unittest.main()
