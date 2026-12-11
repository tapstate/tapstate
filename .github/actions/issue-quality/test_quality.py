"""Exercise the advisory workflow without AWS credentials or GitHub writes."""

import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

import quality

HERE = Path(__file__).resolve().parent
NUMBER = 1627
PATH = f"{quality.ROOT}/issues/{NUMBER}"
URL = "https://api.github.com/" + PATH
ORIGINAL = json.loads((HERE / "original-1627.json").read_text())
ACKNOWLEDGED = json.loads((HERE / "acknowledged-1627.json").read_text())
ORIGINAL_CHECKS = {
    "outcome": {"present": "the third initial snapshot failed with TS0480001"},
    "environment": {"present": "JDK 21, two active processors, a 768 MiB max heap"},
    "fixture": {"missing": ""},
    "procedure": {"missing": ""},
    "evidence": {"missing": ""},
    "verification": {"present": "all four pipelines finish initial loading under the original runtime configuration"},
}
ACKNOWLEDGED_CHECKS = {
    "outcome": {"present": "The affected pipeline does not reach incremental synchronization"},
    "environment": {"present": "JDK 21; two active processors; maximum heap 768 MiB"},
    "fixture": {"acknowledged": "A durable, accessible copy of that fixture"},
    "procedure": {"acknowledged": "its exact invocation"},
    "evidence": {"acknowledged": "sanitized original failure evidence have not yet been linked here"},
    "verification": {"present": "all four initial targets and subsequent incremental changes"},
}
COMPLETE = {
    "title": "Export drops the second row",
    "body": "On CLI 1.2.3, exporting a two-row file loses row two.\n"
            "Save these lines in data.csv:\nid\n1\n2\n"
            "Run: tapstate export data.csv -o result.csv\nOriginal output: 1 row exported\n"
            "Verify that result.csv contains both input IDs, 1 and 2.",
}
COMPLETE_CHECKS = {
    "outcome": {"present": "exporting a two-row file loses row two"},
    "environment": {"present": "CLI 1.2.3"},
    "fixture": {"present": "id\n1\n2"},
    "procedure": {"present": "tapstate export data.csv -o result.csv"},
    "evidence": {"present": "Original output: 1 row exported"},
    "verification": {"present": "result.csv contains both input IDs, 1 and 2"},
}


def row(report):
    return dict(report, number=NUMBER, repository_url="https://api.github.com/" + quality.ROOT,
                state="open", labels=[], user={"login": "author"})


def comment(body, login=quality.BOT):
    return {"id": 31, "user": {"type": "Bot", "login": login}, "issue_url": URL, "body": body}


class IssueAPI:
    def __init__(self, report):
        self.issue = row(report)
        self.comments = []
        self.writes = []
        self.delivery_error = None

    def pages(self, path):
        assert path == PATH + "/comments"
        return iter(self.comments)

    def request(self, path, method="GET", data=None):
        if method == "GET":
            if path == PATH:
                return self.issue.copy()
            assert path == quality.ROOT + "/issues/comments/31"
            return next(c for c in self.comments if c["id"] == 31)
        self.writes.append((path, method))
        if self.delivery_error:
            raise self.delivery_error
        result = comment(data["body"])
        if method == "POST" and path == PATH + "/comments":
            self.comments.append(result)
        elif method == "PATCH" and path == quality.ROOT + "/issues/comments/31":
            position = next(i for i, c in enumerate(self.comments) if c["id"] == 31)
            self.comments[position] = result
        else:
            raise AssertionError((path, method))
        return result


def assessment(report, checks):
    reply = {"kind": "bug", "symptom": checks["outcome"]["present"], "checks": checks}
    def model(policy, actual_report):
        assert policy == quality.POLICY
        assert actual_report == report
        return reply
    return model


class ReviewTest(unittest.TestCase):
    def test_original_then_acknowledged_then_complete_updates_one_comment(self):
        api = IssueAPI(ORIGINAL)
        status = quality.review(api, NUMBER, assessment(ORIGINAL, ORIGINAL_CHECKS))
        self.assertEqual("assessed: fixture, procedure, evidence", status)
        self.assertEqual(1, len(api.comments))
        original_advice = api.comments[0]["body"]
        for key in ("fixture", "procedure", "evidence"):
            self.assertIn(quality.ADVICE[key], original_advice)
        self.assertNotIn("Already identified", original_advice)
        self.assertNotIn("TS0480001", original_advice)
        self.assertIn("already assessed", quality.review(api, NUMBER, Mock(side_effect=AssertionError)))

        api.issue.update(ACKNOWLEDGED)
        quality.review(api, NUMBER, assessment(ACKNOWLEDGED, ACKNOWLEDGED_CHECKS))
        second = api.comments[0]["body"]
        self.assertEqual(3, second.count("Already identified as unavailable"))
        self.assertNotEqual(second, original_advice)

        api.issue.update(COMPLETE)
        quality.review(api, NUMBER, assessment(COMPLETE, COMPLETE_CHECKS))
        self.assertEqual(["POST"] + ["PATCH"] * 4, [method for _, method in api.writes])
        self.assertEqual(1, len(api.comments))
        self.assertIn("did not identify handoff gaps", api.comments[0]["body"])
        self.assertIn("have not been independently verified", api.comments[0]["body"])

    def test_intermittent_browser_report_without_root_cause_or_fixture_file(self):
        report = {"title": "Save intermittently leaves the button disabled",
                  "body": "Web 1.7, Firefox 122. Start with an empty draft. Type a title and press Save. "
                          "At 09:17 UTC the button showed Saving for 70 s; in two of ten attempts. "
                          "Repeat ten saves and verify the button re-enables after each response. Cause unknown."}
        checks = {field: {"present": quote} for field, quote in zip(quality.ADVICE, (
            "the button showed Saving for 70 s", "Web 1.7, Firefox 122", "Start with an empty draft",
            "Type a title and press Save", "At 09:17 UTC the button showed Saving for 70 s",
            "verify the button re-enables after each response"))}
        api = IssueAPI(report)
        self.assertEqual("assessed: no gaps identified by automated review", quality.review(api, NUMBER, assessment(report, checks)))
        self.assertFalse(api.writes)

    def test_typed_and_semantic_nonbugs_and_uncertain_classifications(self):
        for change in ({"type": {"name": "Feature"}}, {"state": "closed"}, {"pull_request": {}},
                       {"labels": [{"name": "execution"}]}, {"repository_url": "https://api.github.com/repos/moved/repo"}):
            with self.subTest(change=change):
                api = IssueAPI(ORIGINAL)
                api.issue.update(change)
                self.assertIn("ineligible", quality.review(api, NUMBER, Mock(side_effect=AssertionError)))
                self.assertFalse(api.writes)
        for kind in ("other", "uncertain"):
            api = IssueAPI({"title": "Support another format", "body": "Please add a new export format."})
            self.assertEqual("skipped: " + kind, quality.review(api, NUMBER, Mock(return_value={"kind": kind})))
            self.assertFalse(api.writes)

    def test_read_only_dispatch_reassesses_even_if_already_published(self):
        api = IssueAPI(ORIGINAL)
        model = assessment(ORIGINAL, ORIGINAL_CHECKS)
        status = quality.review(api, NUMBER, model, publish=False)
        self.assertEqual("dry run: fixture (missing), procedure (missing), evidence (missing)", status)
        self.assertEqual([], api.writes)
        quality.review(api, NUMBER, model)
        self.assertEqual(status, quality.review(api, NUMBER, model, publish=False))
        self.assertEqual(1, len(api.writes))

    def test_marker_is_bound_to_bot_and_report_number(self):
        api = IssueAPI(ORIGINAL)
        stamp = quality.marker(NUMBER, quality.fingerprint(api.issue))
        for forged in (comment(stamp, "other[bot]"), dict(comment(stamp), user={"login": quality.BOT, "type": "User"}),
                       comment(quality.marker(17, quality.fingerprint(api.issue)))):
            self.assertFalse(quality.owned(forged, NUMBER))
            api.comments.append(forged)
        quality.review(api, NUMBER, assessment(dict(ORIGINAL, comments=[stamp]), ORIGINAL_CHECKS))
        self.assertEqual([(PATH + "/comments", "POST")], api.writes)
        self.assertEqual(stamp, api.comments[0]["body"])

    def test_stale_result_does_not_write(self):
        for change in ({"title": "Revised title"}, {"body": "Revised text"}, {"state": "closed"},
                       {"labels": [{"name": "enhancement"}]}):
            with self.subTest(change=change):
                api = IssueAPI(ORIGINAL)
                def model(policy, report):
                    api.issue.update(change)
                    return assessment(ORIGINAL, ORIGINAL_CHECKS)(policy, report)
                self.assertIn("changed during assessment", quality.review(api, NUMBER, model))
                self.assertFalse(api.writes)

    def test_unavailable_invalid_or_ungrounded_model_cannot_claim_pass(self):
        for model in (Mock(side_effect=RuntimeError), Mock(side_effect=subprocess.TimeoutExpired("aws", 100)),
                      Mock(return_value={}), Mock(return_value={"kind": "other", "text": "@someone"}),
                      assessment(ORIGINAL, dict(ORIGINAL_CHECKS, fixture={"present": "a made-up fixture"})),
                      assessment(ORIGINAL, dict(ORIGINAL_CHECKS, fixture={"missing": "/run @someone"}))):
            api = IssueAPI(ORIGINAL)
            with self.assertRaises((RuntimeError, ValueError, subprocess.TimeoutExpired)):
                quality.review(api, NUMBER, model)
            self.assertFalse(api.writes)

    def test_ambiguous_delivery_retries_without_duplicate(self):
        api = IssueAPI(ORIGINAL)
        model = assessment(ORIGINAL, ORIGINAL_CHECKS)
        api.delivery_error = ConnectionError()
        with self.assertRaises(ConnectionError):
            quality.review(api, NUMBER, model)
        self.assertFalse(api.comments)
        api.delivery_error = None
        write = api.request
        def lose_response(path, method="GET", data=None):
            result = write(path, method, data)
            if method == "POST":
                raise TimeoutError()
            return result
        with patch.object(api, "request", side_effect=lose_response), self.assertRaises(TimeoutError):
            quality.review(api, NUMBER, model)
        self.assertIn("already assessed", quality.review(api, NUMBER, Mock(side_effect=AssertionError)))
        self.assertEqual(1, len(api.comments))

    def test_existing_advice_is_withdrawn_and_reinstated_after_reclassification(self):
        for change in ({"labels": [{"name": "enhancement"}]}, {"type": {"name": "Feature"}}, {"state": "closed"}):
            with self.subTest(change=change):
                api = IssueAPI(ORIGINAL)
                model = assessment(ORIGINAL, ORIGINAL_CHECKS)
                quality.review(api, NUMBER, model)
                api.issue.update(change)
                quality.review(api, NUMBER, Mock(side_effect=AssertionError))
                self.assertIn("advice withdrawn", api.comments[0]["body"])
                self.assertNotIn("no remaining", api.comments[0]["body"])
                quality.review(api, NUMBER, Mock(side_effect=AssertionError))
                api.issue = row(ORIGINAL)
                quality.review(api, NUMBER, model)
                self.assertIn(quality.ADVICE["fixture"], api.comments[0]["body"])
                self.assertEqual(["POST"] + ["PATCH"] * 3, [method for _, method in api.writes])

    def test_semantic_other_and_uncertain_replace_old_advice_without_claiming_resolution(self):
        for kind in ("uncertain", "other"):
            with self.subTest(kind=kind):
                api = IssueAPI(ORIGINAL)
                quality.review(api, NUMBER, assessment(ORIGINAL, ORIGINAL_CHECKS))
                api.issue["body"] = "Investigate a future capability."
                quality.review(api, NUMBER, Mock(return_value={"kind": kind}))
                self.assertIn("advice withdrawn", api.comments[0]["body"])
                if kind == "uncertain":
                    self.assertIn("could not be classified", api.comments[0]["body"])
                self.assertNotIn("no remaining", api.comments[0]["body"])

    def test_racing_delivery_withdraws_only_its_exact_comment(self):
        for change in ({"state": "closed"}, {"type": {"name": "Feature"}}, {"body": "Edited during delivery"}):
            with self.subTest(change=change):
                api = IssueAPI(ORIGINAL)
                send = api.request
                def race(path, method="GET", data=None):
                    result = send(path, method, data)
                    if method == "POST":
                        api.issue.update(change)
                    return result
                with patch.object(api, "request", side_effect=race):
                    status = quality.review(api, NUMBER, assessment(ORIGINAL, ORIGINAL_CHECKS))
                self.assertIn("advisory withdrawn", status)
                self.assertIn("remains unassessed", api.comments[0]["body"])
                self.assertEqual(["POST", "PATCH"], [method for _, method in api.writes])

    def test_delivery_reconciliation_refuses_changed_comment(self):
        api = IssueAPI(ORIGINAL)
        send = api.request
        def race(path, method="GET", data=None):
            result = send(path, method, data)
            if method == "POST":
                api.issue["state"] = "closed"
                api.comments[0] = comment("another comment", "external")
            return result
        with patch.object(api, "request", side_effect=race), self.assertRaises(RuntimeError):
            quality.review(api, NUMBER, assessment(ORIGINAL, ORIGINAL_CHECKS))
        self.assertEqual("another comment", api.comments[0]["body"])
        self.assertEqual(["POST"], [method for _, method in api.writes])

    def test_no_comment_receipt_skips_only_exact_snapshot_and_never_dry_run_or_uncertainty(self):
        api = IssueAPI(COMPLETE)
        remember = Mock()
        clean = assessment(COMPLETE, COMPLETE_CHECKS)
        quality.review(api, NUMBER, clean, remember=remember)
        digest, = remember.call_args.args
        unused = Mock(side_effect=AssertionError)
        self.assertIn("cached", quality.review(api, NUMBER, unused, cached_revision=digest))
        self.assertIn("dry run", quality.review(api, NUMBER, clean, publish=False, cached_revision=digest))
        api.issue.update(ORIGINAL)
        quality.review(api, NUMBER, assessment(ORIGINAL, ORIGINAL_CHECKS), cached_revision=digest)
        self.assertTrue(api.writes)
        remember.reset_mock()
        api = IssueAPI(ORIGINAL)
        quality.review(api, NUMBER, Mock(return_value={"kind": "uncertain"}), remember=remember)
        remember.assert_not_called()

    def test_missing_credential_and_repeated_evidence_cannot_supersede_existing_advice(self):
        api = IssueAPI(ORIGINAL)
        quality.review(api, NUMBER, assessment(ORIGINAL, ORIGINAL_CHECKS))
        api.issue["title"] += " (updated)"
        remember = Mock()
        self.assertIn("credential is unavailable", quality.review(api, NUMBER, None, remember=remember))
        repeated = {"kind": "bug", "symptom": "TS0480001",
                    "checks": {field: {"present": "JDK 21"} for field in quality.ADVICE}}
        with self.assertRaisesRegex(ValueError, "Repeated evidence"):
            quality.review(api, NUMBER, Mock(return_value=repeated), remember=remember)
        self.assertIn("remains unassessed", api.comments[0]["body"])
        self.assertIn(quality.ADVICE["fixture"], api.comments[0]["body"])
        self.assertEqual(2, len(api.writes))
        remember.assert_not_called()

    def test_three_ui_observation_fields_can_share_one_sentence(self):
        sentence = "After Save the button stays disabled; it should be enabled."
        report = {"title": "Save button stuck", "body": "Web 1.4. Start in a new draft. Click Save. " + sentence}
        checks = {field: {"present": sentence} for field in ("outcome", "verification", "evidence")}
        for key, quote in (("environment", "Web 1.4"), ("fixture", "Start in a new draft"), ("procedure", "Click Save")):
            checks[key] = {"present": quote}
        self.assertEqual(("bug", {}), quality.assess(report, assessment(report, checks)))

    def test_previous_clean_result_is_withdrawn_before_unavailable_model_and_retry(self):
        for fail in ("no credential", "model error"):
            with self.subTest(fail=fail):
                api = IssueAPI(ORIGINAL)
                quality.review(api, NUMBER, assessment(ORIGINAL, ORIGINAL_CHECKS))
                api.issue.update(COMPLETE)
                quality.review(api, NUMBER, assessment(COMPLETE, COMPLETE_CHECKS))
                self.assertIn("did not identify handoff gaps", api.comments[0]["body"])
                api.issue.update(ORIGINAL)
                def unavailable(policy, report):
                    self.assertIn("remains unassessed", api.comments[0]["body"])
                    raise TimeoutError()
                if fail == "no credential":
                    self.assertIn("credential is unavailable", quality.review(api, NUMBER, None))
                else:
                    with self.assertRaises(TimeoutError):
                        quality.review(api, NUMBER, unavailable)
                self.assertNotIn("did not identify handoff gaps", api.comments[0]["body"])
                self.assertIn("remains unassessed", api.comments[0]["body"])
                quality.review(api, NUMBER, assessment(ORIGINAL, ORIGINAL_CHECKS))
                self.assertIn(quality.ADVICE["fixture"], api.comments[0]["body"])
                self.assertEqual(len(api.comments), 1)

    def test_fixed_fixture_replay_compares_both_without_github_access(self):
        bad = Mock(side_effect=[{"kind": "other"}, TimeoutError()])
        with patch.object(quality, "GitHub", side_effect=AssertionError):
            lines, mismatch = quality.replay_saved(bad)
            self.assertEqual(2, bad.call_count)
            self.assertTrue(mismatch)
            self.assertIn("expected assessment matched: False", lines[0])
            self.assertIn("assessment unavailable", lines[1])
            self.assertEqual([ORIGINAL, ACKNOWLEDGED], [call.args[1] for call in bad.call_args_list])
            lines, mismatch = quality.replay_saved(None)
            self.assertTrue(mismatch)
            self.assertIn("requires QUALITY_BEDROCK_KEY", lines[0])
        event = {"repository": {"full_name": quality.REPO},
                 "inputs": {"source": "saved-1627", "publish_feedback": True, "issue_number": "1627"}}
        self.assertEqual([], quality.select("workflow_dispatch", event, None))

    def test_human_comment_fills_gap_and_edit_or_delete_invalidates_review(self):
        api = IssueAPI(ORIGINAL)
        quality.review(api, NUMBER, assessment(ORIGINAL, ORIGINAL_CHECKS))
        content = "Run the public fixture harness with: fixture replay shared-pin --cpus=2"
        human = dict(comment(content), id=45, user={"type": "User", "login": "maintainer"})
        api.comments.append(human)
        supplemented = dict(ORIGINAL_CHECKS, procedure={"present": "fixture replay shared-pin --cpus=2"})
        model = assessment(dict(ORIGINAL, comments=[content]), supplemented)
        status = quality.review(api, NUMBER, model)
        self.assertEqual("assessed: fixture, evidence", status)
        self.assertNotIn(quality.ADVICE["procedure"], api.comments[0]["body"])
        self.assertEqual(content, human["body"])
        human["body"] = "The harness is not available. token=doNotSend"
        expected = dict(ORIGINAL, comments=["The harness is not available. [REDACTED]"])
        quality.review(api, NUMBER, assessment(expected, ORIGINAL_CHECKS))
        self.assertIn(quality.ADVICE["procedure"], api.comments[0]["body"])
        api.comments.remove(human)
        model = Mock(wraps=assessment(ORIGINAL, ORIGINAL_CHECKS))
        quality.review(api, NUMBER, model)
        model.assert_called_once()

    def test_context_accepts_long_comments_and_reports_with_many_participants(self):
        api = IssueAPI(ORIGINAL)
        texts = ["Follow-up " + str(i) for i in range(12)]
        texts.append(" Original observation at end.".rjust(10620, "a"))
        for i, text in enumerate(texts):
            api.comments.append(dict(comment(text), id=100 + i, user={"type": "User", "login": "reporter"}))
        review = assessment(dict(ORIGINAL, comments=texts), ORIGINAL_CHECKS)
        self.assertIn("assessed: fixture", quality.review(api, NUMBER, review, publish=True))
        self.assertEqual(1, len(api.writes))

    def test_over_budget_discussion_remains_unassessed_and_racing_edit_is_detected(self):
        api = IssueAPI(ORIGINAL)
        for i in range(quality.MAX_HUMAN_COMMENTS + 1):
            api.comments.append(dict(comment(str(i)), id=100 + i, user={"type": "User", "login": "author"}))
        self.assertIn("exceed the review budget", quality.review(api, NUMBER, Mock(side_effect=AssertionError)))
        self.assertFalse(api.writes)
        api.comments = api.comments[-1:]
        api.comments[-1]["body"] = "x" * quality.MAX_CONTEXT_BYTES
        self.assertIn("exceed the review budget", quality.review(api, NUMBER, Mock(side_effect=AssertionError)))
        api.comments[-1]["body"] = "A command change is pending."
        def model(policy, report):
            api.comments[-1]["body"] = "An edited command"
            return {"kind": "bug", "symptom": "TS0480001", "checks": ORIGINAL_CHECKS}
        self.assertIn("changed during assessment", quality.review(api, NUMBER, model))
        self.assertFalse(api.writes)

    def test_replay_cli_fails_without_credential_and_records_unassessed_summary(self):
        with tempfile.TemporaryDirectory() as tmp:
            summary = Path(tmp) / "summary"
            run = subprocess.run([sys.executable, "-B", quality.__file__, "replay"],
                                 env={"GITHUB_REPOSITORY": quality.REPO, "GITHUB_STEP_SUMMARY": str(summary)},
                                 text=True, capture_output=True)
            self.assertNotEqual(0, run.returncode)
            self.assertIn("requires QUALITY_BEDROCK_KEY", run.stderr)
            self.assertIn("Unassessed:", summary.read_text())

    def test_replay_cli_reports_both_assessments_without_a_github_client(self):
        original = assessment(ORIGINAL, ORIGINAL_CHECKS)
        acknowledged = assessment(ACKNOWLEDGED, ACKNOWLEDGED_CHECKS)
        replies = [original(quality.POLICY, ORIGINAL), acknowledged(quality.POLICY, ACKNOWLEDGED)]
        with tempfile.TemporaryDirectory() as tmp:
            summary = Path(tmp) / "summary"
            env = {"GITHUB_REPOSITORY": quality.REPO, "GITHUB_STEP_SUMMARY": str(summary),
                   "AWS_BEARER_TOKEN_BEDROCK": "test-only-token"}
            with (
                patch.dict(os.environ, env, clear=True),
                patch.object(sys, "argv", [quality.__file__, "replay"]),
                patch.object(quality, "converse", side_effect=replies) as model,
                patch.object(quality, "GitHub", side_effect=AssertionError) as github,
                redirect_stdout(io.StringIO()),
            ):
                quality.main()

            github.assert_not_called()
            self.assertEqual([ORIGINAL, ACKNOWLEDGED], [call.args[1] for call in model.call_args_list])
            results = summary.read_text().splitlines()
            self.assertEqual(len(results), 2)
            for line, name, gap in zip(results, ("original", "acknowledged"), ("missing", "acknowledged")):
                self.assertIn(f"{name}-1627: bug", line)
                self.assertIn(f"fixture ({gap}), procedure ({gap}), evidence ({gap})", line)
                self.assertIn("expected assessment matched: True", line)

    def test_credentials_and_untrusted_text(self):
        api = IssueAPI(ORIGINAL)
        api.issue["body"] += "\nAuthorization: Bearer exampleBearer\npassword=examplePassword\n/run @someone"
        def model(policy, report):
            self.assertNotIn("exampleBearer", report["body"])
            self.assertNotIn("examplePassword", report["body"])
            return {"kind": "bug", "symptom": "/run @someone", "checks": ORIGINAL_CHECKS}
        quality.review(api, NUMBER, model)
        for text in ("exampleBearer", "examplePassword", "/run", "@someone"):
            self.assertNotIn(text, api.comments[0]["body"])


class SelectionTest(unittest.TestCase):
    def test_event_manual_and_scheduled_recovery(self):
        event = {"repository": {"full_name": quality.REPO}, "issue": {"number": NUMBER},
                 "action": "opened", "inputs": {"issue_number": str(NUMBER)}}
        for name in ("issues", "workflow_dispatch"):
            self.assertEqual([NUMBER], quality.select(name, event, None))
        api = Mock()
        api.pages.return_value = [row(ORIGINAL), dict(row(ORIGINAL), number=21, user={"login": "github-actions[bot]"}),
                                 dict(row(ORIGINAL), number=22, type={"name": "Feature"}, comments=1),
                                 dict(row(ORIGINAL), number=23, state="closed", comments=1),
                                 dict(row(ORIGINAL), number=24, pull_request={}, comments=1)]
        self.assertEqual([NUMBER, 21, 22, 23], quality.select("schedule", event, api))
        self.assertIn("?state=all&since=", api.pages.call_args.args[0])
        for action in ("closed", "reopened", "typed", "untyped", "labeled", "unlabeled"):
            event["action"] = action
            self.assertEqual([NUMBER], quality.select("issues", event, None))
        for action in ("created", "edited", "deleted"):
            event["action"] = action
            for author_type, selected in (("Bot", []), ("User", [NUMBER])):
                event["comment"] = {"user": {"type": author_type}}
                self.assertEqual(selected, quality.select("issue_comment", event, None))
        event["inputs"]["issue_number"] = "-1"
        with self.assertRaises(ValueError):
            quality.select("workflow_dispatch", event, None)


class WorkflowTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        path = HERE.parents[1] / "workflows" / "issue-quality.yml"
        # Preserve the Actions event key "on", which YAML 1.1 treats as a boolean.
        parser = """
          stream = Psych.parse_stream(File.read(ARGV.fetch(0)))
          stream.children.first.root.children.each_slice(2) do |key, _|
            next unless key.value == "on"
            key.plain = false
            key.quoted = true
            key.style = Psych::Nodes::Scalar::SINGLE_QUOTED
          end
          puts JSON.generate(Psych.safe_load(stream.to_yaml))
        """
        parsed = subprocess.run(["ruby", "-rpsych", "-rjson", "-e", parser, str(path)],
                                check=True, capture_output=True, text=True)
        cls.workflow = json.loads(parsed.stdout)

    def test_only_pull_requests_and_manual_replay_can_trigger_quality(self):
        self.assertEqual(self.workflow["on"], {
            "workflow_dispatch": None,
            "pull_request": {"paths": [
                ".github/actions/issue-quality/**",
                ".github/actions/issue-triage/triage.py",
                ".github/workflows/issue-quality.yml",
            ]},
        })
        self.assertEqual({
            name: " ".join(job["if"].split())
            for name, job in self.workflow["jobs"].items()
        }, {
            "test": "github.event_name == 'pull_request'",
            "replay": "github.repository == 'tapstate/tapstate' && github.event_name == 'workflow_dispatch' && "
                      "github.ref == format('refs/heads/{0}', github.event.repository.default_branch)",
        })

    def test_workflow_runs_only_offline_tests_and_read_only_replay(self):
        self.assertEqual(self.workflow["permissions"], {"contents": "read"})
        self.assertNotIn("env", self.workflow)
        jobs = self.workflow["jobs"]
        for name, job in jobs.items():
            with self.subTest(job=name):
                self.assertNotIn("permissions", job)
                self.assertNotIn("env", job)
                checkout, _ = job["steps"]
                self.assertEqual(checkout["uses"].split("@", 1)[0], "actions/checkout")
                self.assertIs(checkout["with"]["persist-credentials"], False)
                self.assertNotIn("token", checkout["with"])
                self.assertNotIn("env", checkout)
        test_step = jobs["test"]["steps"][1]
        self.assertEqual(test_step["run"], "python3 -m unittest discover -s .github/actions/issue-quality")
        self.assertNotIn("env", test_step)
        replay_step = jobs["replay"]["steps"][1]
        self.assertEqual(replay_step["run"], "python3 .github/actions/issue-quality/quality.py replay")
        self.assertEqual(replay_step["env"], {
            "AWS_BEARER_TOKEN_BEDROCK": "${{ secrets.QUALITY_BEDROCK_KEY }}",
            "AWS_EC2_METADATA_DISABLED": "true",
        })
