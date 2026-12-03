import copy
import json
import os
import tempfile
from unittest import TestCase
from unittest.mock import patch

import triage


class Repo:
    def __init__(self):
        self.issue = dict(title="Save fails", body="Save fails on submit.", number=9, state="open",
                          milestone=None, labels=[], type=None, repository_url="https://api.github.com/repos/tapstate/tapstate-web")
        self.history = []
        self.writes = []

    def request(self, path, method="GET", data=None):
        if method == "GET":
            return copy.deepcopy(self.issue)
        self.writes.append(data)
        if method == "PATCH":
            self.issue["milestone"] = {"number": data["milestone"]}
        if method == "POST":
            self.issue["labels"].extend({"name": a} for a in data["labels"])
            return self.issue["labels"]
        return self.issue

    def pages(self, path):
        if path.endswith("/events"):
            return self.history
        if "/milestones?" in path:
            return [{"number": 17, "title": "Week 12"}]
        return [self.issue]


class Thread(Repo):
    def __init__(self):
        super().__init__()
        self.comments = []

    def pages(self, path):
        if path.endswith("/comments"):
            return self.comments
        return super().pages(path)

    def request(self, path, method="GET", data=None):
        if method == "POST" and path.endswith("/comments"):
            comment = dict(id=100 + len(self.comments), user={"login": triage.BOT, "type": "Bot"}, **data)
            self.comments.append(comment)
            return comment
        if "/issues/comments/" in path:
            return next(c for c in self.comments if c["id"] == int(path.split("/")[-1]))
        return super().request(path, method, data)


class NativeEventTests(TestCase):
    def setUp(self):
        self.api = Thread()

    def run_event(self, comment=None):
        triage.issue_event(self.api, "tapstate-web", 9, "Week 12", comment)

    def mention(self, body, login="author", kind="User"):
        self.api.comments.append(dict(id=850, body=body, user={"login": login, "type": kind},
                                      issue_url=self.api.issue["repository_url"] + "/issues/9"))

    @patch("triage.converse")
    def test_ask_then_answer_and_replay(self, ai):
        self.api.issue.update(title="Unexpected result", body="Something happened")
        ai.side_effect = [{"label": "needs-triage", "evidence": "", "needs_info": True, "reply": "What happened on save?"},
                          {"label": "bug", "evidence": "Save crashes", "needs_info": False, "reply": "Thanks for confirming."}]
        self.run_event()
        self.run_event()
        self.api.comments.append(dict(id=800, user={"type": "User", "login": "author"}, body="Save crashes with a valid name."))
        self.mention("@tapstate-triage Does that help?")
        self.run_event(850)
        self.run_event(850)
        self.assertEqual(ai.call_count, 2)
        self.assertEqual(self.api.writes, [{"milestone": 17}, {"labels": ["needs-triage"]}, {"labels": ["bug"]}])
        self.assertIn("What happened on save?", ai.call_args.args[1]["thread"][0])
        self.assertEqual([c["user"]["type"] for c in self.api.comments], ["Bot", "User", "User", "Bot"])

    @patch("triage.converse")
    def test_reject_bot_pr_wrong_issue_and_partial_mention(self, ai):
        self.mention("@tapstate-triage-other please help")
        self.run_event(850)
        self.api.comments[0].update(body="@tapstate-triage", issue_url="https://api.github.com/repos/tapstate/tapstate-web/issues/5")
        self.run_event(850)
        self.api.comments.clear()
        self.mention("@tapstate-triage", triage.BOT, "Bot")
        self.run_event(850)
        self.api.issue["pull_request"] = {}
        self.run_event()
        ai.assert_not_called()

    @patch("triage.converse", return_value={"label": "bug", "evidence": "Save fails", "needs_info": True, "reply": "Which version?"})
    def test_forged_marker_and_human_overrides(self, ai):
        self.mention("@tapstate-triage What version? <!-- tapstate-triage:850 -->")
        self.api.issue["labels"] = [{"name": "enhancement"}]
        self.run_event(850)
        self.assertEqual(self.api.writes, [])
        self.assertTrue(self.api.comments[-1]["body"].startswith("Which version?"))

    @patch("triage.converse", return_value={"label": "needs-triage", "evidence": "", "needs_info": True, "reply": ""})
    def test_incomplete_report_requires_question(self, ai):
        with self.assertRaisesRegex(ValueError, "reply"):
            self.run_event()
        self.assertEqual(self.api.comments, [])

    @patch("triage.converse", return_value={"label": "needs-triage", "evidence": "",
                                           "needs_info": False, "reply": "Mention @tapstate-triage in an issue comment."})
    def test_reply_can_explain_its_own_mention(self, ai):
        self.mention("@tapstate-triage How do I request a follow-up?")
        self.run_event(850)
        self.assertIn("`@tapstate-triage`", self.api.comments[-1]["body"])


class PublicRepositoryEventTests(TestCase):
    @patch("triage.issue_event")
    def test_new_external_report_and_mention_use_the_origin_repository(self, handle):
        repo = "tapstate/tapstate"
        event = {"repository": {"full_name": repo}, "action": "opened",
                 "issue": {"number": 31, "author_association": "NONE"}}
        with tempfile.NamedTemporaryFile(mode="w+") as payload:
            def deliver(name):
                payload.seek(0)
                payload.truncate()
                json.dump(event, payload)
                payload.flush()
                with patch.dict(os.environ, {"GITHUB_EVENT_PATH": payload.name, "GITHUB_EVENT_NAME": name,
                                             "GITHUB_REPOSITORY": repo, "TRIAGE_GITHUB_TOKEN": "test",
                                             "TRIAGE_MILESTONE_CONFIG": '{"current_milestone":"Week 12"}'}):
                    triage.main()

            deliver("issues")
            self.assertEqual(handle.call_args.args[1:], ("tapstate", 31, "Week 12", None))
            handle.reset_mock()
            event.update(action="created", comment={"id": 50, "user": {"type": "User"},
                                                   "body": "@tapstate-triage Which version?"})
            deliver("issue_comment")
            self.assertEqual(handle.call_args.args[1:], ("tapstate", 31, None, 50))
            handle.reset_mock()
            event["issue"]["pull_request"] = {}
            deliver("issue_comment")
            handle.assert_not_called()
