import copy
import json
import os
import tempfile
from urllib.error import HTTPError
from unittest import TestCase
from unittest.mock import patch

import triage


class Repo:
    def __init__(self):
        self.issue = dict(title="Save fails", body="Save fails on submit.", number=9, state="open",
                          milestone=None, labels=[], assignees=[], type=None, repository_url="https://api.github.com/repos/tapstate/tapstate-web")
        self.history = []
        self.writes = []

    def request(self, path, method="GET", data=None):
        if method == "GET":
            return copy.deepcopy(self.issue)
        self.writes.append(data)
        if method == "PATCH":
            self.issue["milestone"] = {"number": data["milestone"]}
        if path.endswith("/assignees") and method == "POST":
            self.issue["assignees"].extend({"login": login} for login in data["assignees"])
            self.history.extend({"event": "assigned", "assignee": {"login": login}, "actor": {"login": triage.BOT}}
                                for login in data["assignees"])
            return copy.deepcopy(self.issue)
        if path.endswith("/assignees") and method == "DELETE":
            self.issue["assignees"] = [user for user in self.issue["assignees"] if user["login"] not in data["assignees"]]
            return copy.deepcopy(self.issue)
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
        sleeper = patch("time.sleep")
        sleeper.start()
        self.addCleanup(sleeper.stop)

    def run_event(self, comment=None):
        triage.issue_event(self.api, "tapstate-web", 9, "Week 12", comment)

    def mention(self, body, login="author", kind="User"):
        self.api.comments.append(dict(id=850, body=body, author_association="MEMBER", user={"login": login, "type": kind},
                                      issue_url=self.api.issue["repository_url"] + "/issues/9"))

    @patch("triage.converse")
    def test_opening_routes_once_by_component_regardless_of_reporting_repository(self, ai):
        for component, owner in (("web", "feynmx"), ("tapstate", "ply0011"), ("cloud", "openlg")):
            with self.subTest(component=component):
                self.api = Thread()
                ai.return_value = dict(label="bug", evidence="Save fails", needs_info=False, reply="",
                                       component=component, component_evidence="Save fails on submit.")
                self.run_event()
                self.assertTrue(ai.call_args.args[1]["route_component"])
                self.assertEqual(self.api.issue["assignees"], [{"login": owner}])
                self.run_event()
                self.assertFalse(ai.call_args.args[1]["route_component"])
                self.assertEqual(self.api.writes.count({"assignees": [owner]}), 1)

    @patch("triage.converse")
    def test_invalid_routes_leave_unassigned_and_clarification_still_posts(self, ai):
        for component, quote in ((None, ""), ("someone", "Save fails"), ("web", "never reported"), ([], "")):
            with self.subTest(component=component):
                self.api = Thread()
                ai.return_value = dict(label="needs-triage", evidence="", needs_info=True, reply="Where does it fail?",
                                       component=component, component_evidence=quote)
                self.run_event()
                self.assertFalse(self.api.issue["assignees"])
                self.assertTrue(self.api.comments[-1]["body"].startswith("Where does it fail?"))

    @patch("triage.converse")
    def test_optional_assignment_failure_preserves_triage_reply(self, ai):
        ai.return_value = dict(label="bug", evidence="Save fails", needs_info=True, reply="Which version?",
                               component="web", component_evidence="Save fails")
        for status in (403, 422, 503, None):
            with self.subTest(status=status):
                self.api = Thread()
                request = self.api.request

                def reject_assignment(path, method="GET", data=None):
                    if method == "POST" and path.endswith("/assignees"):
                        if status:
                            raise HTTPError(path, status, "assignment failed", {}, None)
                        return {"assignees": []}
                    return request(path, method, data)

                self.api.request = reject_assignment
                with patch("builtins.print") as log:
                    self.run_event()
                    self.run_event()
                self.assertEqual(self.api.issue["milestone"], {"number": 17})
                self.assertEqual(self.api.issue["labels"], [{"name": "bug"}])
                self.assertEqual([(c["user"]["login"], c["body"]) for c in self.api.comments],
                                 [(triage.BOT, "Which version?\n\n<!-- tapstate-triage:opened -->")])
                reason = f"HTTP {status}" if status else "did not confirm"
                self.assertTrue(any("::warning::" in str(call) and reason in str(call)
                                    for call in log.call_args_list))

    @patch("triage.converse")
    def test_assignment_exclusions(self, ai):
        ai.return_value = dict(label="bug", evidence="Save fails", needs_info=False, reply="Thanks.",
                               component="tapstate", component_evidence="Save fails")
        for override in ({"labels": [{"name": "tracking"}]}, {"title": "Save fails (tracking)"},
                         {"labels": [{"name": "execution"}]},
                         {"body": "Reserved for implementation.\n\n<!-- tapstate-workstream:cluster-restart -->"},
                         {"assignees": [{"login": "human"}]}):
            with self.subTest(override=override):
                self.api = Thread()
                self.api.issue.update(override)
                self.run_event()
                self.assertFalse(ai.call_args.args[1]["route_component"])
                self.assertFalse(any("assignees" in write for write in self.api.writes))
        self.api = Thread()
        self.mention("@tapstate-triage assign this")
        self.run_event(850)
        self.assertFalse(ai.call_args.args[1]["route_component"])
        self.assertFalse(self.api.issue["assignees"])
        self.api.history.append({"event": "unassigned"})
        self.run_event()
        self.assertFalse(self.api.issue["assignees"])

    @patch("triage.converse")
    def test_manual_assignment_during_analysis_wins(self, ai):
        def take_issue(*args):
            self.api.issue["assignees"] = [{"login": "human"}]
            return dict(label="bug", evidence="Save fails", needs_info=False, reply="",
                        component="web", component_evidence="Save fails")
        ai.side_effect = take_issue
        self.run_event()
        self.assertEqual(self.api.issue["assignees"], [{"login": "human"}])

    @patch("triage.converse")
    def test_manual_assignment_during_post_keeps_only_the_human_choice(self, ai):
        ai.return_value = dict(label="bug", evidence="Save fails", needs_info=False, reply="",
                               component="web", component_evidence="Save fails")
        request = self.api.request
        def interleave(path, method="GET", data=None):
            if method == "POST" and path.endswith("/assignees"):
                self.api.issue["assignees"] = [{"login": "human"}]
            return request(path, method, data)
        self.api.request = interleave
        self.run_event()
        self.assertEqual(self.api.issue["assignees"], [{"login": "human"}])

    @patch("triage.converse")
    def test_concurrent_removal_wins_even_when_post_returns_only_the_routed_owner(self, ai):
        ai.return_value = dict(label="bug", evidence="Save fails", needs_info=False, reply="",
                               component="web", component_evidence="Save fails")
        request = self.api.request
        def interleave(path, method="GET", data=None):
            if method == "POST" and path.endswith("/assignees"):
                for event in ("assigned", "unassigned"):
                    self.api.history.append({"event": event, "actor": {"login": "maintainer"},
                                             "assignee": {"login": "human"}})
            return request(path, method, data)
        self.api.request = interleave
        self.run_event()
        self.assertEqual(self.api.issue["assignees"], [])
        self.run_event()
        self.assertEqual(self.api.issue["assignees"], [])

    @patch("triage.converse")
    def test_delayed_assignment_history(self, ai):
        ai.return_value = dict(label="bug", evidence="Save fails", needs_info=False, reply="",
                               component="web", component_evidence="Save fails")
        for case in ("delayed bot", "delayed human reclaim", "unknown author"):
            with self.subTest(case=case):
                self.api = Thread()
                request, pages = self.api.request, self.api.pages
                post_reads = 0
                def interleave(path, method="GET", data=None):
                    if method == "POST" and path.endswith("/assignees"):
                        self.api.issue["assignees"] = [{"login": "human"}]
                        self.api.history.append({"event": "assigned", "actor": {"login": "maintainer"},
                                                 "assignee": {"login": "human"}})
                    return request(path, method, data)
                def visible_events(path):
                    nonlocal post_reads
                    if path.endswith("/events") and self.api.issue["assignees"]:
                        post_reads += 1
                        if case == "unknown author" or (case == "delayed bot" and post_reads == 1):
                            return self.api.history[:1]
                        if case == "delayed human reclaim" and post_reads >= 2:
                            return self.api.history + [
                                {"event": event, "actor": {"login": "maintainer"}, "assignee": {"login": "feynmx"}}
                                for event in ("unassigned", "assigned")]
                    return pages(path)
                self.api.request, self.api.pages = interleave, visible_events
                with patch("builtins.print") as log:
                    self.run_event()
                wanted = ["human"] if case == "delayed bot" else ["human", "feynmx"]
                self.assertEqual([user["login"] for user in self.api.issue["assignees"]], wanted)
                self.assertGreaterEqual(post_reads, 2)
                if case == "unknown author":
                    self.assertTrue(any("::warning" in str(call) for call in log.call_args_list))

    def test_lone_bot_event_requires_a_settled_read(self):
        path = "repos/tapstate/tapstate-web/issues/9"
        owner = "feynmx"
        bot_event = {"event": "assigned", "actor": {"login": triage.BOT}, "assignee": {"login": owner}}
        overlap = [{"event": event, "actor": {"login": "maintainer"}, "assignee": {"login": "other"}}
                   for event in ("assigned", "unassigned")]
        for earlier in ([], overlap):
            with self.subTest(overlap=bool(earlier)):
                self.api.issue["assignees"] = [{"login": owner}]
                snapshots = [[bot_event]] + [earlier + [bot_event]] * 3
                with patch.object(self.api, "pages", side_effect=snapshots) as pages:
                    success = triage.reconcile_assignment(self.api, path, owner, {owner})
                self.assertGreaterEqual(pages.call_count, 2)
                self.assertEqual(success, not earlier)
                self.assertEqual(bool(self.api.issue["assignees"]), not earlier)

    def test_explicit_owner_removal_and_transient_third_party(self):
        path = "repos/tapstate/tapstate-web/issues/9"
        owner = "feynmx"
        bot_event = {"event": "assigned", "actor": {"login": triage.BOT}, "assignee": {"login": owner}}
        for target in ("other", owner):
            with self.subTest(target=target):
                self.api = Thread()
                self.api.issue["assignees"] = [{"login": owner}]
                changes = [{"event": kind, "actor": {"login": "maintainer"}, "assignee": {"login": target}}
                           for kind in ("assigned", "unassigned")]
                if target == owner:
                    # The maintainer cleared this owner before the bot's additive POST.
                    self.api.history = changes + [bot_event]
                else:
                    # A second assignee came and went after the bot's POST.
                    self.api.history = [bot_event] + changes
                success = triage.reconcile_assignment(self.api, path, owner, {owner})
                self.assertEqual(success, target != owner)
                self.assertEqual(bool(self.api.issue["assignees"]), target != owner)

    def test_competing_owner_added_during_final_event_read(self):
        owner = "feynmx"
        path = "repos/tapstate/tapstate-web/issues/9"
        self.api.issue["assignees"] = [{"login": owner}]
        bot_event = {"event": "assigned", "actor": {"login": triage.BOT}, "assignee": {"login": owner}}
        other_event = {"event": "assigned", "actor": {"login": "maintainer"}, "assignee": {"login": "other"}}
        reads = 0

        def visible_events(path):
            nonlocal reads
            reads += 1
            if reads < 4:
                return []
            self.api.issue["assignees"].append({"login": "other"})
            return [bot_event, other_event]

        with patch.object(self.api, "pages", side_effect=visible_events):
            self.assertFalse(triage.reconcile_assignment(self.api, path, owner, {owner}))
        self.assertEqual(self.api.issue["assignees"], [{"login": "other"}])

    def test_lagging_timeline_reports_sole_assignee_without_claiming_authorship(self):
        path = "repos/tapstate/tapstate-web/issues/9"
        self.api.issue["assignees"] = [{"login": "feynmx"}]
        with patch("builtins.print") as log:
            self.assertTrue(triage.reconcile_assignment(self.api, path, "feynmx", {"feynmx"}))
        self.assertFalse(self.api.writes)
        self.assertTrue(any("sole assignee=feynmx" in str(call) for call in log.call_args_list))
        self.assertFalse(any("::warning::" in str(call) for call in log.call_args_list))

    @patch("triage.converse", return_value={"label": "enhancement", "evidence": "Faster snapshot",
                                           "needs_info": False, "reply": ""})
    def test_performance_opening_schedules_without_adding_a_type_label(self, ai):
        self.api.issue.update(title="Faster snapshot", body="Faster snapshot completion.",
                              labels=[{"name": "performance"}], assignees=[{"login": "owner"}])
        self.run_event()
        self.assertEqual(self.api.writes, [{"milestone": 17}])
        self.assertEqual(self.api.issue["labels"], [{"name": "performance"}])

    def test_performance_label_on_fresh_read_prevents_ordinary_type_write(self):
        initial = copy.deepcopy(self.api.issue)
        self.api.issue["labels"] = [{"name": "performance"}]
        triage.apply_metadata(self.api, "tapstate-web", 9, None, "enhancement", initial)
        self.assertEqual(self.api.writes, [])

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
    def test_external_or_unknown_comment_author_never_reaches_model(self, ai):
        self.mention("@tapstate-triage Which version?")
        comment = self.api.comments[0]
        for association in ("NONE", "COLLABORATOR", "CONTRIBUTOR", "FIRST_TIMER", None):
            with self.subTest(association=association):
                if association is None:
                    del comment["author_association"]
                else:
                    comment["author_association"] = association
                self.run_event(850)
                ai.assert_not_called()
                self.assertEqual(self.api.writes, [])
                self.assertEqual(len(self.api.comments), 1)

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

    @patch("triage.converse", return_value={"label": "bug", "evidence": "Save fails",
                                           "needs_info": False, "reply": "   "})
    def test_empty_mention_reply_is_acknowledged_once(self, ai):
        self.api.issue["assignees"] = [{"login": "maintainer"}]
        self.mention("@tapstate-triage I'll take a look")
        self.run_event(850)
        self.run_event(850)
        ai.assert_called_once()
        self.assertEqual(len(self.api.comments), 2)
        posted = self.api.comments[-1]
        self.assertEqual(posted["user"]["login"], triage.BOT)
        self.assertIn("couldn't generate a reply", posted["body"])
        self.assertTrue(posted["body"].endswith("<!-- tapstate-triage:850 -->"))
        self.assertEqual(self.api.issue["assignees"], [{"login": "maintainer"}])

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
            for association in (None, "NONE", "COLLABORATOR"):
                if association:
                    event["comment"]["author_association"] = association
                deliver("issue_comment")
                handle.assert_not_called()
            for association in ("MEMBER", "OWNER"):
                event["comment"]["author_association"] = association
                deliver("issue_comment")
                self.assertEqual(handle.call_args.args[1:], ("tapstate", 31, None, 50))
                handle.reset_mock()
            event["issue"]["pull_request"] = {}
            deliver("issue_comment")
            handle.assert_not_called()
