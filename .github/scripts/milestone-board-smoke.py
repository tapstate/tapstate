#!/usr/bin/env python3
"""Exercise milestone events and reconciliation against a stateful GitHub API stub."""

import json
import os
import subprocess
import tempfile
from pathlib import Path


ROOT = Path(__file__).resolve().parent
SCRIPT = ROOT / "milestone-board.sh"
MOCK_GH = r'''#!/usr/bin/env python3
import base64
import json
import os
import sys
from pathlib import Path

path = Path(os.environ["MOCK_GH_STATE"])
state = json.loads(path.read_text())
args = sys.argv[1:]
assert args[0] == "api", args
assert "projectsV2/1" not in " ".join(args), args
params = {}
for index, word in enumerate(args):
    if word in ("-f", "-F"):
        key, value = args[index + 1].split("=", 1)
        params[key] = value
assert params.get("number") != "1", args

def save():
    path.write_text(json.dumps(state))

def answer(value, status=200):
    if "--include" in args:
        sys.stdout.write(f"HTTP/2.0 {status}\nContent-Type: application/json\r\n\r\n")
    print(json.dumps(value))
    save()
    if status >= 400:
        print(f"gh: request failed (HTTP {status})", file=sys.stderr)
    sys.exit(status >= 400)

endpoint = "graphql" if "graphql" in args else next(
    (word for word in args if word.startswith("orgs/") or word.startswith("repos/")), ""
)
if endpoint == "graphql":
    query = params.get("query", "")
    if 'field(name:"Status")' in query:
        answer({"data": {"organization": {"projectV2": {
            "id": "PVT8", "field": {"id": "STATUS_FIELD", "name": "Status",
            "options": [{"id": "BACKLOG", "name": "Backlog"},
                        {"id": "TODO", "name": "Todo"},
                        {"id": "PROGRESS", "name": "In Progress"},
                        {"id": "DONE", "name": "Done"}]}
        }}}})
    if "views(first:100," in query:
        assert "--paginate" in args and "--slurp" in args and "after:$endCursor" in query
        answer([{"data": {"organization": {"projectV2": {"views": {"nodes": chunk}}}}}
                for chunk in ([], state["views"])])
    if "updateProjectV2View" in query:
        view = next(view for view in state["views"] if view["id"] == params["view"])
        view["name"] = params["name"]
        view["filter"] = params["filter"]
        answer({"data": {"updateProjectV2View": {"projectV2View": {"id": view["id"]}}}})
    if "projectItems(first:100," in query:
        assert "--paginate" in args and "--slurp" in args and "after:$endCursor" in query
        if params["issue"] == os.environ.get("MOCK_GH_FAIL_PROJECT_ITEM"):
            print("gh: project item lookup failed", file=sys.stderr)
            sys.exit(12)
        item = state["items"].get(params["issue"])
        nodes = [{"id": item["id"], "project": {"id": "PVT8"}}] if item else []
        answer([{"data": {"node": {"projectItems": {"nodes": chunk}}}}
                for chunk in ([{"id":"OTHER_ITEM","project":{"id":"OTHER_PROJECT"}}], nodes)])
    if 'fieldValueByName(name:"Status")' in query:
        item = next(value for value in state["items"].values() if value["id"] == params["item"])
        if item.get("pending_reads", 0) > 0:
            item["pending_reads"] -= 1
            if not item["pending_reads"]:
                item["status"] = "TODO"
        names = {"BACKLOG": "Backlog", "TODO": "Todo", "PROGRESS": "In Progress", "DONE": "Done"}
        value = {"name": names[item["status"]]} if item["status"] else None
        answer({"data": {"node": {"fieldValueByName": value}}})
    if "addProjectV2ItemById" in query:
        issue = params["issue"]
        assert issue not in state["items"], "an existing item must never trigger another native add"
        state["items"][issue] = {"id": "ITEM-" + issue, "status": None, "pending_reads": 2}
        answer({"data": {"addProjectV2ItemById": {
            "item": {"id": state["items"][issue]["id"]}
        }}})
    if "updateProjectV2ItemFieldValue" in query:
        assert params["project"] == "PVT8" and params["field"] == "STATUS_FIELD"
        item = next(value for value in state["items"].values() if value["id"] == params["item"])
        if params["option"] != "TODO":
            assert not item.get("pending_reads"), "an unfinished native add can overwrite this Status"
        if item["id"] != os.environ.get("MOCK_GH_BLOCK_STATUS"):
            item["status"] = params["option"]
        answer({"data": {"updateProjectV2ItemFieldValue": {
            "projectV2Item": {"id": item["id"]}
        }}})
    raise AssertionError("Unhandled GraphQL call: " + query)

if endpoint == "orgs/tapstate/projectsV2/8/fields":
    print("427213889")
    sys.exit(0)
if endpoint == "orgs/tapstate/projectsV2/8/views":
    body = json.load(sys.stdin)
    assert body["layout"] == "board"
    assert body["vertical_group_by"] == [427213889]
    view = {"id": "VIEW-" + str(max(int(view["id"].split("-")[1]) for view in state["views"]) + 1),
            "name": body["name"], "filter": body["filter"], "layout": "BOARD_LAYOUT"}
    state["views"].append(view)
    answer({"value": view})
if endpoint.startswith("repos/tapstate/tapstate/issues/"):
    number = endpoint.rsplit("/", 1)[1]
    if number == os.environ.get("MOCK_GH_FORBIDDEN_ISSUE"):
        answer({"message": "Forbidden"}, 403)
    issue = state["issues"].get("ISSUE-" + number)
    answer(issue or {"message": "Not Found"}, 200 if issue else 404)
if endpoint.startswith("repos/tapstate/tapstate/milestones/"):
    number = int(endpoint.rsplit("/", 1)[1])
    milestone = next((row for row in state["milestones"] if row["number"] == number), None)
    answer(milestone or {"message": "Not Found"}, 200 if milestone else 404)
if endpoint.startswith("repos/tapstate/tapstate/milestones?"):
    if os.environ.get("MOCK_GH_FAIL_MILESTONES") == "1":
        sys.exit(12)
    for milestone in state["milestones"]:
        print(base64.b64encode(json.dumps(milestone).encode()).decode())
    if os.environ.get("MOCK_GH_STALE_LISTING") == "1":
        for milestone in state["milestones"]:
            if milestone["number"] == 15:
                milestone["state"] = "closed"
        state["milestones"] = [row for row in state["milestones"] if row["number"] != 16]
        save()
    sys.exit(0)
if endpoint.startswith("repos/tapstate/tapstate/issues?"):
    number = endpoint.split("milestone=")[1].split("&")[0]
    if number == os.environ.get("MOCK_GH_FAIL_MILESTONE_ISSUES"):
        sys.exit(12)
    for issue in state["issues"].values():
        if (issue.get("milestone") or {}).get("number") == int(number):
            print(base64.b64encode(json.dumps(issue).encode()).decode())
    if os.environ.get("MOCK_GH_STALE_LISTING") == "1" and number == "15":
        state["issues"]["ISSUE-904"]["milestone"] = None
        state["issues"].pop("ISSUE-905", None)
        save()
    sys.exit(0)
raise AssertionError("Unhandled API call: " + repr(args))
'''


def issue(number, milestone, state="open", labels=None):
    return {
        "node_id": f"ISSUE-{number}",
        "number": number,
        "state": state,
        "labels": [{"name": name} for name in (labels or [])],
        "milestone": milestone,
    }


def run():
    workflow = (ROOT.parent / "workflows/milestone-board.yml").read_text()
    assert "group: tapstate-milestone-board-8" in workflow and "queue: max" in workflow
    assert "types: [created, edited, opened, closed, deleted]" in workflow
    for scope in ("repositories: tapstate", "permission-issues: read", "permission-organization-projects: write"):
        assert f"          {scope}\n" in workflow
    with tempfile.TemporaryDirectory() as tmp:
        directory = Path(tmp)
        mock = directory / "gh"
        mock.write_text(MOCK_GH)
        mock.chmod(0o755)
        state_file = directory / "state.json"
        week4 = {"number": 5, "state": "open", "title": "Week 4 — MVP lifecycle"}
        week8 = {"number": 6, "state": "open", "title": "Week 8 — First customer"}
        week12 = {"number": 7, "state": "open", "title": "Week 12 — Paid pilot"}
        state_file.write_text(json.dumps({
            "views": [{"id": "VIEW-2", "name": "Week 4 Board",
                       "layout":"BOARD_LAYOUT", "filter": 'milestone:"Week 4 — MVP lifecycle" is:issue'}],
            "items": {"ISSUE-576": {"id": "ITEM-ISSUE-576", "status": "PROGRESS"},
                      "ISSUE-999": {"id": "ITEM-ISSUE-999", "status": "TODO"}},
            "milestones": [week4, week8, week12],
            "issues": {"ISSUE-576": issue(576, week4, labels=["status:in-progress"]),
                       "ISSUE-901": issue(901, week12, state="closed", labels=["status:backlog"]),
                       "ISSUE-902": issue(902, week12, labels=["status:backlog"]),
                       "ISSUE-999": issue(999, None)},
        }))
        env = dict(os.environ, GITHUB_REPOSITORY="tapstate/tapstate",
                   MOCK_GH_STATE=str(state_file), PATH=f"{directory}:{os.environ['PATH']}")
        event_file = directory / "event.json"

        def invoke(event_name, payload, refresh_issue=True, **extra_env):
            if event_name == "issues" and refresh_issue:
                current_state = json.loads(state_file.read_text())
                current_issue = payload["issue"]
                current_state["issues"][current_issue["node_id"]] = current_issue
                state_file.write_text(json.dumps(current_state))
            if event_name == "milestone" and refresh_issue and payload.get("action") != "deleted":
                current_state = json.loads(state_file.read_text())
                milestone = payload["milestone"]
                current_state["milestones"] = [m for m in current_state["milestones"]
                                               if m["number"] != milestone["number"]] + [milestone]
                state_file.write_text(json.dumps(current_state))
            event_file.write_text(json.dumps(payload))
            result = subprocess.run([str(SCRIPT)], env=dict(env, GITHUB_EVENT_NAME=event_name,
                                    GITHUB_EVENT_PATH=str(event_file), **extra_env), capture_output=True,
                                    text=True, check=False)
            assert result.returncode == 0, result.stdout + result.stderr
            return json.loads(state_file.read_text())

        state = invoke("milestone", {"milestone": week4})
        assert len(state["views"]) == 1
        assert state["views"][0]["id"] == "VIEW-2"
        assert state["views"][0]["name"] == "Week 4 Board"
        assert state["views"][0]["filter"] == 'milestone:"Week 4 — MVP lifecycle" is:issue'

        old_week4_title = week4["title"]
        week4 = dict(week4, title="Week 4 revised")
        state = invoke("milestone", {"action": "edited", "milestone": week4,
                                      "changes": {"title": {"from": old_week4_title}}})
        assert state["views"] == [{"id": "VIEW-2", "name": "Week 4 Board", "layout": "BOARD_LAYOUT",
                                  "filter": 'milestone:"Week 4 revised" is:issue'}]

        state = invoke("milestone", {"milestone": week8})
        state = invoke("milestone", {"milestone": week8})
        assert len(state["views"]) == 2, "a replay must not create a second view"
        previous = week8["title"]
        week8 = dict(week8, title="Week 8 revised")
        state = invoke("milestone", {"action": "edited", "milestone": week8, "changes": {"title": {"from": previous}}})
        assert len(state["views"]) == 2
        assert state["views"][1]["filter"] == 'repo:tapstate/tapstate milestone:"Week 8 revised"', state["views"]

        stale_title = dict(week8, title=previous)
        state = invoke("milestone", {"action": "edited", "milestone": stale_title}, refresh_issue=False)
        assert len(state["views"]) == 2, "a stale event must read the current milestone"
        retired = {"number": 10, "title": "Retired", "state": "closed"}
        state = invoke("milestone", {"action": "closed", "milestone": retired})
        assert len(state["views"]) == 2, "closing a milestone must not create a new view"
        state = invoke("milestone", {"action": "deleted", "milestone": retired})
        assert len(state["views"]) == 2
        current = issue(900, week8, labels=["status:backlog"])
        state = invoke("issues", {"issue": current})
        assert state["items"]["ISSUE-900"]["status"] == "BACKLOG"
        state = invoke("issues", {"action": "unlabeled", "issue": issue(900, week8)})
        assert state["items"]["ISSUE-900"]["status"] == "TODO"
        current = issue(900, week8, labels=["status:backlog", "status:in-progress"])
        state = invoke("issues", {"issue": current})
        assert state["items"]["ISSUE-900"]["status"] == "PROGRESS"
        current = issue(900, week8, state="closed", labels=["status:in-progress"])
        state = invoke("issues", {"issue": current})
        assert state["items"]["ISSUE-900"]["status"] == "DONE"
        current = issue(900, week8, labels=["status:in-progress"])
        state = invoke("issues", {"issue": current})
        assert state["items"]["ISSUE-900"]["status"] == "PROGRESS"
        stale = issue(900, week8, state="closed")
        state = invoke("issues", {"issue": stale}, refresh_issue=False)
        assert state["items"]["ISSUE-900"]["status"] == "PROGRESS", "old events must read current issue state"
        state = invoke("issues", {"action": "demilestoned", "issue": issue(900, None)})
        assert state["items"]["ISSUE-900"]["status"] == "PROGRESS"
        for action in ("labeled", "unlabeled", "closed", "reopened"):
            state = invoke("issues", {"action": action,
                                      "issue": issue(999, None, labels=["runtime-bug"])})
            assert state["items"]["ISSUE-999"] == {"id": "ITEM-ISSUE-999", "status": "TODO"}

        result = subprocess.run([str(SCRIPT), "--reconcile"], env=env, capture_output=True,
                                text=True, check=False)
        assert result.returncode == 0, result.stdout + result.stderr
        state = json.loads(state_file.read_text())
        assert any(view["name"] == week12["title"] for view in state["views"])
        assert state["items"]["ISSUE-901"]["status"] == "DONE"
        assert state["items"]["ISSUE-902"]["status"] == "BACKLOG"
        assert state["items"]["ISSUE-576"]["status"] == "PROGRESS"
        assert "ISSUE-900" in state["items"], "reconcile must retain demilestoned items"
        assert "ISSUE-999" in state["items"], "reconcile must retain unrelated label-board items"
        assert sum(view["name"] == "Week 4 Board" for view in state["views"]) == 1
        assert all(view["name"] != "Retired" for view in state["views"])
        failure = subprocess.run([str(SCRIPT), "--reconcile"],
                                 env=dict(env, MOCK_GH_FAIL_MILESTONES="1"),
                                 capture_output=True, text=True, check=False)
        assert failure.returncode != 0 and "cannot list milestones" in failure.stderr
        views_before = state["views"] + [
            {"id": "VIEW-21", "name": "Original custom title", "layout": "BOARD_LAYOUT",
             "filter": 'milestone:"Previous milestone" is:issue'},
            {"id": "VIEW-22", "name": "Another custom title", "layout": "BOARD_LAYOUT",
             "filter": 'repo:tapstate/tapstate milestone:"Previous milestone"'},
        ]
        state["views"] = views_before
        state_file.write_text(json.dumps(state))
        rename = {"action": "edited", "milestone": {"number": 11, "state": "open", "title": "Current milestone"},
                  "changes": {"title": {"from": "Previous milestone"}}}
        state = invoke("milestone", rename)
        assert state["views"][:-1] == views_before, "ambiguity must preserve the existing views"
        assert state["views"][-1]["filter"] == 'repo:tapstate/tapstate milestone:"Current milestone"'
        assert invoke("milestone", rename)["views"] == state["views"], "replay must reuse the new view"

        existing_view_count = len(state["views"])
        original_view = state["views"][0]
        closed = dict(week4, state="closed", title="Week 4 archived")
        state = invoke("milestone", {"action": "edited", "milestone": closed,
                                      "changes": {"title": {"from": week4["title"]}}})
        assert state["views"][0] == dict(original_view, filter='milestone:"Week 4 archived" is:issue')
        state = invoke("milestone", {"action": "opened", "milestone": dict(closed, state="open")})
        assert len(state["views"]) == existing_view_count, "reopening a renamed milestone must reuse the same view"
        untracked = dict(week12, number=13, state="closed", title="Untracked closed")
        state = invoke("milestone", {"action": "edited", "milestone": untracked,
                                      "changes": {"title": {"from": "No old view"}}})
        assert len(state["views"]) == existing_view_count, "a closed rename must not create a board"

        assert invoke("milestone", {"action": "edited", "milestone": dict(week4, number=404)},
                      refresh_issue=False) == state
        assert invoke("issues", {"action": "labeled", "issue": issue(404, week4)},
                      refresh_issue=False) == state
        event_file.write_text(json.dumps({"issue": issue(576, week4)}))
        forbidden = subprocess.run([str(SCRIPT)], env=dict(env, GITHUB_EVENT_NAME="issues",
                                   GITHUB_EVENT_PATH=str(event_file), MOCK_GH_FORBIDDEN_ISSUE="576"),
                                   capture_output=True, text=True, check=False)
        assert forbidden.returncode != 0 and "cannot read issue #576" in forbidden.stderr

        state["issues"].update({
            "ISSUE-577": issue(577, week4),
            "ISSUE-578": issue(578, week4),
            "ISSUE-903": issue(903, week12),
        })
        state["issues"]["ISSUE-576"]["state"] = "closed"
        state["milestones"].append({"number": 14, "title": "Later milestone", "state": "open"})
        state_file.write_text(json.dumps(state))
        partial = subprocess.run([str(SCRIPT), "--reconcile"], capture_output=True, text=True, check=False,
                                 env=dict(env, MOCK_GH_BLOCK_STATUS="ITEM-ISSUE-576",
                                          MOCK_GH_FAIL_PROJECT_ITEM="ISSUE-577",
                                          MOCK_GH_FAIL_MILESTONE_ISSUES="6"))
        assert partial.returncode != 0
        for error in ("issue #576 failed to sync", "issue #577 failed to sync", "milestone #6: cannot list issues"):
            assert error in partial.stderr, partial.stderr
        state = json.loads(state_file.read_text())
        assert state["items"]["ISSUE-578"]["status"] == "TODO"
        assert state["items"]["ISSUE-903"]["status"] == "TODO"
        assert any(view["name"] == "Later milestone" for view in state["views"])
        live_closed = {"number": 15, "title": "Closed after listing", "state": "open"}
        live_deleted = {"number": 16, "title": "Deleted after listing", "state": "open"}
        state["milestones"].extend([live_closed, live_deleted])
        state["issues"].update({
            "ISSUE-904": issue(904, live_closed, labels=["status:in-progress"]),
            "ISSUE-905": issue(905, live_closed),
            "ISSUE-906": issue(906, live_closed, state="closed"),
            "ISSUE-907": issue(907, live_closed),
            "ISSUE-908": issue(908, live_closed),
        })
        state["items"]["ISSUE-904"] = {"id": "ITEM-ISSUE-904", "status": "TODO"}
        state_file.write_text(json.dumps(state))
        fresh = subprocess.run([str(SCRIPT), "--reconcile"], capture_output=True, text=True, check=False,
                               env=dict(env, MOCK_GH_STALE_LISTING="1", MOCK_GH_FORBIDDEN_ISSUE="907"))
        assert fresh.returncode != 0 and "cannot read issue #907" in fresh.stderr, fresh.stderr
        assert "cannot read issue #905" not in fresh.stderr and "cannot read milestone #16" not in fresh.stderr
        state = json.loads(state_file.read_text())
        assert all(v["name"] not in (live_closed["title"], live_deleted["title"]) for v in state["views"])
        assert state["items"]["ISSUE-904"]["status"] == "TODO"
        assert "ISSUE-905" not in state["items"] and "ISSUE-907" not in state["items"]
        assert state["items"]["ISSUE-906"]["status"] == "DONE"
        assert state["items"]["ISSUE-908"]["status"] == "TODO"
        print("milestone board smoke: PASS")


if __name__ == "__main__":
    run()
