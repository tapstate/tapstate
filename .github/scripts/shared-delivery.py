#!/usr/bin/env python3
"""Verify the candidate-bound shared delivery receipts for a pull request."""

import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from urllib.parse import urlsplit


INTENT = "<!-- tapstate-shared-delivery -->"
RECORD = re.compile(r"<!-- tapstate-shared-(scope|verification|ready) (.*) -->")
PREFIXES = tuple(f"<!-- tapstate-shared-{kind} " for kind in ("scope", "verification", "ready"))
FENCE = re.compile(r"^ {0,3}(`{3,}|~{3,})")
OID = re.compile(r"[0-9a-f]{40}")


class Refusal(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise Refusal(message)


def sha256(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def declared(body):
    fence = None
    for line in (body or "").splitlines():
        match = FENCE.match(line)
        if match:
            if fence is None:
                fence = match[1]
            elif match[1].startswith(fence) and not line[match.end():].strip():
                fence = None
        elif fence is None and line == INTENT:
            return True
    return False


def collect(pr, comments, permission):
    groups = {kind: [] for kind in ("scope", "verification", "ready")}
    shared = declared(pr.get("body"))
    roles = {}
    for comment in comments:
        lines = (comment.get("body") or "").splitlines()
        author = comment.get("user") or {}
        login = author.get("login") or ""
        if not lines or not lines[0].startswith(PREFIXES) or author.get("type") != "User":
            continue
        require(re.fullmatch(r"[A-Za-z0-9-]+", login), "Invalid GitHub comment author.")
        if login == pr["user"]["login"] or comment.get("author_association") in ("OWNER", "MEMBER", "COLLABORATOR"):
            shared = True
        if login not in roles:
            roles[login] = permission(login)
        if roles[login] not in ("write", "maintain", "admin"):
            continue
        shared = True
        marker = RECORD.fullmatch(lines[0])
        require(marker, "Malformed shared delivery comment.")
        fields = json.loads(marker[2])
        require(isinstance(fields, dict), "Malformed shared delivery record.")
        issued = comment["created_at"]
        require(re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", issued)
                and issued == comment["updated_at"] and type(comment["id"]) is int and comment["id"] > 0,
                "Shared delivery records are append-only. Remove the record marker from the edited comment and publish a new record.")
        groups[marker[1]].append((issued, comment["id"], fields))
    for rows in groups.values():
        rows.sort(key=lambda row: row[:2])
    return shared, groups


def approved_scope(groups):
    require(groups["scope"], "Publish the approved shared delivery scope on this pull request.")
    scope_at, scope_id, scope = groups["scope"][-1]
    primary = scope.get("primary")
    issues = scope.get("issues")
    require(set(scope) == {"primary", "issues"} and type(primary) is int and primary > 0
            and isinstance(issues, dict) and str(primary) in issues and 2 <= len(issues) <= 31,
            "Approve the Development primary and every shared member.")
    for number, targets in issues.items():
        require(re.fullmatch(r"[1-9][0-9]{0,9}", number) and int(number) <= 2147483647
                and isinstance(targets, list) and 1 <= len(targets) <= 100
                and all(isinstance(key, str) and 0 < len(key) <= 300 and key == key.strip()
                        and key.isprintable() for key in targets)
                and len(set(targets)) == len(targets),
                "Each approved issue must have distinct acceptance targets.")
    return scope_at, scope_id, primary, issues


def validate_receipts(groups, head, base):
    scope_at, scope_id, primary, issues = approved_scope(groups)
    scope = groups["scope"][-1][2]
    matching = [row for row in groups["verification"] if row[2].get("scope") == scope_id
                and row[2].get("head") == head and row[2].get("base") == base]
    require(matching, "No shared verification matches the approved scope, candidate SHA and main SHA.")
    verified_at, verification_id, verification = matching[-1]
    results = verification.get("results")
    require(set(verification) == {"scope", "head", "base", "results"} and verified_at >= scope_at
            and isinstance(results, dict) and set(results) == set(issues),
            "Shared verification must cover every approved issue.")
    for number, targets in issues.items():
        receipts = results[number]
        require(isinstance(receipts, dict) and set(receipts) == set(targets),
                f"Issue #{number} does not have evidence for every approved target.")
        for receipt in receipts.values():
            require(isinstance(receipt, dict) and set(receipt) == {"verdict", "evidence"}
                    and receipt["verdict"] == "passed" and evidence_link(receipt["evidence"]),
                    f"Issue #{number} has a target without passing evidence.")

    expected_seal = dict(scope=scope_id, verification=verification_id, head=head, base=base,
                         scope_digest=sha256(scope), verification_digest=sha256(verification))
    require(any(row[2] == expected_seal and row[0] >= verified_at for row in groups["ready"]),
            "No Ready receipt matches the approved scope and verification for this candidate.")
    return primary, sorted(int(number) for number in issues if int(number) != primary)


def evidence_link(value):
    if not isinstance(value, str) or not value or len(value) > 1000 or any(c.isspace() for c in value):
        return False
    url = urlsplit(value)
    return url.scheme == "https" and url.netloc == "github.com" and bool(re.match(
        r"^/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+/(actions/runs|issues|pull|commit|blob)/[^/]+", url.path))


def gh(*args):
    result = subprocess.run(["gh", "api", *args], check=True, text=True, stdout=subprocess.PIPE, timeout=45)
    return json.loads(result.stdout)


def verify_development(repo, number, primary, members, head):
    # Fetch both directions, including keyword references, and check that the only edge is manual.
    repo_owner, repo_name = repo.split("/")
    primary_connection = "closedByPullRequestsReferences(first:1,includeClosedPrs:true"
    pr_connection = "closingIssuesReferences(first:1"
    edges = "{totalCount nodes{url}}"
    query = ("query($owner:String!,$repo:String!,$pr:Int!,$primary:Int!){"
             "repository(owner:$owner,name:$repo){"
             f"primary:issue(number:$primary){{state all:{primary_connection}){edges} "
             f"manual:{primary_connection},userLinkedOnly:true){edges}}} "
             f"delivery:pullRequest(number:$pr){{state headRefOid "
             f"all:{pr_connection}){edges} manual:{pr_connection},userLinkedOnly:true){edges}}} "
             + " ".join(f"member{member}:issue(number:{member}){{state all:{primary_connection}){{totalCount}}}}"
                        for member in members) + "}}")
    repo_data = gh("graphql", "-f", f"query={query}", "-f", f"owner={repo_owner}",
                   "-f", f"repo={repo_name}", "-F", f"pr={number}", "-F", f"primary={primary}")["data"]["repository"]
    issue, pr = repo_data["primary"], repo_data["delivery"]
    require(issue and pr and issue["state"] == pr["state"] == "OPEN" and pr["headRefOid"] == head,
            "The Development primary and the exact pull request candidate must be open.")
    for side, expected_url in ((issue, f"https://github.com/{repo}/pull/{number}"),
                               (pr, f"https://github.com/{repo}/issues/{primary}")):
        require(all(side[kind] == {"totalCount": 1, "nodes": [{"url": expected_url}]} for kind in ("all", "manual")),
                "Development must contain exactly one reciprocal same-repository issue/PR pair.")
    for member in members:
        issue = repo_data[f"member{member}"]
        require(issue and issue["state"] == "OPEN" and issue["all"]["totalCount"] == 0,
                f"Shared member #{member} must be open and have no independent Development PR.")


def check(repo, event, git_sha):
    snapshot = event["pull_request"]
    number = snapshot["number"]
    path = f"repos/{repo}"
    endpoint = f"{path}/pulls/{number}"
    pr = gh(endpoint)
    pages = gh(f"{path}/issues/{number}/comments?per_page=100", "--paginate", "--slurp")
    shared, groups = collect(pr, (comment for page in pages for comment in page),
                             lambda login: gh(f"{path}/collaborators/{login}/permission")["permission"])
    if not shared:
        print("No shared delivery declaration or trusted receipt.")
        return

    head, base = snapshot["head"]["sha"], snapshot["base"]["sha"]

    def live_candidate(pull):
        return (pull["state"] == "open" and pull["head"]["repo"]["full_name"] == repo
                and pull["base"]["repo"]["full_name"] == repo and pull["base"]["ref"] == "main"
                and pull["head"]["sha"] == head and pull["base"]["sha"] == base)

    require(OID.fullmatch(head) and OID.fullmatch(base) and OID.fullmatch(git_sha) and live_candidate(pr),
            "The shared delivery needs the current same-repository candidate into main.")
    parents = subprocess.check_output(["git", "rev-list", "--parents", "-n", "1", git_sha], text=True).split()
    require(parents == [git_sha, base, head]
            and subprocess.run(["git", "merge-base", "--is-ancestor", base, head]).returncode == 0,
            "The tested merge must contain the exact candidate and current main. Sync main and verify again.")
    primary, members = validate_receipts(groups, head, base)
    verify_development(repo, number, primary, members, head)
    require(gh(f"{path}/git/ref/heads/main")["object"]["sha"] == base and live_candidate(gh(endpoint)),
            "Candidate or main changed during shared delivery verification.")
    print(f"Verified the approved targets for {len(members) + 1} issues on candidate {head} and main {base}.")


if __name__ == "__main__":
    try:
        check(os.environ["GITHUB_REPOSITORY"], json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text()),
              os.environ["GITHUB_SHA"])
    except (KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError) as error:
        sys.exit(f"Shared delivery refused: {error}")
