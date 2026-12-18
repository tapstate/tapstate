"""Acquire or release the three release repositories as one attempt."""

import json
import os
import re
import subprocess
import sys


ERRORS = (ValueError, RuntimeError, KeyError, subprocess.SubprocessError)


def github(repo, path, changes=None):
    args = ["gh", "api", f"repos/{repo}/{path}"]
    if changes:
        args += ["--method", "PUT", "--input", "-"]
    return json.loads(subprocess.check_output(args, timeout=15, input=json.dumps(changes).encode() if changes else None))


def change(operation, repo, ruleset_id, owner, expected_sha=None):
    if not ruleset_id.isdecimal() or not re.fullmatch(r"[0-9]+-[0-9]+", owner):
        raise ValueError("Missing release ruleset ID or invalid release attempt.")
    path = f"rulesets/{ruleset_id}"
    idle = "release-freeze"
    held = f"{idle}-{owner}"
    rule = github(repo, path)
    acquire = operation == "freeze"
    if not acquire and rule["name"] != held:
        print(f"{repo}: this attempt owns no freeze. Leaving the ruleset unchanged.")
        return
    if (rule["target"] != "branch" or rule.get("bypass_actors") != []
            or rule["conditions"] != {"ref_name": {"include": ["refs/heads/main"], "exclude": []}}
            or [entry["type"] for entry in rule["rules"]] != ["update"]):
        raise ValueError("Expected a dedicated main-only update restriction without bypass actors.")
    if acquire and (rule["name"], rule["enforcement"]) != (idle, "disabled"):
        raise ValueError("Release freeze unavailable. Check the current owner before retrying.")

    # Serialize these transitions across normal runs and recovery. The owner and
    # enforcement change together, even if the runner dies before receiving a reply.
    desired = {"name": held if acquire else idle, "enforcement": "active" if acquire else "disabled"}
    github(repo, path, desired)
    observed = github(repo, path)
    effective = any(item["type"] == "update" and str(item["ruleset_id"]) == ruleset_id
                    for item in github(repo, "rules/branches/main"))
    if any(observed[k] != v for k, v in desired.items()) or effective != acquire:
        raise RuntimeError(f"Could not verify {operation} for {owner}. Inspect ruleset {ruleset_id}.")
    print(f"{repo}: {operation} verified for {owner} on main (ruleset {ruleset_id}).")
    if acquire:
        actual = github(repo, "git/ref/heads/main")["object"]["sha"]
        if actual != expected_sha:
            raise RuntimeError(f"Main changed before the freeze: expected {expected_sha}, found {actual}. Dispatch again.")


def release_all(rulesets, owner):
    failures = []
    for repo, rule_id in reversed(list(rulesets.items())):
        try:
            change("unfreeze", repo, rule_id, owner)
        except ERRORS as exc:
            failures.append(f"{repo}: {exc}")
    if failures:
        raise RuntimeError("Check remaining release freezes: " + ", ".join(failures))


def acquire_all(rulesets, owner, runtime_sha):
    if any(not value.isdecimal() for value in rulesets.values()):
        raise ValueError("Each release repository needs a numeric freeze ruleset ID.")
    runtime, web, skills = rulesets
    heads = {runtime: runtime_sha}
    for repo in (web, skills):
        heads[repo] = github(repo, "git/ref/heads/main")["object"]["sha"]
    for repo, rule_id in rulesets.items():
        try:
            change("freeze", repo, rule_id, owner, heads[repo])
        except ERRORS as exc:
            # A PUT may have succeeded even if its reply was lost. Re-read ownership.
            try:
                release_all(rulesets, owner)
            except RuntimeError as cleanup:
                raise RuntimeError(f"{repo}: {exc}. {cleanup}") from exc
            raise RuntimeError(f"{repo}: {exc}") from exc
    return heads[web], heads[skills]


if __name__ == "__main__":
    operation = os.environ["OPERATION"]
    if operation not in ("freeze", "unfreeze") or os.environ["GITHUB_REF"] != "refs/heads/main":
        sys.exit("Release freeze operations require main.")
    org = os.environ["GITHUB_REPOSITORY_OWNER"]
    rulesets = {
        os.environ["GITHUB_REPOSITORY"]: os.environ["RULESET_ID"],
        f"{org}/tapstate-web": os.environ["WEB_RULESET_ID"],
        f"{org}/tapstate-skills": os.environ["SKILLS_RULESET_ID"],
    }
    try:
        if operation == "freeze":
            web, skills = acquire_all(rulesets, os.environ["OWNER"], os.environ["GITHUB_SHA"])
            with open(os.environ["GITHUB_OUTPUT"], "a") as output:
                print(f"web_sha={web}", file=output)
                print(f"skills_sha={skills}", file=output)
        else:
            release_all(rulesets, os.environ["OWNER"])
    except ERRORS as exc:
        sys.exit(f"::error::{exc}")
