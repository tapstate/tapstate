"""Acquire or release only the dedicated main ruleset owned by this attempt."""

import json
import os
import re
import subprocess
import sys


def github(path, changes=None):
    args = ["gh", "api", f"repos/{os.environ['GITHUB_REPOSITORY']}/{path}"]
    if changes:
        args += ["--method", "PUT", "--input", "-"]
    return json.loads(subprocess.check_output(args, input=json.dumps(changes).encode() if changes else None))


def change(operation, ruleset_id, owner, expected_sha):
    if not ruleset_id.isdecimal() or not re.fullmatch(r"[0-9]+-[0-9]+", owner):
        raise ValueError("Missing release ruleset ID or invalid release attempt.")
    path = f"rulesets/{ruleset_id}"
    idle = "release-freeze"
    held = f"{idle}-{owner}"
    rule = github(path)
    acquire = operation == "freeze"
    if not acquire and rule["name"] != held:
        print("This attempt owns no freeze. Leaving the ruleset unchanged.")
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
    github(path, desired)
    observed = github(path)
    effective = any(item["type"] == "update" and str(item["ruleset_id"]) == ruleset_id
                    for item in github("rules/branches/main"))
    if any(observed[k] != v for k, v in desired.items()) or effective != acquire:
        raise RuntimeError(f"Could not verify {operation} for {owner}. Inspect ruleset {ruleset_id}.")
    print(f"{operation} verified for {owner} on main (ruleset {ruleset_id}).")
    if acquire:
        actual = github("git/ref/heads/main")["object"]["sha"]
        if actual != expected_sha:
            raise RuntimeError(f"Main changed before the freeze: expected {expected_sha}, found {actual}. Dispatch again.")


if __name__ == "__main__":
    operation = os.environ["OPERATION"]
    if operation not in ("freeze", "unfreeze") or os.environ["GITHUB_REF"] != "refs/heads/main":
        sys.exit("Release freeze operations require main.")
    try:
        change(operation, os.environ["RULESET_ID"], os.environ["OWNER"], os.environ["GITHUB_SHA"])
    except (RuntimeError, ValueError, subprocess.CalledProcessError) as exc:
        sys.exit(f"::error::{exc}")
