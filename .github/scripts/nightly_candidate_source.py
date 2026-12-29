"""Admit an exact historical Runtime only for an isolated candidate rehearsal."""

import json
import os
from pathlib import Path
import re
import subprocess


BASELINES = {
    "0.9": "87c545cf0211e1d60764cde7d3fde2da9728cd66",
    "0.10": "b5d6b1f1947d62e7b644e65bd9ce2fa6652841f5",
}


def git_ancestor(base, head):
    result = subprocess.run(["git", "merge-base", "--is-ancestor", base, head], capture_output=True, text=True)
    return result.returncode == 0


def github(path):
    return json.loads(subprocess.check_output(["gh", "api", path], text=True))


def candidate_source(event, environment, ancestor=git_ancestor, api=github):
    inputs = event.get("inputs") or {}
    source = inputs.get("candidate-op-runtime-sha", "")
    if not source:
        return None
    default = "refs/heads/" + event["repository"]["default_branch"]
    ref = environment.get("GITHUB_REF", "")
    if (environment.get("GITHUB_REPOSITORY") != "tapstate/tapstate"
            or environment.get("GITHUB_EVENT_NAME") != "workflow_dispatch"
            or not ref.startswith("refs/heads/") or ref == default
            or not re.fullmatch(r"[a-f0-9]{40}", source)
            or not re.fullmatch(r"[a-f0-9]{40}", inputs.get("candidate-op-web-sha", ""))):
        raise ValueError("Historical Runtime candidates require exact Runtime/Web commits and a manual internal non-default branch")
    forbidden = ("source-sha", "maintenance-tag", "maintenance-web-sha", "maintenance-version")
    if (any(inputs.get(key) for key in forbidden)
            or any(str(inputs.get(key, "false")).lower() == "true" for key in ("connector-only", "reactor-only"))
            or inputs.get("connector-inputs", "upstream") != "upstream"
            or environment.get("NIGHTLY_BATCH_SOURCE")):
        raise ValueError("Historical Runtime candidate verification cannot request formal or unrelated Nightly modes")
    head = environment["GITHUB_SHA"]
    if ancestor(source, head):
        return source
    for family, baseline in BASELINES.items():
        try:
            branch = api("repos/tapstate/tapstate/branches/maintenance%2F" + family)
        except subprocess.CalledProcessError:
            continue
        branch_head = branch.get("commit", {}).get("sha", "")
        if not branch.get("protected") or not re.fullmatch(r"[a-f0-9]{40}", branch_head):
            continue
        before = api("repos/tapstate/tapstate/compare/" + baseline + "..." + source)
        after = api("repos/tapstate/tapstate/compare/" + source + "..." + branch_head)
        if before.get("status") in {"ahead", "identical"} and after.get("status") in {"ahead", "identical"}:
            return source
    raise ValueError("Runtime candidate is outside the current branch and supported protected maintenance ancestry")


def main():
    event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
    source = candidate_source(event, os.environ)
    if source is None:
        raise ValueError("Supply an explicit candidate-op-runtime-sha")
    record = {"profile": "partial", "diagnosticOnly": True, "formalAcceptance": False,
              "tested_sha": source, "head_sha": os.environ["GITHUB_SHA"],
              "candidate_web_sha": event["inputs"]["candidate-op-web-sha"],
              "run_id": os.environ["GITHUB_RUN_ID"], "attempt": os.environ["GITHUB_RUN_ATTEMPT"]}
    (Path(os.environ["RUNNER_TEMP"]) / "nightly-source.json").write_text(json.dumps(record, indent=2) + "\n")
    with open(os.environ["GITHUB_OUTPUT"], "a") as output:
        output.write("sha=" + source + "\n")
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
        summary.write("Diagnostic Runtime candidate identity\n```json\n" + json.dumps(record, indent=2) + "\n```\n")


if __name__ == "__main__":
    main()
