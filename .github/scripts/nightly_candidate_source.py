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


# Release workflows stamp the published version after selecting the source SHA.
# The historical POM is therefore not authoritative for these exact releases.
PUBLISHED_RELEASES = {
    "0.9": ("0.9.0", "eb2e1bfc8fb8881f90973f2c6947c8961581fcb3"),
    "0.10": ("0.10.2", "92793c2068350b9c6e53ad5f014a640dd24c7ae5"),
}


def candidate_release_version(source, web):
    for family, baseline in BASELINES.items():
        if source == baseline:
            version, published_web = PUBLISHED_RELEASES[family]
            if web != published_web:
                raise ValueError("The published Runtime candidate requires its exact released Web source")
            return version
    return ""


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
    candidate_release_version(source, inputs["candidate-op-web-sha"])
    head = environment["GITHUB_SHA"]
    if ancestor(source, head):
        return source
    unavailable = []
    for family, baseline in BASELINES.items():
        try:
            branch = api("repos/tapstate/tapstate/branches/maintenance%2F" + family)
        except subprocess.CalledProcessError as error:
            unavailable.append((family, error.returncode))
            continue
        branch_head = branch.get("commit", {}).get("sha", "")
        if not branch.get("protected") or not re.fullmatch(r"[a-f0-9]{40}", branch_head):
            continue
        try:
            before = api("repos/tapstate/tapstate/compare/" + baseline + "..." + source)
            after = api("repos/tapstate/tapstate/compare/" + source + "..." + branch_head)
        except subprocess.CalledProcessError as error:
            unavailable.append((family, error.returncode))
            continue
        if before.get("status") in {"ahead", "identical"} and after.get("status") in {"ahead", "identical"}:
            return source
    if unavailable:
        failures = ", ".join(f"{family} (exit {code})" for family, code in unavailable)
        raise ValueError("Could not verify protected maintenance ancestry: " + failures)
    raise ValueError("Runtime candidate is outside the current branch and supported protected maintenance ancestry")


def candidate_web_identity(inputs):
    web = inputs.get("candidate-op-web-sha", "")
    verifier = inputs.get("candidate-op-verifier-sha", "")
    if not re.fullmatch(r"[a-f0-9]{40}", web):
        raise ValueError("A diagnostic candidate requires an exact candidate-op-web-sha")
    if verifier and not re.fullmatch(r"[a-f0-9]{40}", verifier):
        raise ValueError("A diagnostic candidate requires an exact candidate-op-verifier-sha when supplied")
    return {"candidate_web_sha": web, **({"verifier_sha": verifier} if verifier else {})}


def main():
    event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
    source = candidate_source(event, os.environ)
    identity = candidate_web_identity(event["inputs"])
    version = candidate_release_version(source, identity["candidate_web_sha"]) if source else ""
    source = source or os.environ["GITHUB_SHA"]
    record = {"profile": "partial", "diagnosticOnly": True, "formalAcceptance": False,
              "tested_sha": source, "head_sha": os.environ["GITHUB_SHA"],
              **identity,
              "candidate_version": version,
              "run_id": os.environ["GITHUB_RUN_ID"], "attempt": os.environ["GITHUB_RUN_ATTEMPT"]}
    (Path(os.environ["RUNNER_TEMP"]) / "nightly-source.json").write_text(json.dumps(record, indent=2) + "\n")
    with open(os.environ["GITHUB_OUTPUT"], "a") as output:
        output.write("sha=" + source + "\n")
        output.write("candidate-version=" + version + "\n")
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
        summary.write("Diagnostic Runtime candidate identity\n```json\n" + json.dumps(record, indent=2) + "\n```\n")


if __name__ == "__main__":
    main()
