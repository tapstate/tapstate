"""Prepare the owner comparison and assemble its original performance reports."""

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time

import actions_report
import actions_run
import baseline
import catalog
import runner


WORKFLOW = ".github/workflows/pipeline-performance.yml"
ARMS = ("main", "candidate")
ISSUE = re.compile(r"Performance issue: https://github\.com/tapstate/tapstate/issues/([1-9][0-9]*)")
CASE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*(?:@[1-9][0-9]*)?")
ROUND = re.compile(r"^<!-- tapstate-performance-round (\{.*\}) -->$", re.M)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def issue_number(body, *, required=True):
    links = []
    fence = ""
    for line in body.splitlines():
        marker = re.match(r"^ {0,3}(`{3,}|~{3,})(.*)$", line)
        if marker:
            if not fence:
                fence = marker[1]
            elif marker[1].startswith(fence) and not marker[2].strip():
                fence = ""
        elif not fence and line.startswith("Performance issue:"):
            links.append(ISSUE.fullmatch(line.strip()))
    if not links and not required:
        return None
    require(len(links) == 1 and links[0], "Supply one explicit Tapstate performance issue link on the PR.")
    return int(links[0][1])


def resolve_cases(issue, repository, branch):
    body = (issue.get("body") or "").replace("\r\n", "\n")
    require(issue["state"] == "open" and [label["name"] for label in issue["labels"]] == ["performance"],
            "The linked issue must be open and carry only the performance label.")
    require(re.findall(r"^### Optimization target[ \t]*\n\s*(HTTP API|Pipeline)[ \t]*$", body, re.M)
            == ["Pipeline"], "Use this workflow for Pipeline optimization.")
    section = re.search(r"^### Acceptance cases[ \t]*\n(.*?)(?=^#{1,3} |\Z)", body, re.M | re.S)
    rows = [json.loads(row) for row in ROUND.findall(section[1])] if section else []
    rounds = [row for row in rows if row["repo"] == repository and row["branch"] == branch]
    require(len(rounds) == 1, "Record one Pipeline acceptance round for the PR branch.")
    scope = rounds[0]
    require(scope.get("runner_repo", repository) == repository and scope.get("dependencies", {}) == {},
            "This Pipeline workflow builds both application revisions from Tapstate.")
    cases = scope["cases"]
    require(isinstance(cases, list) and cases and all(isinstance(case, str) and CASE.fullmatch(case) for case in cases)
            and len({case.partition("@")[0] for case in cases}) == len(cases),
            "Record the complete list of unique runnable case IDs and optional versions.")
    return cases


def review_inputs(repository, number, workflow_sha, attempt, api):
    require(repository == "tapstate/tapstate" and re.fullmatch(r"[1-9][0-9]*", number),
            "Use a Tapstate pull request number.")
    run = api(f"actions/runs/{attempt['run_id']}/attempts/{attempt['attempt']}")
    require(attempt["attempt"] == run["run_attempt"] == 1 and run["id"] == attempt["run_id"]
            and run["event"] == "workflow_dispatch" and run["head_branch"] == "main"
            and run["path"].partition("@")[0] == WORKFLOW and run["head_sha"] == workflow_sha
            and run["display_title"] == f"Performance review | {repository}#{number}"
            and run["actor"]["login"] == run["triggering_actor"]["login"],
            "Start a new performance review from main.")
    owner = api(f"collaborators/{run['actor']['login']}/permission")
    require(owner["permission"] == "admin" or owner.get("role_name") == "maintain",
            "A repository administrator or maintainer must dispatch the review.")
    for _ in range(10):
        pr = api(f"pulls/{number}")
        require(pr["state"] == "open" and not pr["draft"] and pr["base"]["ref"] == "main"
                and pr["base"]["repo"]["full_name"] == repository,
                "Select a Ready pull request targeting Tapstate main.")
        if pr["mergeable"] is not None:
            break
        time.sleep(2)
    main_sha = api("git/ref/heads/main")["object"]["sha"]
    candidate_sha = pr["merge_commit_sha"]
    head = pr["head"]["sha"]
    require(pr["mergeable"] is True and main_sha == workflow_sha == pr["base"]["sha"],
            "The PR does not have a merge candidate for the current main. Dispatch again after refreshing it.")
    candidate = api(f"git/commits/{baseline.sha(candidate_sha, 40)}")
    require([parent["sha"] for parent in candidate["parents"]] == [main_sha, head],
            "The candidate parents do not match the exact current main and pull request head.")
    issue = api(f"issues/{issue_number(pr.get('body') or '')}")
    cases = resolve_cases(issue, repository, pr["head"]["ref"])
    return dict(schema_version=1, repo=repository, pr=int(number), head=head, main_sha=main_sha,
                candidate_sha=candidate_sha, candidate_tree=candidate["tree"]["sha"], runner_repo=repository,
                workflow_sha=workflow_sha, dependencies={}, **attempt), cases, run


def append_outputs(**outputs):
    with Path(os.environ["GITHUB_OUTPUT"]).open("a", encoding="utf-8") as stream:
        for key, value in outputs.items():
            print(f"{key}={value}", file=stream)


def pin(output, number, baseline_version):
    repository = os.environ["GITHUB_REPOSITORY"]
    attempt = runner.github_attempt()

    def api(suffix):
        return json.loads(subprocess.check_output(["gh", "api", f"repos/{repository}/{suffix}"], text=True))

    identities, cases, run = review_inputs(repository, number, os.environ["GITHUB_SHA"], attempt, api)
    output.mkdir(parents=True)
    receipt = baseline.pin(output, actions_run.RUNNER_PROFILE, baseline_version)
    timing = actions_run.run_timing(run, None)
    runner.write_json(output / "review.json", identities)
    runner.write_json(output / "cases.json", cases)
    runner.write_json(output / "baseline-receipt.json", receipt)
    runner.write_json(output / "run.json", {"github_attempt": attempt, "scope": "ids", "timing": timing,
                                            "baseline_receipt_sha256": catalog.digest(receipt)})
    append_outputs(main=identities["main_sha"], candidate=identities["candidate_sha"],
                   stop_at=timing["measurement_stop_epoch_seconds"])


def plan(inputs, output, candidate):
    identity = catalog.read_json(inputs / "review.json")
    cases = catalog.read_json(inputs / "cases.json")
    run = catalog.read_json(inputs / "run.json")
    budget = actions_run.remaining_seconds(run["timing"], reserve=actions_run.MEASUREMENT_RESERVE_SECONDS)
    # Two consecutive measurements, with time to build both applications and upload evidence.
    per_arm = min((budget - 2 * actions_run.BUILD_RESERVE_SECONDS) // 2, 150 * 60)
    require(per_arm > 0, "Insufficient time to build and measure both application revisions.")
    output.mkdir(parents=True)
    for arm in ARMS:
        (output / arm).mkdir()
        for filename in ("run.json", "baseline-receipt.json", "baseline.json"):
            if (inputs / filename).is_file():
                shutil.copyfile(inputs / filename, output / arm / filename)
    manifest = output / "candidate" / "manifest.json"
    subprocess.run(
        [sys.executable, "-B", str(candidate / "benchmarks/runner.py"), "allocate",
         *actions_run.selection("ids", case_ids=" ".join(cases)),
         "--formal-workloads", str(candidate / "benchmarks/cases/formal-workloads.json"),
         "--estimates", str(candidate / "benchmarks/cases/hosted-runner-estimates.json"),
         "--slots", str(actions_run.DEFAULT_SLOTS), "--environment", actions_run.RUNNER_PROFILE,
         "--deadline-seconds", str(per_arm), "--batch-seconds", str(per_arm),
         "--bind-github-attempt", "--output", str(manifest)], check=True,
    )
    candidate_manifest = catalog.read_json(manifest)
    require(candidate_manifest["identity"]["code_sha"] == identity["candidate_sha"]
            and not candidate_manifest["identity"]["source_dirty"], "The catalog checkout is not the pinned candidate.")
    main_manifest = {**candidate_manifest,
                     "identity": {**candidate_manifest["identity"], "code_sha": identity["main_sha"]}}
    del main_manifest["manifest_sha256"]
    main_manifest["manifest_sha256"] = catalog.digest(main_manifest)
    runner.write_json(output / "main" / "manifest.json", main_manifest)
    append_outputs(batches=json.dumps([batch["index"] for batch in candidate_manifest["batches"]]))


def collect(inputs, manifests, batches, output, artifact_index):
    metadata = catalog.read_json(inputs / "review.json")
    attempt = runner.github_attempt()
    require(all(metadata[key] == value for key, value in attempt.items()), "The plans belong to a different attempt.")
    index_data = actions_report.artifact_details(artifact_index, attempt["run_id"])
    arms = {}
    for arm in ARMS:
        manifest = catalog.read_json(manifests / arm / "manifest.json")
        sha = metadata["main_sha" if arm == "main" else "candidate_sha"]
        require(manifest["identity"]["code_sha"] == sha, "The measured source does not match its pinned SHA.")
        arm_batches = batches / arm
        arm_batches.mkdir(parents=True, exist_ok=True)
        aliases = {}
        for batch in manifest["batches"]:
            index = batch["index"]
            path = batches / f"performance-review-{arm}-{attempt['attempt']}-{index}"
            alias = f"performance-batch-{attempt['attempt']}-{index}"
            if path.is_dir():
                path.rename(arm_batches / alias)
            aliases[alias] = {"name": path.name, **index_data.get(path.name, {})}
        report = actions_report.collect(manifests / arm, arm_batches, attempt, {}, artifact_index=aliases)
        report["artifact_names"] = {index: aliases[name]["name"] for index, name in report["artifact_names"].items()}
        arms[arm] = {"manifest": manifest, "report": report}
    require(arms["main"]["report"]["baseline"] == arms["candidate"]["report"]["baseline"],
            "Both measurements must use the same published baseline receipt.")
    output.mkdir(parents=True)
    runner.write_json(output / "performance-review.json", {**metadata, **arms})
    return int(any(arm["report"]["errors"] or any(row["status"] != "completed"
                   for row in arm["report"]["results"]) for arm in arms.values()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    prepare = commands.add_parser("pin")
    prepare.add_argument("number")
    prepare.add_argument("output", type=Path)
    prepare.add_argument("--baseline-version")
    planner = commands.add_parser("plan")
    for name in ("inputs", "output", "candidate"):
        planner.add_argument(name, type=Path)
    report = commands.add_parser("collect")
    for name in ("inputs", "manifests", "batches", "output"):
        report.add_argument(name, type=Path)
    report.add_argument("--artifact-index", type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.command == "pin":
            pin(args.output, args.number, args.baseline_version)
        elif args.command == "plan":
            plan(args.inputs, args.output, args.candidate)
        else:
            return collect(args.inputs, args.manifests, args.batches, args.output, args.artifact_index)
    except (OSError, ValueError, KeyError, TypeError, subprocess.CalledProcessError) as error:
        print(f"performance-review: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
