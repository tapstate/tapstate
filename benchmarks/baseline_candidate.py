"""Check a Pipeline baseline candidate against accepted main and the public index."""

import argparse
from copy import deepcopy
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import subprocess
import sys
from tempfile import TemporaryDirectory

import baseline
import catalog
import report


INDEX = "baselines/releases.json"
EVIDENCE_MARKER = "Performance main SHA: "


def require(condition, message):
    if not condition:
        raise ValueError(message)


def candidate_version(previous, candidate, measurement, source, *, calibration=None):
    require(candidate["kind"] == "accepted" and candidate["schema_version"] == baseline.SOURCE_SCHEMA
            and candidate["environment"] == previous["environment"] == measurement["environment"]
            and candidate["code_sha"] == source["sha"] == measurement["identity"]["code_sha"]
            and measurement["github_attempt"] == {"run_id": source["run_id"], "attempt": source["attempt"]}
            and measurement["identity"]["source_dirty"] is False and not measurement["errors"],
            "Use the accepted standalone main measurement for this baseline candidate.")
    require(all(candidate[key] == previous[key] for key in ("id", "comparison_rules"))
            and candidate["version"] != previous["version"],
            "Preserve the baseline identity and policies and use a new version.")
    require(candidate["memory_limits"] == memory_limits_for(previous, measurement, source),
            "Changing a memory budget requires an exact approved Snapshot rebind in the source receipt.")
    before, after = previous["cases"], candidate["cases"]
    require(before.keys() <= after.keys(), "Preserve every case from the currently published baseline.")
    changes = {case for case, record in after.items() if record != before.get(case)}
    require(changes and changes == set(source["cases"]) == set(measurement["selected_ids"]),
            "Change only the cases covered by the accepted main measurement.")
    for case_id in sorted(changes):
        check_case(case_id, before.get(case_id), after[case_id], measurement, source)
    require(baseline.valid_cases(candidate, published=True) and baseline.valid_source_memory_limits(candidate), "The candidate is not a readable baseline.")
    check_memory_calibration(candidate, measurement, source, calibration)


def memory_limits_for(previous, measurement, source):
    limits = deepcopy(previous["memory_limits"])
    metric = "snapshot.rss_peak_bytes"
    seen = set()
    for update in source.get("approved_snapshot_memory_limits", []):
        case_id, arm, replacement = update["case_id"], update["arm"], update["budget"]
        key = (case_id, arm)
        budgets = limits.get(case_id, {}).get(arm, {}).get(metric, [])
        require(case_id in source["cases"] and measurement["case_context"].get(case_id, {}).get("phase") == "snapshot"
                and key not in seen and len(budgets) == 1,
                "An approved memory rebind must name one existing budget for a selected Snapshot arm.")
        prior = budgets[0]
        require(replacement["budget_version"] == prior["budget_version"] + 1
                and replacement["conditions"] != prior["conditions"]
                and all(replacement[field] == prior[field]
                        for field in ("scope", "source", "unit", "window_ref")),
                "An approved memory rebind must advance the budget version and retain its metric scope.")
        budgets[0] = replacement
        seen.add(key)
    return limits


def check_memory_calibration(candidate, measurement, source, calibration):
    updates = source.get("approved_snapshot_memory_limits", [])
    if not updates:
        return
    require(calibration and not calibration["errors"] and calibration["identity"] == measurement["identity"]
            and calibration["environment"] == measurement["environment"]
            and calibration["github_attempt"] != measurement["github_attempt"]
            and not calibration.get("workflow", {}).get("cdc_pacing_trace"),
            "Use an independent uninstrumented measurement of the same source to calibrate Snapshot memory.")
    mib = 1024 ** 2
    for update in updates:
        case_id, name, budget = update["case_id"], update["arm"], update["budget"]
        reference = candidate["cases"][case_id]["current"]
        peaks = []
        for run in (measurement, calibration):
            rows = [row for row in run["results"] if row["case_id"] == case_id]
            require(len(rows) == 3 and {row["repeat"] for row in rows} == {1, 2, 3},
                    f"{case_id}/{name}: memory calibration requires three repeats from each run.")
            batch = run["batch_evidence"][str(run["case_context"][case_id]["batch"])]
            for row in rows:
                observed = {**row, "runner": report.runner_identity(row, batch, snapshot=True)}
                arm = report.arms_for(row)[name]
                require(row["status"] == "completed" and not row.get("memory_failures")
                        and report.snapshot_qualified(arm) and report.matches_snapshot_tier(observed, reference),
                        f"{case_id}/{name}: the calibration repeat does not match the qualified Snapshot conditions.")
                samples = [int(value) for metric, value, binding in report.source_metrics(arm)
                           if metric == "snapshot.rss_peak_bytes" and report.metric_binding_matches(budget, binding)]
                require(len(samples) == 1, f"{case_id}/{name}: the calibration repeat lacks matching Snapshot RSS.")
                peaks.extend(samples)
        ceiling = ((max(peaks) * 6 + 5 * mib - 1) // (5 * mib)) * mib
        require(budget["limit"] == ceiling,
                f"{case_id}/{name}: the approved limit must be the qualified peak plus 20 percent, rounded up to MiB.")


def check_case(case_id, previous, case, measurement, source):
    current = case["current"]
    expected = {key: source[key] for key in ("run_id", "attempt")}
    expected.update(code_sha=source["sha"], manifest_sha256=measurement["manifest_sha256"])
    require(all(current["measurement"].get(key) == value for key, value in expected.items()),
            f"{case_id}: the baseline cites a different measurement.")
    if previous and previous["status"] == "completed":
        first = previous["current"] if previous["first"] == "current" else previous["first"]
        require(case["first"] == first, f"{case_id}: preserve the original reference.")
    rows = [row for row in measurement["results"] if row["case_id"] == case_id]
    by_repeat = {row["repeat"]: row for row in rows}
    batches = measurement["batch_evidence"]
    runner = batches[str(measurement["case_context"][case_id]["batch"])]
    snapshot = measurement["case_context"][case_id].get("phase") == "snapshot" and (
        "snapshot_tier" in current["conditions"]["runner"] or "architecture" in runner
    )
    if snapshot:
        require(set(by_repeat) == {1, 2, 3} and "snapshot_tier" in current["conditions"]["runner"],
                f"{case_id}: use three formal repeats with qualified hosted runner evidence.")
    require(rows and len(by_repeat) == len(rows) and all(row["status"] == "completed" and not row.get("memory_failures")
            and row["code_sha"] == source["sha"] and report.matches_reference(
                {**row, "runner": report.runner_identity(row, runner, snapshot=snapshot)}, current, source=True)
            for row in rows), f"{case_id}: the accepted repeats do not match the reference conditions.")
    measured = False
    for name, arm in current["arms"].items():
        if snapshot:
            require(all(report.snapshot_qualified(report.arms_for(row)[name]) for row in rows)
                    and any(group["availability"] == "measured" and len(group["samples"]) == 3
                            for group in arm["metrics"].get("completion_ms", [])),
                    f"{case_id}/{name}: three qualified Snapshot completion samples are required.")
        for metric, groups in arm["metrics"].items():
            for group in groups:
                if group["availability"] != "measured":
                    continue
                measured = True
                eligible = {repeat: value for repeat, row in by_repeat.items()
                            for key, value, binding in report.source_metrics(report.arms_for(row)[name])
                            if key == metric and report.metric_binding_matches(group, binding)}
                provided = {sample["repeat"]: sample["value"] for sample in group["samples"]}
                require(provided == eligible, f"{case_id}: the samples do not match all eligible main repeats.")
    require(measured, f"{case_id}: the case has no eligible measured values.")


def next_index(previous, proposed, version, entry):
    expected = json.loads(json.dumps(previous))
    require(version not in expected["versions"], "The baseline version already exists.")
    expected["versions"][version] = entry
    expected["active"][entry["environment"]] = version
    require(proposed == expected, "The candidate index would change published history or another environment.")


def duplicate_request(pulls, issue, sha):
    found = [pr for pr in pulls if {f"Performance issue: {issue}", f"{EVIDENCE_MARKER}{sha}"}
             <= set((pr.get("body") or "").splitlines())]
    require(len(found) <= 1, "Several baseline PRs already exist for this issue and measured main SHA.")
    return found[0] if found else None


def github(repo, suffix, *, raw=False, pages=False):
    command = ["gh", "api", f"repos/{repo}/{suffix}"]
    if raw:
        command += ["-H", "Accept: application/vnd.github.raw+json"]
    if pages:
        command += ["--paginate", "--slurp"]
    data = subprocess.check_output(command)
    return data if raw else json.loads(data)


def verify(source, body, measurement, *, pr_number=None):
    require(not measurement.get("workflow", {}).get("cdc_pacing_trace"),
            "A source pacing trace is diagnostic and cannot publish a baseline.")
    repo = baseline.REPOSITORY
    sha = baseline.sha(source["sha"], 40)
    issue = source["issue"]
    require(re.fullmatch(r"https://github\.com/tapstate/tapstate/issues/[1-9][0-9]*", issue),
            "Use a Tapstate performance issue URL.")
    require(hashlib.sha256(body).hexdigest() == source["sha256"], "The report digest differs from the accepted source.")
    run = github("tapstate/tapstate", f"actions/runs/{source['run_id']}/attempts/{source['attempt']}")
    require(run["head_branch"] == "main" and run["head_sha"] == sha and run["run_attempt"] == source["attempt"]
            and run["id"] == source["run_id"] and run["event"] == "workflow_dispatch"
            and run["path"].partition("@")[0] == ".github/workflows/pipeline-performance.yml"
            and run["display_title"] == "Pipeline Performance | Manual" and run["conclusion"] == "success",
            "Use a successful standalone Pipeline Performance measurement on main.")

    pulls = github(repo, "pulls?state=all&base=main&per_page=100", pages=True)
    existing = duplicate_request((pr for page in pulls for pr in page), issue, sha)
    if pr_number is None and existing:
        return {"existing_pr": existing["html_url"], "state": existing["state"]}
    if pr_number is not None:
        require(existing and existing["number"] == pr_number and existing["state"] == "open",
                "Use the existing open baseline PR associated with this issue and main SHA.")

    environment = measurement["environment"]
    with TemporaryDirectory(prefix="baseline-review-") as temp:
        path = Path(temp)
        receipt = baseline.pin(path, environment)
        require(receipt["status"] == "available", f"Cannot read the current baseline: {receipt.get('reason')}.")
        require(all(receipt[key] == source["previous"][key] for key in ("version", "baseline_commit", "sha256")),
                "The active baseline changed. Rebuild the proposal on the current release and review it again.")
        previous = catalog.read_json(path / "baseline.json")
    return {"previous": previous, "receipt": receipt, "existing": existing}


def readback(candidate, payload, pr, commit, receipt, cases):
    repo = baseline.REPOSITORY
    version = candidate["version"]
    environment = candidate["environment"]
    require(all(re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*", value) for value in (environment, version)),
            "Invalid baseline environment or version.")
    ref = baseline.sha(pr["head"]["sha"], 40)
    commit = baseline.sha(commit, 40)
    path = PurePosixPath("baselines", environment, version, "baseline.json")
    contents = lambda name, revision: github(repo, f"contents/{name}?ref={revision}", raw=True)
    require(github(repo, f"compare/{commit}...{ref}")["status"] == "ahead",
            "First push the data commit, then add the release index on the same PR.")
    require(contents(path, commit) == contents(path, ref) == payload,
            "The published data commit or current PR has different candidate bytes.")
    prefix = path.parent
    samples = {sample["evidence"] for case in cases
               for arm in candidate["cases"][case]["current"]["arms"].values()
               for groups in arm["metrics"].values() for group in groups
               for sample in group.get("samples", [])}
    require(all(PurePosixPath(evidence).is_relative_to(prefix / "evidence") for evidence in samples),
            "New measurements must cite evidence in the candidate version.")
    for evidence in sorted(samples):
        require(contents(evidence, commit) == contents(evidence, ref),
                "Candidate evidence differs from the verified data commit.")
    expected = {"id": candidate["id"], "environment": environment, "code_sha": candidate["code_sha"],
                "commit": commit, "path": str(path), "sha256": hashlib.sha256(payload).hexdigest()}
    next_index(json.loads(contents(INDEX, receipt["release_record_commit"])), json.loads(contents(INDEX, ref)),
               version, expected)
    require(github(repo, "git/ref/heads/main")["object"]["sha"] == receipt["release_record_commit"]
            and github(repo, f"pulls/{pr['number']}")["head"]["sha"] == ref,
            "The baseline index or PR moved during verification. Retry with current remote state.")
    return expected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="Accepted main source receipt")
    parser.add_argument("report", type=Path, help="Original main Actions report")
    parser.add_argument("candidate", type=Path, help="Complete baseline candidate from the baseline generator")
    parser.add_argument("--pr", type=int)
    parser.add_argument("--data-commit")
    parser.add_argument("--calibration-report", type=Path, help="Independent report for approved Snapshot RSS limits")
    args = parser.parse_args()
    try:
        require(bool(args.pr) == bool(args.data_commit), "Supply the PR number and pushed data commit together.")
        source = catalog.read_json(args.source)
        raw_report = args.report.read_bytes()
        measurement = json.loads(raw_report)
        remote = verify(source, raw_report, measurement, pr_number=args.pr)
        if "existing_pr" in remote:
            print(json.dumps(remote))
            return 0
        payload = args.candidate.read_bytes()
        candidate = json.loads(payload)
        calibration = None
        if source.get("approved_snapshot_memory_limits"):
            require(args.calibration_report, "Supply the accepted Snapshot memory calibration report.")
            calibration_bytes = args.calibration_report.read_bytes()
            receipt = source["snapshot_memory_calibration"]
            require(hashlib.sha256(calibration_bytes).hexdigest() == receipt["sha256"],
                    "The memory calibration report digest differs from its accepted source.")
            calibration = json.loads(calibration_bytes)
            attempt = calibration["github_attempt"]
            require(attempt == {"run_id": receipt["run_id"], "attempt": receipt["attempt"]},
                    "The memory calibration report belongs to a different attempt.")
            run = github("tapstate/tapstate", f"actions/runs/{attempt['run_id']}/attempts/{attempt['attempt']}")
            require(run["head_branch"] == "main" and run["head_sha"] == source["sha"]
                    and run["run_attempt"] == attempt["attempt"] and run["status"] == "completed"
                    and run["conclusion"] == "success" and run["event"] == "workflow_dispatch"
                    and run["path"].partition("@")[0] == ".github/workflows/pipeline-performance.yml",
                    "Use a successful standalone main run for the memory calibration.")
        candidate_version(remote["previous"], candidate, measurement, source, calibration=calibration)
        result = readback(candidate, payload, remote["existing"], args.data_commit, remote["receipt"], source["cases"]) if args.pr else {
            "previous": remote["receipt"], "version": candidate["version"],
            "pr_lines": [f"Performance issue: {source['issue']}", f"{EVIDENCE_MARKER}{source['sha']}"]}
        print(json.dumps(result, sort_keys=True))
    except (OSError, ValueError, KeyError, TypeError, subprocess.CalledProcessError) as error:
        print(f"baseline-candidate: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
