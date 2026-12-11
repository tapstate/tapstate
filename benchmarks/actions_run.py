"""Prepare the fixed manifest and clock budget for an Actions benchmark run."""

import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

import baseline
import catalog
import runner


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / '.github/scripts'))
import nightly_chain
import nightly_batch_control


RUNNER_PROFILE = "ubuntu-24.04-x64-op"
BUDGET_SECONDS = 7 * 60 * 60
REPORT_RESERVE_SECONDS = 600
# Reserve ten minutes for health checks and five minutes for cancellation.
CONTROL_RESERVE_SECONDS = REPORT_RESERVE_SECONDS + (10 + 5) * 60
TEARDOWN_RESERVE_SECONDS = 120
MEASUREMENT_RESERVE_SECONDS = CONTROL_RESERVE_SECONDS + TEARDOWN_RESERVE_SECONDS
BUILD_RESERVE_SECONDS = 600
DEFAULT_BATCH_SECONDS = 5 * 60 * 60
DEFAULT_SLOTS = 8
SCHEDULED_PAUSES = Path(__file__).with_name("cases") / "scheduled-pauses.json"


def selection(mode, group="", filters="", case_ids=""):
    parameters = {"group": group.strip(), "filter": filters.strip(), "ids": case_ids.strip()}
    supplied = {key for key, value in parameters.items() if value}
    if mode == "all" and not supplied:
        return []
    if mode not in parameters or supplied != {mode}:
        raise ValueError("Use only the matching input for group, filter or IDs; all takes no input")
    value = parameters[mode]
    if mode == "group":
        return ["--where", f"group={value}"]
    flag = "--where" if mode == "filter" else "--id"
    return [argument for item in re.split(r"[\s,]+", value) for argument in (flag, item)]


def scheduled_selection():
    pauses = catalog.read_json(SCHEDULED_PAUSES)
    if not pauses:
        return [], []
    cases = catalog.build_catalog()["cases"]
    paused = runner.select(cases, list(pauses), [], "all")
    paused_ids = {case["id"] for case in paused}
    selected_refs = [f"{case['id']}@{case['case_version']}" for case in cases if case["id"] not in paused_ids]
    if not selected_refs:
        raise ValueError("The scheduled pause list leaves no cases to run")
    records = [{"id": case["id"], "version": case["case_version"],
                **pauses[f"{case['id']}@{case['case_version']}"]} for case in paused]
    return selection("ids", case_ids=",".join(selected_refs)), records


def eligible_event(event_name, event, attempt, run_id=None):
    if attempt != 1:
        return False
    if event_name == "workflow_dispatch":
        if not (event.get('inputs') or {}).get('daily-batch-run'):
            return True
        return run_id is not None and nightly_batch_control.performance_parent(
            event['repository']['full_name'], event, run_id) is not None
    if event_name != "workflow_run":
        return False
    repository = event.get('repository', {})
    return nightly_chain.performance_root(event, lambda run_id: nightly_chain.api(
        repository['full_name'], f'actions/runs/{run_id}/attempts/1')) is not None


def timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def run_timing(run, upstream):
    started = timestamp(run["run_started_at"])
    created = timestamp(run["created_at"])
    # The Actions timestamps can be recorded in reverse order. Keep the
    # reported start for the deadline and preserve the signed clock difference.
    queue_seconds = (started - created).total_seconds()
    business_time = timestamp(upstream["created_at"]) if upstream else created
    deadline = int(started.timestamp()) + BUDGET_SECONDS
    return {
        "created_at": created.isoformat(),
        "started_at": started.isoformat(),
        "queue_seconds": max(0, queue_seconds),
        "start_minus_creation_seconds": queue_seconds,
        "deadline_epoch_seconds": deadline,
        "measurement_stop_epoch_seconds": deadline - MEASUREMENT_RESERVE_SECONDS,
        "business_date": business_time.astimezone(timezone(timedelta(hours=8))).date().isoformat(),
        "nightly": {"run_id": upstream["id"], "attempt": upstream["run_attempt"],
                    "completed_at": upstream["updated_at"], "url": upstream["html_url"]} if upstream else None,
    }


def remaining_seconds(timing, *, reserve=0):
    return int(timing["deadline_epoch_seconds"] - time.time() - reserve)


def preparation_summary(manifest):
    slots = {
        entry["case"]["id"]: batch["index"]
        for batch in manifest["batches"] for entry in batch["entries"]
    }
    pending = {item["id"]: item["reason"] for item in manifest["unallocated"]}
    estimates = manifest.get("whole_case_estimates_seconds", {})
    lines = [
        "<details><summary>Planned performance cases</summary>",
        "",
        f"Candidate: `{manifest['identity']['code_sha']}` ({manifest['environment']})",
        "",
        "| Case | Profile | Repeats | Paired control | Estimate (s) | Allocation |",
        "|---|---|---:|---|---:|---|",
    ]
    for case in manifest["selected_cases"]:
        case_id = case["id"]
        paired = "Yes" if case["paired_control"] else "-"
        allocation = pending.get(case_id, f"Batch {slots.get(case_id, '-')}")
        lines.append(f"| {case_id}@{case['version']} | {case['profile']} | {case['repeats']} | "
                     f"{paired} | {estimates.get(case_id, '-')} | {allocation} |")
    lines.extend(("", "</details>"))
    return "\n".join(lines) + "\n"


def prepare(args, event_name, event, attempt, run):
    if not eligible_event(event_name, event, attempt["attempt"], run["id"]):
        raise ValueError("This event or attempt cannot start performance work")
    if run["id"] != attempt["run_id"] or run["run_attempt"] != attempt["attempt"]:
        raise ValueError("Workflow metadata belongs to another run attempt")
    upstream = event["workflow_run"] if event_name == "workflow_run" else None
    if upstream is None and (event.get('inputs') or {}).get('daily-batch-run'):
        upstream = nightly_batch_control.performance_parent(event['repository']['full_name'], event, run["id"])
        if upstream is None:
            raise ValueError('Cannot verify the daily Basic dispatch')
    timing = run_timing(run, upstream)
    if upstream is not None and 'daily_slot' in upstream:
        timing['daily_root'] = {'run_id': upstream['id'], 'attempt': 1, 'url': upstream['html_url']}
        timing['business_date'] = upstream['daily_slot']
    if upstream is not None and upstream.get('name') == 'Nightly Basic Test':
        daily_root = nightly_chain.basic_root(upstream, event['repository'], lambda run_id: nightly_chain.api(
            event['repository']['full_name'], f'actions/runs/{run_id}/attempts/1'))
        if daily_root is None:
            raise ValueError('Cannot verify the daily Feature root')
        timing['daily_root'] = {'run_id': daily_root['id'], 'attempt': 1, 'url': daily_root['html_url']}
        timing['business_date'] = (nightly_chain.dispatched_slot(daily_root, event['repository'])
                                   or nightly_chain.business_date(timestamp(daily_root['created_at'])))
    output = args.output
    output.mkdir(parents=True)
    inputs = (event.get("inputs") or {}) if upstream is None else {}
    scope = inputs.get("mode", "all")
    run_record = {"github_attempt": attempt, "scope": scope, "timing": timing}
    if inputs.get("cdc_pacing_trace") in (True, "true"):
        run_record["cdc_pacing_trace"] = True
    runner.write_json(output / "run.json", run_record)
    flags = selection(scope, inputs.get("group", ""), inputs.get("filters", ""), inputs.get("case_ids", ""))
    if upstream is not None:
        flags, paused = scheduled_selection()
        if paused:
            run_record["paused_cases"] = paused
    receipt = baseline.pin(output, RUNNER_PROFILE, inputs.get("baseline_version"))
    runner.write_json(output / "baseline-receipt.json", receipt)
    runner.write_json(output / "run.json", {**run_record, "baseline_receipt_sha256": catalog.digest(receipt)})
    budget = remaining_seconds(timing, reserve=MEASUREMENT_RESERVE_SECONDS)
    if budget <= BUILD_RESERVE_SECONDS:
        raise ValueError("Insufficient workflow time remains to prepare a measurement batch")
    manifest_path = output / "manifest.json"
    result = subprocess.run(
        [sys.executable, "-B", str(Path(runner.__file__)), "allocate", *flags,
         "--formal-workloads", str(args.workloads), "--estimates", str(args.estimates),
         "--environment", RUNNER_PROFILE, "--slots", str(DEFAULT_SLOTS), "--deadline-seconds", str(budget),
         "--batch-seconds", str(DEFAULT_BATCH_SECONDS), "--reserve-seconds", str(BUILD_RESERVE_SECONDS),
         "--bind-github-attempt", "--output", str(manifest_path)],
        check=False,
    )
    if not manifest_path.exists():
        return result.returncode
    manifest = catalog.read_json(manifest_path)
    print("Selected cases:", ", ".join(manifest["selected_ids"]))
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary and manifest.get("scale") == "formal":
        with Path(summary).open("a", encoding="utf-8") as destination:
            destination.write(preparation_summary(manifest))
    if result.returncode:
        return result.returncode
    if manifest.get("scale") != "formal" or any(
        entry.get("scale") != "formal" for batch in manifest["batches"] for entry in batch["entries"]
    ):
        raise ValueError("Actions requires a formal workload manifest")
    with Path(os.environ["GITHUB_OUTPUT"]).open("a", encoding="utf-8") as outputs:
        print("batches=" + json.dumps([batch["index"] for batch in manifest["batches"]]), file=outputs)
        print("measurement_stop=" + str(timing["measurement_stop_epoch_seconds"]), file=outputs)
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workloads", type=Path, required=True)
    parser.add_argument("--estimates", type=Path, required=True)
    parser.add_argument("--run", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        return prepare(args, os.environ["GITHUB_EVENT_NAME"], catalog.read_json(Path(os.environ["GITHUB_EVENT_PATH"])),
                       runner.github_attempt(), catalog.read_json(args.run))
    except (OSError, ValueError, KeyError) as error:
        print(f"pipeline-performance: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
