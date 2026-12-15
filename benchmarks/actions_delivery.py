"""Deliver the result of each scheduled Performance run and reconcile unsent results."""

import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys

import actions_health
import actions_watch
import catalog
from actions_run import nightly_batch_control as control, nightly_chain as chain
import notifications
import runner


REPORT_GRACE = timedelta(minutes=15)


def key(stage, run_id):
    return f"{control.PERFORMANCE_ALERTS}/{stage}/{run_id}/1"


def register(repository, run_id, nightly_id, business_date, sha):
    expected = {"nightly": nightly_id, "date": business_date}, sha
    name = key("registered", run_id)
    saved = control.record(repository, name)
    if saved is None:
        saved = control.publish(repository, name, *expected)
    if saved != expected:
        raise ValueError(f"Performance run {run_id} registration does not match its Nightly")


def run_evidence(repository, repo_meta, run_id, registration):
    source, sha = registration
    run = actions_watch.api(repository, f"runs/{run_id}/attempts/1")
    if (not chain.owned(run, repo_meta, control.PERFORMANCE) or run["id"] != run_id
            or run["head_sha"] != sha
            or run["display_title"] != f"Pipeline Performance | Nightly {source['nightly']}/1"
            or run["event"] not in {"workflow_run", "workflow_dispatch"}):
        raise ValueError(f"Cannot verify registered Performance run {run_id}")
    return run


def make_result(repository, run, source, report, now):
    if report is not None and not actions_health.matching_report(report, run, {"id": source["nightly"]}):
        raise ValueError(f"Cannot verify the report for Performance run {run['id']}")
    health = {"status": "reported" if report is not None else "report-missing",
              "report": report, "performance": run, "due_at": f"{source['date']}T01:06:00+08:00",
              "observed_at": now.isoformat()}
    active, _ = notifications.signals(health, include_legacy_gaps=True)
    details = f"https://github.com/{repository}/actions/runs/{run['id']}/attempts/1"
    return {"card": notifications.card(health, list(active.values()), details)}


def snapshot(repository, repo_meta, run_id, report_path, now):
    registration = control.record(repository, key("registered", run_id))
    if registration is None:
        raise ValueError(f"Performance run {run_id} has no Nightly registration")
    run = run_evidence(repository, repo_meta, run_id, registration)
    source, sha = registration
    result = make_result(repository, run, source, catalog.read_json(report_path), now)
    if control.publish(repository, key("result", run_id), result, sha) != (result, sha):
        raise ValueError(f"Performance run {run_id} already has a different saved result")


def recorded_runs(repository, stage):
    prefix = f"refs/tags/{control.PERFORMANCE_ALERTS}/{stage}/"
    refs = chain.api(repository, f"git/matching-refs/{prefix.removeprefix('refs/')}")
    return {int(match[1]) for ref in refs
            if (match := re.fullmatch(re.escape(prefix) + r"([1-9][0-9]*)/1", ref["ref"]))}


def report_generation_failed(repository, run_id):
    jobs = control.jobs(repository, run_id)
    if not jobs or any(job["status"] != "completed" for job in jobs):
        return False
    return not any(step["name"] == "Upload the report" and step.get("conclusion") == "success"
                   for job in jobs if job["name"] == "report" for step in job.get("steps", []))


def deliver_one(repository, repo_meta, run_id, webhook, now, *, published_report=False):
    if control.record(repository, key("done", run_id)) is not None:
        return "settled"
    registration = control.record(repository, key("registered", run_id))
    if registration is None:
        if published_report:
            raise ValueError(f"Performance run {run_id} has no Nightly registration")
        return "unregistered"
    source, sha = registration
    run = run_evidence(repository, repo_meta, run_id, registration)
    if run["status"] != "completed" and not published_report:
        return "running"

    saved = control.record(repository, key("result", run_id))
    if saved is None:
        if published_report:
            raise ValueError(f"Performance run {run_id} has no saved notification result")
        report, removed = actions_watch.read_scheduled_report(repository, run, False)
        if not report:
            if now < actions_health.timestamp(run["updated_at"]) + REPORT_GRACE:
                return "awaiting-report"
            if not removed and not report_generation_failed(repository, run_id):
                raise ValueError("The uploaded report is unavailable, keeping the run pending")
        result = make_result(repository, run, source, report or None, now)
        saved = control.publish(repository, key("result", run_id), result, sha)

    result, result_sha = saved
    if result_sha != sha:
        raise ValueError("The saved result does not match the registered revision")
    card = result["card"]
    if card is not None:
        actions_watch.post_card(json.dumps(card, ensure_ascii=False).encode(), webhook, lambda _: None)
    receipt = {"status": "accepted" if card is not None else "healthy",
               "result_sha256": catalog.digest(result)}
    if control.publish(repository, key("done", run_id), receipt, sha) != (receipt, sha):
        raise ValueError("The saved receipt does not match this result")
    return receipt["status"]


def reconcile(repository, repo_meta, webhook, now, run_id=None):
    if run_id is None:
        candidates = sorted(recorded_runs(repository, "registered") - recorded_runs(repository, "done"))
    else:
        candidates = [run_id]
    errors = []
    for candidate in candidates:
        try:
            status = deliver_one(repository, repo_meta, candidate, webhook, now)
            print(f"Performance run {candidate}: {status}")
        except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
            print(f"::warning::Performance run {candidate} remains pending: {error}")
            errors.append(candidate)
    if errors:
        raise ValueError("Performance notification pending for " + ", ".join(map(str, errors)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--report", type=Path)
    group.add_argument("--run-id", type=runner.positive)
    group.add_argument("--published-report", action="store_true",
                       help="Deliver this workflow's saved result after its report is uploaded")
    args = parser.parse_args()
    repository = os.environ["GITHUB_REPOSITORY"]
    event = catalog.read_json(Path(os.environ["GITHUB_EVENT_PATH"]))
    now = datetime.now(timezone.utc)
    webhook = os.environ.get("PERFORMANCE_FEISHU_WEBHOOK", "")
    try:
        if args.report is not None:
            snapshot(repository, event["repository"], int(os.environ["GITHUB_RUN_ID"]), args.report, now)
        elif args.published_report:
            run_id = int(os.environ["GITHUB_RUN_ID"])
            status = deliver_one(repository, event["repository"], run_id, webhook, now, published_report=True)
            print(f"Performance run {run_id}: {status}")
        else:
            reconcile(repository, event["repository"], webhook, now, args.run_id)
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
        print(f"pipeline-performance-delivery: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
