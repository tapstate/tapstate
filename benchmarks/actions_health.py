"""Identify missing, queued and expired scheduled performance runs."""

from datetime import datetime, timedelta
import re

from actions_run import BUDGET_SECONDS, nightly_batch_control, nightly_chain, timestamp


SCHEDULE_HOUR_UTC = 10
# Recent scheduled starts arrived up to 14h36m after the cron slot.
SCHEDULE_GRACE = timedelta(hours=16)
HANDOFF_GRACE = timedelta(minutes=15)


def scheduled_due(now):
    due = now.replace(hour=SCHEDULE_HOUR_UTC, minute=0, second=0, microsecond=0)
    if now < due:
        due -= timedelta(days=1)
    return due


def assess(now, nightly_attempts, performance_runs, reports):
    return select_observation(observations(now, nightly_attempts, performance_runs, reports), {})


def observation_marker(health):
    run = health["performance"]
    return {"due_at": health["due_at"], "status": health["status"],
            "run_id": run["id"] if run else None, "report_available": health["report"] is not None}


def select_observation(observed, settled_slots):
    current, previous, *recovered = observed
    # Older recovered runs share the same budget and evidence checks. A terminal
    # update is surfaced once without making a long-running historical run mask today's status.
    for item in reversed(recovered):
        if (item['status'] != 'report-unreadable'
                and item['performance'] is not None and item['performance']['status'] == 'completed'
                and settled_slots.get(item['due_at']) != observation_marker(item)):
            return item
    if previous["status"] in {"nightly-unreadable", "report-unreadable"}:
        return current
    previous_marker = settled_slots.get(previous["due_at"])
    run = previous["performance"]
    if not run:
        if (previous["status"] in {"missing-handoff", "missing-basic"}
                and previous_marker != observation_marker(previous)):
            return previous
        return current
    if previous["status"] == "performance-running":
        return previous
    if previous["status"] == "performance-queued":
        return previous if current["status"] == "awaiting-nightly" else current
    # Settle an unobserved older result before advancing to a newer slot.
    if previous_marker != observation_marker(previous):
        return previous
    return current


def observations(now, nightly_attempts, performance_runs, reports, basic_runs=None, daily=None):
    due = nightly_chain.daily_due(now) if daily is not None else scheduled_due(now)
    previous = due - timedelta(days=1)
    slots = [due, previous]
    if daily is not None:
        local_due = due.astimezone(nightly_chain.SHANGHAI)
        for day in sorted(daily, reverse=True):
            if day >= nightly_chain.business_date(previous) or not daily[day].get('performance_run_id'):
                continue
            midnight = datetime.fromisoformat(day)
            slots.append(midnight.replace(hour=local_due.hour, minute=local_due.minute,
                                          tzinfo=local_due.tzinfo).astimezone(due.tzinfo))
    return [assess_slot(now, slot, nightly_attempts, performance_runs, reports, basic_runs, daily) for slot in slots]


def assess_slot(now, due, nightly_attempts, performance_runs, reports, basic_runs=None, daily=None):
    nightly = daily.get(nightly_chain.business_date(due)) if daily is not None else None
    grace = timedelta(minutes=30) if daily is not None else SCHEDULE_GRACE
    if nightly is not None and nightly.get("status") == "unknown":
        return outcome(due, "nightly-unreadable")
    if nightly is None:
        # During cutover an existing 18:00 root keeps its original slot and budget.
        legacy_due = (due.astimezone(nightly_chain.SHANGHAI).replace(hour=18, minute=0)
                      .astimezone(due.tzinfo) if daily is not None else due)
        next_slot = legacy_due + timedelta(days=1)
        expected = [
            run for run in nightly_attempts
            if run["event"] == "schedule" and run["run_attempt"] == 1
            and legacy_due <= timestamp(run["created_at"]) < next_slot
            and timestamp(run["created_at"]) <= now
        ]
        nightly = min(expected, key=lambda run: timestamp(run["created_at"]), default=None)
        if nightly is not None:
            due = legacy_due
    if nightly is None:
        return outcome(due, "awaiting-nightly" if now < due + grace else "missing-nightly")
    batch = nightly.get('path', '').split('@', 1)[0] == nightly_batch_control.WORKFLOW
    if batch and nightly['status'] == 'completed-without-basic':
        return outcome(due, 'missing-basic', nightly=nightly)
    if nightly["status"] != "completed":
        return outcome(due, "nightly-running", nightly=nightly)
    if nightly.get('path', '').split('@', 1)[0] == '.github/workflows/nightly-feature-test.yml':
        root = nightly
        expected_title = f"Full Nightly Basic Test @ {root['head_sha']} | Feature {root['id']}/1"
        basics = [run for run in basic_runs or [] if run.get('display_title') == expected_title
                  and run.get('event') == 'workflow_run' and run.get('run_attempt') == 1
                  and run.get('path', '').split('@', 1)[0] == '.github/workflows/nightly-basic-test.yml'
                  and run.get('head_branch') == root.get('head_branch')
                  and (run.get('head_repository') or {}).get('id') == (root.get('head_repository') or {}).get('id')]
        if not basics:
            available_at = timestamp(root['updated_at']) + HANDOFF_GRACE
            return outcome(due, 'awaiting-basic' if now < available_at else 'missing-basic', nightly=root)
        nightly = min(basics, key=lambda run: timestamp(run['created_at']))
        if nightly['status'] != 'completed':
            return outcome(due, 'basic-running', nightly=root)
    title = f"Pipeline Performance | Nightly {nightly['id']}/1"
    if batch:
        matching = [run for run in performance_runs
                    if run.get('event') == 'workflow_dispatch' and run.get('run_attempt') == 1
                    and run.get('display_title') == title
                    and (run.get('actor') or {}).get('login') == 'github-actions[bot]'
                    and nightly.get('performance_run_id') in (None, run['id'])]
    else:
        matching = [run for run in performance_runs
                    if run['event'] == 'workflow_run' and run['run_attempt'] == 1 and run['display_title'] == title]
    if not matching:
        available_at = timestamp(nightly["updated_at"]) + HANDOFF_GRACE
        return outcome(due, "awaiting-handoff" if now < available_at else "missing-handoff", nightly=nightly)
    performance = min(matching, key=lambda run: timestamp(run["created_at"]))
    identity = {"nightly": nightly, "performance": performance}
    if performance["status"] in {"queued", "requested", "waiting", "pending"}:
        return outcome(due, "performance-queued", **identity)
    start = performance.get("run_started_at")
    if not start:
        return outcome(due, "performance-start-unavailable", **identity)
    deadline = workflow_deadline(performance)
    if performance["status"] != "completed":
        return outcome(due, "performance-running" if now < deadline else "performance-expired", **identity)
    report = reports.get(performance["id"])
    if not matching_report(report, performance, nightly):
        report = None
    if timestamp(performance["updated_at"]) > deadline:
        return outcome(due, "performance-expired", report=report, **identity)
    status = "reported" if report is not None else "report-missing"
    return outcome(due, status, report=report, **identity)


def matching_report(report, performance, nightly):
    if not isinstance(report, dict) or report.get("github_attempt") != {"run_id": performance["id"], "attempt": 1}:
        return False
    if (any(not isinstance(report.get(key), dict) for key in (
            "identity", "case_counts", "comparison_counts", "case_context", "case_verdicts"))
            or any(not isinstance(report.get(key), list) for key in ("errors", "results", "selected_ids"))):
        return False
    # A failed preparation can publish a report before it has any workflow inputs.
    workflow = report.get("workflow")
    if not report["identity"] and report["errors"] and not report["selected_ids"]:
        if workflow == {}:
            return True
    elif report["identity"].get("code_sha") != performance["head_sha"]:
        return False
    if not isinstance(workflow, dict):
        return False
    timing = workflow.get("timing")
    upstream = timing.get("nightly") if isinstance(timing, dict) else None
    return (isinstance(upstream, dict)
            and workflow.get("github_attempt") == report["github_attempt"] and workflow.get("scope") == "all"
            and upstream.get("run_id") == nightly["id"] and upstream.get("attempt") == 1)


def workflow_deadline(performance):
    return timestamp(performance["run_started_at"]) + timedelta(seconds=BUDGET_SECONDS)


def outcome(due, status, *, nightly=None, performance=None, report=None):
    return {"due_at": due.isoformat(), "status": status, "nightly": nightly,
            "performance": performance, "report": report}
