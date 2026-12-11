"""Read scheduled performance evidence from GitHub and prepare a notification receipt."""

import argparse
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from io import BytesIO
import json
import os
import re
from pathlib import Path
import subprocess
import sys
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from zipfile import BadZipFile, ZipFile

import actions_health
import catalog
from actions_run import CONTROL_RESERVE_SECONDS, nightly_batch_control
import notifications
import runner


def api(repository, path):
    output = subprocess.check_output(["gh", "api", f"repos/{repository}/actions/{path}"], text=True)
    return json.loads(output)


def workflow_runs(repository, path):
    rows = []
    page = 1
    while True:
        result = api(repository, path + f'&page={page}')['workflow_runs']
        rows.extend(result)
        if len(result) < 100:
            return rows
        page += 1


HEALTH_PATH = ".github/workflows/pipeline-performance-health.yml"
ARTIFACT_LIMIT = 16 * 1024 * 1024
REPORT_NAME = "performance-report-1"
REPORT_MEMBER_LIMIT = 32 * 1024 * 1024
OBSERVATION_ARTIFACT = "performance-health-observation"


def first_attempt(repository, run):
    if run["run_attempt"] == 1:
        return run
    return api(repository, f"runs/{run['id']}/attempts/1")


def attempt_artifact(item, source):
    run = item.get("workflow_run") or {}
    return (not item["expired"] and run.get("id") == source["id"]
            and run.get("head_sha") == source["head_sha"] and source["run_attempt"] == 1
            and source["status"] == "completed"
            and actions_health.timestamp(source["run_started_at"]) <= actions_health.timestamp(item["created_at"])
            <= actions_health.timestamp(source["updated_at"]))


def has_http_status(error, status):
    return (error.stderr or b"").rstrip().endswith(f"(HTTP {status})".encode())


def artifact(repository, source, name, filename):
    available = api(repository, f"runs/{source['id']}/artifacts?name={name}&per_page=20")["artifacts"]
    candidates = [item for item in available if item["name"] == name and attempt_artifact(item, source)]
    if len(candidates) != 1 or candidates[0]["size_in_bytes"] > ARTIFACT_LIMIT:
        return {}
    item = candidates[0]
    path = f"repos/{repository}/actions/artifacts/{item['id']}/zip"
    archive = subprocess.check_output(["gh", "api", path], stderr=subprocess.PIPE, timeout=60)
    if len(archive) > ARTIFACT_LIMIT or item.get("digest") != f"sha256:{sha256(archive).hexdigest()}":
        return {}
    try:
        with ZipFile(BytesIO(archive)) as zipped:
            files = [entry for entry in zipped.infolist() if entry.filename == filename]
            member_limit = REPORT_MEMBER_LIMIT if (name, filename) == (REPORT_NAME, "report.json") else ARTIFACT_LIMIT
            if len(files) != 1 or files[0].file_size > member_limit:
                return {}
            value = json.loads(zipped.read(files[0]))
            return value if isinstance(value, dict) else {}
    except (BadZipFile, ValueError, UnicodeError):
        return {}


def report_removed_after_rerun(repository, run_id):
    artifacts = api(repository, f"runs/{run_id}/artifacts?name={REPORT_NAME}&per_page=20")["artifacts"]
    if any(item["name"] == REPORT_NAME for item in artifacts):
        return False
    jobs = api(repository, f"runs/{run_id}/attempts/1/jobs?per_page=100")["jobs"]
    return any(step["name"] == "Upload the report" and step["conclusion"] == "success"
               for job in jobs if job["name"] == "report" for step in job["steps"])


def read_scheduled_report(repository, source, rerun):
    run_id = source["id"]
    try:
        report = artifact(repository, source, REPORT_NAME, "report.json")
    except subprocess.CalledProcessError as error:
        gone = has_http_status(error, 410)
        if not gone and not has_http_status(error, 404):
            raise
        # The archive can disappear after both the run and artifact inventories were read.
        rerun = rerun or api(repository, f"runs/{run_id}")["run_attempt"] > 1
        if rerun and report_removed_after_rerun(repository, run_id):
            return {}, True
        if gone:
            return {}, False
        raise
    if report:
        return report, False
    rerun = rerun or api(repository, f"runs/{run_id}")["run_attempt"] > 1
    return report, rerun and report_removed_after_rerun(repository, run_id)


def trusted_artifacts(repository, branch, name):
    artifacts = api(repository, f"artifacts?name={name}&per_page=50")["artifacts"]
    candidates = sorted(artifacts, key=artifact_order, reverse=True)
    for candidate in candidates:
        reference = candidate.get("workflow_run")
        if not reference or candidate["expired"] or reference["head_branch"] != branch:
            continue
        source = first_attempt(repository, api(repository, f"runs/{reference['id']}"))
        if source["event"] == "schedule" and source["path"] == HEALTH_PATH and attempt_artifact(candidate, source):
            yield candidate, source


def latest_artifact(repository, branch, name):
    return next(trusted_artifacts(repository, branch, name), None)


def artifact_order(item):
    return item["created_at"], item["id"]


PER_RUN_SIGNALS = {"comparison", "execution", "comparison-gap", "pressure-regression"}


def latest_state(repository, branch, now):
    committed = latest_artifact(repository, branch, "performance-notification-state")
    state = {"updated_at": (now - timedelta(days=1)).isoformat(), "active": {}}
    if committed:
        _, source = committed
        state = artifact(repository, source, "performance-notification-state", "state.json")
        if not state:
            raise ValueError(f"Notification state from run {source['id']} could not be read")
    intent = latest_artifact(repository, branch, "performance-notification-intent")
    if not intent or (committed and artifact_order(intent[0]) < artifact_order(committed[0])):
        return state
    _, source = intent
    proposed = artifact(repository, source, "performance-notification-intent", "next-state.json")
    receipt = artifact(repository, source, "performance-notification-receipt", "delivery.json")
    if not proposed or not isinstance(proposed.get("active"), dict):
        raise ValueError(f"Notification intent from run {source['id']} could not be read")
    status = receipt.get("status") if receipt.get("intent_sha256") == catalog.digest(proposed) else None
    if status == "accepted":
        return state_from_intent(proposed)
    # The previous accepted receipt may have survived without its state artifact.
    state = proposed.get("previous", state)
    pending = dict(state.get("pending", proposed.get("pending", {})))
    if status != "rejected":
        prior_slots = settled_markers(state)
        changed_runs = {marker["run_id"] for slot, marker in settled_markers(proposed).items()
                        if marker != prior_slots.get(slot) and type(marker.get("run_id")) is int}
        # Older intents identified their run through a single changed observation marker.
        run_id = next(iter(changed_runs)) if len(changed_runs) == 1 else None
        before, after = state["active"], proposed["active"]
        for key in before.keys() | after.keys():
            if before.get(key) != after.get(key):
                signal = after.get(key)
                if (run_id is not None and isinstance(signal, dict) and "run_id" not in signal
                        and signal.get("kind") in PER_RUN_SIGNALS):
                    signal = {**signal, "run_id": run_id}
                pending[key] = signal
    return {**state, "pending": pending}


def settled_markers(state):
    legacy = state.get("observation", {})
    return state.get("settled_slots", {legacy["due_at"]: legacy} if legacy.get("due_at") else {})


def state_from_intent(proposed):
    return {key: value for key, value in proposed.items() if key != "previous"}


def previous_budget_cancellations(repository, branch, observations, now):
    tracked = set()
    for observation in observations:
        run = observation["performance"]
        if not run or not run.get("run_started_at"):
            continue
        deadline = actions_health.workflow_deadline(run)
        if run.get("conclusion") == "cancelled" or (
                run["status"] != "completed" and now >= deadline - timedelta(seconds=CONTROL_RESERVE_SECONDS)):
            tracked.add(str(run["id"]))
    if not tracked:
        return {}
    receipts = {}
    for _, source in trusted_artifacts(repository, branch, OBSERVATION_ARTIFACT):
        saved = artifact(repository, source, OBSERVATION_ARTIFACT, "health.json")
        if not saved:
            raise ValueError(f"Health observation from run {source['id']} could not be read")
        for run_id, receipt in saved.get("budget_cancellations", {}).items():
            if run_id in tracked and receipt.get("run_attempt") == 1:
                receipts.setdefault(run_id, receipt)
        if not saved.get("cancellation_history_error") or tracked <= receipts.keys():
            break
    return receipts


def reconcile_pending(previous, active, healthy):
    confirmed = dict(previous["active"])
    pending = {}
    for key, attempted in previous.get("pending", {}).items():
        if attempted is None or attempted == "recovery":
            if key in healthy or key in active:
                # The previous proposal observed recovery. End that incident without resending its card.
                confirmed.pop(key, None)
            else:
                pending[key] = attempted
        elif key not in healthy or key in active:
            pending[key] = attempted
    return confirmed, pending


def stop_expiring_run(repository, performance, now):
    deadline = actions_health.workflow_deadline(performance)
    if now < deadline - timedelta(seconds=CONTROL_RESERVE_SECONDS):
        return
    run_id = performance["id"]
    if now < deadline:
        jobs = api(repository, f"runs/{run_id}/attempts/1/jobs?per_page=100")["jobs"]
        unfinished = any(job["status"] != "completed" and
                         (job["name"] in {"prepare", "Prepare Maven dependencies"} or job["name"].startswith("measure ("))
                         for job in jobs)
        if not unfinished:
            return
    live = api(repository, f"runs/{run_id}")
    if live["run_attempt"] != 1 or live["status"] == "completed":
        return
    try:
        subprocess.run(["gh", "api", "--method", "POST", f"repos/{repository}/actions/runs/{run_id}/cancel"],
                       check=True, stderr=subprocess.PIPE, timeout=30)
    except subprocess.CalledProcessError as error:
        if not has_http_status(error, 409):
            raise
        latest = api(repository, f"runs/{run_id}")
        if latest["run_attempt"] == 1 and latest["status"] != "completed":
            raise ValueError("GitHub returned HTTP 409 and the first attempt is still active") from None
        return None
    return {"run_attempt": 1, "requested_at": now.isoformat(), "deadline_at": deadline.isoformat()}


def daily_roots(repository, branch, now):
    chain = actions_health.nightly_chain
    due = chain.daily_due(now)
    roots = {}
    repo_meta = catalog.read_json(Path(os.environ['GITHUB_EVENT_PATH']))['repository']
    for day in (due, due - timedelta(days=1)):
        slot = chain.business_date(day)
        try:
            batch = nightly_batch_control.track_batch(repository, repo_meta, slot)
            if batch is not None:
                roots[slot] = batch
                continue
            owner = chain.daily_claim(repository, slot)
            if owner is None:
                continue
            run = api(repository, f"runs/{owner[0]}/attempts/1")
            run_repo = run.get("repository") or {}
            identity = {"id": run_repo.get("id"), "default_branch": repo_meta["default_branch"]}
            if (run_repo.get("full_name") != repository or chain.dispatched_slot(run, identity) != slot
                    or (run["id"], run["head_sha"]) != owner):
                raise ValueError(f"Cannot verify the Nightly root for {slot}")
            roots[slot] = run
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            reason = f'{type(error).__name__}: {error}'
            print(f"::warning::Nightly root {slot} could not be verified: {reason}")
            roots[slot] = {'status': 'unknown', 'lookup_error': reason}
    return roots


def recovered_daily_roots(repository, repo_meta, now, performance_runs, recent_roots=()):
    control = nightly_batch_control
    chain = actions_health.nightly_chain
    recent_due = chain.business_date(chain.daily_due(now) - timedelta(days=1))
    roots = {}
    recent_ids = {run['id'] for run in recent_roots if run.get('id') is not None}
    for performance in performance_runs:
        if (performance.get('event') != 'workflow_dispatch'
                or (performance.get('actor') or {}).get('login') != 'github-actions[bot]'
                or not chain.owned(performance, repo_meta, control.PERFORMANCE)):
            continue
        title = re.fullmatch(r'Pipeline Performance \| Nightly ([1-9][0-9]*)/1',
                             performance.get('display_title', ''))
        if title is None or int(title[1]) in recent_ids:
            continue
        try:
            nightly = control.basic_terminal(repository, repo_meta, int(title[1]))
            if nightly is None or nightly['daily_slot'] >= recent_due:
                continue
            slot = nightly['daily_slot']
            identity = {'run': performance['id'], 'basic': nightly['id']}, nightly['tested_sha']
            if control.latest_performance_claim(repository, slot)[1] == identity:
                roots[slot] = {**nightly, 'status': 'completed', 'performance_run_id': performance['id']}
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            print(f"::warning::Recovered Performance run {performance['id']} deferred: {type(error).__name__}")
    return roots


def prepare(output, repository, branch, *, now=None, managed=False):
    now = now or datetime.now(timezone.utc)
    recent = (now - timedelta(days=2)).date().isoformat()
    daily = daily_roots(repository, branch, now) if managed else None
    nightlies = workflow_runs(repository, f"workflows/nightly-test.yml/runs?branch={branch}&event=schedule"
                                f"&created=%3E%3D{recent}&per_page=100")
    nightlies += workflow_runs(repository, f"workflows/nightly-feature-test.yml/runs?branch={branch}&event=schedule"
                                 f"&created=%3E%3D{recent}&per_page=100")
    basics = workflow_runs(repository, f"workflows/nightly-basic-test.yml/runs?branch={branch}&event=workflow_run"
                            f"&created=%3E%3D{recent}&per_page=100")
    basics = [first_attempt(repository, run) for run in basics]
    runs = workflow_runs(repository, f"workflows/pipeline-performance.yml/runs?branch={branch}&event=workflow_run"
                            f"&created=%3E%3D{recent}&per_page=100")
    if managed:
        runs += workflow_runs(repository, f"workflows/pipeline-performance.yml/runs?branch={branch}&event=workflow_dispatch"
                              f"&created=%3E%3D{recent}&per_page=100")
    nightlies = [first_attempt(repository, run) for run in nightlies]
    # The attempt's original status and timestamps survive later reruns of the workflow.
    rerun_ids = {run["id"] for run in runs if run["run_attempt"] > 1}
    candidates = [first_attempt(repository, run) for run in runs]
    if daily is not None:
        repo_meta = catalog.read_json(Path(os.environ['GITHUB_EVENT_PATH']))['repository']
        daily.update(recovered_daily_roots(repository, repo_meta, now, candidates, daily.values()))
    observed = actions_health.observations(now, nightlies, candidates, {}, basics, daily)
    cancellations = {}
    output.mkdir(parents=True)
    check = {"budget_cancellations": cancellations, "cancellation_errors": [], "report_errors": [],
             "root_errors": [{"slot": slot, "reason": root["lookup_error"]}
                             for slot, root in (daily or {}).items() if root.get("status") == "unknown"]}
    for observation in observed:
        run = observation["performance"]
        if observation["status"] in {"performance-running", "performance-expired"} and run["status"] != "completed":
            try:
                receipt = stop_expiring_run(repository, run, now)
                if receipt:
                    cancellations.setdefault(str(run["id"]), receipt)
            except (OSError, subprocess.SubprocessError, ValueError) as error:
                reason = str(error)
                check["cancellation_errors"].append({"run_id": run["id"], "reason": reason})
                print(f"::warning::Cancellation for performance run {run['id']}: {reason}", file=sys.stderr)
    try:
        # History supplements current evidence and never precedes deadline enforcement.
        cancellations.update(previous_budget_cancellations(repository, branch, observed, now))
    except (OSError, subprocess.SubprocessError, ValueError) as error:
        check["cancellation_history_error"] = str(error)
    reports, removed_reports, unreadable_reports = {}, set(), set()
    for observation in observed:
        performance = observation["performance"]
        if observation["status"] not in {"report-missing", "performance-expired"} or performance["status"] != "completed":
            continue
        run_id = performance["id"]
        try:
            reports[run_id], removed = read_scheduled_report(repository, performance, run_id in rerun_ids)
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            check["report_errors"].append({"run_id": run_id, "reason": str(error)})
            unreadable_reports.add(run_id)
            print(f"::warning::Performance report {run_id} could not be read: {type(error).__name__}")
            continue
        if removed:
            removed_reports.add(run_id)

    observed = actions_health.observations(now, nightlies, candidates, reports, basics, daily)
    for observation in observed:
        run = observation["performance"]
        if run is not None and run["id"] in unreadable_reports:
            observation["status"] = "report-unreadable"
        elif run is not None and reports.get(run["id"]) and observation["report"] is None:
            observation["status"] = "report-unreadable"
            check["report_errors"].append({"run_id": run["id"], "reason": "Report evidence could not be verified"})
        elif observation["status"] != "report-missing":
            continue
        elif run["id"] in removed_reports:
            observation["status"] = "report-removed-after-rerun"
        elif run.get("conclusion") == "cancelled" and str(run["id"]) in cancellations:
            observation["status"] = "performance-budget-cancelled"
    check["observations"] = [observe_run(item, now) for item in observed]
    runner.write_json(output / "health.json", check)

    previous = latest_state(repository, branch, now)
    prior_slots = settled_markers(previous)
    observed_slots = {item["due_at"] for item in observed}
    candidate_ids = {run["id"] for run in candidates}
    slots = {due_at: marker for due_at, marker in prior_slots.items()
             if due_at in observed_slots or marker.get("run_id") in candidate_ids}
    health = actions_health.select_observation(observed, slots)
    performance = health["performance"]
    health["observed_at"] = now.isoformat()
    slot = health["due_at"]
    marker = actions_health.observation_marker(health)
    registered = (managed and performance is not None and nightly_batch_control.record(
        repository, f"{nightly_batch_control.PERFORMANCE_ALERTS}/registered/{performance['id']}/1") is not None)
    if registered or slots.get(slot) == marker:
        active, healthy = {}, set()
    else:
        active, healthy = notifications.signals(health)
        # A late report can add alerts, but it cannot prove recovery from a newer observation.
        if any(other > slot for other in slots):
            healthy = set()
    report = health.get("report") or {}
    per_run = (PER_RUN_SIGNALS
               if "snapshot_coverage" in report or "cdc_coverage" in report else set())
    for signal in active.values():
        if signal["kind"] in per_run:
            signal["run_id"] = performance["id"]
    confirmed, pending = reconcile_pending(previous, active, healthy)
    # An ambiguous card suppresses repeat delivery of its signal, but a material escalation can proceed.
    eligible = {key: signal for key, signal in active.items()
                if key not in pending or (isinstance(pending[key], dict)
                    and (notifications.escalated(pending[key], signal)
                         or (signal["kind"] in per_run and "run_id" in pending[key]
                             and pending[key]["run_id"] != signal["run_id"])))}
    notices, next_state = notifications.changes(confirmed, eligible, healthy - pending.keys())
    if per_run:
        # Preserve the attempt identity even when an active incident recurs in a new run.
        run_notices = {key: signal for key, signal in eligible.items() if signal["kind"] in per_run}
        notices = [item for item in notices if item.get("recovered") or item["kind"] not in per_run]
        notices.extend(run_notices.values())
        next_state.update(run_notices)

    runner.write_json(output / "health.json", {**check, **observe_run(health, now), "pending_delivery": pending})
    settled = (health["status"] in {"reported", "report-removed-after-rerun"}
               or health["status"] in notifications.WORKFLOW_ANOMALIES)
    if settled:
        slots[slot] = marker
    state = {"updated_at": now.isoformat(), "active": next_state, "settled_slots": slots, "pending": pending}
    if notices:
        target = performance or health["nightly"]
        details = (f"https://github.com/{repository}/actions/runs/{target['id']}/attempts/1" if target
                   else f"https://github.com/{repository}/actions/workflows/pipeline-performance.yml")
        runner.write_json(output / "card.json", notifications.card(health, notices, details))
        base = {**previous, "active": confirmed, "pending": pending}
        accepted_pending = {key: attempted for key, attempted in pending.items()
                            if next_state.get(key) == confirmed.get(key)}
        runner.write_json(output / "next-state.json", {**state, "pending": accepted_pending, "previous": base})
    elif (slots != prior_slots or pending != previous.get("pending", {})
          or now - actions_health.timestamp(previous["updated_at"]) >= timedelta(days=1)):
        runner.write_json(output / "state.json", state)


def observe_run(health, now):
    performance = health["performance"]
    expired = False
    if performance and performance.get("run_started_at") and health["status"] != "performance-queued":
        end = actions_health.timestamp(performance["updated_at"]) if performance["status"] == "completed" else now
        expired = end > actions_health.workflow_deadline(performance)
    return {
        "status": health["status"], "due_at": health["due_at"],
        "nightly_run_id": health["nightly"]["id"] if health["nightly"] else None,
        "performance_run_id": performance["id"] if performance else None,
        "performance_deadline_exceeded": expired,
        "queue_seconds": (now - actions_health.timestamp(performance["created_at"])).total_seconds()
        if health["status"] == "performance-queued" else None,
    }


def test_report(repository, run_id):
    run = api(repository, f"runs/{run_id}/attempts/1")
    identity = {"run_id": run_id, "attempt": 1}
    if (run["id"], run["run_attempt"], run["path"], run["status"]) != (
            run_id, 1, ".github/workflows/pipeline-performance.yml", "completed"):
        raise ValueError("Select a completed Pipeline Performance first attempt")
    report = artifact(repository, run, REPORT_NAME, "report.json")
    if (not report or report.get("github_attempt") != identity
            or report.get("identity", {}).get("code_sha") != run["head_sha"]):
        raise ValueError("The selected attempt has no verified performance report")
    return {
        "status": "reported", "report": report, "performance": run, "nightly": None,
        "due_at": run["created_at"], "manual_test": True,
    }


def prepare_test(output, repository, run_id, previous_id):
    current = test_report(repository, run_id)
    previous = {}
    if previous_id is not None:
        earlier = test_report(repository, previous_id)
        if actions_health.timestamp(earlier["due_at"]) >= actions_health.timestamp(current["due_at"]):
            raise ValueError("The comparison report must come from an earlier run")
        previous, _ = notifications.signals(earlier, include_legacy_gaps=True)
    active, healthy = notifications.signals(current, include_legacy_gaps=True)
    notices, _ = notifications.changes(previous, active, healthy)
    details = f"https://github.com/{repository}/actions/runs/{run_id}/attempts/1"
    card = notifications.card(current, notices, details)
    output.mkdir(parents=True, exist_ok=True)
    runner.write_json(output / "card.json", card)
    runner.write_json(output / "next-state.json", {
        "report": current["report"]["github_attempt"],
        "report_sha256": catalog.digest(current["report"]),
        "previous_report_run_id": previous_id,
        "card_sha256": catalog.digest(card),
    })


def post_card(card, webhook, save_receipt):
    if not webhook.startswith("https://"):
        save_receipt("rejected")
        raise ValueError("Configure the scheduled Feishu webhook")
    request = Request(webhook, card, {"Content-Type": "application/json"}, method="POST")
    try:
        with urlopen(request, timeout=15) as response:
            receipt = json.loads(response.read(4096))
    except HTTPError as error:
        error.close()
        if error.code == 429:
            save_receipt("rejected")
            raise ValueError("Feishu rate limit rejected the notification") from None
        save_receipt("unknown")
        raise ValueError("Feishu receipt unavailable") from None
    except (OSError, ValueError):
        save_receipt("unknown")
        raise ValueError("Feishu receipt unavailable") from None
    code = receipt.get("code", receipt.get("StatusCode")) if isinstance(receipt, dict) else None
    if type(code) is not int:
        save_receipt("unknown")
        raise ValueError("Feishu receipt did not confirm a delivery result")
    if code != 0:
        save_receipt("rejected")
        raise ValueError("Feishu did not accept the notification")
    save_receipt("accepted")


def send(output, webhook):
    card = output / "card.json"
    if not card.exists():
        return
    proposed = catalog.read_json(output / "next-state.json")
    intent_sha = catalog.digest(proposed)

    def save_receipt(status):
        runner.write_json(output / "delivery.json", {"status": status, "intent_sha256": intent_sha})

    post_card(card.read_bytes(), webhook, save_receipt)
    committed = output / "accepted-state.json"
    runner.write_json(committed, state_from_intent(proposed))
    committed.replace(output / "state.json")
    (output / "next-state.json").unlink()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("prepare", "prepare-test", "send"))
    parser.add_argument("output", type=Path)
    parser.add_argument("--report-run-id", type=runner.positive)
    parser.add_argument("--previous-report-run-id", type=runner.positive)
    args = parser.parse_args()
    try:
        if args.command == "prepare":
            prepare(args.output, os.environ["GITHUB_REPOSITORY"], os.environ["GITHUB_REF_NAME"], managed=True)
        elif args.command == "prepare-test":
            if args.report_run_id is None:
                parser.error("prepare-test requires --report-run-id")
            prepare_test(args.output, os.environ["GITHUB_REPOSITORY"], args.report_run_id, args.previous_report_run_id)
        else:
            send(args.output, os.environ.get("PERFORMANCE_FEISHU_WEBHOOK", ""))
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
        print(f"pipeline-performance-health: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
