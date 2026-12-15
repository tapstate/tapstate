#!/usr/bin/env python3
"""Execute frozen product checks on the protected environment host."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, time, timedelta, timezone
import hashlib
import json
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

from full_cdc import private_input
from plan import CATALOG_PATH, ContractError, read_json, require, write_json
from request import CONFIG_PATH, RUNNER_CLOUD, admit, validate_request
from scenario_errors import Blocked, Failed
from store import Store

SHANGHAI = timezone(timedelta(hours=8))
PROFILE_ERRORS = (Blocked, KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError)
ADMISSION_REASONS = {
    "environment_unavailable", "installed_identity_mismatch", "wrong_deployment_environment",
    "deployment_replaced", "expected_version_mismatch", "missing_deployment_component",
}


def inspect_installation(command):
    require(isinstance(command, list) and bool(command) and
            all(isinstance(arg, str) and "\0" not in arg for arg in command) and
            Path(command[0]).is_absolute(), "invalid_installation_observer")
    readback = subprocess.run(command, check=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                              timeout=30)
    require(len(readback.stdout) <= 16384, "invalid_installation_readback")
    return json.loads(readback.stdout)


def scenario_drivers():
    from full_cdc import execute as run_cdc

    drivers = {"pipeline.full-cdc": run_cdc}
    try:
        from web_delivery import execute as run_browser
    except ModuleNotFoundError as exc:
        if exc.name != "web_delivery":
            raise
    else:
        drivers["pipeline.web-delivery"] = run_browser
    try:
        from target_protection import execute as run_protection
    except ModuleNotFoundError as exc:
        if exc.name != "target_protection":
            raise
    else:
        drivers["pipeline.target-protection"] = run_protection
    return drivers


def instance_result(instance, status, reason, **proof):
    return {
        "instance_id": instance["instance_id"],
        "scenario": instance["scenario"],
        "profile": instance["profile"],
        "environment": instance["environment"],
        "status": status,
        "reason": reason,
        **proof,
    }


def journal_digest(journal, lease, terminal_stage):
    data = journal.read_bytes()
    events = [json.loads(line) for line in data.splitlines()]
    require(len(events) >= 2 and events[0]["stage"] == "registered" and
            events[-1]["stage"] == terminal_stage and
            all(events[0].get(key) == value for key, value in lease.items()), "test_journal_identity_mismatch")
    return hashlib.sha256(data).hexdigest()


def execute_instance(store, token, plan, instance, target, published, directory, driver, observe):
    identity = instance["instance_id"]
    environment = instance["environment"]
    if driver is None:
        return instance_result(instance, "blocked", "scenario_unavailable"), False
    try:
        config = target["instance_profiles"].get(identity, target["profile"]) if "instance_profiles" in target else target["profile"]
        profile = Path(config)
        require(profile.is_absolute(), "invalid_scenario_profile")
        if instance["profile"] == "cloud":
            local_fixture = "local_fixture" in private_input(profile)
            require(local_fixture == (environment == RUNNER_CLOUD), "cloud_fixture_scope_mismatch")
        before = admit(plan, identity, published, observe(target["observer"]))
    except ContractError as exc:
        reason = str(exc) if str(exc) in ADMISSION_REASONS else "deployment_admission_failed"
        return instance_result(instance, "blocked", reason), False
    except PROFILE_ERRORS:
        return instance_result(instance, "blocked", "environment_observer_unavailable"), False

    namespace = "e2e_" + uuid4().hex
    lease = {
        "instance_id": identity, "request_key": plan["request_key"], "plan_sha256": plan["plan_sha256"],
        "deployment_sha256": before["deployment_sha256"], "namespace": namespace,
    }
    attempt = directory / namespace
    attempt.mkdir(mode=0o700)
    lease_path = attempt / "lease.json"
    fd = lease_path.open("x", encoding="utf-8")
    with fd:
        lease_path.chmod(0o600)
        json.dump(lease, fd)
    journal = attempt / "observations.ndjson"
    write_json(attempt / "admission.json", before)
    # Private write-ahead evidence survives command loss even if the driver never opens its journal.
    write_json(attempt / "operation.json", {"token": token, **lease})
    status = "passed"
    try:
        require(driver(profile, lease_path, journal, edition=instance["profile"]) == identity,
                "scenario_instance_mismatch")
    except Failed:
        status = "failed"
    except Exception:
        return instance_result(instance, "missing_evidence", "scenario_interrupted"), True

    try:
        after = admit(plan, identity, published, observe(target["observer"]))
        require(after == before, "deployment_changed_during_scenario")
        terminal = "completed" if status == "passed" else "interrupted"
        evidence = journal_digest(journal, lease, terminal)
    except (ContractError, IndexError, KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError):
        return instance_result(instance, "missing_evidence", "execution_identity_or_evidence_unverified"), True
    proof = {key: value for key, value in before.items() if key not in ("instance_id", "environment", "plan_sha256")}
    return instance_result(
        instance, status, "verified" if status == "passed" else "assertion_failed",
        evidence_sha256=evidence, **proof,
    ), status == "failed"


def run_environment(store, plan, environment, target, evidence_root, drivers, observe):
    try:
        token = store.begin(environment, plan["request_key"], "test")
    except ContractError as exc:
        if str(exc) != "environment_leased":
            raise
        return
    if token is None:
        return
    retain = True
    try:
        published = store.deployment(environment)
        instances = [instance for instance in plan["instances"] if instance["environment"] == environment]
        hold = False
        for instance in instances:
            if hold:
                result = instance_result(instance, "blocked", "first_failure_retained")
            elif target is None or published is None:
                result = instance_result(instance, "blocked", "environment_unavailable")
            else:
                result, hold = execute_instance(
                    store, token, plan, instance, target, published, evidence_root,
                    drivers.get(instance["scenario"]), observe,
                )
            store.record(environment, token, result)
        retain = hold
    finally:
        store.finish(environment, token, retain=retain)


def run(store, plan, config, evidence_root, *, drivers=None, observe=inspect_installation, now=None,
        runner_cloud=False):
    """Run each selected environment once using the immutable first request."""
    catalog, registry = read_json(CATALOG_PATH), read_json(CONFIG_PATH)
    validate_request(plan, catalog, registry)
    require(config["driver_sha"] == plan["driver_sha"], "wrong_executor_driver")
    first = store.freeze(plan)
    if first != plan:
        validate_request(first, catalog, registry)
        require(config["driver_sha"] == first["driver_sha"], "wrong_executor_driver")
        plan = first
    if plan["trigger"] == "daily":
        deadline = datetime.combine(date.fromisoformat(plan["day"]) + timedelta(days=1), time(1, 6), SHANGHAI)
        require((now or datetime.now(timezone.utc)) < deadline, "daily_request_expired")
    environments = [name for name in plan["environments"] if (name == RUNNER_CLOUD) == runner_cloud]
    require(environments, "no_executor_targets")
    drivers = scenario_drivers() if drivers is None else drivers
    targets = config["environments"]
    with ThreadPoolExecutor(max_workers=len(environments)) as pool:
        futures = [
            pool.submit(run_environment, store, plan, environment, targets.get(environment), evidence_root, drivers, observe)
            for environment in environments
        ]
        for future in futures:
            future.result()
    return report(store, plan, complete=False, environments=environments if runner_cloud else None)


def report(store, plan, complete, environments=None):
    rows = store.results(plan["request_key"])
    planned = plan["instances"]
    require(rows.keys() <= {instance["instance_id"] for instance in planned}, "unplanned_result")
    if environments is not None:
        planned = [instance for instance in planned if instance["environment"] in environments]
    results = [
        rows.get(instance["instance_id"]) or instance_result(
            instance, "missing_result" if complete else "awaiting_execution", "no_result",
        )
        for instance in planned
    ]
    counts = {}
    for row in results:
        status = row["status"]
        counts[status] = counts.get(status, 0) + 1
    return {
        "request_key": plan["request_key"], "plan_sha256": plan["plan_sha256"], "trigger": plan["trigger"],
        "driver_sha": plan["driver_sha"], "test_config": plan["test_config"],
        "main_sha": plan["main_sha"], "expected_version": plan["expected_version"],
        "selected": len(results), "counts": counts, "results": results,
        "passed": counts.get("passed") == len(results),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--store", required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    execute = commands.add_parser("run")
    execute.add_argument("--plan", required=True)
    execute.add_argument("--config", required=True)
    execute.add_argument("--evidence-dir", type=Path, required=True)
    query = commands.add_parser("report")
    query.add_argument("--plan", required=True)
    query.add_argument("--complete", action="store_true")
    inspect = commands.add_parser("holder", help="read protected current ownership")
    inspect.add_argument("--environment", required=True)
    recover = commands.add_parser("recover", help="record a stopped holder and retain its resources")
    recover.add_argument("--environment", required=True)
    recover.add_argument("--token", required=True)
    recover.add_argument("--request-key", required=True)
    recover.add_argument("--receipt-sha256", required=True)
    release = commands.add_parser("dispose")
    release.add_argument("--environment", required=True)
    release.add_argument("--token", required=True)
    release.add_argument("--receipt-sha256", required=True)
    args = parser.parse_args()
    try:
        store = Store(args.store)
        if args.command == "holder":
            print(json.dumps(store.holder(args.environment), indent=2, ensure_ascii=True))
            return 0
        if args.command == "recover":
            store.recover(args.environment, args.token, args.request_key, args.receipt_sha256)
            return 0
        if args.command == "dispose":
            store.disposition(args.environment, args.token, args.receipt_sha256)
            return 0
        plan = read_json(args.plan)
        if args.command == "run":
            root = args.evidence_dir.absolute()
            require(root.is_dir() and not root.is_symlink() and root.stat().st_uid == Path(args.store).stat().st_uid and
                    not root.stat().st_mode & 0o077, "unsafe_execution_evidence_directory")
            result = run(store, plan, private_input(args.config), root)
        else:
            validate_request(plan, read_json(CATALOG_PATH), read_json(CONFIG_PATH))
            result = report(store, store.request(plan["request_key"]) or plan, args.complete)
        print(json.dumps(result, indent=2, ensure_ascii=True))
    except ContractError as exc:
        print(f"Product E2E executor: {exc}", file=sys.stderr)
        return 2
    except (Blocked, KeyError, OSError, TypeError, ValueError):
        print("Product E2E executor: unavailable protected execution input", file=sys.stderr)
        return 2
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
