#!/usr/bin/env python3
"""Create product test manifests and reconcile portable deployment receipts."""

import argparse
from datetime import date
import hashlib
import json
from pathlib import Path
import re
import sys

CATALOG_PATH = Path(__file__).with_name("catalog.json")
PROFILES = ("op", "cloud")
SCHEMA = 1
SHA = r"[0-9a-f]{40}"
DIGEST = r"[0-9a-f]{64}"
RELEASE = r"v?[0-9]+\.[0-9]+\.[0-9]+(?:-[A-Za-z0-9]+(?:[.-][A-Za-z0-9]+)*)?"
ENVIRONMENT = r"[a-z][a-z0-9-]{0,47}"
REASONS = {
    "passed": {"verified"},
    "failed": {"assertion_failed"},
    "blocked": {
        "artifact_unavailable",
        "dependency_unavailable",
        "environment_unavailable",
        "identity_mismatch",
        "prerequisite_failed",
        "resource_unavailable",
    },
    "missing_evidence": {"evidence_unavailable", "unknown_operation"},
    "cancelled": {"cancelled"},
}


class ContractError(ValueError):
    pass


def require(condition, code):
    if not condition:
        raise ContractError(code)


def matches(pattern, value):
    return isinstance(value, str) and re.fullmatch(pattern, value) is not None


def read_json(path):
    def unique_object(items):
        result = dict(items)
        require(len(result) == len(items), "duplicate_json_key")
        return result

    try:
        return json.loads(Path(path).read_text(encoding="utf-8"), object_pairs_hook=unique_object)
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise ContractError("invalid_input_file") from exc


def write_json(path, data):
    try:
        with Path(path).open("x", encoding="utf-8") as output:
            json.dump(data, output, indent=2, sort_keys=True, ensure_ascii=True)
            output.write("\n")
    except OSError as exc:
        raise ContractError("output_not_created") from exc


def fingerprint(value):
    canonical = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("ascii")).hexdigest()


def scheduled_day(value):
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise ContractError("invalid_daily_slot") from exc
    require(parsed.isoformat() == value, "invalid_daily_slot")
    return value


def select(catalog, profiles, scenarios):
    catalog_by_id = {entry["id"]: entry for entry in catalog["scenarios"]}
    require(len(catalog_by_id) == len(catalog["scenarios"]), "duplicate_scenario_id")
    require(len(scenarios) == len(set(scenarios)), "duplicate_scenario_selector")
    require(set(scenarios) <= catalog_by_id.keys(), "unknown_scenario_selector")
    selected = []
    for scenario, entry in sorted(catalog_by_id.items()):
        if scenarios and scenario not in scenarios:
            continue
        require(matches(r"[a-z][a-z0-9-]*\.[a-z][a-z0-9-]*", scenario), "invalid_scenario_id")
        compatible = [profile for profile in profiles if profile in entry["profiles"]]
        if scenarios:
            require(bool(compatible), "scenario_profile_mismatch")
        for profile in compatible:
            selected.append({
                "instance_id": f"{scenario}/{profile}",
                "scenario": scenario,
                "profile": profile,
                "entry": entry["entry"],
                "fixture": entry["fixture"],
                "prerequisites": entry["prerequisites"],
                "isolation": entry["isolation"],
            })
    require(bool(selected), "empty_selection")
    return selected


def create_manifest(catalog, trigger, day, request_id, driver_sha, version, profiles,
                    scenarios, mode, environment):
    require(matches(SHA, driver_sha), "invalid_driver_sha")
    require(matches(SHA, version) or matches(RELEASE, version), "unresolved_product_version")
    require(not environment or matches(ENVIRONMENT, environment), "invalid_environment_id")
    if trigger == "daily":
        require(not request_id and mode == "full" and not environment, "invalid_daily_mode")
        require(profiles == PROFILES and not scenarios, "daily_selection_must_be_complete")
        key = f"daily-{scheduled_day(day)}"
    else:
        require(not day and matches(r"[1-9][0-9]{0,19}", request_id), "invalid_manual_request")
        key = f"manual-{request_id}"
    require(mode != "target" or (environment and len(profiles) == 1), "target_requires_one_environment")
    instances = select(catalog, profiles, scenarios)
    if trigger == "daily":
        require({item["profile"] for item in instances} == set(PROFILES), "incomplete_daily_profiles")
    manifest = {
        "schema": SCHEMA,
        "request_key": key,
        "trigger": trigger,
        "day": day or None,
        "driver_sha": driver_sha,
        "catalog_sha256": fingerprint(catalog),
        "product_version": version,
        "mode": mode,
        "environment": environment or None,
        "profiles": list(profiles),
        "scenarios": sorted(scenarios),
        "instances": instances,
    }
    return {**manifest, "plan_sha256": fingerprint(manifest)}


def validate_manifest(plan, catalog):
    require(isinstance(plan, dict), "invalid_plan")
    required = {
        "schema", "request_key", "trigger", "day", "driver_sha", "catalog_sha256",
        "product_version", "mode", "environment", "profiles", "scenarios", "instances", "plan_sha256",
    }
    require(set(plan) == required and plan["schema"] == SCHEMA, "invalid_plan_schema")
    require(plan["trigger"] in ("daily", "manual") and plan["mode"] in ("full", "target"), "invalid_plan_mode")
    require(matches(r"(?:daily-[0-9-]+|manual-[0-9]+)", plan["request_key"]), "invalid_request_key")
    require(plan["profiles"] in (["op"], ["cloud"], list(PROFILES)), "invalid_plan_profiles")
    require(isinstance(plan["scenarios"], list) and all(isinstance(value, str) for value in plan["scenarios"]),
            "invalid_planned_scenario")
    require(plan["day"] is None or isinstance(plan["day"], str), "invalid_daily_slot")
    expected = create_manifest(
        catalog, plan["trigger"], plan["day"] or "",
        plan["request_key"].removeprefix("manual-") if plan["trigger"] == "manual" else "",
        plan["driver_sha"], plan["product_version"], tuple(plan["profiles"]), plan["scenarios"],
        plan["mode"], plan["environment"] or "",
    )
    require(plan == expected, "plan_or_catalog_mismatch")


def verified_receipts(plan, instances, receipts):
    require(isinstance(receipts, list), "invalid_receipts")
    indexed = {}
    for receipt in receipts:
        require(isinstance(receipt, dict), "invalid_receipt")
        required = {"plan_sha256", "instance_id", "status", "reason"}
        proof = {"product_version", "image_digest", "deployment_sha256", "evidence_sha256"}
        status = receipt.get("status")
        require(isinstance(status, str) and status in REASONS, "invalid_receipt_status")
        has_business_result = status in ("passed", "failed")
        require(set(receipt) == required | (proof if has_business_result else set()), "invalid_receipt_fields")
        require(receipt["plan_sha256"] == plan["plan_sha256"], "receipt_plan_mismatch")
        identity = receipt["instance_id"]
        require(isinstance(identity, str) and identity in instances, "unplanned_receipt")
        require(identity not in indexed, "duplicate_receipt")
        reason = receipt["reason"]
        require(isinstance(reason, str) and reason in REASONS[status], "invalid_receipt_reason")
        if has_business_result:
            require(receipt["product_version"] == plan["product_version"], "receipt_product_version_mismatch")
            require(matches("sha256:" + DIGEST, receipt["image_digest"]), "invalid_image_digest")
            require(matches(DIGEST, receipt["deployment_sha256"]), "invalid_deployment_digest")
            require(matches(DIGEST, receipt["evidence_sha256"]), "invalid_evidence_digest")
        indexed[identity] = receipt
    return indexed


def report(plan, catalog, receipts, complete=False):
    validate_manifest(plan, catalog)
    instances = {item["instance_id"]: item for item in plan["instances"]}
    indexed = verified_receipts(plan, instances, receipts)
    rows = []
    for identity, instance in instances.items():
        row = {key: instance[key] for key in ("instance_id", "scenario", "profile")}
        receipt = indexed.get(identity)
        if receipt:
            row.update({key: value for key, value in receipt.items() if key not in ("plan_sha256", "instance_id")})
        else:
            row["status"] = "missing_result" if complete else "awaiting_execution"
            row["reason"] = "no_receipt"
        rows.append(row)
    counts = {}
    for row in rows:
        status = row["status"]
        counts[status] = counts.get(status, 0) + 1
    return {
        "schema": SCHEMA,
        "request_key": plan["request_key"],
        "plan_sha256": plan["plan_sha256"],
        "product_version": plan["product_version"],
        "selected": len(rows),
        "counts": counts,
        "passed": counts.get("passed", 0) == len(rows),
        "results": rows,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("create")
    create.add_argument("--trigger", choices=("daily", "manual"), required=True)
    create.add_argument("--day", default="")
    create.add_argument("--request-id", default="")
    create.add_argument("--driver-sha", required=True)
    create.add_argument("--version", required=True)
    create.add_argument("--profiles", choices=("both", *PROFILES), default="both")
    create.add_argument("--scenarios", default="")
    create.add_argument("--mode", choices=("full", "target"), default="full")
    create.add_argument("--environment", default="")
    create.add_argument("--output", required=True)
    reconcile = commands.add_parser("report")
    reconcile.add_argument("--plan", required=True)
    reconcile.add_argument("--receipts", help="Approved portable receipts produced by a trusted executor")
    reconcile.add_argument("--complete", action="store_true", help="Reconcile a closed or timed out execution")
    reconcile.add_argument("--output", required=True)
    args = parser.parse_args(argv)
    try:
        catalog = read_json(CATALOG_PATH)
        if args.command == "create":
            profiles = PROFILES if args.profiles == "both" else (args.profiles,)
            scenarios = [value.strip() for value in args.scenarios.split(",")] if args.scenarios else []
            result = create_manifest(
                catalog, args.trigger, args.day, args.request_id, args.driver_sha, args.version,
                profiles, scenarios, args.mode, args.environment,
            )
        else:
            receipts = read_json(args.receipts) if args.receipts else []
            result = report(read_json(args.plan), catalog, receipts, complete=args.complete)
        write_json(args.output, result)
    except ContractError as exc:
        print(f"Product E2E contract: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
