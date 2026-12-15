#!/usr/bin/env python3
"""Select installed-product tests and check deployment identity at admission."""

import argparse
import json
from pathlib import Path
import sys

from plan import (
    CATALOG_PATH, DIGEST, ENVIRONMENT, PROFILES, SHA, ContractError, fingerprint,
    matches, read_json, require, scheduled_day, select, write_json,
)

CONFIG_PATH = Path(__file__).with_name("test-configs.json")
TRIGGERS = ("daily", "manual", "deployment")
RUNNER_CLOUD = "cloud-runner"
IDENTITY = r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}"
DEPLOYMENT_FIELDS = {
    "environment", "profile", "deployment_id", "generation", "product_version",
    "image_digest", "components", "healthy",
}


def create_request(catalog, registry, *, trigger, driver_sha, main_sha=None, day=None,
                   request_id=None, environment=None, test_config=None, scenarios=(),
                   expected_version=None, deployment_id=None, runner_cloud_daily=False, runner_cloud_bundle=None):
    require(trigger in TRIGGERS, "invalid_test_trigger")
    require(matches(SHA, driver_sha), "invalid_driver_sha")
    require(main_sha is None or matches(SHA, main_sha), "invalid_main_sha")
    require(expected_version is None or matches(SHA, expected_version), "unresolved_product_version")
    require(deployment_id is None or matches(IDENTITY, deployment_id), "invalid_deployment_id")
    require(type(runner_cloud_daily) is bool and (not runner_cloud_daily or trigger == "daily"),
            "invalid_runner_cloud_selection")
    runner_cloud = runner_cloud_daily or (trigger == "manual" and environment in (None, ""))
    if runner_cloud_bundle is not None:
        require(runner_cloud and isinstance(runner_cloud_bundle, dict) and
                set(runner_cloud_bundle) == {"run_id", "sha256"} and
                matches(r"[1-9][0-9]{0,19}", runner_cloud_bundle["run_id"]) and
                matches(DIGEST, runner_cloud_bundle["sha256"]), "invalid_runner_cloud_bundle_identity")
    environments = registry["environments"]
    require(RUNNER_CLOUD not in environments, "reserved_runner_environment")
    if trigger == "daily":
        require(not any((request_id, environment, test_config, scenarios, expected_version, deployment_id)),
                "invalid_daily_override")
        require(isinstance(day, str), "invalid_daily_slot")
        key = f"daily-{scheduled_day(day)}"
        targets = registry["daily"]["environments"]
        test_config = registry["daily"]["test_config"]
        require(len(targets) == len(PROFILES) and {environments.get(target) for target in targets} == set(PROFILES),
                "incomplete_daily_profiles")
    else:
        require(day is None and matches(IDENTITY, request_id), "invalid_test_request")
        require((trigger == "deployment") == (deployment_id is not None), "invalid_deployment_handoff")
        key = f"{trigger}-{request_id}"
        require(runner_cloud or (matches(ENVIRONMENT, environment) and environment in environments),
                "unregistered_environment")
        targets = [RUNNER_CLOUD if runner_cloud else environment]
        if runner_cloud and test_config is None:
            test_config = registry["daily"]["test_config"]

    if runner_cloud_daily:
        targets = [RUNNER_CLOUD if environments[target] == "cloud" else target for target in targets]
    config = registry["configs"].get(test_config)
    require(config is not None, "unknown_test_config")
    allowed = config["scenarios"]
    require(len(allowed) == len(set(allowed)) and bool(allowed), "invalid_test_config")
    require({entry["id"] for entry in catalog["scenarios"]} >= set(allowed), "invalid_test_config")
    require(set(scenarios) <= set(allowed), "scenario_outside_test_config")
    require(type(config["max_parallel"]) is int and config["max_parallel"] > 0, "invalid_test_parallelism")
    by_profile = {("cloud" if target == RUNNER_CLOUD else environments[target]): target for target in targets}
    if scenarios:
        selected = select(catalog, tuple(by_profile), list(scenarios))
    else:
        subset = {"scenarios": [entry for entry in catalog["scenarios"] if entry["id"] in allowed]}
        selected = select(subset, tuple(by_profile), [])
    require({instance["profile"] for instance in selected} == by_profile.keys(), "empty_environment_selection")
    instances = []
    for instance in selected:
        target = by_profile[instance["profile"]]
        instance_id = instance["instance_id"]
        if target == RUNNER_CLOUD:
            instance_id = instance["scenario"] + "/cloud-local"
        instances.append({**instance, "environment": target, "instance_id": instance_id})
    plan = {
        "schema": 3 if runner_cloud else 2,
        "request_key": key,
        "trigger": trigger,
        "day": day,
        "driver_sha": driver_sha,
        "catalog_sha256": fingerprint(catalog),
        "registry_sha256": fingerprint(registry),
        "main_sha": main_sha,
        "expected_version": expected_version,
        "deployment_id": deployment_id,
        "test_config": test_config,
        "scenarios": sorted(scenarios),
        "environments": targets,
        "max_parallel": config["max_parallel"],
        "instances": instances,
    }
    if runner_cloud:
        version = expected_version if expected_version is not None else main_sha
        require(matches(SHA, version), "runner_cloud_version_unresolved")
        plan["runner_cloud_version"] = version
        plan["runner_cloud_bundle"] = runner_cloud_bundle
    return {**plan, "plan_sha256": fingerprint(plan)}


def validate_request(plan, catalog, registry):
    require(isinstance(plan, dict), "invalid_test_request")
    try:
        trigger = plan["trigger"]
        manual = trigger != "daily"
        target = plan["environments"][0] if manual else None
        expected = create_request(
            catalog, registry, trigger=trigger, day=plan["day"], driver_sha=plan["driver_sha"],
            main_sha=plan["main_sha"], expected_version=plan["expected_version"],
            deployment_id=plan["deployment_id"], scenarios=plan["scenarios"],
            request_id=plan["request_key"].removeprefix(f"{trigger}-") if manual else None,
            environment=None if plan["schema"] == 3 and target == RUNNER_CLOUD else target,
            test_config=plan["test_config"] if manual else None,
            runner_cloud_daily=plan["schema"] == 3 and trigger == "daily",
            runner_cloud_bundle=plan.get("runner_cloud_bundle"),
        )
    except (AttributeError, IndexError, KeyError, TypeError) as exc:
        raise ContractError("invalid_test_request") from exc
    require(plan == expected, "test_request_or_registry_mismatch")


def deployment_identity(deployment):
    require(isinstance(deployment, dict) and set(deployment) == DEPLOYMENT_FIELDS,
            "invalid_deployment_record")
    require(deployment["profile"] in PROFILES and matches(ENVIRONMENT, deployment["environment"]),
            "invalid_deployment_environment")
    require(all(matches(IDENTITY, deployment[key]) for key in ("deployment_id", "generation")),
            "invalid_deployment_generation")
    require(matches(SHA, deployment["product_version"]) and
            matches("sha256:" + DIGEST, deployment["image_digest"]), "invalid_deployment_artifact")
    components = deployment["components"]
    require(isinstance(components, dict) and components.get("backend") == deployment["product_version"] and
            all(matches(ENVIRONMENT, name) and matches(SHA, revision) for name, revision in components.items()),
            "invalid_deployment_components")
    require(deployment["healthy"] is True, "environment_unavailable")
    return deployment


def admit(plan, instance_id, published, observed):
    """Bind a selected instance to current observations from its trusted executor."""
    instance = next((entry for entry in plan["instances"] if entry["instance_id"] == instance_id), None)
    require(instance is not None, "unplanned_test_instance")
    deployment_identity(published)
    deployment_identity(observed)
    require(observed == published, "installed_identity_mismatch")
    require(published["profile"] == instance["profile"] and
            published["environment"] == instance["environment"], "wrong_deployment_environment")
    required_components = {"backend"}
    if instance["entry"] == "selenium":
        required_components.add("web")
    if instance["profile"] == "cloud":
        required_components.update(("console", "control-plane", "runtime"))
    require(required_components <= published["components"].keys(), "missing_deployment_component")
    require(plan["deployment_id"] in (None, published["deployment_id"]), "deployment_replaced")
    expected_version = (plan["runner_cloud_version"] if instance["environment"] == RUNNER_CLOUD
                        else plan["expected_version"])
    require(expected_version in (None, published["product_version"]), "expected_version_mismatch")
    main_sha = plan["main_sha"]
    return {
        "instance_id": instance_id,
        "plan_sha256": plan["plan_sha256"],
        "deployment_sha256": fingerprint(published),
        "environment": published["environment"],
        "deployment_id": published["deployment_id"],
        "generation": published["generation"],
        "product_version": published["product_version"],
        "image_digest": published["image_digest"],
        "components": published["components"],
        "main_sha": main_sha,
        "main_alignment": "unknown" if main_sha is None else (
            "matches" if main_sha == published["product_version"] else "different"
        ),
    }


def preview(plan):
    return {
        "request_key": plan["request_key"],
        "trigger": plan["trigger"],
        "plan_sha256": plan["plan_sha256"],
        "main_sha": plan["main_sha"],
        "expected_version": plan["expected_version"],
        "test_config": plan["test_config"],
        "selected": len(plan["instances"]),
        "results": [
            {key: instance[key] for key in ("instance_id", "profile", "environment")} |
            {"status": "awaiting_execution"}
            for instance in plan["instances"]
        ],
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("create")
    create.add_argument("--trigger", required=True, choices=TRIGGERS)
    create.add_argument("--driver-sha", required=True)
    create.add_argument("--main-sha")
    create.add_argument("--day")
    create.add_argument("--runner-cloud-daily", action="store_true")
    create.add_argument("--runner-cloud-bundle-run-id")
    create.add_argument("--runner-cloud-bundle-sha256")
    create.add_argument("--request-id")
    create.add_argument("--environment")
    create.add_argument("--test-config")
    create.add_argument("--scenarios", default="")
    create.add_argument("--expected-version")
    create.add_argument("--deployment-id")
    create.add_argument("--output", required=True)
    commands.add_parser("preview").add_argument("--plan", required=True)
    check = commands.add_parser("admit")
    check.add_argument("--plan", required=True)
    check.add_argument("--instance", required=True)
    check.add_argument("--deployment", required=True)
    check.add_argument("--installed", required=True)
    args = parser.parse_args(argv)
    try:
        catalog, registry = read_json(CATALOG_PATH), read_json(CONFIG_PATH)
        if args.command == "create":
            bundle = None
            if args.runner_cloud_bundle_run_id is not None or args.runner_cloud_bundle_sha256 is not None:
                bundle = {"run_id": args.runner_cloud_bundle_run_id, "sha256": args.runner_cloud_bundle_sha256}
            request = create_request(
                catalog, registry, trigger=args.trigger, driver_sha=args.driver_sha, main_sha=args.main_sha,
                day=args.day, request_id=args.request_id, environment=args.environment,
                test_config=args.test_config, expected_version=args.expected_version,
                deployment_id=args.deployment_id, runner_cloud_daily=args.runner_cloud_daily, runner_cloud_bundle=bundle,
                scenarios=[value.strip() for value in args.scenarios.split(",")] if args.scenarios else (),
            )
            write_json(args.output, request)
        else:
            plan = read_json(args.plan)
            validate_request(plan, catalog, registry)
            result = preview(plan) if args.command == "preview" else admit(
                plan, args.instance, read_json(args.deployment), read_json(args.installed),
            )
            print(json.dumps(result, indent=2, ensure_ascii=True))
    except ContractError as exc:
        print(f"Product E2E test request: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
