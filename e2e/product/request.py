#!/usr/bin/env python3
"""Select installed-product tests and check deployment identity at admission."""

import argparse
import json
from pathlib import Path
import sys

from cloud_browser import origin
from plan import (
    CATALOG_PATH, DIGEST, ENVIRONMENT, PROFILES, SHA, ContractError, fingerprint,
    matches, read_json, require, select, write_json,
)

CONFIG_PATH = Path(__file__).with_name("test-configs.json")
IDENTITY = r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}"
DEPLOYMENT_FIELDS = {
    "environment", "profile", "deployment_id", "generation", "product_version",
    "image_digest", "components", "healthy",
}


def create_request(catalog, registry, *, trigger="manual", driver_sha, request_id, environment,
                   test_config, main_sha=None, scenarios=(), expected_version=None):
    require(trigger == "manual", "invalid_test_trigger")
    require(matches(SHA, driver_sha), "invalid_driver_sha")
    require(main_sha is None or matches(SHA, main_sha), "invalid_main_sha")
    require(expected_version is None or matches(SHA, expected_version), "unresolved_product_version")
    require(matches(IDENTITY, request_id), "invalid_test_request")
    environments = registry["environments"]
    require(matches(ENVIRONMENT, environment) and environment in environments, "unregistered_environment")
    profile = environments[environment]
    require(profile in PROFILES, "invalid_registered_profile")
    require(isinstance(test_config, str), "unknown_test_config")
    config = registry["configs"].get(test_config)
    require(config is not None, "unknown_test_config")
    allowed = config["scenarios"]
    require(len(allowed) == len(set(allowed)) and bool(allowed), "invalid_test_config")
    require({entry["id"] for entry in catalog["scenarios"]} >= set(allowed), "invalid_test_config")
    require(isinstance(scenarios, (list, tuple)) and all(isinstance(selector, str) for selector in scenarios),
            "invalid_scenario_selection")
    require(set(scenarios) <= set(allowed), "scenario_outside_test_config")
    require(type(config["max_parallel"]) is int and config["max_parallel"] == 1, "invalid_test_parallelism")
    subset = {"scenarios": [entry for entry in catalog["scenarios"] if entry["id"] in allowed]}
    selected = select(subset, (profile,), scenarios)
    plan = {
        "schema": 2,
        "request_key": f"manual-{request_id}",
        "trigger": trigger,
        "day": None,
        "driver_sha": driver_sha,
        "catalog_sha256": fingerprint(catalog),
        "registry_sha256": fingerprint(registry),
        "main_sha": main_sha,
        "expected_version": expected_version,
        "deployment_id": None,
        "test_config": test_config,
        "scenarios": sorted(scenarios),
        "environments": [environment],
        "max_parallel": config["max_parallel"],
        "instances": [{**instance, "environment": environment} for instance in selected],
    }
    return {**plan, "plan_sha256": fingerprint(plan)}


def validate_request(plan, catalog, registry):
    require(isinstance(plan, dict), "invalid_test_request")
    try:
        expected = create_request(
            catalog, registry, trigger=plan["trigger"], driver_sha=plan["driver_sha"],
            main_sha=plan["main_sha"], expected_version=plan["expected_version"],
            scenarios=plan["scenarios"], request_id=plan["request_key"].removeprefix("manual-"),
            environment=plan["environments"][0], test_config=plan["test_config"],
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


def installed_observation(value):
    require(isinstance(value, dict) and set(value) == {"deployment", "target"},
            "invalid_installation_readback")
    deployment = deployment_identity(value["deployment"])
    target = value["target"]
    fields = {"api_url"}
    if deployment["profile"] == "cloud":
        fields.update(("organization_id", "cluster_id", "hosted_atlas_binding_sha256"))
    require(isinstance(target, dict) and set(target) == fields, "invalid_installation_readback")
    api_url = origin(target["api_url"], allow_local_http=deployment["profile"] == "op")
    require(api_url == target["api_url"], "invalid_installation_readback")
    if deployment["profile"] == "cloud":
        require(all(matches(r"[0-9a-f]{24}", target[name]) for name in ("organization_id", "cluster_id")) and
                matches(DIGEST, target["hosted_atlas_binding_sha256"]), "invalid_installation_readback")
    return value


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
    expected_version = plan["expected_version"]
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
    create.add_argument("--trigger", choices=("manual",), default="manual")
    create.add_argument("--driver-sha", required=True)
    create.add_argument("--main-sha")
    create.add_argument("--request-id", required=True)
    create.add_argument("--environment", required=True)
    create.add_argument("--test-config", required=True)
    create.add_argument("--scenarios", default="")
    create.add_argument("--expected-version")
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
            request = create_request(
                catalog, registry, trigger=args.trigger, driver_sha=args.driver_sha, main_sha=args.main_sha,
                request_id=args.request_id, environment=args.environment,
                test_config=args.test_config, expected_version=args.expected_version,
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
