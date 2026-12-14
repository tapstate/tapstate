#!/usr/bin/env python3
"""Prepare independent deployments and run protected nonproduction adapters."""

import argparse
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import time

from plan import (
    CATALOG_PATH, DIGEST, ENVIRONMENT, PROFILES, SHA, ContractError, fingerprint,
    matches, read_json, require, select, write_json,
)
from request import CONFIG_PATH, IDENTITY, create_request, deployment_identity

PRODUCER_PATHS = {
    ".github/workflows/nightly-feature-test.yml",
    ".github/workflows/nightly-test.yml",
}


def create_deployment(registry, *, request_id, driver_sha, environment, product_version,
                      producer=None, verify_after=False, test_config="core", scenarios=()):
    require(matches(IDENTITY, request_id), "invalid_deployment_request")
    require(matches(SHA, driver_sha) and matches(SHA, product_version), "unresolved_deployment_revision")
    require(matches(ENVIRONMENT, environment) and environment in registry["environments"],
            "unregistered_environment")
    profile = registry["environments"][environment]
    require(profile in PROFILES, "invalid_deployment_profile")
    require(type(verify_after) is bool, "invalid_verification_choice")
    require(test_config in registry["configs"], "unknown_test_config")
    require(isinstance(scenarios, (tuple, list)) and all(isinstance(value, str) for value in scenarios),
            "invalid_scenario_selection")
    require(len(scenarios) == len(set(scenarios)) and
            set(scenarios) <= set(registry["configs"][test_config]["scenarios"]),
            "scenario_outside_test_config")
    if verify_after and scenarios:
        select(read_json(CATALOG_PATH), (profile,), list(scenarios))
    if producer is not None:
        require(isinstance(producer, dict) and set(producer) == {"run_id", "attempt", "workflow", "source_sha"},
                "invalid_producer_identity")
        require(type(producer["run_id"]) is int and producer["run_id"] > 0 and
                type(producer["attempt"]) is int and producer["attempt"] > 0 and
                producer["workflow"] in PRODUCER_PATHS and producer["source_sha"] == product_version,
                "invalid_producer_identity")
    value = {
        "schema": 1,
        "trigger": "deployment",
        "request_key": "deploy-" + request_id,
        "driver_sha": driver_sha,
        "registry_sha256": fingerprint(registry),
        "environment": environment,
        "profile": profile,
        "product_version": product_version,
        "producer": producer,
        "verify_after": verify_after,
        "test_config": test_config,
        "scenarios": sorted(scenarios),
    }
    return value | {"deployment_request_sha256": fingerprint(value)}


def validate_deployment(request, registry):
    require(isinstance(request, dict), "invalid_deployment_request")
    try:
        expected = create_deployment(
            registry, request_id=request["request_key"].removeprefix("deploy-"),
            driver_sha=request["driver_sha"], environment=request["environment"],
            product_version=request["product_version"], producer=request["producer"],
            verify_after=request["verify_after"], test_config=request["test_config"], scenarios=request["scenarios"],
        )
    except (AttributeError, KeyError, TypeError) as exc:
        raise ContractError("invalid_deployment_request") from exc
    require(request == expected, "deployment_request_or_registry_mismatch")


def validate_artifact(request, artifact):
    fields = {"product_version", "image_digest", "components", "connector_digests", "producer"}
    require(isinstance(artifact, dict) and set(artifact) == fields, "invalid_deployment_artifact")
    require(artifact["product_version"] == request["product_version"] and
            matches("sha256:" + DIGEST, artifact["image_digest"]), "deployment_artifact_mismatch")
    require(artifact["producer"] == request["producer"], "deployment_producer_mismatch")
    components = artifact["components"]
    required = {"backend", "web"}
    if request["profile"] == "cloud":
        required.update(("console", "control-plane", "runtime"))
    require(isinstance(components, dict) and required <= components.keys() and
            components["backend"] == request["product_version"] and
            all(matches(ENVIRONMENT, name) and matches(SHA, revision) for name, revision in components.items()),
            "invalid_deployment_components")
    connectors = artifact["connector_digests"]
    require(isinstance(connectors, dict) and bool(connectors) and
            all(matches(IDENTITY, name) and matches("sha256:" + DIGEST, digest)
                for name, digest in connectors.items()), "invalid_connector_provenance")
    return artifact


def finalize_deployment(request, artifact, first, second):
    validate_artifact(request, artifact)
    deployment_identity(first)
    deployment_identity(second)
    require(first == second, "deployment_changed_during_verification")
    require(first["environment"] == request["environment"] and first["profile"] == request["profile"],
            "wrong_deployment_environment")
    for field in ("product_version", "image_digest", "components"):
        require(first[field] == artifact[field], "installed_artifact_mismatch")
    return dict(first)


def private_json(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(descriptor) as stream:
        metadata = os.fstat(stream.fileno())
        require(stat.S_ISREG(metadata.st_mode) and metadata.st_uid == os.geteuid() and
                not metadata.st_mode & 0o077, "unprotected_deployment_input")
        return json.load(stream)


def write_private(path, value):
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(descriptor, "w") as stream:
        json.dump(value, stream, indent=2, sort_keys=True)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())


def execute_deployment(request, registry, configuration, store, directory):
    """Run an environment operator's fixed adapter while holding its shared lease."""
    validate_deployment(request, registry)
    environment = request["environment"]
    require(configuration.get("environment") == environment and
            configuration.get("profile") == request["profile"] and configuration.get("nonproduction") is True,
            "unauthorized_deployment_environment")
    command = configuration.get("deployment_adapter")
    require(isinstance(command, list) and bool(command) and
            all(isinstance(value, str) and value and "\0" not in value for value in command) and
            Path(command[0]).is_absolute(), "invalid_deployment_adapter")
    timeout = configuration.get("deployment_timeout_seconds", 900)
    require(type(timeout) is int and 1 <= timeout <= 3600, "invalid_deployment_timeout")
    directory = Path(directory)
    require(directory.is_dir() and directory.stat().st_uid == os.geteuid() and
            not directory.stat().st_mode & 0o077, "unprotected_deployment_directory")
    request = store.freeze(request)
    validate_deployment(request, registry)
    def replay(original):
        deployment_identity(original)
        require(original["environment"] == environment and original["profile"] == request["profile"] and
                original["product_version"] == request["product_version"], "deployment_replay_identity_mismatch")
        return original

    original = store.installed(environment, request["request_key"])
    if original is not None:
        return replay(original)

    deadline = time.monotonic() + timeout
    request_path = directory / "deployment-request.json"
    artifact_path = directory / "artifact.json"
    write_private(request_path, request)

    def call(action, *arguments):
        remaining = deadline - time.monotonic()
        require(remaining > 0, "deployment_deadline_exceeded")
        try:
            result = subprocess.run(
                [*command, action, *arguments], stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=remaining, check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise ContractError("deployment_operation_unknown") from exc
        require(result.returncode == 0, "deployment_adapter_failed")

    # Preparing an immutable candidate cannot mutate the installed environment.
    # It runs before lease acquisition so an existing deployment is still testable.
    call("prepare", "--request", str(request_path), "--output", str(artifact_path))
    artifact = private_json(artifact_path)
    validate_artifact(request, artifact)

    token = store.begin(environment, request["request_key"], "deployment")
    if token is None:
        return replay(store.installed(environment, request["request_key"]))
    installation_started = False
    try:
        write_private(directory / "installation-operation.json", {
            "token": token, "request_key": request["request_key"], "environment": environment,
            "image_digest": artifact["image_digest"],
        })
        installation_started = True
        call("install", "--request", str(request_path), "--artifact", str(artifact_path))
        observations = []
        for number in (1, 2):
            output = directory / f"installed-{number}.json"
            call("observe", "--environment", environment, "--output", str(output))
            observations.append(private_json(output))
        record = finalize_deployment(request, artifact, *observations)
        write_private(directory / "deployment-record.json", record)
        store.install(environment, token, record)
        return record
    except BaseException:
        if installation_started:
            store.hold(environment, token)
        else:
            store.abandon_preparation(environment, token)
        raise


def verification_request(deployment, record, catalog, registry):
    validate_deployment(deployment, registry)
    deployment_identity(record)
    require(record["environment"] == deployment["environment"] and record["profile"] == deployment["profile"] and
            record["product_version"] == deployment["product_version"], "deployment_verification_identity_mismatch")
    require(deployment["verify_after"], "deployment_verification_not_requested")
    return create_request(
        catalog, registry, trigger="deployment", driver_sha=deployment["driver_sha"],
        request_id=deployment["request_key"], environment=deployment["environment"],
        test_config=deployment["test_config"], scenarios=deployment["scenarios"],
        expected_version=deployment["product_version"], deployment_id=record["deployment_id"],
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("create")
    create.add_argument("--request-id", required=True)
    create.add_argument("--driver-sha", required=True)
    create.add_argument("--environment", required=True)
    create.add_argument("--version", required=True)
    create.add_argument("--producer")
    create.add_argument("--verify-after", action="store_true")
    create.add_argument("--test-config", default="core")
    create.add_argument("--scenarios", default="")
    create.add_argument("--output", required=True)
    execute = commands.add_parser("execute")
    execute.add_argument("--request", required=True)
    execute.add_argument("--configuration", required=True)
    execute.add_argument("--store", required=True)
    execute.add_argument("--evidence", required=True)
    execute.add_argument("--verification-output")
    args = parser.parse_args(argv)
    try:
        registry = read_json(CONFIG_PATH)
        if args.command == "create":
            request = create_deployment(
                registry, request_id=args.request_id, driver_sha=args.driver_sha,
                environment=args.environment, product_version=args.version,
                producer=read_json(args.producer) if args.producer else None,
                verify_after=args.verify_after, test_config=args.test_config,
                scenarios=[value.strip() for value in args.scenarios.split(",")] if args.scenarios else (),
            )
            write_json(args.output, request)
        else:
            from store import Store

            request = read_json(args.request)
            require(not request.get("verify_after") or args.verification_output,
                    "missing_verification_output")
            record = execute_deployment(
                request, registry, private_json(args.configuration), Store(args.store), args.evidence,
            )
            result = {"deployment": record}
            if request["verify_after"]:
                test = verification_request(request, record, read_json(CATALOG_PATH), registry)
                write_private(args.verification_output, test)
                result["test_request"] = test
            print(json.dumps(result, indent=2, ensure_ascii=True))
    except (ContractError, OSError, ValueError) as exc:
        reason = str(exc) if isinstance(exc, ContractError) else "invalid_deployment_input"
        print(f"Product E2E deployment: {reason}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
