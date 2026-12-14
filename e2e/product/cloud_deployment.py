#!/usr/bin/env python3
"""Bind nonproduction Cloud deployment to a protected operator registration."""

import argparse
import json
import os
from pathlib import Path
import stat
import subprocess
import sys

from deployment import private_json, validate_artifact, validate_deployment, write_private
from plan import DIGEST, ENVIRONMENT, ContractError, matches, read_json, require
from request import CONFIG_PATH, deployment_identity


OBSERVATION_FIELDS = {"organization_id", "cluster_id", "hosted_atlas_binding_sha256", "deployment"}
COMPONENTS = {"backend", "web", "console", "control-plane", "runtime"}


def registered_command(value):
    require(isinstance(value, list) and 1 <= len(value) <= 16 and
            all(isinstance(argument, str) and 0 < len(argument) <= 4096 and "\0" not in argument
                for argument in value), "invalid_cloud_operator_command")
    executable = Path(value[0])
    require(executable.is_absolute(), "invalid_cloud_operator_command")
    try:
        metadata = os.stat(executable, follow_symlinks=False)
    except OSError as exc:
        raise ContractError("cloud_operator_unavailable") from exc
    require(stat.S_ISREG(metadata.st_mode) and metadata.st_uid in (0, os.geteuid()) and
            not metadata.st_mode & 0o022 and os.access(executable, os.X_OK), "untrusted_cloud_operator")
    return value


class CloudDeployment:
    """Verify target and storage identity before using the established Cloud operation."""

    def __init__(self, configuration):
        self.configuration = configuration
        require(configuration.get("profile") == "cloud" and configuration.get("nonproduction") is True
                and configuration.get("exclusive") is True, "unauthorized_cloud_environment")
        require(matches(ENVIRONMENT, configuration.get("environment")), "invalid_cloud_environment")
        require(all(matches(r"[0-9a-f]{24}", configuration.get(key))
                    for key in ("organization_id", "cluster_id")), "invalid_cloud_target")
        require(matches(DIGEST, configuration.get("hosted_atlas_binding_sha256")),
                "unregistered_hosted_atlas_binding")
        receipts = configuration.get("artifact_receipts")
        require(isinstance(receipts, list) and bool(receipts) and
                all(isinstance(path, str) and Path(path).is_absolute() for path in receipts),
                "invalid_cloud_artifact_receipts")
        self.provider = registered_command(configuration.get("provider_command"))
        self.observer = registered_command(configuration.get("observer_command"))
        self.timeout = configuration.get("operation_timeout_seconds", 240)
        require(type(self.timeout) is int and 1 <= self.timeout <= 900, "invalid_cloud_operation_timeout")

    def command(self, command, *arguments):
        try:
            result = subprocess.run(
                [*command, *arguments], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL, timeout=self.timeout, check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise ContractError("cloud_operation_unknown") from exc
        require(result.returncode == 0, "cloud_operation_failed")
        require(len(result.stdout) <= 65536, "invalid_cloud_operation_receipt")
        return result.stdout

    def read_observation(self):
        configuration = self.configuration
        output = self.command(self.observer, "observe", "--organization-id", configuration["organization_id"],
                              "--cluster-id", configuration["cluster_id"])
        try:
            value = json.loads(output)
        except (ValueError, UnicodeError) as exc:
            raise ContractError("invalid_cloud_observation") from exc
        require(isinstance(value, dict) and set(value) == OBSERVATION_FIELDS, "invalid_cloud_observation")
        require(value["organization_id"] == configuration["organization_id"] and
                value["cluster_id"] == configuration["cluster_id"], "wrong_cloud_target")
        require(value["hosted_atlas_binding_sha256"] == configuration["hosted_atlas_binding_sha256"],
                "hosted_atlas_binding_changed")
        record = deployment_identity(value["deployment"])
        require(record["environment"] == configuration["environment"] and record["profile"] == "cloud",
                "wrong_cloud_environment")
        require(COMPONENTS <= record["components"].keys(), "missing_cloud_component")
        return record

    def artifacts(self):
        return [private_json(path) for path in self.configuration["artifact_receipts"]]

    def artifact(self, request):
        selected = [artifact for artifact in self.artifacts()
                    if artifact.get("product_version") == request["product_version"]
                    and artifact.get("producer") == request["producer"]]
        require(len(selected) == 1, "missing_or_ambiguous_cloud_artifact")
        validate_artifact(request, selected[0])
        return selected[0]

    def check_request(self, request):
        validate_deployment(request, read_json(CONFIG_PATH))
        require(request["profile"] == "cloud" and
                request["environment"] == self.configuration["environment"], "wrong_cloud_environment")

    def prepare(self, request, output):
        self.check_request(request)
        artifact = self.artifact(request)
        self.read_observation()
        write_private(output, artifact)
        return artifact

    def install(self, request, artifact):
        self.check_request(request)
        validate_artifact(request, artifact)
        require(artifact == self.artifact(request), "cloud_prepared_artifact_changed")
        reference = "ghcr.io/tapstate/tapstate-cloud@" + artifact["image_digest"]
        baseline = self.read_observation()
        require(self.read_observation() == baseline, "cloud_generation_changed_before_install")
        if all(baseline[key] == artifact[key] for key in ("product_version", "image_digest", "components")):
            return
        configuration = self.configuration
        # The provider implements the existing target update and rollback operation.
        # It must compare expected-generation with the target immediately before mutation.
        self.command(self.provider, "install", "--organization-id", configuration["organization_id"],
                     "--cluster-id", configuration["cluster_id"], "--image-reference", reference,
                     "--expected-generation", baseline["generation"],
                     "--operation-id", request["deployment_request_sha256"])

    def observe(self, environment):
        require(environment == self.configuration["environment"], "wrong_cloud_environment")
        record = self.read_observation()
        selected = [artifact for artifact in self.artifacts()
                    if all(record[key] == artifact.get(key) for key in
                           ("product_version", "image_digest", "components"))]
        require(bool(selected), "cloud_installed_artifact_mismatch")
        return record


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--configuration", required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    prepare = commands.add_parser("prepare")
    prepare.add_argument("--request", required=True)
    prepare.add_argument("--output", required=True)
    install = commands.add_parser("install")
    install.add_argument("--request", required=True)
    install.add_argument("--artifact", required=True)
    observe = commands.add_parser("observe")
    observe.add_argument("--environment", required=True)
    observe.add_argument("--output")
    args = parser.parse_args(argv)
    try:
        adapter = CloudDeployment(private_json(args.configuration))
        if args.command == "prepare":
            adapter.prepare(private_json(args.request), args.output)
        elif args.command == "install":
            adapter.install(private_json(args.request), private_json(args.artifact))
        else:
            record = adapter.observe(args.environment)
            if args.output:
                write_private(args.output, record)
            else:
                print(json.dumps(record, ensure_ascii=True, sort_keys=True))
    except (ContractError, KeyError, OSError, TypeError, ValueError) as exc:
        reason = str(exc) if isinstance(exc, ContractError) else "invalid_cloud_deployment_input"
        print(f"Product E2E Cloud deployment: {reason}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
