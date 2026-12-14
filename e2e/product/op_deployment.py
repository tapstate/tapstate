#!/usr/bin/env python3
"""Install a cached OP image in an operator-registered isolated Compose project."""

import argparse
import hashlib
import json
import re
from pathlib import Path
import subprocess
import sys

from deployment import private_json, validate_artifact, validate_deployment, write_private
from plan import DIGEST, ENVIRONMENT, SHA, ContractError, matches, read_json, require
from request import CONFIG_PATH

IMAGE = r"ghcr\.io/tapstate/tapstate@sha256:[0-9a-f]{64}"
CONTAINER = r"[0-9a-f]{64}"
IMAGE_FORMAT = '''{"image_id":{{json .Id}},"digests":{{json .RepoDigests}},"backend":{{json (index .Config.Labels "org.opencontainers.image.revision")}},"web":{{json (index .Config.Labels "io.tapstate.web.revision")}}}'''
VOLUME_FORMAT = '''{"name":{{json .Name}},"project":{{json (index .Labels "com.docker.compose.project")}}}'''
CONTAINER_FORMAT = '''{"id":{{json .Id}},"image_id":{{json .Image}},"running":{{json .State.Running}},"oom_killed":{{json .State.OOMKilled}},"started_at":{{json .State.StartedAt}},"health":{{if .State.Health}}{{json .State.Health.Status}}{{else}}"missing"{{end}},"project":{{json (index .Config.Labels "com.docker.compose.project")}},"service":{{json (index .Config.Labels "com.docker.compose.service")}}}'''


class OpDeployment:
    def __init__(self, configuration):
        self.configuration = configuration
        require(configuration.get("nonproduction") is True and configuration.get("isolated") is True and
                configuration.get("profile") == "op", "unauthorized_op_environment")
        require(configuration.get("initialization_ready") is True, "op_initialization_required")
        require(matches(ENVIRONMENT, configuration.get("environment")), "invalid_op_environment")
        require(matches(r"tapstate-e2e-[a-z0-9][a-z0-9-]{0,79}", configuration.get("project")),
                "unregistered_compose_project")
        require(matches(ENVIRONMENT, configuration.get("service")) and
                matches(ENVIRONMENT, configuration.get("docker_context")), "invalid_compose_adapter")
        require(matches(IMAGE, configuration.get("image_reference")) and
                matches("sha256:" + DIGEST, configuration.get("image_id")), "unpinned_op_image")
        require(matches(DIGEST, configuration.get("compose_sha256")), "unpinned_compose_configuration")
        for field in ("compose_file", "artifact_receipt"):
            require(isinstance(configuration.get(field), str) and Path(configuration[field]).is_absolute(),
                    "invalid_op_configuration_path")
        self.timeout = configuration.get("health_timeout_seconds", 180)
        require(type(self.timeout) is int and 1 <= self.timeout <= 900, "invalid_op_health_timeout")
        self.command = ["docker", "--context", configuration["docker_context"]]
        self.override = json.dumps({"services": {
            configuration["service"]: {"image": configuration["image_reference"]},
        }})
        self.compose_command = [
            *self.command, "compose", "--env-file", "/dev/null", "--project-name", configuration["project"],
            "--file", configuration["compose_file"], "--file", "-",
        ]

    def call(self, arguments, *, compose=False, timeout=20):
        command = [*(self.compose_command if compose else self.command), *arguments]
        try:
            result = subprocess.run(
                command, input=self.override if compose else None, capture_output=True,
                text=True, timeout=timeout, check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise ContractError("op_operation_unavailable") from exc
        require(result.returncode == 0, "op_operation_failed")
        return result.stdout.strip()

    def check_source(self):
        configuration = self.configuration
        self.call(["info", "--format", "{{.ServerVersion}}"])
        compose = Path(configuration["compose_file"])
        require(compose.is_file() and not compose.is_symlink(), "invalid_compose_configuration")
        require(hashlib.sha256(compose.read_bytes()).hexdigest() == configuration["compose_sha256"],
                "compose_configuration_changed")

    def preflight(self):
        configuration = self.configuration
        self.check_source()
        effective = json.loads(self.call(["config", "--format", "json"], compose=True))
        require(effective.get("name") == configuration["project"], "wrong_compose_project")
        services = effective.get("services", {})
        service = services.get(configuration["service"])
        require(isinstance(service, dict) and service.get("image") == configuration["image_reference"] and
                not service.get("build") and not service.get("container_name") and
                not service.get("privileged") and not service.get("devices") and
                not service.get("network_mode") and not service.get("pid"), "unsafe_op_service")
        for port in service.get("ports", []):
            require(port.get("host_ip") in ("127.0.0.1", "::1"), "nonlocal_op_port")
        for volume in service.get("volumes", []):
            require(volume.get("type") == "volume" and volume.get("source") in effective.get("volumes", {}),
                    "unregistered_op_volume")
        for resources in (effective.get("volumes", {}), effective.get("networks", {})):
            for resource in resources.values():
                require(isinstance(resource, dict) and not resource.get("external") and
                        resource.get("name", "").startswith(configuration["project"] + "_"),
                        "shared_compose_resource")
        for mount in service.get("volumes", []):
            name = effective["volumes"][mount["source"]]["name"]
            volume = json.loads(self.call(["volume", "inspect", "--format", VOLUME_FORMAT, name]))
            require(volume.get("name") == name and volume.get("project") == configuration["project"],
                    "wrong_op_volume_owner")
        image = json.loads(self.call(["image", "inspect", "--format", IMAGE_FORMAT,
                                      configuration["image_reference"]]))
        require(image.get("image_id") == configuration["image_id"] and
                configuration["image_reference"] in (image.get("digests") or []), "cached_image_mismatch")
        artifact = private_json(configuration["artifact_receipt"])
        require(artifact.get("image_digest") == configuration["image_reference"].split("@", 1)[1],
                "artifact_digest_mismatch")
        require(artifact.get("product_version") == image.get("backend") and
                artifact.get("components") == {"backend": image.get("backend"), "web": image.get("web")},
                "image_component_mismatch")
        return artifact, image

    def prepare(self, request, output):
        validate_deployment(request, read_json(CONFIG_PATH))
        require(request["environment"] == self.configuration["environment"] and request["profile"] == "op",
                "wrong_op_environment")
        artifact, _ = self.preflight()
        validate_artifact(request, artifact)
        write_private(output, artifact)
        return artifact

    def install(self, request, artifact):
        validate_deployment(request, read_json(CONFIG_PATH))
        require(request["environment"] == self.configuration["environment"] and request["profile"] == "op",
                "wrong_op_environment")
        prepared, _ = self.preflight()
        validate_artifact(request, artifact)
        require(artifact == prepared, "prepared_artifact_changed")
        self.call([
            "up", "--detach", "--wait", "--wait-timeout", str(self.timeout),
            "--no-deps", "--no-build", "--pull", "never", self.configuration["service"],
        ], compose=True, timeout=self.timeout + 15)

    def container_state(self):
        configuration = self.configuration
        container = self.call(["ps", "--all", "--quiet", configuration["service"]], compose=True)
        require(matches(CONTAINER, container), "ambiguous_op_container")
        state = json.loads(self.call(["inspect", "--format", CONTAINER_FORMAT, container]))
        require(state.get("id") == container and state.get("project") == configuration["project"] and
                state.get("service") == configuration["service"], "wrong_op_container")
        return state

    def observe(self, environment):
        configuration = self.configuration
        require(environment == configuration["environment"], "wrong_op_environment")
        artifact, image = self.preflight()
        state = self.container_state()
        container = state["id"]
        require(state.get("image_id") == image["image_id"], "installed_image_mismatch")
        require(state.get("running") is True and state.get("oom_killed") is False and
                state.get("health") == "healthy", "op_environment_unhealthy")
        started = state.get("started_at")
        require(isinstance(started, str) and
                re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z", started), "invalid_op_start_identity")
        return {
            "environment": environment,
            "profile": "op",
            "deployment_id": "op-" + container[:16],
            "generation": hashlib.sha256((container + "\n" + started).encode()).hexdigest(),
            "product_version": artifact["product_version"],
            "image_digest": artifact["image_digest"],
            "components": artifact["components"],
            "healthy": True,
        }


class OpDeploymentCatalog:
    """Resolve preapproved revisions and observe the version actually installed."""

    def __init__(self, configuration):
        revisions = configuration.get("revisions")
        require(isinstance(revisions, dict) and bool(revisions), "empty_op_revision_catalog")
        require(not {"image_reference", "image_id", "artifact_receipt"} & configuration.keys(),
                "ambiguous_op_revision_configuration")
        self.adapters = {}
        self.images = {}
        shared = {name: value for name, value in configuration.items() if name != "revisions"}
        for revision, registered in revisions.items():
            require(matches(SHA, revision) and isinstance(registered, dict) and
                    set(registered) == {"image_reference", "image_id", "artifact_receipt"},
                    "invalid_op_revision_registration")
            adapter = OpDeployment(shared | registered)
            receipt = private_json(registered["artifact_receipt"])
            require(receipt.get("product_version") == revision, "op_revision_receipt_mismatch")
            image_id = registered["image_id"]
            require(image_id not in self.images, "ambiguous_op_revision_image")
            self.adapters[revision] = adapter
            self.images[image_id] = adapter

    def selected(self, request):
        validate_deployment(request, read_json(CONFIG_PATH))
        revision = request["product_version"]
        require(revision in self.adapters, "unregistered_op_revision")
        return self.adapters[revision]

    def prepare(self, request, output):
        return self.selected(request).prepare(request, output)

    def install(self, request, artifact):
        self.selected(request).install(request, artifact)

    def observe(self, environment):
        probe = next(iter(self.adapters.values()))
        require(environment == probe.configuration["environment"], "wrong_op_environment")
        probe.check_source()
        actual = probe.container_state()
        require(actual.get("image_id") in self.images, "unregistered_installed_op_image")
        return self.images[actual["image_id"]].observe(environment)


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
        configuration = private_json(args.configuration)
        adapter = (OpDeploymentCatalog(configuration) if "revisions" in configuration else
                   OpDeployment(configuration))
        if args.command == "prepare":
            adapter.prepare(private_json(args.request), args.output)
        elif args.command == "install":
            adapter.install(private_json(args.request), private_json(args.artifact))
        else:
            record = adapter.observe(args.environment)
            if args.output:
                write_private(args.output, record)
            else:
                print(json.dumps(record, sort_keys=True, ensure_ascii=True))
    except (ContractError, OSError, ValueError, KeyError, TypeError) as exc:
        reason = str(exc) if isinstance(exc, ContractError) else "invalid_op_deployment_input"
        print(f"Product E2E OP deployment: {reason}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
