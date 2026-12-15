#!/usr/bin/env python3
"""Observe a registered, isolated OP installation without changing it."""

import argparse
import hashlib
import json
import re
import subprocess
import sys
from urllib.parse import urlsplit

from full_cdc import private_input
from plan import DIGEST, ENVIRONMENT, SHA, ContractError, matches, require
from request import installed_observation
from scenario_errors import Blocked

IMAGE = r"ghcr\.io/tapstate/tapstate@sha256:[0-9a-f]{64}"
CONTAINER = r"[0-9a-f]{64}"
CONTAINER_FORMAT = '''{"id":{{json .Id}},"image":{{json .Image}},"running":{{json .State.Running}},"oom":{{json .State.OOMKilled}},"health":{{if .State.Health}}{{json .State.Health.Status}}{{else}}"missing"{{end}},"started":{{json .State.StartedAt}},"project":{{json (index .Config.Labels "com.docker.compose.project")}},"service":{{json (index .Config.Labels "com.docker.compose.service")}},"network":{{json .HostConfig.NetworkMode}},"privileged":{{json .HostConfig.Privileged}},"pid":{{json .HostConfig.PidMode}},"devices":{{json .HostConfig.Devices}},"ports":{{json .NetworkSettings.Ports}},"mounts":[{{range $i, $m := .Mounts}}{{if $i}},{{end}}{"type":{{json $m.Type}},"name":{{json $m.Name}}}{{end}}]}'''
IMAGE_FORMAT = '''{"id":{{json .Id}},"digests":{{json .RepoDigests}},"backend":{{json (index .Config.Labels "org.opencontainers.image.revision")}},"web":{{json (index .Config.Labels "io.tapstate.web.revision")}}}'''
VOLUME_FORMAT = '''{"name":{{json .Name}},"project":{{json (index .Labels "com.docker.compose.project")}}}'''


class OpObserver:
    def __init__(self, configuration):
        self.config = configuration
        require(configuration.get("profile") == "op" and configuration.get("nonproduction") is True
                and configuration.get("isolated") is True and configuration.get("initialization_ready") is True,
                "unauthorized_op_environment")
        require(matches(ENVIRONMENT, configuration.get("environment")) and
                matches(r"tapstate-e2e-[a-z0-9][a-z0-9-]{0,79}", configuration.get("project")) and
                matches(ENVIRONMENT, configuration.get("service")) and
                matches(ENVIRONMENT, configuration.get("docker_context")) and
                matches(IMAGE, configuration.get("image_reference")), "invalid_op_registration")
        api = configuration.get("api_url")
        require(matches(r"http://(?:127\.0\.0\.1|\[::1\]):[1-9][0-9]{0,4}", api),
                "invalid_op_api_origin")
        url = urlsplit(api)
        require(url.port is not None, "invalid_op_api_origin")
        self.host = url.hostname
        self.port = str(url.port)

    def docker(self, *arguments):
        try:
            result = subprocess.run(
                ["docker", "--context", self.config["docker_context"], *arguments],
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                timeout=20, check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise ContractError("op_observation_unavailable") from exc
        require(result.returncode == 0 and len(result.stdout) <= 65536, "op_observation_unavailable")
        return result.stdout.decode("utf-8").strip()

    def observe(self, environment):
        config = self.config
        require(environment == config["environment"], "wrong_op_environment")
        project, service = config["project"], config["service"]
        container = self.docker("ps", "--all", "--no-trunc", "--filter",
                                "label=com.docker.compose.project=" + project, "--filter",
                                "label=com.docker.compose.service=" + service, "--format", "{{.ID}}")
        require(matches(CONTAINER, container), "ambiguous_op_container")
        state = json.loads(self.docker("inspect", "--format", CONTAINER_FORMAT, container))
        require(state.get("id") == container and state.get("project") == project and state.get("service") == service,
                "wrong_op_container")
        require(state.get("running") is True and state.get("oom") is False and state.get("health") == "healthy",
                "op_environment_unhealthy")
        require(isinstance(state.get("network"), str) and state["network"].startswith(project + "_") and
                state.get("privileged") is False and state.get("pid") == "" and not state.get("devices"),
                "unsafe_op_container")
        ports = state.get("ports")
        require(isinstance(ports, dict) and all(
            isinstance(bindings, list) and all(isinstance(binding, dict) and
            binding.get("HostIp") in ("127.0.0.1", "::1") for binding in bindings)
            for bindings in ports.values() if bindings is not None), "nonlocal_op_port")
        api_ports = ports.get("8080/tcp") or []
        require(any(binding.get("HostIp") == self.host and binding.get("HostPort") == self.port
                    for binding in api_ports), "wrong_op_api_port")
        mounts = state.get("mounts")
        require(isinstance(mounts, list), "unregistered_op_volume")
        for mount in mounts:
            require(isinstance(mount, dict) and mount.get("type") == "volume" and
                    isinstance(mount.get("name"), str) and mount["name"].startswith(project + "_"),
                    "unregistered_op_volume")
            volume = json.loads(self.docker("volume", "inspect", "--format", VOLUME_FORMAT, mount["name"]))
            require(volume.get("name") == mount["name"] and volume.get("project") == project,
                    "wrong_op_volume_owner")
        require(matches("sha256:" + DIGEST, state.get("image")), "invalid_op_image")
        image = json.loads(self.docker("image", "inspect", "--format", IMAGE_FORMAT, state["image"]))
        reference = config["image_reference"]
        require(image.get("id") == state["image"] and isinstance(image.get("digests"), list) and
                reference in image["digests"], "installed_image_mismatch")
        require(matches(SHA, image.get("backend")) and matches(SHA, image.get("web")), "invalid_op_components")
        started = state.get("started")
        require(matches(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z", started), "invalid_op_start_identity")
        return installed_observation({"target": {"api_url": config["api_url"]}, "deployment": {
            "environment": environment, "profile": "op", "deployment_id": "op-" + container[:16],
            "generation": hashlib.sha256((container + "\n" + started).encode()).hexdigest(),
            "product_version": image["backend"], "image_digest": reference.split("@", 1)[1],
            "components": {"backend": image["backend"], "web": image["web"]}, "healthy": True,
        }})


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--configuration", required=True)
    parser.add_argument("--environment", required=True)
    args = parser.parse_args(argv)
    try:
        record = OpObserver(private_input(args.configuration)).observe(args.environment)
        print(json.dumps(record, sort_keys=True, ensure_ascii=True))
        return 0
    except (Blocked, ContractError, OSError, ValueError, TypeError, KeyError, UnicodeError):
        print("Product E2E OP observer: observation unavailable or invalid", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
