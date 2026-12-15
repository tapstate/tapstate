#!/usr/bin/env python3
"""Observe a registered, isolated Cloud installation without changing it."""

import argparse
import json
import os
from pathlib import Path
import stat
import subprocess
import sys

from full_cdc import private_input
from plan import DIGEST, ENVIRONMENT, ContractError, matches, require
from request import installed_observation
from scenario_errors import Blocked

TARGET_FIELDS = {"api_url", "organization_id", "cluster_id", "hosted_atlas_binding_sha256"}
COMPONENTS = {"backend", "web", "console", "control-plane", "runtime"}


def registered_command(value):
    require(isinstance(value, list) and 1 <= len(value) <= 16 and
            all(isinstance(arg, str) and 0 < len(arg) <= 4096 and "\0" not in arg for arg in value) and
            Path(value[0]).is_absolute(), "invalid_cloud_observer")
    metadata = os.stat(value[0], follow_symlinks=False)
    require(stat.S_ISREG(metadata.st_mode) and metadata.st_uid in (0, os.geteuid()) and
            not metadata.st_mode & 0o022 and os.access(value[0], os.X_OK), "untrusted_cloud_observer")
    return value


class CloudObserver:
    def __init__(self, configuration):
        self.config = configuration
        require(configuration.get("profile") == "cloud" and configuration.get("nonproduction") is True and
                configuration.get("exclusive") is True, "unauthorized_cloud_environment")
        require(matches(ENVIRONMENT, configuration.get("environment")) and
                all(matches(r"[0-9a-f]{24}", configuration.get(key)) for key in ("organization_id", "cluster_id")) and
                matches(DIGEST, configuration.get("hosted_atlas_binding_sha256")), "invalid_cloud_registration")
        self.command = registered_command(configuration.get("observer_command"))

    def observe(self, environment):
        config = self.config
        require(environment == config["environment"], "wrong_cloud_environment")
        try:
            result = subprocess.run(
                [*self.command, "observe", "--organization-id", config["organization_id"],
                 "--cluster-id", config["cluster_id"]],
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                timeout=30, check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise ContractError("cloud_observation_unavailable") from exc
        require(result.returncode == 0 and len(result.stdout) <= 65536, "cloud_observation_unavailable")
        value = json.loads(result.stdout)
        require(isinstance(value, dict) and set(value) == TARGET_FIELDS | {"deployment"} and
                all(value[key] == config.get(key) for key in TARGET_FIELDS),
                "wrong_cloud_target")
        observation = installed_observation({
            "deployment": value["deployment"], "target": {key: value[key] for key in TARGET_FIELDS},
        })
        record = observation["deployment"]
        require(record["environment"] == environment and record["profile"] == "cloud" and
                COMPONENTS <= record["components"].keys(), "wrong_cloud_deployment")
        return observation


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--configuration", required=True)
    parser.add_argument("--environment", required=True)
    args = parser.parse_args(argv)
    try:
        record = CloudObserver(private_input(args.configuration)).observe(args.environment)
        print(json.dumps(record, sort_keys=True, ensure_ascii=True))
        return 0
    except (Blocked, ContractError, OSError, ValueError, TypeError, KeyError, UnicodeError):
        print("Product E2E Cloud observer: observation unavailable or invalid", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
