#!/usr/bin/env python3
"""Run fixed-image OP product checks in one GitHub-hosted Linux job."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import time

from executor import instance_result, run
from full_cdc import execute as full_cdc
from plan import CATALOG_PATH, DIGEST, SHA, ContractError, matches, read_json, require
from request import CONFIG_PATH, create_request, installed_observation, validate_request
from store import Store

IMAGE_PREFIX = "ghcr.io/tapstate/tapstate@"
PROJECT = r"tapstate-e2e-op-[a-f0-9]{16}"
GATEWAY = """events { worker_connections 128; }
http {
  client_max_body_size 512m;
  server {
    listen 18080;
    location / {
      proxy_pass http://127.0.0.1:8080;
      proxy_set_header Host $http_host;
      proxy_set_header Origin $http_origin;
      proxy_request_buffering off;
      proxy_buffering off;
    }
  }
}
"""


def save_private(path, data):
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(descriptor, "w") as stream:
        json.dump(data, stream, indent=2, sort_keys=True)
        stream.write("\n")


def validate_artifact(artifact):
    require(isinstance(artifact, dict) and matches(SHA, artifact.get("product_version")) and
            matches("sha256:" + DIGEST, artifact.get("image_digest")), "invalid_op_artifact")
    components = artifact.get("components")
    require(isinstance(components, dict) and set(components) == {"backend", "web"} and components.get("backend") == artifact["product_version"] and
            matches(SHA, components.get("web")), "invalid_op_artifact_components")
    return artifact


def mongo_service(name, replica):
    command = ["--replSet", replica, "--bind_ip_all", "--wiredTigerCacheSizeGB", "0.25"]
    check = ("try { rs.status().ok } catch (e) { rs.initiate({ _id: '" + replica +
             "', members: [{ _id: 0, host: '" + name + ":27017' }] }) }; "
             "if (!db.hello().isWritablePrimary) { quit(1) }")
    return {
        "image": "mongo:7.0", "command": command, "mem_limit": "512m",
        "volumes": [name + ":/data/db"],
        "healthcheck": {"test": ["CMD", "mongosh", "--quiet", "--eval", check],
                        "interval": "3s", "timeout": "10s", "retries": 40, "start_period": "20s"},
    }


def compose_configuration(image, password):
    mongo = mongo_service("mongo", "rs0")
    destination = mongo_service("destination", "e2eDestination")
    destination["ports"] = ["127.0.0.1::27017"]
    return {
        "services": {
            "mongo": mongo,
            "destination": destination,
            "mysql": {
                "image": "mysql:8.0", "mem_limit": "512m",
                "command": ["--server-id=1", "--log-bin=mysql-bin", "--binlog-format=ROW",
                            "--gtid-mode=ON", "--enforce-gtid-consistency=ON"],
                "environment": {"MYSQL_ROOT_PASSWORD": password, "MYSQL_ROOT_HOST": "%", "MYSQL_DATABASE": "appdb"},
                "ports": ["127.0.0.1::3306"], "volumes": ["mysql:/var/lib/mysql"],
                "healthcheck": {"test": ["CMD-SHELL", "MYSQL_PWD=$$MYSQL_ROOT_PASSWORD mysqladmin ping -h 127.0.0.1 -uroot --silent"],
                                "interval": "3s", "timeout": "10s", "retries": 40, "start_period": "30s"},
            },
            "server": {
                "image": image, "mem_limit": "2560m", "cpus": 2,
                "depends_on": {"mongo": {"condition": "service_healthy"}},
                "environment": {
                    "TAPSTATE_INSTALLATION_DIRECTORY": "/var/lib/tapstate/installation",
                    "TAPSTATE_BROWSER_AUTH_ALLOW_INSECURE_LOOPBACK": "true",
                    "TAPSTATE_TELEMETRY_URL": "http://127.0.0.1:1/e",
                    "TAPSTATE_TELEMETRY_CHANNEL": "internal",
                    "JAVA_TOOL_OPTIONS": "-Xms192m -Xmx640m -XX:+UseSerialGC -XX:MaxDirectMemorySize=192m -Xss512k -XX:ActiveProcessorCount=2",
                },
                "volumes": ["installation:/var/lib/tapstate"],
                "ports": ["127.0.0.1::18080"], "stop_grace_period": "30s",
            },
            "browser-gateway": {
                "image": "nginx:1.27.5-alpine", "mem_limit": "32m", "network_mode": "service:server",
                "depends_on": {"server": {"condition": "service_healthy"}},
                "entrypoint": ["/bin/sh", "-ec"],
                "command": ["printf '%s' " + "'" + GATEWAY.replace("$", "$$") + "' > /tmp/e2e-nginx.conf; exec nginx -c /tmp/e2e-nginx.conf -g 'daemon off;'"],
            },
        },
        "volumes": {name: {} for name in ("mongo", "destination", "mysql", "installation")},
    }


class OpFixture:
    def __init__(self, root, artifact):
        self.root = root
        self.artifact = validate_artifact(artifact)
        self.project = "tapstate-e2e-op-" + secrets.token_hex(8)
        self.image = IMAGE_PREFIX + artifact["image_digest"]
        self.password = secrets.token_hex(24)
        self.admin = secrets.token_hex(24)
        self.compose_file = root / "compose.json"
        save_private(self.compose_file, compose_configuration(self.image, self.password))
        save_private(root / "resources.json", {"project": self.project, "image": self.image})
        self.container = None
        self.api_url = None

    def call(self, *command, data=None, timeout=180):
        result = subprocess.run(command, input=data, text=True, capture_output=True, timeout=timeout)
        if result.returncode:
            with (self.root / "commands.log").open("a") as stream:
                stream.write(result.stderr[-65536:] + "\n")
            raise ContractError("op_runner_command_failed")
        return result.stdout.strip()

    def docker(self, *args, **kwargs):
        return self.call("docker", *args, **kwargs)

    def compose(self, *args, **kwargs):
        return self.docker("compose", "-p", self.project, "-f", str(self.compose_file), *args, **kwargs)

    def server_http(self, url, payload=None):
        command = ["exec", "-T", "server", "curl", "-fsS", "--max-time", "15"]
        if payload is not None:
            command += ["-H", "Content-Type: application/json", "--data-binary", "@-"]
        return json.loads(self.compose(*command, url, data=json.dumps(payload) if payload is not None else None) or "{}")

    def wait_entry(self, expected):
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            try:
                value = self.server_http("http://127.0.0.1:8080/auth/storage-entry")
                if value.get("entry") == expected and (expected != "LOGIN" or value.get("businessReady") is True):
                    return
            except (ContractError, ValueError, subprocess.SubprocessError):
                pass
            time.sleep(2)
        raise ContractError("op_runner_initialization_unavailable")

    def port(self, service, internal):
        value = self.compose("port", service, str(internal))
        require(matches(r"127\.0\.0\.1:[1-9][0-9]{0,4}", value), "invalid_op_runner_port")
        return int(value.rsplit(":", 1)[1])

    def start(self):
        self.docker("info", "--format", "{{.ServerVersion}}", timeout=20)
        self.compose("pull", timeout=600)
        self.compose("run", "--rm", "--no-deps", "--pull", "never", "-T", "--entrypoint", "sh", "server", "-ec",
                     'dir=$TAPSTATE_INSTALLATION_DIRECTORY; test ! -d "$dir"; '
                     'java -jar /opt/tapstate/tapstate.jar installation --initialize "--tapstate.installation.directory=$dir"')
        self.compose("up", "-d", "--no-build", "--pull", "never", "--wait", "--wait-timeout", "180", timeout=300)
        self.container = self.compose("ps", "-q", "server")
        require(matches(r"[0-9a-f]{64}", self.container), "invalid_op_runner_container")
        self.wait_entry("SETUP_REQUIRED")
        stage = json.loads(self.compose("exec", "-T", "server", "sh", "-ec", 'cat "$TAPSTATE_INSTALLATION_DIRECTORY/stage.json"'))
        management = stage["managementUrl"]
        require(matches(r"http://127\.0\.0\.1:[1-9][0-9]{0,4}", management), "invalid_op_management_url")
        state = self.server_http(management + "/api/storage/status", {})
        request = {"operationId": state["operationId"], "generation": state["setupGeneration"], "candidate": {
            name: {"kind": "MONGODB", "database": database,
                   "uri": "mongodb://mongo:27017/" + database + "?directConnection=true"}
            for name, database in (("configuration", "tapstate_config"), ("cache", "tapstate_cache"), ("master", "views"))
        }}
        tested = self.server_http(management + "/api/storage/test", {**request, "layer": "CACHE", "acceptCacheProfile": True})
        self.server_http(management + "/api/storage/setup/commit", {**request, "testStamps": {"CACHE": tested["testStamp"]}})
        self.wait_entry("FIRST_ADMIN_REQUIRED")
        self.server_http(management + "/installation/first-admin", {"username": "e2e-admin", "password": self.admin})
        self.wait_entry("LOGIN")
        self.api_url = "http://127.0.0.1:" + str(self.port("server", 18080))
        profile = {
            "api_url": self.api_url, "username": "e2e-admin", "password": self.admin,
            "mysql_control": {"host": "mysql", "port": 3306, "database": "appdb", "username": "root", "password": self.password},
            "mysql_fixture": {"host": "127.0.0.1", "port": self.port("mysql", 3306), "database": "appdb", "user": "root", "password": self.password},
            "mongo_control_uri": "mongodb://destination:27017/e2e_destination?directConnection=true",
            "mongo_observer_uri": "mongodb://127.0.0.1:" + str(self.port("destination", 27017)) + "/e2e_destination?directConnection=true",
        }
        save_private(self.root / "profile.json", profile)
        return self.root / "profile.json"

    def observe(self, _):
        state = json.loads(self.docker("inspect", self.container))[0]
        require(state["Config"]["Labels"].get("com.docker.compose.project") == self.project and
                state["Config"]["Labels"].get("com.docker.compose.service") == "server", "wrong_op_runner_container")
        image = json.loads(self.docker("image", "inspect", self.image))[0]
        require(state["Image"] == image["Id"] and self.image in image.get("RepoDigests", []), "wrong_op_runner_image")
        labels = image["Config"]["Labels"]
        require(labels.get("org.opencontainers.image.revision") == self.artifact["product_version"] and
                labels.get("io.tapstate.web.revision") == self.artifact["components"]["web"], "wrong_op_runner_components")
        require(state["State"]["Running"] is True and state["State"].get("OOMKilled") is False and
                state["State"].get("Health", {}).get("Status") == "healthy", "op_runner_unhealthy")
        bound = state["NetworkSettings"]["Ports"]["18080/tcp"]
        require(len(bound) == 1 and bound[0]["HostIp"] == "127.0.0.1" and
                self.api_url == "http://127.0.0.1:" + bound[0]["HostPort"], "wrong_op_runner_endpoint")
        self.wait_entry("LOGIN")
        return installed_observation({"target": {"api_url": self.api_url}, "deployment": {
            "environment": "op-e2e", "profile": "op", "deployment_id": "op-" + self.container[:16],
            "generation": hashlib.sha256((self.container + "\n" + state["State"]["StartedAt"]).encode()).hexdigest(),
            "product_version": self.artifact["product_version"],
            "image_digest": self.artifact["image_digest"],
            "components": self.artifact["components"], "healthy": True,
        }})

    def stop(self):
        require(matches(PROJECT, self.project), "invalid_op_runner_owner")
        self.compose("down", "--volumes", "--remove-orphans", "--timeout", "30", timeout=180)
        remaining = self.docker("ps", "-aq", "--filter", "label=com.docker.compose.project=" + self.project)
        volumes = self.docker("volume", "ls", "-q", "--filter", "label=com.docker.compose.project=" + self.project)
        require(not remaining and not volumes, "op_runner_cleanup_unverified")


def execute(plan, artifact, directory, fixture_class=OpFixture):
    validate_request(plan, read_json(CATALOG_PATH), read_json(CONFIG_PATH))
    validate_artifact(artifact)
    require(plan["environments"] == ["op-e2e"] and plan["expected_version"] == artifact["product_version"],
            "wrong_op_runner_request")
    require(directory.is_absolute() and directory.is_dir() and not directory.is_symlink() and
            directory.stat().st_uid == os.geteuid() and not directory.stat().st_mode & 0o077,
            "unsafe_op_runner_directory")
    save_private(directory / "plan.json", plan)
    fixture = None
    cleanup = "not_started"
    report = None
    reason = "environment_preparation_unavailable"
    try:
        fixture = fixture_class(directory, artifact)
        profile = fixture.start()
        config = {"driver_sha": plan["driver_sha"], "environments": {"op-e2e": {
            "edition": "op", "nonproduction": True, "exclusive": True,
            "profile": str(profile), "observer": ["/protected/op-runner-observer"],
        }}}
        report = run(Store(directory / "state.sqlite"), plan, config, directory,
                     drivers={"pipeline.full-cdc": full_cdc}, observe=fixture.observe)
    except ContractError as exc:
        if matches(r"[a-z][a-z0-9_]{0,80}", str(exc)):
            reason = str(exc)
    except (KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError):
        pass
    finally:
        if fixture is not None:
            try:
                logs = fixture.compose("logs", "--no-color", "--tail", "400", timeout=30)
                (directory / "container-logs.txt").write_text(logs, encoding="utf-8")
            except (ContractError, OSError, subprocess.SubprocessError):
                pass
            try:
                fixture.stop()
                cleanup = "verified"
            except (ContractError, OSError, subprocess.SubprocessError):
                cleanup = "unverified"
    if report is None:
        report = {
            "request_key": plan["request_key"], "plan_sha256": plan["plan_sha256"], "driver_sha": plan["driver_sha"],
            "trigger": "manual", "test_config": plan["test_config"], "main_sha": plan["main_sha"],
            "expected_version": plan["expected_version"], "selected": len(plan["instances"]), "passed": False,
            "counts": {"blocked": len(plan["instances"])},
            "results": [instance_result(instance, "blocked", reason) for instance in plan["instances"]],
        }
    report["runner"] = {"edition": "op", "mode": "version",
                        "artifact": {key: artifact[key] for key in ("product_version", "image_digest", "components")},
                        "cleanup": cleanup}
    if cleanup != "verified":
        report["passed"] = False
    save_private(directory / "result.json", report)
    return report


def cleanup_directory(directory):
    require(directory.is_absolute() and directory.is_dir() and not directory.is_symlink() and
            directory.stat().st_uid == os.geteuid() and not directory.stat().st_mode & 0o077,
            "unsafe_op_runner_directory")
    resources = read_json(directory / "resources.json")
    require(matches(PROJECT, resources.get("project")), "invalid_op_runner_owner")
    fixture = object.__new__(OpFixture)
    fixture.root = directory
    fixture.project = resources["project"]
    fixture.compose_file = directory / "compose.json"
    fixture.stop()
    return {"edition": "op", "cleanup": "verified"}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan")
    parser.add_argument("--artifact")
    parser.add_argument("--cleanup", action="store_true")
    parser.add_argument("--version")
    parser.add_argument("--request-id")
    parser.add_argument("--driver-sha")
    parser.add_argument("--test-config", default="api")
    parser.add_argument("--scenarios", default="")
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    os.umask(0o077)
    try:
        if args.cleanup:
            require(not any((args.plan, args.artifact, args.version, args.request_id, args.driver_sha, args.scenarios)),
                    "conflicting_op_runner_inputs")
            print(json.dumps(cleanup_directory(args.output_dir.absolute())))
            return 0
        require(args.artifact is not None, "missing_op_runner_artifact")
        artifact = validate_artifact(read_json(args.artifact))
        if args.plan:
            require(not any((args.request_id, args.driver_sha, args.version, args.scenarios)), "conflicting_op_runner_inputs")
            plan = read_json(args.plan)
        else:
            require(matches(r"v?[0-9]+\.[0-9]+\.[0-9]+", args.version) and
                    artifact.get("version") == args.version.removeprefix("v"), "unresolved_op_runner_version")
            plan = create_request(read_json(CATALOG_PATH), read_json(CONFIG_PATH), request_id=args.request_id,
                                  driver_sha=args.driver_sha, environment="op-e2e", test_config=args.test_config,
                                  expected_version=artifact["product_version"],
                                  scenarios=args.scenarios.split(",") if args.scenarios else ())
        args.output_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
        report = execute(plan, artifact, args.output_dir.absolute())
        print(json.dumps(report, indent=2, ensure_ascii=True))
        return 0 if report["passed"] else 1
    except (ContractError, KeyError, OSError, TypeError, ValueError):
        print("Product E2E OP runner: protected request or artifact unavailable", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
