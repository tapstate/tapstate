#!/usr/bin/env python3
"""Consume a pinned real Cloud stack bundle inside one Linux runner job.

The bundle producer must package the real Control Plane, Console and Cluster,
their bootstrap procedure, and isolated dependencies. The SDK wire smoke peer
does not implement this interface. Missing bundles block execution.

A bundle manifest has schema=1, kind=real-cloud-stack, components containing
backend/web/console/control-plane/runtime revisions, entrypoint, and files.
Files maps relative bundle paths to SHA-256 values. The entrypoint is one of
those files. Its start/observe/stop commands receive --run-root, --execution-id,
--expected-backend, --output and --manifest. Only the bundle may manage the
resources it records under that root. Start performs real bootstrap and emits
the same observation as observe. Stop emits execution_id and stopped=true.

An observation contains execution_id, deployment, profile and storage_kind.
Profile is a relative, owner-only JSON file under run-root. Deployment uses the
installed-product identity contract. Runner storage_kind is local-mongo.
Readback evidence identifies this runner fixture and never grants a case pass.
"""

import argparse
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import uuid

from plan import ContractError, DIGEST, SHA, fingerprint, matches, read_json, require
from request import deployment_identity


COMPONENTS = {"backend", "web", "console", "control-plane", "runtime"}
EXECUTION = r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}"
MARKER = "fixture-owner.json"


def safe_path(value):
    path = Path(value)
    require(path.is_absolute() and path == Path(os.path.abspath(path)), "invalid_fixture_path")
    for ancestor in (path, *path.parents):
        require(not ancestor.is_symlink(), "linked_fixture_path")
    return path


def child(root, value):
    require(isinstance(value, str) and value and not Path(value).is_absolute()
            and ".." not in Path(value).parts, "invalid_fixture_relative_path")
    path = safe_path(root / value)
    require(path != root and path.is_relative_to(root), "invalid_fixture_relative_path")
    return path


def owned_file(path, *, private=False):
    info = os.stat(path, follow_symlinks=False)
    require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid()
            and not info.st_mode & (0o077 if private else 0o022), "untrusted_fixture_file")
    return info


def digest(path):
    owned_file(path)
    with path.open("rb") as stream:
        value = hashlib.sha256()
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            value.update(chunk)
        return value.hexdigest()


def save(path, value, *, replace=False):
    temporary = path.with_name(path.name + ".pending") if replace else path
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "w") as stream:
        json.dump(value, stream, sort_keys=True)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    if replace:
        owned_file(path, private=True)
        os.replace(temporary, path)


def bundle(manifest_path, expected_backend, expected_bundle):
    require(matches(SHA, expected_backend) and matches(DIGEST, expected_bundle), "invalid_fixture_revision")
    manifest_path = safe_path(manifest_path)
    require(digest(manifest_path) == expected_bundle, "fixture_bundle_digest_mismatch")
    value = read_json(manifest_path)
    require(isinstance(value, dict) and set(value) == {"schema", "kind", "components", "entrypoint", "files"}
            and value["schema"] == 1 and value["kind"] == "real-cloud-stack", "invalid_fixture_bundle")
    revisions = value["components"]
    require(isinstance(revisions, dict) and set(revisions) == COMPONENTS
            and all(matches(SHA, revision) for revision in revisions.values())
            and revisions["backend"] == expected_backend and revisions["runtime"] == expected_backend,
            "fixture_bundle_revision_mismatch")
    files = value["files"]
    require(isinstance(files, dict) and 1 <= len(files) <= 2048
            and value["entrypoint"] in files, "invalid_fixture_bundle_files")
    for relative, expected in files.items():
        require(matches(DIGEST, expected), "invalid_fixture_file_digest")
        require(digest(child(manifest_path.parent, relative)) == expected, "fixture_file_digest_mismatch")
    actual = set()
    for path in manifest_path.parent.rglob("*"):
        require(len(actual) <= 2048 and not path.is_symlink(), "invalid_fixture_bundle_contents")
        if path.is_file():
            actual.add(path.relative_to(manifest_path.parent).as_posix())
    require(actual == set(files) | {manifest_path.name}, "unlisted_fixture_bundle_file")
    executable = child(manifest_path.parent, value["entrypoint"])
    require(os.access(executable, os.X_OK), "fixture_bundle_not_executable")
    return value, executable


def loopback_origin(value, aliases=()):
    from urllib.parse import urlsplit

    require(isinstance(value, str), "invalid_fixture_origin")
    parsed = urlsplit(value)
    require(parsed.scheme in ("http", "https") and parsed.hostname and parsed.port
            and parsed.username is None and parsed.password is None
            and parsed.path in ("", "/") and not parsed.query and not parsed.fragment,
            "invalid_fixture_origin")
    local = parsed.hostname == "localhost" or parsed.hostname in aliases
    try:
        local = local or ipaddress.ip_address(parsed.hostname).is_loopback
    except ValueError:
        pass
    require(local, "nonlocal_fixture_origin")


def local_database_host(host, port):
    require(isinstance(host, str) and host and type(port) is int and 1 <= port <= 65535,
            "invalid_fixture_database_endpoint")
    try:
        local = ipaddress.ip_address(host).is_loopback
    except ValueError:
        local = host.lower() == "localhost"
    require(local, "nonlocal_fixture_database")


def local_mongo_database(uri):
    from urllib.parse import parse_qs, urlsplit

    require(isinstance(uri, str), "invalid_fixture_target_configuration")
    try:
        target = urlsplit(uri)
    except ValueError as exc:
        raise ContractError("invalid_fixture_target_configuration") from exc
    require(target.scheme == "mongodb" and target.netloc and target.path not in ("", "/") and
            not target.fragment, "invalid_fixture_target_configuration")
    database = target.path.removeprefix("/")
    require(matches(r"[A-Za-z_][A-Za-z0-9_-]{0,62}", database), "invalid_fixture_target_database")
    options = parse_qs(target.query, keep_blank_values=True)
    require(not any(option.lower().startswith(("proxy", "srv")) for option in options),
            "redirected_fixture_database")
    seeds = target.netloc.rsplit("@", 1)[-1].split(",")
    for host in seeds:
        try:
            endpoint = urlsplit("mongodb://" + host)
            hostname, port = endpoint.hostname, endpoint.port or 27017
        except ValueError as exc:
            raise ContractError("invalid_fixture_target_configuration") from exc
        local_database_host(hostname, port)
    direct_values = [value.lower() for key, values in options.items() if key.lower() == "directconnection"
                     for value in values]
    require(len(seeds) == 1 and direct_values == ["true"], "runner_fixture_requires_direct_mongo")
    return database


def local_target_configuration(configuration, expected_database=None):
    """Require a real managed-target readback with a visible local Mongo endpoint."""
    require(isinstance(configuration, dict), "invalid_fixture_target_configuration")
    database = local_mongo_database(configuration.get("uri"))
    require(configuration.get("database") in (None, database), "fixture_target_database_mismatch")
    require(expected_database in (None, database), "fixture_target_database_mismatch")
    return database


def local_observers(profile, storage_kind):
    require(storage_kind == "local-mongo", "runner_fixture_requires_local_storage")
    mysql = profile.get("mysql_fixture")
    control = profile.get("mysql_control")
    require(isinstance(mysql, dict) and isinstance(control, dict), "invalid_fixture_source_configuration")
    require(set(mysql) <= {"host", "port", "database", "user", "password", "charset"} and
            set(control) <= {"host", "port", "database", "username", "password"},
            "unsupported_fixture_source_configuration")
    for settings in (mysql, control):
        local_database_host(settings.get("host"), settings.get("port"))
    require(isinstance(mysql.get("database"), str) and mysql["database"] and
            mysql["database"] == control.get("database"), "fixture_source_database_mismatch")
    observed_database = local_mongo_database(profile.get("mongo_observer_uri"))
    require(local_mongo_database(profile.get("mongo_control_uri")) == observed_database,
            "fixture_target_database_mismatch")
    require(profile.get("managed_target_database") in (None, observed_database), "fixture_target_database_mismatch")


def observation(root, value, manifest, execution_id):
    require(isinstance(value, dict) and set(value) == {"execution_id", "deployment", "profile", "storage_kind"}
            and value["execution_id"] == execution_id, "invalid_fixture_observation")
    require(value["storage_kind"] == "local-mongo", "runner_fixture_requires_local_storage")
    installed = deployment_identity(value["deployment"])
    require(installed["profile"] == "cloud" and installed["environment"] == "cloud-runner"
            and installed["components"] == manifest["components"],
            "fixture_installed_revision_mismatch")
    profile_path = child(root, value["profile"])
    owned_file(profile_path, private=True)
    profile = read_json(profile_path)
    require(isinstance(profile, dict) and profile.get("account_kind") == "test", "invalid_fixture_test_account")
    for field in ("organization_id", "cluster_id"):
        require(matches(r"[0-9a-f]{24}", profile.get(field)), "invalid_fixture_cloud_identity")
    fixture = profile.get("local_fixture")
    require(isinstance(fixture, dict), "missing_runner_fixture_identity")
    aliases = fixture.get("aliases")
    allowed = {"dev.cloud.tapstate.com", profile["cluster_id"] + ".dev.cloud.tapstate.com"}
    require(isinstance(aliases, list) and all(isinstance(alias, str) for alias in aliases)
            and set(aliases) <= allowed, "invalid_fixture_aliases")
    ca_file = safe_path(fixture.get("ca_file", ""))
    require(ca_file.is_relative_to(root), "external_fixture_certificate")
    owned_file(ca_file)
    for field in ("api_url", "console_url", "control_plane_url"):
        loopback_origin(profile.get(field), aliases)
    if "browser_control_plane_url" in profile:
        loopback_origin(profile["browser_control_plane_url"], aliases)
    require(profile["control_plane_url"].startswith("http://127.0.0.1:"), "invalid_fixture_control_origin")
    if "webdriver_url" in profile:
        from urllib.parse import urlsplit
        driver = urlsplit(profile["webdriver_url"])
        require(driver.path in ("", "/", "/wd/hub", "/wd/hub/"), "invalid_fixture_webdriver")
        loopback_origin(driver._replace(path="").geturl())
    local_observers(profile, value["storage_kind"])
    return installed, profile_path


def operate(action, manifest_path, expected_bundle, expected_backend, root, execution_id, timeout):
    require(sys.platform.startswith("linux"), "runner_fixture_requires_linux")
    require(action in ("start", "observe", "stop") and matches(EXECUTION, execution_id), "invalid_fixture_operation")
    require(type(timeout) is int and 1 <= timeout <= 900, "invalid_fixture_timeout")
    manifest, executable = bundle(manifest_path, expected_backend, expected_bundle)
    root = safe_path(root)
    identity = {"schema": 1, "execution_id": execution_id, "bundle_sha256": expected_bundle,
                "backend_sha": expected_backend}
    if action == "start":
        root.mkdir(mode=0o700)
        save(root / MARKER, identity)
    else:
        owned_file(root / MARKER, private=True)
        require(read_json(root / MARKER) == identity, "fixture_ownership_mismatch")
    require(root.stat().st_uid == os.geteuid() and stat.S_IMODE(root.stat().st_mode) == 0o700,
            "untrusted_fixture_root")
    operation = action + ("-" + uuid.uuid4().hex if action == "observe" else "")
    receipt = root / (operation + "-receipt.json")
    require(not receipt.exists() and not receipt.is_symlink(), "fixture_operation_already_requested")
    save(root / (operation + "-requested.json"), identity)
    environment = {name: os.environ[name] for name in ("PATH", "HOME", "LANG", "TMPDIR", "XDG_RUNTIME_DIR")
                   if name in os.environ}
    if os.environ.get("DOCKER_HOST"):
        require(os.environ["DOCKER_HOST"].startswith("unix://"), "nonlocal_fixture_docker")
        environment["DOCKER_HOST"] = os.environ["DOCKER_HOST"]
    try:
        result = subprocess.run([str(executable), action, "--run-root", str(root), "--execution-id", execution_id,
                                 "--expected-backend", expected_backend, "--output", str(receipt),
                                 "--manifest", str(manifest_path)], cwd=root, env=environment,
                                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                timeout=timeout, check=False)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise ContractError("runner_fixture_operation_unknown") from exc
    require(result.returncode == 0, "runner_fixture_operation_failed")
    owned_file(receipt, private=True)
    value = read_json(receipt)
    if action == "stop":
        require(value == {"execution_id": execution_id, "stopped": True}, "fixture_stop_unconfirmed")
        return {"execution_id": execution_id, "scope": "runner-cloud-fixture", "stopped": True}
    installed, profile = observation(root, value, manifest, execution_id)
    if action == "observe":
        owned_file(root / "start-receipt.json", private=True)
        baseline = read_json(root / "start-receipt.json")
        require(value == baseline, "runner_fixture_changed")
    return {"execution_id": execution_id, "scope": "runner-cloud-fixture", "profile": str(profile),
            "storage_kind": value["storage_kind"], "deployment": installed,
            "observation_sha256": fingerprint(value)}


class Fixture:
    """One job-owned real Cloud stack with a frozen bundle and installation."""

    def __init__(self, manifest_path, bundle_sha256, expected_backend, run_root, execution_id, timeout=300):
        self.arguments = (manifest_path, bundle_sha256, expected_backend, run_root, execution_id, timeout)

    def start(self):
        value = operate("start", *self.arguments)
        return Path(value["profile"]), value["deployment"]

    def observe(self):
        return operate("observe", *self.arguments)["deployment"]

    def stop(self):
        return operate("stop", *self.arguments)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("start", "observe", "stop"))
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--bundle-sha256", required=True)
    parser.add_argument("--expected-backend", required=True)
    parser.add_argument("--run-root", required=True)
    parser.add_argument("--execution-id", required=True)
    parser.add_argument("--timeout", type=int, default=300)
    args = parser.parse_args(argv)
    try:
        value = operate(args.action, args.manifest, args.bundle_sha256, args.expected_backend,
                        args.run_root, args.execution_id, args.timeout)
    except (ContractError, KeyError, TypeError, ValueError, OSError) as exc:
        reason = str(exc) if isinstance(exc, ContractError) else "invalid_runner_fixture_input"
        print(json.dumps({"status": "blocked", "reason": reason}), file=sys.stderr)
        return 2
    print(json.dumps(value, ensure_ascii=True, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
