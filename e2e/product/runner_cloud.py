#!/usr/bin/env python3
"""Run Cloud product cases against one job-owned installation."""

import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import stat
import subprocess
import tarfile
from tempfile import TemporaryDirectory, mkdtemp

from executor import instance_result, run
from plan import CATALOG_PATH, DIGEST, ContractError, matches, read_json, require, write_json
from request import CONFIG_PATH, IDENTITY, RUNNER_CLOUD, deployment_identity, validate_request
from store import Store

MAX_BUNDLE_BYTES = 4 * 1024 ** 3
MAX_BUNDLE_ENTRIES = 4096
MAX_DIAGNOSTIC_BYTES = 8 * 1024 ** 2
SEAL_TOOL = Path(__file__).resolve().parents[2] / "scripts" / "seal-cloud-artifact.mjs"


def file_digest(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def extract_bundle(archive, expected, bundle_dir):
    require(matches(DIGEST, expected) and archive.is_file() and not archive.is_symlink() and
            archive.stat().st_size <= MAX_BUNDLE_BYTES and file_digest(archive) == expected,
            "runner_cloud_bundle_digest_mismatch")
    seen = set()
    remaining = MAX_BUNDLE_BYTES
    with tarfile.open(archive, "r:*") as package:
        for member in package:
            relative = PurePosixPath(member.name)
            require(relative.parts and not relative.is_absolute() and ".." not in relative.parts and
                    relative not in seen and len(seen) < MAX_BUNDLE_ENTRIES, "invalid_runner_cloud_bundle_path")
            require(member.isdir() or member.isfile(), "invalid_runner_cloud_bundle_entry")
            seen.add(relative)
            target = bundle_dir.joinpath(*relative.parts)
            if member.isdir():
                target.mkdir(mode=0o700, parents=True, exist_ok=True)
            else:
                remaining -= member.size
                require(remaining >= 0, "runner_cloud_bundle_too_large")
                target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                with package.extractfile(member) as source, target.open("xb") as output:
                    shutil.copyfileobj(source, output)
                target.chmod(0o700 if member.mode & 0o100 else 0o600)
    manifest = bundle_dir / "manifest.json"
    require(manifest.is_file(), "runner_cloud_bundle_manifest_missing")
    return manifest


def blocked_report(plan, reason):
    instances = [instance for instance in plan["instances"] if instance["environment"] == RUNNER_CLOUD]
    return {
        "plan_sha256": plan["plan_sha256"], "request_key": plan["request_key"], "trigger": plan["trigger"],
        "selected": len(instances), "counts": {"blocked": len(instances)}, "passed": False,
        "results": [instance_result(instance, "blocked", reason) for instance in instances],
    }


def journal_stages(evidence):
    """Only retain stage names, never protected profiles, routes or response bodies."""
    result = {}
    for journal in sorted(evidence.glob("e2e_*/observations.ndjson")):
        try:
            if journal.is_symlink() or not journal.is_file() or journal.stat().st_size > MAX_DIAGNOSTIC_BYTES:
                continue
            events = [json.loads(line) for line in journal.read_text().splitlines()]
        except (OSError, ValueError):
            continue
        if not events or not isinstance(events[0], dict):
            continue
        identity = events[0].get("instance_id")
        if not matches(r"pipeline\.(?:full-cdc|web-delivery)/cloud-local", identity):
            continue
        result[identity] = [event["stage"] for event in events if isinstance(event, dict) and
                            matches(r"[a-z][a-z0-9_]{0,63}", event.get("stage"))]
    return result


def artifact_transform(mode, source, destination, context, key):
    subprocess.run(["node", str(SEAL_TOOL), mode, "--input", str(source), "--output", str(destination),
                    "--context", context], env={**os.environ, "CLOUD_ARTIFACT_KEY": key},
                   check=True, capture_output=True, timeout=120)


def seal_failure_evidence(root, destination, execution_id, key):
    paths = sorted(root.glob("evidence/e2e_*/observations.ndjson*"))
    paths.extend(root / "fixture" / "diagnostics" / name for name in
                 ("cluster.log", "control-plane.log", "console.log", "webdriver.log", "compose.log"))
    with TemporaryDirectory(prefix="snapshot-", dir=root) as folder:
        package = Path(folder) / "evidence.tar.gz"
        included = 0
        with tarfile.open(package, "w:gz") as archive:
            for source in paths:
                if source.name not in {"observations.ndjson", "observations.ndjson.png", "cluster.log",
                                       "control-plane.log", "console.log", "webdriver.log", "compose.log"}:
                    continue
                if source.resolve() != source or not source.is_file():
                    continue
                metadata = source.lstat()
                if not stat.S_ISREG(metadata.st_mode) or metadata.st_size > MAX_DIAGNOSTIC_BYTES:
                    continue
                archive.add(source, arcname=source.relative_to(root), recursive=False)
                included += 1
        if not included:
            return "none"
        context = f"tapstate/tapstate:{execution_id}:product-e2e-runner-cloud-evidence"
        artifact_transform("seal", package, destination, context, key)
    return "sealed"


def execute(plan, archive, digest, temp, execution_id, *, factory=None, snapshot=None):
    validate_request(plan, read_json(CATALOG_PATH), read_json(CONFIG_PATH))
    require(RUNNER_CLOUD in plan["environments"] and matches(IDENTITY, execution_id), "invalid_runner_cloud_request")
    if not archive or not digest:
        return blocked_report(plan, "runner_cloud_bundle_unavailable")
    root = Path(mkdtemp(prefix="product-e2e-cloud-", dir=temp)).resolve()
    bundle = root / "bundle"
    bundle.mkdir(mode=0o700)
    evidence = root / "evidence"
    evidence.mkdir(mode=0o700)
    fixture = None
    started = False
    result = blocked_report(plan, "runner_cloud_bootstrap_failed")
    try:
        manifest = extract_bundle(Path(archive), digest, bundle)
        if factory is None:
            from runner_cloud_fixture import Fixture
            factory = Fixture
        fixture = factory(manifest, file_digest(manifest), plan["runner_cloud_version"], root / "fixture",
                          execution_id)
        profile, installed = fixture.start()
        started = True
        deployment_identity(installed)
        require(installed["environment"] == RUNNER_CLOUD and installed["profile"] == "cloud" and
                installed["product_version"] == plan["runner_cloud_version"], "runner_cloud_installation_mismatch")
        store = Store(root / "state.sqlite")
        owner = store.begin(RUNNER_CLOUD, plan["request_key"], "deployment")
        store.install(RUNNER_CLOUD, owner, installed)
        config = {"driver_sha": plan["driver_sha"], "environments": {
            RUNNER_CLOUD: {"profile": str(profile), "observer": []},
        }}
        result = run(store, plan, config, evidence, runner_cloud=True, observe=lambda _: fixture.observe())
    except (ContractError, KeyError, TypeError, OSError, ValueError, subprocess.SubprocessError, tarfile.TarError):
        phase = "runner_cloud_observation_unavailable" if started else "runner_cloud_bootstrap_failed"
        result = blocked_report(plan, phase)
    finally:
        retained = "none"
        if not result["passed"] and snapshot is not None:
            try:
                retained = snapshot(root)
            except (OSError, ValueError, subprocess.SubprocessError, tarfile.TarError):
                retained = "unavailable"
        cleanup = "confirmed" if started else "runner_reclaim"
        if started:
            try:
                fixture.stop()
            except (ContractError, OSError, ValueError, subprocess.SubprocessError):
                cleanup = "unconfirmed"
    result["runner_cleanup"] = cleanup
    result["failure_evidence"] = retained
    result["observed_stages"] = journal_stages(evidence)
    if cleanup == "unconfirmed":
        result["passed"] = False
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("--sealed-bundle", type=Path)
    parser.add_argument("--dependencies-unavailable", action="store_true")
    parser.add_argument("--temp", type=Path, required=True)
    parser.add_argument("--execution-id", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--sealed-evidence-output", type=Path)
    arguments = parser.parse_args()
    os.umask(0o077)
    plan = read_json(arguments.plan)
    validate_request(plan, read_json(CATALOG_PATH), read_json(CONFIG_PATH))
    bundle = plan.get("runner_cloud_bundle")
    sealed = arguments.sealed_bundle
    key = os.environ.pop("CLOUD_ARTIFACT_KEY", "")
    if arguments.dependencies_unavailable:
        result = blocked_report(plan, "runner_cloud_driver_dependencies_unavailable")
    elif bundle and sealed and sealed.is_file() and key:
        try:
            require(not sealed.is_symlink() and sealed.stat().st_size <= MAX_BUNDLE_BYTES and
                    file_digest(sealed) == bundle["sha256"], "runner_cloud_bundle_digest_mismatch")
            context = f"tapstate/tapstate:{bundle['run_id']}:product-e2e-cloud-fixture"
            with TemporaryDirectory(prefix="product-e2e-open-", dir=arguments.temp) as folder:
                archive = Path(folder) / "fixture.tar.gz"
                artifact_transform("open", sealed, archive, context, key)
                snapshot = None
                if arguments.sealed_evidence_output:
                    def snapshot(root):
                        return seal_failure_evidence(root, arguments.sealed_evidence_output, arguments.execution_id, key)
                result = execute(plan, archive, file_digest(archive), arguments.temp, arguments.execution_id,
                                 snapshot=snapshot)
        except (ContractError, OSError, subprocess.SubprocessError):
            result = blocked_report(plan, "runner_cloud_bundle_open_failed")
    else:
        result = execute(plan, None, None, arguments.temp, arguments.execution_id)
    result["execution_id"] = arguments.execution_id
    write_json(arguments.output, result)
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
