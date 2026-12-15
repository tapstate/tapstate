#!/usr/bin/env python3
"""Read only official, completed Actions request artifacts on a protected host."""

import argparse
from datetime import datetime, timedelta
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

from plan import CATALOG_PATH, SHA, ContractError, matches, read_json, require, write_json
from executor import SHANGHAI
from request import CONFIG_PATH, validate_request

REPOSITORY = "tapstate/tapstate"
RUNTIME = {
    "test": (".github/workflows/product-e2e.yml", "product-e2e-plan", "product-e2e-plan.json",
             ("schedule", "workflow_dispatch")),
    "deployment": (".github/workflows/product-e2e-deploy.yml", "product-e2e-deployment", "deployment-request.json",
                   ("workflow_run", "workflow_dispatch")),
}
MAX_SIZE = 1024 * 1024


def github(*args):
    result = subprocess.run(["gh", *args], check=True, capture_output=True, timeout=60)
    return result.stdout


def github_json(invoke, endpoint):
    return json.loads(invoke("api", endpoint))


def approved_run(run, run_id, kind):
    workflow, _, _, events = RUNTIME[kind]
    require(str(run.get("id")) == run_id and
            run.get("path") in (workflow, workflow + "@refs/heads/main") and
            run.get("head_branch") == "main" and run.get("event") in events and
            (run.get("head_repository") or {}).get("full_name") == REPOSITORY and
            (run.get("repository") or {}).get("full_name") == REPOSITORY and
            (kind == "test" or completed_success(run)) and
            matches(SHA, run.get("head_sha")) and
            type(run.get("run_attempt")) is int and run["run_attempt"] > 0, "untrusted_workflow_run")


def completed_success(record):
    return record.get("status") == "completed" and record.get("conclusion") == "success"


def require_original_test_plan(invoke, endpoint, run):
    listing = github_json(invoke, f"{endpoint}/attempts/1/jobs?per_page=100")
    plans = [job for job in listing["jobs"] if job.get("name") == "plan"]
    require(len(plans) == 1 and plans[0].get("run_id") == run["id"] and
            plans[0].get("head_sha") == run["head_sha"] and completed_success(plans[0]),
            "test_plan_job_unverified")


def requested_artifacts(invoke, endpoint, name):
    listing = github_json(invoke, f"{endpoint}/artifacts?name={name}&per_page=100")
    return [entry for entry in listing["artifacts"] if entry.get("name") == name]


def approved_manifest(manifest, run, run_id, kind):
    require(isinstance(manifest, dict) and manifest.get("driver_sha") == run["head_sha"],
            "artifact_driver_revision_mismatch")
    if kind == "test":
        daily = run["event"] == "schedule"
        require(manifest.get("trigger") == ("daily" if daily else "manual"), "artifact_trigger_mismatch")
        if daily:
            created = datetime.fromisoformat(run["created_at"].replace("Z", "+00:00"))
            require(created.tzinfo is not None, "invalid_workflow_created_at")
            local = created.astimezone(SHANGHAI)
            due = local.replace(hour=1, minute=6, second=0, microsecond=0)
            if local < due:
                due -= timedelta(days=1)
            require(manifest.get("day") == due.date().isoformat(), "artifact_daily_slot_mismatch")
        else:
            require(manifest.get("request_key") == f"manual-{run_id}", "artifact_request_identity_mismatch")
        validate_request(manifest, read_json(CATALOG_PATH), read_json(CONFIG_PATH))
    else:
        from deployment import validate_deployment

        validate_deployment(manifest, read_json(CONFIG_PATH))
        if run["event"] == "workflow_run":
            producer = manifest["producer"]
            require(producer is not None, "missing_automatic_producer")
            key = f'deploy-producer-{producer["run_id"]}-{manifest["environment"]}'
        else:
            require(manifest["producer"] is None, "manual_artifact_has_automatic_producer")
            key = f"deploy-{run_id}"
        require(manifest["request_key"] == key, "artifact_request_identity_mismatch")


def fetch(kind, run_id, invoke=github):
    require(kind in RUNTIME and matches(r"[1-9][0-9]{0,19}", run_id), "invalid_workflow_request")
    endpoint = f"repos/{REPOSITORY}/actions/runs/{run_id}"
    run = github_json(invoke, endpoint)
    approved_run(run, run_id, kind)
    _, prefix, filename, _ = RUNTIME[kind]
    attempt = run["run_attempt"]
    if kind == "test" and not completed_success(run):
        require_original_test_plan(invoke, endpoint, run)
        attempt = 1
    artifact_name = f"{prefix}-{run_id}-{attempt}"
    matches_name = requested_artifacts(invoke, endpoint, artifact_name)
    if kind == "test" and attempt != 1 and not matches_name:
        require_original_test_plan(invoke, endpoint, run)
        artifact_name = f"{prefix}-{run_id}-1"
        matches_name = requested_artifacts(invoke, endpoint, artifact_name)
    require(len(matches_name) == 1, "missing_or_ambiguous_workflow_artifact")
    artifact = matches_name[0]
    require(artifact.get("expired") is False and type(artifact.get("size_in_bytes")) is int and
            0 < artifact["size_in_bytes"] <= MAX_SIZE, "unavailable_workflow_artifact")
    with TemporaryDirectory(prefix="product-e2e-intake-") as directory:
        invoke("run", "download", run_id, "--repo", REPOSITORY, "--name", artifact_name, "--dir", directory)
        files = list(Path(directory).iterdir())
        require(len(files) == 1 and files[0].name == filename and not files[0].is_symlink() and
                files[0].is_file() and files[0].stat().st_size <= MAX_SIZE, "unexpected_workflow_artifact")
        manifest = read_json(files[0])
    approved_manifest(manifest, run, run_id, kind)
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kind", required=True, choices=RUNTIME)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    try:
        write_json(args.output, fetch(args.kind, args.run_id))
    except ContractError as exc:
        print(f"Product E2E intake: {exc}", file=sys.stderr)
        return 2
    except (KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError):
        print("Product E2E intake: workflow receipt unavailable", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
