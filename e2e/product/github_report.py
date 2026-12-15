#!/usr/bin/env python3
"""Publish protected E2E observations as an independent GitHub App check."""

import argparse
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
from tempfile import TemporaryDirectory
from uuid import uuid4

from executor import report
from github_request import MAX_SIZE, REPOSITORY, approved_run, fetch, github, github_json, requested_artifacts
from plan import CATALOG_PATH, DIGEST, ENVIRONMENT, SHA, ContractError, fingerprint, matches, read_json, require
from request import CONFIG_PATH, RUNNER_CLOUD
from store import Store

CHECK_NAME = "Product E2E Results"
STATUSES = {"passed", "failed", "blocked", "missing_evidence", "missing_result", "awaiting_execution"}
REASONS = {
    "verified", "assertion_failed", "scenario_unavailable", "deployment_admission_failed",
    "environment_observer_unavailable", "scenario_interrupted", "execution_identity_or_evidence_unverified",
    "first_failure_retained", "environment_unavailable", "installed_identity_mismatch",
    "wrong_deployment_environment", "deployment_replaced", "expected_version_mismatch",
    "missing_deployment_component", "no_result", "unverified_execution_evidence",
    "runner_results_unavailable", "runner_results_unverified", "runner_cleanup_unconfirmed",
    "runner_cloud_bundle_unavailable", "runner_cloud_bootstrap_failed", "runner_cloud_bundle_open_failed",
    "runner_cloud_observation_unavailable", "runner_cloud_driver_dependencies_unavailable",
}
RUN_URL = r"https://github\.com/tapstate/tapstate/actions/runs/[1-9][0-9]{0,19}"


class ChecksTransport:
    def read(self, endpoint):
        return github_json(github, endpoint)

    def write(self, endpoint, method, body):
        result = subprocess.run(
            ["gh", "api", "--method", method, endpoint, "--input", "-"],
            input=json.dumps(body).encode(), capture_output=True, timeout=60, check=True,
        )
        return json.loads(result.stdout)


def canonical_report(store, manifest, kind):
    original = store.request(manifest["request_key"])
    if original is None and kind == "test" and RUNNER_CLOUD in manifest["environments"]:
        original = store.freeze(manifest)
    require(isinstance(original, dict), "execution_request_not_registered")
    if manifest["trigger"] == "daily":
        require(original.get("trigger") == "daily" and original.get("day") == manifest["day"],
                "canonical_daily_request_mismatch")
    else:
        require(original == manifest, "canonical_request_mismatch")
    if kind == "deployment":
        from deployment import verification_request

        record = store.installed(original["environment"], original["request_key"])
        if record is None or not original["verify_after"]:
            return original, None
        derived = verification_request(original, record, read_json(CATALOG_PATH), read_json(CONFIG_PATH))
        original = store.request(derived["request_key"])
        if original is None:
            return derived, None
        require(original == derived, "canonical_verification_mismatch")
    digest = original.get("plan_sha256")
    require(matches(DIGEST, digest) and
            fingerprint({key: value for key, value in original.items() if key != "plan_sha256"}) == digest,
            "canonical_plan_digest_mismatch")
    return original, report(store, original, complete=True)


def runner_results(plan, run_id, invoke=github):
    """Read only the original Actions attempt's authoritative Cloud job result."""
    endpoint = f"repos/{REPOSITORY}/actions/runs/{run_id}"
    run = github_json(invoke, endpoint)
    approved_run(run, run_id, "test")
    require(run["head_sha"] == plan["driver_sha"], "runner_driver_revision_mismatch")
    listing = github_json(invoke, endpoint + "/attempts/1/jobs?per_page=100")
    require(type(listing.get("total_count", len(listing["jobs"]))) is int and
            listing.get("total_count", len(listing["jobs"])) <= 100, "runner_job_discovery_limit")
    jobs = [job for job in listing["jobs"] if job.get("name") == "cloud-runner"]
    require(len(jobs) == 1 and jobs[0].get("run_id") == int(run_id) and
            jobs[0].get("head_sha") == plan["driver_sha"] and jobs[0].get("status") == "completed" and
            jobs[0].get("conclusion") in ("success", "failure", "cancelled", "timed_out") and
            jobs[0].get("run_attempt", 1) == 1, "runner_job_unverified")
    name = f"product-e2e-runner-cloud-{run_id}-1"
    artifacts = requested_artifacts(invoke, endpoint, name)
    require(len(artifacts) == 1, "missing_or_ambiguous_runner_artifact")
    artifact = artifacts[0]
    source = artifact.get("workflow_run") or {}
    require(artifact.get("expired") is False and type(artifact.get("size_in_bytes")) is int and
            0 < artifact["size_in_bytes"] <= MAX_SIZE and source.get("id") == int(run_id) and
            source.get("head_sha") == plan["driver_sha"], "untrusted_runner_artifact")
    with TemporaryDirectory(prefix="product-e2e-runner-report-") as directory:
        invoke("run", "download", run_id, "--repo", REPOSITORY, "--name", name, "--dir", directory)
        files = list(Path(directory).iterdir())
        require(len(files) == 1 and files[0].name == "product-e2e-runner-cloud-report.json" and
                not files[0].is_symlink() and files[0].is_file() and files[0].stat().st_size <= MAX_SIZE,
                "unexpected_runner_artifact")
        value = read_json(files[0])
    require(isinstance(value, dict) and value.get("execution_id") == f"{run_id}-1" and
            value.get("plan_sha256") == plan["plan_sha256"] and
            value.get("request_key") == plan["request_key"] and value.get("trigger") == plan["trigger"],
            "runner_report_identity_mismatch")
    planned = {entry["instance_id"]: entry for entry in plan["instances"] if entry["environment"] == RUNNER_CLOUD}
    results = value.get("results")
    require(isinstance(results, list) and len(results) == len(planned) == value.get("selected"),
            "runner_report_denominator_mismatch")
    identities = set()
    counts = {}
    for row in results:
        require(isinstance(row, dict), "invalid_runner_result")
        identity = row.get("instance_id")
        require(identity in planned and identity not in identities, "runner_report_instance_mismatch")
        identities.add(identity)
        require(all(row.get(key) == planned[identity][key] for key in ("scenario", "profile", "environment")) and
                row.get("status") in STATUSES, "runner_report_instance_mismatch")
        counts[row["status"]] = counts.get(row["status"], 0) + 1
    require(value.get("counts") == counts and type(value.get("passed")) is bool,
            "runner_report_counts_mismatch")
    all_passed = counts.get("passed") == len(planned)
    confirmed = (value.get("runner_cleanup") == "confirmed" and (
        jobs[0]["conclusion"] == "success" and value["passed"] is True and all_passed or
        jobs[0]["conclusion"] == "failure" and value["passed"] is False and not all_passed))
    return [row if row["status"] != "passed" or confirmed else
            row | {"status": "missing_evidence", "reason": "runner_cleanup_unconfirmed"}
            for row in results]


def merge_runner_results(plan, observations, run_id, *, invoke=github, source_matches=True, retained=None):
    """Keep registered-environment observations usable when runner evidence is absent."""
    planned = [entry for entry in plan["instances"] if entry["environment"] == RUNNER_CLOUD]
    if not planned or observations is None:
        return observations
    state = "observed_first_attempt"
    try:
        require(source_matches, "canonical_runner_source_unavailable")
        incoming = runner_results(plan, run_id, invoke)
    except (ContractError, KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError):
        state = "unavailable"
        incoming = [{"instance_id": entry["instance_id"], "scenario": entry["scenario"],
                     "profile": entry["profile"], "environment": entry["environment"],
                     "status": "missing_evidence", "reason": "runner_results_unavailable"} for entry in planned]
        if (isinstance(retained, dict) and retained.get("run_id") == run_id and retained.get("attempt") == 1
                and retained.get("plan_sha256") == plan["plan_sha256"]
                and isinstance(retained.get("results"), list)
                and len(retained["results"]) == len(planned)
                and all(isinstance(row, dict) for row in retained["results"])
                and {row.get("instance_id") for row in retained["results"]} ==
                {entry["instance_id"] for entry in planned}):
            incoming = retained["results"]
            state = "retained_first_attempt"
    indexed = {row["instance_id"]: row for row in incoming}
    result = observations | {
        "results": [indexed.get(row["instance_id"], row) for row in observations["results"]],
        "runner_evidence": {"source_run_id": run_id, "attempt": 1, "state": state},
    }
    if state != "unavailable":
        result["runner_receipt"] = {"run_id": run_id, "attempt": 1, "plan_sha256": plan["plan_sha256"],
                                    "results": incoming}
    return result


def safe_rows(plan, observations):
    if observations is None:
        return []
    planned = {instance["instance_id"]: instance for instance in plan["instances"]}
    rows = []
    for observed in observations["results"]:
        identity = observed.get("instance_id")
        require(identity in planned and identity not in {row["instance_id"] for row in rows},
                "unplanned_report_result")
        require(matches(r"[a-z][a-z0-9-]*\.[a-z][a-z0-9-]*/(?:op|cloud|cloud-local)", identity), "unsafe_report_instance")
        status = observed.get("status")
        require(status in STATUSES, "unknown_report_status")
        reason = observed.get("reason")
        reason = reason if reason in REASONS else "details_retained"
        if status == "passed":
            valid = (
                reason == "verified" and matches(SHA, observed.get("product_version")) and
                matches("sha256:" + DIGEST, observed.get("image_digest")) and
                all(matches(DIGEST, observed.get(key)) for key in ("deployment_sha256", "evidence_sha256")) and
                isinstance(observed.get("components"), dict) and
                observed["components"].get("backend") == observed["product_version"] and
                (plan.get("runner_cloud_version") if planned[identity]["environment"] == RUNNER_CLOUD
                 else plan["expected_version"]) in (None, observed["product_version"])
            )
            required_components = {"backend"}
            if planned[identity]["entry"] == "selenium":
                required_components.add("web")
            if planned[identity]["profile"] == "cloud":
                required_components.update(("console", "control-plane", "runtime"))
            components = observed.get("components")
            valid = valid and required_components <= components.keys() and all(
                matches(ENVIRONMENT, key) and matches(SHA, value) for key, value in components.items()
            )
            if not valid:
                status, reason = "missing_evidence", "unverified_execution_evidence"
        row = {"instance_id": identity, "status": status, "reason": reason}
        if planned[identity]["environment"] == RUNNER_CLOUD:
            row["scope"] = "runner-cloud-fixture"
        for key, pattern in (("product_version", SHA), ("image_digest", "sha256:" + DIGEST),
                             ("deployment_sha256", DIGEST), ("evidence_sha256", DIGEST)):
            if matches(pattern, observed.get(key)):
                row[key] = observed[key]
        if "product_version" in row:
            main_sha = plan.get("main_sha")
            row["main_alignment"] = (
                "unknown" if not matches(SHA, main_sha) else
                "matches" if main_sha == row["product_version"] else "different"
            )
        components = observed.get("components")
        if isinstance(components, dict) and all(matches(ENVIRONMENT, key) and matches(SHA, value)
                                                for key, value in components.items()):
            row["components"] = components
        rows.append(row)
    require(len(rows) == len(planned), "incomplete_report_denominator")
    return rows


def check_payload(plan, observations, run_id):
    require(matches(r"[1-9][0-9]{0,19}", run_id), "invalid_report_run")
    require(matches(SHA, plan.get("driver_sha")), "invalid_report_driver")
    digest = plan.get("plan_sha256") or plan.get("deployment_request_sha256")
    require(matches(DIGEST, digest), "invalid_report_plan_digest")
    rows = safe_rows(plan, observations)
    statuses = [row["status"] for row in rows]
    conclusion = "failure" if "failed" in statuses else (
        "success" if statuses and all(status == "passed" for status in statuses) else "neutral"
    )
    summary = {"plan_sha256": digest, "trigger": plan["trigger"], "selected": len(rows), "results": rows}
    if observations is not None and "runner_evidence" in observations:
        source = observations["runner_evidence"]
        require(isinstance(source, dict) and set(source) == {"source_run_id", "attempt", "state"}
                and matches(r"[1-9][0-9]{0,19}", source["source_run_id"]) and source["attempt"] == 1
                and source["state"] in ("unavailable", "observed_first_attempt", "retained_first_attempt"),
                "unsafe_runner_report_source")
        summary["runner_evidence"] = source
    for field, pattern in (("main_sha", SHA), ("expected_version", SHA), ("test_config", ENVIRONMENT)):
        if matches(pattern, plan.get(field)):
            summary[field] = plan[field]
    if observations is None:
        summary["state"] = "verification_results_unavailable"
    return {
        "name": CHECK_NAME,
        "head_sha": plan["driver_sha"],
        "external_id": "product-e2e:" + digest,
        "details_url": f"https://github.com/{REPOSITORY}/actions/runs/{run_id}",
        "status": "completed",
        "conclusion": conclusion,
        "output": {"title": "Product E2E observations", "summary": "```json\n" + json.dumps(summary, indent=2) + "\n```"},
    }


@contextmanager
def reporter_lock(directory, digest):
    directory = Path(directory)
    directory.mkdir(mode=0o700, exist_ok=True)
    info = directory.lstat()
    require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid() and not info.st_mode & 0o077,
            "unsafe_reporter_directory")
    descriptor = os.open(directory / (digest + ".lock"), os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        info = os.fstat(descriptor)
        require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid() and not info.st_mode & 0o077,
                "unsafe_reporter_lock")
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ContractError("reporter_already_publishing") from exc
        yield directory / (digest + ".json")
    finally:
        os.close(descriptor)


def save_marker(path, value):
    temporary = path.with_name(path.name + "." + uuid4().hex)
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(descriptor, "w") as stream:
        json.dump(value, stream)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)
    descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def matching_check(transport, body, app_id):
    found = []
    for page in range(1, 21):
        listing = transport.read(
            f"repos/{REPOSITORY}/commits/{body['head_sha']}/check-runs"
            f"?check_name=Product%20E2E%20Results&filter=all&per_page=100&page={page}"
        )
        checks = listing["check_runs"]
        for check in checks:
            if (check.get("name") == CHECK_NAME and check.get("external_id") == body["external_id"] and
                    check.get("head_sha") == body["head_sha"] and (check.get("app") or {}).get("id") == app_id):
                found.append(check)
        if len(checks) < 100:
            break
    else:
        raise ContractError("check_discovery_limit_exceeded")
    require(len(found) <= 1, "ambiguous_existing_e2e_check")
    return found[0] if found else None


def publish(kind, run_id, store, directory, app_id, *, transport=None, fetch_request=fetch, runner_invoke=github):
    require(type(app_id) is int and app_id > 0, "invalid_reporter_app")
    manifest = fetch_request(kind, run_id)
    plan, observations = canonical_report(store, manifest, kind)
    body = check_payload(plan, observations, run_id)
    transport = transport or ChecksTransport()
    digest = body["external_id"].removeprefix("product-e2e:")
    with reporter_lock(directory, digest) as marker_path:
        retained = None
        if marker_path.exists():
            info = marker_path.lstat()
            require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid() and not info.st_mode & 0o077,
                    "unsafe_reporter_marker")
            retained = read_json(marker_path).get("runner_receipt")
        existing = matching_check(transport, body, app_id)
        if existing is not None:
            require(type(existing.get("id")) is int and existing["id"] > 0 and
                    matches(RUN_URL, existing.get("details_url")), "invalid_existing_e2e_check")
            body["details_url"] = existing["details_url"]
            endpoint, method = f"repos/{REPOSITORY}/check-runs/{existing['id']}", "PATCH"
        else:
            require(not marker_path.exists(), "previous_check_publication_unconfirmed")
            endpoint, method = f"repos/{REPOSITORY}/check-runs", "POST"
        source_id = body["details_url"].rsplit("/", 1)[-1]
        source_matches = manifest == plan
        if not source_matches and source_id != run_id and RUNNER_CLOUD in plan.get("environments", []):
            try:
                source_matches = fetch_request("test", source_id) == plan
            except (ContractError, KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError):
                source_matches = False
        observations = merge_runner_results(plan, observations, source_id, invoke=runner_invoke,
                                            source_matches=source_matches, retained=retained)
        details_url = body["details_url"]
        body = check_payload(plan, observations, source_id)
        body["details_url"] = details_url
        receipt = (observations or {}).get("runner_receipt")
        marker = {"external_id": body["external_id"], "app_id": app_id}
        if receipt is not None:
            marker["runner_receipt"] = receipt
        save_marker(marker_path, marker | {"state": "pending"})
        payload = {key: value for key, value in body.items() if method == "POST" or key != "head_sha"}
        updated = transport.write(endpoint, method, payload)
        require(updated.get("name") == CHECK_NAME and updated.get("external_id") == body["external_id"] and
                updated.get("head_sha") == body["head_sha"] and (updated.get("app") or {}).get("id") == app_id and
                type(updated.get("id")) is int and updated["id"] > 0 and
                updated.get("status") == "completed" and updated.get("conclusion") == body["conclusion"] and
                updated.get("details_url") == body["details_url"] and
                (updated.get("output") or {}).get("summary") == body["output"]["summary"],
                "check_publication_unconfirmed")
        save_marker(marker_path, marker | {"state": "published", "check_id": updated["id"]})
    return {"check_id": updated["id"], "conclusion": body["conclusion"], "plan_sha256": digest}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kind", choices=("test", "deployment"), required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--store", required=True)
    parser.add_argument("--reporter-state", required=True)
    parser.add_argument("--app-id", type=int, required=True)
    args = parser.parse_args()
    try:
        print(json.dumps(publish(args.kind, args.run_id, Store(args.store), args.reporter_state, args.app_id)))
    except (ContractError, OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        reason = str(exc) if isinstance(exc, ContractError) else "report_publication_unavailable"
        print(f"Product E2E report: {reason}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
