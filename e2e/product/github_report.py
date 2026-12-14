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
from uuid import uuid4

from executor import report
from github_request import REPOSITORY, fetch, github, github_json
from plan import CATALOG_PATH, DIGEST, ENVIRONMENT, SHA, ContractError, fingerprint, matches, read_json, require
from request import CONFIG_PATH
from store import Store

CHECK_NAME = "Product E2E Results"
STATUSES = {"passed", "failed", "blocked", "missing_evidence", "missing_result", "awaiting_execution"}
REASONS = {
    "verified", "assertion_failed", "scenario_unavailable", "deployment_admission_failed",
    "environment_observer_unavailable", "scenario_interrupted", "execution_identity_or_evidence_unverified",
    "first_failure_retained", "environment_unavailable", "installed_identity_mismatch",
    "wrong_deployment_environment", "deployment_replaced", "expected_version_mismatch",
    "missing_deployment_component", "no_result", "unverified_execution_evidence",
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


def safe_rows(plan, observations):
    if observations is None:
        return []
    planned = {instance["instance_id"]: instance for instance in plan["instances"]}
    rows = []
    for observed in observations["results"]:
        identity = observed.get("instance_id")
        require(identity in planned and identity not in {row["instance_id"] for row in rows},
                "unplanned_report_result")
        require(matches(r"[a-z][a-z0-9-]*\.[a-z][a-z0-9-]*/(?:op|cloud)", identity), "unsafe_report_instance")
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
                plan["expected_version"] in (None, observed["product_version"])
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


def publish(kind, run_id, store, directory, app_id, *, transport=None, fetch_request=fetch):
    require(type(app_id) is int and app_id > 0, "invalid_reporter_app")
    manifest = fetch_request(kind, run_id)
    plan, observations = canonical_report(store, manifest, kind)
    body = check_payload(plan, observations, run_id)
    transport = transport or ChecksTransport()
    digest = body["external_id"].removeprefix("product-e2e:")
    with reporter_lock(directory, digest) as marker_path:
        existing = matching_check(transport, body, app_id)
        if existing is not None:
            require(type(existing.get("id")) is int and existing["id"] > 0 and
                    matches(RUN_URL, existing.get("details_url")), "invalid_existing_e2e_check")
            body["details_url"] = existing["details_url"]
            endpoint, method = f"repos/{REPOSITORY}/check-runs/{existing['id']}", "PATCH"
        else:
            require(not marker_path.exists(), "previous_check_publication_unconfirmed")
            endpoint, method = f"repos/{REPOSITORY}/check-runs", "POST"
        save_marker(marker_path, {"external_id": body["external_id"], "app_id": app_id, "state": "pending"})
        payload = {key: value for key, value in body.items() if method == "POST" or key != "head_sha"}
        updated = transport.write(endpoint, method, payload)
        require(updated.get("name") == CHECK_NAME and updated.get("external_id") == body["external_id"] and
                updated.get("head_sha") == body["head_sha"] and (updated.get("app") or {}).get("id") == app_id and
                type(updated.get("id")) is int and updated["id"] > 0 and
                updated.get("status") == "completed" and updated.get("conclusion") == body["conclusion"] and
                updated.get("details_url") == body["details_url"] and
                (updated.get("output") or {}).get("summary") == body["output"]["summary"],
                "check_publication_unconfirmed")
        save_marker(marker_path, {"external_id": body["external_id"], "app_id": app_id,
                                  "state": "published", "check_id": updated["id"]})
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
