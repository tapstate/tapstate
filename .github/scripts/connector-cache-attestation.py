"""Resolve independent producer records for immutable connector cache entries."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import hashlib
import io
import json
import os
from pathlib import Path
import re
import runpy
import subprocess
import sys
import zipfile

receipt_digest = runpy.run_path(str(Path(__file__).with_name("connector-cache-receipt.py")))["receipt_digest"]
SCOPES = ("prewarm", "basic", "feature", "legacy")
WORKFLOWS = {
    ".github/workflows/nightly-maven-prewarm.yml",
    ".github/workflows/nightly-batch.yml",
    ".github/workflows/nightly-test.yml",
    ".github/workflows/nightly-basic-test.yml",
    ".github/workflows/nightly-feature-test.yml",
}
INPUT_KEY = re.compile(r"real-connectors-v2-[0-9a-f]{64}")
SHA = re.compile(r"[0-9a-f]{64}")
JARS = {"mysql", "mongodb", "postgres", "oracle", "sqlserver", "mongodb-atlas", "aws-rds-mysql"}
MAX_BYTES = 65536


def artifact_name(key, scope):
    return f"connector-cache-producer-v1-{key}-{scope}"


def generation(key, run, attempt, scope):
    return f"{key}-{run}-{attempt}-{scope}"


def jar_receipt(stamp, key):
    if not isinstance(stamp, dict) or stamp.get("key") != key:
        raise ValueError("Connector producer record has the wrong input key.")
    jars = stamp.get("jars")
    if not isinstance(jars, dict) or len(jars) != len(JARS):
        raise ValueError("Connector producer record needs seven JAR digests.")
    ids = set()
    for name, digest in jars.items():
        match = re.fullmatch(r"([a-z0-9-]+)-connector-v[A-Za-z0-9.+_-]+\.jar", name)
        if not match or not isinstance(digest, str) or not SHA.fullmatch(digest):
            raise ValueError("Connector producer record contains an invalid JAR identity.")
        ids.add(match[1])
    if ids != JARS:
        raise ValueError("Connector producer record has a different JAR set.")
    return receipt_digest(stamp)


def github(path):
    return subprocess.run(["gh", "api", path], check=True, capture_output=True, timeout=8).stdout


def list_records(repo, key, scope):
    url = f"repos/{repo}/actions/artifacts?name={artifact_name(key, scope)}&per_page=10"
    return json.loads(github(url))["artifacts"]


def archive_record(raw, expected):
    if not isinstance(expected, str) or len(raw) > MAX_BYTES or expected != "sha256:" + hashlib.sha256(raw).hexdigest():
        raise ValueError("Connector producer artifact digest differs.")
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        if archive.namelist() != ["connector-cache-producer.json"]:
            raise ValueError("Connector producer artifact contains unexpected files.")
        with archive.open("connector-cache-producer.json") as record:
            data = record.read(MAX_BYTES + 1)
            if len(data) > MAX_BYTES:
                raise ValueError("Connector producer record is too large.")
    return json.loads(data)


def uploaded_in_attempt(repo, run_id, attempt, scope, artifact):
    endpoint = f"repos/{repo}/actions/runs/{run_id}/attempts/{attempt}/jobs?per_page=100"
    jobs = json.loads(github(endpoint))["jobs"]
    expected_job = "prewarm-cache-status" if scope == "prewarm" else "connector-jars"
    expected_step = f"Upload connector producer receipt ({scope})"
    uploaded = datetime.fromisoformat(artifact["created_at"])
    matching = [
        step for job in jobs
        if job["run_id"] == run_id and job["run_attempt"] == attempt
        and job["head_sha"] == artifact["workflow_run"]["head_sha"]
        and job["name"].rsplit(" / ", 1)[-1] == expected_job
        for step in job["steps"]
        if step["name"] == expected_step and step["conclusion"] == "success"
        and datetime.fromisoformat(step["started_at"]) <= uploaded <= datetime.fromisoformat(step["completed_at"])
    ]
    return len(matching) == 1


def source_record(repo, repo_id, branch, key, artifact):
    run_id = artifact["workflow_run"]["id"]
    if type(run_id) is not int or type(artifact["id"]) is not int:
        raise ValueError("Invalid connector producer artifact identity.")
    run = json.loads(github(f"repos/{repo}/actions/runs/{run_id}"))
    if (run["id"] != run_id or run["head_repository"]["id"] != repo_id
            or run["head_branch"] != branch or run["head_sha"] != artifact["workflow_run"]["head_sha"]
            or run["path"] not in WORKFLOWS or run["event"] not in {"schedule", "workflow_dispatch", "workflow_run"}):
        raise ValueError("Connector producer artifact is outside the trusted default-branch workflows.")
    record = archive_record(github(f"repos/{repo}/actions/artifacts/{artifact['id']}/zip"), artifact["digest"])
    scope = record["scope"]
    attempt = record["attempt"]
    if (record["revision"] != 1 or record["run"] != run_id or type(attempt) is not int
            or not 1 <= attempt <= run["run_attempt"] or record["head"] != run["head_sha"]
            or scope not in SCOPES or artifact["name"] != artifact_name(key, scope)
            or record["cache_key"] != generation(key, run_id, attempt, scope)):
        raise ValueError("Connector producer artifact does not bind the published generation.")
    if not uploaded_in_attempt(repo, run_id, attempt, scope, artifact):
        raise ValueError("Connector producer artifact was not uploaded by its claimed attempt.")
    return record["cache_key"], jar_receipt(record["stamp"], key)


def select(key, branch):
    repo = os.environ["GITHUB_REPOSITORY"]
    repo_id = int(os.environ["GITHUB_REPOSITORY_ID"])
    with ThreadPoolExecutor(max_workers=len(SCOPES)) as pool:
        records = [artifact for group in pool.map(lambda scope: list_records(repo, key, scope), SCOPES)
                   for artifact in group if not artifact["expired"]
                   and artifact["workflow_run"] and artifact["workflow_run"]["head_branch"] == branch
                   and artifact["workflow_run"]["head_repository_id"] == repo_id]
    if records:
        newest = max(records, key=lambda artifact: (artifact["created_at"], artifact["id"]))
        return source_record(repo, repo_id, branch, key, newest)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("select", "produce"))
    parser.add_argument("key")
    parser.add_argument("value")
    parser.add_argument("output", nargs="?")
    args = parser.parse_args()
    if not INPUT_KEY.fullmatch(args.key):
        parser.error("expected a verified connector input key")
    try:
        if args.mode == "select":
            candidate = select(args.key, args.value)
            if candidate:
                key, digest = candidate
                print(f"key={key}\ndigest={digest}")
            else:
                print("No current independent connector producer record. Build a fresh generation.", file=sys.stderr)
        else:
            scope = args.value
            if scope not in SCOPES:
                parser.error("invalid connector producer scope")
            run, attempt = (int(os.environ[name]) for name in ("GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT"))
            cache_key = generation(args.key, run, attempt, scope)
            output = Path(args.output)
            stamp = json.loads((output.parent / "connectors/connector-cache-manifest.json").read_bytes())
            digest = jar_receipt(stamp, args.key)
            record = dict(revision=1, run=run, attempt=attempt, head=os.environ["GITHUB_SHA"],
                          scope=scope, cache_key=cache_key, stamp={"key": stamp["key"], "jars": stamp["jars"]})
            output.write_text(json.dumps(record, sort_keys=True) + "\n", encoding="utf-8")
            print(f"key={cache_key}\ndigest={digest}\nartifact={artifact_name(args.key, scope)}")
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError,
            RecursionError, zipfile.BadZipFile):
        if args.mode == "select":
            print("Could not verify an independent connector producer record. Build a fresh generation.", file=sys.stderr)
        else:
            sys.exit("Could not record the verified connector producer generation.")


if __name__ == "__main__":
    main()
