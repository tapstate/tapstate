"""Dispatch and track the SonarQube CI profile for a published release."""

import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from urllib.parse import urlencode


RETRY_INPUTS = {"ci-snapshot-lock", "ci-shard-plan"}


def gh_api(endpoint, *options):
    return subprocess.check_output(["gh", "api", *options, endpoint], text=True)


def read_json(endpoint, *options):
    return json.loads(gh_api(endpoint, *options))


def refresh(repo, tag, sha, summary):
    workflow = f"{repo}/actions/workflows/ci.yml"
    runs = f"{repo}/actions/runs"
    title = f"Release SonarQube {tag}"

    def latest_tag():
        latest = read_json(f"{repo}/releases/latest")["tag_name"]
        if not re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+", latest):
            raise RuntimeError("Could not confirm the latest formal release.")
        return latest

    latest = latest_tag()
    if latest != tag:
        with summary.open("a") as stream:
            print(f"Release SonarQube skipped for {tag}. The latest release is {latest}.", file=stream)
        return

    def matches(run):
        return (
            run["event"] == "workflow_dispatch"
            and run["head_branch"] == tag
            and run["head_sha"] == sha
            and run["path"].split("@", 1)[0] == ".github/workflows/ci.yml"
            and run["display_title"] == title
        )

    def report(message, run_id, url):
        line = f"{message} for {tag} at {sha}: [CI run {run_id}]({url})."
        print(line, flush=True)
        with summary.open("a") as stream:
            print(line, file=stream)

    filters = urlencode({"event": "workflow_dispatch", "branch": tag, "head_sha": sha, "per_page": 100})
    candidates = [
        run for run in read_json(f"{workflow}/runs?{filters}")["workflow_runs"] if matches(run)
    ]
    existing = None
    if candidates:
        # A successful run is durable evidence. An active run is cheaper than another dispatch.
        existing = next((run for run in candidates if run["conclusion"] == "success"), None)
        existing = existing or next((run for run in candidates if run["status"] != "completed"), None)
        existing = existing or candidates[0]
        if existing["status"] == "completed" and existing["conclusion"] != "success":
            # Failed-only retries reuse the successful jobs' original inputs.
            pages = read_json(f"{runs}/{existing['id']}/artifacts?per_page=100", "--paginate", "--slurp")
            available = {
                artifact["name"] for page in pages for artifact in page["artifacts"] if not artifact["expired"]
            }
            if not RETRY_INPUTS <= available:
                report("CI input artifacts unavailable", existing["id"], existing["html_url"])
                existing = None

    attempt = 1
    if existing:
        run_id, url = existing["id"], existing["html_url"]
        attempt = existing["run_attempt"]
        if existing["status"] == "completed" and existing["conclusion"] != "success":
            report("Retrying failed SonarQube CI jobs", run_id, url)
            gh_api(f"{runs}/{run_id}/rerun-failed-jobs", "-X", "POST")
            attempt += 1
        else:
            report("Reusing SonarQube CI", run_id, url)
    else:
        response = read_json(
            f"{workflow}/dispatches", "-X", "POST", "-H", "X-GitHub-Api-Version: 2026-03-10",
            "-f", f"ref={tag}", "-F", "inputs[release-sonar]=true",
        )
        run_id, url = response["workflow_run_id"], response["html_url"]
        report("Started SonarQube CI", run_id, url)

    started = time.monotonic()
    while time.monotonic() - started < 165 * 60:
        run = read_json(f"{runs}/{run_id}")
        if not matches(run):
            # GitHub can return the workflow name before the run-name expression is evaluated.
            if run["display_title"] == "CI" and run["status"] != "completed" and time.monotonic() - started < 30:
                time.sleep(2)
                continue
            raise RuntimeError("SonarQube CI run did not match the published tag and pinned commit.")
        if run["run_attempt"] >= attempt and run["status"] == "completed":
            if run["conclusion"] != "success":
                raise RuntimeError(f"SonarQube CI concluded {run['conclusion']}. Retry the release SonarQube job.")
            latest = latest_tag()
            message = "SonarQube CI passed" if latest == tag else f"SonarQube CI completed; {latest} is now latest"
            report(message, run_id, url)
            return
        time.sleep(15)
    raise RuntimeError("Timed out waiting for SonarQube CI. Retry the release SonarQube job to reuse the run.")


if __name__ == "__main__":
    published_tag, source_sha = sys.argv[1:]
    if not re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+", published_tag) or not re.fullmatch(r"[0-9a-f]{40}", source_sha):
        raise SystemExit("Expected a version tag and its pinned 40-character commit SHA.")
    try:
        refresh(f"repos/{os.environ['GITHUB_REPOSITORY']}", published_tag, source_sha, Path(os.environ["GITHUB_STEP_SUMMARY"]))
    except (RuntimeError, subprocess.CalledProcessError) as error:
        raise SystemExit(f"::error::{error}") from None
