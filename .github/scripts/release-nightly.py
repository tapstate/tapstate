"""Require the first complete Nightly Test attempt for the pinned release SHA."""

import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path


WORKFLOW = "nightly-test.yml"
LEGACY_FULL_JOBS = {
    "reactor-regression", "prepare", "real-connectors", "join-perf",
    "cli-native", "release-images", "gate-selftests", "distribution",
}
LEGACY_REQUIRED_RESULTS = {
    "prepare", "reactor-regression / verify-regression",
    "real-connectors / real-connectors", "join-perf / join-perf",
    "release-images / server-image", "release-images / cloud-server-jar",
    "release-images / cloud-image", "gate-selftests", "distribution",
}


def gh_api(endpoint, *options):
    return subprocess.check_output(["gh", "api", *options, endpoint], text=True)


def read_json(endpoint, *options):
    return json.loads(gh_api(endpoint, *options))


def run_pages(endpoint, key):
    pages = read_json(f"{endpoint}?per_page=100", "--paginate", "--slurp")
    return [item for page in pages for item in page[key]]


class NightlyGate:
    def __init__(self, repo, branch, sha, summary, maintenance=None):
        self.repo = f"repos/{repo}"
        self.workflow = f"{self.repo}/actions/workflows/{WORKFLOW}"
        self.runs = f"{self.repo}/actions/runs"
        self.branch = branch
        self.sha = sha
        self.maintenance = maintenance
        self.title = f"Full Nightly Test @ {sha}"
        if maintenance:
            web_sha, version = maintenance["maintenance-web-sha"], maintenance["maintenance-version"]
            self.title += f" / {web_sha} / {version}"
        self.summary = summary

    def first_attempt(self, run):
        if run["run_attempt"] == 1:
            return run
        # A rerun on unchanged inputs is diagnostic. The first conclusion is the release evidence.
        return read_json(f"{self.runs}/{run['id']}/attempts/1")

    def matching_runs(self):
        candidates = []
        legacy = []
        for run in run_pages(f"{self.workflow}/runs", "workflow_runs"):
            if run["head_branch"] != self.branch:
                continue
            if run["display_title"] == self.title and run["event"] in {"schedule", "workflow_dispatch"}:
                candidates.append((self.first_attempt(run), False, False))
            elif (not self.maintenance and run["event"] in {"schedule", "workflow_dispatch"} and run["head_sha"] == self.sha
                  and run["display_title"] == "Nightly Test"):
                legacy.append(run)
        if legacy and self.legacy_full_workflow():
            for run in map(self.first_attempt, legacy):
                full = True if run["event"] == "schedule" else self.legacy_manual_profile(run)
                if full is not False:
                    candidates.append((run, True, full is None))
        return candidates

    def legacy_full_workflow(self):
        # Older runs used their event SHA. Earlier versions did not include the full reactor.
        path = f"{self.repo}/contents/.github/workflows/{WORKFLOW}?ref={self.sha}"
        workflow = gh_api(path, "-H", "Accept: application/vnd.github.raw+json")
        jobs = workflow.split("\njobs:\n", 1)[-1]
        return LEGACY_FULL_JOBS <= set(re.findall(r"^  ([a-z-]+):\s*$", jobs, re.MULTILINE))

    def attempt_jobs(self, run):
        return run_pages(f"{self.runs}/{run['id']}/attempts/1/jobs", "jobs")

    def legacy_manual_profile(self, run):
        # Actions does not expose these dispatch inputs. The old workflow configures the
        # connector JDK only in upstream mode and omits this job in both partial modes.
        for job in self.attempt_jobs(run):
            if job["name"] in {"prepare", "real-connectors", "real-connectors / connector-jars"}:
                if job["conclusion"] == "skipped":
                    return False
            if job["name"] != "real-connectors / connector-jars":
                continue
            for step in job.get("steps", []):
                if step["name"] != "Connector JDK compatible with its pinned Lombok":
                    continue
                if step["conclusion"] == "skipped":
                    return False
                if step["status"] == "in_progress" or step["conclusion"] in {"success", "failure"}:
                    return True
        # A queued run can still produce the evidence. A run that ended before reaching
        # the upstream-only step cannot establish which input policy it selected.
        return False if run["status"] == "completed" else None

    def passed(self, run, legacy):
        if run["status"] != "completed" or run["conclusion"] != "success":
            return False
        successful = {job["name"] for job in self.attempt_jobs(run) if job["conclusion"] == "success"}
        if legacy:
            cli = {name for name in successful if name.startswith("cli-native / cli-native (")}
            return LEGACY_REQUIRED_RESULTS <= successful and len(cli) == 4
        return "verify-full-nightly" in successful

    def report(self, action, run):
        message = f"{action} Nightly Test for `{self.sha}`: [run {run['id']}]({run['html_url']})."
        print(message, flush=True)
        with self.summary.open("a") as summary:
            summary.write(message + "\n")

    def dispatch(self):
        response = read_json(
            f"{self.workflow}/dispatches", "-X", "POST", "-H", "X-GitHub-Api-Version: 2026-03-10",
            "-f", f"ref={self.branch}", "-f", f"inputs[source-sha]={self.sha}",
            *(argument for key, value in (self.maintenance or {}).items()
              for argument in ("-f", f"inputs[{key}]={value}")),
        )
        return {"id": response["workflow_run_id"], "html_url": response["html_url"]}

    def wait(self, run, legacy, confirm_profile=False, *, just_dispatched=False):
        started = time.monotonic()
        deadline = started + 345 * 60
        while time.monotonic() < deadline:
            current = self.first_attempt(read_json(f"{self.runs}/{run['id']}"))
            matches = (
                current["head_sha"] == self.sha and current["event"] == run["event"]
                if legacy else current["display_title"] == self.title
            )
            workflow_matches = (
                current["head_branch"] == self.branch
                and current["path"].split("@", 1)[0] == f".github/workflows/{WORKFLOW}"
            )
            if not (matches and workflow_matches):
                # GitHub briefly returns the workflow name before evaluating run-name.
                if (just_dispatched and workflow_matches and current["event"] == "workflow_dispatch"
                        and current["display_title"] == "Nightly Test" and current["status"] != "completed"
                        and time.monotonic() < started + 30):
                    time.sleep(2)
                    continue
                raise RuntimeError(
                    "Nightly run identity does not match the pinned full suite. "
                    f"Expected {self.title!r} on {self.branch!r}; "
                    f"got {current['display_title']!r} on {current['head_branch']!r} from {current['path']!r}."
                )
            if confirm_profile:
                full = self.legacy_manual_profile(current)
                if full is False:
                    self.report("Excluded unverified or partial", current)
                    return False
                confirm_profile = full is None
            if current["status"] == "completed":
                if not self.passed(current, legacy):
                    raise RuntimeError(f"Nightly ended with {current['conclusion']} without passing the full suite.")
                self.report("Passed", current)
                return True
            time.sleep(30)
        raise RuntimeError("Timed out waiting for the full Nightly Test.")

    def require(self):
        candidates = self.matching_runs()
        for run, legacy, _ in candidates:
            if self.passed(run, legacy):
                self.report("Reused", run)
                return
        for run, legacy, confirm_profile in candidates:
            if run["status"] != "completed":
                self.report("Waiting for", run)
                if self.wait(run, legacy, confirm_profile):
                    return
        for run, _, _ in candidates:
            if run["status"] == "completed":
                self.report("Blocked by incomplete evidence" if run["conclusion"] == "success"
                            else f"Blocked by {run['conclusion']}", run)
                raise RuntimeError("No completed full Nightly Test passed. Fix the failure before dispatching release again.")
        run = self.dispatch()
        self.report("Dispatched", run)
        self.wait(run, False, just_dispatched=True)


def main():
    sha, branch = sys.argv[1:]
    if not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise SystemExit("Expected the pinned 40-character release SHA.")
    maintenance = None
    if os.environ.get("MAINTENANCE_TAG"):
        maintenance = {
            "maintenance-tag": os.environ["MAINTENANCE_TAG"],
            "maintenance-web-sha": os.environ["WEB_SHA"],
            "maintenance-version": os.environ["RELEASE_VERSION"],
        }
    gate = NightlyGate(os.environ["GITHUB_REPOSITORY"], branch, sha, Path(os.environ["GITHUB_STEP_SUMMARY"]),
                       maintenance=maintenance)
    try:
        gate.require()
    except (RuntimeError, subprocess.CalledProcessError) as error:
        raise SystemExit(f"::error::{error}") from None


if __name__ == "__main__":
    main()
