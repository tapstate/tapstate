"""Require complete first-attempt Nightly evidence for the pinned release SHA."""

import json
import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path


WORKFLOW = "nightly-test.yml"
BATCH_WORKFLOW = ".github/workflows/nightly-batch.yml"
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


class SuiteGate(NightlyGate):
    """One independent complete suite, with notification failures kept separate."""
    def __init__(self, repo, branch, sha, summary, lane):
        super().__init__(repo, branch, sha, summary)
        self.lane = lane
        self.workflow = f'{self.repo}/actions/workflows/nightly-{lane}-test.yml'
        self.title = f'Full Nightly {lane.title()} Test @ {sha}'

    def report(self, action, run):
        message = (f"{action} Nightly {self.lane.title()} Test for `{self.sha}`: "
                   f"[run {run['id']}]({run['html_url']}).")
        print(message, flush=True)
        with self.summary.open('a') as summary:
            summary.write(message + '\n')

    def matches(self, run):
        title = run.get('display_title', '')
        path = run.get('path', '').split('@', 1)[0]
        if path == BATCH_WORKFLOW:
            batch_title = rf'Nightly Test Batch \((?:both|{self.lane})\) @ {self.sha}(?: \| Daily [0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}/[1-9][0-9]*)?'
            return (run.get('head_branch') == self.branch and run.get('event') == 'workflow_dispatch'
                    and re.fullmatch(batch_title, title) is not None)
        valid_title = title == self.title
        if self.lane == 'basic':
            valid_title |= bool(re.fullmatch(re.escape(self.title) + r' \| Feature [1-9][0-9]*/1', title))
        else:
            valid_title |= bool(re.fullmatch(re.escape(self.title) + r' \| Daily [0-9]{4}-[0-9]{2}-[0-9]{2}', title))
        return (valid_title and run.get('head_branch') == self.branch
                and run.get('path', '').split('@', 1)[0] == f'.github/workflows/nightly-{self.lane}-test.yml'
                and run.get('event') in {'schedule', 'workflow_run', 'workflow_dispatch'})

    def matching_runs(self):
        candidates = []
        batch_endpoint = f"{self.repo}/actions/workflows/{BATCH_WORKFLOW.rsplit('/', 1)[1]}/runs"
        batch_runs = run_pages(batch_endpoint, 'workflow_runs')
        for run in run_pages(f'{self.workflow}/runs', 'workflow_runs') + batch_runs:
            if not self.matches(run):
                continue
            first = run
            try:
                first = self.first_attempt(run)
                if not self.admitted(first):
                    continue
            except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
                # Keep the unverified candidate as a release blocker if nothing else passes.
                print(f"::warning::Nightly {self.lane} run {run['id']} admission unavailable: {type(error).__name__}")
            candidates.append((first, False, False))
        return candidates

    def admitted(self, run):
        if run['status'] != 'completed':
            return True
        if self.batch_run(run):
            source = f'{self.lane} / source'
        elif self.lane == 'feature' and ' | Daily ' in run['display_title']:
            source = 'source'
        else:
            return True
        return any(job['name'] == source and job['conclusion'] in {'success', 'failure'}
                   for job in self.attempt_jobs(run))

    def batch_run(self, run):
        return run.get('path', '').split('@', 1)[0] == BATCH_WORKFLOW

    def batch_source_record(self, run):
        with tempfile.TemporaryDirectory() as directory:
            result = subprocess.run(
                ['gh', 'run', 'download', str(run['id']), '--repo', self.repo.removeprefix('repos/'),
                 '--name', f'nightly-source-{self.lane}-1', '--dir', directory],
                capture_output=True, text=True, timeout=60, check=False)
            if result.returncode != 0:
                raise RuntimeError(f"Cannot read source evidence for {self.lane} in run {run['id']}: "
                                   + result.stderr.strip())
            return json.loads((Path(directory) / 'nightly-source.json').read_text())

    def passed(self, run, legacy=False):
        if run['status'] != 'completed' or run.get('run_attempt') != 1 or not self.matches(run):
            return False
        batch = self.batch_run(run)
        aggregate = f'verify-full-{self.lane}'
        if batch:
            aggregate = f'{self.lane} / {aggregate}'
        try:
            if not any(job['name'] == aggregate and job['conclusion'] == 'success' for job in self.attempt_jobs(run)):
                return False
            if not batch:
                return True
            record = self.batch_source_record(run)
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
            print(f"::warning::Nightly {self.lane} run {run['id']} evidence unavailable: {type(error).__name__}")
            return False
        if not isinstance(record, dict):
            return False
        expected = {'schema': 1, 'repository': self.repo.removeprefix('repos/'), 'run_id': run['id'],
                    'attempt': 1, 'workflow': BATCH_WORKFLOW, 'lane': self.lane,
                    'event': run['event'], 'profile': 'full', 'eligible': True, 'tested_sha': self.sha}
        return all(record.get(key) == value for key, value in expected.items())


def require_suites(repo, branch, sha, summary):
    deadline = time.monotonic() + 345 * 60
    pending = []
    discarded = {'basic': set(), 'feature': set()}

    def select(gate):
        candidates = [run for run, _, _ in gate.matching_runs()
                      if run['id'] not in discarded[gate.lane]]
        passed = next((run for run in candidates if gate.passed(run)), None)
        if passed:
            gate.report('Reused', passed)
            return None
        running = next((run for run in candidates if run['status'] != 'completed'), None)
        if not running and candidates:
            raise RuntimeError(
                f'No complete first-attempt {gate.lane} evidence passed. Fix the failure before release.')
        run = running or gate.dispatch()
        gate.report('Waiting for' if running else 'Dispatched', run)
        return gate, run, time.monotonic()

    for lane in ('basic', 'feature'):
        selected = select(SuiteGate(repo, branch, sha, summary, lane))
        if selected:
            pending.append(selected)
    while pending:
        remaining = []
        for gate, run, dispatched_at in pending:
            if time.monotonic() >= deadline:
                raise RuntimeError('Timed out waiting for the independent Basic and Feature suites under their shared budget.')
            current = gate.first_attempt(read_json(f"{gate.runs}/{run['id']}"))
            if not gate.matches(current):
                # GitHub briefly shows the workflow label before evaluating run-name.
                if current['status'] != 'completed' and time.monotonic() - dispatched_at < 30:
                    remaining.append((gate, run, dispatched_at))
                    continue
                raise RuntimeError('Nightly suite identity does not match the exact release profile and revision.')
            if current['status'] == 'completed':
                if gate.passed(current):
                    gate.report('Passed', current)
                elif not gate.admitted(current):
                    discarded[gate.lane].add(run['id'])
                    selected = select(gate)
                    if selected:
                        remaining.append(selected)
                else:
                    raise RuntimeError(f'{gate.lane} did not pass its complete test aggregate.')
            else:
                remaining.append((gate, run, dispatched_at))
        pending = remaining
        if pending:
            time.sleep(30)


def split_source(repo, sha):
    command = ['gh', 'api', f'repos/{repo}/contents/.github/ci-test-classification.json?ref={sha}']
    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode == 0:
        return True
    if 'HTTP 404' in result.stderr:
        return False
    raise RuntimeError('Cannot establish the release source test policy: ' + result.stderr.strip())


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
        # Maintenance uses the full manual workflow that validates the pinned Web SHA and version.
        if not maintenance and split_source(os.environ['GITHUB_REPOSITORY'], sha):
            require_suites(os.environ['GITHUB_REPOSITORY'], branch, sha, Path(os.environ['GITHUB_STEP_SUMMARY']))
        else:
            gate.require()
    except (RuntimeError, subprocess.CalledProcessError) as error:
        raise SystemExit(f"::error::{error}") from None


if __name__ == "__main__":
    main()
