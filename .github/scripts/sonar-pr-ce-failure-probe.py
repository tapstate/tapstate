#!/usr/bin/env python3
"""Replay PR decoration when the current Compute Engine task fails."""

import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
from textwrap import dedent


HEAD = "0c3751398ef6645caf796a498c4c7c615f8dacdf"
PREVIOUS_HEAD = "7247895de41d536aca0ad817805ec29188424dff"
WORKFLOW = Path(__file__).resolve().parents[1] / "workflows/ci.yml"
PASSED = "SonarQube quality gate: **passed**"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def workflow_step(workflow, name):
    step = re.search(
        rf"^      - name: {re.escape(name)}\n(.*?)(?=^ {{0,7}}\S|\Z)",
        workflow, re.M | re.S,
    )
    require(step, f"missing workflow step {name}")
    run = re.search(r"^        run: \|\n((?:^ {10}.*\n|^\n)+)", step[1], re.M)
    require(run, f"missing shell block for {name}")
    return step[1], dedent(run[1])


def comment_enabled(step, outcome):
    condition = re.search(r"^        if: \$\{\{ (.+) \}\}$", step, re.M)
    require(condition, "unsupported PR comment condition")
    expression = condition[1]
    inputs = {
        "always()": True,
        "needs.shard-plan.outputs.docs-only": "false",
        "steps.guard.outputs.run": "true",
        "steps.analyze.outcome": outcome,
        "github.event_name": "pull_request",
    }
    for name, value in inputs.items():
        expression = expression.replace(name, repr(value))
    # Evaluate only Boolean operators and comparisons between the bound literals.
    require(re.fullmatch(r"(?:[\s()]+|True|False|'[a-z_]*'|[!=]=|&&|\|\|)+", expression),
            f"unbound context in PR comment condition: {condition[1]}")
    return eval(expression.replace("&&", " and ").replace("||", " or "), {"__builtins__": {}})


FIXTURE = r'''#!/usr/bin/env python3
import json
import os
from pathlib import Path
import sys

command = Path(sys.argv[0]).name
args = sys.argv[1:]
if command == 'mvn' and 'sonar:sonar' in args and '-Dsonar.qualitygate.wait=true' in args:
    report = Path('target/sonar/report-task.txt')
    report.parent.mkdir(parents=True)
    report.write_text('ceTaskId=failed-current-task\n'
                      'ceTaskUrl=https://sonar.example.invalid/api/ce/task?id=failed-current-task\n')
    print('CE Task finished abnormally with status: FAILED', file=sys.stderr)
    sys.exit(1)
if command == 'curl':
    url = args[-1]
    if url.endswith('/api/ce/task?id=failed-current-task'):
        print('{"task":{"id":"failed-current-task","status":"FAILED"}}')
        sys.exit(0)
    if url.endswith('/api/qualitygates/project_status?projectKey=tapstate&pullRequest=1040'):
        print('{"projectStatus":{"status":"OK"}}')
        sys.exit(0)
    if url.endswith('/api/issues/search?componentKeys=tapstate&pullRequest=1040&resolved=false&ps=100&p=1'):
        print('{"paging":{"pageIndex":1,"pageSize":100,"total":0},"issues":[]}')
        sys.exit(0)
if command == 'gh':
    if args == ['api', '--method', 'GET', 'repos/tapstate/tapstate/pulls/1040', '--jq', '.head.sha']:
        print(os.environ['EXPECTED_HEAD_SHA'])
        sys.exit(0)
    if args[:3] == ['api', '--paginate', 'repos/tapstate/tapstate/issues/1040/comments']:
        print('42')
        sys.exit(0)
    if args[:5] == ['api', '-X', 'PATCH', 'repos/tapstate/tapstate/issues/comments/42', '--input']:
        Path('existing-comment.md').write_text(json.loads(Path(args[5]).read_text())['body'])
        Path('published').write_text('PATCH')
        sys.exit(0)
Path('fixture-error').write_text(f'unexpected fixture call: {command} {args}')
sys.exit(2)
'''


def replay(workflow, directory):
    for command in ("mvn", "curl", "gh"):
        executable = directory / command
        executable.write_text(FIXTURE)
        executable.chmod(0o755)
    env = {
        "PATH": f"{directory}{os.pathsep}{os.environ['PATH']}",
        **{key: os.environ.get(key, str(directory)) for key in ("TMPDIR", "TMP", "TEMP")},
        "RUNNER_TEMP": str(directory),
        "GITHUB_OUTPUT": str(directory / "outputs"),
        "GITHUB_STEP_SUMMARY": str(directory / "summary"),
        "GITHUB_REPOSITORY": "tapstate/tapstate",
        "GITHUB_EVENT_NAME": "pull_request",
        "GITHUB_REF": "refs/pull/1040/merge",
        "GITHUB_RUN_ID": "48209396004",
        "GITHUB_RUN_ATTEMPT": "1",
        "EXPECTED_HEAD_SHA": HEAD,
        "PR_NUMBER": "1040",
        "SONAR_HOST_URL": "https://sonar.example.invalid",
        "SONAR_TOKEN": "fixture-token",
        "GH_TOKEN": "fixture-token",
    }

    def run(shell, **extra):
        result = subprocess.run(["bash", "-e", "-o", "pipefail", "-c", shell], cwd=directory,
                                env={**env, **extra}, capture_output=True, text=True, timeout=15)
        fixture_error = directory / "fixture-error"
        require(not fixture_error.exists(), fixture_error.read_text() if fixture_error.exists() else "")
        return result

    comment = directory / "existing-comment.md"
    previous = f"<!-- sonarqube-gate -->\n{PASSED}\nAnalyzed PR head `{PREVIOUS_HEAD}`.\n"
    comment.write_text(previous)
    _, analyze = workflow_step(workflow, "Analyze admitted coverage")
    scan = run(analyze)
    require(scan.returncode == 1 and "CE Task finished abnormally with status: FAILED" in scan.stderr,
            f"scanner did not reach the CE failure fixture: {scan.stdout}{scan.stderr}")
    print(scan.stderr.strip())

    step, decorate = workflow_step(workflow, "Comment quality gate on PR")
    if comment_enabled(step, "failure"):
        decoration = run(decorate, SONAR_OUTCOME="failure")
        require(decoration.returncode == 0, f"decoration script error: {decoration.stdout}{decoration.stderr}")
        print(decoration.stdout.strip())

    _, report = workflow_step(workflow, "Report analysis outcome")
    check = run(report, DOCS_ONLY="false", BUILD_RESULT="success", SONAR_ENABLED="true", SONAR_OUTCOME="failure")
    require(check.returncode == 1 and not check.stderr, f"required-check control failed: {check.stdout}{check.stderr}")
    print("sonarqube check: exit 1 (BUILD_RESULT=success, SONAR_OUTCOME=failure)")

    published = directory / "published"
    if not published.exists():
        require(comment.read_text() == previous, "comment changed without a captured publication")
        print(f"FAIL: No diagnostic edit was captured. Prior comment still names {PREVIOUS_HEAD}.")
        return 1
    body = comment.read_text()
    print(f"Captured {published.read_text()} of PR #1040 comment:\n{body}", end="")
    if PASSED in body and f"`{HEAD}`" in body:
        print("FAIL: The comment attributed a passing quality gate to the head whose CE task failed.")
        return 1
    attempt_url = (
        f"https://github.com/{env['GITHUB_REPOSITORY']}/actions/runs/"
        f"{env['GITHUB_RUN_ID']}/attempts/{env['GITHUB_RUN_ATTEMPT']}"
    )
    for expected in ("SonarQube analysis processing failed.", f"PR head `{HEAD}`", f"]({attempt_url})"):
        if expected not in body:
            print(f"FAIL: The captured comment is missing {expected!r}.")
            return 1
    return 0


def main():
    try:
        require(len(sys.argv) <= 2, "usage: sonar-pr-ce-failure-probe.py [workflow]")
        for tool in ("bash", "jq"):
            require(shutil.which(tool), f"missing {tool}")
        workflow = Path(sys.argv[1]) if len(sys.argv) == 2 else WORKFLOW
        with tempfile.TemporaryDirectory(prefix="sonar-pr-ce-") as scratch:
            return replay(workflow.read_text(encoding="utf-8"), Path(scratch))
    except (OSError, RuntimeError, SyntaxError, subprocess.TimeoutExpired) as error:
        print(f"Probe setup or execution error: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
