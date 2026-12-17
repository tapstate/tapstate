#!/usr/bin/env bash
# The two workflows that carry SonarQube to a pull request from a fork, asserted at the file level.
#
# Why file level and not behaviour: the property that matters about fork-sonar-notice is a property
# of the FILE - that it contains no checkout. `pull_request_target` runs with a writable token and
# with this repository's own workflow code; the moment such a file also checks out the contributor's
# branch, that token is theirs. No amount of runtime testing establishes the absence of a step, and
# the day someone adds one "just to read the diff" is the day this matters.
#
# Read the directives, not the prose. Every comment is stripped before anything is matched, because
# the file explains at length why it has no checkout - and a check that cannot tell an explanation
# from an instruction fails on the explanation.
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
wf="$here/../workflows"
scratch="$(mktemp -d)"; trap 'rm -rf "$scratch"' EXIT
passed=0; failed=0

check() { # check <name> <0-or-1>
  if [ "$2" = 0 ]; then printf '  ok    %s\n' "$1"; passed=$((passed + 1))
  else printf '  FAIL  %s\n' "$1"; failed=$((failed + 1)); fi
}
directives() { grep -v '^[[:space:]]*#' "$1" > "$scratch/$(basename "$1")"; printf '%s' "$scratch/$(basename "$1")"; }

echo "fork-sonar cases"

notice="$wf/fork-sonar-notice.yml"
check "the notice workflow exists" "$([ -f "$notice" ] && echo 0 || echo 1)"
nd="$(directives "$notice")"
check "it never checks out the pull request" \
  "$(grep -q 'actions/checkout' "$nd" && echo 1 || echo 0)"
check "it runs on pull_request_target, which is why the rule above exists" \
  "$(grep -q 'pull_request_target' "$nd" && echo 0 || echo 1)"
check "it fires only for a fork" \
  "$(grep -qF 'head.repo.full_name != github.repository' "$nd" && echo 0 || echo 1)"
check "it can write, or it could not label at all" \
  "$(grep -q 'pull-requests: write' "$nd" && echo 0 || echo 1)"
check "the label it applies is the one the maintainer scans for" \
  "$(grep -q 'needs-sonar-review' "$nd" && echo 0 || echo 1)"

analyze="$wf/sonar-pr.yml"
check "the analysis workflow exists" "$([ -f "$analyze" ] && echo 0 || echo 1)"
ad="$(directives "$analyze")"
# All three, and each for a different reason: without key the run is filed as a branch analysis and
# overwrites the project's own state; without branch and base the pull request has no shape on the
# server. The plugin autodetects them from a pull_request event, and this is a workflow_dispatch.
for prop in sonar.pullrequest.key sonar.pullrequest.branch sonar.pullrequest.base; do
  check "it passes $prop explicitly" "$(grep -qF "$prop" "$ad" && echo 0 || echo 1)"
done
check "it is triggered by a person, not by the pull request" \
  "$(grep -q 'workflow_dispatch' "$ad" && echo 0 || echo 1)"
check "it checks out the merge result, not the head" \
  "$(grep -qF '/merge' "$ad" && echo 0 || echo 1)"
# The mirror of the notice workflow's rule: this one DOES build the contributor's code, which is
# exactly why it may not be triggered by the pull request itself.
check "and it is not a pull_request_target" \
  "$(grep -q 'pull_request_target' "$ad" && echo 1 || echo 0)"

# Exercise the boundary with a real checkout and a recording scanner.
python3 - "$here" <<'PYTEST'
from pathlib import Path
import json, os, re, runpy, subprocess, sys, tempfile

here = Path(sys.argv[1])
workflow = (here / '../workflows/sonar-pr.yml').read_text()

def job(name):
    return re.split(r'^  [\w-]+:\n', workflow.split(f'  {name}:\n', 1)[1], maxsplit=1, flags=re.M)[0]

assert "needs.resolve.outputs.fork == 'false'" in job('analyze')
builder = job('build-fork')
scanner = job('analyze-fork')
assert "needs.resolve.outputs.fork == 'true'" in builder
assert "needs.resolve.outputs.fork == 'true'" in scanner
assert 'secrets.' not in builder and 'cache:' not in builder
assert 'mvn -B -Dapi.version=1.44 verify' in builder and 'jacoco:report@jacoco-report-reactor' in builder
assert 'mvn ' not in scanner and 'secrets.SONAR_TOKEN' in scanner
assert 'github.workflow_sha' in scanner
assert 'needs.resolve.outputs.head_sha' in builder and 'needs.resolve.outputs.head_sha' in scanner
assert 'needs.build-fork.outputs.inputs' in scanner
assert 'merge-multiple: true' in scanner, 'ID downloads must unpack directly into the input directory'

with tempfile.TemporaryDirectory() as temporary:
    work = Path(temporary).resolve()
    source, inputs = work / 'source', work / 'inputs'
    for path in (
        source / 'benchmarks/src/main/java/StandaloneBenchmark.java',
        source / 'module/src/main/java/Example.java',
        source / 'module/src/test/java/ExampleTest.java',
        source / 'sonar-project.properties',
        inputs / 'module/target/classes/Example.class',
        inputs / 'module/target/test-classes/ExampleTest.class',
        inputs / 'module/target/site/jacoco/jacoco.xml',
        inputs / 'module/target/sonar-dependencies/example.jar',
    ):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('fixture')
    (source / 'pom.xml').write_text('<project><modules><module>module</module></modules></project>')
    (source / 'module/pom.xml').write_text('<project/>')
    subprocess.run(['git', 'init', '-q'], cwd=source, check=True)
    subprocess.run(['git', 'add', '.'], cwd=source, check=True)
    subprocess.run(['git', '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.com',
                    'commit', '-qm', 'fixture'], cwd=source, check=True)
    head = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=source, text=True).strip()
    verifier = scanner.split('      - name: Verify the fork revision is current\n', 1)[1]
    verifier = verifier.split('        run: |\n', 1)[1].split('      - name:', 1)[0]
    verifier = '\n'.join(line[10:] for line in verifier.splitlines())
    gh = work / 'gh'
    gh.write_text('#!/bin/sh\nprintf "%s\\n" "$PR_STATE_FIXTURE"\n')
    gh.chmod(0o700)
    verify_environment = dict(os.environ, PATH=f'{work}:{os.environ["PATH"]}',
                              PR='17', REPO='test/example', HEAD_SHA=head, BASE_SHA=head)
    for candidate, expected in ((head, 0), ('b' * 40, 1)):
        verify_environment['PR_STATE_FIXTURE'] = json.dumps(
            {'state': 'OPEN', 'headRefOid': candidate, 'baseRefOid': head})
        result = subprocess.run(['bash', '-c', verifier], env=verify_environment,
                                cwd=work, capture_output=True)
        assert result.returncode == expected, result.stderr.decode()
    executable = work / 'sonar-scanner'
    record = work / 'scan.json'
    executable.write_text(
        '#!/usr/bin/env python3\n'
        'import json, os, sys\n'
        'from pathlib import Path\n'
        'settings = Path(sys.argv[1].split("=", 1)[1])\n'
        'assert settings.parent != Path.cwd() and len(sys.argv) == 2\n'
        'Path(os.environ["SCAN_RECORD"]).write_text(json.dumps(settings.read_text().splitlines()))\n'
    )
    executable.chmod(0o700)
    command = [sys.executable, str(here / 'sonar-fork-scan.py'), str(source), str(inputs), str(work)]
    environment = dict(os.environ, PATH=f'{work}:{os.environ["PATH"]}', SCAN_RECORD=str(record),
                       PR='17', HEAD_REF='feature', BASE_REF='main', HEAD_SHA='a' * 40,
                       SONAR_TOKEN='test-token', SONAR_HOST_URL='https://example.invalid')
    subprocess.run(command, env=environment, check=True)
    args = json.loads(record.read_text())
    assert 'sonar.projectKey=tapstate' in args and 'sonar.pullrequest.key=17' in args
    assert 'sonar.scm.revision=' + 'a' * 40 in args
    assert 'sonar.projectDate=' + (work / 'fork-sonar-expected-date.txt').read_text() in args
    assert 'sonar.sources=module/src/main/java' in args
    assert 'sonar.java.test.binaries=' + str(inputs / 'module/target/test-classes') in args
    assert 'sonar.coverage.jacoco.xmlReportPaths=' + str(inputs / 'module/target/site/jacoco/jacoco.xml') in args
    record.unlink()
    result = subprocess.run(command, env=dict(environment, HEAD_REF='feature/${placeholder}'),
                            capture_output=True, text=True)
    assert result.returncode and 'Property interpolation' in result.stderr and not record.exists()
    (inputs / 'sonar-project.properties').write_text('fixture')
    result = subprocess.run(command, env=environment, capture_output=True, text=True)
    assert result.returncode and 'Unexpected scanner input' in result.stderr and not record.exists()
    (inputs / 'sonar-project.properties').unlink()
    (inputs / 'module/target/classes/Example.class').unlink()
    result = subprocess.run(command, env=environment, capture_output=True, text=True)
    assert result.returncode and 'Missing classes' in result.stderr and not record.exists()

    receipt = runpy.run_path(str(here / 'sonar-fork-receipt.py'))['record']
    analysis_date = ['old-date']
    def sonar_api(endpoint, **parameters):
        if endpoint == 'api/project_pull_requests/list':
            assert parameters == {'project': 'tapstate'}
            return {'pullRequests': [{'key': '17', 'analysisDate': analysis_date[0]}]}
        assert endpoint == 'api/ce/task' and parameters == {'id': 'task-17'}
        return {'task': {'status': 'SUCCESS', 'analysisId': 'analysis-17'}}

    (work / 'fork-sonar-expected-date.txt').write_text('new-date')
    (work / 'fork-sonar-task.txt').write_text('ceTaskId=task-17\n')
    try:
        receipt(sonar_api, work, '17', head)
    except ValueError as error:
        assert 'does not match this scan' in str(error)
    else:
        raise AssertionError('unrelated Sonar analysis accepted')
    analysis_date[0] = 'new-date'
    receipt(sonar_api, work, '17', head)
    issued = json.loads((work / 'fork-sonar-receipt.json').read_text())
    assert issued == {'project': 'tapstate', 'pr': 17, 'head': head, 'task': 'task-17',
                      'analysis': 'analysis-17', 'analysis_date': 'new-date'}
PYTEST
check "fork scanning uses only trusted configuration and admitted inputs" "$?"

printf '\n%s passed, %s failed\n' "$passed" "$failed"
[ "$failed" -eq 0 ]
