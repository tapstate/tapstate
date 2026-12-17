#!/usr/bin/env bash
# Exercise executable calls and the event policy, including the live workflow wiring.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
python3 - "$here" <<'PY'
from pathlib import Path
import subprocess
import os
import sys
import tempfile

scripts = Path(sys.argv[1])
gate = scripts / 'one-verify.sh'


def workflow(command='mvn -B verify', trigger='[push]', extra=''):
    return f'''name: Fixture
on: {trigger}
jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - run: |
{''.join('          ' + line + chr(10) for line in command.splitlines())}{extra}'''


cases = [
    ('one full call', {'one.yml': workflow()}, True, ['one.yml:test']),
    ('two workflows with Bash time', {'one.yml': workflow(), 'two.yml': workflow('time mvn -B verify')}, False, ['one.yml:test', 'two.yml:test']),
    ('two workflows with portable Bash time', {'one.yml': workflow(), 'two.yml': workflow('time -p mvn -B verify')}, False, ['found 2']),
    ('two workflows with external time', {'one.yml': workflow(), 'two.yml': workflow('/usr/bin/time -p mvn -B verify')}, False, ['found 2']),
    ('one timed call', {'one.yml': workflow('time mvn -B verify')}, True, ['found 1']),
    ('two workflows', {'one.yml': workflow(), 'two.yml': workflow()}, False, ['one.yml:test', 'two.yml:test']),
    ('two calls in one step', {'one.yml': workflow('mvn verify; mvn -B verify')}, False, ['found 2']),
    ('two jobs', {'one.yml': workflow() + '  other:\n    steps:\n      - run: mvn verify\n'}, False, ['one.yml:test', 'one.yml:other']),
    ('comments and text', {'one.yml': workflow('# mvn -B verify\necho "mvn -B verify"\nmvn -B verify # mvn verify')}, True, ['found 1']),
    ('comments retain the reverse assertion', {'one.yml': workflow('# mvn verify\nmvn verify\nmvn verify')}, False, ['found 2']),
    ('inline comments preserve command boundaries', {'one.yml': workflow('mvn verify # first suite\nmvn verify # second suite')}, False, ['found 2']),
    ('continued invocation', {'one.yml': workflow('mvn -B \\\n  verify')}, True, ['found 1']),
    ('install is a test lifecycle', {'one.yml': workflow('mvn -B install')}, True, ['found 1']),
    ('test lifecycle', {'one.yml': workflow('./mvnw -B test')}, True, ['found 1']),
    ('skip false runs tests', {'one.yml': workflow('mvn -DskipTests=false verify')}, True, ['found 1']),
    ('skipped install is not another suite', {'one.yml': workflow('mvn -DskipTests install\nmvn verify')}, True, ['found 1']),
    ('selected tests are not another suite', {'one.yml': workflow('mvn -pl runtime/engine -am test -Dtest=JoinPerformanceGateTest\nmvn verify')}, True, ['found 1']),
    ('manual is outside automatic budget', {'one.yml': workflow(), 'manual.yml': workflow(trigger='[workflow_dispatch]')}, True, ['found 1']),
    ('name is not a command', {'one.yml': workflow(extra='      - name: mvn verify\n        run: echo done\n')}, True, ['found 1']),
    ('empty fails closed', {'one.yml': workflow('echo done')}, False, ['found 0']),
    ('quoted run', {'one.yml': workflow().replace('run: |\n          mvn -B verify', 'run: "mvn -B verify"')}, True, ['found 1']),
    ('folded run', {'one.yml': workflow().replace('run: |', 'run: >-')}, True, ['found 1']),
    ('logical shard suite', {'one.yml': workflow('.github/scripts/ci-shard.sh run --plan plan.json --shard "$SHARD"')}, True, ['found 1']),
    ('unsharded matrix repeats the suite', {'one.yml': workflow().replace('    runs-on:', '    strategy:\n      matrix: {copy: [one, two]}\n    runs-on:')}, False, ['matrix']),
    ('inline strategy repeats the suite', {'one.yml': workflow().replace('    runs-on:', '    strategy: {matrix: {copy: [one, two]}}\n    runs-on:')}, False, ['matrix']),
    ('dynamic full-suite matrix cannot prove one execution', {'one.yml': workflow().replace('    runs-on:', '    strategy:\n      matrix: ${{ fromJSON(needs.plan.outputs.matrix) }}\n    runs-on:')}, False, ['matrix']),
    ('shard matrix remains one logical suite', {'one.yml': workflow('.github/scripts/ci-shard.sh run --plan plan.json --shard "$SHARD"').replace('    runs-on:', '    strategy:\n      matrix: {shard: [one, two]}\n    runs-on:')}, True, ['found 1']),
    ('inline shard strategy remains one logical suite', {'one.yml': workflow('.github/scripts/ci-shard.sh run --plan plan.json --shard "$SHARD"').replace('    runs-on:', '    strategy: {matrix: {shard: [one, two]}}\n    runs-on:')}, True, ['found 1']),
    ('second logical shard suite', {'one.yml': workflow('.github/scripts/ci-shard.sh run --plan plan.json --shard "$SHARD"\nmvn verify')}, False, ['found 2']),
    ('push and PR overlap', {'one.yml': workflow(trigger='[push, pull_request]')}, False, ['overlap']),
    ('wildcard branch and PR overlap', {'one.yml': workflow(trigger='\n  push:\n    branches: [main, "ws/**"]\n  pull_request:\n    branches: [main]')}, False, ['overlap']),
    ('protected maintenance push verifies the merge commit',
     {'one.yml': workflow(trigger='\n  push:\n    branches: [main, "maintenance/*"]\n  pull_request:\n    branches: [main, "maintenance/*"]')},
     True, ['found 1']),
    ('maintenance does not exempt other push patterns',
     {'one.yml': workflow(trigger='\n  push:\n    branches: [main, "maintenance/*", "ws/**"]\n  pull_request:\n    branches: [main, "maintenance/*"]')},
     False, ['overlap']),
    ('main push and PR disjoint', {'one.yml': workflow(trigger='\n  push:\n    branches:\n      - main\n    tags:\n      - "v*"\n  pull_request:\n    branches:\n      - main\n  workflow_dispatch:')}, True, ['found 1']),
    ('flow jobs fail closed', {'one.yml': workflow(), 'two.yml': 'on: push\njobs: {duplicate: {steps: [{run: mvn verify}]}}\n'}, False, ['unsupported']),
    ('flow steps fail closed', {'one.yml': workflow(), 'two.yml': 'on: push\njobs:\n  duplicate:\n    steps: [{run: mvn verify}]\n'}, False, ['unsupported']),
    ('module working directory is not a full suite', {'one.yml': workflow(extra='      - run: mvn verify\n        working-directory: e2e\n')}, True, ['found 1']),
]
for wrapped in ["bash -c 'mvn -B verify'", "sh -ec 'mvn -B verify'", 'timeout 30m mvn verify',
                'timeout --signal=TERM --kill-after=5s 30m mvn verify', 'nice mvn verify',
                'nice -n 5 mvn verify', 'stdbuf -o0 mvn verify', 'xargs mvn verify',
                'env -i mvn verify', 'unknown-wrapper mvn verify', 'unknown-wrapper "mvn -B verify"', 'bash -c "$COMMAND"',
                "bash -c 'mvn verify; mvn verify'", 'bash -x ./mvnw verify']:
    cases.append(('wrapped duplicate: '+wrapped, {'one.yml': workflow(), 'two.yml': workflow(wrapped)}, False, []))
for wrapped in ["bash -c 'mvn -B verify'", 'timeout 30m mvn verify', 'nice -n 5 mvn verify',
                'stdbuf -o0 mvn verify', 'env -i mvn verify']:
    cases.append(('one wrapped call: '+wrapped, {'one.yml': workflow(wrapped)}, True, ['found 1']))
cases.append(('quoted shell diagnostic', {'one.yml': workflow("bash -c 'echo mvn verify'\nmvn verify")}, True, ['found 1']))
observer='.github/scripts/ci-build-observation.sh --root . --work-dir "$RUNNER_TEMP/observation" --output "$RUNNER_TEMP/observation/summary.json" --shard-id build -- '
cases.extend([
    ('observed skipped install', {'one.yml':workflow(observer+'mvn -B -DskipTests install\nmvn verify')}, True, ['found 1']),
    ('observed full suite', {'one.yml':workflow(observer+'mvn -B verify')}, True, ['found 1']),
    ('observed duplicate suite', {'one.yml':workflow(observer+'mvn -B verify\nmvn verify')}, False, ['found 2']),
    ('observed suite under shell', {'one.yml':workflow('bash '+observer+'mvn verify\nmvn verify')}, False, ['found 2']),
    ('observer missing separator', {'one.yml':workflow(observer.replace(' -- ', ' ')+'mvn verify')}, False, ['unsupported']),
    ('observer missing scope', {'one.yml':workflow(observer.replace(' --shard-id build', '')+'mvn verify')}, False, ['incomplete']),
    ('observer unknown option', {'one.yml':workflow(observer.replace(' -- ', ' --other hidden -- ')+'mvn verify')}, False, ['unsupported']),
])
supervisor='.github/scripts/ci-pr-work.sh --root . --event-inputs event.json --output work.json --phase verify -- '
cases.extend([
    ('supervised skipped prepare', {'one.yml':workflow(supervisor+observer+'mvn -B -DskipTests install\nmvn verify')}, True, ['found 1']),
    ('supervised shard suite', {'one.yml':workflow(supervisor+'.github/scripts/ci-shard.sh run --plan plan.json --shard rest')}, True, ['found 1']),
    ('supervised duplicate suite', {'one.yml':workflow(supervisor+'mvn verify\nmvn verify')}, False, ['found 2']),
    ('supervisor missing separator', {'one.yml':workflow(supervisor.replace(' -- ', ' ')+'mvn verify')}, False, ['unsupported']),
    ('supervisor missing source', {'one.yml':workflow(supervisor.replace(' --event-inputs event.json', '')+'mvn verify')}, False, ['incomplete']),
    ('supervisor unknown option', {'one.yml':workflow(supervisor.replace(' -- ', ' --other hidden -- ')+'mvn verify')}, False, ['unsupported']),
    ('supervisor duplicate option', {'one.yml':workflow(supervisor.replace(' -- ', ' --phase verify -- ')+'mvn verify')}, False, ['unsupported']),
])
# Prove that the wrapper fixture executes a second suite using a harmless recorder.
# This is an independent shell observation, not a prediction from the gate parser.
with tempfile.TemporaryDirectory() as temporary:
    directory = Path(temporary)
    recorder = directory / 'mvn'
    recorder.write_text('#!/usr/bin/env bash\nprintf "%s\\n" "$*" >> "$CALL_RECORD"\n')
    recorder.chmod(0o755)
    record = directory / 'calls'
    environment = dict(os.environ, PATH=str(directory) + os.pathsep + os.environ['PATH'], CALL_RECORD=str(record))
    for wrapper in ('time', 'time -p', '/usr/bin/time -p'):
        record.write_text('')
        run = subprocess.run(['bash', '-c', 'mvn -B verify\n' + wrapper + ' mvn -B verify'], env=environment, capture_output=True, text=True)
        assert run.returncode == 0, run.stdout + run.stderr
        assert record.read_text().splitlines() == ['-B verify', '-B verify'], wrapper
    print('time recorder: 3 wrappers each executed exactly 2 Maven calls', flush=True)
    for wrapped in ["bash -c 'mvn -B verify'", "sh -ec 'mvn -B verify'", 'nice -n 5 mvn -B verify',
                    'env -i PATH="'+environment['PATH']+'" CALL_RECORD="'+str(record)+'" mvn -B verify']:
        record.write_text('')
        run=subprocess.run(['bash','-c','mvn -B verify\n'+wrapped],env=environment,capture_output=True,text=True)
        assert run.returncode==0, run.stdout+run.stderr
        assert record.read_text().splitlines()==['-B verify','-B verify'], wrapped
    print('shell/env/nice recorder: 4 wrappers each executed exactly 2 Maven calls',flush=True)

with tempfile.TemporaryDirectory() as temporary:
    directory = Path(temporary)
    for name, files, success, messages in cases:
        for path in directory.iterdir():
            path.unlink()
        for filename, content in files.items():
            (directory / filename).write_text(content)
        result = subprocess.run(['bash', str(gate), str(directory)], capture_output=True, text=True)
        output = result.stdout + result.stderr
        assert (result.returncode == 0) == success, (name, result.returncode, output)
        assert all(message in output for message in messages), (name, output)

# The real entry point must run both the gate and its tests from catalog-scripts.
ci = (scripts.parent / 'workflows/ci.yml').read_text()
catalog = ci.split('\n  catalog-scripts:\n', 1)[1]
import re
catalog = re.split(r'\n  [\w-]+:\n', catalog, maxsplit=1)[0]
assert re.search(r'^\s+run: (?:bash )?\.github/scripts/one-verify\.sh\s*$', catalog, re.M), 'catalog-scripts does not invoke the structural gate'
assert re.search(r'^\s+(?:run: )?bash \.github/scripts/one-verify-smoke\.sh\s*$', catalog, re.M), 'catalog-scripts does not invoke its regression'
result = subprocess.run(['bash', str(gate)], capture_output=True, text=True)
assert result.returncode == 0, result.stdout + result.stderr
template = (scripts.parent / 'PULL_REQUEST_TEMPLATE.md').read_text()
assert '**CI cost delta and lane placement:**' in template
assert '.github/workflows/README.md' in template and 'ci-timing.sh' in template
placement = (scripts.parent / 'workflows/README.md').read_text()
assert 'gh workflow run ci.yml --ref <branch>' in placement
assert 'path- or label-gated' in placement and 'scheduled lane' in placement
print(f'one-verify smoke: {len(cases)} admission cases and live workflow wiring passed')
PY
