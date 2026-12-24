#!/usr/bin/env python3
import os
import subprocess
import textwrap
import tempfile
from pathlib import Path

script = Path(__file__).with_name('ci-snapshot-lock.py')
with tempfile.TemporaryDirectory() as temporary:
    root = Path(temporary)
    producer = root / 'producer/io/tapdata/demo/1-SNAPSHOT'
    worker = root / 'worker/io/tapdata/demo/1-SNAPSHOT'
    producer.mkdir(parents=True)
    worker.mkdir(parents=True)
    (producer / 'demo-1-SNAPSHOT.jar').write_bytes(b'old snapshot')
    (producer / 'demo-1-SNAPSHOT.pom').write_bytes(b'pom')
    (producer / '_remote.repositories').write_text('demo-1-SNAPSHOT.jar>nexus-snapshots=\n')
    (worker / 'demo-1-SNAPSHOT.jar').write_bytes(b'new snapshot')
    (worker / 'stale.jar').write_bytes(b'stale')
    lock = root / 'lock'
    subprocess.run(['python3', str(script), 'capture', str(root / 'producer'), str(lock)], check=True)
    subprocess.run(['python3', str(script), 'restore', str(lock), str(root / 'worker')], check=True)
    assert (worker / 'demo-1-SNAPSHOT.jar').read_bytes() == b'old snapshot'
    assert not (worker / 'stale.jar').exists()
    (lock / 'io/tapdata/demo/1-SNAPSHOT/demo-1-SNAPSHOT.jar').write_bytes(b'tampered')
    result = subprocess.run(['python3', str(script), 'restore', str(lock), str(root / 'worker')], capture_output=True)
    assert result.returncode != 0
    assert (worker / 'demo-1-SNAPSHOT.jar').read_bytes() == b'old snapshot'
    print('snapshot lock: freezes producer bytes, replaces stale cache and rejects tampering')


def artifact_identity_cases():
    action = script.parents[1] / 'actions/download-maven-inputs/action.yml'
    yaml = action.read_text()
    identity = textwrap.dedent(yaml.split('    - name: Identify the sealed artifact\n', 1)[1]
                               .split('      run: |\n', 1)[1].split('    - uses:', 1)[0])
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        gh = root / 'gh'
        gh.write_text('#!/usr/bin/env bash\nprintf "%s\\n" invoked >> "$GH_CALLS"\nprintf "%s" "$GH_IDS"\n')
        gh.chmod(0o700)
        output, calls = root / 'output', root / 'calls'
        for same_run, attempt, provided, listed, expected, uses_rest in (
                ('true', '1', '123', '', '123', False),
                ('true', '1', '', '123', None, False),
                ('true', '2', '123', '', None, False),
                ('false', '2', '123', '', '123', False),
                ('false', '2', '', '123', '123', True),
                ('false', '2', '', '', None, True),
                ('false', '2', '', '123\n456', None, True)):
            output.unlink(missing_ok=True)
            calls.unlink(missing_ok=True)
            env = dict(os.environ, PATH=str(root) + os.pathsep + os.environ['PATH'],
                       GITHUB_OUTPUT=str(output), GH_CALLS=str(calls), GH_IDS=listed,
                       ORIGINAL_ID=provided, SAME_RUN_FIRST_ATTEMPT=same_run, ARTIFACT_NAME='ci-snapshot-lock',
                       GITHUB_REPOSITORY='tapstate/tapstate', GITHUB_RUN_ID='1', GITHUB_RUN_ATTEMPT=attempt)
            result = subprocess.run(['bash', '-c', identity], env=env, capture_output=True)
            assert (result.returncode == 0) == (expected is not None), (same_run, attempt, provided, listed)
            assert calls.exists() == uses_rest, (same_run, attempt, provided)
            if expected is not None:
                assert output.read_text() == f'id={expected}\n'
    assert "github-token: ${{ inputs.same-run-first-attempt != 'true' && inputs.release-seed != 'native-m2' && github.token || '' }}" in yaml
    print('snapshot lock: attempt-one immutable download avoids REST and original rerun lookup stays fail-closed')


artifact_identity_cases()
