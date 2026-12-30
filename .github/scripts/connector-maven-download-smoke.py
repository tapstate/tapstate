#!/usr/bin/env python3
"""Replay the committed Maven setup step with controlled curl results and time."""

from contextlib import suppress
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tarfile
import tempfile
import textwrap
import time


def block_job():
    # A leaked child must not keep the parent's output pipe open and hide the
    # liveness assertion behind a communicate timeout.
    with open(os.devnull, 'wb') as sink:
        os.dup2(sink.fileno(), sys.stdout.fileno())
        os.dup2(sink.fileno(), sys.stderr.fileno())
    pending = Path('job.pid.tmp')
    pending.write_text(str(os.getpid()))
    pending.rename('job.pid')
    os.execv('/bin/sleep', ['sleep', '30'])


def fixture_command(command, args):
    clock = Path(os.environ['CLOCK'])
    now = int(clock.read_text())
    if command == 'sleep':
        delay = int(args[0])
        with Path('backoffs').open('a') as log:
            print(delay, file=log)
        if os.environ.get('CANCEL_JOB') == 'sleep':
            block_job()
        clock.write_text(str(now + delay * 1000 + int(os.environ.get('BACKOFF_OVERRUN', '0'))))
        return 0

    script = json.loads(os.environ['TRANSFERS'])
    calls = Path('calls')
    count = len(calls.read_text().splitlines()) if calls.exists() else 0
    assert args[0] == '--disable' and all(not arg.startswith('--retry') for arg in args)
    limit = round(float(args[args.index('--max-time') + 1]) * 1000)
    with calls.open('a') as log:
        print(limit, file=log)
    if os.environ.get('CANCEL_JOB') == 'curl':
        block_job()
    delay, status, http_status, error, *headers = script[count]
    clock.write_text(str(now + delay))
    output = args[args.index('--write-out') + 1]
    retry_after = headers[0] if headers else ''
    print(output.replace('%{http_code}', http_status).replace('%header{retry-after}', retry_after)
          .replace(r'\n', '\n'), end='')
    if error:
        print(error, file=sys.stderr)
    if status == 0:
        target = Path(args[args.index('--output') + 1])
        target.write_bytes(Path('distribution.tar.gz').read_bytes())
    return status


def replay(step, version, transfers, expected_exit, limits, diagnostic, *, invalid=False,
           backoff_overrun=0, cancel=None, cancel_transfer=False, cancel_backoff_launch=None,
           backoffs=None, cause=None):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture_home = root / f'apache-maven-{version}'
        (fixture_home / 'bin').mkdir(parents=True)
        mvn = fixture_home / 'bin/mvn'
        mvn.write_text('#!/bin/bash\nprintf "started\\n" > started\n')
        mvn.chmod(0o755)
        with tarfile.open(root / 'distribution.tar.gz', 'w:gz') as archive:
            archive.add(fixture_home, arcname=fixture_home.name)
        fixture_home.rename(root / 'fixture-home')
        digest = hashlib.sha512((root / 'distribution.tar.gz').read_bytes()).hexdigest()

        scripts = root / '.github/scripts'
        (scripts / 'maven-central').mkdir(parents=True)
        (scripts / 'nightly-maven-releases.py').write_text('pass\n')
        (scripts / 'maven-central/install.sh').write_text('exit 0\n')
        clock = root / 'clock'
        clock.write_text('10000')
        env = {
            **os.environ, 'PYTHON_BIN': sys.executable, 'FIXTURE_SCRIPT': str(Path(__file__).resolve()),
            'CLOCK': str(clock), 'RUNNER_TEMP': tmp, 'GITHUB_PATH': str(root / 'path'),
            'GITHUB_ENV': str(root / 'env'), 'MAVEN_VERSION': version,
            'MAVEN_SHA512': '0' * 128 if invalid else digest, 'TRANSFERS': json.dumps(transfers),
            'BACKOFF_OVERRUN': str(backoff_overrun),
            'CANCEL_JOB': 'curl' if cancel_transfer else 'sleep' if cancel or cancel_backoff_launch else '',
            'CANCEL_BACKOFF_LAUNCH': str(int(cancel_backoff_launch)) if cancel_backoff_launch else '',
        }
        shims = r"""
curl() { exec "$PYTHON_BIN" "$FIXTURE_SCRIPT" curl "$@"; }
sleep() { exec "$PYTHON_BIN" "$FIXTURE_SCRIPT" sleep "$@"; }
python3() {
  if [[ "$*" == *time.monotonic_ns* ]]; then
    cat "$CLOCK"
  elif [[ "$2" == - ]]; then
    "$PYTHON_BIN" -B -c 'import sys, time; time.time = lambda: 0; exec(sys.stdin.read())' "$3"
  else
    command python3 "$@"
  fi
}
if [[ -n "$CANCEL_BACKOFF_LAUNCH" ]]; then
  launches=0
  trap 'if [[ "$BASH_COMMAND" == "child=\$!" ]]; then
    launches=$(( launches + 1 ))
    if (( launches == 2 )); then kill -s "$CANCEL_BACKOFF_LAUNCH" "$$"; fi
  fi' DEBUG
fi
"""
        with subprocess.Popen(['bash', '--noprofile', '--norc', '-c', shims + step],
                              cwd=root, env=env, start_new_session=True,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) as proc:
            try:
                if cancel:
                    ready = root / 'job.pid'
                    deadline = time.monotonic() + 5
                    while not ready.exists() and proc.poll() is None and time.monotonic() < deadline:
                        time.sleep(0.01)
                    child = int(ready.read_text())
                    proc.send_signal(cancel)
                output, _ = proc.communicate(timeout=8)
                assert proc.returncode == expected_exit and diagnostic in output, (proc.returncode, output)
                if cause is not None:
                    assert cause in output, output
                if cancel:
                    try:
                        os.kill(child, 0)
                    except ProcessLookupError:
                        pass
                    else:
                        raise AssertionError('Maven setup child survived cancellation')
            except subprocess.TimeoutExpired as error:
                raise AssertionError(('Maven setup did not stop', error.output)) from None
            finally:
                with suppress(ProcessLookupError):
                    os.killpg(proc.pid, signal.SIGKILL)
        assert list(map(int, (root / 'calls').read_text().splitlines())) == limits
        if backoffs is not None:
            recorded = (root / 'backoffs').read_text().splitlines() if (root / 'backoffs').exists() else []
            assert list(map(int, recorded)) == backoffs, recorded
        assert all((root / name).exists() == (expected_exit == 0) for name in ('started', 'env', 'path'))
        assert fixture_home.exists() == (expected_exit == 0)


def main():
    workflow = (Path(__file__).resolve().parent.parent / 'workflows/real-connectors.yml').read_text()
    section = workflow.split('      - name: Pin the connector Maven toolchain\n', 1)[1]
    section = section.split('\n      - ', 1)[0]
    version = re.search(r'MAVEN_VERSION: "([^"]+)"', section)[1]
    step = textwrap.dedent(section.split('        run: |\n', 1)[1]) + '\n'
    reset = (50, 35, '000', 'curl: (35) Recv failure: Connection reset by peer')
    success = (100, 0, '200', '')
    replay(step, version, [(262100, 0, '200', '')], 0, [360000], ': OK')
    replay(step, version, [reset, success], 0, [360000, 358950], ': OK')
    receive_reset = (50, 56, '200', 'curl: (56) Recv failure: Connection reset by peer')
    replay(step, version, [receive_reset, success], 0, [360000, 358950], ': OK',
           backoffs=[1], cause='Connection reset by peer')
    replay(step, version, [(358000, *reset[1:]), (999, *success[1:])],
           0, [360000, 1000], ': OK')
    replay(step, version, [(360000, *success[1:])], 28, [360000], 'deadline exhausted')
    replay(step, version, [(360000, 28, '200', 'transfer timed out')],
           28, [360000], 'deadline exhausted')
    replay(step, version, [(359000, *reset[1:])], 28, [360000], 'deadline exhausted')
    replay(step, version, [(358000, *reset[1:])], 28, [360000], 'deadline exhausted',
           backoff_overrun=1000)
    replay(step, version, [reset] * 4, 35, [360000, 358950, 356900, 352850], 'curl exit 35')
    for status, kind in ((5, 'proxy'), (6, 'host')):
        failure = f'Could not resolve {kind}'
        replay(step, version, [(50, status, '000', failure), success], 0,
               [360000, 358950], ': OK', backoffs=[1], cause=failure)
    transient_failures = [(28, '000')] + [(22, str(code)) for code in (408, 429, 500, 502, 503, 504)]
    for status, http_status in transient_failures:
        replay(step, version, [(50, status, http_status, 'temporary error'), success],
               0, [360000, 358950], ': OK')
    limited = (50, 22, '429', 'HTTP 429', '12')
    unavailable = (50, 22, '503', 'HTTP 503', 'Thu, 01 Jan 1970 00:00:09 GMT')
    replay(step, version, [limited, unavailable, success], 0,
           [360000, 347950, 338900], ': OK', backoffs=[12, 9])
    for header in ('invalid', '0', 'Wed, 31 Dec 1969 23:59:59 GMT'):
        replay(step, version, [(*limited[:4], header), success], 0,
               [360000, 358950], ': OK', backoffs=[1])
    for response, insufficient in (
        (limited, '429'), (unavailable, '503'), ((*limited[:4], '99999999999999999999999'), '429'),
    ):
        replay(step, version, [(351000, *response[1:])], 28, [360000],
               f'deadline exhausted before Retry-After for HTTP {insufficient}',
               backoffs=[], cause=f'HTTP {insufficient}')
    for status, http_status, error in (
        (22, '404', 'HTTP 404'), (60, '000', 'certificate failed'),
        (23, '200', 'write failed'), (35, '000', 'wrong version number'),
        (56, '200', 'Recv failure: unexpected EOF'),
    ):
        replay(step, version, [(50, status, http_status, error)], status, [360000],
               f'Maven download failed (curl exit {status})', cause=error)
    replay(step, version, [success], 1, [360000], 'archive verification failed', invalid=True)
    for signum in (signal.SIGTERM, signal.SIGINT):
        replay(step, version, [success], 128 + signum, [360000], 'setup cancelled',
               cancel=signum, cancel_transfer=True, backoffs=[])
        replay(step, version, [reset], 128 + signum, [360000], 'setup cancelled', cancel=signum)
        replay(step, version, [(*limited[:4], '35')], 128 + signum, [360000], 'setup cancelled',
               cancel=signum, backoffs=[35], cause='HTTP 429')
        replay(step, version, [limited], 128 + signum, [360000], 'setup cancelled',
               cancel_backoff_launch=signum, cause='HTTP 429')
    print('Connector Maven download smoke: shared cutoff, Retry-After, archive and backoff cancellation passed.')


if __name__ == '__main__':
    if len(sys.argv) > 1:
        sys.exit(fixture_command(sys.argv[1], sys.argv[2:]))
    main()
