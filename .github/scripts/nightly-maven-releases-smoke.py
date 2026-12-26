"""Exercise the pinned Oracle compiler transfer without contacting a repository."""
import hashlib
import importlib.util
import platform
import runpy
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
from unittest.mock import patch


script = Path(__file__).with_name('nightly-maven-releases.py')
spec = importlib.util.spec_from_file_location('nightly_maven_releases', script)
releases = importlib.util.module_from_spec(spec)
spec.loader.exec_module(releases)

pom = """<project xmlns="http://maven.apache.org/POM/4.0.0">
<properties><protoc.version>3.19.1</protoc.version></properties>
<build><plugins><plugin><artifactId>protobuf-maven-plugin</artifactId>
<configuration><protocArtifact>com.google.protobuf:protoc:${protoc.version}:exe:${os.detected.classifier}</protocArtifact>
</configuration></plugin></plugins></build></project>"""
paths = Path('com/google/protobuf/protoc/3.19.1')
payloads = {filename: filename.encode() for filename in releases.ORACLE_PROTOC_FILES}
pinned = {filename: hashlib.sha256(data).hexdigest() for filename, data in payloads.items()}
executable = 'protoc-3.19.1-linux-x86_64.exe'
compiler_pom = 'protoc-3.19.1.pom'
coordinate = 'com.google.protobuf:protoc:exe:linux-x86_64:3.19.1'
response_body = 'private response body sentinel'
transfer_stderr = 'private transfer stderr sentinel'


def run_transfer(args, **kwargs):
    filename = args[-1].rsplit('/', 1)[1]
    assert args[-1] == releases.URL + (paths / filename).as_posix()
    assert '--location' not in args and kwargs['timeout'] == 25
    Path(args[args.index('--output') + 1]).write_bytes(payloads[filename])
    return SimpleNamespace(returncode=0, stdout='200', stderr='')


def failed_transfer(mode, args, **kwargs):
    output = run_transfer(args, **kwargs)
    if mode == 'timeout':
        raise subprocess.TimeoutExpired(transfer_stderr, 25, stderr=transfer_stderr)
    body = b'corrupt' if mode == 'corrupt' else response_body.encode()
    Path(args[args.index('--output') + 1]).write_bytes(body)
    if mode == 'corrupt':
        return output
    if mode == 'curl-timeout':
        return SimpleNamespace(returncode=28, stdout='000', stderr=transfer_stderr)
    if mode == 'tls':
        return SimpleNamespace(returncode=60, stdout='000', stderr=transfer_stderr)
    if mode == 'incomplete-404':
        return SimpleNamespace(returncode=18, stdout='404', stderr=transfer_stderr)
    return SimpleNamespace(returncode=0, stdout=mode, stderr=transfer_stderr)


def run_cli_fixture(mode, source, target):
    # Fail the first transfer so the CLI uses its real pins and exception handler.
    with (
        patch.object(platform, 'system', return_value='Linux'),
        patch.object(platform, 'machine', return_value='x86_64'),
        patch.object(subprocess, 'run', side_effect=lambda *args, **kwargs: failed_transfer(mode, *args, **kwargs)),
        patch.object(sys, 'argv', [str(script), 'prepare-oracle-protoc', source, target]),
    ):
        runpy.run_path(str(script), run_name='__main__')


if sys.argv[1:2] == ['--cli-fixture']:
    run_cli_fixture(*sys.argv[2:])
    raise SystemExit(0)


def check_cli_failures(source, root):
    diagnostics = {
        '404': f'Central mirror transfer failed for {compiler_pom} (HTTP 404, curl exit 0)',
        **{status: f'Central mirror transfer failed for {compiler_pom} (HTTP {status}, curl exit 0)'
           for status in ('401', '403', '429', '503')},
        'tls': f'Central mirror transfer failed for {compiler_pom} (HTTP 000, curl exit 60)',
        'timeout': 'Central mirror transfer timed out',
        'curl-timeout': 'Central mirror transfer timed out',
        'corrupt': f'SHA-256 mismatch for {compiler_pom}',
    }
    for mode, diagnostic in diagnostics.items():
        target = root / f'cli-{mode}'
        completed = subprocess.run(
            [sys.executable, '-B', __file__, '--cli-fixture', mode, str(source), str(target)],
            capture_output=True, text=True, check=False,
        )
        assert completed.returncode == 1, (mode, completed.returncode, completed.stderr)
        assert completed.stdout == '', (mode, completed.stdout)
        assert completed.stderr == f'{coordinate}: {diagnostic}\n', (mode, completed.stderr)
        assert not list((target / paths).iterdir()), mode


def check_executable_fallback(source, root):
    mirror_pom = releases.URL + (paths / compiler_pom).as_posix()
    mirror_executable = releases.URL + (paths / executable).as_posix()
    central_executable = 'https://repo.maven.apache.org/maven2/' + (paths / executable).as_posix()

    for mode, expected in (
        ('200', None),
        ('corrupt', f'SHA-256 mismatch for {executable}'),
        ('404', f'Maven Central transfer failed for {executable} (HTTP 404, curl exit 0)'),
    ):
        def transfer(args, **kwargs):
            if args[-1] != central_executable:
                if args[-1] == mirror_executable:
                    return failed_transfer('404', args, **kwargs)
                return run_transfer(args, **kwargs)
            assert args[args.index('--proto') + 1] == '=https'
            assert '--location' not in args and '--insecure' not in args and '-k' not in args
            assert kwargs['timeout'] == 25
            body = {'200': payloads[executable], 'corrupt': b'corrupt', '404': response_body.encode()}
            Path(args[args.index('--output') + 1]).write_bytes(body[mode])
            return SimpleNamespace(returncode=0, stdout='404' if mode == '404' else '200', stderr=transfer_stderr)

        target = root / ('fallback-' + mode)
        with patch.object(releases.subprocess, 'run', side_effect=transfer) as curl:
            if expected is None:
                releases.prepare_oracle_protoc(source, target)
                assert (target / paths / executable).read_bytes() == payloads[executable]
                assert (target / paths / compiler_pom).read_bytes() == payloads[compiler_pom]
                origins = (target / paths / '_remote.repositories').read_text().splitlines()
                assert set(origins) == {f'{filename}>central=' for filename in payloads}
                assert {file.name for file in releases.releases(target, 'central')} == {compiler_pom}
            else:
                try:
                    releases.prepare_oracle_protoc(source, target)
                except releases.ProtocPreparationError as error:
                    assert str(error) == f'{coordinate}: {expected}'
                    assert not list((target / paths).iterdir())
                else:
                    raise AssertionError('Compiler fallback incorrectly passed: ' + mode)
        assert [call.args[0][-1] for call in curl.call_args_list] == [
            mirror_pom, mirror_executable, central_executable,
        ]


with tempfile.TemporaryDirectory() as temporary:
    root = Path(temporary)
    source = root / 'pom.xml'
    source.write_text(pom)
    check_cli_failures(source, root)
    with (
        patch.object(releases.platform, 'system', return_value='Linux'),
        patch.object(releases.platform, 'machine', return_value='x86_64'),
        patch.object(releases, 'ORACLE_PROTOC_FILES', pinned),
    ):
        check_executable_fallback(source, root)
        for mode, expected in (
            ('401', 'HTTP 401'), ('403', 'HTTP 403'), ('429', 'HTTP 429'), ('503', 'HTTP 503'),
            ('timeout', 'timed out'), ('curl-timeout', 'timed out'), ('tls', 'curl exit 60'),
            ('incomplete-404', 'curl exit 18'), ('corrupt', 'SHA-256 mismatch'),
        ):
            def fail(args, **kwargs):
                if args[-1].endswith('/' + executable):
                    return failed_transfer(mode, args, **kwargs)
                return run_transfer(args, **kwargs)

            target = root / mode
            with patch.object(releases.subprocess, 'run', side_effect=fail) as curl:
                try:
                    releases.prepare_oracle_protoc(source, target)
                except releases.ProtocPreparationError as error:
                    assert expected in str(error)
                    assert response_body not in str(error) and transfer_stderr not in str(error)
                    assert not list((target / paths).iterdir())
                else:
                    raise AssertionError('Compiler preparation incorrectly passed: ' + mode)
            assert curl.call_count == 2, mode

        target = root / 'verified'
        with patch.object(releases.subprocess, 'run', side_effect=run_transfer) as transfer:
            releases.prepare_oracle_protoc(source, target)
            releases.prepare_oracle_protoc(source, target)
            assert transfer.call_count == 2
        origins = (target / paths / '_remote.repositories').read_text().splitlines()
        assert set(origins) == {f'{filename}>central=' for filename in payloads}
        assert {file.name for file in releases.releases(target, 'central')} == {'protoc-3.19.1.pom'}

        with (
            patch.object(releases.platform, 'machine', return_value='aarch64'),
            patch.object(releases.subprocess, 'run') as transfer,
        ):
            releases.prepare_oracle_protoc(source, root / 'other-platform')
            assert not transfer.called and not (root / 'other-platform').exists()

        source.write_text(pom.replace('>3.19.1<', '>3.19.2<'))
        with patch.object(releases.subprocess, 'run') as transfer:
            releases.prepare_oracle_protoc(source, root / 'other-version')
            assert not transfer.called and not (root / 'other-version').exists()

print('Oracle compiler preparation: safe CLI failures, scoped fallback, verified reuse and input scoping passed')
