"""Exercise the pinned Oracle compiler transfer without contacting a repository."""
import hashlib
import importlib.util
import io
import platform
import runpy
from contextlib import redirect_stdout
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


def simulated_response(mode, args):
    filename = args[-1].rsplit('/', 1)[1]
    if mode == 'timeout':
        raise subprocess.TimeoutExpired(transfer_stderr, 25, stderr=transfer_stderr)
    body = response_body.encode()
    if mode == '200':
        body = payloads[filename]
    elif mode == 'corrupt':
        body = b'corrupt'
    Path(args[args.index('--output') + 1]).write_bytes(body)
    if mode in ('200', 'corrupt'):
        return SimpleNamespace(returncode=0, stdout='200', stderr=transfer_stderr)
    if mode == 'curl-timeout':
        return SimpleNamespace(returncode=28, stdout='000', stderr=transfer_stderr)
    if mode == 'tls':
        return SimpleNamespace(returncode=60, stdout='000', stderr=transfer_stderr)
    if mode == 'incomplete-404':
        return SimpleNamespace(returncode=18, stdout='404', stderr=transfer_stderr)
    if mode == 'incomplete-200':
        return SimpleNamespace(returncode=18, stdout='200', stderr=transfer_stderr)
    return SimpleNamespace(returncode=0, stdout=mode, stderr=transfer_stderr)


def failed_transfer(mode, args, **kwargs):
    if not args[-1].startswith('https://repo.maven.apache.org/maven2/'):
        run_transfer(args, **kwargs)
    return simulated_response(mode, args)


def run_cli_fixture(mode, source, target):
    if mode == 'corrupt-executable':
        # Supply only the prerequisite POM digest. The executable uses the real SHA-256 and pin.
        requests = [(releases.URL + (paths / compiler_pom).as_posix(), '200'),
                    (releases.URL + (paths / executable).as_posix(), '404'),
                    (releases.CENTRAL + (paths / executable).as_posix(), 'corrupt')]

        def verify_pom(body):
            assert body == payloads[compiler_pom]

        pom_digest = SimpleNamespace(update=verify_pom, hexdigest=lambda: releases.ORACLE_PROTOC_FILES[compiler_pom])

        def transfer(args, **kwargs):
            url, response = requests.pop(0)
            assert args[-1] == url
            return simulated_response(response, args)

        with (
            patch.object(platform, 'system', return_value='Linux'),
            patch.object(platform, 'machine', return_value='x86_64'),
            patch.object(subprocess, 'run', side_effect=transfer),
            patch.object(hashlib, 'sha256', side_effect=[pom_digest, hashlib.sha256()]),
            patch.object(sys, 'argv', [str(script), 'prepare-oracle-protoc', source, target]),
        ):
            try:
                runpy.run_path(str(script), run_name='__main__')
            finally:
                assert not requests
        return
    # Fail the first transfer so the CLI uses its real pins and exception handler.
    with (
        patch.object(platform, 'system', return_value='Linux'),
        patch.object(platform, 'machine', return_value='x86_64'),
        patch.object(subprocess, 'run', side_effect=lambda *args, **kwargs: failed_transfer(mode, *args, **kwargs)),
        patch.object(sys, 'argv', [str(script), 'prepare-oracle-protoc', source, target]),
    ):
        runpy.run_path(str(script), run_name='__main__')


if sys.argv[1:2] == ['--publication-fixture']:
    from urllib.error import HTTPError
    from io import BytesIO
    from http.client import HTTPMessage, IncompleteRead

    mode = Path(sys.argv[-1]).name.removeprefix('candidate-')
    calls = []

    class ShortBody(BytesIO):
        def read(self, size):
            raise IncompleteRead(b'fixture-secret')

    def transfer(url, timeout):
        calls.append(url)
        if not mode.isdigit():
            assert len(calls) == 1 and url.startswith(releases.URL)
            body = ShortBody() if mode == 'short' else BytesIO(b'fixture-secret')
            headers = HTTPMessage()
            if mode == 'malformed':
                headers['Content-Length'] = 'fixture-length'
            if mode in ('conflict', 'ambiguous'):
                body = BytesIO()
                headers['Content-Length'] = '0'
                if mode == 'conflict':
                    headers['Content-Length'] = '7'
                else:
                    headers['Transfer-Encoding'] = 'chunked'
            if mode == 'redirect':
                headers['Location'] = 'https://example.invalid/fixture-secret'
            code = {'redirect': 302, 'denied': 403}.get(mode, 404)
            raise HTTPError(url, code, 'fixture-reason', headers, body)
        code = 404 if url.startswith(releases.URL) else int(mode)
        raise HTTPError(url, code, 'fixture-reason', {}, BytesIO(b'fixture-secret'))

    with patch('urllib.request.build_opener') as opener:
        opener.return_value.open.side_effect = transfer
        sys.argv = [str(script), 'publish', *sys.argv[2:]]
        runpy.run_path(str(script), run_name='__main__')
    raise SystemExit(0)


if sys.argv[1:2] == ['--cli-fixture']:
    run_cli_fixture(*sys.argv[2:])
    raise SystemExit(0)


def check_cli_failures(source, root):
    diagnostics = {
        '404': f'Maven Central fallback transfer failed for {compiler_pom} (HTTP 404, curl exit 0) after Central mirror HTTP 404',
        **{status: f'Central mirror transfer failed for {compiler_pom} (HTTP {status}, curl exit 0)'
           for status in ('401', '403', '429', '503')},
        'tls': f'Central mirror transfer failed for {compiler_pom} (HTTP 000, curl exit 60)',
        'timeout': 'Central mirror transfer timed out',
        'curl-timeout': 'Central mirror transfer timed out',
        'corrupt': f'SHA-256 mismatch for {compiler_pom}',
        'corrupt-executable': f'SHA-256 mismatch for {executable} from Maven Central fallback after Central mirror HTTP 404',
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

    fallback_failures = {
        '404': ('404', 0),
        'tls': ('000', 60),
        'incomplete-200': ('200', 18),
        '429': ('429', 0),
        '503': ('503', 0),
    }
    for mode, expected in (
        ('200', None),
        ('corrupt', f'SHA-256 mismatch for {executable} from Maven Central fallback'),
        ('timeout', 'Maven Central fallback transfer timed out'),
        ('curl-timeout', 'Maven Central fallback transfer timed out'),
        *((mode, f'Maven Central fallback transfer failed for {executable} (HTTP {status}, curl exit {code})')
          for mode, (status, code) in fallback_failures.items()),
    ):
        def transfer(args, **kwargs):
            if args[-1] != central_executable:
                if args[-1] == mirror_executable:
                    return failed_transfer('404', args, **kwargs)
                return run_transfer(args, **kwargs)
            assert args[args.index('--retry') + 1] == '0'
            assert args[args.index('--proto') + 1] == '=https'
            assert '--location' not in args and '--insecure' not in args and '-k' not in args
            assert kwargs['timeout'] == 25
            return simulated_response(mode, args)

        target = root / ('fallback-' + mode)
        with patch.object(releases.subprocess, 'run', side_effect=transfer) as curl:
            if expected is None:
                with redirect_stdout(io.StringIO()) as stdout:
                    releases.prepare_oracle_protoc(source, target)
                assert stdout.getvalue() == (
                    f'Prepared {coordinate} with SHA-256 verified inputs: '
                    f'{compiler_pom} (Central mirror), {executable} (Maven Central fallback).\n'
                )
                assert (target / paths / executable).read_bytes() == payloads[executable]
                assert (target / paths / compiler_pom).read_bytes() == payloads[compiler_pom]
                origins = (target / paths / '_remote.repositories').read_text().splitlines()
                assert set(origins) == {f'{filename}>central=' for filename in payloads}
                assert {file.name for file in releases.releases(target, 'central')} == {compiler_pom}
                with redirect_stdout(io.StringIO()) as stdout:
                    releases.prepare_oracle_protoc(source, target)
                assert stdout.getvalue() == (
                    f'Prepared {coordinate} with SHA-256 verified inputs: '
                    f'{compiler_pom} (local reuse), {executable} (local reuse).\n'
                )
            else:
                try:
                    releases.prepare_oracle_protoc(source, target)
                except releases.ProtocPreparationError as error:
                    assert str(error) == f'{coordinate}: {expected} after Central mirror HTTP 404', mode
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
            with redirect_stdout(io.StringIO()) as stdout:
                releases.prepare_oracle_protoc(source, target)
            assert stdout.getvalue() == (
                f'Prepared {coordinate} with SHA-256 verified inputs: '
                f'{compiler_pom} (Central mirror), {executable} (Central mirror).\n'
            )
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


def check_grpc(root):
    source = root / 'oracle.xml'
    source.write_text(pom.replace('</properties>', '<grpc.version>1.43.0</grpc.version></properties>')
                      .replace('</configuration>', '<pluginId>grpc-java</pluginId>'
                               '<pluginArtifact>io.grpc:protoc-gen-grpc-java:${grpc.version}:exe:'
                               '${os.detected.classifier}</pluginArtifact></configuration>'))
    relative = Path('io/grpc/protoc-gen-grpc-java/1.43.0')
    names = ['protoc-gen-grpc-java-1.43.0.pom', 'protoc-gen-grpc-java-1.43.0-linux-x86_64.exe']
    data = {name: name.encode() for name in names}
    digests = {name: hashlib.sha256(value).hexdigest() for name, value in data.items()}
    upstream = 'https://repo.maven.apache.org/maven2/'
    for mode in ('404', '200', 'corrupt', 'bad-fallback', '403', '429', '503', 'incomplete-404', 'tls', 'timeout'):
        target = root / mode
        calls = []

        def transfer(args, **kwargs):
            url = args[-1]
            calls.append(url)
            name = url.rsplit('/', 1)[1]
            if name not in data:
                return run_transfer(args, **kwargs)
            if url.startswith(releases.URL) and mode not in ('200', 'corrupt'):
                return simulated_response('404' if mode == 'bad-fallback' else mode, args)
            Path(args[args.index('--output') + 1]).write_bytes(
                b'wrong' if mode in ('corrupt', 'bad-fallback') and name == names[1] else data[name])
            return SimpleNamespace(returncode=0, stdout='200', stderr='')

        with (
            patch.object(releases, 'ORACLE_GRPC_FILES', digests),
            patch.object(releases.subprocess, 'run', side_effect=transfer),
            redirect_stdout(io.StringIO()),
        ):
            try:
                releases.prepare_oracle_protoc(source, target)
            except releases.ProtocPreparationError as error:
                assert mode not in ('404', '200') and 'io.grpc:protoc-gen-grpc-java' in str(error)
                assert not list((target / relative).iterdir())
            else:
                assert mode in ('404', '200')
                assert all((target / relative / name).is_file() for name in names), 'missing pinned gRPC inputs'
                assert {path.name for path in releases.releases(target, 'central')} == {compiler_pom, names[0]}
                count = len(calls)
                releases.prepare_oracle_protoc(source, target)
                assert len(calls) == count
        assert [url for url in calls if url.startswith(upstream)] == (
            [upstream + str(relative / name) for name in names] if mode in ('404', 'bad-fallback') else [])

    source.write_text(source.read_text().replace('1.43.0', '1.44.0'))
    with patch.object(releases.subprocess, 'run', side_effect=run_transfer) as curl:
        releases.prepare_oracle_protoc(source, root / 'drift')
        assert curl.call_count == 2 and not (root / 'drift' / relative).exists()


with (
    tempfile.TemporaryDirectory() as temporary,
    patch.object(releases.platform, 'system', return_value='Linux'),
    patch.object(releases.platform, 'machine', return_value='x86_64'),
    patch.object(releases, 'ORACLE_PROTOC_FILES', pinned),
):
    check_grpc(Path(temporary))


with tempfile.TemporaryDirectory() as temporary:
    import json
    root = Path(temporary)
    item = 'io/grpc/protoc-gen-grpc-java/1.43.0/protoc-gen-grpc-java-1.43.0.pom'
    receipt = root / 'receipt'
    receipt.write_text(json.dumps({item: '0' * 64}))
    for status in (404, 503, 'conflict', 'ambiguous', 'redirect', 'denied', 'short', 'malformed'):
        target = root / f'candidate-{status}'
        result = subprocess.run([sys.executable, '-B', __file__, '--publication-fixture', str(receipt), str(target)],
                                capture_output=True, text=True)
        assert result.returncode == 1 and not result.stdout
        if isinstance(status, int):
            assert result.stderr == f'Maven Central transfer failed for {item} (HTTP {status}) after mirror HTTP 404\n'
        elif status in ('redirect', 'denied'):
            code = 302 if status == 'redirect' else 403
            assert result.stderr == f'Central mirror transfer failed for {item} (HTTP {code})\n'
        else:
            detail = {'short': 'IncompleteRead', 'malformed': 'invalid content length',
                      'conflict': 'conflicting content lengths', 'ambiguous': 'ambiguous framing'}[status]
            assert result.stderr == f'Central mirror response rejected for {item} (HTTP 404, {detail})\n'
        assert not list(target.rglob('_remote.repositories'))
