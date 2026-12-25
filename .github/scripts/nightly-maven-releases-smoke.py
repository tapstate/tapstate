"""Exercise the pinned Oracle compiler transfer without contacting a repository."""
import hashlib
import importlib.util
from pathlib import Path
import subprocess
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


def run_transfer(args, **kwargs):
    filename = args[-1].rsplit('/', 1)[1]
    assert args[-1] == releases.URL + (paths / filename).as_posix()
    assert '--location' not in args and kwargs['timeout'] == 25
    Path(args[args.index('--output') + 1]).write_bytes(payloads[filename])
    return SimpleNamespace(returncode=0, stdout='200', stderr='')


with tempfile.TemporaryDirectory() as temporary:
    root = Path(temporary)
    source = root / 'pom.xml'
    source.write_text(pom)
    with (
        patch.object(releases.platform, 'system', return_value='Linux'),
        patch.object(releases.platform, 'machine', return_value='x86_64'),
        patch.object(releases, 'ORACLE_PROTOC_FILES', pinned),
    ):
        for mode, expected in (('404', 'HTTP 404'), ('429', 'HTTP 429'),
                               ('timeout', 'timed out'), ('corrupt', 'SHA-256 mismatch')):
            def fail(args, **kwargs):
                output = run_transfer(args, **kwargs)
                if not args[-1].endswith('/' + executable):
                    return output
                if mode == 'timeout':
                    raise subprocess.TimeoutExpired('private response sentinel', 25)
                if mode == 'corrupt':
                    Path(args[args.index('--output') + 1]).write_bytes(b'corrupt')
                    return output
                return SimpleNamespace(returncode=0, stdout=mode, stderr='private response sentinel')

            target = root / mode
            with patch.object(releases.subprocess, 'run', side_effect=fail):
                try:
                    releases.prepare_oracle_protoc(source, target)
                except releases.ProtocPreparationError as error:
                    assert expected in str(error) and 'private response sentinel' not in str(error)
                    assert not list((target / paths).iterdir())
                else:
                    raise AssertionError('Compiler preparation incorrectly passed: ' + mode)

        target = root / 'verified'
        with patch.object(releases.subprocess, 'run', side_effect=run_transfer) as transfer:
            releases.prepare_oracle_protoc(source, target)
            releases.prepare_oracle_protoc(source, target)
            assert transfer.call_count == 2
        origins = (target / paths / '_remote.repositories').read_text().splitlines()
        assert set(origins) == {f'{filename}>central=' for filename in payloads}
        assert {file.name for file in releases.releases(target, 'central')} == {'protoc-3.19.1.pom'}

        source.write_text(pom.replace('>3.19.1<', '>3.19.2<'))
        with patch.object(releases.subprocess, 'run') as transfer:
            releases.prepare_oracle_protoc(source, root / 'other-version')
            assert not transfer.called and not (root / 'other-version').exists()

print('Oracle compiler preparation: safe transfer failures, verified reuse and version scoping passed')
