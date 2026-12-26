"""Bridge verified repository URL keys and Maven 3.9's ID-only tracking."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from http.client import IncompleteRead
from pathlib import Path
import json
import platform
import re
import subprocess
import tempfile
import time
import xml.etree.ElementTree as ET
from urllib.error import HTTPError, URLError
import shutil
from urllib.request import urlopen

from maven_repository_sources import PUBLIC_REPOSITORIES, public_origins

URL = PUBLIC_REPOSITORIES['central']
KEY = next(key for key, value in public_origins().items() if value == URL)


def configure(source, destination):
    # Preserve global HTTP blocking, authentication, and all non-Central repositories.
    root = ET.parse(source).getroot() if source.is_file() else ET.Element('settings')
    namespace = root.tag.removesuffix('settings')
    if namespace:
        ET.register_namespace('', namespace[1:-1])
    mirrors = root.find(namespace + 'mirrors')
    if mirrors is None:
        mirrors = ET.SubElement(root, namespace + 'mirrors')
    for mirror in list(mirrors):
        if mirror.findtext(namespace + 'mirrorOf') == 'central':
            mirrors.remove(mirror)
        elif mirror.findtext(namespace + 'id') == 'central':
            raise ValueError('Conflicting Central mirror identity')
    mirror = ET.Element(namespace + 'mirror')
    for field, value in [('id', 'central'), ('mirrorOf', 'central'), ('url', URL)]:
        ET.SubElement(mirror, namespace + field).text = value
    mirrors.insert(0, mirror)
    ET.ElementTree(root).write(destination, encoding='utf-8', xml_declaration=True)


def releases(root, key):
    if root.is_symlink():
        raise ValueError("Unexpected repository symlink")
    root = root.resolve()
    for marker in root.rglob('_remote.repositories'):
        relative = marker.parent.relative_to(root)
        if (len(relative.parts) < 3 or relative.parts[:2] in {('io', 'tapdata'), ('io', 'tapstate')}
                or 'SNAPSHOT' in str(relative) or marker.is_symlink()
                or marker.resolve() != marker.absolute()
                or not all(re.fullmatch(r'[A-Za-z0-9_+.-]+', part) for part in relative.parts)):
            continue
        artifact, version = relative.parts[-2:]
        lines = marker.read_text().splitlines()
        for line in lines:
            name, sep, origin = line.partition('>')
            if not sep or origin != key + '=':
                continue
            if (not re.fullmatch(re.escape(artifact + '-' + version)
                                 + r'(?:-[A-Za-z0-9_+.-]+)?\.(?:jar|pom|zip|war)', name)
                    or any(other.startswith(name + '>') and other != line for other in lines)):
                continue
            path = marker.parent / name
            if path.is_file() and not path.is_symlink():
                yield path.relative_to(root)


def fingerprint(path):
    digest = sha256()
    with path.open('rb') as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def inventory(source, target):
    # Never transfer connector build outputs into the publisher job.
    files = {str(path): fingerprint(source / path) for path in releases(source, 'central')}
    if not files:
        raise ValueError('No public Central releases found in connector build')
    target.write_text(json.dumps(files, sort_keys=True))


def publish(receipt, target, previous):
    files = json.loads(receipt.read_text())
    if not isinstance(files, dict) or not files:
        raise ValueError('Missing connector release digests')
    verified = set(releases(previous, KEY)) if previous else set()

    def validate(item):
        name, expected = item
        relative = Path(name)
        if (not re.fullmatch(r'(?:[A-Za-z0-9_+-][A-Za-z0-9_.+-]*/){3,}[A-Za-z0-9_+.-]+', name)
                or 'SNAPSHOT' in name or name.startswith(('io/tapdata/', 'io/tapstate/'))
                or not re.fullmatch(re.escape('-'.join(relative.parts[-3:-1]))
                                    + r'(?:-[A-Za-z0-9_+.-]+)?\.(?:jar|pom|zip|war)', relative.name)
                or not re.fullmatch('[0-9a-f]{64}', expected)):
            raise ValueError('Invalid connector release receipt')
        destination = target / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        if relative in verified:
            shutil.copyfile(previous / relative, destination)
        else:
            url = URL + name
            for attempt in range(3):
                try:
                    with urlopen(url, timeout=45) as response, destination.open('wb') as output:
                        if response.geturl() != url:
                            raise ValueError('Unexpected Maven redirect')
                        shutil.copyfileobj(response, output)
                        length = response.headers.get('Content-Length')
                        if length is not None and output.tell() != int(length):
                            raise IncompleteRead(b'')
                    break
                except (URLError, TimeoutError, IncompleteRead, ConnectionError) as error:
                    if attempt == 2 or (isinstance(error, HTTPError)
                                        and error.code not in (408, 429, 500, 502, 503, 504)):
                        raise
                    time.sleep(2 ** attempt)
        if fingerprint(destination) != expected:
            raise ValueError('Public release mismatch: ' + name)
        return relative

    with ThreadPoolExecutor(max_workers=4) as pool:
        for relative in pool.map(validate, files.items()):
            with (target / relative.parent / '_remote.repositories').open('a') as marker:
                print(f'{relative.name}>{KEY}=', file=marker)


def copy_release(source, target, relative, key):
    destination = target / relative
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open('xb') as output, (source / relative).open('rb') as stream:
        shutil.copyfileobj(stream, output)
    with (destination.parent / '_remote.repositories').open('a') as marker:
        print(f'{relative.name}>{key}=', file=marker)


# The Oracle reactor resolves this compiler through a plugin that reports only "missing"
# after failed transfers. Keep the pinned tool in this job's Maven repository.
ORACLE_PROTOC_VERSION = '3.19.1'
ORACLE_PROTOC = f'com.google.protobuf:protoc:exe:linux-x86_64:{ORACLE_PROTOC_VERSION}'
ORACLE_PROTOC_PATH = Path('com/google/protobuf/protoc') / ORACLE_PROTOC_VERSION
ORACLE_PROTOC_EXECUTABLE = f'protoc-{ORACLE_PROTOC_VERSION}-linux-x86_64.exe'
ORACLE_PROTOC_FILES = {
    f'protoc-{ORACLE_PROTOC_VERSION}.pom': '71a3da76c0c3b7bedb71c1e65f18f47193cc73ef1f27fc26b0a70715794019b7',
    ORACLE_PROTOC_EXECUTABLE: '0b1099f537d44ee862b0c3708f32f1d66cfd76e2e2c1437f0c57a98476c20605',
}


class ProtocPreparationError(ValueError):
    pass


def transfer_oracle_protoc(url, destination, origin, fallback_context=''):
    timeout_message = f'{ORACLE_PROTOC}: {origin} transfer timed out{fallback_context}'
    try:
        result = subprocess.run(
            ['curl', '--disable', '--silent', '--proto', '=https',
             '--connect-timeout', '5', '--max-time', '10', '--retry', '1',
             '--retry-delay', '1', '--retry-max-time', '12',
             '--output', str(destination), '--write-out', '%{http_code}', url],
            capture_output=True, text=True, timeout=25,
        )
    except subprocess.TimeoutExpired:
        raise ProtocPreparationError(timeout_message) from None
    if result.returncode == 28:  # curl's operation timeout
        raise ProtocPreparationError(timeout_message)
    status = result.stdout if re.fullmatch(r'[0-9]{3}', result.stdout) else 'unavailable'
    return result.returncode, status


def download_oracle_protoc(relative, destination):
    origin = 'Central mirror'
    exit_code, status = transfer_oracle_protoc(URL + relative.as_posix(), destination, origin)
    # Only a completed 404 for the pinned Linux executable can use the upstream origin.
    fallback_context = ''
    if exit_code == 0 and status == '404' and relative == ORACLE_PROTOC_PATH / ORACLE_PROTOC_EXECUTABLE:
        origin = 'Maven Central fallback'
        fallback_context = ' after Central mirror HTTP 404'
        upstream = 'https://repo.maven.apache.org/maven2/' + relative.as_posix()
        exit_code, status = transfer_oracle_protoc(upstream, destination, origin, fallback_context)
    if exit_code or status != '200':
        raise ProtocPreparationError(f'{ORACLE_PROTOC}: {origin} transfer failed for {relative.name} '
                                     f'(HTTP {status}, curl exit {exit_code}){fallback_context}')
    return fallback_context


def prepare_oracle_protoc(pom, repository):
    if platform.system() != 'Linux' or platform.machine() != 'x86_64':
        return
    if not pom.is_file():
        return
    ns = {'m': 'http://maven.apache.org/POM/4.0.0'}
    project = ET.parse(pom).getroot()
    declaration = project.find(
        "./m:build/m:plugins/m:plugin[m:artifactId='protobuf-maven-plugin']"
        "/m:configuration/m:protocArtifact", ns,
    )
    if (project.findtext('m:properties/m:protoc.version', namespaces=ns) != ORACLE_PROTOC_VERSION
            or declaration is None
            or (declaration.text or '').strip()
            != 'com.google.protobuf:protoc:${protoc.version}:exe:${os.detected.classifier}'):
        print('Oracle selects a different protoc coordinate; using normal Maven resolution.')
        return

    relative = ORACLE_PROTOC_PATH
    target = repository / relative
    target.mkdir(parents=True, exist_ok=True)
    marker = target / '_remote.repositories'
    origins = marker.read_text().splitlines() if marker.exists() else []
    verified_inputs = []
    with tempfile.TemporaryDirectory(dir=target) as temporary:
        staging = Path(temporary)
        for name, expected in ORACLE_PROTOC_FILES.items():
            file = target / name
            source = file
            input_source = 'local reuse'
            fallback_context = ''
            if not file.exists():
                source = staging / name
                fallback_context = download_oracle_protoc(relative / name, source)
                input_source = 'Maven Central fallback' if fallback_context else 'Central mirror'
            if fingerprint(source) != expected:
                origin = f' from Maven Central fallback{fallback_context}' if fallback_context else ''
                raise ProtocPreparationError(f'{ORACLE_PROTOC}: SHA-256 mismatch for {name}{origin}')
            verified_inputs.append(f'{name} ({input_source})')
        for name in ORACLE_PROTOC_FILES:
            source = staging / name
            if source.exists():
                source.replace(target / name)
            # Maven resolves the staged files under the configured repository ID.
            entry = f'{name}>central='
            if entry not in origins:
                origins.append(entry)
        staged_marker = staging / marker.name
        staged_marker.write_text('\n'.join(origins) + '\n')
        staged_marker.replace(marker)
    print(f'Prepared {ORACLE_PROTOC} with SHA-256 verified inputs: {", ".join(verified_inputs)}.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=['inventory', 'publish', 'seed', 'configure', 'prepare-oracle-protoc'])
    parser.add_argument('source', type=Path)
    parser.add_argument('target', type=Path)
    parser.add_argument('--previous', type=Path)
    parser.add_argument('--hashed', action='store_true')
    args = parser.parse_args()
    if args.mode == 'configure':
        configure(args.source, args.target)
        raise SystemExit(0)
    if args.mode == 'prepare-oracle-protoc':
        try:
            prepare_oracle_protoc(args.source, args.target)
        except ProtocPreparationError as error:
            raise SystemExit(str(error)) from None
        except (OSError, ET.ParseError, ValueError) as error:
            raise SystemExit(f'{ORACLE_PROTOC}: cannot read or stage compiler inputs ({type(error).__name__})') from None
        raise SystemExit(0)
    if args.mode == 'inventory':
        inventory(args.source, args.target)
        raise SystemExit(0)
    args.target.mkdir(parents=True, exist_ok=True)
    if args.mode == 'publish':
        publish(args.source, args.target, args.previous)
    else:
        for item in releases(args.source, KEY):
            copy_release(args.source, args.target, item, KEY if args.hashed else 'central')
