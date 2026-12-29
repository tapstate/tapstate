"""Bridge verified repository URL keys and Maven 3.9's ID-only tracking."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from email.message import Message
from functools import lru_cache
from hashlib import sha256
from http.client import HTTPException, IncompleteRead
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
from urllib.request import HTTPRedirectHandler, build_opener

from maven_repository_sources import PUBLIC_REPOSITORIES, public_origins, verified_central_paths

URL = PUBLIC_REPOSITORIES['central']
KEY = next(key for key, value in public_origins().items() if value == URL)
CENTRAL = 'https://repo.maven.apache.org/maven2/'


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


urlopen = build_opener(NoRedirect).open


# A connector receipt by itself cannot authorize disclosing new coordinates.
@lru_cache(maxsize=1)
def public_paths():
    baseline = Path(__file__).with_name('maven-central') / 'public-paths.txt'
    paths = {line for line in baseline.read_text().splitlines() if line and not line.startswith('#')}
    paths.update(verified_central_paths())
    paths.update({path.rsplit('/', 2)[0] + '/maven-metadata.xml' for path in paths})
    return paths


def central_fallback(relative, status):
    name = relative.as_posix()
    if (str(status) == '404' and 'SNAPSHOT' not in name.upper()
            and not name.lower().startswith(('io/tapdata/', 'io/tapstate/'))
            and name in public_paths()):
        return CENTRAL + name
    return None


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


class PublicationTransferError(ValueError):
    """Safe transfer context for an approved public release."""


def framing_error(headers, size):
    if isinstance(headers, Message):
        lengths = headers.get_all('Content-Length', [])
        encodings = headers.get_all('Transfer-Encoding', [])
    else:
        lengths = [headers['Content-Length']] if 'Content-Length' in headers else []
        encodings = [headers['Transfer-Encoding']] if 'Transfer-Encoding' in headers else []
    if encodings and (lengths or len(encodings) != 1 or encodings[0].lower() != 'chunked'):
        return 'ambiguous framing'
    if any(not re.fullmatch(r'[0-9]+', value) for value in lengths):
        return 'invalid content length'
    if len(set(lengths)) > 1:
        return 'conflicting content lengths'
    if lengths and (lengths[0].lstrip('0') or '0') != str(size):
        return 'incomplete body'
    return None


def check_mirror_miss(error, relative):
    # Never include the server-controlled reason, headers or body in the failure.
    try:
        with error:
            body = error.read(65537)
            detail = 'oversized body' if len(body) > 65536 else framing_error(error.headers, len(body))
    except (OSError, HTTPException, ValueError) as failure:
        detail = type(failure).__name__
    if detail:
        raise PublicationTransferError(
            f'Central mirror response rejected for {relative.as_posix()} (HTTP 404, {detail})'
        ) from None


def fetch_release(relative, destination):
    mirror = URL + relative.as_posix()
    url = mirror
    # Keep three mirror attempts for transient errors and allow one upstream GET.
    for attempt in range(4):
        try:
            with urlopen(url, timeout=45) as response, destination.open('wb') as output:
                if response.geturl() != url:
                    raise ValueError('Unexpected Maven redirect')
                shutil.copyfileobj(response, output)
                detail = framing_error(response.headers, output.tell())
                if detail == 'incomplete body':
                    raise IncompleteRead(b'')
                if detail:
                    raise ValueError(detail)
            return url != mirror
        except (OSError, HTTPException, ValueError) as error:
            if url != mirror:
                detail = f'HTTP {error.code}' if isinstance(error, HTTPError) else type(error).__name__
                raise PublicationTransferError(
                    f'Maven Central transfer failed for {relative.as_posix()} ({detail}) after mirror HTTP 404'
                ) from None
            if not isinstance(error, (URLError, TimeoutError, IncompleteRead, ConnectionError)):
                raise
            if isinstance(error, HTTPError):
                if error.code == 404 and error.filename == mirror:
                    fallback = central_fallback(relative, error.code)
                    if fallback:
                        check_mirror_miss(error, relative)
                        url = fallback
                        continue
                if error.code not in (408, 429, 500, 502, 503, 504):
                    raise
            if attempt >= 2:
                raise
            time.sleep(2 ** attempt)


def publish(receipt, target, previous):
    files = json.loads(receipt.read_text())
    if not isinstance(files, dict) or not files:
        raise ValueError('Missing connector release digests')
    verified = set(releases(previous, KEY)) if previous else set()
    approved = public_paths()

    def validate(item):
        name, expected = item
        relative = Path(name)
        if (not re.fullmatch(r'(?:[A-Za-z0-9_+-][A-Za-z0-9_.+-]*/){3,}[A-Za-z0-9_+.-]+', name)
                or 'SNAPSHOT' in name.upper() or name.lower().startswith(('io/tapdata/', 'io/tapstate/'))
                or not re.fullmatch(re.escape('-'.join(relative.parts[-3:-1]))
                                    + r'(?:-[A-Za-z0-9_+.-]+)?\.(?:jar|pom|zip|war)', relative.name)
                or not re.fullmatch('[0-9a-f]{64}', expected)):
            raise ValueError('Invalid connector release receipt')
        destination = target / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        fallback = False
        label = name if name in approved else 'unverified release'
        if relative in verified:
            shutil.copyfile(previous / relative, destination)
        else:
            try:
                fallback = fetch_release(relative, destination)
            except PublicationTransferError:
                raise
            except (OSError, HTTPException, ValueError) as error:
                detail = f'HTTP {error.code}' if isinstance(error, HTTPError) else type(error).__name__
                raise PublicationTransferError(f'Central mirror transfer failed for {label} ({detail})') from None
        if fingerprint(destination) != expected:
            raise PublicationTransferError('Public release mismatch: ' + label)
        if fallback:
            print(f'Maven Central after mirror HTTP 404: {name} SHA-256 {expected}')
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


ORACLE_GRPC = 'io.grpc:protoc-gen-grpc-java:exe:linux-x86_64:1.43.0'
ORACLE_GRPC_PATH = Path('io/grpc/protoc-gen-grpc-java/1.43.0')
ORACLE_GRPC_FILES = {
    'protoc-gen-grpc-java-1.43.0.pom': 'a6a0b4a3fe2f048226e05c6b71dcee88c328bdd3c77bbca187a905899f17afc7',
    'protoc-gen-grpc-java-1.43.0-linux-x86_64.exe': '59f33411e127cfbdaed9a5f3949923aa4d44de6b008ee07a63ab90d3083b0a2d',
}


class ProtocPreparationError(ValueError):
    pass


def transfer_compiler(coordinate, url, destination, origin, fallback_context=''):
    timeout_message = f'{coordinate}: {origin} transfer timed out{fallback_context}'
    try:
        result = subprocess.run(
            ['curl', '--disable', '--silent', '--proto', '=https',
             '--connect-timeout', '5', '--max-time', '10', '--retry', '0' if fallback_context else '1',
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


def download_compiler(coordinate, relative, destination):
    origin = 'Central mirror'
    exit_code, status = transfer_compiler(coordinate, URL + relative.as_posix(), destination, origin)
    fallback_context = ''
    upstream = central_fallback(relative, status) if exit_code == 0 else None
    if upstream:
        origin = 'Maven Central fallback'
        fallback_context = ' after Central mirror HTTP 404'
        exit_code, status = transfer_compiler(coordinate, upstream, destination, origin, fallback_context)
    if exit_code or status != '200':
        raise ProtocPreparationError(f'{coordinate}: {origin} transfer failed for {relative.name} '
                                     f'(HTTP {status}, curl exit {exit_code}){fallback_context}')
    return fallback_context


def prepare_oracle_protoc(pom, repository):
    if platform.system() != 'Linux' or platform.machine() != 'x86_64':
        return
    if not pom.is_file():
        return
    ns = {'m': 'http://maven.apache.org/POM/4.0.0'}
    project = ET.parse(pom).getroot()
    configuration = project.find(
        "./m:build/m:plugins/m:plugin[m:artifactId='protobuf-maven-plugin']/m:configuration", ns)
    if configuration is None:
        return
    declaration = configuration.find('m:protocArtifact', ns)
    if (project.findtext('m:properties/m:protoc.version', namespaces=ns) != ORACLE_PROTOC_VERSION
            or declaration is None
            or (declaration.text or '').strip()
            != 'com.google.protobuf:protoc:${protoc.version}:exe:${os.detected.classifier}'):
        print('Oracle selects a different protoc coordinate; using normal Maven resolution.')
    else:
        stage_compiler(repository, ORACLE_PROTOC, ORACLE_PROTOC_PATH, ORACLE_PROTOC_FILES)

    if (project.findtext('m:properties/m:grpc.version', namespaces=ns) == '1.43.0'
            and configuration.findtext('m:pluginId', namespaces=ns) == 'grpc-java'
            and configuration.findtext('m:pluginArtifact', '', ns).strip()
            == 'io.grpc:protoc-gen-grpc-java:${grpc.version}:exe:${os.detected.classifier}'):
        stage_compiler(repository, ORACLE_GRPC, ORACLE_GRPC_PATH, ORACLE_GRPC_FILES)


def stage_compiler(repository, coordinate, relative, files):
    target = repository / relative
    target.mkdir(parents=True, exist_ok=True)
    marker = target / '_remote.repositories'
    origins = marker.read_text().splitlines() if marker.exists() else []
    verified_inputs = []
    with tempfile.TemporaryDirectory(dir=target) as temporary:
        staging = Path(temporary)
        for name, expected in files.items():
            file = target / name
            source = file
            input_source = 'local reuse'
            fallback_context = ''
            if not file.exists():
                source = staging / name
                fallback_context = download_compiler(coordinate, relative / name, source)
                input_source = 'Maven Central fallback' if fallback_context else 'Central mirror'
            if fingerprint(source) != expected:
                origin = f' from Maven Central fallback{fallback_context}' if fallback_context else ''
                raise ProtocPreparationError(f'{coordinate}: SHA-256 mismatch for {name}{origin}')
            verified_inputs.append(f'{name} ({input_source})')
        for name in files:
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
    print(f'Prepared {coordinate} with SHA-256 verified inputs: {", ".join(verified_inputs)}.')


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
            raise SystemExit(f'Oracle: cannot read or stage compiler inputs ({type(error).__name__})') from None
        raise SystemExit(0)
    if args.mode == 'inventory':
        inventory(args.source, args.target)
        raise SystemExit(0)
    args.target.mkdir(parents=True, exist_ok=True)
    if args.mode == 'publish':
        try:
            publish(args.source, args.target, args.previous)
        except PublicationTransferError as error:
            raise SystemExit(str(error)) from None
    else:
        for item in releases(args.source, KEY):
            copy_release(args.source, args.target, item, KEY if args.hashed else 'central')
