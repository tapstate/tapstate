"""Bridge verified repository URL keys and Maven 3.9's ID-only tracking."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from http.client import IncompleteRead
from pathlib import Path
import json
import re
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


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=['inventory', 'publish', 'seed', 'configure'])
    parser.add_argument('source', type=Path)
    parser.add_argument('target', type=Path)
    parser.add_argument('--previous', type=Path)
    parser.add_argument('--hashed', action='store_true')
    args = parser.parse_args()
    if args.mode == 'configure':
        configure(args.source, args.target)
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
