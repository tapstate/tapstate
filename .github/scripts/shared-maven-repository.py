#!/usr/bin/env python3
"""Collect and verify public, remotely resolved Maven dependencies."""
import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import shutil

from maven_repository_sources import public_origins


def digest(path):
    with path.open('rb') as stream:
        value = hashlib.sha256()
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            value.update(block)
        return value.hexdigest()


def inventory(root):
    result = {}
    for path in sorted(root.rglob('*')):
        if path.is_symlink():
            raise ValueError('Maven repository contains a symlink')
        if path.is_file():
            result[path.relative_to(root).as_posix()] = digest(path)
    return result


def verify(root):
    manifest = json.loads((root / 'manifest.json').read_text())
    if manifest.get('schema') != 1 or not manifest.get('files'):
        raise ValueError('Invalid or empty Maven manifest')
    for name, value in manifest['files'].items():
        path = PurePosixPath(name)
        if path.is_absolute() or '..' in path.parts or not re.fullmatch('[a-f0-9]{64}', value):
            raise ValueError('Invalid Maven manifest entry')
    if (root / 'repository').is_symlink() or (root / 'manifest.json').is_symlink():
        raise ValueError('Maven store contains a symlink')
    if inventory(root / 'repository') != manifest['files']:
        raise ValueError('Maven repository digest mismatch')
    return digest(root / 'manifest.json')


def collect(source, target):
    allowed = public_origins()
    if source.is_symlink() or target.is_symlink():
        raise ValueError('Maven repository root contains a symlink')
    target.mkdir(parents=True, exist_ok=True)
    for record in sorted(source.rglob('_remote.repositories')):
        if record.is_symlink():
            raise ValueError('Maven provenance contains a symlink')
        entries = {}
        installed = set()
        for line in record.read_text().splitlines():
            if line.startswith('#') or '>' not in line:
                continue
            name, origin = line.split('>', 1)
            if origin == '=':
                installed.add(name)
            elif origin.endswith('=') and origin[:-1] in allowed:
                entries.setdefault(name, set()).add(origin[:-1])
        relative = record.parent.relative_to(source)
        if len(relative.parts) < 3:
            raise ValueError('Invalid Maven artifact directory')
        artifact, version = relative.parts[-2:]
        artifact_prefix = artifact + '-' + version.removesuffix('-SNAPSHOT')
        for name in sorted(entries.keys() - installed):
            if Path(name).name != name or name.startswith('.'):
                raise ValueError('Unsafe Maven filename')
            if not name.startswith(artifact_prefix + '-') and not name.startswith(artifact_prefix + '.'):
                continue
            if 'SNAPSHOT' in name or name.startswith('maven-metadata'):
                continue
            if not name.endswith(('.pom', '.jar', '.zip', '.war')):
                continue
            path = record.parent / name
            if path.is_symlink() or not path.is_file():
                raise ValueError('Incomplete Maven artifact')
            destination = target / relative / name
            destination.parent.mkdir(parents=True, exist_ok=True)
            if destination.exists() and digest(destination) != digest(path):
                raise ValueError('Conflicting Maven artifact: ' + str(relative / name))
            shutil.copyfile(path, destination)
            origin_file = destination.parent / '_remote.repositories'
            existing = set(origin_file.read_text().splitlines()) if origin_file.exists() else set()
            existing.update(f'{name}>{origin}=' for origin in entries[name])
            origin_file.write_text('\n'.join(sorted(existing)) + '\n')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['collect', 'seal', 'verify', 'merge'])
    parser.add_argument('paths', nargs='+', type=Path)
    args = parser.parse_args()
    if args.command == 'collect':
        source, target = args.paths
        collect(source, target)
    elif args.command == 'merge':
        *sources, target = args.paths
        for source in sources:
            verify(source)
            collect(source / 'repository', target / 'repository')
    elif args.command == 'seal':
        root, = args.paths
        state = {'schema': 1, 'files': inventory(root / 'repository')}
        (root / 'manifest.json').write_text(json.dumps(state, sort_keys=True, separators=(',', ':')) + '\n')
        print(verify(root))
    else:
        root, = args.paths
        print(verify(root))


if __name__ == '__main__':
    main()
