#!/usr/bin/env python3
"""Collect and verify public, remotely resolved Maven dependencies."""
import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import xml.etree.ElementTree as ET

from maven_repository_sources import PUBLIC_REPOSITORIES, public_origins, verified_central_paths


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


def public_declarations(source_sha):
    """Use only the public reactor's pinned declarations, never a downloaded or working-tree POM."""
    if not re.fullmatch('[a-f0-9]{40}', source_sha):
        raise ValueError('Missing immutable Maven source revision')
    paths = set()
    root_properties = {}
    modules = [PurePosixPath('.')]
    seen = set()
    while modules:
        directory = modules.pop()
        if directory in seen:
            continue
        seen.add(directory)
        name = directory / 'pom.xml'
        project = ET.fromstring(subprocess.check_output(['git', 'show', f'{source_sha}:{name}']))
        for element in project.iter():
            element.tag = element.tag.rsplit('}', 1)[-1]
        # Do not import arbitrary tracked examples, profile modules or downloaded POMs.
        for child in project.findall('./modules/module'):
            relative = (child.text or '').strip()
            if re.fullmatch(r'[A-Za-z0-9_-][A-Za-z0-9_.-]*(?:/[A-Za-z0-9_-][A-Za-z0-9_.-]*)*', relative):
                modules.append(directory / relative)
        properties = {prop.tag: (prop.text or '').strip() for prop in project.findall('./properties/*')}
        if directory == PurePosixPath('.'):
            root_properties = properties
        elif (project.findtext('parent/groupId') == 'io.tapstate'
              and project.findtext('parent/artifactId') == 'tapstate'):
            properties = {**root_properties, **properties}
        entries = project.findall('dependencies/dependency') + project.findall('dependencyManagement/dependencies/dependency')
        for plugin in project.findall('build/plugins/plugin') + project.findall('build/pluginManagement/plugins/plugin'):
            entries.append(plugin)
            entries.extend(plugin.findall('dependencies/dependency'))
        for entry in entries:
            group = entry.findtext('groupId', 'org.apache.maven.plugins' if entry.tag == 'plugin' else '')
            artifact = entry.findtext('artifactId', '')
            version = entry.findtext('version', '')
            if version.startswith('${') and version.endswith('}'):
                version = properties.get(version[2:-1], '')
            extension = entry.findtext('type', 'jar')
            if (extension not in ('jar', 'pom', 'zip', 'war') or entry.find('classifier') is not None
                    or not all(re.fullmatch('[A-Za-z0-9_+-][A-Za-z0-9_.+-]*', part)
                               for part in (group, artifact, version))
                    or 'SNAPSHOT' in version.upper() or group.lower().startswith(('io.tapdata', 'io.tapstate'))):
                continue
            prefix = f"{group.replace('.', '/')}/{artifact}/{version}/{artifact}-{version}."
            paths.update((prefix + 'pom', prefix + extension))
    return paths


def seal(root, evidence):
    files = inventory(root / 'repository')
    state = {'schema': 1, 'files': files}
    approved = {name: value for name, value in evidence.items() if files.get(name) == value}
    if approved:
        state['centralPaths'] = approved
    (root / 'manifest.json').write_text(json.dumps(state, sort_keys=True, separators=(',', ':')) + '\n')
    print(verify(root))


def confirmed_overlap(sources, states, receipt, revision):
    """A receipt can corroborate platform approval, never supply it."""
    if not receipt or receipt.is_symlink() or not re.fullmatch('[a-f0-9]{40}', revision or ''):
        return set()
    roles = ['maven-candidate-X64', 'maven-candidate-ARM64', 'maven-candidate-connectors']
    if ([source.name for source in sources] != roles
            or len({source.resolve() for source in sources}) != len(roles)
            or any(source.is_symlink() or (source / 'source').is_symlink()
                   or (source / 'source').read_text().strip() != revision for source in sources)):
        return set()
    central = next(key for key, url in public_origins().items() if url == PUBLIC_REPOSITORIES['central'])
    matches = set()
    received = json.loads(receipt.read_text())
    for name, value in states[2]['files'].items():
        # X64 builds the reactor and ARM64 builds the application subset. An absent
        # path is neutral. Every platform carrying the file must approve its bytes.
        carriers = [i for i in (0, 1) if name in states[i]['files']]
        if (not carriers or received.get(name) != value
                or any(states[i]['files'][name] != value
                       or states[i].get('centralPaths', {}).get(name) != value for i in carriers)):
            continue
        path = Path(name)
        prefix = path.name + '>'
        for i in [*carriers, 2]:
            source = sources[i]
            marker = source / 'repository' / path.parent / '_remote.repositories'
            if not marker.is_file() or {line for line in marker.read_text().splitlines()
                                        if line.startswith(prefix)} != {prefix + central + '='}:
                break
        else:
            matches.add(name)
    return matches


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['collect', 'seal', 'verify', 'merge'])
    parser.add_argument('paths', nargs='+', type=Path)
    parser.add_argument('--connector-receipt', type=Path)
    parser.add_argument('--central-evidence', type=Path)
    parser.add_argument('--source-sha')
    parser.add_argument('--previous', type=Path)
    parser.add_argument('--seal', action='store_true')
    args = parser.parse_args()
    if args.command == 'collect':
        source, target = args.paths
        collect(source, target)
    elif args.command == 'merge':
        *sources, target = args.paths
        approved = {}
        denied = set()
        states = []
        for source in sources:
            verify(source)
            collect(source / 'repository', target / 'repository')
            if args.seal:
                state = json.loads((source / 'manifest.json').read_text())
                states.append(state)
                # Every contributing platform must independently support the exact path.
                for name, digest_value in state['files'].items():
                    if state.get('centralPaths', {}).get(name) == digest_value:
                        approved[name] = digest_value
                    else:
                        denied.add(name)
        if args.seal:
            denied.difference_update(confirmed_overlap(sources, states, args.connector_receipt, args.source_sha))
            seal(target, {k: v for k, v in approved.items() if k not in denied})
    elif args.command == 'seal':
        root, = args.paths
        evidence = {}
        if args.central_evidence:
            declarations = public_declarations(args.source_sha)
            evidence = {name: value for name, value in json.loads(args.central_evidence.read_text()).items()
                        if name in declarations}
        if args.previous:
            # The connector receipt cannot introduce paths. Retain only already approved
            # bytes copied from the verified serving generation. seal checks the new digest.
            for name in verified_central_paths():
                prior = args.previous / name
                if prior.is_file() and not prior.is_symlink():
                    evidence[name] = digest(prior)
        seal(root, evidence)
    else:
        root, = args.paths
        print(verify(root))


if __name__ == '__main__':
    main()
