"""Read and atomically advance the verified Maven cache generation."""
import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
from urllib.parse import quote

import nightly_chain as chain

REF = 'heads/ci/maven-dependency-cache'
SHA = re.compile(r'[0-9a-f]{40}')
DIGEST = re.compile(r'[0-9a-f]{64}')
KEY = re.compile(r'maven-dependencies-v1-[A-Za-z0-9_-]+')


def generation(value):
    if value is None:
        return None
    if not isinstance(value, dict) or not KEY.fullmatch(value.get('key', '')) or not DIGEST.fullmatch(value.get('digest', '')):
        raise ValueError('Invalid Maven cache generation')
    return value


def read(repository):
    try:
        ref = chain.api(repository, f'git/ref/{REF}')
    except subprocess.CalledProcessError as error:
        if chain.has_http_status(error, 404):
            return '', {'schema': 1, 'current': None, 'previous': None, 'withdrawn': []}
        raise
    if ref.get('ref') != f'refs/{REF}' or ref['object']['type'] != 'commit':
        raise ValueError('Unexpected Maven state reference')
    head = ref['object']['sha']
    content = chain.api(repository, f'contents/state.json?ref={head}')
    state = json.loads(base64.b64decode(content['content'], validate=False))
    if state.get('schema') != 1 or not isinstance(state.get('withdrawn'), list):
        raise ValueError('Invalid Maven publication state')
    generation(state.get('current'))
    generation(state.get('previous'))
    if any(not isinstance(value, str) or not DIGEST.fullmatch(value) for value in state['withdrawn']):
        raise ValueError('Invalid withdrawn Maven digests')
    return head, state


def outputs(values):
    text = ''.join(f'{key}={value}\n' for key, value in values.items())
    if os.environ.get('GITHUB_OUTPUT'):
        with open(os.environ['GITHUB_OUTPUT'], 'a') as stream:
            stream.write(text)
    print(text, end='')


def write(repository, expected, state):
    head, _ = read(repository)
    if head != expected:
        raise ValueError('Maven publication state advanced. Rebuild from the current generation.')
    blob = chain.write_api(repository, 'git/blobs', {'encoding': 'utf-8', 'content': json.dumps(state, sort_keys=True) + '\n'})
    tree = chain.write_api(repository, 'git/trees', {'tree': [{'path': 'state.json', 'mode': '100644', 'type': 'blob', 'sha': blob['sha']}]})
    commit = chain.write_api(repository, 'git/commits', {'message': 'Publish verified Maven cache state', 'tree': tree['sha'], 'parents': [head] if head else []})
    path = f'repos/{repository}/git/refs/{REF}'
    payload = {'sha': commit['sha'], 'force': False} if head else {'ref': f'refs/{REF}', 'sha': commit['sha']}
    if not head:
        path = f'repos/{repository}/git/refs'
    subprocess.run(['gh', 'api', '--method', 'PATCH' if head else 'POST', path, '--input', '-'], input=json.dumps(payload), text=True, capture_output=True, check=True, timeout=30)
    actual, saved = read(repository)
    if actual != commit['sha'] or saved != state:
        raise ValueError('Maven state update could not be confirmed')
    outputs({'head': actual})


def verify(root, expected):
    root = Path(root)
    manifest = root / 'manifest.json'
    if manifest.is_symlink() or hashlib.sha256(manifest.read_bytes()).hexdigest() != expected:
        raise ValueError('Maven manifest digest mismatch')
    state = json.loads(manifest.read_text())
    if state.get('schema') != 1 or not isinstance(state.get('files'), dict) or not state['files']:
        raise ValueError('Invalid Maven manifest')
    repository = root / 'repository'
    if repository.is_symlink():
        raise ValueError('Maven repository is a symlink')
    actual = {}
    for file in repository.rglob('*'):
        if file.is_symlink():
            raise ValueError('Maven repository contains a symlink')
        if file.is_file():
            actual[file.relative_to(repository).as_posix()] = hashlib.sha256(file.read_bytes()).hexdigest()
    if actual != state['files']:
        raise ValueError('Maven cache file inventory mismatch')



def require_protected_ref(repository):
    name = quote(REF.removeprefix('heads/'), safe='')
    rules = chain.api(repository, f'rules/branches/{name}')
    if not isinstance(rules, list) or not {'deletion', 'non_fast_forward'} <= {
        rule.get('type') for rule in rules
    }:
        raise ValueError('Protect ci/maven-dependency-cache from deletion and force updates before publishing')


def require_main_ancestor(repository, base, tip, error):
    if not SHA.fullmatch(base or '') or not SHA.fullmatch(tip or ''):
        raise ValueError('Invalid Maven publication revision')
    if base != tip and chain.api(repository, f'compare/{base}...{tip}').get('status') != 'ahead':
        raise ValueError(error)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('command', choices=['read', 'promote', 'pilot', 'rollback', 'verify'])
    parser.add_argument('--head', default='')
    parser.add_argument('--key')
    parser.add_argument('--digest')
    parser.add_argument('--source-sha')
    parser.add_argument('--verified-key')
    parser.add_argument('--verified-digest')
    parser.add_argument('--root')
    parser.add_argument('--optional-seed', action='store_true')
    args = parser.parse_args()
    if args.command == 'verify':
        verify(args.root, args.digest)
        return
    repository = os.environ['GITHUB_REPOSITORY']
    try:
        head, state = read(repository)
    except (subprocess.TimeoutExpired, subprocess.CalledProcessError) as error:
        if args.command != 'read' or not args.optional_seed:
            raise
        if isinstance(error, subprocess.CalledProcessError):
            message = (error.stderr or '').strip()
            status = re.search(r'\(HTTP ([0-9]{3})\)$', message)
            if status:
                code = int(status.group(1))
                if code not in (408, 429) and not 500 <= code <= 599:
                    raise
            elif 'timeout' not in message.lower():
                raise
        print('::warning::Maven generation read temporarily unavailable. Starting with an empty seed.')
        head, state = '', {}
    if args.command == 'read':
        values = {'head': head}
        for name in ('current', 'previous'):
            item = state.get(name) or {}
            values[f'{name}-key'] = item.get('key', '')
            values[f'{name}-digest'] = item.get('digest', '')
        outputs(values)
        return
    metadata = chain.api(repository, '')
    default_ref = f"refs/heads/{metadata['default_branch']}"
    event = os.environ.get('GITHUB_EVENT_NAME')
    if os.environ.get('GITHUB_REF') != default_ref or event not in ('push', 'schedule', 'workflow_dispatch'):
        raise ValueError('Maven publication requires a trusted default-branch trigger')
    workflow = os.environ.get('GITHUB_WORKFLOW_REF')
    publisher = f"{repository}/.github/workflows/maven-dependency-cache.yml@{default_ref}"
    prewarm = f"{repository}/.github/workflows/nightly-maven-prewarm.yml@{default_ref}"
    if workflow not in (publisher, prewarm):
        raise ValueError('Maven publication requires the dedicated publisher workflow')
    if head != args.head:
        raise ValueError('Maven publication state advanced')
    if args.command == 'pilot' and (event != 'workflow_dispatch' or workflow != publisher or head):
        raise ValueError('A Maven cache pilot requires a direct manual dispatch before the state ref exists')
    if args.command in ('promote', 'pilot'):
        item = generation({'key': args.key, 'digest': args.digest, 'source_sha': args.source_sha})
        if not SHA.fullmatch(args.source_sha or '') or args.digest in state['withdrawn']:
            raise ValueError('Invalid or withdrawn Maven candidate')
        current_main = chain.api(repository, f"git/ref/heads/{metadata['default_branch']}")
        require_main_ancestor(repository, args.source_sha, current_main['object']['sha'],
                              'Maven candidate is outside trusted main history')
        prior_source = (state.get('current') or {}).get('source_sha')
        if prior_source:
            require_main_ancestor(repository, prior_source, args.source_sha,
                                  'Maven candidate predates the serving generation')
        if state['current'] and all(state['current'].get(field) == item[field] for field in ('key', 'digest')):
            outputs({'head': head})
            return
        state['previous'], state['current'] = state['current'], item
    else:
        previous = state.get('previous')
        if not previous or previous['key'] != args.verified_key or previous['digest'] != args.verified_digest:
            raise ValueError('Rollback requires the verified previous generation')
        state['withdrawn'] = sorted(set(state['withdrawn'] + [state['current']['digest']]))
        state['current'], state['previous'] = previous, None
    if args.command != 'pilot':
        require_protected_ref(repository)
    write(repository, args.head, state)


if __name__ == '__main__':
    try:
        main()
    except (ValueError, OSError, KeyError, TypeError, subprocess.SubprocessError) as error:
        raise SystemExit(f'Maven cache state failed: {error}') from error
