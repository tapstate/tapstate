"""Observe selected JUnit entry independently of Maven preparation failure."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import xml.etree.ElementTree as ET


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def owned(root, relative):
    path = root / relative
    if path.is_symlink() or not path.resolve().is_relative_to(root.resolve()):
        raise ValueError('Test-entry evidence leaves the selected checkout')
    return path


def prepare(root, plan_path, shard_id, checkpoint):
    plan = json.loads(plan_path.read_text())
    shards = [shard for shard in plan['shards'] if shard['id'] == shard_id]
    if len(shards) != 1 or not shards[0]['tests'] or not re.fullmatch(r'[A-Za-z0-9_-]+', shard_id):
        raise ValueError('Test-entry witness requires one nonempty planned shard')
    source = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=root, text=True).strip()
    if source != plan['source_sha']:
        raise ValueError('Test-entry checkout differs from the planned source')
    marker = owned(root, f'target/ci-shards/run-{shard_id}.json')
    value = {'source_sha': source, 'cohort_hash': plan['cohort_hash'], 'shard_id': shard_id,
             'plan_sha256': digest(plan_path), 'run_id': os.environ['GITHUB_RUN_ID'],
             'run_attempt': int(os.environ['GITHUB_RUN_ATTEMPT']), 'marker_absent': not marker.exists()}
    checkpoint.write_text(json.dumps(value, sort_keys=True) + '\n')


def observe(root, plan_path, shard_id, checkpoint):
    saved = json.loads(checkpoint.read_text())
    plan = json.loads(plan_path.read_text())
    if (saved['plan_sha256'] != digest(plan_path) or saved['source_sha'] != plan['source_sha']
            or saved['cohort_hash'] != plan['cohort_hash'] or saved['shard_id'] != shard_id
            or saved['run_id'] != os.environ['GITHUB_RUN_ID']
            or saved['run_attempt'] != int(os.environ['GITHUB_RUN_ATTEMPT'])):
        raise ValueError('Test-entry witness belongs to another invocation')
    shard, = [shard for shard in plan['shards'] if shard['id'] == shard_id]
    marker = owned(root, f'target/ci-shards/run-{shard_id}.json')
    if saved['marker_absent'] is not True:
        return 'unknown'
    if not marker.exists():
        return 'not-entered'
    provenance = json.loads(marker.read_text())
    if (any(provenance.get(key) != saved[key] for key in (
            'source_sha', 'cohort_hash', 'shard_id', 'run_id', 'run_attempt'))
            or provenance.get('execution') != 'github-actions'
            or provenance.get('reset', {}).get('status') != 'success'):
        return 'unknown'
    by_module = {}
    for test in shard['tests']:
        by_module.setdefault(test['module'], set()).add(test['class'])
    for module, selected in by_module.items():
        for family in ('surefire-reports', 'failsafe-reports'):
            reports = owned(root, f'{module}/target/{family}')
            for path in reports.glob('TEST-*.xml'):
                owned(root, path.relative_to(root).as_posix())
                suite = ET.parse(path).getroot()
                for case in suite.iter('testcase'):
                    name = case.get('classname', '')
                    if case.find('skipped') is None and any(
                            name == selected_class or name.startswith(selected_class + '$')
                            for selected_class in selected):
                        return 'entered'
    return 'unknown'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=('prepare', 'observe'))
    parser.add_argument('--root', type=Path, default=Path('.'))
    parser.add_argument('--plan', type=Path, required=True)
    parser.add_argument('--shard', required=True)
    parser.add_argument('--checkpoint', type=Path, required=True)
    args = parser.parse_args()
    root = args.root.resolve()
    if args.command == 'prepare':
        prepare(root, args.plan, args.shard, args.checkpoint)
        return
    try:
        state = observe(root, args.plan, args.shard, args.checkpoint)
    except (KeyError, OSError, ValueError, ET.ParseError):
        state = 'unknown'
    with Path(os.environ['GITHUB_OUTPUT']).open('a') as output:
        output.write(f'state={state}\n')
    print('Selected test-entry evidence: ' + state)


if __name__ == '__main__':
    main()
