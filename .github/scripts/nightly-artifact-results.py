"""Collect the latest retained producer for each declared Nightly shard."""

import argparse
import json
import os
from pathlib import Path
import re
import shutil


def connector_outcomes(inventory, downloads, selected, expected, lane, attempt):
    expression = re.compile(re.escape(lane) + r'-([1-9][0-9]*)-connector-(results|failure)-(.+)')
    records = {}
    latest = {}
    if not isinstance(inventory, list):
        raise ValueError('Invalid connector artifact inventory')
    for record in inventory:
        name = record.get('name') if isinstance(record, dict) else None
        match = expression.fullmatch(name) if isinstance(name, str) else None
        if match is None:
            raise ValueError('Artifact does not belong to the selected Nightly scope: ' + repr(name))
        producer, kind, shard = int(match[1]), match[2], match[3]
        if producer > attempt or shard not in expected:
            raise ValueError('Artifact producer differs from the selected Nightly plan: ' + name)
        artifact_id, expired = record.get('id'), record.get('expired')
        if type(artifact_id) is not int or artifact_id < 1 or type(expired) is not bool:
            raise ValueError('Invalid connector artifact record: ' + name)
        if (shard, producer) in records:
            raise ValueError('Conflicting connector artifacts for the same shard and attempt: ' + name)
        records[shard, producer] = (kind, name, artifact_id, expired)
        latest[shard] = max(producer, latest.get(shard, 0))
    live_results = {name for kind, name, _, expired in records.values() if kind == 'results' and not expired}
    if downloads - live_results:
        raise ValueError('Unexpected downloaded connector artifacts: ' + ', '.join(sorted(downloads - live_results)))

    admitted = {}
    rows = ['### Retained connector shard outcomes', '',
            '| Shard | Producing attempt | Outcome | Artifact ID |', '| --- | --- | --- | --- |']
    for shard in sorted(expected):
        producer = latest.get(shard)
        if producer is None:
            rows.append(f'| {shard} | - | Missing | - |')
            continue
        kind, name, artifact_id, expired = records[shard, producer]
        if expired:
            outcome = 'Missing (expired artifact)'
        elif kind == 'failure':
            outcome = 'Failed (failure evidence)'
        elif name not in downloads:
            outcome = 'Missing (result was not downloaded)'
        else:
            outcome = 'Result retained'
            admitted[shard] = selected[shard]
        rows.append(f'| {shard} | {producer} | {outcome} | {artifact_id} |')
    return admitted, '\n'.join(rows) + '\n'


def collect(root, destination, plan, lane, family, attempt, *, inventory=None, summary=None):
    if lane not in ('', 'basic', 'feature') or attempt < 1:
        raise ValueError('Invalid Nightly artifact scope')
    expected = {shard['id'] for shard in plan['shards']}
    if not expected or any(not re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9_-]*', shard) for shard in expected):
        raise ValueError('The artifact plan has no declared shards')
    selected = {}
    expression = re.compile(
        (re.escape(lane) + r'-([1-9][0-9]*)-' if lane else '')
        + re.escape(family) + r'-results-(.+)')
    if root.is_symlink() or not root.is_dir():
        raise ValueError('Invalid retained artifact root')
    downloads = set()
    for archive in root.iterdir():
        match = expression.fullmatch(archive.name)
        if match is None:
            raise ValueError('Artifact does not belong to the selected Nightly scope: ' + archive.name)
        producer, shard = (int(match[1]), match[2]) if lane else (1, match[1])
        if producer > attempt or shard not in expected:
            raise ValueError('Artifact producer differs from the selected Nightly plan: ' + archive.name)
        if archive.is_symlink() or not archive.is_dir():
            raise ValueError('Invalid retained artifact directory: ' + archive.name)
        children = list(archive.iterdir())
        if len(children) != 1 or children[0].name != shard or not children[0].is_dir() or children[0].is_symlink():
            raise ValueError('Retained artifact has an unexpected shard payload: ' + archive.name)
        downloads.add(archive.name)
        current = selected.get(shard)
        if current is None or producer > current[0]:
            selected[shard] = (producer, children[0])
    report = None
    if inventory is not None:
        if lane not in ('basic', 'feature') or family != 'connector':
            raise ValueError('The connector artifact inventory requires a scoped Nightly connector plan')
        selected, report = connector_outcomes(inventory, downloads, selected, expected, lane, attempt)
    if report is None and set(selected) != expected:
        raise ValueError('Retained artifacts do not cover the declared Nightly shards')
    if lane == 'feature' and family == 'connector':
        for shard, (producer, source) in selected.items():
            manifest = source / 'manifest.json'
            if manifest.is_symlink() or not manifest.is_file():
                raise ValueError('Invalid retained connector manifest: ' + shard)
            record = json.loads(manifest.read_text())
            provenance = record.get('provenance') if isinstance(record, dict) else None
            actual = provenance.get('run_attempt') if isinstance(provenance, dict) else None
            if type(actual) is not int or actual != producer:
                raise ValueError('Connector artifact name and producing attempt disagree: ' + shard)
    if report is not None:
        print(report, end='')
        if summary:
            with summary.open('a') as stream:
                stream.write(report)
        if missing := expected - selected.keys():
            raise ValueError('Retained connector results are missing for: ' + ', '.join(sorted(missing)))
    if destination.exists():
        raise ValueError('The retained artifact destination must be new')
    destination.mkdir(parents=True)
    for shard, (_, source) in selected.items():
        shutil.copytree(source, destination / shard, symlinks=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--artifacts', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--plan', type=Path, required=True)
    parser.add_argument('--lane', default='')
    parser.add_argument('--family', choices=('reactor-regression', 'connector'), required=True)
    parser.add_argument('--attempt', type=int, required=True)
    parser.add_argument('--connector-inventory', type=Path)
    args = parser.parse_args()
    inventory = json.loads(args.connector_inventory.read_text()) if args.connector_inventory else None
    if args.connector_inventory and not isinstance(inventory, list):
        raise ValueError('Invalid connector artifact inventory')
    collect(args.artifacts, args.output, json.loads(args.plan.read_text()), args.lane, args.family, args.attempt,
            inventory=inventory,
            summary=Path(os.environ['GITHUB_STEP_SUMMARY']) if os.environ.get('GITHUB_STEP_SUMMARY') else None)


if __name__ == '__main__':
    main()
