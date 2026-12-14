"""Collect the latest retained producer for each declared Nightly shard."""

import argparse
import json
from pathlib import Path
import re
import shutil


def collect(root, destination, plan, lane, family, attempt):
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
        current = selected.get(shard)
        if current is None or producer > current[0]:
            selected[shard] = (producer, children[0])
    if set(selected) != expected:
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
    args = parser.parse_args()
    collect(args.artifacts, args.output, json.loads(args.plan.read_text()), args.lane, args.family, args.attempt)


if __name__ == '__main__':
    main()
