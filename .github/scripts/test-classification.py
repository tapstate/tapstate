"""Inspect test sources, recommend placement, or check classification policy."""
import argparse
import importlib.util
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    value = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(value)
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['inspect', 'check', 'recommend', 'check-candidate'])
    parser.add_argument('--root', type=Path, default=HERE.parents[1])
    parser.add_argument('--candidate', type=Path, help='Review-only policy to inspect or use for recommendation.')
    parser.add_argument('--facts', type=Path, help='JSON code evidence for the recommend command.')
    args = parser.parse_args()
    if args.candidate is not None and args.command not in ('recommend', 'check-candidate'):
        parser.error('--candidate is only used by recommend and check-candidate.')
    if (args.command == 'recommend') != (args.facts is not None):
        parser.error('--facts is required for recommend and only used by that command.')
    root = args.root.resolve()
    shards = load('shards', HERE / '_ci-shards.py')
    classification = load('classification', HERE / '_test-classification.py')
    source_paths = {} if args.command == 'inspect' else None
    source = shards.discover(root, source_paths=source_paths)
    assignments, binding = classification.policy(root, source)
    tests = classification.expand(root, source)
    if args.command in ('recommend', 'check-candidate'):
        placement = load('placement', HERE / '_test-placement.py')
        candidate_path = args.candidate or root / placement.CANDIDATE_POLICY
        inventory = {classification.identity(test) for test in tests}
        active = {}
        for test in tests:
            key = classification.identity(test)
            row = assignments.get(key) or assignments.get((key[0], key[1], ''))
            if row:
                active[key] = {'nightly': row['nightly'], 'assignment_source': 'pending_review'}
            elif test['kind'] == 'unit':
                active[key] = {'nightly': 'basic', 'assignment_source': 'auto'}
        candidates = placement.review_policy(placement.read_json(candidate_path), binding, inventory,
                                             require_current_revision=args.command == 'check-candidate', active=active)
        if args.command == 'recommend':
            result = placement.recommend(root, placement.read_json(args.facts), inventory, candidates, active)
        else:
            result = placement.coverage_report(inventory, candidates, active)
        print(json.dumps(result, indent=2))
        return
    if args.command == 'inspect':
        result = []
        for test in tests:
            key = classification.identity(test)
            if test['kind'] == 'unit' or key in assignments or (key[0], key[1], '') in assignments:
                continue
            path = ((Path(test['module']) / test['example']).as_posix() if 'example' in test
                    else source_paths[shards.key(test)])
            result.append(dict(test, source=path, recommendation='needs-development-review',
                               evidence='Read the test, fixture, product entry points and assertions; classify its business purpose.'))
        print(json.dumps({'unconfigured': result, 'rules': binding}, indent=2))
        return
    basic, _ = classification.select(root, source, 'basic', source)
    feature, _ = classification.select(root, source, 'feature', source)
    b, f, all_tests = ({shards.key(test) for test in group} for group in (basic, feature, tests))
    shards.require(not b & f and b | f == all_tests, 'nightly partitions are incomplete or overlapping')
    print(json.dumps({'basic': len(basic), 'feature': len(feature), 'total': len(tests), 'rules': binding}))


if __name__ == '__main__':
    main()
