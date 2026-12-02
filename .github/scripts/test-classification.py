"""Inspect unconfigured tests for development review, or validate accepted assignments."""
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
    parser.add_argument('command', choices=['inspect', 'check'])
    parser.add_argument('--root', type=Path, default=HERE.parents[1])
    args = parser.parse_args()
    root = args.root.resolve()
    shards = load('shards', HERE / '_ci-shards.py')
    classification = load('classification', HERE / '_test-classification.py')
    source_paths = {} if args.command == 'inspect' else None
    source = shards.discover(root, source_paths=source_paths)
    assignments, binding = classification.policy(root, source)
    tests = classification.expand(root, source)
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
