"""Resolve reviewed nightly assignments; semantic recommendations belong in development."""
import hashlib
import json
from pathlib import Path

POLICY = '.github/ci-test-classification.json'


def require(condition, message):
    if not condition:
        raise ValueError(message)


def identity(test):
    return (test['module'], test['class'], test.get('example', ''))


def policy(root, discovered):
    path = Path(root) / POLICY
    raw = path.read_bytes()
    def unique(pairs):
        value = {}
        for key, item in pairs:
            require(key not in value, 'duplicate classification field: ' + key)
            value[key] = item
        return value
    data = json.loads(raw, object_pairs_hook=unique)
    require(set(data) == {'schema', 'rules_revision', 'assignments'} and type(data['schema']) is int and data['schema'] == 1,
            'invalid test classification policy')
    require(isinstance(data['rules_revision'], str) and data['rules_revision'], 'missing classification rules revision')
    require(isinstance(data['assignments'], list), 'classification assignments must be a list')
    known = {(t['module'], t['class']) for t in discovered}
    assignments = {}
    for row in data['assignments']:
        require(set(row) in ({'module', 'class', 'nightly', 'reason'},
                            {'module', 'class', 'example', 'nightly', 'reason'}), 'invalid nightly assignment')
        require((row['module'], row['class']) in known, 'stale classification: ' + row['class'])
        require(row['nightly'] in ('basic', 'feature') and isinstance(row['reason'], str) and row['reason'].strip(),
                'classification needs a lane and rationale')
        if 'example' in row:
            example = Path(row['example'])
            require(row['module'] == 'e2e' and row['class'].endswith('.PublishedExamplesIT')
                    and row['example'] == example.as_posix() and len(example.parts) > 1
                    and not example.is_absolute() and '..' not in example.parts
                    and example.parts[0] == 'examples' and example.name.endswith('.e2e.yml')
                    and (Path(root) / 'e2e' / example).is_file(), 'invalid classified example')
        key = identity(row)
        require(key not in assignments, 'duplicate classification: ' + str(key))
        assignments[key] = row
    for module, cls, example in assignments:
        require(not example or (module, cls, '') not in assignments,
                'class assignment conflicts with example assignment: ' + cls)
    return assignments, {'path': POLICY, 'sha256': hashlib.sha256(raw).hexdigest(),
                         'rules_revision': data['rules_revision']}


def expand(root, discovered):
    result = []
    for test in discovered:
        if test['kind'] == 'it' and test['class'].endswith('.PublishedExamplesIT') and 'example' not in test:
            examples = sorted((Path(root) / 'e2e/examples').rglob('*.e2e.yml'))
            require(examples, 'no published examples discovered')
            result.extend(dict(test, example=f.relative_to(Path(root) / 'e2e').as_posix()) for f in examples)
        else:
            result.append(test)
    return result


def select(root, tests, lane, discovered):
    require(lane in ('basic', 'feature'), 'invalid nightly lane')
    assignments, binding = policy(root, discovered)
    selected = []
    for test in expand(root, tests):
        key = identity(test)
        row = assignments.get(key) or assignments.get((key[0], key[1], ''))
        if row is not None:
            destination = row['nightly']
        elif test['kind'] == 'unit':
            destination = 'basic'
        else:
            require(row is not None, 'Unclassified test: ' + str(key)
                    + '. Apply the development classification rules, review the recommendation, then record its assignment.')
        if destination == lane:
            selected.append(test)
    return selected, binding
