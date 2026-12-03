"""Review-only placement rules for developer-supplied test evidence."""

import json
from collections import Counter
from pathlib import Path


CANDIDATE_POLICY = '.github/ci-test-classification.candidate.json'
RULE_REVISION = '2026-12-03-r1'
LAYERS = {
    'local': 'L0',
    'static_architecture': 'L0',
    'module': 'L1',
    'collaboration': 'L2',
    'product': 'L3',
}
SOURCES = {'auto', 'manual', 'pending_review'}
RULES = {'B-CORE': 'basic', 'B-ARCH': 'basic', 'F-DESIGN': 'feature',
         'F-COLLAB': 'feature', 'P-CHANGE': 'pr-ci'}


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def unique_fields(pairs):
    fields = {}
    for key, value in pairs:
        require(key not in fields, f'Duplicate classification field: {key}')
        fields[key] = value
    return fields


def read_json(path):
    return json.loads(Path(path).read_text(encoding='utf-8'), object_pairs_hook=unique_fields)


def identity(row):
    require(isinstance(row.get('module'), str) and isinstance(row.get('class'), str),
            'A case requires its module and class.')
    return (row['module'], row['class'], row.get('example', ''))


def selector(key):
    module, classname, example = key
    fields = {'module': module, 'class': classname}
    if example:
        fields['example'] = example
    return fields


def review_policy(policy, baseline, inventory, *, require_current_revision=True):
    require(policy.get('schema') == 2 and policy.get('status') == 'review_only',
            'Expected a review-only classification candidate.')
    revision = policy.get('rules_revision')
    require(isinstance(revision, str) and revision.strip(), 'Candidate rule revision is missing.')
    require(not require_current_revision or revision == RULE_REVISION,
            'Candidate rule revision differs from the current rules.')
    require(policy.get('baseline', {}).get('policy_sha256') == baseline['sha256'],
            'The active policy changed. Reconcile the candidate with that baseline before recomputing.')
    require(policy.get('unlisted_tests', {}).get('execution') == 'inherit_baseline',
            'Unlisted cases must retain their existing execution for candidate review.')
    rows = {}
    for row in policy['assignments']:
        key = identity(row)
        require(key in inventory and key not in rows, f'Unknown or duplicate candidate: {key}')
        require(row.get('nightly') in {'basic', 'feature'}, f'Invalid Nightly candidate: {key}')
        require(row.get('level') in LAYERS.values(), f'Invalid test layer: {key}')
        source = row.get('assignment_source')
        require(source in SOURCES and str(row.get('reason', '')).strip(), f'Missing source or reason: {key}')
        if source == 'auto':
            rule = row.get('rule_id')
            require(isinstance(rule, str) and rule.strip() and row.get('rule_revision') == revision
                    and (revision != RULE_REVISION or RULES.get(rule) == row['nightly']),
                    f'Automatic rule does not match candidate placement: {key}')
        elif source == 'manual':
            require(isinstance(row.get('specified_by'), str) and row['specified_by'].strip()
                    and isinstance(row.get('scope'), str) and row['scope'].strip(),
                    f'Manual candidate needs a specifier and scope: {key}')
        rows[key] = row
    return rows


def validate_evidence(root, evidence):
    require(isinstance(evidence, list) and evidence, 'Supply at least one code location for the behavior judgment.')
    for location in evidence:
        path = Path(location['path'])
        line = location.get('line')
        valid_path = not path.is_absolute() and '..' not in path.parts and (root / path).is_file()
        require(valid_path and type(line) is int and line > 0, f'Invalid evidence location: {location}')


def suggest(case):
    role = case.get('behavior')
    layer = LAYERS.get(case.get('boundary'))
    if not layer or not isinstance(case.get('promise'), str) or not case['promise'].strip():
        return layer, None
    if role in ('core', 'architecture'):
        if case.get('coverage_relation') in ('gap', 'stronger'):
            return layer, 'B-CORE' if role == 'core' else 'B-ARCH'
        if case.get('coverage_relation') == 'variant':
            return layer, 'F-COLLAB' if layer in ('L2', 'L3') else 'F-DESIGN'
        return layer, None
    if role == 'functional_design':
        return layer, 'F-DESIGN'
    if role == 'module_coordination' and layer in ('L2', 'L3'):
        return layer, 'F-COLLAB'
    if role == 'localized_regression' and layer in ('L0', 'L1'):
        return layer, 'P-CHANGE'
    return layer, None


def recommend(root, facts, inventory, existing, active):
    require(isinstance(facts, list) and facts, 'Provide an array of case evidence records.')
    result = []
    seen = set()
    for case in facts:
        key = identity(case)
        require(key in inventory and key not in seen, f'Unknown or duplicate recommendation input: {key}')
        seen.add(key)
        validate_evidence(root, case.get('evidence'))
        previous = existing.get(key)
        decision = selector(key) | {
            'rule_revision': RULE_REVISION,
            'previous_candidate': previous,
            'active_nightly': active.get(key),
            'evidence': case['evidence'],
            'promise': case.get('promise'),
        }
        if previous and previous['assignment_source'] == 'manual':
            result.append(decision | {'disposition': 'preserve_manual',
                                      'assignment_source': 'manual', 'recommended_stage': previous['nightly'],
                                      'level': previous['level'], 'reason': previous['reason']})
            continue
        if (previous and previous['assignment_source'] == 'pending_review') or (
                previous is None and key in active and active[key]['assignment_source'] == 'pending_review'):
            result.append(decision | {'disposition': 'provenance_review_required',
                                      'assignment_source': 'pending_review',
                                      'reason': 'Preserve the recorded placement until its source is established.'})
            continue
        layer, rule = suggest(case)
        if not rule:
            result.append(decision | {'disposition': 'semantic_review_required',
                                      'assignment_source': 'pending_review', 'level': layer,
                                      'reason': 'The supplied boundary or coverage evidence does not establish a rule.'})
            continue
        result.append(decision | {'disposition': 'candidate_review', 'assignment_source': 'auto',
                                  'recommended_stage': RULES[rule], 'level': layer, 'rule_id': rule,
                                  'reason': case['promise']})
    return {'mode': 'report_only', 'rules_revision': RULE_REVISION, 'recommendations': result}


def coverage_report(inventory, candidates, active):
    changes = []
    preserved = Counter()
    projected = Counter()
    layers = {'basic': Counter(), 'feature': Counter()}
    for key in sorted(inventory):
        current = active.get(key)
        proposed = candidates.get(key)
        if proposed is None:
            stage = current['nightly'] if current else 'unassigned'
            preserved[stage] += 1
            projected[stage] += 1
            continue
        projected[proposed['nightly']] += 1
        layers[proposed['nightly']][proposed['level']] += 1
        if current is None or proposed['nightly'] != current['nightly']:
            changes.append(selector(key) | {'active': current, 'candidate': proposed['nightly']})
    return {
        'mode': 'report_only',
        'rules_revision': RULE_REVISION,
        'candidate': dict(Counter(row['nightly'] for row in candidates.values())),
        'candidate_layers': layers,
        'candidate_sources': dict(Counter(row['assignment_source'] for row in candidates.values())),
        'existing_without_candidate': dict(preserved),
        'projected_nightly_counts': dict(projected),
        'proposed_moves': changes,
    }
