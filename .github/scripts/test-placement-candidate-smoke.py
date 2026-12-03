#!/usr/bin/env python3
"""Exercise recommendation precedence and legacy coverage with local fixtures."""

from pathlib import Path
import runpy
import copy
import subprocess
import sys
import tempfile
import unittest


placement = runpy.run_path(str(Path(__file__).with_name('_test-placement.py')))
recommend = placement['recommend']
review_policy = placement['review_policy']
coverage_report = placement['coverage_report']
selector = placement['selector']
RULE_REVISION = placement['RULE_REVISION']


class CandidatePlacement(unittest.TestCase):
    def test_recommendations_and_provenance(self):
        core, local, feature, manual, legacy, duplicate = (
            ('app', f'example.{name}Test', '')
            for name in ('Core', 'Local', 'Feature', 'Manual', 'Legacy', 'Duplicate')
        )
        inventory = {core, local, feature, manual, legacy, duplicate}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'Witness.java').write_text('class Witness {}\n')
            def facts(key, behavior, boundary, coverage_relation=None):
                return selector(key) | {
                    'behavior': behavior, 'boundary': boundary, 'coverage_relation': coverage_relation,
                    'promise': 'A concrete business assertion.',
                    'evidence': [{'path': 'Witness.java', 'line': 1}],
                }

            existing = {
                manual: {'assignment_source': 'manual', 'nightly': 'feature', 'level': 'L2', 'reason': 'Explicit override.'}
            }
            active = {legacy: {'assignment_source': 'pending_review', 'nightly': 'basic'}}
            rows = recommend(root, [
                facts(core, 'core', 'product', 'gap'),
                facts(local, 'localized_regression', 'module'),
                facts(feature, 'module_coordination', 'collaboration'),
                facts(manual, 'core', 'product', 'gap'),
                facts(legacy, 'core', 'product', 'gap'),
                facts(duplicate, 'core', 'product', 'already_represented'),
            ], inventory, existing, active)['recommendations']
            self.assertEqual([row.get('recommended_stage') for row in rows],
                             ['basic', 'pr-ci', 'feature', 'feature', None, None])
            self.assertEqual(rows[3]['level'], 'L3')
            self.assertEqual(rows[3]['previous_candidate']['level'], 'L2')
            self.assertEqual([row['assignment_source'] for row in rows],
                             ['auto', 'auto', 'auto', 'manual', 'pending_review', 'pending_review'])

    def test_candidate_validates_baseline_and_keeps_every_other_case(self):
        core, other = ('app', 'example.CoreTest', ''), ('app', 'example.OtherTest', '')
        candidate = {
            'schema': 2, 'status': 'review_only', 'rules_revision': RULE_REVISION,
            'baseline': {'policy_sha256': 'current'},
            'unlisted_tests': {'execution': 'inherit_baseline'},
            'assignments': [selector(core) | {'assignment_source': 'auto', 'nightly': 'basic',
                                              'level': 'L2', 'reason': 'Core promise.',
                                              'rule_id': 'B-CORE', 'rule_revision': RULE_REVISION}],
        }
        inventory = {core, other}
        with self.assertRaisesRegex(ValueError, 'active policy changed'):
            review_policy(candidate, {'sha256': 'stale'}, inventory)
        explicit = review_policy(candidate, {'sha256': 'current'}, inventory)
        result = coverage_report(inventory, explicit, {
            core: {'nightly': 'feature'}, other: {'nightly': 'feature'},
        })
        self.assertEqual(result['candidate'], {'basic': 1})
        self.assertEqual(result['existing_without_candidate'], {'feature': 1})
        self.assertEqual(result['projected_nightly_counts'], {'basic': 1, 'feature': 1})
        self.assertEqual(result['proposed_moves'][0]['class'], 'example.CoreTest')
        candidate['rules_revision'] = 'earlier-revision'
        candidate['assignments'][0].update(rule_id='OLD-CORE', rule_revision='earlier-revision')
        with self.assertRaisesRegex(ValueError, 'differs from the current rules'):
            review_policy(candidate, {'sha256': 'current'}, inventory)
        historical = review_policy(candidate, {'sha256': 'current'}, inventory, require_current_revision=False)
        self.assertEqual(historical[core]['rule_id'], 'OLD-CORE')
        candidate['assignments'].append(candidate['assignments'][0])
        with self.assertRaisesRegex(ValueError, 'duplicate candidate'):
            review_policy(candidate, {'sha256': 'current'}, inventory, require_current_revision=False)

    def test_evidence_line_must_exist(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'Witness.java').write_text('class Witness {}')
            placement['validate_evidence'](root, [{'path': 'Witness.java', 'line': 1}])
            with self.assertRaisesRegex(ValueError, 'Invalid evidence'):
                placement['validate_evidence'](root, [{'path': 'Witness.java', 'line': 2}])

    def test_current_collaboration_rule_requires_cross_module_scope(self):
        key = ('app', 'example.ProbeTest', '')
        row = selector(key) | {'assignment_source': 'auto', 'nightly': 'feature',
                               'level': 'L0', 'reason': 'Local design assertion.',
                               'rule_id': 'F-COLLAB', 'rule_revision': RULE_REVISION}
        policy = {'schema': 2, 'status': 'review_only', 'rules_revision': RULE_REVISION,
                  'baseline': {'policy_sha256': 'current'},
                  'unlisted_tests': {'execution': 'inherit_baseline'}, 'assignments': [row]}
        for level in ('L0', 'L1'):
            with self.subTest(level=level):
                row['level'] = level
                with self.assertRaisesRegex(ValueError, 'F-COLLAB requires L2 or L3'):
                    review_policy(policy, {'sha256': 'current'}, {key})
        for level in ('L2', 'L3'):
            with self.subTest(level=level):
                row['level'] = level
                review_policy(policy, {'sha256': 'current'}, {key})
        row.update(level='L0', rule_id='F-DESIGN')
        review_policy(policy, {'sha256': 'current'}, {key})
        row.update(assignment_source='manual', specified_by='Fixture', scope='Class')
        review_policy(policy, {'sha256': 'current'}, {key})
        policy['rules_revision'] = 'earlier-revision'
        row.update(assignment_source='auto', rule_id='F-COLLAB', rule_revision='earlier-revision')
        review_policy(policy, {'sha256': 'current'}, {key}, require_current_revision=False)

    def test_pending_stage_and_reason_require_baseline_and_text(self):
        key = ('app', 'example.Test', '')
        active = {key: {'nightly': 'feature'}}
        row = selector(key) | {'assignment_source': 'pending_review', 'nightly': 'basic',
                               'level': 'L2', 'reason': 'Unresolved history.'}
        policy = {'schema': 2, 'status': 'review_only', 'rules_revision': RULE_REVISION,
                  'baseline': {'policy_sha256': 'current'},
                  'unlisted_tests': {'execution': 'inherit_baseline'}, 'assignments': [row]}
        with self.assertRaisesRegex(ValueError, 'Pending candidate must preserve'):
            review_policy(policy, {'sha256': 'current'}, {key}, active=active)
        row['nightly'] = 'feature'
        review_policy(policy, {'sha256': 'current'}, {key}, active=active)
        row.update(assignment_source='auto', nightly='basic', rule_id='B-CORE', rule_revision=RULE_REVISION,
                   previous_assignment={'nightly': 'feature', 'assignment_source': 'pending_review'})
        with self.assertRaisesRegex(ValueError, 'Unresolved previous placement'):
            review_policy(policy, {'sha256': 'current'}, {key}, active=active)
        row['execution_disposition'] = 'preserve_baseline_pending_provenance'
        reviewed = review_policy(policy, {'sha256': 'current'}, {key}, active=active)
        report = coverage_report({key}, reviewed, active)
        self.assertEqual(report['candidate'], {'basic': 1})
        self.assertEqual(report['projected_nightly_counts'], {'basic': 1})
        self.assertEqual(report['effective_nightly_counts'], {'feature': 1})
        self.assertEqual(len(report['blocked_provenance_moves']), 1)
        row.update(assignment_source='manual', specified_by='Fixture', scope='Class', reason=None)
        with self.assertRaisesRegex(ValueError, 'Missing source or reason'):
            review_policy(policy, {'sha256': 'current'}, {key}, active=active)



    def test_review_can_resolve_automatic_legacy_provenance(self):
        key = ('app', 'example.CoreTest', '')
        active = {key: {'nightly': 'feature', 'assignment_source': 'pending_review'}}
        row = selector(key) | {'assignment_source': 'auto', 'nightly': 'basic', 'level': 'L3',
                               'reason': 'Core promise.', 'rule_id': 'B-CORE', 'rule_revision': RULE_REVISION,
                               'previous_assignment': {'nightly': 'feature', 'assignment_source': 'pending_review'},
                               'provenance_review': {'assignment_source': 'auto', 'reviewed_by': 'Fixture reviewer',
                                                     'reason': 'Original assignment followed the automatic rule.',
                                                     'evidence': 'https://example.invalid/review/1',
                                                     'baseline_policy_sha256': 'current', 'nightly': 'feature'}}
        policy = {'schema': 2, 'status': 'review_only', 'rules_revision': RULE_REVISION,
                  'baseline': {'policy_sha256': 'current'},
                  'unlisted_tests': {'execution': 'inherit_baseline'}, 'assignments': [row]}
        reviewed = review_policy(policy, {'sha256': 'current'}, {key}, active=active)
        self.assertEqual(coverage_report({key}, reviewed, active)['blocked_provenance_moves'], [])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'Witness.java').write_text('class Witness {}')
            facts = selector(key) | {'boundary': 'product', 'behavior': 'core', 'coverage_relation': 'gap',
                                     'promise': 'Core promise.', 'evidence': [{'path': 'Witness.java', 'line': 1}]}
            result = recommend(root, [facts], {key}, reviewed, active)['recommendations'][0]
            self.assertEqual(result['recommended_stage'], 'basic')
            self.assertEqual(result['assignment_source'], 'auto')
        for field in ('reviewed_by', 'reason', 'evidence', 'baseline_policy_sha256', 'nightly'):
            invalid = copy.deepcopy(policy)
            invalid['assignments'][0]['provenance_review'][field] = ''
            with self.subTest(field=field), self.assertRaises(ValueError):
                review_policy(invalid, {'sha256': 'current'}, {key}, active=active)
        del row['provenance_review']
        with self.assertRaises(ValueError):
            review_policy(policy, {'sha256': 'current'}, {key}, active=active)
        row['execution_disposition'] = 'preserve_baseline_pending_provenance'
        row.update(assignment_source='manual', specified_by='Fixture', scope='Class')
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'Witness.java').write_text('class Witness {}')
            facts = selector(key) | {'boundary': 'product', 'behavior': 'core', 'coverage_relation': 'gap',
                                     'promise': 'Core promise.', 'evidence': [{'path': 'Witness.java', 'line': 1}]}
            result = recommend(root, [facts], {key}, {key: row}, active)['recommendations'][0]
            self.assertEqual(result['disposition'], 'provenance_review_required')
            self.assertEqual(result['effective_stage'], 'feature')
            self.assertEqual(result['previous_candidate']['reason'], 'Core promise.')
        row.pop('previous_assignment')
        with self.assertRaisesRegex(ValueError, 'preservation disposition'):
            review_policy(policy, {'sha256': 'current'}, {key}, active={key: {'nightly': 'feature', 'assignment_source': 'auto'}})

    def test_candidate_argument_is_rejected_by_active_commands(self):
        script = Path(__file__).with_name('test-classification.py')
        for command in ('check', 'inspect'):
            result = subprocess.run([sys.executable, str(script), command, '--candidate', '/missing.json'],
                                    capture_output=True, text=True)
            self.assertEqual(result.returncode, 2)
            self.assertIn('--candidate is only used', result.stderr)


if __name__ == '__main__':
    unittest.main()
