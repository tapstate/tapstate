#!/usr/bin/env python3
"""Exercise recommendation precedence and legacy coverage with local fixtures."""

from pathlib import Path
import runpy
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


if __name__ == '__main__':
    unittest.main()
