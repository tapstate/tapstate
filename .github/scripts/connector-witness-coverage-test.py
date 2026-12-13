#!/usr/bin/env python3
"""Check that every gated witness is planned or explicitly deferred for Atlas."""

import json
from pathlib import Path
import re
import runpy
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]
GATE_CALL = re.compile(r'\bRealConnectorGate\s*\.\s*require\s*\(')
EXTERNAL_ATLAS = {
    'CloudAtlasObservabilityRecoveryIT', 'RealAtlasSourceHttpIT',
    'RealAtlasToAtlasPipelineIT', 'RealMySqlToAtlasPipelineIT',
}


class ConnectorWitnessCoverageTest(unittest.TestCase):
    def test_selected_dummy_witness_receives_the_published_jar(self):
        with tempfile.TemporaryDirectory() as directory:
            plan_path = Path(directory) / 'plan.json'
            subprocess.run(
                [str(ROOT / '.github/scripts/connector-witnesses.sh'), 'plan',
                 '--root', str(ROOT), '--input-mode', 'upstream', '--output', str(plan_path)],
                check=True, capture_output=True, text=True,
            )
            plan = json.loads(plan_path.read_text())
        self.assertIn('io.tapstate.e2e.RealDummyPipelineIT',
                      {test['class'] for test in plan['expected']})

        workflow = (ROOT / '.github/workflows/real-connectors.yml').read_text()
        job = re.search(r'^  connector-witnesses:\n(.*?)(?=^  [\w-]+:|\Z)',
                        workflow, re.M | re.S).group(1)
        steps = re.split(r'^      - ', job, flags=re.M)[1:]
        execution = next(step for step in steps
                         if re.search(r'^        id: selected-tests$', step, re.M))
        self.assertRegex(execution, r'connector-witnesses\.sh run\b')
        arguments = re.search(r'^          MAVEN_ARGS: (.+)$', execution, re.M).group(1)
        self.assertRegex(
            arguments, r'(?:^|\s)-Dtapstate\.dummy\.jar=\S+',
            'RealDummyPipelineIT is selected, but no -Dtapstate.dummy.jar: '
            'the published Dummy bytes were not supplied; all seven invocations will skip',
        )

    def assert_coverage(self, gated, planned, deferred):
        self.assertLessEqual(deferred, EXTERNAL_ATLAS, 'Only the four external Atlas witnesses may be deferred')
        self.assertLessEqual(deferred, gated, 'Deferred witnesses must still exist in the source inventory')
        self.assertFalse(planned & deferred, 'Deferred witnesses must not be assigned to an active shard')
        missing = sorted(gated - planned - deferred)
        if missing:
            self.fail(f'{len(missing)} gated witnesses have no real-connector shard:\n'
                      + '\n'.join(missing))

    def test_every_gated_witness_is_in_the_connector_plan(self):
        with tempfile.TemporaryDirectory() as directory:
            plan_path = Path(directory) / 'plan.json'
            subprocess.run(
                [str(ROOT / '.github/scripts/connector-witnesses.sh'), 'plan',
                 '--root', str(ROOT), '--output', str(plan_path)],
                check=True, capture_output=True, text=True,
            )
            plan = json.loads(plan_path.read_text())
            planned = {test['class'].rsplit('.', 1)[-1] for test in plan['expected']}
            deferred = {name.rsplit('.', 1)[-1] for name in plan['connector_deferrals']['classes']}

        gated = {source.stem for source in (ROOT / 'e2e/src/test/java').rglob('*IT.java')
                 if GATE_CALL.search(source.read_text())}
        self.assertTrue(gated, 'No real-connector witnesses were discovered')
        self.assert_coverage(gated, planned, deferred)

    def test_feature_plan_requires_review_of_the_entire_current_inventory(self):
        with tempfile.TemporaryDirectory() as directory:
            subprocess.run(
                [str(ROOT / '.github/scripts/connector-witnesses.sh'), 'plan', '--nightly', 'feature',
                 '--root', str(ROOT), '--output', str(Path(directory) / 'plan.json')],
                check=True, capture_output=True, text=True,
            )

    def test_unregistered_feature_witness_is_rejected_and_explicit_provisional_one_is_budgeted(self):
        feature_balance = runpy.run_path(str(ROOT / '.github/scripts/_connector-witnesses.py'))['feature_balance']
        example = dict(module='e2e', kind='it', **{'class': 'example.PublishedExamplesIT'},
                       example='examples/fixture/case.e2e.yml')
        new_test = dict(module='e2e', kind='it', **{'class': 'example.NewFixtureIT'})
        plan = dict(expected=[example, new_test], shards=[{'id': 'shard-1'}])
        config = dict(default_fork_classes=[], durations_seconds={
            'example.PublishedExamplesIT#examples/fixture/case.e2e.yml': 20})
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config_path = root / '.github/connector-feature-test-durations.json'
            config_path.parent.mkdir()
            config_path.write_text(json.dumps(config))
            with self.assertRaisesRegex(ValueError, 'must be reviewed: example.NewFixtureIT'):
                feature_balance(root, plan)
            config['durations_seconds']['example.NewFixtureIT'] = None
            config_path.write_text(json.dumps(config))
            feature_balance(root, plan)
        self.assertEqual(plan['shards'][0]['estimated_seconds'], 200)
        self.assertCountEqual(plan['shards'][0]['tests'], [example, new_test])

    def test_a_new_gated_witness_cannot_disappear_or_claim_the_atlas_exception(self):
        gated = EXTERNAL_ATLAS | {'NewRecoveryIT'}
        with self.assertRaises(AssertionError):
            self.assert_coverage(gated, set(), EXTERNAL_ATLAS)
        with self.assertRaises(AssertionError):
            self.assert_coverage(gated, set(), gated)

    def test_only_explicit_deferrals_are_exempt_and_restoration_is_supported(self):
        gated = EXTERNAL_ATLAS | {'NewRecoveryIT'}
        self.assert_coverage(gated, {'NewRecoveryIT'}, EXTERNAL_ATLAS)
        self.assert_coverage(gated, gated, set())
        with self.assertRaises(AssertionError):
            self.assert_coverage(gated, {'NewRecoveryIT'}, set())
        with self.assertRaises(AssertionError):
            self.assert_coverage(gated, gated, EXTERNAL_ATLAS)
        with self.assertRaises(AssertionError):
            self.assert_coverage({'NewRecoveryIT'}, {'NewRecoveryIT'}, EXTERNAL_ATLAS)


if __name__ == '__main__':
    unittest.main()
