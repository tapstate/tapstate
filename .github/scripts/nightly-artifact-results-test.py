"""Regression cases for retained Nightly results in partial job reruns."""

import importlib.util
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import tempfile
import shutil
import unittest

SPEC = importlib.util.spec_from_file_location(
    'retained_artifacts', Path(__file__).with_name('nightly-artifact-results.py'))
artifacts = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(artifacts)


class RetainedArtifactsTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name) / 'archives'
        self.root.mkdir()
        self.output = self.root.parent / 'selected'
        self.plan = {'shards': [{'id': 'first'}, {'id': 'second'}]}

    def archive(self, name, shard, contents, producer=1):
        directory = self.root / name / shard
        directory.mkdir(parents=True)
        (directory / 'manifest.json').write_text(json.dumps(
            {'test_value': contents, 'provenance': {'run_attempt': producer}}))

    def contents(self, manifest):
        return json.loads(manifest.read_text())['test_value']

    def collect(self, lane='feature', family='connector', attempt=2):
        artifacts.collect(self.root, self.output, self.plan, lane, family, attempt)

    def test_partial_rerun_keeps_successful_first_attempt_and_newer_retried_shard(self):
        self.archive('feature-1-connector-results-first', 'first', 'retained-first')
        self.archive('feature-1-connector-results-second', 'second', 'old-second')
        self.archive('feature-2-connector-results-second', 'second', 'retry-second', producer=2)
        self.collect()
        self.assertEqual('retained-first', self.contents(self.output / 'first/manifest.json'))
        self.assertEqual('retry-second', self.contents(self.output / 'second/manifest.json'))
        self.assertEqual('old-second', self.contents(
            self.root / 'feature-1-connector-results-second/second/manifest.json'))

    def test_feature_connector_relabels_neither_an_older_nor_a_malformed_producer(self):
        self.archive('feature-1-connector-results-first', 'first', 'first')
        self.archive('feature-1-connector-results-second', 'second', 'old-second')
        for producer in (1, '2', True, None, 3):
            with self.subTest(producer=producer):
                name = 'feature-2-connector-results-second'
                self.archive(name, 'second', 'mismatched-producer', producer=producer)
                with self.assertRaisesRegex(ValueError, 'name and producing attempt disagree'):
                    self.collect()
                self.assertFalse(self.output.exists())
                shutil.rmtree(self.root / name)

    def test_foreign_lane_and_future_producer_cannot_supply_a_missing_shard(self):
        self.archive('feature-1-connector-results-first', 'first', 'first')
        for name in ('basic-2-connector-results-second', 'feature-3-connector-results-second'):
            with self.subTest(name=name):
                self.archive(name, 'second', 'wrong')
                with self.assertRaises(ValueError):
                    self.collect()
                self.assertFalse(self.output.exists())
                shutil.rmtree(self.root / name)

    def test_missing_or_relabelled_payload_fails_before_copying(self):
        self.archive('feature-1-connector-results-first', 'second', 'wrong-payload')
        with self.assertRaises(ValueError):
            self.collect()
        self.assertFalse(self.output.exists())

    def test_reactor_and_legacy_unscoped_artifacts_retain_their_existing_identity(self):
        self.archive('reactor-regression-results-first', 'first', 'first')
        self.archive('reactor-regression-results-second', 'second', 'second')
        self.collect(lane='', family='reactor-regression')
        self.assertEqual({'first', 'second'}, {path.name for path in self.output.iterdir()})

    def test_failure_only_inventory_reports_every_shard_and_keeps_both_lanes_red(self):
        plan = {'shards': [{'id': f'shard-{n}'} for n in range(1, 11)]}
        for lane in ('basic', 'feature'):
            with self.subTest(lane=lane):
                inventory = [
                    {'name': f'{lane}-1-connector-failure-shard-{n}', 'id': n, 'expired': False}
                    for n in range(1, 11)
                ]
                report = self.root.parent / f'{lane}.md'
                with redirect_stdout(StringIO()), self.assertRaisesRegex(ValueError, 'missing for:'):
                    artifacts.collect(self.root, self.output, plan, lane, 'connector', 1,
                                      inventory=inventory, summary=report)
                self.assertFalse(self.output.exists())
                for n in range(1, 11):
                    self.assertIn(f'| shard-{n} | 1 | Failed (failure evidence) | {n} |', report.read_text())

    def test_scoped_inventory_reports_a_missing_shard_then_admits_a_real_retry(self):
        retained = 'feature-1-connector-results-first'
        retry = 'feature-2-connector-results-second'
        self.archive(retained, 'first', 'first-attempt')
        inventory = [{'name': retained, 'id': 4, 'expired': False}]
        with redirect_stdout(StringIO()) as report, self.assertRaisesRegex(ValueError, 'missing for: second'):
            artifacts.collect(self.root, self.output, self.plan, 'feature', 'connector', 1, inventory=inventory)
        self.assertIn('| first | 1 | Result retained | 4 |', report.getvalue())
        self.assertIn('| second | - | Missing | - |', report.getvalue())
        self.assertFalse(self.output.exists())

        self.archive(retry, 'second', 'second-attempt', producer=2)
        inventory.append({'name': retry, 'id': 5, 'expired': False})
        with redirect_stdout(StringIO()) as report:
            artifacts.collect(self.root, self.output, self.plan, 'feature', 'connector', 2, inventory=inventory)
        self.assertIn('| first | 1 | Result retained | 4 |', report.getvalue())
        self.assertIn('| second | 2 | Result retained | 5 |', report.getvalue())
        self.assertEqual('first-attempt', self.contents(self.output / 'first/manifest.json'))
        self.assertEqual('second-attempt', self.contents(self.output / 'second/manifest.json'))

    def test_later_failure_expiry_or_missing_download_cannot_reuse_a_stale_result(self):
        names = ['feature-1-connector-results-first', 'feature-1-connector-results-second']
        self.archive(names[0], 'first', 'old-first')
        self.archive(names[1], 'second', 'old-second')
        inventory = [{'name': name, 'id': index, 'expired': False} for index, name in enumerate(names, 1)]
        for kind, expired, status in (
                ('failure', False, 'Failed (failure evidence)'),
                ('results', True, 'Missing (expired artifact)'),
                ('results', False, 'Missing (result was not downloaded)')):
            with self.subTest(kind=kind, expired=expired):
                latest = {'name': f'feature-2-connector-{kind}-second', 'id': 3, 'expired': expired}
                with redirect_stdout(StringIO()) as report, self.assertRaisesRegex(ValueError, 'missing for: second'):
                    artifacts.collect(self.root, self.output, self.plan, 'feature', 'connector', 2,
                                      inventory=[*inventory, latest])
                self.assertIn(f'| second | 2 | {status} | 3 |', report.getvalue())
                self.assertFalse(self.output.exists())

    def test_scoped_all_green_keeps_the_downloaded_payload_for_each_shard(self):
        inventory = []
        for index, shard in enumerate(('first', 'second'), 1):
            name = f'basic-1-connector-results-{shard}'
            self.archive(name, shard, shard)
            inventory.append({'name': name, 'id': index, 'expired': False})
        with redirect_stdout(StringIO()) as report:
            artifacts.collect(self.root, self.output, self.plan, 'basic', 'connector', 1, inventory=inventory)
        self.assertEqual(2, report.getvalue().count('| 1 | Result retained |'))
        for shard in ('first', 'second'):
            self.assertEqual(shard, self.contents(self.output / shard / 'manifest.json'))

    def test_scoped_reconciliation_rejects_invalid_root_scope_and_download(self):
        for name in ('basic-1-connector-failure-first', 'feature-2-connector-failure-first',
                     'feature-1-connector-failure-unknown'):
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, 'Nightly (scope|plan)'):
                artifacts.collect(self.root, self.output, self.plan, 'feature', 'connector', 1,
                                  inventory=[{'name': name, 'id': 1, 'expired': False}])
        for root in (self.root / 'absent', self.root / 'file', self.root / 'symlink'):
            if root.name == 'file':
                root.touch()
            if root.name == 'symlink':
                root.symlink_to(self.root)
            with self.subTest(root=root), self.assertRaisesRegex(ValueError, 'Invalid retained artifact root'):
                artifacts.collect(root, self.output, self.plan, 'feature', 'connector', 1, inventory=[])
        (self.root / 'file').unlink()
        (self.root / 'symlink').unlink()
        name = 'feature-1-connector-results-first'
        self.archive(name, 'first', 'expired')
        with self.assertRaisesRegex(ValueError, 'Unexpected downloaded connector artifacts'):
            artifacts.collect(self.root, self.output, self.plan, 'feature', 'connector', 1,
                              inventory=[{'name': name, 'id': 1, 'expired': True}])
        self.assertFalse(self.output.exists())


if __name__ == '__main__':
    unittest.main()
