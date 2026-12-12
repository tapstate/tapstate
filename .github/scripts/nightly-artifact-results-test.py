"""Regression cases for retained Nightly results in partial job reruns."""

import importlib.util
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


if __name__ == '__main__':
    unittest.main()
