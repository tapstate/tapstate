"""Counterexamples for Nightly test entry and pre-invocation failures."""

import importlib.util
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location('test_entry', Path(__file__).with_name('nightly-test-entry.py'))
entry = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(entry)


class TestEntryTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.plan = self.root / 'plan.json'
        self.plan.write_text(json.dumps({
            'source_sha': 'a' * 40, 'cohort_hash': 'b' * 64,
            'shards': [{'id': 'engine', 'tests': [
                {'module': 'engine', 'kind': 'unit', 'class': 'io.tapstate.Test'}]}],
        }))
        self.checkpoint = self.root / 'checkpoint.json'
        self.environment = patch.dict(os.environ, {'GITHUB_RUN_ID': '31', 'GITHUB_RUN_ATTEMPT': '2'})
        self.environment.start()
        self.addCleanup(self.environment.stop)
        with patch.object(entry.subprocess, 'check_output', return_value='a' * 40):
            entry.prepare(self.root, self.plan, 'engine', self.checkpoint)

    def receipt(self, **overrides):
        marker = self.root / 'target/ci-shards/run-engine.json'
        marker.parent.mkdir(parents=True, exist_ok=True)
        record = {name: value for name, value in json.loads(self.checkpoint.read_text()).items()
                  if name in ('source_sha', 'cohort_hash', 'shard_id', 'run_id', 'run_attempt')}
        record.update(execution='github-actions', reset={'status': 'success'}, status='failure')
        record.update(overrides)
        marker.write_text(json.dumps(record))

    def report(self, content):
        path = self.root / 'engine/target/surefire-reports/TEST-io.tapstate.Test.xml'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)

    def observe(self):
        return entry.observe(self.root, self.plan, 'engine', self.checkpoint)

    def test_wrapper_failure_before_receipt_proves_no_test_entry(self):
        self.assertEqual('not-entered', self.observe())

    def test_maven_started_without_junit_entry_stays_unknown(self):
        self.receipt()
        self.assertEqual('unknown', self.observe())

    def test_real_failed_testcase_proves_entry(self):
        self.receipt()
        self.report('<testsuite><testcase classname="io.tapstate.Test"><failure message="assertion"/></testcase></testsuite>')
        self.assertEqual('entered', self.observe())

    def test_skipped_and_foreign_cases_cannot_prove_selected_entry(self):
        self.receipt()
        for content in (
                '<testsuite><testcase classname="io.tapstate.Test"><skipped/></testcase></testsuite>',
                '<testsuite><testcase classname="io.tapstate.Other"/></testsuite>'):
            with self.subTest(content=content):
                self.report(content)
                self.assertEqual('unknown', self.observe())

    def test_report_without_current_reset_receipt_cannot_prove_entry(self):
        self.receipt(run_attempt=1)
        self.report('<testsuite><testcase classname="io.tapstate.Test"/></testsuite>')
        self.assertEqual('unknown', self.observe())
        self.receipt(reset={'status': 'failure'})
        self.assertEqual('unknown', self.observe())

    def test_preexisting_exact_receipt_and_reports_do_not_prove_entry(self):
        self.receipt()
        self.report('<testsuite><testcase classname="io.tapstate.Test"/></testsuite>')
        with patch.object(entry.subprocess, 'check_output', return_value='a' * 40):
            entry.prepare(self.root, self.plan, 'engine', self.checkpoint)
        self.assertEqual('unknown', self.observe())

    def test_changed_plan_cannot_supply_freshness(self):
        self.receipt()
        data = json.loads(self.plan.read_text())
        data['cohort_hash'] = 'c' * 64
        self.plan.write_text(json.dumps(data))
        with self.assertRaisesRegex(ValueError, 'another invocation'):
            self.observe()


if __name__ == '__main__':
    unittest.main()
