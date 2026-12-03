#!/usr/bin/env python3
"""Exercise report identity and planned-suite boundaries with an isolated archive."""

import importlib.util
from pathlib import Path
import sqlite3
import sys
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
spec = importlib.util.spec_from_file_location('triage_report', HERE / 'nightly-triage-report.py')
report = importlib.util.module_from_spec(spec)
spec.loader.exec_module(report)
REPOSITORY = 'example/project'
SHA = 'a' * 40
REPAIR = 'b' * 40


class ReportTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.db.row_factory = sqlite3.Row
        self.addCleanup(self.db.close)
        self.db.executescript('''
            CREATE TABLE run_attempt(id INTEGER PRIMARY KEY, repository, run, attempt, sha, plan_date,
                event, started_at, completed_at, conclusion);
            CREATE TABLE run_context(attempt_id, workflow, lane, root_run, parent_run, scheduled_root,
                tested_sha, profile, head_sha);
            CREATE TABLE job(id INTEGER PRIMARY KEY, attempt_id, job_key, github_job_id);
            CREATE TABLE report(id INTEGER PRIMARY KEY, job_id, report_key);
            CREATE TABLE test_case(id INTEGER PRIMARY KEY, suite, module, class_name, name,
                parameter_key, execution_mode);
            CREATE TABLE case_result(id INTEGER PRIMARY KEY, report_id, case_id, raw_name, status,
                occurrence, semantic_known);
        ''')
        self.records = {}
        self.target = {'module': 'app', 'class': 'example.ScenarioIT', 'method': 'recovers',
                       'source': 'app/src/test/java/example/ScenarioIT.java', 'binding': 'fixed_fixture',
                       'family': 'reactor', 'execution_mode': 'REAL_PROCESS', 'planned_lane': 'feature'}
        self.source = 'class ScenarioIT { @Test void recovers() {} void other() { RealProcessServer.start(); } }'
        self.source_patch = patch.object(report, 'object_text', return_value=self.source)
        self.source_patch.start()
        self.addCleanup(self.source_patch.stop)
        self.ancestry = patch.object(report, 'includes_repair', return_value=True)
        self.ancestry.start()
        self.addCleanup(self.ancestry.stop)

    def add_run(self, number, lane='legacy', event='schedule', head=SHA, conclusion='success'):
        timestamp = f'2026-12-01T00:00:{number:02d}Z'
        self.db.execute('INSERT INTO run_attempt VALUES(?,?,?,?,?,?,?,?,?,?)',
                        (number, REPOSITORY, str(number), 1, SHA, '2026-12-01', event,
                         timestamp, timestamp, conclusion))
        workflow = '.github/workflows/nightly-test.yml' if lane == 'legacy' else f'.github/workflows/nightly-{lane}-test.yml'
        self.db.execute('INSERT INTO run_context VALUES(?,?,?,?,?,?,?,?,?)',
                        (number, workflow, lane, '2' if lane == 'basic' else None,
                         '2' if lane == 'basic' else None, 1, SHA, 'legacy' if lane == 'legacy' else 'full', head))
        title = f'Full Nightly {lane.title()} Test @ {SHA}'
        if lane == 'basic':
            title += ' | Feature 2/1'
        metadata = {'id': number, 'run_attempt': 1, 'head_sha': head, 'event': event,
                    'head_branch': 'main', 'head_repository': {'id': 7}, 'path': workflow,
                    'status': 'completed', 'conclusion': conclusion, 'display_title': title}
        self.records[(REPOSITORY, str(number), 1)] = {
            'repository': {'id': 7, 'full_name': REPOSITORY, 'default_branch': 'main'}, 'run': metadata}
        return {'run': str(number), 'attempt': 1}

    def add_case(self, number, mode='', status='passed', classname='example.ScenarioIT'):
        self.db.execute('INSERT INTO job VALUES(?,?,?,?)', (number, number, 'reactor-regression-results-app', str(number)))
        self.db.execute('INSERT INTO report VALUES(?,?,?)', (number, number, f'app/TEST-{classname}.xml'))
        self.db.execute('INSERT INTO test_case VALUES(?,?,?,?,?,?,?)',
                        (number, 'junit', 'app', classname, 'recovers', '', mode))
        self.db.execute('INSERT INTO case_result VALUES(?,?,?,?,?,?,?)',
                        (number, number, number, 'recovers', status, 1, 1))

    def acceptance(self, ref):
        return report.read_acceptance(self.db, HERE, REPOSITORY, REPAIR, self.target, ref, self.records)

    def test_file_marker_does_not_prove_the_target_method_mode(self):
        ref = self.add_run(2)
        self.add_case(2)
        result = self.acceptance(ref)
        self.assertEqual('method_passed_execution_mode_unverified', result['status'])
        self.assertFalse(result['cases'][0]['execution_mode_verified'])

    def test_runtime_mode_in_the_invocation_confirms_the_mode(self):
        ref = self.add_run(2)
        self.add_case(2, mode='REAL_PROCESS')
        self.assertEqual('original_passed', self.acceptance(ref)['status'])

    def test_different_runtime_mode_cannot_pass_original_scope(self):
        ref = self.add_run(2)
        self.add_case(2, mode='IN_PROCESS')
        self.assertEqual('method_passed_execution_mode_unverified', self.acceptance(ref)['status'])

    def test_feature_case_uses_feature_when_basic_is_newer(self):
        original = self.add_run(1)
        self.add_run(2, lane='feature')
        self.add_run(3, lane='basic', event='workflow_run', head='c' * 40)
        self.add_case(2, mode='REAL_PROCESS')
        refs = report.planned_references(self.db, HERE, REPOSITORY, REPAIR,
                                         {'selector': self.target, 'original': original}, self.records)
        self.assertEqual([{'run': '2', 'attempt': 1}], refs)
        self.assertEqual('original_passed', self.acceptance(refs[0])['status'])

    def test_basic_can_test_a_different_sha_from_workflow_head(self):
        self.add_run(2, lane='feature')
        ref = self.add_run(3, lane='basic', event='workflow_run', head='c' * 40)
        self.add_case(3, mode='REAL_PROCESS')
        self.target['planned_lane'] = 'basic'
        self.assertEqual('original_passed', self.acceptance(ref)['status'])

    def test_legacy_schedule_needs_actual_workflow_provenance(self):
        ref = self.add_run(2)
        self.add_case(2, mode='REAL_PROCESS')
        self.records[(REPOSITORY, '2', 1)]['run']['path'] = '.github/workflows/unrelated.yml'
        self.assertEqual('not_a_confirmed_planned_attempt', self.acceptance(ref)['status'])
        self.records.clear()
        self.assertEqual('not_a_confirmed_planned_attempt', self.acceptance(ref)['status'])

    def test_metadata_head_mismatch_is_missing_provenance(self):
        ref = self.add_run(2)
        self.add_case(2, mode='REAL_PROCESS')
        self.records[(REPOSITORY, '2', 1)]['run']['head_sha'] = 'd' * 40
        self.assertEqual('not_a_confirmed_planned_attempt', self.acceptance(ref)['status'])

    def test_basic_title_must_identify_the_same_feature_root(self):
        self.add_run(2, lane='feature')
        ref = self.add_run(3, lane='basic', event='workflow_run')
        self.add_case(3, mode='REAL_PROCESS')
        self.target['planned_lane'] = 'basic'
        self.records[(REPOSITORY, '3', 1)]['run']['display_title'] = f'Full Nightly Basic Test @ {SHA} | Feature 99/1'
        self.assertEqual('not_a_confirmed_planned_attempt', self.acceptance(ref)['status'])

    def test_an_older_pass_does_not_hide_the_latest_applicable_failure(self):
        original = self.add_run(1)
        self.add_run(2, lane='feature')
        self.add_case(2, mode='REAL_PROCESS')
        self.add_run(3, lane='feature', conclusion='failure')
        self.add_case(3, mode='REAL_PROCESS', status='failure')
        refs = report.planned_references(self.db, HERE, REPOSITORY, REPAIR,
                                         {'selector': self.target, 'original': original}, self.records)
        self.assertEqual([{'run': '3', 'attempt': 1}], refs)
        self.assertEqual('original_failed', self.acceptance(refs[0])['status'])

    def test_skipped_original_is_not_accepted(self):
        ref = self.add_run(2)
        self.add_case(2, mode='REAL_PROCESS', status='skipped')
        self.assertEqual('original_skipped', self.acceptance(ref)['status'])

    def test_passing_method_in_another_class_does_not_substitute(self):
        ref = self.add_run(2)
        self.add_case(2, mode='REAL_PROCESS', classname='example.OtherIT')
        self.assertEqual('original_invocation_missing', self.acceptance(ref)['status'])

    def test_pending_attribution_is_independent_of_acceptance(self):
        original = self.add_run(1, conclusion='failure')
        self.add_case(1, mode='REAL_PROCESS', status='failure')
        after = self.add_run(2)
        self.add_case(2, mode='REAL_PROCESS')
        result = report.issue_report(self.db, HERE, {
            'repository': REPOSITORY, 'issue': 'issue/1', 'repair_pr': 'pull/2', 'repair_merge_sha': REPAIR,
            'cases': [{'selector': self.target, 'original': original, 'planned_runs': [after], 'findings': []}],
        }, self.records)
        self.assertEqual({'pending_attribution': 1}, result['attribution_summary'])
        self.assertEqual(1, result['planned_originals_passed'])


if __name__ == '__main__':
    unittest.main()
