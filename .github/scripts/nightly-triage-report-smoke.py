#!/usr/bin/env python3
"""Exercise report identity and planned-suite boundaries with an isolated archive."""

import importlib.util
from pathlib import Path
import sqlite3
import subprocess
import sys
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
spec = importlib.util.spec_from_file_location('triage_report', HERE / 'nightly-triage-report.py')
report = importlib.util.module_from_spec(spec)
spec.loader.exec_module(report)
OBJECT_TEXT = report.object_text
INCLUDES_REPAIR = report.includes_repair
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
        self.source_mock = self.source_patch.start()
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
        self.assertEqual('scope_mismatch', self.acceptance(ref)['status'])

    def test_missing_mode_failure_remains_a_method_observation(self):
        ref = self.add_run(2, conclusion='failure')
        self.add_case(2, status='failure')
        self.assertEqual('method_failed_execution_mode_unverified', self.acceptance(ref)['status'])
        self.db.execute("UPDATE test_case SET execution_mode = 'REAL_PROCESS'")
        self.assertEqual('original_failed', self.acceptance(ref)['status'])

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

    def test_managed_dispatch_needs_the_exact_daily_claim(self):
        ref = self.add_run(2, lane='feature', event='workflow_dispatch')
        self.add_case(2, mode='REAL_PROCESS')
        record = self.records[(REPOSITORY, '2', 1)]
        record['run'].update(display_title=f'Full Nightly Feature Test @ {SHA} | Daily 2026-12-01',
                             actor={'login': 'github-actions[bot]'})
        self.assertEqual('not_a_confirmed_planned_attempt', self.acceptance(ref)['status'])
        record['daily_claim'] = {'slot': '2026-12-01', 'run_id': 2, 'head_sha': SHA}
        self.assertEqual('original_passed', self.acceptance(ref)['status'])
        record['run']['actor']['login'] = 'manual'
        self.assertEqual('not_a_confirmed_planned_attempt', self.acceptance(ref)['status'])

    def test_legacy_schedule_needs_actual_workflow_provenance(self):
        ref = self.add_run(2)
        self.add_case(2, mode='REAL_PROCESS')
        self.records[(REPOSITORY, '2', 1)]['run']['path'] = '.github/workflows/unrelated.yml'
        self.assertEqual('not_a_confirmed_planned_attempt', self.acceptance(ref)['status'])
        self.records.clear()
        self.assertEqual('not_a_confirmed_planned_attempt', self.acceptance(ref)['status'])

    def test_combined_batch_does_not_accept_the_other_lanes_invocation(self):
        ref = self.add_run(2, lane='batch', event='workflow_dispatch', head='c' * 40, conclusion='failure')
        slot = '2026-12-01'
        self.db.execute('UPDATE run_context SET workflow=? WHERE attempt_id=2', (report.BATCH_WORKFLOW,))
        self.add_case(2, mode='REAL_PROCESS')
        self.add_case(3, mode='REAL_PROCESS', status='failure')
        self.db.execute("UPDATE job SET job_key='basic/reactor-regression-results-app' WHERE id=2")
        self.db.execute("UPDATE job SET attempt_id=2, job_key='feature/reactor-regression-results-app' WHERE id=3")
        record = self.records[(REPOSITORY, '2', 1)]
        metadata = record['run']
        metadata.update(path=report.BATCH_WORKFLOW, display_title=report.title(slot, 1, 'both', SHA),
                        actor={'login':'github-actions[bot]'})
        record['batch_claim'] = {'slot': slot, 'generation': 1, 'run_id': 2, 'tested_sha': SHA}
        receipt = dict(schema=1, repository=REPOSITORY, workflow=report.BATCH_WORKFLOW,
                       run_id=2, attempt=1, event='workflow_dispatch', daily_slot=slot, generation=1,
                       scope='both', tested_sha=SHA, head_sha='c'*40, profile='full', eligible=True)
        record['batch_sources'] = {lane: dict(receipt, lane=lane) for lane in report.LANES}
        self.assertEqual('original_failed', self.acceptance(ref)['status'])
        self.target['planned_lane'] = 'basic'
        self.assertEqual('original_passed', self.acceptance(ref)['status'])
        record['batch_sources']['basic']['attempt'] = 2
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

    def test_temp_directory_injection_preserves_fixed_invocation_identity(self):
        self.source_mock.return_value = 'class ScenarioIT { @Test void recovers(@TempDir Path directory) {} }'
        ref = self.add_run(2)
        self.add_case(2, mode='REAL_PROCESS')
        self.target['method'] = 'recovers(Path)'
        self.db.execute("UPDATE case_result SET raw_name = 'recovers(Path)'")
        self.db.execute("UPDATE test_case SET name = 'recovers(Path)'")
        self.assertEqual('original_passed', self.acceptance(ref)['status'])
        self.db.execute("UPDATE test_case SET execution_mode = ''")
        self.assertEqual('method_passed_execution_mode_unverified', self.acceptance(ref)['status'])
        self.db.execute("UPDATE test_case SET execution_mode = 'IN_PROCESS'")
        self.assertEqual('scope_mismatch', self.acceptance(ref)['status'])
        self.db.execute("UPDATE test_case SET execution_mode = 'REAL_PROCESS'")
        self.source_mock.return_value = 'class ScenarioIT { @Test void recovers(Path value) {} }'
        self.assertEqual('scope_mismatch', self.acceptance(ref)['status'])

    def test_static_fixture_association_does_not_prove_execution(self):
        self.target['fixture_markers'] = ['OriginalFixture']
        ref = self.add_run(2)
        self.add_case(2, mode='REAL_PROCESS')
        for setup in ('@Test void recovers() { boolean started = false && OriginalFixture.start(); new ReplacementFixture(); }',
                      '@Test void recovers() { boolean started = true && OriginalFixture.start(); }',
                      '@Test void recovers() { new OriginalFixture(); }',
                      '@Test void recovers() { prepare(); } void prepare() { new OriginalFixture(); }',
                      '@BeforeEach void prepare() { new OriginalFixture(); } @Test void recovers() {}'):
            with self.subTest(setup=setup):
                self.source_mock.return_value = 'class ScenarioIT { ' + setup + ' }'
                result = self.acceptance(ref)
                self.assertEqual('method_passed_identity_unverified', result['status'])
                self.assertTrue(result['cases'][0]['execution_mode_verified'])
                self.assertEqual(['fixture_execution_unverified'], result['identity_evidence_gaps'])
        self.db.execute("UPDATE case_result SET status = 'failure'")
        result = self.acceptance(ref)
        self.assertEqual('method_failed_identity_unverified', result['status'])
        self.assertTrue(result['cases'][0]['execution_mode_verified'])
        self.target.pop('fixture_markers')
        self.assertEqual('original_failed', self.acceptance(ref)['status'])

    def test_unverified_fixture_keeps_method_observation_separate_from_attribution(self):
        self.target['fixture_markers'] = ['OriginalFixture']
        self.source_mock.return_value = ('class ScenarioIT { @Test void recovers() { new ReplacementFixture(); } '
                                         'void other() { new OriginalFixture(); } }')
        original = self.add_run(1, conclusion='failure')
        self.add_case(1, mode='REAL_PROCESS', status='failure')
        after = self.add_run(2, conclusion='failure')
        self.add_case(2, mode='REAL_PROCESS')
        result = report.issue_report(self.db, HERE, {
            'repository': REPOSITORY, 'issue': 'issue/1', 'repair_pr': 'pull/2', 'repair_merge_sha': REPAIR,
            'cases': [{'selector': self.target, 'original': original, 'planned_runs': [after],
                       'findings': [{'kind': 'product_contract_violation', 'confidence': 'confirmed',
                                     'evidence': ['issue/1']}]}],
        }, self.records)
        self.assertEqual(1, result['planned_methods_passed'])
        self.assertEqual(0, result['planned_originals_passed'])
        self.assertEqual({'product': 1}, result['attribution_summary'])

    def test_enum_order_belongs_to_the_imported_provider(self):
        self.target.update(binding='tiers_enum', enum_source='app/src/test/java/oldfixture/Tiers.java')
        ref = self.add_run(2)
        self.add_case(2)
        self.db.execute("UPDATE case_result SET raw_name = 'recovers[2]'")
        self.db.execute("UPDATE test_case SET name = 'recovers[2]'")
        for imported, expected in [('oldfixture.Tiers', 'original_passed'),
                                   ('newfixture.Tiers', 'method_passed_identity_unverified'),
                                   ('newfixture.*', 'method_passed_identity_unverified')]:
            with self.subTest(imported=imported):
                self.source_mock.side_effect = lambda repo, sha, path: (
                    'package oldfixture; enum Tiers { IN_PROCESS(InProcessServer::start), REAL_PROCESS(RealProcessServer::start); }'
                    if path == 'app/src/test/java/oldfixture/Tiers.java' else
                    'package example; import ' + imported + '; class ScenarioIT { '
                    '@ParameterizedTest @EnumSource(Tiers.class) void recovers(Tiers tier) {} }')
                self.assertEqual(expected, self.acceptance(ref)['status'])
        self.target['enum_source'] = 'other/src/test/java/oldfixture/Tiers.java'
        self.source_mock.side_effect = lambda repo, sha, path: (
            'package oldfixture; enum Tiers { IN_PROCESS(InProcessServer::start), REAL_PROCESS(RealProcessServer::start); }'
            if path == self.target['enum_source'] else
            'package example; import oldfixture.Tiers; class ScenarioIT { '
            '@ParameterizedTest @EnumSource(Tiers.class) void recovers(Tiers tier) {} }')
        self.assertEqual('method_passed_identity_unverified', self.acceptance(ref)['status'])

    def test_verified_enum_mode_does_not_supply_fixture_execution(self):
        self.target.update(binding='tiers_enum', enum_source='app/src/test/java/Tiers.java')
        self.source_mock.side_effect = lambda repo, sha, path: (
            'enum Tiers { IN_PROCESS(InProcessServer::start), REAL_PROCESS(RealProcessServer::start); }'
            if path == self.target['enum_source'] else
            'class ScenarioIT { @ParameterizedTest @EnumSource(Tiers.class) '
            'void recovers(Tiers tier) { new OriginalFixture(); } }')
        ref = self.add_run(2)
        self.add_case(2)
        self.db.execute("UPDATE case_result SET raw_name = 'recovers[2]'")
        self.db.execute("UPDATE test_case SET name = 'recovers[2]'")
        self.assertEqual('original_passed', self.acceptance(ref)['status'])
        self.target['fixture_markers'] = ['OriginalFixture']
        result = self.acceptance(ref)
        self.assertEqual('method_passed_identity_unverified', result['status'])
        self.assertTrue(result['cases'][0]['execution_mode_verified'])
        self.assertEqual(['fixture_execution_unverified'], result['identity_evidence_gaps'])

    def test_published_mode_marker_does_not_supply_fixture_execution(self):
        self.target.update(binding='published_markers', parameter_key='example:orders')
        ref = self.add_run(2)
        self.add_case(2, mode='REAL_PROCESS')
        self.db.execute("UPDATE test_case SET parameter_key = 'example:orders'")
        self.assertEqual('original_passed', self.acceptance(ref)['status'])
        self.target['fixture_markers'] = ['OriginalFixture']
        result = self.acceptance(ref)
        self.assertEqual('method_passed_identity_unverified', result['status'])
        self.assertTrue(result['cases'][0]['execution_mode_verified'])

    def test_inherited_provider_resolution_is_unknown(self):
        self.target.update(binding='tiers_enum', enum_source='app/src/test/java/oldfixture/Tiers.java')
        ref = self.add_run(2)
        self.add_case(2)
        self.db.execute("UPDATE case_result SET raw_name = 'recovers[2]'")
        self.db.execute("UPDATE test_case SET name = 'recovers[2]'")
        for inheritance in ('extends Base', 'implements Base'):
            with self.subTest(inheritance=inheritance):
                self.source_mock.side_effect = lambda repo, sha, path: (
                    'package oldfixture; enum Tiers { IN_PROCESS(InProcessServer::start), REAL_PROCESS(RealProcessServer::start); }'
                    if path == self.target['enum_source'] else
                    'package example; import oldfixture.Tiers; class ScenarioIT ' + inheritance + ' { '
                    '@ParameterizedTest @EnumSource(Tiers.class) void recovers(Tiers tier) {} }')
                self.assertEqual('method_passed_identity_unverified', self.acceptance(ref)['status'])

    def test_git_timeouts_are_unknown_evidence(self):
        with patch.object(report.subprocess, 'run', side_effect=subprocess.TimeoutExpired('git', 30)):
            self.assertIsNone(OBJECT_TEXT(HERE, SHA, 'app/Test.java'))
            self.assertIsNone(INCLUDES_REPAIR(HERE, REPAIR, SHA))
        ref = self.add_run(2)
        self.add_case(2, mode='REAL_PROCESS')
        self.source_mock.return_value = None
        result = self.acceptance(ref)
        self.assertEqual('identity_evidence_unavailable', result['status'])
        self.assertEqual(['source_evidence_unavailable'], result['identity_evidence_gaps'])

    def test_missing_default_branch_does_not_confirm_a_plan(self):
        ref = self.add_run(2)
        self.add_case(2, mode='REAL_PROCESS')
        record = self.records[(REPOSITORY, '2', 1)]
        record['repository'].pop('default_branch')
        record['run'].pop('head_branch')
        self.assertEqual('not_a_confirmed_planned_attempt', self.acceptance(ref)['status'])

    def test_conflicting_mode_does_not_establish_original_failure(self):
        original = self.add_run(1, conclusion='failure')
        self.add_case(1, mode='IN_PROCESS', status='failure')
        result = report.read_original(self.db, HERE, REPOSITORY,
                                      {'original': original, 'selector': self.target})
        self.assertEqual('missing_or_ambiguous_failure', result['status'])

    def test_only_the_active_target_class_provider_binds_enum_order(self):
        self.target.update(binding='tiers_enum', enum_source='app/src/test/java/Tiers.java')
        ref = self.add_run(2)
        self.add_case(2)
        self.db.execute("UPDATE case_result SET raw_name = 'recovers[2]'")
        self.db.execute("UPDATE test_case SET name = 'recovers[2]'")
        old = '@ParameterizedTest @EnumSource(Tiers.class) void recovers(Tiers tier) {}'
        current = '@ParameterizedTest @MethodSource("tiers") void recovers(Tiers tier) {}'
        variants = ('class ScenarioIT { /* ' + old + ' */ ' + current + ' }',
                    'class ScenarioIT { String stale = "' + old + '"; ' + current + ' }',
                    'class OtherIT { ' + old + ' } class ScenarioIT { ' + current + ' }',
                    'class ScenarioIT { class Nested { ' + old + ' } ' + current + ' }',
                    'class ScenarioIT { @ValueSource(strings={"first"}) ' + old + ' }',
                    'class ScenarioIT { @MethodSource("tiers") ' + old + ' }',
                    'class ScenarioIT { @CustomCases ' + old + ' }')
        for source in variants:
            with self.subTest(source=source):
                self.source_mock.side_effect = lambda repo, sha, path: (
                    'enum Tiers { IN_PROCESS(InProcessServer::start), REAL_PROCESS(RealProcessServer::start); }'
                    if path == 'app/src/test/java/Tiers.java' else source)
                self.assertEqual('scope_mismatch', self.acceptance(ref)['status'])

    def test_original_missing_module_requires_substantiated_job_pins(self):
        ref = self.add_run(1, conclusion='failure')
        self.add_case(1, mode='REAL_PROCESS', status='failure')
        self.db.execute("UPDATE test_case SET module = ''")
        ref.update(job_id='1', report_key='app/TEST-example.ScenarioIT.xml')
        case = {'original': ref, 'selector': self.target}
        self.assertEqual('missing_or_ambiguous_failure', report.read_original(
            self.db, HERE, REPOSITORY, case)['status'])
        ref['job_binding_evidence'] = {'url': 'https://github.com/wrong/repo/actions/runs/1/job/1',
                                     'basis': 'Pinned report', 'module': 'app', 'report_key': ref['report_key']}
        self.assertEqual('missing_or_ambiguous_failure', report.read_original(
            self.db, HERE, REPOSITORY, case)['status'])
        ref['job_binding_evidence']['url'] = f'https://github.com/{REPOSITORY}/actions/runs/1/job/1'
        self.assertEqual('observed_failure', report.read_original(self.db, HERE, REPOSITORY, case)['status'])

    def test_explicit_plan_must_follow_the_original(self):
        original = self.add_run(3, conclusion='failure')
        self.add_case(3, mode='REAL_PROCESS', status='failure')
        before = self.add_run(2)
        self.add_case(2, mode='REAL_PROCESS')
        result = report.issue_report(self.db, HERE, {
            'repository': REPOSITORY, 'issue': 'issue/1', 'repair_pr': 'pull/2', 'repair_merge_sha': REPAIR,
            'cases': [{'selector': self.target, 'original': original, 'planned_runs': [before]}],
        }, self.records)
        self.assertEqual(0, result['planned_originals_passed'])
        self.assertEqual('planned_attempt_not_after_original', result['cases'][0]['planned_acceptance'][0]['status'])
        result = report.issue_report(self.db, HERE, {
            'repository': REPOSITORY, 'issue': 'issue/1', 'repair_pr': 'pull/2', 'repair_merge_sha': REPAIR,
            'cases': [{'selector': self.target, 'original': original,
                       'planned_runs': [{'run': '99', 'attempt': 1}]}],
        }, self.records)
        self.assertEqual('missing_archive', result['cases'][0]['planned_acceptance'][0]['status'])

    def test_method_pass_count_does_not_drop_when_mode_evidence_improves(self):
        original = self.add_run(1, conclusion='failure')
        after = self.add_run(2)
        self.add_case(2, mode='REAL_PROCESS')
        result = report.issue_report(self.db, HERE, {
            'repository': REPOSITORY, 'issue': 'issue/1', 'repair_pr': 'pull/2', 'repair_merge_sha': REPAIR,
            'cases': [{'selector': self.target, 'original': original, 'planned_runs': [after]}],
        }, self.records)
        self.assertEqual(0, result['planned_originals_passed'])
        self.assertEqual(1, result['planned_methods_passed'])

    def test_temp_directory_injection_preserves_enum_invocation_identity(self):
        self.source_mock.side_effect = lambda repo, sha, path: (
            'enum Tiers { IN_PROCESS(InProcessServer::start), REAL_PROCESS(RealProcessServer::start); }'
            if path == 'app/src/test/java/Tiers.java' else
            'class ScenarioIT { @ParameterizedTest @EnumSource(Tiers.class) '
            'void recovers(Tiers tier, @TempDir Path temporary) {} }')
        self.target.update(binding='tiers_enum', enum_source='app/src/test/java/Tiers.java')
        ref = self.add_run(2)
        self.add_case(2, mode='REAL_PROCESS')
        self.db.execute("UPDATE case_result SET raw_name = 'recovers(Tiers, Path)[2]'")
        self.db.execute("UPDATE test_case SET name = 'recovers(Tiers, Path)[2]'")
        self.target['method'] = 'recovers(Tiers, Path)'
        self.assertEqual('original_passed', self.acceptance(ref)['status'])
        original_source = self.source_mock.side_effect
        for provider in ('@EnumSource( value = Tiers.class )', '@EnumSource ( Tiers . class )'):
            with self.subTest(provider=provider):
                self.source_mock.side_effect = lambda repo, sha, path: original_source(repo, sha, path).replace(
                    '@EnumSource(Tiers.class)', provider)
                self.assertEqual('original_passed', self.acceptance(ref)['status'])
        self.source_mock.side_effect = original_source
        self.db.execute("UPDATE case_result SET raw_name = 'recovers(Tiers, Path)[1]'")
        self.assertEqual('scope_mismatch', self.acceptance(ref)['status'])
        self.db.execute("UPDATE case_result SET raw_name = 'recovers(Tiers, Path)[2]'")
        self.db.execute("UPDATE test_case SET execution_mode = 'IN_PROCESS'")
        self.assertEqual('scope_mismatch', self.acceptance(ref)['status'])
        self.db.execute("UPDATE test_case SET execution_mode = 'REAL_PROCESS'")
        for provider in ('@EnumSource(value=Tiers.class, names={"REAL_PROCESS"})',
                         '@EnumSource(value=Tiers.class, mode=EnumSource.Mode.EXCLUDE, names={"IN_PROCESS"})',
                         '@EnumSource(value=Tiers.class, from="REAL_PROCESS")',
                         '@EnumSource(value=Tiers.class, to="REAL_PROCESS")',
                         '@MethodSource("tiers")'):
            with self.subTest(provider=provider):
                self.source_mock.side_effect = lambda repo, sha, path: original_source(repo, sha, path).replace(
                    '@EnumSource(Tiers.class)', provider)
                self.assertEqual('scope_mismatch', self.acceptance(ref)['status'])
        self.source_mock.side_effect = lambda repo, sha, path: original_source(repo, sha, path).replace(
            '@TempDir Path temporary', 'String suppliedValue')
        self.assertEqual('scope_mismatch', self.acceptance(ref)['status'])


if __name__ == '__main__':
    unittest.main()
