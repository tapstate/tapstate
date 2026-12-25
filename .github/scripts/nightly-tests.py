"""Behavioral controls for classification, daily lineage and release admission."""
import copy
from datetime import datetime, timedelta, timezone
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
import xml.etree.ElementTree as ET
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import nightly_chain as chain


def module(name, filename):
    spec = importlib.util.spec_from_file_location(name, HERE / filename)
    value = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(value)
    return value


policy = module('classification', '_test-classification.py')
shards = module('shards', '_ci-shards.py')
release = module('release_gate', 'release-nightly.py')
source = module('nightly_source', 'nightly-source.py')
dispatcher = module('nightly_dispatch', 'nightly-dispatch.py')
batch_control = module('nightly_batch_control', 'nightly_batch_control.py')


class ClassificationTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        (self.root / '.github').mkdir()
        self.tests = [dict(module='app', kind=kind, **{'class': cls}) for kind, cls in
                      [('unit', 'example.LocalTest'), ('it', 'example.NormalIT'), ('it', 'example.FaultIT')]]
        self.data = {'schema': 1, 'rules_revision': 'test', 'assignments': [
            dict(module='app', **{'class': 'example.NormalIT'}, nightly='basic', reason='Classical business path'),
            dict(module='app', **{'class': 'example.FaultIT'}, nightly='feature', reason='Injected fault isolation')]}
        self.save()

    def save(self):
        (self.root / policy.POLICY).write_text(json.dumps(self.data))

    def select(self, lane):
        return policy.select(self.root, self.tests, lane, self.tests)[0]

    def test_partition_is_complete_and_explicit_override_wins(self):
        basic, feature = self.select('basic'), self.select('feature')
        self.assertEqual({t['class'] for t in basic}, {'example.LocalTest', 'example.NormalIT'})
        self.assertEqual({t['class'] for t in feature}, {'example.FaultIT'})
        self.assertEqual(len(basic) + len(feature), len(self.tests))
        self.data['assignments'][0]['nightly'] = 'feature'
        self.save()
        self.assertEqual([t['class'] for t in self.select('basic')], ['example.LocalTest'])

    def test_unclassified_is_not_silently_feature(self):
        self.data['assignments'].pop()
        self.save()
        with self.assertRaisesRegex(ValueError, 'Unclassified test'):
            self.select('feature')

    def test_stale_duplicate_and_invalid_classifications_are_rejected(self):
        for alter in ('stale', 'duplicate', 'invalid'):
            original = copy.deepcopy(self.data)
            if alter == 'stale':
                self.data['assignments'][0]['class'] = 'example.GhostIT'
            elif alter == 'duplicate':
                self.data['assignments'].append(self.data['assignments'][0])
            else:
                self.data['assignments'][0]['nightly'] = 'unknown'
            self.save()
            with self.assertRaises(ValueError):
                self.select('basic')
            self.data = original

    def test_examples_partition_without_splitting_tiers_or_parameters(self):
        cls = dict(module='e2e', kind='it', **{'class': 'example.PublishedExamplesIT'})
        self.tests.append(cls)
        for name, lane in [('copy', 'basic'), ('fault', 'feature')]:
            relative = f'examples/{name}/spec.e2e.yml'
            path = self.root / 'e2e' / relative
            path.parent.mkdir(parents=True)
            path.write_text('name: fixture\n')
            self.data['assignments'].append(dict(module='e2e', **{'class': cls['class']},
                                                 example=relative, nightly=lane, reason=name))
        self.save()
        self.assertEqual([t['example'] for t in self.select('basic') if 'example' in t],
                         ['examples/copy/spec.e2e.yml'])
        self.assertEqual([t['example'] for t in self.select('feature') if 'example' in t],
                         ['examples/fault/spec.e2e.yml'])
        self.data['assignments'].append(dict(module='e2e', **{'class': cls['class']},
                                             nightly='basic', reason='Conflicting whole class'))
        self.save()
        with self.assertRaisesRegex(ValueError, 'conflicts'):
            self.select('basic')


    def test_example_assignment_alias_cannot_bypass_the_canonical_key(self):
        relative = 'examples/copy/spec.e2e.yml'
        path = self.root / 'e2e' / relative
        path.parent.mkdir(parents=True)
        path.write_text('name: copy\n')
        cls = {'module': 'e2e', 'kind': 'it', 'class': 'example.PublishedExamplesIT'}
        self.tests.append(cls)
        row = {'module': 'e2e', 'class': cls['class'], 'example': relative,
               'nightly': 'basic', 'reason': 'Copy reaches the target'}
        for alias in ('examples/copy/./spec.e2e.yml', 'examples//copy/spec.e2e.yml'):
            with self.subTest(alias=alias):
                self.data['assignments'][2:] = [row, dict(row, example=alias, nightly='feature')]
                self.save()
                with self.assertRaisesRegex(ValueError, 'invalid classified example'):
                    self.select('basic')

    def test_inspect_reports_the_files_found_by_discovery(self):
        (self.root / 'pom.xml').write_text('<project><modules><module>e2e</module></modules></project>')
        e2e = self.root / 'e2e'
        (e2e / 'src/test/java').mkdir(parents=True)
        (e2e / 'pom.xml').write_text(
            '<project><build><plugins><plugin><artifactId>maven-failsafe-plugin</artifactId>'
            '<executions><execution><goals><goal>integration-test</goal></goals></execution></executions>'
            '</plugin></plugins></build></project>')
        for name in ('NewCaseIT', 'PublishedExamplesIT'):
            (e2e / f'src/test/java/{name}.java').write_text(f'package io.tapstate.e2e;\nclass {name} {{}}\n')
        (e2e / 'examples/copy').mkdir(parents=True)
        (e2e / 'examples/copy/spec.e2e.yml').write_text('name: copy\n')
        self.data['assignments'] = []
        self.save()
        result = subprocess.check_output([sys.executable, str(HERE / 'test-classification.py'),
                                          'inspect', '--root', str(self.root)], text=True)
        self.assertEqual({row['class']: row['source'] for row in json.loads(result)['unconfigured']},
                         {'io.tapstate.e2e.NewCaseIT': 'e2e/src/test/java/NewCaseIT.java',
                          'io.tapstate.e2e.PublishedExamplesIT': 'e2e/examples/copy/spec.e2e.yml'})


class NightlyAdmissionTest(unittest.TestCase):
    def setUp(self):
        self.test = dict(module='e2e', kind='it', **{'class':'example.PublishedExamplesIT'},
                         example='examples/normal/spec.e2e.yml')

    def cases(self):
        rows=[]
        for tier in ('IN_PROCESS','REAL_PROCESS'):
            row=ET.Element('testcase', name=tier)
            ET.SubElement(row,'system-out').text='tapstate.published-case='+self.test['example']+' on '+tier
            rows.append(row)
        return rows

    def test_selected_examples_require_exact_tiers_without_missing_or_extra(self):
        rows=self.cases()
        shards.validate_nightly_reports([self.test], rows)
        for altered in (rows[:1],rows+rows[:1]):
            with self.assertRaises(ValueError):
                shards.validate_nightly_reports([self.test],altered)

    def test_existing_conditional_skips_and_zero_case_reports_are_preserved(self):
        rows=self.cases()
        for case in rows:
            ET.SubElement(case,'skipped',message='existing optional connector context')
        shards.validate_nightly_reports([self.test],rows)
        all_skipped=ET.Element('testcase',name='class condition')
        ET.SubElement(all_skipped,'skipped',message='existing opt-in property is unset')
        shards.validate_nightly_reports([self.test],[all_skipped])
        shards.validate_nightly_reports([self.test],[])
        ordinary=dict(module='app',kind='it',**{'class':'example.OptionalIT'})
        shards.validate_nightly_reports([ordinary],[all_skipped])
        shards.validate_nightly_reports([ordinary],[])
        rows=self.cases()
        rows[1].remove(rows[1].find('system-out'))
        with self.assertRaisesRegex(ValueError,'needs one identity'):
            shards.validate_nightly_reports([self.test],rows)

    def test_partition_keeps_original_fixture_profiles_and_class_ownership(self):
        unit = dict(module='app',kind='unit',**{'class':'example.HostITTest'})
        integration = dict(unit,kind='it')
        engine = dict(module='runtime/engine',kind='unit',**{'class':'example.EngineTest'})
        cloud = dict(module='e2e',kind='it',requires_cloud_release_inputs=True,**{'class':'example.CloudIT'})
        original = [('e2e-1',[self.test],1),('app-1',[unit,integration],2),
                    ('engine',[engine],1),('rest',[cloud],1)]
        for selected in ([self.test,unit,integration,cloud],[engine]):
            groups=shards.nightly_groups(selected,original,{},1)
            owners={shards.key(t):name for name,rows,_ in groups for t in rows}
            self.assertEqual(set(owners),{shards.key(t) for t in selected})
            for name,rows,_ in groups:
                profile=shards.reactor_input_profile(name,next(r for n,r,_ in original if n==name))
                for test in rows:
                    source=next((n,r) for n,r,_ in original if shards.class_key(test) in {shards.class_key(t) for t in r})
                    self.assertEqual(profile,shards.reactor_input_profile(*source))
            if unit in selected:
                self.assertEqual(owners[shards.key(unit)],owners[shards.key(integration)])
        self.assertEqual(shards.reactor_input_profile('rest',[cloud]),dict(
            prepare_e2e_inputs=False,prepare_app_inputs=False,prepare_cloud_inputs=True))
        self.assertEqual(shards.reactor_input_profile('engine',[engine]),dict(
            prepare_e2e_inputs=False,prepare_app_inputs=False,prepare_cloud_inputs=False))

    def test_input_drift_and_split_app_class_are_rejected_independently(self):
        unit=dict(module='app',kind='unit',**{'class':'example.HostITTest'})
        integration=dict(unit,kind='it')
        other=dict(module='app',kind='unit',**{'class':'example.OtherTest'})
        original=[('app-1',[unit,integration],2),('app-2',[other],1)]
        profile=shards.reactor_input_profile('app-1',[unit,integration])
        valid=dict(layout={},shards=[dict(id='app-1',tests=[unit,integration],input_profile=profile)])
        with patch.object(shards,'default_groups',return_value=original):
            shards.validate_nightly_profiles(valid,[unit,integration,other])
            bad=copy.deepcopy(valid)
            bad['shards'][0]['input_profile']['prepare_e2e_inputs']=True
            with self.assertRaisesRegex(ValueError,'input profile differs'):
                shards.validate_nightly_profiles(bad,[unit,integration,other])
            bad=copy.deepcopy(valid)
            bad['shards'][0]['tests']=[unit]
            bad['shards'].append(dict(id='app-2',tests=[integration],input_profile=profile))
            with self.assertRaisesRegex(ValueError,'App source class is split'):
                shards.validate_nightly_profiles(bad,[unit,integration,other])


class LineageTest(unittest.TestCase):
    def setUp(self):
        self.repo = dict(id=42, default_branch='main', full_name='example/repo')
        self.sha = 'a' * 40
        self.root = dict(id=10, run_attempt=1, path=chain.FEATURE, event='schedule', status='completed',
                         head_sha=self.sha, head_branch='main', head_repository={'id': 42},
                         display_title=f'Full Nightly Feature Test @ {self.sha}', conclusion='failure')
        self.basic = dict(id=11, run_attempt=1, path=chain.BASIC, event='workflow_run', status='completed',
                          head_sha='b' * 40, head_branch='main', head_repository={'id': 42},
                          display_title=f'Full Nightly Basic Test @ {self.sha} | Feature 10/1')
        self.event = dict(action='completed', repository=self.repo, workflow_run=self.basic)

    def test_failure_timeout_and_cancellation_need_no_artifact(self):
        for result in ('success', 'failure', 'timed_out', 'cancelled'):
            self.basic['conclusion'] = result
            self.root['conclusion'] = result
            self.assertEqual(self.root, chain.performance_root(self.event, lambda number: self.root))

    def test_manual_rerun_wrong_repository_or_source_cannot_chain(self):
        original = copy.deepcopy(self.root)
        for changes in [dict(event='workflow_dispatch'), dict(run_attempt=2), dict(head_repository={'id': 99}),
                        dict(head_sha='c' * 40), dict(path='other.yml')]:
            self.root = dict(original, **changes)
            self.assertIsNone(chain.performance_root(self.event, lambda number: self.root))
        self.root = original
        for changes in [dict(event='workflow_dispatch'), dict(run_attempt=2), dict(head_branch='feature'),
                        dict(display_title=f'Full Nightly Basic Test @ {self.sha}')]:
            event = dict(self.event, workflow_run=dict(self.basic, **changes))
            self.assertIsNone(chain.performance_root(event, lambda number: self.root))


class DailyDispatchTest(unittest.TestCase):
    due = datetime(2026, 12, 4, 17, 6, tzinfo=timezone.utc)
    slot = '2026-12-05'
    repo = {'full_name': 'o/r', 'default_branch': 'main', 'id': 42}
    sha = 'a' * 40

    def feature(self, **changes):
        return dict(dict(id=10, path=chain.FEATURE, run_attempt=1, head_branch='main',
                         head_repository={'id': 42}, event='workflow_dispatch',
                         actor={'login': 'github-actions[bot]'}, status='queued',
                         head_sha=self.sha, display_title=f'Full Nightly Feature Test @ {self.sha} | Daily {self.slot}'),
                    **changes)

    def test_cron_cadence_across_the_full_local_day(self):
        text = (HERE.parent / 'workflows/pipeline-performance-health.yml').read_text()
        slots = []
        for line in text.splitlines():
            if '- cron:' not in line:
                continue
            minutes, hours, *_ = line.split('"')[1].split()
            slots.extend((int(hour) * 60 + int(minute) - (17 * 60 + 6)) % 1440
                         for hour in hours.split(',') for minute in minutes.split(','))
        self.assertEqual(list(range(0, 1440, 7)), sorted(slots))
        self.assertEqual(self.due, chain.daily_due(self.due + timedelta(minutes=1439)))
        self.assertEqual(self.slot, chain.business_date(self.due))
        self.assertEqual(self.due - timedelta(days=1), chain.daily_due(self.due - timedelta(seconds=1)))

    def test_poll_leaves_a_queued_run_alone_even_after_thirty_minutes(self):
        with patch.object(chain, 'daily_claim', return_value=None), \
                patch.object(chain, 'api', return_value={'total_count': 1, 'workflow_runs': [self.feature()]}), \
                patch.object(chain, 'write_api') as write:
            dispatcher.dispatch('o/r', self.repo, self.due + timedelta(minutes=35))
            write.assert_not_called()

    def test_missing_or_terminal_unclaimed_run_can_be_replaced(self):
        for runs in ([], [self.feature(status='completed')], [self.feature(actor={'login': 'manual'})]):
            with self.subTest(runs=runs), patch.object(chain, 'daily_claim', return_value=None), \
                    patch.object(chain, 'api', return_value={'total_count': len(runs), 'workflow_runs': runs}), \
                    patch.object(chain, 'write_api', return_value={'workflow_run_id': 11}) as write:
                dispatcher.dispatch('o/r', self.repo, self.due + timedelta(minutes=7))
                write.assert_called_once_with('o/r', 'actions/workflows/nightly-feature-test.yml/dispatches',
                                              {'ref': 'main', 'inputs': {'daily-slot': self.slot},
                                               'return_run_details': True})

    def test_claim_receipt_decides_race_and_lost_write_response(self):
        failures = [subprocess.CalledProcessError(1, 'gh', stderr='Conflict (HTTP 409)'),
                    subprocess.CalledProcessError(1, 'gh', stderr='Reference already exists (HTTP 422)'),
                    subprocess.TimeoutExpired('gh', 30)]
        for owner in (10, 11):
            for failure in failures:
                with self.subTest(owner=owner, failure=type(failure)), \
                        patch.object(chain, 'api', return_value=self.feature()), \
                        patch.object(chain, 'daily_claim', side_effect=[None, (owner, self.sha)]), \
                        patch.object(chain, 'write_api', side_effect=[{'sha': 'b'*40}, failure]):
                    self.assertEqual(owner == 10, dispatcher.claim('o/r', self.repo, 10, self.due))

    def test_old_daily_dispatch_cannot_claim_the_next_day(self):
        with patch.object(chain, 'api', return_value=self.feature()), \
                patch.object(chain, 'daily_claim', return_value=None), patch.object(chain, 'write_api') as write:
            self.assertFalse(dispatcher.claim('o/r', self.repo, 10, self.due + timedelta(days=1)))
            write.assert_not_called()

    def test_rerun_may_use_its_claim_but_never_create_one(self):
        for owner in (None, (10, self.sha), (11, self.sha)):
            with self.subTest(owner=owner), patch.object(chain, 'api', return_value=self.feature()), \
                    patch.object(chain, 'daily_claim', return_value=owner), patch.object(chain, 'write_api') as write:
                self.assertEqual(owner == (10, self.sha),
                                 dispatcher.claim('o/r', self.repo, 10, self.due + timedelta(days=1),
                                                  first_attempt=False))
                write.assert_not_called()

    def test_verified_claim_can_chain_after_failure_and_cancellation(self):
        feature = self.feature(status='completed')
        basic = dict(id=11, run_attempt=1, path=chain.BASIC, event='workflow_run', status='completed',
                     head_branch='main', head_repository={'id': 42},
                     display_title=f'Full Nightly Basic Test @ {self.sha} | Feature 10/1')
        event = dict(action='completed', repository=self.repo, workflow_run=basic)
        for conclusion in ('failure', 'cancelled'):
            root = dict(feature, conclusion=conclusion)
            with patch.object(chain, 'daily_claim', return_value=(10, self.sha)):
                self.assertEqual(root, chain.performance_root(event, lambda _: root))
                self.assertFalse(chain.feature_root(dict(root, actor={'login': 'manual'}), self.repo))
            with patch.object(chain, 'daily_claim', return_value=(99, self.sha)):
                self.assertIsNone(chain.performance_root(event, lambda _: root))


class BatchRecoveryTest(unittest.TestCase):
    due = DailyDispatchTest.due
    slot = DailyDispatchTest.slot
    repo = DailyDispatchTest.repo
    sha = DailyDispatchTest.sha

    def run_payload(self, scope, generation=1, status='completed'):
        return dict(id=10, path=batch_control.WORKFLOW, run_attempt=1, head_branch='main',
                    head_repository={'id': 42}, event='workflow_dispatch', status=status,
                    actor={'login': 'github-actions[bot]'},
                    display_title=batch_control.title(self.slot, generation, scope, self.sha))

    def test_recovery_keeps_the_first_sha_and_only_starts_the_missing_lane(self):
        for completed, scope in (([], 'both'), ([{'name': 'basic / verify-full-basic',
                                                 'status': 'completed', 'conclusion': 'success'}], 'feature')):
            with self.subTest(scope=scope):
                records = {batch_control.plan_name(self.slot, 1): ({'health_run': 1, 'scope': 'both'}, self.sha),
                           batch_control.owner_name(self.slot, 1): ({'run': 10}, self.sha)}
                def publish(repo, key, value, sha):
                    self.assertEqual(self.sha, sha)
                    records.setdefault(key, (value, sha))
                    return records[key]
                def read(repo, path):
                    if path.startswith('actions/workflows/'):
                        return {'total_count': 0, 'workflow_runs': []}
                    if path == 'actions/runs/2/attempts/1':
                        return {'created_at': self.due.isoformat()}
                    self.assertEqual('actions/runs/10/attempts/1', path)
                    return self.run_payload('both')
                with patch.object(batch_control, 'record', side_effect=lambda repo, key: records.get(key)), \
                        patch.object(batch_control, 'publish', side_effect=publish), \
                        patch.object(batch_control, 'jobs', return_value=[
                            {'name': 'source', 'status': 'completed', 'conclusion': 'success'}, *completed]), \
                        patch.object(chain, 'api', side_effect=read), \
                        patch.object(chain, 'write_api', return_value={'workflow_run_id': 11}) as dispatch:
                    self.assertFalse(batch_control.reconcile_slot('o/r', self.repo, self.due, 2))
                self.assertEqual({'daily-slot': self.slot, 'generation': '2', 'source-sha': self.sha,
                                  'scope': scope}, dispatch.call_args.args[2]['inputs'])

    def test_incomplete_batch_jobs_do_not_authorize_reexecution(self):
        records = {batch_control.plan_name(self.slot, 1): ({'health_run': 2, 'scope': 'both'}, self.sha),
                   batch_control.owner_name(self.slot, 1): ({'run': 10}, self.sha)}
        source = {'name': 'source', 'status': 'completed', 'conclusion': 'success'}
        for inventory in ([], [source, {'name': 'feature / prepare', 'status': 'in_progress'}]):
            with self.subTest(inventory=inventory), \
                    patch.object(batch_control, 'record', side_effect=lambda repo, name: records.get(name)), \
                    patch.object(batch_control, 'jobs', return_value=inventory), \
                    patch.object(chain, 'api', return_value=self.run_payload('both')), \
                    patch.object(chain, 'write_api') as dispatch:
                with self.assertRaisesRegex(ValueError, 'complete terminal job inventory'):
                    batch_control.reconcile_slot('o/r', self.repo, self.due, 2)
                dispatch.assert_not_called()

    def test_lost_receipt_for_completed_dispatch_consumes_its_generation(self):
        slot = self.slot
        records = {batch_control.plan_name(slot, 1): ({'health_run': 1, 'scope': 'both'}, self.sha)}
        finished = self.run_payload('both', 1)

        def read(repo, route):
            if route.startswith('actions/workflows/nightly-batch.yml'):
                return {'total_count': 1, 'workflow_runs': [finished]}
            return {'created_at': self.due.isoformat()}

        with patch.object(batch_control, 'record', side_effect=lambda repo, name: records.get(name)), \
                patch.object(batch_control, 'publish',
                             side_effect=lambda repo, key, value, sha: records.setdefault(key, (value, sha))), \
                patch.object(chain, 'api', side_effect=read), \
                patch.object(chain, 'write_api', return_value={'workflow_run_id': 12}) as dispatch:
            self.assertFalse(batch_control.reconcile_slot('o/r', self.repo, self.due, 2))
        self.assertEqual(({'run': 0}, self.sha), records[batch_control.owner_name(slot, 1)])
        self.assertEqual('2', dispatch.call_args.args[2]['inputs']['generation'])

    def test_deleted_dispatch_receipt_is_fenced_but_api_failure_is_not(self):
        name = batch_control.owner_name(self.slot, 1)
        for status in (404, 503):
            with self.subTest(status=status):
                records = {batch_control.plan_name(self.slot, 1): ({'health_run': 1, 'scope': 'both'}, self.sha),
                           f'nightly-control/requests/{self.slot}/1/1': ({'run': 10}, self.sha)}
                def lookup(repo, route):
                    if route == 'actions/runs/10/attempts/1':
                        raise subprocess.CalledProcessError(1, 'gh', stderr=f'GitHub failure (HTTP {status})')
                    if route == 'actions/runs/2/attempts/1':
                        return {'created_at': self.due.isoformat()}
                    return {'total_count': 0, 'workflow_runs': []}

                with patch.object(batch_control, 'record', side_effect=lambda repo, key: records.get(key)), \
                        patch.object(batch_control, 'publish',
                                     side_effect=lambda repo, key, value, sha: records.setdefault(key, (value, sha))), \
                        patch.object(chain, 'api', side_effect=lookup), \
                        patch.object(chain, 'write_api', return_value={'workflow_run_id': 12}) as dispatch:
                    if status == 404:
                        self.assertFalse(batch_control.reconcile_slot('o/r', self.repo, self.due, 2))
                        self.assertEqual(({'run': 0}, self.sha), records[name])
                        self.assertEqual('2', dispatch.call_args.args[2]['inputs']['generation'])
                    else:
                        with self.assertRaises(subprocess.CalledProcessError):
                            batch_control.reconcile_slot('o/r', self.repo, self.due, 2)
                        dispatch.assert_not_called()
                        self.assertNotIn(name, records)

    def test_old_queue_is_admitted_with_original_intent(self):
        run = self.run_payload('both', status='queued')
        health = dict(path=batch_control.HEALTH, run_attempt=1, head_branch='main',
                      head_repository={'id': 42}, event='schedule')
        plan = ({'health_run': 2, 'scope': 'both'}, self.sha)
        inputs = {'daily-slot': self.slot, 'generation': '1', 'scope': 'both', 'source-sha': self.sha}
        with patch.object(batch_control, 'record', side_effect=[plan, None]), \
                patch.object(batch_control, 'publish', return_value=({'run': 10}, self.sha)), \
                patch.object(chain, 'api', side_effect=[run, health]):
            self.assertTrue(batch_control.admit('o/r', self.repo, 10, inputs))
        with patch.object(batch_control, 'record', side_effect=[plan, ({'run': 0}, self.sha)]), \
                patch.object(chain, 'api', side_effect=[run, health]):
            self.assertFalse(batch_control.admit('o/r', self.repo, 10, inputs))

    def test_performance_requires_basic_execution_but_does_not_wait_for_feature(self):
        active = self.run_payload('both', status='in_progress')
        terminal = {'name': 'basic / verify-full-basic', 'conclusion': 'failure', 'status': 'completed',
                    'completed_at': self.due.isoformat()}
        shard = {'name': 'basic / reactor-regression / test-shards (e2e)', 'status': 'completed',
                 'conclusion': 'failure', 'steps': [{'name': 'Execute this full reactor shard', 'conclusion': 'failure'},
                                                    {'name': 'Confirm test entry from fresh reports', 'conclusion': 'success'}]}
        feature = {'name': 'feature / source', 'conclusion': None, 'status': 'in_progress'}
        with patch.object(chain, 'api', return_value=active), \
                patch.object(batch_control, 'record', return_value=({'run':10}, self.sha)), \
                patch.object(batch_control, 'jobs', side_effect=[[terminal, feature], [terminal, shard, feature]]):
            self.assertIsNone(batch_control.basic_terminal('o/r', self.repo, 10))
            self.assertEqual(self.slot, batch_control.basic_terminal('o/r', self.repo, 10)['daily_slot'])

    def test_cancelled_root_releases_only_a_group_with_execution_evidence(self):
        root = dict(self.run_payload('both'), conclusion='cancelled', updated_at=self.due.isoformat())
        shard = {'name': 'basic / reactor-regression / test-shards (e2e)', 'status': 'completed',
                 'conclusion': 'cancelled', 'steps': [{'name': 'Execute this full reactor shard', 'conclusion': 'cancelled'},
                                                      {'name': 'Confirm test entry from fresh reports', 'conclusion': 'success'}]}
        with patch.object(chain, 'api', return_value=root), \
                patch.object(batch_control, 'record', return_value=({'run': 10}, self.sha)), \
                patch.object(batch_control, 'jobs', return_value=[shard]):
            basic = batch_control.basic_terminal('o/r', self.repo, 10)
            self.assertEqual('cancelled', basic['suite_conclusion'])
            self.assertIsNone(batch_control.suite_terminal('o/r', self.repo, 10, 'feature'))

    def test_only_an_admissible_pending_run_can_suppress_performance_dispatch(self):
        basic = {'id': 10, 'daily_slot': self.slot, 'updated_at': self.due.isoformat()}
        trusted = dict(id=23, path=batch_control.PERFORMANCE, run_attempt=1, head_branch='main',
                       head_repository={'id': 42}, event='workflow_dispatch', status='queued',
                       actor={'login': 'github-actions[bot]'},
                       display_title='Pipeline Performance | Nightly 10/1')
        user = dict(trusted, id=22, actor={'login': 'maintainer'})
        for active, dispatches in (([user], 1), ([user, trusted], 0)):
            with self.subTest(dispatches=dispatches), \
                    patch.object(batch_control, 'basic_terminal', return_value=basic), \
                    patch.object(batch_control, 'record', return_value=None), \
                    patch.object(chain, 'api', return_value={'total_count': len(active), 'workflow_runs': active}), \
                    patch.object(chain, 'write_api', return_value={'workflow_run_id': 24}) as dispatch:
                batch_control.request_performance('o/r', self.repo, 10)
                self.assertEqual(dispatches, dispatch.call_count)

    def test_performance_reclaims_a_no_work_failure_but_never_repeats_measurement(self):
        upstream = {'id': 10, 'daily_slot': self.slot, 'tested_sha': self.sha, 'updated_at': self.due.isoformat()}
        event = {'repository': self.repo, 'inputs': {'daily-batch-run': '10'},
                 'sender': {'login': 'github-actions[bot]'}}
        first = {'id': 20, 'path': batch_control.PERFORMANCE, 'head_branch': 'main',
                 'head_repository': {'id': 42}, 'run_attempt': 1, 'event': 'workflow_dispatch',
                 'actor': {'login': 'github-actions[bot]'}, 'status': 'completed',
                 'display_title': 'Pipeline Performance | Nightly 10/1'}
        records = {batch_control.performance_claim_name(self.slot, 1): ({'run': 20, 'basic': 10}, self.sha)}
        ready = [dict(name=name, status='completed', conclusion='success') for name in ('eligibility', 'prepare')]
        lifecycle = {
            20: ready + [dict(name='measure (0)', status='completed', conclusion='failure',
                              steps=[dict(name='Build the fixed batch', conclusion='failure')])],
            21: ready + [dict(name='measure (0)', status='completed', conclusion='failure',
                              steps=[dict(name='Measure the fixed batch', conclusion='failure',
                                          started_at=self.due.isoformat()),
                                     dict(name='Confirm Performance launched measurement', conclusion='success')])],
        }
        def publish(repo, key, value, sha):
            return records.setdefault(key, (value, sha))

        def read(repo, route):
            if route == 'actions/runs/20/attempts/1':
                return first
            if route == 'actions/runs/21/attempts/1':
                return dict(first, id=21)
            return {'total_count': 0, 'workflow_runs': []}

        with patch.object(batch_control, 'basic_terminal', return_value=upstream), \
                patch.object(batch_control, 'record', side_effect=lambda repo,key: records.get(key)), \
                patch.object(batch_control, 'publish', side_effect=publish), \
                patch.object(batch_control, 'jobs', side_effect=lambda repo,run: lifecycle[run]), \
                patch.object(chain, 'api', side_effect=read), \
                patch.object(chain, 'write_api', return_value={'workflow_run_id': 21}) as dispatch:
            batch_control.request_performance('o/r', self.repo, 10)
            self.assertEqual(upstream, batch_control.performance_parent('o/r', event, 21, claim=True))
            self.assertIsNone(batch_control.performance_parent('o/r', event, 22, claim=True))
            batch_control.request_performance('o/r', self.repo, 10)
            dispatch.assert_called_once()
        self.assertEqual(({'run': 21, 'basic': 10}, self.sha),
                         records[f'{batch_control.PERFORMANCE_SETTLED}/{self.slot}'])

    def test_nightly_stops_dispatching_after_preparation_exhaustion(self):
        source_job = {'name': 'source', 'status': 'completed', 'conclusion': 'success'}
        first_job = {'name': 'basic / verify-full-basic', 'status': 'completed', 'conclusion': 'success'}
        failed_job = {'name': 'feature / prepare', 'status': 'completed', 'conclusion': 'failure'}
        records = {}
        for generation in range(1, batch_control.MAX_BATCH_GENERATIONS + 1):
            scope = 'both' if generation == 1 else 'feature'
            records[batch_control.plan_name(self.slot, generation)] = ({'health_run': 2, 'scope': scope}, self.sha)
            records[batch_control.owner_name(self.slot, generation)] = ({'run': generation + 10}, self.sha)

        def read(repo, route):
            generation = int(route.split('/')[2]) - 10
            run = self.run_payload('both' if generation == 1 else 'feature', generation)
            return dict(run, id=generation + 10)

        with patch.object(batch_control, 'record', side_effect=lambda repo, key: records.get(key)), \
                patch.object(batch_control, 'publish',
                             side_effect=lambda repo, key, value, sha: records.setdefault(key, (value, sha))), \
                patch.object(batch_control, 'jobs', side_effect=lambda repo, run: (
                    [source_job, first_job, failed_job] if run == 11 else [source_job, failed_job])), \
                patch.object(chain, 'api', side_effect=read), \
                patch.object(chain, 'write_api') as dispatch:
            with self.assertRaisesRegex(ValueError, 'without executing feature'):
                batch_control.reconcile_slot('o/r', self.repo, self.due, 2)
            self.assertFalse(batch_control.reconcile_slot('o/r', self.repo, self.due, 3))
        dispatch.assert_not_called()
        self.assertEqual(({'last_generation': batch_control.MAX_BATCH_GENERATIONS,
                           'unexecuted': ['feature'], 'aggregates': {'basic': 'success'}}, self.sha),
                         records[f'{batch_control.EXHAUSTED}/{self.slot}'])
        self.assertNotIn(f'{batch_control.COMPLETED}/{self.slot}', records)

    def test_basic_exhaustion_records_last_admitted_run_or_the_coordinator(self):
        marker = f'{batch_control.EXHAUSTED}/{self.slot}'
        for owners, last_status, expected_run in (
            ([11, 12, 0], 'completed', 12),
            ([0, 0, 0], 'completed', 99),
            ([11, 12, 13], 'in_progress', None),
        ):
            with self.subTest(owners=owners, status=last_status):
                records = {}
                for generation, run_id in enumerate(owners, 1):
                    records[batch_control.plan_name(self.slot, generation)] = (
                        {'health_run': 2, 'scope': 'both'}, self.sha)
                    records[batch_control.owner_name(self.slot, generation)] = ({'run': run_id}, self.sha)

                def read(_, route):
                    run_id = int(route.split('/')[2])
                    status = last_status if run_id == owners[-1] else 'completed'
                    return dict(self.run_payload('both', owners.index(run_id) + 1, status=status), id=run_id)

                jobs = [{'name': 'source', 'status': 'completed', 'conclusion': 'success'},
                        {'name': 'maven-inputs / prepare-inputs', 'status': 'completed', 'conclusion': 'failure'}]
                with patch.object(batch_control, 'record', side_effect=lambda _, key: records.get(key)), \
                        patch.object(batch_control, 'publish',
                                     side_effect=lambda _, key, value, sha: records.setdefault(key, (value, sha))), \
                        patch.object(batch_control, 'jobs', return_value=jobs), \
                        patch.object(chain, 'api', side_effect=read), patch.object(chain, 'write_api') as dispatch:
                    if expected_run is None:
                        self.assertFalse(batch_control.reconcile_slot('o/r', self.repo, self.due, 99))
                        self.assertNotIn(marker, records)
                    else:
                        with self.assertRaisesRegex(ValueError, 'without executing basic, feature'):
                            batch_control.reconcile_slot('o/r', self.repo, self.due, 99)
                        self.assertEqual(expected_run, records[marker][0]['basic_report_run'])
                dispatch.assert_not_called()

    def test_basic_handoff_can_run_with_read_only_contents(self):
        upstream = {'id': 10, 'daily_slot': self.slot, 'tested_sha': self.sha}
        last = ({'run': 21, 'basic': 10}, self.sha)
        for disposition in ('measured', 'needs-dispatch'):
            with self.subTest(disposition=disposition), \
                    patch.object(batch_control, 'basic_terminal', return_value=upstream), \
                    patch.object(batch_control, 'record', return_value=None), \
                    patch.object(batch_control, 'latest_performance_claim',
                                 return_value=(batch_control.MAX_PERFORMANCE_RUNS + 1, last)), \
                    patch.object(batch_control, 'performance_disposition', return_value=disposition), \
                    patch.object(batch_control, 'publish') as publish, patch.object(chain, 'write_api') as dispatch:
                batch_control.request_performance('o/r', self.repo, 10, settle=False)
            publish.assert_not_called()
            dispatch.assert_not_called()

    def test_terminal_unclaimed_performance_runs_exhaust_the_dispatch_budget(self):
        upstream = {'id': 10, 'daily_slot': self.slot, 'tested_sha': self.sha, 'updated_at': self.due.isoformat()}
        terminal = [
            {'id': run, 'path': batch_control.PERFORMANCE, 'head_branch': 'main',
             'head_repository': {'id': 42}, 'run_attempt': 1, 'event': 'workflow_dispatch',
             'actor': {'login': 'github-actions[bot]'}, 'status': 'completed',
             'display_title': 'Pipeline Performance | Nightly 10/1'} for run in (20, 21)
        ]
        with patch.object(batch_control, 'basic_terminal', return_value=upstream), \
                patch.object(batch_control, 'record', return_value=None), \
                patch.object(chain, 'api', return_value={'total_count': 2, 'workflow_runs': terminal}), \
                patch.object(chain, 'write_api') as dispatch, patch.object(batch_control, 'publish') as publish:
            batch_control.request_performance('o/r', self.repo, 10)
        dispatch.assert_not_called()
        publish.assert_called_once_with('o/r', f'{batch_control.PERFORMANCE_SETTLED}/{self.slot}',
                                        {'run': 21, 'basic': 10, 'outcome': 'preparation-exhausted'}, self.sha)

    def test_missing_performance_jobs_do_not_authorize_reexecution(self):
        upstream = {'id': 10, 'tested_sha': self.sha}
        claim = ({'run': 20, 'basic': 10}, self.sha)
        run = {'id': 20, 'path': batch_control.PERFORMANCE, 'head_branch': 'main',
               'head_repository': {'id': 42}, 'run_attempt': 1, 'event': 'workflow_dispatch',
               'actor': {'login': 'github-actions[bot]'}, 'status': 'completed',
               'display_title': 'Pipeline Performance | Nightly 10/1'}
        step = dict(name='Build and measure the fixed batch', conclusion='success',
                    started_at=self.due.isoformat())
        combined = dict(name='measure (0)', status='completed', conclusion='success', steps=[step])
        expired = dict(combined, conclusion='failure', steps=[
            {'name': 'Measure the fixed batch', 'conclusion': 'failure'},
            {'name': 'Confirm Performance expired before measurement entry', 'conclusion': 'success'},
        ])
        unknown = dict(combined, conclusion='failure', steps=[expired['steps'][0]])
        control = [dict(name=name, status='completed', conclusion='success') for name in ('eligibility', 'prepare')]
        with patch.object(chain, 'api', return_value=run), \
                patch.object(batch_control, 'jobs', side_effect=[[], [combined], control + [expired], control + [unknown]]):
            self.assertEqual('indeterminate', batch_control.performance_disposition('o/r', self.repo, upstream, claim))
            self.assertEqual('measured', batch_control.performance_disposition('o/r', self.repo, upstream, claim))
            self.assertEqual('needs-dispatch', batch_control.performance_disposition('o/r', self.repo, upstream, claim))
            self.assertEqual('indeterminate', batch_control.performance_disposition('o/r', self.repo, upstream, claim))

    def test_performance_preparation_retries_are_bounded(self):
        upstream = {'id': 10, 'daily_slot': self.slot, 'tested_sha': self.sha}
        last = ({'run': 21, 'basic': 10}, self.sha)
        with patch.object(batch_control, 'basic_terminal', return_value=upstream), \
                patch.object(batch_control, 'record', return_value=None), \
                patch.object(batch_control, 'latest_performance_claim', return_value=(3, last)), \
                patch.object(batch_control, 'performance_disposition', return_value='needs-dispatch'), \
                patch.object(batch_control, 'publish') as publish, patch.object(chain, 'write_api') as dispatch:
            batch_control.request_performance('o/r', self.repo, 10)
        dispatch.assert_not_called()
        publish.assert_called_once_with('o/r', f'{batch_control.PERFORMANCE_SETTLED}/{self.slot}',
                                        {'run': 21, 'basic': 10, 'outcome': 'preparation-exhausted'}, self.sha)

    def test_pending_dispatch_search_reads_the_later_page(self):
        first = {'total_count': 101,
                 'workflow_runs': [{'id': index, 'status': 'completed'} for index in range(100)]}
        second = {'total_count': 101, 'workflow_runs': [{'id': 100, 'status': 'queued'}]}
        with patch.object(chain, 'api', side_effect=[first, second]) as read:
            self.assertTrue(batch_control.pending_dispatch('o/r', 'nightly-batch.yml', {},
                                                           lambda run: run['id'] == 100,
                                                           created_after=self.due.isoformat()))
        self.assertTrue(read.call_args.args[1].endswith('&page=2'))
        empty = {'total_count': 2, 'workflow_runs': []}
        with patch.object(chain, 'api', return_value=empty), self.assertRaisesRegex(ValueError, 'truncated'):
            batch_control.pending_dispatch('o/r', 'nightly-batch.yml', {}, lambda run: True,
                                           created_after=self.due.isoformat())
        right = dict(second, total_count=1)
        left = {'total_count': 0, 'workflow_runs': []}
        capped = dict(first, total_count=1001)
        with patch.object(chain, 'api', side_effect=[capped, right, left]) as read, \
                self.assertRaisesRegex(ValueError, 'truncated'):
            batch_control.pending_dispatch('o/r', 'nightly-batch.yml', {},
                                           lambda run: False, created_after=self.due.isoformat(),
                                           now=self.due + timedelta(seconds=10))
        self.assertEqual(3, read.call_count)

    def test_complete_split_dispatch_search_can_authorize_dispatch(self):
        hits = [{'id': index, 'status': 'completed'} for index in range(1001)]
        pages = [
            {'total_count': 1001, 'workflow_runs': hits[:100]},
            *[{'total_count': 501, 'workflow_runs': hits[i:i+100]} for i in range(500, 1001, 100)],
            *[{'total_count': 500, 'workflow_runs': hits[i:i+100]} for i in range(0, 500, 100)],
        ]
        with patch.object(chain, 'api', side_effect=pages) as read:
            self.assertFalse(batch_control.pending_dispatch('o/r', 'nightly-batch.yml', {}, lambda run: False,
                                                            created_after=self.due.isoformat(),
                                                            now=self.due + timedelta(seconds=10)))
        self.assertEqual(len(pages), read.call_count)
        changed_parent = dict(pages[0], workflow_runs=[dict(id=9000, status='completed'), *hits[1:100]])
        with patch.object(chain, 'api', side_effect=[changed_parent, *pages[1:]]), \
                self.assertRaisesRegex(ValueError, 'truncated'):
            batch_control.pending_dispatch('o/r', 'nightly-batch.yml', {},
                                           lambda run: False, created_after=self.due.isoformat(),
                                           now=self.due + timedelta(seconds=10))

    def test_old_completed_slot_still_recovers_its_unclaimed_performance_handoff(self):
        now = self.due + timedelta(days=3)
        slots = [chain.business_date(self.due + timedelta(days=offset)) for offset in range(4)]
        with patch.object(batch_control, 'record', return_value=({'first_slot': self.slot}, self.sha)), \
                patch.object(batch_control, 'recorded_slots', side_effect=[set(slots), set(), set(slots[1:])]), \
                patch.object(batch_control, 'reconcile_slot') as schedule, \
                patch.object(batch_control, 'track_batch', return_value={
                    'id': 10, 'status': 'completed', 'performance_run_id': None}) as track, \
                patch.object(batch_control, 'request_performance') as performance:
            batch_control.reconcile('o/r', self.repo, now, 2, self.sha)
        schedule.assert_not_called()
        track.assert_called_once_with('o/r', self.repo, self.slot)
        performance.assert_called_once_with('o/r', self.repo, 10)

    def test_preparation_failure_only_counts_as_zero_work_with_evidence(self):
        step = {'name': 'Execute this full reactor shard', 'conclusion': 'failure'}
        job = {'name': 'basic / reactor-regression / test-shards (e2e)', 'conclusion': 'failure'}
        self.assertEqual((set(), {'basic'}), batch_control.lane_entry_evidence([dict(job, steps=[step])]))
        not_started = {'name': 'Confirm test entry did not start', 'conclusion': 'success'}
        self.assertEqual((set(), set()), batch_control.lane_entry_evidence([dict(job, steps=[step, not_started])]))
        started = {'name': 'Confirm test entry from fresh reports', 'conclusion': 'success'}
        self.assertEqual(({'basic'}, set()), batch_control.lane_entry_evidence([dict(job, steps=[step, started])]))

    def test_uncertain_basic_connector_entry_blocks_a_second_dispatch(self):
        records = {batch_control.plan_name(self.slot, 1): ({'health_run': 2, 'scope': 'both'}, self.sha),
                   batch_control.owner_name(self.slot, 1): ({'run': 10}, self.sha)}
        source = {'name': 'source', 'status': 'completed', 'conclusion': 'success'}
        legacy_step = {'name': 'Run this exact connector witness shard', 'conclusion': 'skipped'}
        basic_step = {'name': 'Run this exact connector witness shard (other lanes)', 'conclusion': 'failure'}
        shard = {'name': 'basic / real-connectors / connector-witnesses (shard-1)',
                 'status': 'completed', 'conclusion': 'failure'}

        def read(_, path):
            if path == 'actions/runs/10/attempts/1':
                return self.run_payload('both')
            if path == 'actions/runs/2/attempts/1':
                return {'created_at': self.due.isoformat()}
            return {'total_count': 0, 'workflow_runs': []}

        for outcome in ('failure', 'timed_out'):
            with self.subTest(outcome=outcome), \
                    patch.object(batch_control, 'record', side_effect=lambda _, name: records.get(name)), \
                    patch.object(batch_control, 'publish', side_effect=lambda _, name, value, sha: (value, sha)), \
                    patch.object(batch_control, 'jobs', return_value=[
                        source, dict(shard, conclusion=outcome, steps=[legacy_step, dict(basic_step, conclusion=outcome)])]), \
                    patch.object(chain, 'api', side_effect=read), \
                    patch.object(chain, 'write_api', return_value={'workflow_run_id': 11}) as dispatch:
                with self.assertRaisesRegex(ValueError, 'Unverified Nightly test entry for run 10: basic'):
                    batch_control.reconcile_slot('o/r', self.repo, self.due, 2)
                dispatch.assert_not_called()

        for step in (legacy_step, basic_step):
            self.assertEqual((set(), {'basic'}), batch_control.lane_entry_evidence([
                dict(shard, steps=[dict(step, conclusion='failure')])]))
        not_started = {'name': 'Confirm test entry did not start', 'conclusion': 'success'}
        self.assertEqual((set(), set()), batch_control.lane_entry_evidence([
            dict(shard, steps=[legacy_step, basic_step, not_started])]))
        started = {'name': 'Confirm test entry from fresh reports', 'conclusion': 'success'}
        self.assertEqual(({'basic'}, set()), batch_control.lane_entry_evidence([
            dict(shard, steps=[legacy_step, basic_step, started])]))

    def test_native_and_image_smoke_count_as_feature_execution(self):
        for name, step in (
                ('cli-native / cli-native (ubuntu-latest, linux, x64)',
                 'native smoke (black-box against the produced binary, offline + online)'),
                ('cli-native / cli-native (ubuntu-latest, linux, x64)', 'MCP stdio smoke (Boot JAR sidecar)'),
                ('release-images / cloud-image', 'run both checked images with their real Boot entrypoints')):
            with self.subTest(step=step):
                job = {'name': f'feature / {name}', 'conclusion': 'failure',
                       'steps': [{'name': step, 'conclusion': 'success'}]}
                self.assertEqual({'feature'}, batch_control.started_lanes([job]))
                job['steps'][0]['conclusion'] = 'failure'
                self.assertEqual((set(), {'feature'}), batch_control.lane_entry_evidence([job]))

    def test_cutover_preserves_an_existing_legacy_daily_run(self):
        legacy = dict(id=90, path=chain.FEATURE, run_attempt=1, head_branch='main',
                      head_repository={'id': 42}, event='schedule', head_sha=self.sha,
                      display_title=f'Full Nightly Feature Test @ {self.sha}')
        with patch.object(chain, 'api', side_effect=[
                {'total_count': 1, 'workflow_runs': [legacy]}, [], [], []]), \
                patch.object(batch_control, 'record', return_value=None), \
                patch.object(batch_control, 'publish', side_effect=lambda repo, name, value, sha: (value, sha)) as publish, \
                patch.object(batch_control, 'reconcile_slot') as schedule:
            batch_control.reconcile('o/r', self.repo, self.due, 2, self.sha)
        publish.assert_called_once_with('o/r', batch_control.START_REF,
                                       {'first_slot': chain.business_date(self.due + timedelta(days=1))}, self.sha)
        schedule.assert_not_called()

    def test_source_comes_from_the_observed_scheduled_event(self):
        with patch.dict(batch_control.os.environ, {'GITHUB_SHA': self.sha, 'NIGHTLY_SOURCE_REF': 'unrelated'}):
            self.assertEqual(self.sha, batch_control.observed_default_source())

    def test_lookback_retains_missed_plan_dates_after_current_day(self):
        dates = [chain.business_date(due) for due in
                 batch_control.window(self.due + timedelta(days=2), self.slot)]
        self.assertEqual(['2026-12-07', '2026-12-06', self.slot], dates)

    def test_zero_work_and_skipped_shards_do_not_close_a_lane(self):
        handled = {'name': 'feature / real-connectors / connector-witnesses (shard-1)',
                   'conclusion': 'failure',
                   'steps': [{'name': 'Run this exact connector witness shard', 'conclusion': 'failure'},
                             {'name': 'Confirm test entry from fresh reports', 'conclusion': 'success'}]}
        skipped = dict(handled, name='basic / reactor-regression / test-shards (e2e)',
                       steps=[{'name': 'Execute this full reactor shard', 'conclusion': 'skipped'}])
        self.assertEqual({'feature'}, batch_control.started_lanes([skipped, handled]))


class SourceIdentityTest(unittest.TestCase):
    def test_batch_pins_the_source_and_records_both_lanes(self):
        pinned = 'a' * 40
        event = {'repository': {'default_branch': 'main'},
                 'inputs': {'source-sha': 'b' * 40, 'reactor-only': 'true'}}
        for lane in ('basic', 'feature'):
            with self.subTest(lane=lane):
                environment = dict(NIGHTLY_LANE=lane, NIGHTLY_BATCH_SOURCE=pinned,
                    GITHUB_EVENT_NAME='workflow_dispatch', GITHUB_REPOSITORY='o/r',
                    GITHUB_RUN_ID='10', GITHUB_RUN_ATTEMPT='1', GITHUB_REF='refs/heads/main',
                    GITHUB_SHA='b'*40, GITHUB_WORKFLOW_SHA='c'*40,
                    GITHUB_WORKFLOW_REF='o/r/.github/workflows/nightly-batch.yml@refs/heads/main')
                self.assertEqual({'source-sha': pinned}, source.test_inputs(event, environment))
                record = source.source_record(event, environment, {'eligible': 'true', 'sha': pinned})
                self.assertEqual((lane, pinned, 'full', '.github/workflows/nightly-batch.yml'),
                                 (record['lane'], record['tested_sha'], record['profile'], record['workflow']))

    def test_automated_batch_requires_exact_full_non_daily_inputs(self):
        request = {'automation-key': 'a0a0a0a0-1111-4222-8333-b4b4b4b4b4b4',
                   'scope': 'both', 'source-sha': 'a' * 40}
        batch_control.validate_automation_inputs(request)
        for changes in ({'automation-key': 'not-a-uuid'}, {'automation-key': request['automation-key'].upper()},
                        {'scope': 'basic'}, {'source-sha': ''}, {'source-sha': 'main'},
                        {'daily-slot': '2026-12-06'}, {'generation': '1'}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                batch_control.validate_automation_inputs(dict(request, **changes))
        for lane in ('basic', 'feature'):
            environment = dict(NIGHTLY_LANE=lane, NIGHTLY_BATCH_SOURCE='a' * 40,
                GITHUB_EVENT_NAME='workflow_dispatch', GITHUB_REPOSITORY='o/r',
                GITHUB_RUN_ID='10', GITHUB_RUN_ATTEMPT='1', GITHUB_REF='refs/heads/main',
                GITHUB_SHA='b' * 40, GITHUB_WORKFLOW_SHA='c' * 40,
                GITHUB_WORKFLOW_REF='o/r/.github/workflows/nightly-batch.yml@refs/heads/main')
            event = {'repository': {'default_branch': 'main'}, 'inputs': request}
            record = source.source_record(event, environment, {'eligible': 'true', 'sha': 'a' * 40})
            self.assertEqual(record['automation_key'], request['automation-key'])
            self.assertEqual((record['run_id'], record['attempt'], record['event'], record['profile'],
                              record['tested_sha'], record['workflow']),
                             (10, 1, 'workflow_dispatch', 'full', 'a' * 40, '.github/workflows/nightly-batch.yml'))
            self.assertNotIn('daily_slot', record)
            self.assertNotIn('generation', record)
            with self.assertRaisesRegex(ValueError, 'differs from the pinned request'):
                source.source_record(event, environment, {'eligible': 'true', 'sha': 'd' * 40})

    def test_non_default_manual_source_is_partial_for_both_suites(self):
        event = {'repository': {'default_branch': 'trunk'}}
        for lane in ('basic', 'feature'):
            with self.subTest(lane=lane):
                environment = dict(NIGHTLY_LANE=lane, GITHUB_EVENT_NAME='workflow_dispatch',
                    GITHUB_REPOSITORY='o/r', GITHUB_RUN_ID='10', GITHUB_RUN_ATTEMPT='1',
                    GITHUB_REF='refs/heads/topic', GITHUB_SHA='a'*40, GITHUB_WORKFLOW_SHA='a'*40)
                result = {'eligible': 'true', 'sha': 'a'*40}
                self.assertEqual(source.source_record(event, environment, result)['profile'], 'partial')
                environment['GITHUB_REF'] = 'refs/heads/trunk'
                self.assertEqual(source.source_record(event, environment, result)['profile'], 'full')

    def test_partial_manual_records_target_independently_of_workflow_head(self):
        environment = dict(NIGHTLY_LANE='feature', GITHUB_EVENT_NAME='workflow_dispatch',
            GITHUB_REPOSITORY='o/r', GITHUB_RUN_ID='10', GITHUB_RUN_ATTEMPT='1',
            GITHUB_REF='refs/heads/main', GITHUB_SHA='b'*40, GITHUB_WORKFLOW_SHA='c'*40)
        record = source.source_record({'repository': {'default_branch': 'main'},
                                      'inputs': {'reactor-only': 'true', 'source-sha': 'a'*40}},
                                      environment, {'eligible':'true','sha':'a'*40})
        self.assertEqual((record['tested_sha'],record['head_sha'],record['definition_sha']),
                         ('a'*40,'b'*40,'c'*40))
        self.assertEqual(record['profile'],'partial')
        self.assertIsNone(record['parent_run'])

    def test_connector_diagnostic_is_partial_and_pins_the_requested_branch_head(self):
        head = 'a' * 40
        environment = dict(NIGHTLY_LANE='feature', GITHUB_EVENT_NAME='workflow_dispatch',
            GITHUB_REPOSITORY='o/r', GITHUB_RUN_ID='10', GITHUB_RUN_ATTEMPT='1',
            GITHUB_REF='refs/heads/ws/candidate', GITHUB_SHA=head, GITHUB_WORKFLOW_SHA=head)
        inputs = {'connector-only': 'true', 'source-sha': head, 'connector-inputs': 'upstream'}
        event = {'repository': {'default_branch': 'main'}, 'inputs': inputs}
        source.validate_connector_diagnostic(event, environment, inputs, head)
        record = source.source_record(event, environment, {'eligible': 'true', 'sha': head})
        self.assertEqual(('partial', head), (record['profile'], record['tested_sha']))
        self.assertNotIn('daily_slot', record)
        for override in ({'GITHUB_REF': 'refs/heads/main'}, {'GITHUB_REF': 'refs/tags/v1'},
                         {'GITHUB_SHA': 'b' * 40}, {'NIGHTLY_LANE': 'basic'},
                         {'GITHUB_EVENT_NAME': 'workflow_run'}):
            with self.subTest(override=override), self.assertRaises(ValueError):
                source.validate_connector_diagnostic(event, dict(environment, **override), inputs, head)
        for override in ({'connector-inputs': 'release'}, {'reactor-only': True},
                         {'candidate-op-web-sha': head}):
            with self.subTest(override=override), self.assertRaises(ValueError):
                source.validate_connector_diagnostic(event, environment, dict(inputs, **override), head)

    def test_daily_basic_keeps_parent_source_after_main_advanced(self):
        environment = dict(NIGHTLY_LANE='basic', GITHUB_EVENT_NAME='workflow_run',
            GITHUB_REPOSITORY='o/r', GITHUB_RUN_ID='11', GITHUB_RUN_ATTEMPT='1',
            GITHUB_REF='refs/heads/main', GITHUB_SHA='b'*40, GITHUB_WORKFLOW_SHA='b'*40)
        record = source.source_record({'repository': {'default_branch': 'main'}, 'workflow_run': {'id':10}}, environment,
                                      {'eligible':'true','sha':'a'*40})
        self.assertEqual(record['parent_run'],10)
        self.assertEqual(record['tested_sha'],'a'*40)
        self.assertEqual(record['profile'],'full')


class ReleaseTest(unittest.TestCase):
    def test_exact_suite_aggregate_can_pass_despite_notification_failure(self):
        gate = release.SuiteGate('example/repo', 'main', 'a' * 40, Path('/unused'), 'basic')
        run = dict(id=1, run_attempt=1, event='workflow_dispatch', head_branch='main',
                   path=chain.BASIC, display_title=gate.title, status='completed', conclusion='failure')
        with patch.object(gate, 'attempt_jobs', return_value=[
                {'name': 'verify-full-basic', 'conclusion': 'success'},
                {'name': 'notify-feishu', 'conclusion': 'failure'}]):
            self.assertTrue(gate.passed(run))
            self.assertFalse(gate.passed(dict(run, display_title=gate.title.replace('a' * 40, 'b' * 40))))
        with patch.object(gate, 'attempt_jobs', return_value=[{'name': 'verify-full-basic', 'conclusion': 'skipped'}]):
            self.assertFalse(gate.passed(run))

    def test_ineligible_manual_feature_successor_is_not_release_evidence(self):
        gate=release.SuiteGate('o/r','main','a'*40,Path('/unused'),'basic')
        run=dict(id=1,run_attempt=1,event='workflow_run',head_branch='main',path=chain.BASIC,
                 display_title='Nightly Basic Test (ineligible predecessor)',status='completed',conclusion='success')
        self.assertFalse(gate.matches(run))
        with patch.object(release,'run_pages',return_value=[run]):
            self.assertEqual(gate.matching_runs(),[])

    def test_unadmitted_daily_dispatch_does_not_block_release(self):
        gate = release.SuiteGate('o/r', 'main', 'a' * 40, Path('/unused'), 'feature')
        daily = dict(id=1, run_attempt=1, event='workflow_dispatch', head_branch='main',
                     path=chain.FEATURE, display_title=f'{gate.title} | Daily 2026-12-04',
                     status='completed', conclusion='cancelled')
        failed = dict(daily, id=2, conclusion='failure')
        jobs = {
            1: [{'name': 'claim-daily-slot', 'conclusion': 'success'},
                {'name': 'source', 'conclusion': 'skipped'}],
            2: [{'name': 'source', 'conclusion': 'failure'}],
        }
        with patch.object(release, 'run_pages', side_effect=[[], [daily, failed]]), \
                patch.object(gate, 'attempt_jobs', side_effect=lambda run: jobs[run['id']]):
            self.assertEqual([(failed, False, False)], gate.matching_runs())

    def test_an_unreadable_completed_batch_does_not_hide_other_release_evidence(self):
        gate = release.SuiteGate('o/r', 'main', 'a' * 40, Path('/unused'), 'basic')
        run = dict(id=1, run_attempt=1, event='workflow_dispatch', head_branch='main',
                   path=release.BATCH_WORKFLOW, display_title=f'Nightly Test Batch (both) @ {gate.sha}',
                   status='completed', conclusion='success')
        record = dict(schema=1, repository='o/r', run_id=2, attempt=1,
                      workflow=release.BATCH_WORKFLOW, lane='basic', event='workflow_dispatch',
                      profile='full', eligible=True, tested_sha=gate.sha)
        with patch.object(gate, 'attempt_jobs', return_value=[
                {'name': 'basic / verify-full-basic', 'conclusion': 'success'}]), \
                patch.object(gate, 'batch_source_record', side_effect=[FileNotFoundError, record]):
            self.assertFalse(gate.passed(run))
            self.assertTrue(gate.passed(dict(run, id=2)))

    def test_combined_batch_requires_exact_first_attempt_lane_evidence(self):
        sha = 'a' * 40
        run = dict(id=3, run_attempt=1, event='workflow_dispatch', head_branch='main',
                   path=release.BATCH_WORKFLOW, display_title=f'Nightly Test Batch (both) @ {sha}',
                   status='completed', conclusion='failure')
        for lane in ('basic', 'feature'):
            with self.subTest(lane=lane):
                gate = release.SuiteGate('o/r', 'main', sha, Path('/unused'), lane)
                aggregate = dict(name=f'{lane} / verify-full-{lane}', conclusion='success')
                with patch.object(gate, 'attempt_jobs', return_value=[aggregate]), \
                        patch.object(gate, 'batch_source_record') as read:
                    valid = dict(schema=1, repository='o/r', run_id=3, attempt=1,
                                 workflow=release.BATCH_WORKFLOW, lane=lane, event=run['event'],
                                 profile='full', eligible=True, tested_sha=sha)
                    read.return_value = valid
                    self.assertTrue(gate.passed(run))
                    for change in (dict(attempt=2), dict(tested_sha='b' * 40), dict(profile='partial'),
                                   dict(run_id=4), dict(lane='other')):
                        read.return_value = dict(valid, **change)
                        self.assertFalse(gate.passed(run))

    def test_both_missing_suites_are_dispatched_before_polling(self):
        actions = []
        class Fake:
            runs = 'runs'
            def __init__(self, repo, branch, sha, summary, lane): self.lane = lane
            def matching_runs(self): return []
            def dispatch(self):
                actions.append('dispatch-' + self.lane)
                return {'id': 1 if self.lane == 'basic' else 2}
            def report(self, *args): pass
            def first_attempt(self, run): return run
            def matches(self, run): return True
            def passed(self, run): return True
        def poll(endpoint):
            actions.append('poll')
            return {'status': 'completed'}
        with patch.object(release, 'SuiteGate', Fake), patch.object(release, 'read_json', side_effect=poll):
            release.require_suites('example/repo', 'main', 'a' * 40, Path('/unused'))
        self.assertEqual(actions[:2], ['dispatch-basic', 'dispatch-feature'])
        self.assertEqual(actions[2:], ['poll', 'poll'])

    def test_release_reselects_after_an_ineligible_queued_batch(self):
        gates = {lane: release.SuiteGate('o/r', 'main', 'a' * 40, Path('/unused'), lane)
                 for lane in ('basic', 'feature')}
        basic = gates['basic']
        racing = dict(id=11, run_attempt=1, event='workflow_dispatch', head_branch='main',
                      path=release.BATCH_WORKFLOW, display_title=f'Nightly Test Batch (both) @ {basic.sha}',
                      status='queued')
        valid = dict(racing, id=12, status='in_progress')
        dismissed = dict(racing, status='completed', conclusion='cancelled')
        accepted = dict(valid, status='completed', conclusion='success')
        choose = [(run, False, False) for run in (racing, valid)]
        with patch.object(release, 'SuiteGate', side_effect=lambda *args: gates[args[-1]]), \
                patch.object(basic, 'matching_runs', return_value=choose), \
                patch.object(basic, 'attempt_jobs', return_value=[]), \
                patch.object(basic, 'passed', side_effect=lambda run: run == accepted), \
                patch.object(basic, 'report') as report, \
                patch.object(basic, 'dispatch') as dispatch, \
                patch.object(gates['feature'], 'matching_runs', return_value=[(accepted, False, False)]), \
                patch.object(gates['feature'], 'passed', return_value=True), \
                patch.object(gates['feature'], 'report'), \
                patch.object(release, 'read_json', side_effect=[dismissed, accepted]), \
                patch.object(release.time, 'sleep'):
            release.require_suites('o/r', 'main', basic.sha, Path('/unused'))
        self.assertEqual([call.args for call in report.call_args_list],
                         [('Waiting for', racing), ('Waiting for', valid), ('Passed', accepted)])
        dispatch.assert_not_called()

    def test_shared_deadline_is_not_reset_between_suites(self):
        budget = 345 * 60
        clock = 0
        class Fake:
            runs = 'runs'
            def __init__(self, repo, branch, sha, summary, lane): self.lane = lane
            def matching_runs(self): return []
            def dispatch(self):
                nonlocal clock
                if self.lane == 'feature':
                    clock = budget - 1
                return {'id': self.lane}
            def first_attempt(self, run): return run
            def matches(self, run): return True
            def passed(self, run): return True
            def report(self, action, run):
                nonlocal clock
                if action == 'Passed':
                    clock = budget
        def poll(endpoint):
            self.assertEqual(endpoint, 'runs/basic', 'the second suite polled after the shared deadline')
            return {'status': 'completed'}
        with patch.object(release, 'SuiteGate', Fake), patch.object(release.time, 'monotonic',
                side_effect=lambda: clock), patch.object(release, 'read_json', side_effect=poll) as read:
            with self.assertRaisesRegex(RuntimeError, 'shared budget'):
                release.require_suites('o/r', 'main', 'a'*40, Path('/unused'))
        read.assert_called_once_with('runs/basic')

    def test_partial_wrong_source_and_rerun_cannot_supply_complete_evidence(self):
        gate=release.SuiteGate('o/r','main','a'*40,Path('/unused'),'feature')
        run=dict(id=1,run_attempt=1,event='workflow_dispatch',head_branch='main',
                 path=chain.FEATURE,display_title=gate.title,status='completed',conclusion='success')
        with patch.object(gate,'attempt_jobs',return_value=[{'name':'verify-full-feature','conclusion':'success'}]):
            self.assertTrue(gate.passed(run))
            for change in (dict(run_attempt=2),dict(display_title='Nightly Feature Test (partial)'),
                           dict(display_title=gate.title.replace('a'*40,'b'*40)),dict(path=chain.BASIC)):
                self.assertFalse(gate.passed(dict(run,**change)))


if __name__ == '__main__':
    unittest.main()
