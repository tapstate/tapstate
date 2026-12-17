#!/usr/bin/env python3
"""Exercise candidate selection boundaries with independent Git and Java fixtures."""

import copy
from contextlib import redirect_stdout
import importlib.util
import io
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch


HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('candidate', HERE / 'ci-pr-test-candidate.py')
candidate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(candidate)


class CandidateScopeTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix='candidate-scope-smoke-')
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.git('init', '-q')
        self.git('config', 'user.name', 'Fixture')
        self.git('config', 'user.email', 'fixture@example.invalid')
        self.put('pom.xml', '<project><modules><module>app</module><module>e2e</module>'
                 '<module>runtime/engine</module></modules></project>')
        self.put('app/pom.xml', '<project><build><plugins><plugin><artifactId>maven-failsafe-plugin</artifactId>'
                 '<executions><execution><goals><goal>integration-test</goal></goals></execution></executions>'
                 '</plugin></plugins></build></project>')
        self.put('.github/ci-fast-integration.json', '[]')
        self.layout = {'schema': 1, 'e2e_shards': 2, 'rest_modules': {}, 'new_test_seconds': 1.0}
        self.put('.github/ci-fast-layout.json', json.dumps(self.layout))
        self.put('.github/workflows/ci.yml', 'jobs: {}')
        self.put('app/src/test/java/sample/OrdinaryTest.java', 'package sample; class OrdinaryTest { @Test void check() {} }')
        self.put('runtime/engine/pom.xml', '<project/>')
        self.put('runtime/engine/src/test/java/sample/EngineTest.java', 'package sample; class EngineTest { @Test void check() {} }')
        self.put('e2e/pom.xml', (self.root / 'app/pom.xml').read_text())
        for name in ('OneIT', 'TwoIT'):
            self.put(f'e2e/src/test/java/sample/{name}.java', f'package sample; class {name} {{ @Test void check() {{}} }}')
        integrations = [{'module': 'e2e', 'class': 'sample.' + name} for name in ('OneIT', 'TwoIT')]
        self.put('.github/ci-fast-integration.json', json.dumps(integrations))
        self.git('add', '.')
        self.git('commit', '-qm', 'Independent fixture')
        self.sha = self.git('rev-parse', 'HEAD').strip()
        test = {'module': 'app', 'kind': 'unit', 'class': 'sample.OrdinaryTest'}
        engine = {'module': 'runtime/engine', 'kind': 'unit', 'class': 'sample.EngineTest'}
        e2e = [dict(row, kind='it') for row in integrations]
        tests = [test, engine, *e2e]
        self.plan = {
            'schema': 1, 'source_sha': self.sha, 'selection': 'fast-reactor',
            'expected': tests, 'cohort_hash': self.cohort(tests), 'layout': self.layout,
            'layout_source': {'path': '.github/ci-fast-layout.json', 'legacy_defaults': False,
                             'sha256': candidate.hashlib.sha256((self.root / '.github/ci-fast-layout.json').read_bytes()).hexdigest()},
            'shards': [{'id': 'e2e-1', 'tests': [e2e[0]], 'required_exec': []},
                       {'id': 'e2e-2', 'tests': [e2e[1]], 'required_exec': []},
                       {'id': 'engine', 'tests': [engine], 'required_exec': ['runtime/engine/target/jacoco.exec']},
                       {'id': 'rest', 'tests': [test], 'required_exec': ['app/target/jacoco.exec']}],
        }

    def git(self, *args):
        return subprocess.check_output(['git', '-C', str(self.root), *args], text=True, stderr=subprocess.PIPE)

    def put(self, path, text):
        destination = self.root / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(text)

    @staticmethod
    def cohort(tests):
        keys = sorted(tuple(test[field] for field in ('module', 'kind', 'class')) for test in tests)
        return candidate.hashlib.sha256(json.dumps(keys).encode()).hexdigest()

    def test_pr_checkout_binds_advanced_base_and_receipt_parents(self):
        self.git('checkout', '-qb', 'pr')
        self.put('pr.txt', 'The PR change.\n')
        self.git('add', '.')
        self.git('commit', '-qm', 'PR change')
        head = self.git('rev-parse', 'HEAD').strip()
        self.git('checkout', '-qb', 'advanced-base', self.sha)
        self.put('base.txt', 'A concurrent base change.\n')
        self.git('add', '.')
        self.git('commit', '-qm', 'Advance the base')
        advanced = self.git('rev-parse', 'HEAD').strip()
        self.git('merge', '--no-ff', '-qm', 'Checkout merge', 'pr')
        checkout = self.git('rev-parse', 'HEAD').strip()
        tree = self.git('rev-parse', 'HEAD^{tree}').strip()
        event = {'event': 'pull_request', 'event_payload_complete': True,
                 'pull_request': {'number': 1, 'base_sha': self.sha, 'head_sha': head},
                 'checkout_sha': checkout, 'checkout_tree': tree, 'checkout_parents': [advanced, head]}
        baseline = self.plan | {'source_sha': checkout}
        for receipt in (event, {key: value for key, value in event.items() if key != 'checkout_parents'}):
            with self.subTest(receipt=receipt):
                inputs = candidate.resolve_inputs(self.root, receipt, baseline)
                self.assertEqual((self.sha, self.sha, advanced, checkout),
                                 tuple(inputs[key] for key in ('base', 'merge_base', 'checkout_base', 'source_read_sha')))
        with self.assertRaisesRegex(ValueError, 'parents differ from the event receipt'):
            candidate.resolve_inputs(self.root, event | {'checkout_parents': [self.sha, head]}, baseline)
        with self.assertRaisesRegex(ValueError, 'tree differs from the event receipt'):
            candidate.resolve_inputs(self.root, event | {'checkout_tree': '0' * 40}, baseline)
        wrong_head = dict(event['pull_request'], head_sha=advanced)
        with self.assertRaisesRegex(ValueError, 'neither PR head nor the PR merge checkout'):
            candidate.resolve_inputs(self.root, event | {'pull_request': wrong_head}, baseline)

    def test_archived_checkout_accepts_advanced_parent_only_with_head_tree(self):
        self.git('commit', '--allow-empty', '-qm', 'Advance the original base')
        advanced = self.git('rev-parse', 'HEAD').strip()
        head = self.sha
        tree = self.git('rev-parse', f'{head}^{{tree}}').strip()
        checkout = '0' * 40
        event = {'event': 'pull_request', 'event_payload_complete': True,
                 'pull_request': {'number': 1, 'base_sha': self.sha, 'head_sha': head},
                 'checkout_sha': checkout, 'checkout_tree': tree, 'checkout_parents': [advanced, head]}
        baseline = self.plan | {'source_sha': checkout}
        inputs = candidate.resolve_inputs(self.root, event, baseline)
        self.assertEqual(advanced, inputs['checkout_base'])
        self.assertEqual(head, inputs['source_read_sha'])
        self.assertEqual('archived_checkout_tree_equals_head_tree', inputs['checkout_evidence'])
        for invalid in ({'checkout_parents': None}, {'checkout_parents': [head, advanced]},
                        {'checkout_parents': ['invalid', head]}, {'checkout_tree': '1' * 40}):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                candidate.resolve_inputs(self.root, event | invalid, baseline)

    def test_baseline_rejects_tampered_cohort_duplicates_missing_source_and_union(self):
        inputs = {'source_read_sha': self.sha}
        self.assertEqual('source_rediscovered', candidate.baseline_evidence(self.root, inputs, self.plan)['status'])
        invalid = []
        bad = copy.deepcopy(self.plan)
        bad['cohort_hash'] = '0' * 64
        invalid.append(bad)
        bad = copy.deepcopy(self.plan)
        bad['expected'] *= 2
        bad['cohort_hash'] = self.cohort(bad['expected'])
        invalid.append(bad)
        bad = copy.deepcopy(self.plan)
        bad['expected'] = []
        bad['cohort_hash'] = self.cohort([])
        for shard in bad['shards']:
            shard.update(tests=[], required_exec=[])
        invalid.append(bad)
        bad = copy.deepcopy(self.plan)
        bad['shards'][-1].update(tests=[], required_exec=[])
        invalid.append(bad)
        for plan in invalid:
            with self.subTest(plan=plan), self.assertRaises(ValueError):
                candidate.baseline_evidence(self.root, inputs, plan)

    def test_baseline_includes_tracked_tests_hidden_by_export_attributes(self):
        self.put('.gitattributes', 'app/src/test/java/sample/OrdinaryTest.java export-ignore\n')
        self.git('add', '.gitattributes')
        self.git('commit', '-qm', 'Exclude a tracked test from archives')
        sha = self.git('rev-parse', 'HEAD').strip()
        baseline = self.plan | {'source_sha': sha}
        self.assertEqual('source_rediscovered',
                         candidate.baseline_evidence(self.root, {'source_read_sha': sha}, baseline)['status'])

    def test_commented_benchmark_command_does_not_prove_discovery(self):
        self.put('.github/workflows/ci.yml',
                 f'jobs:\n  catalog-scripts:\n    steps:\n      - name: Documentation\n'
                 f'        # run: {candidate.BENCHMARK_COMMAND}\n        run: echo documentation\n')
        self.git('commit', '-qam', 'Record a commented benchmark command')
        before = self.git('rev-parse', 'HEAD').strip()
        self.put('benchmarks/src/test/test_example.py',
                 'from unittest import TestCase\nclass Example(TestCase):\n def test_contract(self): pass\n')
        self.git('add', '.')
        self.git('commit', '-qm', 'Add a benchmark test')
        sha = self.git('rev-parse', 'HEAD').strip()
        inputs = {'merge_base': before, 'head': sha, 'source_read_sha': sha}
        *_, suite_present = candidate.analyze(self.root, inputs, self.plan, 'java')
        self.assertFalse(suite_present)

    def test_changed_shared_python_input_preserves_benchmark_suite_fallback(self):
        self.put('benchmarks/src/test/helpers.py', 'def fixture(): return 1\n')
        self.git('add', '.')
        self.git('commit', '-qm', 'Add a shared fixture')
        before = self.git('rev-parse', 'HEAD').strip()
        self.put('benchmarks/src/test/helpers.py', 'def fixture(): return 2\n')
        self.git('commit', '-qam', 'Change the fixture only')
        sha = self.git('rev-parse', 'HEAD').strip()
        inputs = {'merge_base': before, 'head': sha, 'source_read_sha': sha}
        _, _, _, fallbacks, _ = candidate.analyze(self.root, inputs, self.plan, 'java')
        self.assertIn('benchmark_suite', {row['scope'] for row in fallbacks})

    def test_method_source_provider_and_changed_ordinary_method_are_both_selected(self):
        code = '''class ProviderTest {
 @ParameterizedTest @MethodSource("values") void matrix(int value) {}
 static Object values() { return null; }
 @Test void ordinary() {}
}'''
        methods, _, fallback = candidate.java_candidates('java', 'ProviderTest.java', code, {3, 4})
        self.assertEqual({'matrix', 'ordinary'}, set(methods))
        self.assertEqual('', fallback)

    def test_external_or_inherited_parameter_source_requires_whole_class(self):
        for source in ('External#values', 'inheritedValues'):
            code = f'''class ProviderTest {{
 @ParameterizedTest @MethodSource("{source}") void matrix(int value) {{}}
 @Test void ordinary() {{}}
}}'''
            methods, _, fallback = candidate.java_candidates('java', 'ProviderTest.java', code, {3})
            self.assertEqual([], methods)
            self.assertIn('parameter providers', fallback)

    def test_class_external_fixture_keeps_nightly_consumer_and_connector_fallback(self):
        fixture = 'app/src/test/java/sample/SharedMySql.java'
        self.put(fixture, 'package sample; class SharedMySql { int value = 1; }')
        self.put('app/src/test/java/sample/BridgeTest.java',
                 'package sample; class BridgeTest { SharedMySql source; @Test void check() {} }')
        consumer = 'app/src/test/java/sample/RecoveryIT.java'
        self.put(consumer, 'package sample; @RequiresDocker class RecoveryIT { BridgeTest fixture; @Test void recover() {} }')
        self.git('add', '.')
        self.git('commit', '-qm', 'Add shared fixture and Nightly consumer')
        before = self.git('rev-parse', 'HEAD').strip()
        self.put(fixture, 'package sample; class SharedMySql { int value = 2; }')
        self.git('add', '.')
        self.git('commit', '-qm', 'Change only the shared fixture')
        after = self.git('rev-parse', 'HEAD').strip()
        inputs = {'merge_base': before, 'head': after, 'source_read_sha': after}
        selected, _, gaps, fallbacks, _ = candidate.analyze(self.root, inputs, self.plan, 'java')
        self.assertEqual(['sample.BridgeTest', 'sample.RecoveryIT'], [test['class'] for test in selected])
        fallback = next(item for item in fallbacks if item['scope'] == 'affected_java_modules_and_connector_scenarios')
        self.assertIn(consumer, fallback['integration_sources'])
        self.assertIn('existing_real_connector_profiles', fallback['required_execution_contexts'])
        self.assertTrue(any(gap.get('scope') == 'transitive_java_consumers' for gap in gaps))

    def test_changed_test_class_can_supply_another_test_fixture(self):
        fixture = 'app/src/test/java/sample/SeedTest.java'
        consumer = 'app/src/test/java/sample/ConsumerTest.java'
        self.put(fixture, 'package sample;\nclass SeedTest {\n static int seed() { return 1; }\n @Test void check() { seed(); }\n}')
        self.put(consumer, 'package sample; class ConsumerTest { @Test void check() { SeedTest.seed(); } }')
        self.git('add', '.')
        self.git('commit', '-qm', 'Share a fixture from a test class')
        before = self.git('rev-parse', 'HEAD').strip()
        self.put(fixture, (self.root / fixture).read_text().replace('return 1', 'return 2'))
        self.git('commit', '-qam', 'Change the shared fixture')
        after = self.git('rev-parse', 'HEAD').strip()
        inputs = {'merge_base': before, 'head': after, 'source_read_sha': after}
        selected, *_ = candidate.analyze(self.root, inputs, self.plan, 'java')
        self.assertIn(('sample.ConsumerTest', None), [(test['class'], test.get('method')) for test in selected])

    def test_changed_consumer_method_does_not_hide_production_impact(self):
        production = 'app/src/main/java/sample/Value.java'
        consumer = 'app/src/test/java/sample/ConsumerTest.java'
        self.put(production, 'package sample; class Value { int value = 1; }')
        self.put(consumer, 'package sample;\nclass ConsumerTest {\n'
                           ' @Test void observesValue() { new Value(); }\n'
                           ' @Test void unrelated() { int number = 1; }\n}')
        self.git('add', '.')
        self.git('commit', '-qm', 'Add distinct consumer methods')
        before = self.git('rev-parse', 'HEAD').strip()
        self.put(production, (self.root / production).read_text().replace('value = 1', 'value = 2'))
        self.put(consumer, (self.root / consumer).read_text().replace('number = 1', 'number = 2'))
        self.git('commit', '-qam', 'Change production and an unrelated test method')
        after = self.git('rev-parse', 'HEAD').strip()
        inputs = {'merge_base': before, 'head': after, 'source_read_sha': after}
        selected, *_ = candidate.analyze(self.root, inputs, self.plan, 'java')
        by_consumer = [test for test in selected if test['class'] == 'sample.ConsumerTest']
        self.assertEqual([None], [test.get('method') for test in by_consumer])
        self.assertEqual([production], by_consumer[0]['matched_source_paths'])

    def test_package_identity_ignores_comments(self):
        path = 'app/src/test/java/sample/RecoveryIT.java'
        code = '/*\npackage misleading;\n*/\npackage sample; class RecoveryIT {}'
        self.assertEqual('sample.RecoveryIT', candidate.java_identity(path, code)['class'])
        self.assertIsNone(candidate.java_identity(path, 'package sample class RecoveryIT {}'))

    def test_unicode_escaped_package_identity_is_unknown(self):
        path = 'app/src/test/java/sample/RecoveryIT.java'
        self.assertIsNone(candidate.java_identity(path, r'pack\u0061ge sample; class RecoveryIT {}'))
        self.assertEqual('RecoveryIT', candidate.java_identity(path, 'class RecoveryIT {}')['class'])
        self.put(path, r'pack\u0061ge sample; class RecoveryIT { @Test void recover() {} }')
        self.git('add', '.')
        self.git('commit', '-qm', 'Add escaped package integration test')
        after = self.git('rev-parse', 'HEAD').strip()
        selected, _, gaps, fallbacks, _ = candidate.analyze(
            self.root, {'merge_base': self.sha, 'head': after, 'source_read_sha': after}, self.plan, 'java')
        self.assertEqual([], selected)
        self.assertTrue(gaps)
        fallback = next(row for row in fallbacks if row.get('changed_path') == path)
        self.assertEqual(['app'], fallback['modules'])
        self.assertIn('existing_real_connector_profiles', fallback['required_execution_contexts'])

    def test_production_intermediary_reaches_cross_module_test(self):
        path = 'core/src/main/java/sample/Value.java'
        self.put(path, 'package sample; class Value { int value = 1; }')
        self.put('service/src/main/java/sample/Facade.java', 'package sample; class Facade { Value value; }')
        self.put('service/src/test/java/sample/FacadeIT.java',
                 'package sample; class FacadeIT { Facade facade; @Test void check() {} }')
        self.git('add', '.')
        self.git('commit', '-qm', 'Add production intermediary')
        before = self.git('rev-parse', 'HEAD').strip()
        self.put(path, (self.root / path).read_text().replace('value = 1', 'value = 2'))
        self.git('commit', '-qam', 'Change production input')
        after = self.git('rev-parse', 'HEAD').strip()
        selected, _, _, fallbacks, _ = candidate.analyze(
            self.root, {'merge_base': before, 'head': after, 'source_read_sha': after}, self.plan, 'java')
        self.assertIn('sample.FacadeIT', [test['class'] for test in selected])
        fallback = next(row for row in fallbacks if row.get('changed_path') == path)
        self.assertIn('service', fallback['modules'])
        self.assertEqual('unknown', fallback['module_scope'])
        self.assertEqual('all_java_modules_and_connector_scenarios', fallback['unresolved_scope'])

    def test_benchmark_step_condition_must_be_proven_enabled(self):
        for condition, expected in (('', True), ('true', True), ('${{ true }}', True),
                                    ('${{ false }}', False), ('false', False), ('success()', False)):
            with self.subTest(condition=condition):
                gate = f'        if: {condition}\n' if condition else ''
                workflow = ('jobs:\n  catalog-scripts:\n    steps:\n      - name: Benchmark\n'
                            + gate + f'        run: {candidate.BENCHMARK_COMMAND}\n')
                self.assertEqual(expected, candidate.has_benchmark_discovery(workflow))

    def test_benchmark_job_and_step_conditions_require_receipt_context(self):
        for job_guard in ('false', '${{ false }}', 'some.unknown', '${{ !inputs.release-sonar }}'):
            workflow = ('jobs:\n  catalog-scripts:\n'
                        f'    if: {job_guard}\n    steps:\n      - name: Benchmark\n'
                        "        if: needs.shard-plan.outputs.docs-only != 'true'\n"
                        f'        run: {candidate.BENCHMARK_COMMAND}\n')
            with self.subTest(job_guard=job_guard):
                self.assertFalse(candidate.has_benchmark_discovery(workflow))
                self.assertEqual(job_guard == '${{ !inputs.release-sonar }}',
                                 candidate.has_benchmark_discovery(workflow, pr_fast_reactor=True))

    def test_benchmark_working_directory_must_resolve_to_workspace(self):
        for directory, expected in (('.', True), ('${{ github.workspace }}', True), ('other', False)):
            for location in ('step', 'job', 'global'):
                with self.subTest(directory=directory, location=location):
                    outer = f'defaults:\n  run:\n    working-directory: {directory}\n' if location == 'global' else ''
                    job = f'    defaults:\n      run:\n        working-directory: {directory}\n' if location == 'job' else ''
                    step = f'        working-directory: {directory}\n' if location == 'step' else ''
                    workflow = (outer + 'jobs:\n  catalog-scripts:\n' + job
                                + '    steps:\n      - name: Benchmark\n' + step
                                + f'        run: {candidate.BENCHMARK_COMMAND}\n')
                    self.assertEqual(expected, candidate.has_benchmark_discovery(workflow))
        workflow = ('jobs:\n  unrelated:\n    steps:\n      - run: echo other\n'
                    '        working-directory: other\n  catalog-scripts:\n    steps:\n'
                    f'      - run: {candidate.BENCHMARK_COMMAND}\n')
        self.assertTrue(candidate.has_benchmark_discovery(workflow))
        self.assertFalse(candidate.has_benchmark_discovery(
            workflow + 'defaults:\n  run:\n    working-directory: other\n'))
        outer = 'defaults:\n  run:\n    working-directory: other\njobs:\n  catalog-scripts:\n'
        run = f'        run: {candidate.BENCHMARK_COMMAND}\n'
        for job, step, expected in (
            ('', '        working-directory: "."\n', True),
            ("    defaults:\n      run:\n        working-directory: '.'\n", '', True),
            ('    defaults:\n      run:\n        working-directory: .\n',
             '        working-directory: elsewhere\n', False),
        ):
            with self.subTest(job=job, step=step):
                self.assertEqual(expected, candidate.has_benchmark_discovery(
                    outer + job + '    steps:\n      - name: Benchmark\n' + step + run))

    def test_benchmark_discovery_requires_package_ancestors(self):
        workflow = ('jobs:\n  catalog-scripts:\n    steps:\n'
                    f'      - run: {candidate.BENCHMARK_COMMAND}\n')
        self.put('.github/workflows/ci.yml', workflow)
        self.git('commit', '-qam', 'Enable benchmark discovery')
        before = self.git('rev-parse', 'HEAD').strip()
        path = 'benchmarks/src/test/sub/test_example.py'
        self.put(path, 'from unittest import TestCase\nclass Example(TestCase):\n def test_contract(self): pass\n')
        self.git('add', '.')
        self.git('commit', '-qm', 'Add nested test without package')
        for packaged in (False, True):
            if packaged:
                self.put('benchmarks/src/test/sub/__init__.py', '')
                self.git('add', '.')
                self.git('commit', '-qm', 'Make nested test discoverable')
            after = self.git('rev-parse', 'HEAD').strip()
            selected, _, _, _, present = candidate.analyze(
                self.root, {'merge_base': before, 'head': after, 'source_read_sha': after}, self.plan, 'java')
            report = candidate.compare(self.plan, selected, present, None)
            self.assertEqual(packaged, selected[0]['benchmark_package_path_present'])
            self.assertEqual({'baseline_python_scope_unknown': 1}, report['candidate_relations'])
            self.assertTrue(report['baseline_benchmark_suite']['defined'])

    def test_configured_benchmark_discovery_does_not_prove_method_membership(self):
        workflow = ('jobs:\n  catalog-scripts:\n    steps:\n'
                    f'      - run: {candidate.BENCHMARK_COMMAND}\n')
        self.put('.github/workflows/ci.yml', workflow)
        self.git('commit', '-qam', 'Enable benchmark discovery')
        before = self.git('rev-parse', 'HEAD').strip()
        path = 'benchmarks/src/test/test_example.py'
        test = ('import unittest\nclass Example(unittest.TestCase):\n'
                '    def test_contract(self):\n        self.assertTrue(True)\n')
        for hook, count in (('', 1), ('\ndef load_tests(loader, tests, pattern):\n    return unittest.TestSuite()\n', 0)):
            with self.subTest(discovered_count=count):
                self.put(path, test + hook)
                self.git('add', path)
                self.git('commit', '-qm', 'Set the benchmark collection behavior')
                after = self.git('rev-parse', 'HEAD').strip()
                command = ['python3', '-B', '-c', 'import unittest; '
                           'print(unittest.defaultTestLoader.discover("benchmarks/src/test").countTestCases())']
                self.assertEqual(count, int(subprocess.check_output(command, cwd=self.root, text=True)))
                inputs = {'merge_base': before, 'head': after, 'source_read_sha': after}
                selected, _, gaps, fallbacks, present = candidate.analyze(self.root, inputs, self.plan, 'java')
                report = candidate.compare(self.plan, selected, present, count)
                self.assertEqual(['test_contract'], [entry['method'] for entry in selected])
                self.assertEqual({'baseline_python_scope_unknown': 1}, report['candidate_relations'])
                self.assertEqual(count, report['baseline_benchmark_suite']['historical_test_count'])
                self.assertEqual('unverified', report['baseline_benchmark_suite']['per_candidate_membership'])
                self.assertIn('benchmark_suite', {item['scope'] for item in fallbacks})
                self.assertTrue(any(item.get('path') == path and 'per-case' in item['reason'] for item in gaps))

    def test_changed_previous_import_binding_requires_whole_class(self):
        old = ('import static a.A.value;\nimport static b.B.*;\nclass BindingTest {\n'
               ' @Test void unchanged() { value(); }\n @Test void changed() { int count = 1; }\n}')
        new = old.replace('a.A.value', 'a.A.other').replace('count = 1', 'count = 2')
        methods, _, fallback = candidate.java_candidates(
            'java', 'BindingTest.java', new, {1, 5}, previous_code=old, previous_lines={1, 5})
        self.assertEqual([], methods)
        self.assertTrue(fallback)

    def test_previous_helper_binding_controls_whole_class_in_git_diff(self):
        path = 'app/src/test/java/sample/BindingTest.java'
        original = ('package sample;\nclass BindingTest extends BaseTest {\n'
                    ' int value() { return 1; }\n @Test void changed() { verify(1); }\n'
                    ' @Test void usesHelper() { verify(value()); }\n @Test void unrelated() { verify(3); }\n}\n')
        self.put(path, original)
        self.git('add', '.')
        self.git('commit', '-qm', 'Add a test with a local helper override')
        before = self.git('rev-parse', 'HEAD').strip()
        for message, text, methods in (
            ('Change only the helper body', original.replace('return 1', 'return 2'), ['usesHelper']),
            ('Remove the helper override and change an adjacent test',
             original.replace(' int value() { return 1; }\n', '').replace('verify(1)', 'verify(2)'), [None]),
        ):
            with self.subTest(message=message):
                self.put(path, text)
                self.git('commit', '-qam', message)
                after = self.git('rev-parse', 'HEAD').strip()
                inputs = {'merge_base': before, 'head': after, 'source_read_sha': after}
                candidates, *_ = candidate.analyze(self.root, inputs, self.plan, 'java')
                self.assertEqual(methods, [row.get('method') for row in candidates if row['class'] == 'sample.BindingTest'])

    def test_baseline_class_overlaps_a_single_example(self):
        baseline_class = {'module': 'e2e', 'kind': 'it', 'class': 'sample.PublishedExamplesIT'}
        example = baseline_class | {'example': 'examples/sample/spec.e2e.yml'}
        report = candidate.compare({'expected': [baseline_class]}, [example], False, None)
        self.assertEqual({'covered_by_existing_class': 1}, report['candidate_relations'])
        self.assertEqual(0, report['baseline_reactor_selectors_outside_candidate_count'])
        inverse = candidate.compare({'expected': [example]}, [baseline_class], False, None)
        self.assertEqual({'broader_than_existing_example_selection': 1}, inverse['candidate_relations'])
        self.assertEqual(0, inverse['baseline_reactor_selectors_outside_candidate_count'])

    def test_removed_lifecycle_role_forces_whole_class_in_git_diff(self):
        path = 'app/src/test/java/sample/SetupTest.java'
        before_source = ('package sample;\nclass SetupTest {\n @BeforeEach void seed() {}\n'
                         ' @Test void changed() { int value = 1; }\n @Test void unaffectedLine() {}\n}')
        self.put(path, before_source)
        self.git('add', '.')
        self.git('commit', '-qm', 'Add lifecycle fixture')
        before = self.git('rev-parse', 'HEAD').strip()
        self.put(path, before_source.replace('@BeforeEach', '@Deprecated').replace('value = 1', 'value = 2'))
        self.git('commit', '-qam', 'Remove lifecycle role')
        after = self.git('rev-parse', 'HEAD').strip()
        inputs = {'merge_base': before, 'head': after, 'source_read_sha': after}
        selected, *_ = candidate.analyze(self.root, inputs, self.plan, 'java')
        self.assertEqual([('sample.SetupTest', None)], [(row['class'], row.get('method')) for row in selected])

    def test_shared_field_or_indirect_lifecycle_keeps_whole_class(self):
        for code, dirty, reason in (
            ('class FixtureTest {\n int value = 3; @Test void changed() {}\n @Test void reads() { use(value); }\n}',
             {2}, 'whole class'),
            ('class FixtureTest {\n int value; @BeforeEach void setup() { value = seed(); }\n'
             ' int seed() { return 3; }\n @Test void direct() { seed(); }\n @Test void indirect() { use(value); }\n}',
             {3}, 'lifecycle or constructor'),
        ):
            with self.subTest(code=code):
                methods, _, fallback = candidate.java_candidates('java', 'FixtureTest.java', code, dirty)
                self.assertEqual([], methods)
                self.assertIn(reason, fallback)

    def test_changed_helper_reaching_untouched_field_initializer_keeps_whole_class(self):
        code = ('class FixtureTest {\n private final int value = build();\n'
                ' int build() { return 3; }\n @Test void direct() { build(); }\n'
                ' @Test void indirect() { use(value); }\n}')
        methods, _, fallback = candidate.java_candidates('java', 'FixtureTest.java', code, {3, 4})
        self.assertEqual([], methods)
        self.assertIn('shared initializer', fallback)

    def test_previous_source_without_changed_lines_falls_back_without_crashing(self):
        self.put('Before.java', 'class FixtureTest { @BeforeEach void setup() {} @Test void check() {} }')
        self.put('After.java', 'class FixtureTest { @Deprecated void setup() {} @Test void check() {} }')
        result = subprocess.run(['java', str(HERE / 'JavaTestImpact.java'), str(self.root / 'After.java'),
                                 str(self.root / 'Before.java')], input='1\n', text=True, capture_output=True)
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn('fallback\t', result.stdout)

    def test_ordinary_method_edit_still_selects_only_its_test(self):
        code = 'class FixtureTest {\n @Test void changed() {}\n @Test void other() {}\n}'
        methods, _, fallback = candidate.java_candidates('java', 'FixtureTest.java', code, {2})
        self.assertEqual(['changed'], methods)
        self.assertEqual('', fallback)

    def test_custom_lifecycle_annotation_requires_conservative_fallback(self):
        old = ('class FixtureTest {\n @Reset void setup() {}\n'
               ' @Test void changed() {}\n @Test void other() {}\n}')
        new = old.replace('@Reset', '@Deprecated')
        for current, prior in ((old, None), (new, old)):
            with self.subTest(prior=prior):
                methods, _, fallback = candidate.java_candidates(
                    'java', 'FixtureTest.java', current, {2, 3}, previous_code=prior, previous_lines={2, 3})
                self.assertEqual([], methods)
                self.assertTrue(fallback)

    def test_unchanged_nested_helper_preserves_indirect_test(self):
        code = ('class FixtureTest {\n static int seed() { return 3; }\n'
                ' static class Helper { static int value() { return seed(); } }\n'
                ' @Test void direct() { seed(); }\n @Test void indirect() { Helper.value(); }\n}')
        methods, _, fallback = candidate.java_candidates('java', 'FixtureTest.java', code, {2, 4})
        self.assertEqual([], methods)
        self.assertTrue(fallback)

    def test_replacing_a_previous_shared_field_requires_class_fallback(self):
        before = ('class FixtureTest extends Parent {\n int value = 3;\n'
                  ' @Test void indirect() { use(value); }\n}')
        after = before.replace('int value = 3;', '@Test void added() {}')
        methods, _, fallback = candidate.java_candidates(
            'java', 'FixtureTest.java', after, {2}, previous_code=before, previous_lines={2})
        self.assertEqual([], methods)
        self.assertTrue(fallback)

    def test_unreadable_or_malformed_inputs_still_emit_fallback(self):
        for event, baseline in ((None, '{}'), ('{', '{}'), ('{}', None), ('{}', '{')):
            with self.subTest(event=event, baseline=baseline):
                for file, content in (('event.json', event), ('baseline.json', baseline)):
                    if content is None:
                        (self.root / file).unlink(missing_ok=True)
                    else:
                        self.put(file, content)
                args = ['candidate', '--event-inputs', str(self.root / 'event.json'),
                        '--baseline-plan', str(self.root / 'baseline.json')]
                with patch('sys.argv', args), redirect_stdout(io.StringIO()) as output:
                    candidate.main()
                report = json.loads(output.getvalue())
                self.assertEqual('unavailable', report['candidate_analysis']['status'])
                self.assertEqual('baseline_unverified', report['comparison']['status'])
                self.assertEqual('existing_required_ci', report['fallback_ranges'][0]['scope'])
                self.assertEqual(baseline is not None, 'baseline_plan_sha256' in report)

    def test_report_distinguishes_analysis_failure_from_annotation_failure(self):
        self.put('event.json', '{}')
        self.put('baseline.json', json.dumps(self.plan))
        args = ['candidate', '--event-inputs', str(self.root / 'event.json'),
                '--baseline-plan', str(self.root / 'baseline.json'),
                '--classification', str(self.root / 'classification.json')]
        selection = self.plan['expected'][0] | {'path': 'app/src/test/java/demo/OrdinaryTest.java'}
        with patch('sys.argv', args), patch.object(candidate, 'resolve_inputs', return_value={}), \
                patch.object(candidate, 'baseline_evidence', return_value={'status': 'source_rediscovered'}):
            for classification in (None, 'malformed', '{"assignments":[{}]}'):
                if classification is not None:
                    self.put('classification.json', classification)
                with patch.object(candidate, 'analyze', return_value=([selection], [], [], [], False)), \
                        redirect_stdout(io.StringIO()) as output:
                    candidate.main()
                report = json.loads(output.getvalue())
                self.assertEqual('unavailable', report['nightly_annotation']['status'])
                self.assertEqual([selection], report['candidate_plan']['selectors'])
                self.assertEqual({'same_selector': 1}, report['comparison']['candidate_relations'])
            with patch.object(candidate, 'analyze', side_effect=OSError('Unavailable tree')), \
                    redirect_stdout(io.StringIO()) as output:
                candidate.main()
            failed = json.loads(output.getvalue())
            self.assertEqual('source_rediscovered', failed['baseline_evidence']['status'])
            self.assertEqual('candidate_analysis_unavailable', failed['comparison']['status'])
            self.assertNotIn('baseline_reactor_selectors_outside_candidate_count', failed['comparison'])
            with patch.object(candidate, 'analyze', return_value=([], [], [], [], False)), \
                    redirect_stdout(io.StringIO()) as output:
                candidate.main()
            self.assertEqual(len(self.plan['expected']), json.loads(output.getvalue())['comparison']
                             ['baseline_reactor_selectors_outside_candidate_count'])


if __name__ == '__main__':
    unittest.main()
