#!/usr/bin/env python3
"""Exercise candidate selection boundaries with independent Git and Java fixtures."""

import copy
import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import unittest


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
        self.put('app/src/test/java/sample/Bridge.java', 'package sample; class Bridge { SharedMySql source; }')
        consumer = 'app/src/test/java/sample/RecoveryIT.java'
        self.put(consumer, 'package sample; @RequiresDocker class RecoveryIT { Bridge fixture; @Test void recover() {} }')
        self.git('add', '.')
        self.git('commit', '-qm', 'Add shared fixture and Nightly consumer')
        before = self.git('rev-parse', 'HEAD').strip()
        self.put(fixture, 'package sample; class SharedMySql { int value = 2; }')
        self.git('add', '.')
        self.git('commit', '-qm', 'Change only the shared fixture')
        after = self.git('rev-parse', 'HEAD').strip()
        inputs = {'merge_base': before, 'head': after, 'source_read_sha': after}
        selected, _, gaps, fallbacks, _ = candidate.analyze(self.root, inputs, self.plan, 'java')
        self.assertEqual(['sample.RecoveryIT'], [test['class'] for test in selected])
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


if __name__ == '__main__':
    unittest.main()
