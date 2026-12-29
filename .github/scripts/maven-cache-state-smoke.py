"""Exercise publication conflicts and cache integrity without network access."""
import base64
import copy
import importlib.util
import hashlib
import json
from io import BytesIO
from urllib.error import HTTPError
import os
from pathlib import Path
import tempfile
import unittest
import subprocess
import sys
import xml.etree.ElementTree as ET
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('maven_state', Path(__file__).with_name('maven-cache-state.py'))
state = importlib.util.module_from_spec(spec)
spec.loader.exec_module(state)


class StateTest(unittest.TestCase):
    def test_optional_seed_only_tolerates_temporary_read_failures(self):
        with patch.dict(os.environ, {'GITHUB_REPOSITORY': 'test/repo'}), patch.object(state, 'outputs') as output:
            for error in (subprocess.TimeoutExpired(['gh'], 30),
                          subprocess.CalledProcessError(1, ['gh'], stderr='unavailable (HTTP 503)')):
                with patch.object(state, 'read', side_effect=error):
                    with patch('sys.argv', ['state.py', 'read', '--optional-seed']):
                        state.main()
                        self.assertEqual(output.call_args.args[0]['current-key'], '')
                        self.assertEqual(output.call_args.args[0]['previous-key'], '')
                    for command in (['read'], ['promote', '--optional-seed']):
                        with patch('sys.argv', ['state.py', *command]), self.assertRaises(type(error)):
                            state.main()
            for error in (ValueError('invalid digest'),
                          subprocess.CalledProcessError(1, ['gh'], stderr='response mentions timeout (HTTP 403)')):
                with patch.object(state, 'read', side_effect=error), patch(
                        'sys.argv', ['state.py', 'read', '--optional-seed']), self.assertRaises(type(error)):
                    state.main()

    def test_corruption_and_untracked_files_are_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'repository').mkdir()
            artifact = root / 'repository/a.jar'
            artifact.write_bytes(b'complete')
            manifest = root / 'manifest.json'
            manifest.write_text(json.dumps({'schema': 1, 'files': {'a.jar': hashlib.sha256(b'complete').hexdigest()}}))
            digest = hashlib.sha256(manifest.read_bytes()).hexdigest()
            state.verify(root, digest)
            artifact.write_bytes(b'truncated')
            with self.assertRaisesRegex(ValueError, 'inventory'):
                state.verify(root, digest)
            artifact.write_bytes(b'complete')
            (root / 'repository/extra.jar').write_bytes(b'unknown')
            with self.assertRaisesRegex(ValueError, 'inventory'):
                state.verify(root, digest)

    def test_stale_writer_never_writes(self):
        with patch.object(state, 'read', return_value=('b' * 40, {})), patch.object(state.chain, 'write_api') as write:
            with self.assertRaisesRegex(ValueError, 'advanced'):
                state.write('owner/repo', 'a' * 40, {})
            write.assert_not_called()

    def test_compare_and_update_is_non_forced_and_parent_bound(self):
        content = {'schema': 1, 'current': None, 'previous': None, 'withdrawn': []}
        with patch.object(state, 'read', side_effect=[('a' * 40, {}), ('d' * 40, content)]), patch.object(state.chain, 'write_api', side_effect=[{'sha': 'b' * 40}, {'sha': 'c' * 40}, {'sha': 'd' * 40}]) as write, patch.object(state.subprocess, 'run') as update:
            state.write('owner/repo', 'a' * 40, content)
            self.assertEqual(write.call_args_list[2].args[2]['parents'], ['a' * 40])
            self.assertFalse(json.loads(update.call_args.kwargs['input'])['force'])
            self.assertIn('PATCH', update.call_args.args[0])

    def test_allow_safe_advance_of_main_and_refuse_divergence(self):
        with patch.object(state.chain, 'api', side_effect=[{'status': 'ahead'}, {'status': 'diverged'}]):
            state.require_main_ancestor('owner/repo', 'a' * 40, 'b' * 40, 'unexpected source')
            with self.assertRaisesRegex(ValueError, 'unexpected source'):
                state.require_main_ancestor('owner/repo', 'a' * 40, 'b' * 40, 'unexpected source')

    def test_publication_requires_the_branch_rules(self):
        with patch.object(state.chain, 'api', side_effect=[[], [{'type': 'deletion'}, {'type': 'non_fast_forward'}]]):
            with self.assertRaisesRegex(ValueError, 'Protect ci/'):
                state.require_protected_ref('owner/repo')
            state.require_protected_ref('owner/repo')

    def test_manual_pilot_creates_the_first_reference(self):
        source = 'a' * 40
        new_head = 'd' * 40
        key = 'maven-dependencies-v1-pilot'
        digest = 'b' * 64
        empty = {'schema': 1, 'current': None, 'previous': None, 'withdrawn': []}
        verified = {**empty, 'current': {'key': key, 'digest': digest, 'source_sha': source}}
        environment = {
            'GITHUB_REPOSITORY': 'owner/repo',
            'GITHUB_REF': 'refs/heads/main',
            'GITHUB_EVENT_NAME': 'workflow_dispatch',
            'GITHUB_WORKFLOW_REF': 'owner/repo/.github/workflows/maven-dependency-cache.yml@refs/heads/main',
        }
        args = ['state.py', 'pilot', '--key', key, '--digest', digest, '--source-sha', source]
        with (
            patch.dict(os.environ, environment),
            patch.object(state, 'read', side_effect=[('', copy.deepcopy(empty)), ('', empty), (new_head, verified)]),
            patch.object(state.chain, 'api', side_effect=[{'default_branch': 'main'}, {'object': {'sha': source}}]),
            patch.object(state.chain, 'write_api', side_effect=[{'sha': source}, {'sha': source}, {'sha': new_head}]) as write,
            patch.object(state, 'require_protected_ref') as protection,
            patch.object(state.subprocess, 'run') as update,
            patch.object(state, 'outputs') as result,
            patch('sys.argv', args),
        ):
            state.main()

        protection.assert_not_called()
        self.assertEqual(write.call_args.args[2]['parents'], [])
        self.assertEqual(update.call_args.args[0], ['gh', 'api', '--method', 'POST', 'repos/owner/repo/git/refs', '--input', '-'])
        self.assertEqual(json.loads(update.call_args.kwargs['input']), {'ref': f'refs/{state.REF}', 'sha': new_head})
        result.assert_called_once_with({'head': new_head})

    def test_pilot_refuses_automatic_reusable_and_existing_reference(self):
        publisher = 'owner/repo/.github/workflows/maven-dependency-cache.yml@refs/heads/main'
        prewarm = 'owner/repo/.github/workflows/nightly-maven-prewarm.yml@refs/heads/main'
        for event, workflow, head in (
            ('push', publisher, ''),
            ('schedule', publisher, ''),
            ('workflow_dispatch', prewarm, ''),
            ('workflow_dispatch', publisher, 'a' * 40),
        ):
            environment = {
                'GITHUB_REPOSITORY': 'owner/repo',
                'GITHUB_REF': 'refs/heads/main',
                'GITHUB_EVENT_NAME': event,
                'GITHUB_WORKFLOW_REF': workflow,
            }
            with (
                self.subTest(event=event, workflow=workflow, head=head),
                patch.dict(os.environ, environment),
                patch.object(state, 'read', return_value=(head, {})),
                patch.object(state.chain, 'api', return_value={'default_branch': 'main'}),
                patch.object(state, 'write') as write,
                patch('sys.argv', ['state.py', 'pilot', '--head', head]),
            ):
                with self.assertRaisesRegex(ValueError, 'direct manual dispatch before the state ref exists'):
                    state.main()
                write.assert_not_called()

    def test_normal_initial_publication_still_checks_protection(self):
        source = 'a' * 40
        empty = {'schema': 1, 'current': None, 'previous': None, 'withdrawn': []}
        environment = {
            'GITHUB_REPOSITORY': 'owner/repo',
            'GITHUB_REF': 'refs/heads/main',
            'GITHUB_EVENT_NAME': 'push',
            'GITHUB_WORKFLOW_REF': 'owner/repo/.github/workflows/maven-dependency-cache.yml@refs/heads/main',
        }
        args = ['state.py', 'promote', '--key', 'maven-dependencies-v1-a', '--digest', 'a' * 64, '--source-sha', source]
        with (
            patch.dict(os.environ, environment),
            patch.object(state, 'read', return_value=('', empty)),
            patch.object(state.chain, 'api', side_effect=[{'default_branch': 'main'}, {'object': {'sha': source}}, []]),
            patch.object(state, 'write') as write,
            patch('sys.argv', args),
        ):
            with self.assertRaisesRegex(ValueError, 'Protect ci/'):
                state.main()
            write.assert_not_called()

    def test_rollback_withdraws_current_and_promote_refuses_it(self):
        a = {'key': 'maven-dependencies-v1-a', 'digest': 'a' * 64}
        b = {'key': 'maven-dependencies-v1-b', 'digest': 'b' * 64}
        original = {'schema': 1, 'current': b, 'previous': a, 'withdrawn': []}
        environment = {'GITHUB_REPOSITORY': 'owner/repo', 'GITHUB_REF': 'refs/heads/main', 'GITHUB_EVENT_NAME': 'workflow_dispatch', 'GITHUB_WORKFLOW_REF': 'owner/repo/.github/workflows/maven-dependency-cache.yml@refs/heads/main'}
        args = ['state.py', 'rollback', '--head', 'a' * 40, '--verified-key', a['key'], '--verified-digest', a['digest']]
        with patch.dict(os.environ, environment), patch.object(state, 'read', return_value=('a' * 40, copy.deepcopy(original))), patch.object(state.chain, 'api', return_value={'default_branch': 'main'}), patch.object(state, 'write') as write, patch.object(state, 'require_protected_ref'), patch('sys.argv', args):
            state.main()
            saved = write.call_args.args[2]
            self.assertEqual(saved['current'], a)
            self.assertEqual(saved['withdrawn'], [b['digest']])
        args = ['state.py', 'promote', '--head', 'a' * 40, '--key', b['key'], '--digest', b['digest'], '--source-sha', 'c' * 40]
        with patch.dict(os.environ, environment), patch.object(state, 'read', return_value=('a' * 40, saved)), patch.object(state.chain, 'api', return_value={'default_branch': 'main'}), patch('sys.argv', args):
            with self.assertRaisesRegex(ValueError, 'withdrawn'):
                state.main()


class ConnectorReleaseTest(unittest.TestCase):
    @staticmethod
    def load(name):
        spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(name + '.py'))
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    def test_verified_index_and_seed_cli_integrity(self):
        shared = self.load('shared-maven-repository')
        helper = self.load('nightly-maven-releases')
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            store = root / 'shared-maven-cache'
            repo = store / 'repository'
            item = 'org/example/new/2/new-2.jar'
            jar = repo / item
            jar.parent.mkdir(parents=True)
            jar.write_bytes(b'release')
            (jar.parent / '_remote.repositories').write_text(f'{jar.name}>{helper.KEY}=\n')
            shared.seal(store, {item: hashlib.sha256(jar.read_bytes()).hexdigest()})
            digest = shared.verify(store)
            index = root / 'verified-central-paths'
            env = root / 'env'
            evidence = root / 'origin.json'
            seed = evidence.with_suffix('.seed')
            settings = dict(os.environ, RUNNER_TEMP=directory, GITHUB_ENV=str(env),
                            MAVEN_CENTRAL_EVIDENCE=str(evidence))

            def check(script, args, error=None):
                result = subprocess.run([sys.executable, '-B', Path(__file__).with_name(script), *args],
                                        env=settings, capture_output=True, text=True, timeout=15)
                self.assertEqual(result.returncode, 1 if error else 0)
                self.assertEqual(result.stdout, '')
                if error:
                    self.assertEqual(result.stderr.splitlines()[-1], error)
                    self.assertNotIn('private-sentinel', result.stderr)
                    self.assertNotIn('https://', result.stderr)
                else:
                    self.assertEqual(result.stderr, '')

            verify = ['verify', '--root', store, '--digest', digest, '--central-paths']
            jar.write_bytes(b'https://private-sentinel.invalid')
            check('maven-cache-state.py', verify, 'Maven cache state failed: Maven cache file inventory mismatch')
            self.assertFalse(index.exists())
            self.assertFalse(env.exists())
            jar.write_bytes(b'release')
            check('maven-cache-state.py', verify)
            original = index.read_bytes()
            self.assertEqual(original, (item + '\n').encode())
            key, value = env.read_text().strip().split('=', 1)
            self.assertEqual(key, 'TAPSTATE_CENTRAL_PATHS_SHA256')
            self.assertEqual(value, hashlib.sha256(original).hexdigest())
            settings[key] = value
            index.write_bytes(b'https://private-sentinel.invalid')
            check('connector-maven-inputs.py', ['record-seed', repo], 'ValueError: Verified Central list changed')
            self.assertFalse(seed.exists())
            index.write_bytes(original)
            check('connector-maven-inputs.py', ['record-seed', repo])
            self.assertEqual(json.loads(seed.read_text()), [str(Path(item).with_name('_remote.repositories'))])

    def test_verified_generation_extends_exact_paths_only(self):
        from maven_repository_sources import public_origins, PUBLIC_REPOSITORIES

        inputs = self.load('connector-maven-inputs')
        shared = self.load('shared-maven-repository')
        helper = self.load('nightly-maven-releases')
        origin = next(k for k, url in public_origins().items() if url == PUBLIC_REPOSITORIES['central'])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repo = root / 'resolve'
            env = root / 'env'
            candidate = root / 'candidate'
            evidence = root / 'evidence'
            new = 'org/example/first-release/1/first-release-1.jar'
            mixed = 'org/example/mixed/1/mixed-1.jar'
            seeded = 'org/example/seed/1/seed-1.jar'
            def put(name, keys):
                path = repo / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b'release')
                with (path.parent / '_remote.repositories').open('a') as marker:
                    for key in keys:
                        print(f'{path.name}>{key}=', file=marker)

            put(seeded, [origin])
            self.assertIsNone(helper.central_fallback(Path(new), 404))
            with patch.dict(os.environ, {'CONNECTOR_MAVEN_PUBLIC_INPUTS': 'true',
                                         'RUNNER_TEMP': directory, 'GITHUB_ENV': str(env),
                                         'MAVEN_CENTRAL_EVIDENCE': str(evidence)}):
                inputs.record_seed(repo)
                for item, keys in (
                    (new, [origin]), (mixed, [origin, 'private']),
                    (new.replace('.jar', '-private.jar'), [origin]),
                    ('org/example/other/1/other-1.jar', ['central']),
                    ('org/example/unknown/1/unknown-1.jar', [origin]),
                    ('io/tapdata/secret/1/secret-1.jar', [origin]),
                    ('io/tapstate/secret/1/secret-1.jar', [origin]),
                    ('org/example/foo/1-SNAPSHOT/foo-1-SNAPSHOT.jar', [origin]),
                ):
                    put(item, keys)
                with patch.object(inputs, 'snapshot_references', return_value=[]):
                    inputs.split(repo, root / 'stable', root / 'overlay')
                shared.collect(root / 'stable', candidate / 'repository')
                self.assertTrue((candidate / 'repository' / mixed).is_file())
                for exported in (root / 'stable', candidate / 'repository'):
                    marker = (exported / mixed).with_name('_remote.repositories')
                    self.assertEqual(marker.read_text().splitlines(), [f'{Path(mixed).name}>{origin}='])
                def run(*args):
                    with patch('sys.argv', ['shared', *map(str, args)]):
                        shared.main()
                run('seal', candidate)
                def export(store):
                    digest = shared.verify(store)
                    state.export_central_paths(*state.verify(store, digest))
                    index = root / 'verified-central-paths'
                    lines = index.read_text().splitlines()
                    index.unlink()
                    return lines
                self.assertEqual(export(candidate), [], 'Old generations lack public path evidence')
                declared = ''.join('<dependency><groupId>org.example</groupId>'
                                   f'<artifactId>{item}</artifactId><version>${{v}}</version></dependency>'
                                   for item in ('mixed', 'seed', 'other'))
                # Only the nested module declares the new plugin. A sibling's property must
                # not supply a version for the unknown dependency in that module.
                models = {
                    'pom.xml': '<modules><module>bom</module><module>apps</module></modules>',
                    'bom/pom.xml': '<properties><sibling>1</sibling></properties>',
                    'apps/pom.xml': '<modules><module>worker</module></modules>',
                    'apps/worker/pom.xml': (
                        '<properties><v>1</v></properties><build><plugins><plugin>'
                        '<groupId>org.example</groupId><artifactId>first-release</artifactId>'
                        '<version>${v}</version><dependencies>'
                        + declared
                        + '<dependency><groupId>org.example</groupId><artifactId>unknown</artifactId>'
                        '<version>${sibling}</version></dependency></dependencies></plugin></plugins></build>'),
                }
                def read_model(command):
                    revision, name = command[-1].split(':')
                    self.assertEqual(revision, 'a' * 40)
                    return f'<project>{models[name]}</project>'.encode()
                with patch.object(subprocess, 'check_output', side_effect=read_model):
                    run('seal', candidate, '--central-evidence', evidence, '--source-sha', 'a' * 40)
                    self.assertEqual(export(candidate), [new])
                    models['apps/worker/pom.xml'] = (
                        '<dependencies><dependency><groupId>org.example</groupId>'
                        '<artifactId>first-release</artifactId><version>1</version></dependency></dependencies>')
                    run('seal', candidate, '--central-evidence', evidence, '--source-sha', 'a' * 40)
                self.assertEqual(export(candidate), [new])
                self.assertNotIn(mixed, json.loads(evidence.read_text()))
                self.assertNotIn(seeded, json.loads(evidence.read_text()))
                store = root / 'merged'
                run('merge', candidate, store, '--seal')
                digest = shared.verify(store)
                args = ['state.py', 'verify', '--root', str(store), '--digest', digest, '--central-paths']
                with patch('sys.argv', args):
                    (store / 'repository' / new).write_bytes(b'corrupt')
                    with self.assertRaisesRegex(ValueError, 'inventory'):
                        state.main()
                    index = root / 'verified-central-paths'
                    self.assertFalse(index.exists())
                    (store / 'repository' / new).write_bytes(b'release')
                    state.main()
                self.assertEqual(index.read_text().splitlines(), [new])
                key, value = env.read_text().strip().splitlines()[-1].split('=')
                with patch.dict(os.environ, {key: value}):
                    helper.public_paths.cache_clear()
                    self.assertEqual(helper.central_fallback(Path(new), 404), helper.CENTRAL + new)
                    self.assertIsNone(helper.central_fallback(Path(new), 403))
                    for denied in (mixed, seeded, new.replace('.jar', '.pom'), new.replace('.jar', '-private.jar')):
                        self.assertIsNone(helper.central_fallback(Path(denied), 404))
                        mirror = helper.URL + denied
                        with patch.object(helper, 'urlopen', side_effect=HTTPError(
                                mirror, 404, 'missing', {}, BytesIO())) as request:
                            with self.assertRaises(HTTPError):
                                helper.fetch_release(Path(denied), root / 'denied')
                            request.assert_called_once_with(mirror, timeout=45)
                    metadata = Path('org/example/first-release/maven-metadata.xml')
                    self.assertEqual(helper.central_fallback(metadata, 404), helper.CENTRAL + str(metadata))
                    import shutil
                    shutil.copytree(store, root / 'shared-maven-cache')
                    connector = root / 'connectors'
                    seed = root / 'connector-seed'
                    for path in helper.releases(store / 'repository', helper.KEY):
                        helper.copy_release(store / 'repository', seed, path, 'central')
                    receipt = root / 'receipt'
                    helper.inventory(seed, receipt)
                    with patch.object(helper, 'urlopen', side_effect=AssertionError('Unexpected request')):
                        helper.publish(receipt, connector / 'repository', store / 'repository')
                    run('seal', connector, '--previous', store / 'repository')
                    run('merge', candidate, connector, root / 'refreshed', '--seal')
                    index.unlink()
                    self.assertEqual(export(root / 'refreshed'), [new])
                    index.write_text(new + '\n')
                    (connector / 'repository' / new).write_bytes(b'changed')
                    run('seal', connector, '--previous', store / 'repository')
                    self.assertNotIn('centralPaths', json.loads((connector / 'manifest.json').read_text()))
                    inputs.record_seed(repo)
                    self.assertNotIn(new, json.loads(evidence.with_suffix('.seed').read_text()))
                    (repo / new).write_bytes(b'changed')
                    inputs.record_seed(repo)
                    self.assertIn(new, json.loads(evidence.with_suffix('.seed').read_text()))
                    index.write_text('org/example/secret/1/secret-1.jar\n')
                    helper.public_paths.cache_clear()
                    with self.assertRaisesRegex(ValueError, 'list changed'):
                        helper.central_fallback(Path(new), 404)
                index.unlink()
                legacy = root / 'legacy'
                shared.collect(candidate / 'repository', legacy / 'repository')
                run('seal', legacy)
                run('merge', candidate, legacy, root / 'conflict', '--seal')
                self.assertEqual(export(root / 'conflict'), [])

    def test_fresh_platform_approval_survives_matching_connector_receipt(self):
        import shutil

        shared = self.load('shared-maven-repository')
        helper = self.load('nightly-maven-releases')
        item = 'org/example/new/2/new-2.jar'
        source = 'a' * 40
        payload = b'new release'
        digest = hashlib.sha256(payload).hexdigest()

        class Response(BytesIO):
            headers = {}

            def geturl(self):
                return helper.URL + item

        for mode in ('clean', 'resume'):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as tmp, patch.dict(
                    os.environ, {'RUNNER_TEMP': tmp, 'GITHUB_ENV': tmp + '/env',
                                 'TAPSTATE_CENTRAL_PATHS_SHA256': ''}):
                root = Path(tmp)
                x64, arm, connector = candidates = [
                    root / ('maven-candidate-' + role) for role in ('X64', 'ARM64', 'connectors')]
                for candidate in candidates:
                    candidate.mkdir()
                    (candidate / 'source').write_text(source)
                receipt = root / 'receipt'
                receipt.write_text(json.dumps({item: digest}))
                previous = root / 'previous' if mode == 'resume' else None
                if previous:
                    previous.mkdir()
                helper.public_paths.cache_clear()
                self.assertIsNone(helper.central_fallback(Path(item), 404))
                with patch.object(helper, 'urlopen', return_value=Response(payload)) as get:
                    helper.publish(receipt, connector / 'repository', previous)
                    get.assert_called_once_with(helper.URL + item, timeout=45)
                with patch('sys.argv', ['shared', 'seal', str(connector),
                                       *(['--previous', str(previous)] if previous else [])]):
                    shared.main()
                self.assertNotIn('centralPaths', json.loads((connector / 'manifest.json').read_text()))
                for platform in (x64, arm):
                    shutil.copytree(connector / 'repository', platform / 'repository')
                    shared.seal(platform, {item: digest})

                def eligible(label, sources=candidates):
                    target = root / label
                    args = ['shared', 'merge', *map(str, sources), str(target), '--seal',
                            '--source-sha', source, '--connector-receipt', str(receipt)]
                    with patch('sys.argv', args):
                        shared.main()
                    state.export_central_paths(*state.verify(target, shared.verify(target)))
                    key, value = (root / 'env').read_text().splitlines()[-1].split('=', 1)
                    with patch.dict(os.environ, {key: value}):
                        helper.public_paths.cache_clear()
                        self.assertIsNone(helper.central_fallback(Path(item), 403))
                        result = helper.central_fallback(Path(item), 404)
                        # Exercise the transfer as well as the policy decision on this exact generation.
                        for status in (403, 404):
                            with self.subTest(label=label, status=status):
                                mirror, upstream = helper.URL + item, helper.CENTRAL + item
                                miss = HTTPError(mirror, status, 'fixture', {}, BytesIO())
                                reply = Response(payload)
                                reply.geturl = lambda: upstream
                                target = root / 'download'
                                allowed = status == 404 and label in (
                                    'matching', 'only-maven-candidate-X64', 'only-maven-candidate-ARM64')
                                with patch.object(helper, 'urlopen', side_effect=[miss, reply]) as get:
                                    if allowed:
                                        self.assertTrue(helper.fetch_release(Path(item), target))
                                        self.assertEqual(target.read_bytes(), payload)
                                        target.unlink()
                                    else:
                                        with self.assertRaises(HTTPError) as caught:
                                            helper.fetch_release(Path(item), target)
                                        self.assertIs(caught.exception, miss)
                                        self.assertFalse(target.exists())
                                    self.assertEqual([call.args[0] for call in get.call_args_list],
                                                     [mirror, upstream] if allowed else [mirror])
                    (root / 'verified-central-paths').unlink()
                    return result

                self.assertEqual(eligible('matching'), helper.CENTRAL + item)
                self.assertIsNone(eligible('duplicate', [x64, x64, connector]))
                # Both platform candidates are required, but their build targets differ.
                absent = []
                for platform in (x64, arm):
                    other = root / 'unrelated' / platform.name
                    folder = other / 'repository/org/example/other/1'
                    folder.mkdir(parents=True)
                    (folder / 'other-1.jar').write_bytes(b'other')
                    (folder / '_remote.repositories').write_text(f'other-1.jar>{helper.KEY}=\n')
                    (other / 'source').write_text(source)
                    shared.seal(other, {})
                    absent.append(other)
                    self.assertIsNone(eligible('missing-' + platform.name, [platform, connector]))
                self.assertIsNone(eligible('connector-only', [*absent, connector]))
                for i, platform in enumerate((x64, arm)):
                    with self.subTest(carrier=platform.name):
                        partial = [*absent, connector]
                        partial[i] = platform
                        self.assertEqual(eligible('only-' + platform.name, partial), helper.CENTRAL + item)
                        shared.seal(platform, {})
                        self.assertIsNone(eligible('unapproved-' + platform.name, partial))
                        self.assertIsNone(eligible('veto-' + platform.name))
                        shared.seal(platform, {item: digest})
                receipt.write_text(json.dumps({item: '0' * 64}))
                self.assertIsNone(eligible('wrong-receipt'))
                receipt.write_text(json.dumps({item.replace('new-2.jar', 'new-2-tests.jar'): digest}))
                self.assertIsNone(eligible('wrong-path'))
                receipt.write_text(json.dumps({item: digest}))
                (arm / 'source').write_text('b' * 40)
                self.assertIsNone(eligible('different-revision'))
                (arm / 'source').write_text(source)
                marker = (connector / 'repository' / item).parent / '_remote.repositories'
                with marker.open('a') as stream:
                    print('new-2.jar>private=', file=stream)
                shared.seal(connector, {})
                self.assertIsNone(eligible('mixed-connector'))
                (connector / 'repository' / item).write_bytes(b'conflict')
                shared.seal(connector, {})
                with self.assertRaisesRegex(ValueError, 'Conflicting Maven artifact'):
                    eligible('conflict')
                self.assertFalse((root / 'conflict' / 'manifest.json').exists())

    def test_public_release_fallback(self):
        spec = importlib.util.spec_from_file_location(
            'releases', Path(__file__).with_name('nightly-maven-releases.py'))
        helper = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(helper)
        item = 'io/grpc/protoc-gen-grpc-java/1.43.0/protoc-gen-grpc-java-1.43.0.pom'
        mirror = helper.URL + item
        upstream = 'https://repo.maven.apache.org/maven2/' + item

        class Response(BytesIO):
            headers = {}

            def geturl(self):
                return upstream

        def missing(url=mirror, length=0):
            return HTTPError(url, 404, 'missing', {'Content-Length': str(length)}, BytesIO())

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            receipt = root / 'receipt'
            digest = hashlib.sha256(b'release').hexdigest()
            receipt.write_text(json.dumps({item: digest}))
            with patch.object(helper, 'urlopen', side_effect=[missing(), Response(b'release')]) as get:
                helper.publish(receipt, root / 'valid', None)
                self.assertEqual([call.args[0] for call in get.call_args_list], [mirror, upstream])
                self.assertEqual(list(helper.releases(root / 'valid', helper.KEY)), [Path(item)])
            for index, failures in enumerate((
                [missing(length=7)], [missing(upstream)], [missing(), missing(upstream)],
                [missing(), Response(b'corrupt')], [HTTPError(mirror, 302, 'redirect', {}, BytesIO())],
                [HTTPError(mirror, 403, 'forbidden', {}, BytesIO())],
                [HTTPError(mirror, 503, 'unavailable', {}, BytesIO()) for _ in range(3)],
            )):
                target = root / str(index)
                with patch.object(helper, 'urlopen', side_effect=failures) as get, patch.object(helper.time, 'sleep'):
                    with self.assertRaises((ValueError, HTTPError)):
                        helper.publish(receipt, target, None)
                    self.assertEqual([call.args[0] for call in get.call_args_list],
                                     [mirror, upstream] if len(failures) == 2 else [mirror] * len(failures))
                    self.assertEqual(list(helper.releases(target, helper.KEY)), [])
            for path in ('io/grpc/company-internal/1/company-internal-1.jar',
                         'io/grpc/protoc-gen-grpc-java/1.43.0/protoc-gen-grpc-java-1.43.0-private.jar',
                         'io/grpc/company-internal/maven-metadata.xml'):
                self.assertIsNone(helper.central_fallback(Path(path), 404))
            for path in ('org/apache/camel/camel-core/4.15.0/camel-core-4.15.0.jar',
                         'joda-time/joda-time/maven-metadata.xml'):
                self.assertEqual(helper.central_fallback(Path(path), 404), helper.CENTRAL + path)
            unknown = item.replace('io/grpc/', 'io/grpc/unknown/')
            receipt.write_text(json.dumps({unknown: digest}))
            with patch.object(helper, 'urlopen', side_effect=missing(helper.URL + unknown)) as get:
                with self.assertRaisesRegex(helper.PublicationTransferError,
                                            r'^Central mirror transfer failed for unverified release \(HTTP 404\)$'):
                    helper.publish(receipt, root / 'unknown', None)
                get.assert_called_once_with(helper.URL + unknown, timeout=45)
            for prefix in ('io/tapdata', 'io/tapstate', '../private', 'io/grpc?key=private'):
                receipt.write_text(json.dumps({item.replace('io/grpc', prefix): digest}))
                with patch.object(helper, 'urlopen') as get, self.assertRaises(ValueError):
                    helper.publish(receipt, root / 'denied', None)
                get.assert_not_called()

    def test_public_release_round_trip(self):
        spec = importlib.util.spec_from_file_location(
            'releases', Path(__file__).with_name('nightly-maven-releases.py'))
        helper = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(helper)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            settings = root / 'settings.xml'
            settings.write_text(
                '<settings xmlns="http://maven.apache.org/SETTINGS/1.0.0"><mirrors>'
                '<mirror><id>blocker</id><mirrorOf>external:http:*</mirrorOf></mirror>'
                '<mirror><id>stale</id><mirrorOf>central</mirrorOf></mirror>'
                '</mirrors></settings>')
            helper.configure(settings, settings)
            mirrors = ET.parse(settings).findall('.//{*}mirror')
            self.assertEqual([(m.findtext('{*}id'), m.findtext('{*}mirrorOf')) for m in mirrors],
                             [('central', 'central'), ('blocker', 'external:http:*')])
            self.assertEqual(mirrors[0].findtext('{*}url'), helper.URL)
            empty = root / 'empty.json'
            empty.write_text('{}')
            with self.assertRaisesRegex(ValueError, 'Missing connector release'):
                helper.publish(empty, root / 'empty', None)
            local = root / 'local'
            item = Path('org/example/tool/1/tool-1.pom')
            for name, origin in [
                    (item, 'central'), ('io/tapdata/pdk/1/pdk-1.jar', 'central'),
                    ('org/example/tool/1/tool-1.jar', 'private'),
                    ('org/example/tool/1/tool-1-installed.jar', ''),
                    ('org/example/tool/1-SNAPSHOT/tool-1-20261221.001100-1.jar', 'central')]:
                path = local / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b'release')
                with (path.parent / '_remote.repositories').open('a') as marker:
                    print(f'{path.name}>{origin}=', file=marker)
            receipt = root / 'receipt'
            helper.inventory(local, receipt)
            self.assertEqual(list(json.loads(receipt.read_text())), [str(item)])
            url = helper.URL + str(item)

            class Response(BytesIO):
                headers = {'Content-Length': '7'}

                def geturl(self):
                    return url

            store = root / 'store'
            with patch.object(helper, 'urlopen', side_effect=[
                    HTTPError(url, 429, 'limited', {}, None), Response(b'short'), Response(b'release')
            ]) as download, patch.object(helper.time, 'sleep'):
                helper.publish(receipt, store, None)
                self.assertEqual(download.call_count, 3)
            with patch.object(helper, 'urlopen', side_effect=AssertionError('unexpected transfer')):
                helper.publish(receipt, root / 'warm', store)
            with patch.object(helper, 'urlopen', return_value=Response(b'corrupt')):
                with self.assertRaisesRegex(ValueError, 'mismatch'):
                    helper.publish(receipt, root / 'bad', None)
            self.assertEqual(list(helper.releases(store, helper.KEY)), [item])
            helper.copy_release(store, root / 'seed', item, 'central')
            self.assertEqual((root / 'seed' / item).read_bytes(), b'release')
            self.assertEqual(list(helper.releases(root / 'seed', 'central')), [item])


if __name__ == '__main__':
    unittest.main()
