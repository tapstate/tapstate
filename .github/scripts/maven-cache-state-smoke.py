"""Exercise publication conflicts and cache integrity without network access."""
import base64
import copy
import importlib.util
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('maven_state', Path(__file__).with_name('maven-cache-state.py'))
state = importlib.util.module_from_spec(spec)
spec.loader.exec_module(state)


class StateTest(unittest.TestCase):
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


if __name__ == '__main__':
    unittest.main()
