"""Verify Cloud target, hosted store, generation, and installed artifact binding."""

from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from cloud_deployment import CloudDeployment, main
from deployment import create_deployment, write_private
from plan import ContractError, read_json
from request import CONFIG_PATH


BACKEND = 'a' * 40
COMPONENTS = dict.fromkeys(('backend', 'web', 'console', 'control-plane', 'runtime'), BACKEND)
DIGEST = 'sha256:' + 'b' * 64
ARTIFACT = {'product_version': BACKEND, 'image_digest': DIGEST, 'components': COMPONENTS,
            'connector_digests': {'mysql': 'sha256:' + 'c' * 64}, 'producer': None}
RECORD = {'environment': 'cloud-e2e', 'profile': 'cloud', 'deployment_id': 'cloud-1', 'generation': 'first',
          'product_version': BACKEND, 'image_digest': DIGEST, 'components': COMPONENTS, 'healthy': True}
OBSERVATION = {'organization_id': 'd' * 24, 'cluster_id': 'e' * 24,
               'hosted_atlas_binding_sha256': 'f' * 64, 'deployment': RECORD}


class CloudDeploymentTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.helper = self.root / 'operator'
        self.helper.write_text('#!/bin/sh\nexit 0\n')
        self.helper.chmod(0o755)
        self.receipt = self.root / 'artifact.json'
        write_private(self.receipt, ARTIFACT)
        self.configuration = {
            'environment': 'cloud-e2e', 'profile': 'cloud', 'nonproduction': True, 'exclusive': True,
            'organization_id': OBSERVATION['organization_id'], 'cluster_id': OBSERVATION['cluster_id'],
            'hosted_atlas_binding_sha256': OBSERVATION['hosted_atlas_binding_sha256'],
            'provider_command': [str(self.helper), '--provider'],
            'observer_command': [str(self.helper), '--read-only'],
            'artifact_receipts': [str(self.receipt)],
        }
        self.adapter = CloudDeployment(self.configuration)
        self.request = create_deployment(read_json(CONFIG_PATH), request_id='10', driver_sha=BACKEND,
                                         environment='cloud-e2e', product_version=BACKEND)

    def test_observation_matches_registered_target_store_and_candidate(self):
        with patch.object(self.adapter, 'command', return_value=json.dumps(OBSERVATION).encode()) as call:
            self.assertEqual(RECORD, self.adapter.observe('cloud-e2e'))
            self.assertEqual(self.adapter.observer, call.call_args.args[0])
            self.assertIn(OBSERVATION['cluster_id'], call.call_args.args)

    def test_wrong_cluster_organization_or_hosted_store_is_rejected(self):
        for field, value, reason in [('cluster_id', '1' * 24, 'wrong_cloud_target'),
                                     ('organization_id', '2' * 24, 'wrong_cloud_target'),
                                     ('hosted_atlas_binding_sha256', '3' * 64, 'hosted_atlas_binding_changed')]:
            with self.subTest(field=field):
                changed = OBSERVATION | {field: value}
                with patch.object(self.adapter, 'command', return_value=json.dumps(changed).encode()):
                    with self.assertRaisesRegex(ContractError, reason):
                        self.adapter.observe('cloud-e2e')

    def test_wrong_digest_missing_component_and_unhealthy_install_are_rejected(self):
        cases = [
            (RECORD | {'image_digest': 'sha256:' + '4' * 64}, 'cloud_installed_artifact_mismatch'),
            (RECORD | {'components': {'backend': BACKEND}}, 'missing_cloud_component'),
            (RECORD | {'healthy': False}, 'environment_unavailable'),
        ]
        for record, reason in cases:
            with self.subTest(reason=reason):
                with patch.object(self.adapter, 'command',
                                  return_value=json.dumps(OBSERVATION | {'deployment': record}).encode()):
                    with self.assertRaisesRegex(ContractError, reason):
                        self.adapter.observe('cloud-e2e')

    def test_changed_generation_stops_before_provider_install(self):
        changed = RECORD | {'generation': 'second'}
        with patch.object(self.adapter, 'read_observation', side_effect=[RECORD, changed]):
            with patch.object(self.adapter, 'command') as install:
                with self.assertRaisesRegex(ContractError, 'cloud_generation_changed_before_install'):
                    self.adapter.install(self.request, ARTIFACT)
                install.assert_not_called()

    def test_install_hands_only_exact_target_digest_and_generation_to_provider(self):
        old = deepcopy(RECORD)
        old['product_version'] = '5' * 40
        old['components'] = dict.fromkeys(COMPONENTS, '5' * 40)
        old['image_digest'] = 'sha256:' + '6' * 64
        with patch.object(self.adapter, 'read_observation', return_value=old):
            with patch.object(self.adapter, 'command') as install:
                self.adapter.install(self.request, ARTIFACT)
                command = install.call_args.args
                self.assertEqual(self.adapter.provider, command[0])
                self.assertEqual('install', command[1])
                self.assertIn('ghcr.io/tapstate/tapstate-cloud@' + DIGEST, command)
                self.assertEqual('first', command[command.index('--expected-generation') + 1])
                self.assertEqual(self.request['deployment_request_sha256'],
                                 command[command.index('--operation-id') + 1])
                self.assertIn(self.configuration['cluster_id'], command)

    def test_multiple_trusted_versions_do_not_change_selected_artifact(self):
        other = ARTIFACT | {'product_version': '7' * 40, 'components': dict.fromkeys(COMPONENTS, '7' * 40)}
        another = self.root / 'older-artifact.json'
        write_private(another, other)
        adapter = CloudDeployment(self.configuration | {'artifact_receipts': [str(self.receipt), str(another)]})
        self.assertEqual(ARTIFACT, adapter.artifact(self.request))
        duplicate = CloudDeployment(self.configuration | {'artifact_receipts': [str(self.receipt), str(self.receipt)]})
        with self.assertRaisesRegex(ContractError, 'missing_or_ambiguous_cloud_artifact'):
            duplicate.artifact(self.request)

    def test_executor_observer_can_read_allowlisted_json_on_stdout(self):
        configuration = self.root / 'configuration.json'
        write_private(configuration, self.configuration)
        output = StringIO()
        with patch('cloud_deployment.CloudDeployment.observe', return_value=RECORD):
            with redirect_stdout(output):
                status = main(['--configuration', str(configuration), 'observe', '--environment', 'cloud-e2e'])
        self.assertEqual(0, status)
        self.assertEqual(RECORD, json.loads(output.getvalue()))


if __name__ == '__main__':
    unittest.main()
