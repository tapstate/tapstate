"""Keep owned local Cloud diagnostics distinct from hosted Cloud acceptance."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from cloud_browser import BrowserPrerequisiteUnavailable, handoff_landing, settings
from full_cdc import SNAPSHOT, Names, execution_instance, execution_profile
from scenario_errors import Blocked
from web_delivery import Journey, execute, prepare


ORG = 'a' * 24
CLUSTER = 'b' * 24
NAMES = Names('e2e_0123456789abcdef')
TARGET = 'atlas-store'
DATABASE = 'isolated_app'
LOCAL = {
    'account_kind': 'test', 'organization_id': ORG, 'cluster_id': CLUSTER,
    'cluster_name': 'Owned local fixture', 'email': 'fixture@example.test', 'password': 'protected',
    'control_plane_url': 'http://127.0.0.1:12300', 'console_url': 'http://127.0.0.1:12301',
    'api_url': 'https://localhost:12443',
    'browser_url': 'https://' + CLUSTER + '.dev.cloud.tapstate.com:12444',
    'local_fixture': {'ca_file': '/protected/fixture-ca.pem', 'aliases': [CLUSTER + '.dev.cloud.tapstate.com']},
    'managed_target_source_id': TARGET, 'managed_target_database': DATABASE,
    'mysql_control': {'database': 'fixture'},
}


class Fixture:
    collection = SimpleNamespace(database=SimpleNamespace(name=DATABASE))

    def prepare(self):
        pass

    def source_rows(self):
        return SNAPSHOT

    def target_rows(self):
        return []


class Product:
    def __init__(self, connector='mongodb', marker=True,
                 uri=f'mongodb://127.0.0.1:27017/{DATABASE}?directConnection=true'):
        self.connector = connector
        self.marker = marker
        self.uri = uri
        self.source_writes = []

    def call(self, method, path, body=None, **kwargs):
        if method == 'GET':
            return {'id': TARGET, 'connector': self.connector, 'metadata': {'labels': {'store': self.marker}},
                    'config': {'database': DATABASE, 'uri': self.uri}}
        if path.endswith(':discover-schema'):
            return {'tables': [{'name': NAMES.table, 'primaryKey': ['id']}]}
        self.source_writes.append(body)
        return body


class LocalCloudScenarioTest(unittest.TestCase):
    def test_local_suffix_requires_cloud_edition_and_owned_fixture_shape(self):
        self.assertEqual('pipeline.full-cdc/cloud-local', execution_instance('cloud', LOCAL))
        self.assertEqual('cloud-local', execution_profile('cloud', LOCAL))
        self.assertEqual('cloud', execution_profile('cloud', {}))
        with self.assertRaises(Blocked):
            execution_profile('op', LOCAL)
        with self.assertRaises(Blocked):
            execution_profile('cloud', {'local_fixture': 'wrong-shape'})

    def test_local_profile_cannot_execute_a_formal_cloud_page_lease(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            profile = root / 'profile.json'
            lease = root / 'lease.json'
            profile.write_text(json.dumps(LOCAL))
            lease.write_text(json.dumps({'instance_id': 'pipeline.web-delivery/cloud'}))
            profile.chmod(0o600)
            lease.chmod(0o600)
            with patch('web_delivery.remote_driver') as browser:
                with self.assertRaises(Blocked):
                    execute(profile, lease, root / 'evidence.ndjson', 'cloud')
                browser.assert_not_called()

    def test_local_projected_mongo_target_is_checked_without_fabricating_a_store(self):
        api = Product()
        observed = []
        actual = prepare(api, Fixture(), LOCAL, NAMES, 'cloud',
                         lambda stage, **fields: observed.append((stage, fields)))
        self.assertEqual(TARGET, actual)
        self.assertEqual(1, len(api.source_writes))
        self.assertEqual('mysql', api.source_writes[0]['connector'])
        self.assertNotIn('metadata', api.source_writes[0])
        self.assertEqual(('managed_target_verified', {'connector': 'mongodb', 'scope': 'local_fixture'}), observed[-1])
        formal = {key: value for key, value in LOCAL.items() if key != 'local_fixture'}
        with self.assertRaises(Blocked):
            prepare(Product(), Fixture(), formal, NAMES, 'cloud', Mock())
        with self.assertRaises(Blocked):
            prepare(Product(marker=False), Fixture(), LOCAL, NAMES, 'cloud', Mock())
        external = Product(uri='mongodb://external.example.test:27017/' + DATABASE)
        record = Mock()
        with self.assertRaises(Blocked):
            prepare(external, Fixture(), LOCAL, NAMES, 'cloud', record)
        self.assertFalse(external.source_writes)
        record.assert_called_once_with('page_target_unavailable', scope='local_fixture',
                                       reason='managed_target_route_unverified')

    def test_browser_origin_override_stays_in_the_owned_local_cluster(self):
        self.assertEqual(LOCAL['browser_url'], settings(LOCAL)[2])
        with self.assertRaises(BrowserPrerequisiteUnavailable):
            settings(LOCAL | {'browser_url': 'https://unrelated.example.test'})
        formal = {key: value for key, value in LOCAL.items() if key != 'local_fixture'}
        with self.assertRaises(BrowserPrerequisiteUnavailable):
            settings(formal | {'console_url': 'https://console.example.test'})

    def test_post_login_recognizes_an_automatic_handoff_only_after_exchange(self):
        console = 'https://dev.cloud.tapstate.com:28175'
        cluster = f'https://{CLUSTER}.dev.cloud.tapstate.com'
        self.assertEqual('cluster', handoff_landing(SimpleNamespace(current_url=cluster + '/'), console, cluster))
        self.assertFalse(handoff_landing(SimpleNamespace(current_url=cluster + '/auth/exchange'), console, cluster))
        self.assertFalse(handoff_landing(SimpleNamespace(current_url='https://other.example'), console, cluster))
        self.assertEqual('console', handoff_landing(SimpleNamespace(current_url=console + '/clusters'), console, cluster,
                                                   cluster_list=True))

    def test_unsupported_page_destination_records_a_local_block(self):
        exceptions = ModuleType('selenium.common.exceptions')
        exceptions.TimeoutException = TimeoutError
        journey = object.__new__(Journey)
        journey.edition = 'cloud'
        journey.local = True
        journey.record = Mock()
        journey.click = Mock(side_effect=TimeoutError)
        with patch.dict('sys.modules', {'selenium.common.exceptions': exceptions}):
            with self.assertRaises(Blocked):
                journey.choose_destination()
        journey.record.assert_called_once_with('page_target_unavailable', scope='local_fixture',
                                               reason='managed_target_not_offered')
        journey.click.assert_called_once_with('[data-node-choice="managed-views"]')


if __name__ == '__main__':
    unittest.main()
