"""Discriminate browser evidence for a saved and actually started Pipeline."""

from copy import deepcopy
from types import SimpleNamespace
import unittest

from cloud_browser import handoff_landing
from full_cdc import Names
from scenario_errors import Blocked, Failed
from web_delivery import observed_publication, verify_graph


NAMES = Names('e2e_0123456789abcdef')
DIGEST = 'a' * 64


def events():
    return [
        {'route': 'publish', 'status': 200, 'pipelineId': NAMES.pipeline,
         'revision': 4, 'requestedRevision': 4, 'artifactHash': DIGEST, 'published': True},
        {'route': 'start', 'status': 200, 'pipelineId': NAMES.pipeline,
         'revision': DIGEST, 'ifMatch': None, 'targetState': 'RUNNING'},
    ]


def saved_draft():
    return {
        'pipelineId': NAMES.pipeline, 'mode': 'dag',
        'graph': {
            'nodes': [
                {'id': 'input', 'type': 'source', 'sourceId': NAMES.source, 'table': NAMES.table},
                {'id': 'output', 'type': 'target', 'sourceId': NAMES.target, 'table': NAMES.table,
                 'config': {'onFullLoad': 'fail', 'writeMode': 'upsert'}},
            ],
            'edges': [{'source': 'input', 'target': 'output'}],
        },
    }


class BrowserDeliveryEvidenceTest(unittest.TestCase):
    def test_exact_publication_is_the_started_revision(self):
        self.assertEqual(DIGEST, observed_publication(events(), NAMES.pipeline))
        conditional = events()
        conditional[1]['ifMatch'] = '"' + DIGEST + '"'
        self.assertEqual(DIGEST, observed_publication(conditional, NAMES.pipeline))

    def test_replaced_revision_or_pipeline_cannot_pass(self):
        for field, value in [('revision', 'b' * 64), ('pipelineId', 'another'),
                             ('targetState', 'STOPPED'), ('ifMatch', '"' + 'b' * 64 + '"'),
                             ('status', 409)]:
            with self.subTest(field=field):
                changed = events()
                changed[1][field] = value
                with self.assertRaises(Failed):
                    observed_publication(changed, NAMES.pipeline)

    def test_missing_duplicate_or_reversed_calls_do_not_prove_page_start(self):
        with self.assertRaises(Blocked):
            observed_publication(events()[1:], NAMES.pipeline)
        with self.assertRaises(Blocked):
            observed_publication(events() + events()[1:], NAMES.pipeline)
        with self.assertRaises(Failed):
            observed_publication(list(reversed(events())), NAMES.pipeline)

    def test_publication_response_must_match_the_saved_draft_revision(self):
        for field, value in [('requestedRevision', 3), ('published', False), ('artifactHash', ''),
                             ('pipelineId', 'another')]:
            with self.subTest(field=field):
                changed = events()
                changed[0][field] = value
                with self.assertRaises(Failed):
                    observed_publication(changed, NAMES.pipeline)

    def test_save_and_reopen_require_both_nodes_edge_and_data_policy(self):
        draft = saved_draft()
        self.assertTrue(verify_graph(draft, NAMES, NAMES.target))
        self.assertTrue(verify_graph({'draft': draft}, NAMES, NAMES.target))
        invalid = []
        wrong_target = deepcopy(draft)
        wrong_target['graph']['nodes'][1]['sourceId'] = 'another'
        invalid.append(wrong_target)
        missing_edge = deepcopy(draft)
        missing_edge['graph']['edges'] = []
        invalid.append(missing_edge)
        clearing = deepcopy(draft)
        clearing['graph']['nodes'][1]['config']['onFullLoad'] = 'clear'
        invalid.append(clearing)
        reversed_edge = deepcopy(draft)
        reversed_edge['graph']['edges'] = [{'source': 'output', 'target': 'input'}]
        invalid.append(reversed_edge)
        extra_node = deepcopy(draft)
        extra_node['graph']['nodes'].append({'id': 'other', 'type': 'source'})
        invalid.append(extra_node)
        for changed in invalid:
            self.assertFalse(verify_graph(changed, NAMES, NAMES.target))


    def test_cloud_handoff_landing_requires_the_registered_origin_after_exchange(self):
        console = "https://console.example.test"
        cluster = "https://cluster.example.test"
        self.assertEqual("cluster", handoff_landing(SimpleNamespace(current_url=cluster + "/"), console, cluster))
        self.assertFalse(handoff_landing(SimpleNamespace(current_url=cluster + "/auth/exchange"), console, cluster))
        self.assertFalse(handoff_landing(SimpleNamespace(current_url="https://other.example"), console, cluster))
        self.assertEqual("console", handoff_landing(SimpleNamespace(current_url=console + "/clusters"),
                                                   console, cluster, cluster_list=True))


if __name__ == '__main__':
    unittest.main()
