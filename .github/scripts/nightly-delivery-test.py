"""Offline counterexamples for independent Nightly reports and readback."""

from collections import Counter
from contextlib import redirect_stdout
import copy
from hashlib import sha256
from datetime import datetime, timedelta
from http.client import HTTPException, HTTPResponse, IncompleteRead
import json
from argparse import Namespace
import importlib.util
import io
from pathlib import Path
import subprocess
import sys
import tempfile
from time import monotonic
import unittest
import zipfile
from unittest.mock import Mock, patch
from urllib.error import HTTPError

import nightly_basic_card as basic_card
import nightly_basic_counts as counts
import nightly_notification_intent as notifier


SPEC = importlib.util.spec_from_file_location('delivery', Path(__file__).with_name('nightly_delivery.py'))
delivery = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(delivery)

CONSUMER_SPEC = importlib.util.spec_from_file_location(
    'consumer', Path(__file__).with_name('consume-nightly-delivery.py'))
consumer = importlib.util.module_from_spec(CONSUMER_SPEC)
CONSUMER_SPEC.loader.exec_module(consumer)


class DeliveryFixture(unittest.TestCase):
    def setUp(self):
        self.context = dict(repository='o/r', batch_id='2026-12-04', tested_sha='a' * 40,
                            attempt=1, purpose='daily', scope='both',
                            origin=dict(verified=True, kind='scheduled_health', run_id=2))
        self.destinations = dict(group=dict(receive_id_type='chat_id', receive_id='group'),
                                 owner=dict(receive_id_type='open_id', receive_id='owner'))
        self.results = {lane: dict(status='completed', conclusion='success', run_id=3,
                                   attempt=1, tested_sha='a' * 40, lane=lane,
                                   batch_id='2026-12-04') for lane in ('basic', 'feature')}

    def planned(self):
        return delivery.plan(self.context, self.results, self.destinations)


class RoutingTest(DeliveryFixture):
    def test_basic_does_not_wait_for_feature_or_include_feature_result(self):
        self.results['feature'] = dict(status='in_progress')
        messages = self.planned()
        self.assertEqual([('basic', 'group')], [(m['lane'], m['destination']) for m in messages])
        self.assertEqual({'basic'}, set(messages[0]['results']))
        self.assertNotIn('Feature', messages[0]['text'])
        self.destinations.pop('owner')
        self.assertEqual(messages, self.planned())

    def test_daily_four_combinations_keep_routes_and_stable_identity(self):
        identities = None
        for basic in ('success', 'failure'):
            for feature in ('success', 'failure'):
                self.results['basic']['conclusion'] = basic
                self.results['feature']['conclusion'] = feature
                messages = self.planned()
                self.assertEqual([('basic', 'group'), ('feature', 'owner')],
                                 [(m['lane'], m['destination']) for m in messages])
                self.assertEqual('Nightly Test | Basic | o/r | 2026-12-04', messages[0]['text'].splitlines()[0])
                self.assertEqual(f'Basic: {basic}', messages[0]['text'].splitlines()[2])
                self.assertEqual('Nightly Feature | o/r | 2026-12-04', messages[1]['text'].splitlines()[0])
                keys = [m['key'] for m in messages]
                identities = identities or keys
                self.assertEqual(identities, keys)

    def test_manual_full_waits_then_emits_one_private_summary(self):
        self.context.update(purpose='manual', origin=dict(verified=True, kind='user_dispatch', run_id=4))
        saved = self.results.pop('feature')
        self.assertEqual([], self.planned())
        self.results['feature'] = saved
        message, = self.planned()
        self.assertEqual(('both', 'owner'), (message['lane'], message['destination']))
        self.assertEqual({'basic', 'feature'}, set(message['results']))
        self.assertEqual('Nightly Both | o/r | 2026-12-04', message['text'].splitlines()[0])

    def test_interrupted_manual_full_can_be_recovered_as_one_private_report(self):
        sha = self.context['tested_sha']
        run = {'id': 3, 'path': notifier.batch.WORKFLOW, 'head_branch': 'main', 'run_attempt': 1,
               'head_repository': {'id': 1, 'full_name': 'o/r'}, 'event': 'workflow_dispatch',
               'actor': {'type': 'User'}, 'status': 'completed', 'conclusion': 'cancelled',
               'display_title': f'Nightly Test Batch (both) @ {sha}'}
        jobs = [{'name': 'source', 'status': 'completed', 'conclusion': 'success'},
                {'name': 'basic / verify-full-basic', 'status': 'completed', 'conclusion': 'success'}]
        with patch.object(consumer, 'github_run', return_value=run), \
                patch.object(consumer, 'invoke', return_value={'total_count': 0, 'artifacts': []}), \
                patch.object(notifier.chain, 'api', return_value=run), \
                patch.object(notifier.batch, 'jobs', return_value=jobs):
            message, = consumer.validated_intents('o/r', 3, 'main')
            self.assertEqual(('owner', 'both'), (message['destination'], message['lane']))
            self.assertEqual('success', message['results']['basic']['conclusion'])
            self.assertEqual('cancelled', message['results']['feature']['conclusion'])
            jobs.pop(0)
            self.assertEqual([], list(consumer.validated_intents('o/r', 3, 'main')))

    def test_automated_full_run_does_not_supply_or_recover_private_reports(self):
        sha = self.context['tested_sha']
        identity = 'a0a0a0a0-1111-4222-8333-b4b4b4b4b4b4'
        event = {'repository': {'default_branch': 'main'},
                 'inputs': {'scope': 'both', 'source-sha': sha, 'automation-key': identity}}
        with patch.object(notifier.chain, 'api') as read:
            self.assertEqual([], notifier.message_plan('o/r', event, 3, sha, 'both', self.destinations))
        read.assert_not_called()
        run = {'id': 3, 'path': consumer.BATCH_WORKFLOW, 'head_branch': 'main', 'run_attempt': 1,
               'head_repository': {'id': 42, 'full_name': 'o/r'}, 'event': 'workflow_dispatch',
               'display_title': f'Nightly Test Batch (both) @ {sha} | Auto {identity}'}
        with patch.object(consumer, 'github_run', return_value=run), \
                patch.object(consumer, 'invoke') as artifacts, \
                patch.object(consumer, 'message_plan') as rebuild:
            self.assertEqual([], list(consumer.validated_intents('o/r', 3, 'main')))
        artifacts.assert_not_called()
        rebuild.assert_not_called()

    def test_single_manual_release_diagnostic_and_rerun_do_not_notify(self):
        for purpose, scope, attempt in [('manual', 'basic', 1), ('manual', 'feature', 1),
                                         ('release', 'both', 1), ('diagnostic', 'both', 1),
                                         ('daily', 'both', 2)]:
            with self.subTest(purpose=purpose, scope=scope, attempt=attempt):
                self.context.update(purpose=purpose, scope=scope, attempt=attempt,
                                    origin=dict(verified=True, kind='user_dispatch', run_id=4))
                self.assertEqual([], self.planned())

    def test_unverified_or_wrong_origin_is_rejected(self):
        for origin in [dict(verified=False, kind='scheduled_health', run_id=2),
                       dict(verified=True, kind='user_dispatch', run_id=2),
                       dict(verified=True, kind='scheduled_health')]:
            self.context['origin'] = origin
            with self.assertRaises(ValueError):
                self.planned()

    def test_wrong_source_batch_lane_and_attempt_cannot_supply_results(self):
        original = copy.deepcopy(self.results['basic'])
        for changes in [dict(tested_sha='b' * 40), dict(batch_id='2026-12-03'),
                        dict(lane='feature'), dict(attempt=2), dict(run_id=0)]:
            with self.subTest(changes=changes):
                self.results['basic'] = dict(original, **changes)
                with self.assertRaises(ValueError):
                    self.planned()

    def test_group_and_owner_ids_must_be_configured_for_the_right_type(self):
        self.destinations['group']['receive_id_type'] = 'open_id'
        with self.assertRaises(ValueError):
            self.planned()


class ReceiptTest(DeliveryFixture):
    def intent(self):
        return self.planned()[0]

    def receipt(self, message):
        return dict(readback=True, message_id='message-1', target=message['target'],
                    text_sha256=message['text_sha256'])

    def test_unknown_after_begin_blocks_blind_resend_across_replanning(self):
        message = self.intent()
        queued = delivery.enqueue({}, [message])
        ledger = delivery.begin_send(queued, message['key'])
        ledger = delivery.record_failure(ledger, message['key'], 'Response timed out')
        ledger = delivery.enqueue(ledger, [message])
        self.assertEqual('unknown', ledger[message['key']]['state'])
        self.assertEqual('enqueued', queued[message['key']]['state'])
        with self.assertRaises(ValueError):
            delivery.begin_send(ledger, message['key'])

    def test_confirmed_absent_failure_allows_retry_and_readback_finishes_it(self):
        message = self.intent()
        ledger = delivery.begin_send(delivery.enqueue({}, [message]), message['key'])
        ledger = delivery.record_failure(ledger, message['key'], 'Request rejected before send',
                                         definitely_not_sent=True)
        self.assertEqual('failed', ledger[message['key']]['state'])
        ledger = delivery.begin_send(ledger, message['key'])
        ledger = delivery.confirm_readback(ledger, message['key'], self.receipt(message))
        self.assertEqual(('sent-readback', 2),
                         (ledger[message['key']]['state'], ledger[message['key']]['send_attempts']))
        self.assertEqual(ledger, delivery.confirm_readback(ledger, message['key'], self.receipt(message)))
        with self.assertRaises(ValueError):
            delivery.begin_send(ledger, message['key'])

    def test_send_ack_or_wrong_recipient_body_cannot_confirm(self):
        message = self.intent()
        ledger = delivery.begin_send(delivery.enqueue({}, [message]), message['key'])
        valid = self.receipt(message)
        for changes in [dict(readback=False), dict(message_id=''), dict(text_sha256='b'*64),
                        dict(target=self.destinations['owner'])]:
            with self.subTest(changes=changes):
                with self.assertRaises(ValueError):
                    delivery.confirm_readback(ledger, message['key'], dict(valid, **changes))

    def test_reusing_identity_with_changed_conclusion_requires_reconciliation(self):
        message = self.intent()
        ledger = delivery.enqueue({}, [message])
        self.results['basic']['conclusion'] = 'failure'
        changed = self.intent()
        self.assertEqual(message['key'], changed['key'])
        with self.assertRaises(ValueError):
            delivery.enqueue(ledger, [changed])

    def test_feature_confirmation_does_not_confirm_basic(self):
        messages = self.planned()
        ledger = delivery.enqueue({}, messages)
        for message in messages:
            ledger = delivery.begin_send(ledger, message['key'])
        feature = messages[1]
        ledger = delivery.confirm_readback(ledger, feature['key'], self.receipt(feature))
        self.assertEqual('unknown', ledger[messages[0]['key']]['state'])
        self.assertEqual('sent-readback', ledger[feature['key']]['state'])


class TransportTest(DeliveryFixture):
    def settings(self, directory):
        return Namespace(ledger=Path(directory) / 'ledger.json', group_chat='oc_group',
                         owner_chat='oc_owner', owner_open_id='ou_owner', lark='lark-cli',
                         as_identity='user')

    @staticmethod
    def wire_reply(status, body, missing=0):
        headers = f'HTTP/1.1 {status} Test\r\nContent-Length: {len(body) + missing}\r\n\r\n'.encode()
        socket = Mock()
        socket.makefile.return_value = io.BytesIO(headers + body)
        response = HTTPResponse(socket)
        response.begin()
        return response

    def test_ambiguous_group_send_does_not_block_private_delivery_or_repeat(self):
        first, second = self.planned()
        with tempfile.TemporaryDirectory() as directory:
            args = self.settings(directory)
            reply = {'message_id': 'om_owner', 'chat_id': 'oc_owner'}
            receipt = {'readback': True, 'message_id': 'om_owner',
                       'target': {'receive_id_type': 'open_id', 'receive_id': 'ou_owner'},
                       'text_sha256': second['text_sha256']}
            with patch.object(consumer, 'find_message', side_effect=subprocess.TimeoutExpired('search', 60)), \
                    patch.object(consumer, 'send', return_value=reply) as send, \
                    patch.object(consumer, 'readback', return_value=receipt):
                with self.assertRaisesRegex(ValueError, 'basic: TimeoutExpired'):
                    consumer.dispatch(args, [first, second])
                with self.assertRaisesRegex(ValueError, 'basic: TimeoutExpired'):
                    consumer.dispatch(args, [first, second])
                self.assertEqual(1, send.call_count)
            ledger = json.loads(args.ledger.read_text())
            self.assertEqual('unknown', ledger[first['key']]['state'])
            self.assertEqual('sent-readback', ledger[second['key']]['state'])

    def test_private_send_uses_a_stable_idempotency_key(self):
        owner = self.planned()[1]
        with patch.object(consumer, 'lark') as lark:
            consumer.send('lark-cli', 'user', owner)
        args = lark.call_args.args[2]
        self.assertEqual('--user-id', args[1])
        self.assertEqual(owner['key'][:50], args[args.index('--idempotency-key') + 1])

    def test_group_retry_requires_a_definitive_rejection(self):
        group = self.planned()[0]
        records = {}
        webhook = 'https://example.test/webhook'
        sha = self.context['tested_sha']

        def publish(repo, key, value, target):
            return records.setdefault(key, (value, target))

        with patch.object(notifier.batch, 'record', side_effect=lambda repo, key: records.get(key)), \
                patch.object(notifier.batch, 'publish', side_effect=publish), \
                patch.object(notifier, 'urlopen', side_effect=[
                    io.StringIO('{"code": 19024}'), io.StringIO('{"code": 0}')]) as request:
            with self.assertRaisesRegex(ValueError, 'Feishu rejected'):
                notifier.send_group('o/r', group, sha, webhook)
            notifier.send_group('o/r', group, sha, webhook)
            notifier.send_group('o/r', group, sha, webhook)
        self.assertEqual(2, request.call_count)
        self.assertIn(f"nightly-control/delivery/{group['key']}-retry-2-accepted", records)

        records.clear()
        with patch.object(notifier.batch, 'record', side_effect=lambda repo, key: records.get(key)), \
                patch.object(notifier.batch, 'publish', side_effect=publish), \
                patch.object(notifier, 'urlopen', side_effect=TimeoutError) as request:
            with self.assertRaises(TimeoutError):
                notifier.send_group('o/r', group, sha, webhook)
            with self.assertRaisesRegex(ValueError, 'unresolved'):
                notifier.send_group('o/r', group, sha, webhook)
        request.assert_called_once()

    def test_durable_reservation_without_a_transport_claim_can_resume_after_readback_failure(self):
        group = self.planned()[0]
        sha = self.context['tested_sha']
        marker = f"nightly-control/delivery/{group['key']}"
        records = {}
        lose_reply = True

        def publish(_, key, payload, source):
            nonlocal lose_reply
            saved = records.setdefault(key, (payload, source))
            if key == marker and lose_reply:
                lose_reply = False
                raise subprocess.TimeoutExpired('reservation readback', 30)
            return saved

        with patch.object(notifier.batch, 'record', side_effect=lambda _, key: records.get(key)), \
                patch.object(notifier.batch, 'publish', side_effect=publish), \
                patch.object(notifier, 'urlopen', return_value=io.StringIO('{"code":0}')) as request:
            with self.assertRaises(subprocess.TimeoutExpired):
                notifier.send_group('o/r', group, sha, 'https://example.test/webhook')
            request.assert_not_called()
            self.assertEqual(group, notifier.send_group('o/r', group, sha, 'https://example.test/webhook'))
            notifier.send_group('o/r', group, sha, 'https://example.test/webhook')
        request.assert_called_once()
        self.assertIn(marker + '-accepted', records)

    def test_direct_group_send_reports_bounded_failure(self):
        group = self.planned()[0]
        sha = self.context['tested_sha']
        secret = 'fixture-secret'
        webhook = f'https://example.test/{secret}'
        response = self.wire_reply(429, b'{"code":19024}')
        refusal = HTTPError(webhook, 429, secret, response.headers, response)
        records = {}
        with tempfile.TemporaryDirectory() as directory:
            event = Path(directory) / 'event.json'
            output = Path(directory) / 'intent.json'
            event.write_text('{}')
            argv = ['nightly_notification_intent.py', '--route', 'basic', '--send-group', '--output', str(output)]
            env = {'GITHUB_RUN_ATTEMPT': '1', 'GITHUB_REPOSITORY': 'o/r', 'GITHUB_RUN_ID': '3',
                   'GITHUB_EVENT_PATH': str(event), 'SOURCE_SHA': sha, 'NIGHTLY_FEISHU_WEBHOOK': webhook}
            with patch.object(sys, 'argv', argv), patch.dict(notifier.os.environ, env), \
                    patch.object(notifier, 'message_plan', return_value=[group]), \
                    patch.object(notifier.batch, 'record', side_effect=lambda _, key: records.get(key)), \
                    patch.object(notifier.batch, 'publish', side_effect=lambda _, key, value, source:
                                 records.setdefault(key, (value, source))), \
                    patch.object(notifier, 'urlopen', side_effect=refusal):
                with self.assertRaisesRegex(SystemExit, r'HTTPError \(HTTP 429, Feishu code 19024\)') as failure:
                    notifier.main()
            self.assertNotIn(secret, str(failure.exception))
            self.assertTrue(output.exists())

    def test_confirmed_http_rate_limit_is_retryable_but_unknown_response_is_not(self):
        group = self.planned()[0]
        sha = self.context['tested_sha']
        webhook = 'https://example.test/webhook'
        for payload, retry in ((b'{"code":11232,"msg":"rate limit"}', True), (b'{"code":429}', False)):
            with self.subTest(retry=retry):
                records = {}
                response = HTTPError(webhook, 429, 'Too Many Requests', {}, io.BytesIO(payload))
                with patch.object(notifier.batch, 'record', side_effect=lambda _, key: records.get(key)), \
                        patch.object(notifier.batch, 'publish', side_effect=lambda _, key, value, source:
                                     records.setdefault(key, (value, source))), \
                        patch.object(notifier, 'urlopen',
                                     side_effect=[response, io.StringIO('{"code":0}')]) as request:
                    if retry:
                        with self.assertRaisesRegex(ValueError, 'Feishu rejected.*11232'):
                            notifier.send_group('o/r', group, sha, webhook)
                        self.assertEqual(group, notifier.send_group('o/r', group, sha, webhook))
                        self.assertEqual(2, request.call_count)
                    else:
                        with self.assertRaises(notifier.GroupWebhookFailure) as refusal:
                            notifier.send_group('o/r', group, sha, webhook)
                        self.assertIsInstance(refusal.exception.__cause__, HTTPError)
                        with self.assertRaisesRegex(ValueError, 'unresolved'):
                            notifier.send_group('o/r', group, sha, webhook)
                        request.assert_called_once()

    def test_malformed_saved_rejection_cannot_authorize_retry(self):
        group = self.planned()[0]
        sha = self.context['tested_sha']
        marker = f"nightly-control/delivery/{group['key']}"
        digest = group['text_sha256']
        for fields in ({}, {'code': 0}, {'code': True}, {'code': '11232'}, {'code': 1000000000000}):
            with self.subTest(fields=fields):
                records = {
                    marker: ({'run_id': group['results']['basic']['run_id'], 'text_sha256': digest}, sha),
                    marker + '-rejected': ({'text_sha256': digest, **fields}, sha),
                }
                with patch.object(notifier.batch, 'record', side_effect=lambda _, key: records.get(key)), \
                        patch.object(notifier.batch, 'publish', side_effect=lambda _, key, value, source:
                                     records.setdefault(key, (value, source))) as publish, \
                        patch.object(notifier, 'urlopen', return_value=io.StringIO('{"code":0}')) as request:
                    with self.assertRaisesRegex(ValueError, 'rejection does not match'):
                        notifier.send_group('o/r', group, sha, 'https://example.test/webhook')
                publish.assert_not_called()
                request.assert_not_called()

    def test_short_fixed_length_reply_cannot_authorize_acceptance_or_retry(self):
        group = self.planned()[0]
        sha = self.context['tested_sha']
        webhook = 'https://example.test/webhook'
        for status, body in ((200, b'{"code":0}'), (429, b'{"code":11232}')):
            with self.subTest(status=status):
                records = {}
                response = self.wire_reply(status, body, missing=10)
                error = HTTPError(webhook, status, 'Rate limit', response.headers, response) if status == 429 else None
                with patch.object(notifier.batch, 'record', side_effect=lambda _, key: records.get(key)), \
                        patch.object(notifier.batch, 'publish', side_effect=lambda _, key, value, source:
                                     records.setdefault(key, (value, source))), \
                        patch.object(notifier, 'urlopen', return_value=response, side_effect=error) as request:
                    with self.assertRaisesRegex(ValueError, 'incomplete'):
                        notifier.send_group('o/r', group, sha, webhook)
                    with self.assertRaisesRegex(ValueError, 'unresolved'):
                        notifier.send_group('o/r', group, sha, webhook)
                request.assert_called_once()
                self.assertFalse(any(key.endswith(('-accepted', '-rejected')) for key in records))

    def test_complete_fixed_length_responses_keep_their_delivery_authority(self):
        for status, code in ((200, 0), (429, 11232)):
            with self.subTest(status=status):
                response = self.wire_reply(status, json.dumps({'code': code}).encode())
                error = HTTPError('https://example.test/webhook', status, 'Rate limit',
                                  response.headers, response) if status == 429 else None
                if error is not None:
                    error.close = Mock(side_effect=OSError('close failed after reading the reply'))
                with patch.object(notifier, 'urlopen', return_value=response, side_effect=error):
                    self.assertEqual((code, status), notifier.post_group(object()))
                if error is not None:
                    error.close.assert_called_once_with()

    def test_only_the_matching_transport_claim_may_post_after_losing_a_write_response(self):
        group = self.planned()[0]
        sha = self.context['tested_sha']
        webhook = 'https://example.test/webhook'
        for won in (True, False):
            with self.subTest(won=won):
                records = {}

                def publish(_, key, value, source):
                    if key.endswith('-started'):
                        persisted = value if won else dict(value, transmission='another-sender')
                        records[key] = (persisted, source)
                        raise subprocess.TimeoutExpired('transport claim readback', 30)
                    return records.setdefault(key, (value, source))

                with patch.object(notifier.batch, 'record', side_effect=lambda _, key: records.get(key)), \
                        patch.object(notifier.batch, 'publish', side_effect=publish), \
                        patch.object(notifier, 'urlopen', return_value=io.StringIO('{"code":0}')) as request:
                    self.assertEqual(group, notifier.send_group('o/r', group, sha, webhook))
                    if won:
                        notifier.send_group('o/r', group, sha, webhook)
                        request.assert_called_once()
                    else:
                        with self.assertRaisesRegex(ValueError, 'unresolved'):
                            notifier.send_group('o/r', group, sha, webhook)
                        request.assert_not_called()

    def test_unavailable_cli_can_retry_but_timeout_stays_unknown(self):
        owner = self.planned()[1]
        with tempfile.TemporaryDirectory() as directory:
            args = self.settings(directory)
            with patch.object(consumer, 'invoke', side_effect=FileNotFoundError('lark-cli')):
                with self.assertRaisesRegex(ValueError, 'DefinitelyNotSent'):
                    consumer.dispatch(args, [owner])
            self.assertEqual('failed', json.loads(args.ledger.read_text())[owner['key']]['state'])
            ack = {'message_id': 'om_owner', 'chat_id': 'oc_owner'}
            receipt = {'readback': True, 'message_id': 'om_owner',
                       'target': {'receive_id_type': 'open_id', 'receive_id': 'ou_owner'},
                       'text_sha256': owner['text_sha256']}
            with patch.object(consumer, 'send', return_value=ack) as send, \
                    patch.object(consumer, 'readback', return_value=receipt):
                consumer.dispatch(args, [owner])
            send.assert_called_once()
        with tempfile.TemporaryDirectory() as directory:
            args = self.settings(directory)
            with patch.object(consumer, 'send', side_effect=subprocess.TimeoutExpired('lark-cli', 60)) as send, \
                    patch.object(consumer, 'find_message', side_effect=ValueError('not observed')):
                for _ in range(2):
                    with self.assertRaises(ValueError):
                        consumer.dispatch(args, [owner])
            send.assert_called_once()
            self.assertEqual('unknown', json.loads(args.ledger.read_text())[owner['key']]['state'])

    def test_malformed_cli_replies_are_errors_and_do_not_block_next_report(self):
        for response in (None, [], 'invalid', {'ok': True, 'identity': 'user', 'data': []}):
            with patch.object(consumer, 'invoke', return_value=response), self.assertRaises(ValueError):
                consumer.lark('lark-cli', 'user', ['+messages-search'])
        first, second = self.planned()
        with tempfile.TemporaryDirectory() as directory:
            args = self.settings(directory)
            with patch.object(consumer, 'find_message', side_effect=ValueError('malformed reply')), \
                    patch.object(consumer, 'send', return_value={'message_id': 'om_owner', 'chat_id': 'oc_owner'}), \
                    patch.object(consumer, 'readback', return_value={
                        'readback': True, 'message_id': 'om_owner',
                        'target': {'receive_id_type': 'open_id', 'receive_id': 'ou_owner'},
                        'text_sha256': second['text_sha256']}):
                with self.assertRaisesRegex(ValueError, 'basic: ValueError'):
                    consumer.dispatch(args, [first, second])
            self.assertEqual('sent-readback', json.loads(args.ledger.read_text())[second['key']]['state'])

    def test_unusable_acknowledgement_falls_back_to_exact_message_search(self):
        owner = self.planned()[1]
        for reply in (None, {}, {'message_id': ''}, {'message_id': 'om_owner'}):
            with self.subTest(reply=reply), tempfile.TemporaryDirectory() as directory:
                args = self.settings(directory)
                ack = {'message_id': 'om_owner', 'chat_id': 'oc_owner'}
                receipt = {'readback': True, 'message_id': 'om_owner',
                           'target': {'receive_id_type': 'open_id', 'receive_id': 'ou_owner'},
                           'text_sha256': owner['text_sha256']}
                with patch.object(consumer, 'send', return_value=reply), \
                        patch.object(consumer, 'find_message', return_value=ack) as search, \
                        patch.object(consumer, 'readback', return_value=receipt):
                    consumer.dispatch(args, [owner])
                search.assert_called_once()
                saved = json.loads(args.ledger.read_text())[owner['key']]
                self.assertEqual('sent-readback', saved['state'])
                self.assertNotIn('acknowledgement', saved)

    def test_non_object_webhook_reply_remains_unresolved(self):
        group = self.planned()[0]
        records = {}
        with patch.object(notifier.batch, 'record', side_effect=lambda repo, key: records.get(key)), \
                patch.object(notifier.batch, 'publish', side_effect=lambda repo, key, value, sha:
                             records.setdefault(key, (value, sha))), \
                patch.object(notifier, 'urlopen', return_value=io.StringIO('null')) as request:
            with self.assertRaisesRegex(ValueError, 'ambiguous response'):
                notifier.send_group('o/r', group, 'a' * 40, 'https://example.test/webhook')
            with self.assertRaisesRegex(ValueError, 'unresolved'):
                notifier.send_group('o/r', group, 'a' * 40, 'https://example.test/webhook')
        request.assert_called_once()
        self.assertFalse(any(key.endswith('-rejected') for key in records))

    def test_failed_basic_artifact_does_not_discard_valid_feature_report(self):
        messages = self.planned()
        run = {'id': 3, 'path': consumer.BATCH_WORKFLOW, 'head_branch': 'main', 'run_attempt': 1,
               'head_repository': {'id': 42, 'full_name': 'o/r'}, 'event': 'workflow_dispatch',
               'display_title': 'unadmitted'}
        listing = {'total_count': 2, 'artifacts': [
            {'name': f'nightly-delivery-{lane}-1', 'expired': False} for lane in ('basic', 'feature')]}
        errors = []
        def download(args, **kwargs):
            lane = Path(args[args.index('--dir') + 1]).name
            if lane == 'basic':
                raise subprocess.TimeoutExpired('gh', 90)
            target = Path(args[args.index('--dir') + 1])
            target.mkdir()
            (target / 'notification.json').write_text(json.dumps([messages[1]]))
        with patch.object(consumer, 'github_run', return_value=run), \
                patch.object(consumer, 'invoke', return_value=listing), \
                patch.object(consumer.subprocess, 'run', side_effect=download):
            self.assertEqual([messages[1]], list(consumer.validated_intents('o/r', 3, 'main', errors)))
        self.assertEqual(['3 basic: TimeoutExpired'], errors)
        def intents(repo, run_id, branch, collected):
            collected.append('3 basic: TimeoutExpired')
            yield messages[1]
        with patch.object(sys, 'argv',
                          ['consumer', '--repo', 'o/r', '--run', '3', '--ledger', 'unused', '--send']), \
                patch.object(consumer, 'validated_intents', side_effect=intents), \
                patch.object(consumer, 'dispatch') as dispatch:
            with self.assertRaisesRegex(SystemExit, '3 basic: TimeoutExpired'):
                consumer.main()
        self.assertEqual([messages[1]], dispatch.call_args.args[1])

    def test_readback_settles_an_ambiguous_basic_reservation_without_resending(self):
        message = self.planned()[0]
        result = message['results']['basic']
        marker = f"nightly-control/delivery/{message['key']}"
        receipt = {'readback': True, 'target': message['target'], 'text_sha256': message['text_sha256'],
                   'message_id': 'om_group'}
        sha = result['tested_sha']
        reservation = {'run_id': result['run_id'], 'text_sha256': message['text_sha256']}
        tags = {marker: (reservation, sha)}
        with patch.object(notifier.batch, 'record', side_effect=lambda repo, name: tags.get(name)), \
                patch.object(notifier.batch, 'publish',
                             side_effect=lambda repo, key, value, source: tags.setdefault(key, (value, source))), \
                patch.object(notifier, 'urlopen') as send:
            with self.assertRaisesRegex(ValueError, 'does not match'):
                notifier.confirm_group_readback('o/r', message, dict(receipt, text_sha256='wrong'))
            notifier.confirm_group_readback('o/r', message, receipt)
            notifier.send_group('o/r', message, sha, 'unused-webhook')
        expected = ({'text_sha256': message['text_sha256']}, sha)
        self.assertEqual(expected, tags[marker + '-accepted'])
        self.assertEqual(expected, tags[f"{notifier.BASIC_WEBHOOK_RECEIPTS}/{message['batch_id']}"])
        send.assert_not_called()

    def test_group_recovery_scans_old_unaccepted_slots_without_repeating_recent_receipts(self):
        sha = self.context['tested_sha']
        run = {'id': 3, 'status': 'completed', 'tested_sha': sha, 'display_title': 'daily/2', 'scope': 'both'}
        group = self.planned()[0]
        today = datetime.fromisoformat('2026-12-07T08:00:00+08:00')
        accepted = {(today - timedelta(days=offset)).date().isoformat() for offset in range(3)}
        repository = {'full_name': 'o/r'}
        with patch.object(notifier.batch, 'record', return_value=({'first_slot': '2026-12-04'}, sha)), \
                patch.object(notifier.batch, 'recorded_slots', return_value=accepted), \
                patch.object(notifier.batch, 'track_batch', return_value=run) as track, \
                patch.object(notifier, 'message_plan', return_value=[group]), \
                patch.object(notifier, 'send_group') as send:
            notifier.reconcile_group('o/r', {'repository': repository}, 'webhook', self.destinations, today)
        track.assert_called_once_with('o/r', repository, '2026-12-04', retain_basic_jobs=True)
        send.assert_called_once_with('o/r', group, sha, 'webhook')

    def test_truncated_webhook_response_does_not_abort_other_dates_in_the_same_poll(self):
        newer = self.planned()[0]
        self.context['batch_id'] = self.results['basic']['batch_id'] = '2026-12-03'
        self.results.pop('feature')
        older = self.planned()[0]
        sha = self.context['tested_sha']
        now = datetime.fromisoformat('2026-12-04T08:00:00+08:00')
        with patch.object(notifier.batch, 'record', return_value=({'first_slot': '2026-12-03'}, sha)), \
                patch.object(notifier.batch, 'recorded_slots', return_value=set()), \
                patch.object(notifier, 'exhausted_group_message', side_effect=[newer, older]), \
                patch.object(notifier, 'send_group', side_effect=[IncompleteRead(b'{"code":', 1), older]) as send:
            with self.assertRaisesRegex(ValueError, 'attention for 2026-12-04$'):
                notifier.reconcile_group('o/r', {'repository': {}}, 'webhook', self.destinations, now)
        self.assertEqual([newer, older], [call.args[1] for call in send.call_args_list])

    def test_reconciliation_reports_the_failed_date_and_run_for_exact_inbox_readback(self):
        group = self.planned()[0]
        slot, sha = group['batch_id'], self.context['tested_sha']
        now = datetime.fromisoformat(f'{slot}T08:00:00+08:00')
        with tempfile.TemporaryDirectory() as directory:
            summary = Path(directory) / 'job-summary.md'
            with patch.dict(notifier.os.environ, {'GITHUB_STEP_SUMMARY': str(summary)}), \
                    patch.object(notifier.batch, 'record', side_effect=lambda _, key:
                                 ({'first_slot': slot}, sha) if key == notifier.batch.START_REF else None), \
                    patch.object(notifier.batch, 'recorded_slots',
                                 side_effect=subprocess.CalledProcessError(1, 'listing')), \
                    patch.object(notifier, 'exhausted_group_message', return_value=group), \
                    patch.object(notifier, 'send_group', side_effect=ValueError('unresolved')) as send:
                with self.assertRaisesRegex(ValueError, f'attention for {slot}'):
                    notifier.reconcile_group('o/r', {'repository': {}}, 'webhook', self.destinations, now)
            self.assertIn(f'--run 3 --basic-slot {slot}', summary.read_text())
        send.assert_called_once()

    def test_reconciliation_preserves_http_status_without_exposing_transport_details(self):
        group = self.planned()[0]
        sha = self.context['tested_sha']
        slots = ['2026-12-04', '2026-12-03', '2026-12-02', '2026-12-01', '2026-11-30', '2026-11-29',
                 '2026-11-28', '2026-11-27']
        messages = [dict(group, batch_id=slot, key=f"{group['key']}-{slot}") for slot in slots]
        records = {
            notifier.batch.START_REF: ({'first_slot': slots[-1]}, sha),
            f"nightly-control/delivery/{messages[0]['key']}": (
                {'run_id': group['results']['basic']['run_id'], 'text_sha256': group['text_sha256']}, sha),
            f"nightly-control/delivery/{messages[0]['key']}-rejected": ({'code': 11232}, sha),
            f"nightly-control/delivery/{messages[1]['key']}": (
                {'run_id': group['results']['basic']['run_id'], 'text_sha256': group['text_sha256'],
                 'card': {}}, sha),
            f"nightly-control/delivery/{messages[2]['key']}": (
                {'run_id': group['results']['basic']['run_id'], 'text_sha256': group['text_sha256'],
                 'card': {'header': {'title': {'content': 'Saved card'}},
                          'body': {'elements': [{'tag': 'table',
                                                 'columns': [{'name': 5, 'display_name': 'Result'}],
                                                 'rows': [[]]}]}}}, sha),
        }
        secret = 'fixture-secret'
        errors = [HTTPError(f'https://example.test/{secret}', status, secret,
                            {'Authorization': secret}, io.BytesIO(secret.encode()))
                  for status in (403, 503)]
        errors[-1].close = Mock(side_effect=HTTPException(secret))
        nested = b'{"code":0,"message":' + b'[' * 1000 + b'"fixture-secret"' + b']' * 1000 + b'}'
        self.assertLess(len(nested), notifier.MAX_WEBHOOK_REPLY_BYTES)

        def decode_reply(raw):
            # JSON decoder nesting limits differ between Python runtimes.
            if raw == nested:
                raise RecursionError('JSON nesting limit reached')
            return json.loads(raw)

        decoder = Mock(wraps=json)
        decoder.loads.side_effect = decode_reply
        nested_ok = self.wire_reply(200, nested)
        nested_error = self.wire_reply(429, nested)
        refusal = HTTPError('https://example.test/webhook', 429, secret, nested_error.headers, nested_error)
        responses = [*errors, nested_ok, refusal, io.StringIO('{"code":0}')]
        now = datetime.fromisoformat('2026-12-04T08:00:00+08:00')
        with tempfile.TemporaryDirectory() as directory:
            summary = Path(directory) / 'job-summary.md'
            output = io.StringIO()
            with patch.object(notifier, 'json', decoder), \
                    patch.dict(notifier.os.environ, {'GITHUB_STEP_SUMMARY': str(summary)}), \
                    patch.object(notifier.batch, 'record', side_effect=lambda _, key: records.get(key)), \
                    patch.object(notifier.batch, 'publish', side_effect=lambda _, key, value, source:
                                 records.setdefault(key, (value, source))), \
                    patch.object(notifier.batch, 'recorded_slots', return_value=set()), \
                    patch.object(notifier, 'exhausted_group_message', side_effect=messages), \
                    patch.object(notifier, 'urlopen', side_effect=responses) as send, \
                    redirect_stdout(output):
                with self.assertRaisesRegex(ValueError, 'attention for ' + ', '.join(slots[:-1]) + '$'):
                    notifier.reconcile_group('o/r', {'repository': {}}, 'https://example.test/unused-webhook',
                                             self.destinations, now)
            for diagnostic in (output.getvalue(), summary.read_text()):
                for slot in slots[:3]:
                    self.assertRegex(diagnostic, rf'{slot}`?: ValueError')
                for slot, status in zip(slots[3:], (403, 503)):
                    self.assertRegex(diagnostic, rf'{slot}`?: HTTPError \(HTTP {status}\)')
                for slot, status in zip(slots[5:7], (200, 429)):
                    self.assertRegex(diagnostic, rf'{slot}`?: RecursionError \(HTTP {status}\)')
                self.assertNotIn(secret, diagnostic)
                self.assertNotIn('Authorization', diagnostic)
                self.assertNotIn('unused-webhook', diagnostic)
            errors[-1].close.assert_called_once_with()
            self.assertEqual(len(responses), send.call_count)
            for message in messages[5:7]:
                marker = f"nightly-control/delivery/{message['key']}"
                self.assertNotIn(marker + '-accepted', records)
                self.assertNotIn(marker + '-rejected', records)
            self.assertIn(f'{notifier.BASIC_WEBHOOK_RECEIPTS}/{slots[-1]}', records)

    def test_recursive_saved_card_is_an_invalid_reservation(self):
        group = self.planned()[0]
        saved = ({'card': {}}, self.context['tested_sha'])
        with patch.object(notifier.basic_card, 'readback_text', side_effect=RecursionError):
            with self.assertRaisesRegex(ValueError, 'invalid card'):
                notifier.reserved_group_message(group, saved)

    def test_reconciliation_preserves_rate_limit_status_and_retry_authority(self):
        group = self.planned()[0]
        slot, sha = group['batch_id'], self.context['tested_sha']
        marker = f"nightly-control/delivery/{group['key']}"
        secret = 'fixture-private-transport-detail'
        webhook = f'https://example.test/{secret}'
        now = datetime.fromisoformat(f'{slot}T08:00:00+08:00')

        for body, missing, reject_code in ((b'{"code":11232}', 0, 11232),
                                           (b'{"code":99991400}', 0, 99991400),
                                           (b'<html>fixture-private-transport-detail</html>', 0, None),
                                           (b'{"code":11232}', 10, None),
                                           (b'{"code":19024}', 0, None)):
            with self.subTest(body=body, missing=missing), tempfile.TemporaryDirectory() as directory:
                records = {notifier.batch.START_REF: ({'first_slot': slot}, sha)}
                wire = self.wire_reply(429, body, missing=missing)
                refusal = HTTPError(webhook, 429, secret, wire.headers, wire)
                summary = Path(directory) / 'job-summary.md'
                output = io.StringIO()
                with patch.dict(notifier.os.environ, {'GITHUB_STEP_SUMMARY': str(summary)}), \
                        patch.object(notifier.batch, 'record', side_effect=lambda _, key: records.get(key)), \
                        patch.object(notifier.batch, 'publish', side_effect=lambda _, key, value, source:
                                     records.setdefault(key, (value, source))), \
                        patch.object(notifier.batch, 'recorded_slots', return_value=set()), \
                        patch.object(notifier, 'exhausted_group_message', return_value=group), \
                        patch.object(notifier, 'urlopen',
                                     side_effect=[refusal, io.StringIO('{"code":0}')]) as request, \
                        redirect_stdout(output):
                    with self.assertRaisesRegex(ValueError, f'attention for {slot}$'):
                        notifier.reconcile_group('o/r', {'repository': {}}, webhook, self.destinations, now)
                    request.assert_called_once()
                    rejected = records.get(marker + '-rejected')
                    self.assertNotIn(marker + '-accepted', records)
                    if reject_code is None:
                        self.assertIsNone(rejected)
                        with self.assertRaisesRegex(ValueError, 'unresolved'):
                            notifier.send_group('o/r', group, sha, webhook)
                        request.assert_called_once()
                    else:
                        self.assertEqual(({'text_sha256': group['text_sha256'], 'code': reject_code}, sha), rejected)
                        self.assertEqual(group, notifier.send_group('o/r', group, sha, webhook))
                        self.assertEqual(2, request.call_count)
                        self.assertIn(marker + '-retry-2-accepted', records)
                for diagnostic in (output.getvalue(), summary.read_text()):
                    self.assertIn('HTTP 429', diagnostic)
                    if body == b'{"code":19024}':
                        self.assertIn('Feishu code 19024', diagnostic)
                    self.assertNotIn(secret, diagnostic)

    def test_reconciliation_distinguishes_webhook_evidence_from_github_failures(self):
        group = self.planned()[0]
        slot, sha = group['batch_id'], self.context['tested_sha']
        marker = f"nightly-control/delivery/{group['key']}"
        webhook = 'https://example.test/private-fixture'
        now = datetime.fromisoformat(f'{slot}T08:00:00+08:00')
        api_error = subprocess.CalledProcessError(1, 'gh api')
        api_error.__cause__ = HTTPError('https://api.example.test/private-fixture', 403, 'Forbidden', {}, None)

        for body, missing, github_error, close_fails, expected in (
            (b'{"code":19024}', 0, None, False, 'Feishu code 19024'),
            (b'{"code":-1}', 0, None, False, 'Feishu code -1'),
            (b'{"code":1000000000000}', 0, None, False, 'AmbiguousReply (HTTP 200)'),
            (b'not JSON', 0, None, False, 'HTTP 200'),
            (b'not JSON', 0, None, True, 'HTTP 200'),
            (b'{"code":0}', 10, None, False, 'IncompleteReply (HTTP 200)'),
            (b' ' * (notifier.MAX_WEBHOOK_REPLY_BYTES + 1), 0, None, False, 'ReplyTooLarge (HTTP 200)'),
            (b'{"code":"unknown"}', 0, None, False, 'AmbiguousReply (HTTP 200)'),
            (b'{"code":0}', 0, api_error, False, 'CalledProcessError'),
        ):
            with self.subTest(expected=expected, close_fails=close_fails):
                records = {notifier.batch.START_REF: ({'first_slot': slot}, sha)}

                def read(_, key):
                    if github_error is not None and key == marker:
                        raise github_error
                    return records.get(key)

                output = io.StringIO()
                response = self.wire_reply(200, body, missing=missing)
                if close_fails:
                    response.close = Mock(side_effect=OSError('private-fixture'))
                with patch.object(notifier.batch, 'record', side_effect=read), \
                        patch.object(notifier.batch, 'publish', side_effect=lambda _, key, value, source:
                                     records.setdefault(key, (value, source))), \
                        patch.object(notifier.batch, 'recorded_slots', return_value=set()), \
                        patch.object(notifier, 'exhausted_group_message', return_value=group), \
                        patch.object(notifier, 'urlopen', return_value=response) as request, \
                        redirect_stdout(output):
                    with self.assertRaisesRegex(ValueError, 'reconciliation requires attention'):
                        notifier.reconcile_group('o/r', {'repository': {}}, webhook, self.destinations, now)
                if close_fails:
                    response.close.assert_called_once_with()
                self.assertIn(expected, output.getvalue())
                self.assertNotIn('HTTP 403', output.getvalue())
                self.assertNotIn('private-fixture', output.getvalue())
                self.assertNotIn(marker + '-accepted', records)
                self.assertEqual(github_error is None, request.called)
                self.assertEqual(body in (b'{"code":19024}', b'{"code":-1}'), marker + '-rejected' in records)

    def test_exhausted_retries_report_saved_rejection_without_inventing_http_status(self):
        group = self.planned()[0]
        slot, sha = group['batch_id'], self.context['tested_sha']
        records = {notifier.batch.START_REF: ({'first_slot': slot}, sha)}
        now = datetime.fromisoformat(f'{slot}T08:00:00+08:00')
        webhook = 'https://example.test/webhook'
        refusals = [HTTPError(webhook, 429, 'Rate limit', {}, io.BytesIO(b'{"code":11232}'))
                    for _ in range(3)]
        with patch.object(notifier.batch, 'record', side_effect=lambda _, key: records.get(key)), \
                patch.object(notifier.batch, 'publish', side_effect=lambda _, key, value, source:
                             records.setdefault(key, (value, source))), \
                patch.object(notifier.batch, 'recorded_slots', return_value=set()), \
                patch.object(notifier, 'exhausted_group_message', return_value=group), \
                patch.object(notifier, 'urlopen', side_effect=refusals) as request:
            for _ in range(3):
                with self.assertRaisesRegex(notifier.GroupWebhookFailure, 'Feishu rejected'):
                    notifier.send_group('o/r', group, sha, webhook)
            output = io.StringIO()
            with redirect_stdout(output), self.assertRaisesRegex(ValueError, 'reconciliation requires attention'):
                notifier.reconcile_group('o/r', {'repository': {}}, webhook, self.destinations, now)
        self.assertEqual(3, request.call_count)
        self.assertIn('GroupWebhookAttemptsExhausted (Feishu code 11232)', output.getvalue())
        self.assertNotIn('HTTP 429', output.getvalue())

    def test_receipt_listing_failure_preserves_accepted_dates(self):
        slot, sha = self.context['batch_id'], self.context['tested_sha']
        now = datetime.fromisoformat(f'{slot}T08:00:00+08:00')
        records = {notifier.batch.START_REF: ({'first_slot': slot}, sha),
                   f'{notifier.BASIC_WEBHOOK_RECEIPTS}/{slot}': ({'text_sha256': 'old'}, sha)}
        with patch.object(notifier.batch, 'record', side_effect=lambda _, key: records.get(key)), \
                patch.object(notifier.batch, 'recorded_slots', side_effect=TimeoutError('list')), \
                patch.object(notifier, 'exhausted_group_message') as plan, \
                patch.object(notifier, 'send_group') as send:
            notifier.reconcile_group('o/r', {'repository': {}}, 'webhook', self.destinations, now)
        plan.assert_not_called()
        send.assert_not_called()

    def test_multi_run_window_checks_that_paginated_evidence_is_complete(self):
        since = datetime.fromisoformat('2026-12-04T01:00:00+08:00')
        pages = [{'total_count': 2, 'workflow_runs': [{'id': 6}]},
                 {'total_count': 2, 'workflow_runs': [{'id': 3}]}]
        with patch.object(consumer, 'invoke', return_value=pages):
            self.assertEqual([3, 6], consumer.recent_runs('o/r', 'main', since))
        with patch.object(consumer, 'invoke', return_value=pages[:1]):
            with self.assertRaisesRegex(ValueError, 'incomplete batch window'):
                consumer.recent_runs('o/r', 'main', since)

    def test_readback_checks_real_chat_and_exact_content(self):
        message = self.planned()[0]
        acknowledgement = {'message_id': 'om_group', 'chat_id': 'oc_group'}
        read = {'message_id': 'om_group', 'chat_id': 'oc_group', 'content': message['text']}
        with patch.object(consumer, 'lark', return_value={'messages': [read]}):
            self.assertEqual('om_group', consumer.readback('lark-cli', 'user', acknowledgement,
                                                           'oc_group', message)['message_id'])
        for invalid in (dict(read, chat_id='oc_other'), dict(read, content='wrong result')):
            with patch.object(consumer, 'lark', return_value={'messages': [invalid]}), \
                    self.assertRaises(ValueError):
                consumer.readback('lark-cli', 'user', acknowledgement, 'oc_group', message)



class BasicGroupCardTest(DeliveryFixture):
    def terminal(self, jobs=()):
        return {'run_started_at': '2026-12-03T17:20:00Z', 'updated_at': '2026-12-03T17:45:00Z',
                'jobs': jobs, 'attempt_status': 'in_progress'}

    def test_incomplete_evidence_keeps_verified_rows_and_names_missing_shards(self):
        result = dict(self.results['basic'], conclusion='failure')
        card = basic_card.card('o/r', result, self.terminal(), {'connector': Counter(passed=8)},
                               {'reactor-regression': ['e2e-5', 'app-1']})
        headline, table, timing, link = card['body']['elements']
        self.assertEqual('red', card['header']['template'])
        self.assertIn(basic_card.PARTIAL, headline['content'])
        self.assertIn('**8**', headline['content'])
        self.assertEqual(['-', '-', '8'], [row['passed'] for row in table['rows']])
        self.assertTrue(timing['content'].endswith(f'{basic_card.REGRESSION_PARTIAL} (app-1, e2e-5)'))
        self.assertTrue(link['content'].endswith('/actions/runs/3/attempts/1)'))

    def test_reconciliation_defers_without_projection_until_exact_report_finishes(self):
        group = self.planned()[0]
        report = {'name': 'report-basic', 'status': 'in_progress'}
        scope = {'run_id': 3}
        with patch.object(notifier, 'group_reservation', return_value=None), \
                patch.object(counts, 'retained_projection', return_value=None) as retained, \
                patch.object(notifier, 'sleep'):
            self.assertIsNone(notifier.prepare_group('o/r', group, self.terminal(),
                                                     scope, reconcile=True, deadline=monotonic() + 45))
            retained.assert_not_called()
            self.assertIsNone(notifier.prepare_group('o/r', group, self.terminal([report]),
                                                     scope, reconcile=True, deadline=monotonic() + 45))
            retained.assert_called_once()
            report['status'] = 'completed'
            result = notifier.prepare_group('o/r', group, self.terminal([report]),
                                            scope, reconcile=True, deadline=monotonic() + 45)
        self.assertIn(basic_card.UNAVAILABLE, result['text'])
        self.assertEqual(3, retained.call_count)

    def test_projection_can_reserve_while_report_is_still_running(self):
        group = self.planned()[0]
        report = {'name': 'report-basic', 'status': 'in_progress'}
        scope = {'run_id': 3}
        with patch.object(notifier, 'group_reservation', return_value=None), \
                patch.object(counts, 'retained_projection', return_value={'scope': scope}), \
                patch.object(counts, 'projection_counts', return_value=({'connector': Counter(passed=80)}, set())):
            proposed = notifier.prepare_group('o/r', group, self.terminal([report]), scope,
                                              reconcile=True, deadline=monotonic() + 45)
        self.assertIn('**80**', proposed['text'])

    def test_local_projection_survives_artifact_upload_failure(self):
        group = self.planned()[0]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'basic-counts.json'
            path.write_text('{}')
            with patch.object(notifier, 'group_reservation', return_value=None), \
                    patch.object(counts, 'projection_counts', return_value=({'connector': Counter(passed=7)}, set())), \
                    patch.object(counts, 'retained_projection') as retained:
                proposed = notifier.prepare_group('o/r', group, self.terminal(), {}, counts_path=path)
            retained.assert_not_called()
        self.assertIn('**7**', proposed['text'])

    def test_reservation_race_returns_winners_card_without_sending(self):
        group = self.planned()[0]
        result = group['results']['basic']
        sha = result['tested_sha']
        candidate = notifier.with_group_card(group, basic_card.card('o/r', result, self.terminal(), {}, set()))
        winner = notifier.with_group_card(group, basic_card.card('o/r', result, self.terminal(),
                                                                  {'connector': Counter(passed=7)}, set()))
        record = ({'card': winner['card'], 'run_id': 3, 'text_sha256': winner['text_sha256']}, sha)
        for existing in (None, record):
            with self.subTest(reservation_already_visible=existing is not None), \
                    patch.object(notifier.batch, 'record', return_value=existing), \
                    patch.object(notifier.batch, 'publish', return_value=record), \
                    patch.object(notifier, 'urlopen') as send:
                actual = notifier.send_group('o/r', candidate, sha, 'https://example.test/webhook')
            self.assertEqual(winner, actual)
            send.assert_not_called()

    def test_unreserved_card_is_deferred_until_sender_fixes_the_payload(self):
        group = self.planned()[0]
        temporary = basic_card.card('o/r', group['results']['basic'], self.terminal(), {}, set())
        counts = {'regression': Counter(passed=7)}
        original = basic_card.card('o/r', group['results']['basic'], self.terminal(), counts, set())
        candidate = notifier.with_group_card(group, temporary)
        reserved = notifier.with_group_card(group, original)
        record = {'card': original, 'run_id': 3, 'text_sha256': reserved['text_sha256']}
        run = {'id': 3, 'path': consumer.BATCH_WORKFLOW, 'head_branch': 'main', 'run_attempt': 1,
               'head_repository': {'id': 1, 'full_name': 'o/r'}, 'event': 'workflow_dispatch',
               'display_title': 'unadmitted'}
        listing = {'total_count': 1, 'artifacts': [{'name': 'nightly-delivery-basic-1', 'expired': False}]}
        artifacts = iter((candidate, group, group, group))
        def download(args, **kwargs):
            target = Path(args[args.index('--dir') + 1])
            target.mkdir()
            (target / 'notification.json').write_text(json.dumps([next(artifacts)]))
        with patch.object(consumer, 'github_run', return_value=run), \
                patch.object(consumer, 'invoke', return_value=listing), \
                patch.object(consumer.subprocess, 'run', side_effect=download), \
                patch.object(notifier.batch, 'record', side_effect=[
                    None, None, (record, self.context['tested_sha']),
                    ({'run_id': 3, 'text_sha256': group['text_sha256']}, self.context['tested_sha']),
                ]):
            self.assertEqual([], list(consumer.validated_intents('o/r', 3, 'main')))
            self.assertEqual([], list(consumer.validated_intents('o/r', 3, 'main')))
            self.assertEqual([reserved], list(consumer.validated_intents('o/r', 3, 'main')))
            self.assertEqual([group], list(consumer.validated_intents('o/r', 3, 'main')))

    def test_card_history_continues_past_the_first_page_and_rejects_missing_cursor(self):
        group = self.planned()[0]
        card = basic_card.card('o/r', group['results']['basic'], self.terminal(), {}, set())
        group = notifier.with_group_card(group, card)
        found = {'message_id': 'om_old', 'chat_id': 'oc_group',
                 'msg_type': 'interactive', 'content': group['text']}
        pages = [{'messages': [], 'has_more': True, 'page_token': 'older'},
                 {'messages': [found], 'has_more': False}]
        with patch.object(consumer, 'lark', side_effect=pages) as lark:
            ack = consumer.find_message('lark-cli', 'user', 'oc_group', group)
        self.assertEqual('om_old', ack['message_id'])
        self.assertEqual(['--page-token', 'older'], lark.call_args.args[2][-2:])
        with patch.object(consumer, 'lark', return_value={'messages': [found], 'has_more': True}):
            with self.assertRaisesRegex(ValueError, 'pagination is incomplete'):
                consumer.find_message('lark-cli', 'user', 'oc_group', group)

    def test_card_readback_uses_chat_history_when_the_card_is_not_searchable(self):
        group = self.planned()[0]
        card = basic_card.card('o/r', group['results']['basic'], self.terminal(), {}, set())
        group = notifier.with_group_card(group, card)
        found = {'message_id': 'om_group', 'chat_id': 'oc_group',
                 'msg_type': 'interactive', 'content': group['text']}
        plain = dict(found, message_id='om_text', msg_type='text')
        with patch.object(consumer, 'lark', side_effect=[{'messages': [plain, found], 'has_more': False}, {'messages': [found]}]) as lark:
            ack = consumer.find_message('lark-cli', 'user', 'oc_group', group)
            receipt = consumer.readback('lark-cli', 'user', ack, 'oc_group', group)
        self.assertEqual('+chat-messages-list', lark.call_args_list[0].args[2][0])
        self.assertEqual('om_group', receipt['message_id'])
        self.assertEqual(group['text_sha256'], receipt['text_sha256'])

    def test_success_card_has_the_approved_table_and_receipt_shape(self):
        counts = {'regression': {'passed': 15964, 'failed': 0, 'skipped': 23},
                  'integration': {'passed': 136, 'failed': 0, 'skipped': 51},
                  'connector': {'passed': 80, 'failed': 0, 'skipped': 0}}
        card = basic_card.card('o/r', self.results['basic'], self.terminal(),
                               {kind: Counter(cases) for kind, cases in counts.items()}, set())
        headline, table, timing, _ = card['body']['elements']
        self.assertEqual('green', card['header']['template'])
        self.assertIn(f'{basic_card.PASSED} **16,180**', headline['content'])
        self.assertEqual('left', table['header_style']['text_align'])
        self.assertEqual({'left'}, {column['horizontal_align'] for column in table['columns']})
        self.assertIn('01:45', timing['content'])
        expected_table = '\n'.join(('| ' + ' | '.join((basic_card.CATEGORY, basic_card.PASSED,
                                                       basic_card.FAILED, basic_card.SKIPPED)) + ' |',
                                    '|------|------|------|------|',
                                    f'| {basic_card.REGRESSION} | 15,964 | 0 | 23 |',
                                    f'| {basic_card.INTEGRATION} | 136 | 0 | 51 |',
                                    f'| {basic_card.CONNECTOR} | 80 | 0 | 0 |'))
        self.assertIn(expected_table, basic_card.readback_text(card))

    def test_missing_reports_after_basic_starts_do_not_publish_zero_counts(self):
        result = dict(self.results['basic'], conclusion='failure')
        card = basic_card.card('o/r', result, self.terminal(), {},
                               {'reactor-regression': ['app-1'], 'connector': ['shard-1']})
        self.assertIn(basic_card.UNAVAILABLE, card['body']['elements'][0]['content'])
        self.assertNotIn('table', {item['tag'] for item in card['body']['elements']})

    def test_failed_preparation_without_test_entry_does_not_plan_a_group_card(self):
        sha, slot = self.context['tested_sha'], self.context['batch_id']
        repo = {'id': 1, 'default_branch': 'main', 'full_name': 'o/r'}
        run = {'id': 3, 'path': notifier.batch.WORKFLOW, 'head_branch': 'main', 'run_attempt': 1,
               'head_repository': {'id': 1}, 'event': 'workflow_dispatch', 'actor': {'login': 'github-actions[bot]'},
               'display_title': notifier.batch.title(slot, 1, 'both', sha)}
        jobs = [{'name': name, 'status': 'completed', 'conclusion': verdict} for name, verdict in (
            ('basic / maven-inputs / prepare-inputs', 'failure'),
            ('basic / reactor-regression / test-shards (app-2)', 'skipped'),
            ('basic / real-connectors / connector-witnesses (shard-1)', 'skipped'),
            ('basic / verify-full-basic', 'failure'),
        )]
        event = {'repository': repo, 'inputs': {'daily-slot': slot, 'generation': '1', 'scope': 'both'}}
        with patch.object(notifier.chain, 'api', return_value=run), \
                patch.object(notifier.batch, 'record', return_value=({'run': 3}, sha)), \
                patch.object(counts, 'inventory', return_value=jobs) as read_jobs, \
                patch.object(notifier, 'prepare_group') as prepare:
            self.assertEqual([], notifier.message_plan('o/r', event, 3, sha, 'basic', self.destinations))
        read_jobs.assert_called_once_with('o/r', 'actions/runs/3/attempts/1/jobs', 'jobs', float('inf'))
        prepare.assert_not_called()

    def test_corrupt_exhaustion_record_fails_only_its_date(self):
        first = self.planned()[0]
        sha = self.context['tested_sha']
        slot, older = first['batch_id'], '2026-12-03'
        good = f'{notifier.batch.EXHAUSTED}/{older}'
        for corrupt in (None, 123, {'basic_report_run': 3},
                        {'basic_report_run': 3, 'last_generation': 3, 'unexecuted': None, 'aggregates': {}}):
            with self.subTest(corrupt=corrupt):
                records = {
                    notifier.batch.START_REF: ({'first_slot': older}, sha),
                    f'{notifier.batch.EXHAUSTED}/{slot}': (corrupt, sha),
                    good: ({'last_generation': 3, 'unexecuted': ['basic'], 'aggregates': {}, 'basic_report_run': 3}, sha),
                    notifier.batch.plan_name(older, 3): ({'scope': 'both', 'health_run': 6}, sha),
                }
                now = datetime.fromisoformat(f'{slot}T08:00:00+08:00')
                with patch.object(notifier.batch, 'record', side_effect=lambda _, key: records.get(key)), \
                        patch.object(notifier.batch, 'recorded_slots', return_value=set()), \
                        patch.object(notifier, 'send_group') as send, \
                        redirect_stdout(io.StringIO()) as output:
                    with self.assertRaisesRegex(ValueError, f'attention for {slot}$'):
                        notifier.reconcile_group('o/r', {'repository': {}}, 'webhook', self.destinations, now)
                send.assert_called_once()
                self.assertEqual(older, send.call_args.args[1]['batch_id'])
                self.assertIn(f'{slot}: ValueError', output.getvalue())

    def test_corrupt_dispatch_plan_fails_only_its_date(self):
        sha, slot = self.context['tested_sha'], self.context['batch_id']
        older = '2026-12-03'
        exhaustion = {'last_generation': 3, 'unexecuted': ['basic'], 'aggregates': {}, 'basic_report_run': 3}
        variants = (None, 123, {'scope': 'both'}, {'scope': 'both', 'health_run': True})
        cases = [(exhausted, value) for exhausted in (False, True) for value in variants]
        for exhausted, corrupt in [*cases, (False, {'health_run': 6}), (True, {'health_run': 6})]:
            with self.subTest(exhausted=exhausted, corrupt=corrupt):
                generation = 3 if exhausted else 1
                records = {
                    notifier.batch.START_REF: ({'first_slot': older}, sha),
                    f'{notifier.batch.EXHAUSTED}/{older}': (exhaustion, sha),
                    notifier.batch.plan_name(older, 3): ({'scope': 'both', 'health_run': 6}, sha),
                    notifier.batch.plan_name(slot, generation): (corrupt, sha),
                }
                if exhausted:
                    records[f'{notifier.batch.EXHAUSTED}/{slot}'] = (exhaustion, sha)
                now = datetime.fromisoformat(f'{slot}T08:00:00+08:00')
                with patch.object(notifier.batch, 'record', side_effect=lambda _, key: records.get(key)), \
                        patch.object(notifier.batch, 'recorded_slots', return_value=set()), \
                        patch.object(notifier, 'send_group') as send, \
                        redirect_stdout(io.StringIO()) as output:
                    with self.assertRaisesRegex(ValueError, f'attention for {slot}$'):
                        notifier.reconcile_group('o/r', {'repository': {}}, 'webhook', self.destinations, now)
                send.assert_called_once()
                self.assertEqual(older, send.call_args.args[1]['batch_id'])
                self.assertIn(f'{slot}: ValueError', output.getvalue())


    def test_over_nested_tag_json_fails_only_its_date(self):
        sha, slot = self.context['tested_sha'], self.context['batch_id']
        older = '2026-12-03'
        bad_name = f'{notifier.batch.EXHAUSTED}/{slot}'
        raw_nested = '[' * 1000 + '0' + ']' * 1000
        records = {
            notifier.batch.START_REF: {'first_slot': older},
            f'{notifier.batch.EXHAUSTED}/{older}': {
                'last_generation': 3, 'unexecuted': ['basic'], 'aggregates': {}, 'basic_report_run': 3},
            notifier.batch.plan_name(older, 3): {'scope': 'both', 'health_run': 6},
        }

        def api(_, path):
            if path.startswith('git/ref/tags/'):
                name = path.removeprefix('git/ref/tags/')
                if name not in records and name != bad_name:
                    raise subprocess.CalledProcessError(1, 'gh api')
                return {'ref': f'refs/tags/{name}', 'object': {'type': 'tag', 'sha': name}}
            name = path.removeprefix('git/tags/')
            return {'tag': name, 'object': {'type': 'commit', 'sha': sha},
                    'message': raw_nested if name == bad_name else json.dumps(records[name])}

        def decode(raw):
            if raw == raw_nested:
                raise RecursionError('decoder nesting limit')
            return json.loads(raw)

        decoder = Mock(wraps=json)
        decoder.loads.side_effect = decode
        now = datetime.fromisoformat(f'{slot}T08:00:00+08:00')
        with patch.object(notifier.chain, 'api', side_effect=api), \
                patch.object(notifier.chain, 'has_http_status', return_value=True), \
                patch.object(notifier.batch, 'json', decoder), \
                patch.object(notifier.batch, 'recorded_slots', return_value=set()), \
                patch.object(notifier, 'send_group') as send, \
                redirect_stdout(io.StringIO()) as output:
            with self.assertRaisesRegex(ValueError, f'attention for {slot}$'):
                notifier.reconcile_group('o/r', {'repository': {}}, 'webhook', self.destinations, now)
        send.assert_called_once()
        self.assertEqual(older, send.call_args.args[1]['batch_id'])
        self.assertIn(f'{slot}: ValueError', output.getvalue())

    def test_exhausted_report_uses_its_own_reservation_and_never_backfills_legacy_tags(self):
        slot, sha = self.context['batch_id'], self.context['tested_sha']
        exhausted_name = f'{notifier.batch.EXHAUSTED}/{slot}'
        exhausted = {'last_generation': 3, 'unexecuted': ['basic', 'feature'], 'aggregates': {}}
        records = {exhausted_name: (exhausted, sha),
                   notifier.batch.plan_name(slot, 3): ({'scope': 'both', 'health_run': 6}, sha)}

        with patch.object(notifier.batch, 'record', side_effect=lambda _, key: records.get(key)), \
                patch.object(notifier.batch, 'publish',
                             side_effect=lambda _, key, body, source: records.setdefault(key, (body, source))), \
                patch.object(notifier, 'urlopen', return_value=io.StringIO('{"code":0}')) as send:
            self.assertIsNone(notifier.exhausted_group_message('o/r', slot, self.destinations))
            exhausted['basic_report_run'] = 9
            message = notifier.exhausted_group_message('o/r', slot, self.destinations)
            self.assertEqual(9, message['results']['basic']['run_id'])
            self.assertEqual(self.planned()[0]['key'], message['key'])
            self.assertIn(basic_card.NOT_STARTED.format(generations=3), message['text'])
            self.assertTrue(all(element['tag'] != 'table' for element in message['card']['body']['elements']))
            self.assertIsNone(notifier.exhausted_group_message('o/r', slot, self.destinations, readback_run=9))
            notifier.send_group('o/r', message, sha, 'https://example.test/webhook')
            send.assert_called_once()
            self.assertEqual(message, notifier.exhausted_group_message('o/r', slot, self.destinations, readback_run=9))
            self.assertIsNone(notifier.exhausted_group_message('o/r', slot, self.destinations, readback_run=8))
            self.assertIsNone(notifier.exhausted_group_message('o/r', slot, self.destinations, readback_run=9,
                                                              expected_sha='b' * 40))
            exhausted['aggregates']['basic'] = 'success'
            with self.assertRaisesRegex(ValueError, 'verified exhaustion'):
                notifier.exhausted_group_message('o/r', slot, self.destinations)

    def test_health_run_can_confirm_a_report_when_no_batch_acquired_ownership(self):
        slot, sha = self.context['batch_id'], self.context['tested_sha']
        run = {'id': 6, 'path': notifier.batch.HEALTH, 'head_branch': 'main', 'run_attempt': 1,
               'head_repository': {'id': 42, 'full_name': 'o/r'}, 'event': 'schedule'}
        records = {f'{notifier.batch.EXHAUSTED}/{slot}': (
            {'last_generation': 3, 'unexecuted': ['basic', 'feature'], 'aggregates': {}, 'basic_report_run': 6}, sha),
            notifier.batch.plan_name(slot, 3): ({'scope': 'both', 'health_run': 5}, sha)}
        aliases = {'group': {'receive_id_type': 'chat_id', 'receive_id': 'nightly-basic-group'}}
        with patch.object(notifier.batch, 'record', side_effect=lambda _, key: records.get(key)), \
                patch.object(notifier.batch, 'recorded_slots', return_value={slot}), \
                patch.object(consumer, 'github_run', return_value=run):
            self.assertEqual([], list(consumer.validated_intents('o/r', 6, 'main')))
            message = notifier.exhausted_group_message('o/r', slot, aliases)
            records[f"nightly-control/delivery/{message['key']}"] = (
                {'run_id': 6, 'text_sha256': message['text_sha256'], 'card': message['card']}, sha)
            self.assertEqual([message], list(consumer.validated_intents('o/r', 6, 'main')))

    def test_health_run_can_confirm_multiple_dates_without_blocking_other_readbacks(self):
        first = self.planned()[0]
        self.context['batch_id'] = self.results['basic']['batch_id'] = '2026-12-05'
        self.results.pop('feature')
        second = self.planned()[0]
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(consumer, 'validated_intents', return_value=[first, second]), \
                patch.object(consumer, 'deliver_message', side_effect=[ValueError('No exact message'), None]) as verify, \
                patch.object(sys, 'argv', ['consumer', '--repo', 'o/r', '--run', '6', '--confirm-basic-receipt',
                                           '--ledger', str(Path(directory) / 'ledger.json')]):
            with self.assertRaises(SystemExit):
                consumer.main()
        self.assertEqual([first, second], [call.args[1] for call in verify.call_args_list])

    def test_health_run_keeps_unaffected_dates_when_a_reservation_cannot_be_loaded(self):
        first = self.planned()[0]
        run = {'id': 6, 'path': notifier.batch.HEALTH, 'head_branch': 'main', 'run_attempt': 1,
               'head_repository': {'id': 42, 'full_name': 'o/r'}, 'event': 'schedule'}
        errors = []
        with patch.object(consumer, 'github_run', return_value=run), \
                patch.object(notifier.batch, 'recorded_slots', return_value={'2026-12-03', '2026-12-04'}), \
                patch.object(consumer, 'exhausted_group_message', side_effect=[TimeoutError('read'), first]):
            self.assertEqual([first], list(consumer.validated_intents('o/r', 6, 'main', errors)))
        self.assertEqual(['2026-12-03 basic: TimeoutError'], errors)

    def test_exact_health_receipt_bypasses_the_historical_listing(self):
        group = self.planned()[0]
        run = {'id': 3, 'path': notifier.batch.HEALTH, 'head_branch': 'main', 'run_attempt': 1,
               'head_repository': {'id': 42, 'full_name': 'o/r'}, 'event': 'schedule'}
        with patch.object(consumer, 'github_run', return_value=run), \
                patch.object(notifier.batch, 'recorded_slots',
                             side_effect=subprocess.CalledProcessError(1, 'listing')) as listing, \
                patch.object(consumer, 'exhausted_group_message', return_value=group) as lookup, \
                patch.object(consumer, 'dispatch') as dispatch, \
                patch.object(sys, 'argv', ['consumer', '--repo', 'o/r', '--run', '3', '--confirm-basic-receipt',
                                           '--basic-slot', group['batch_id'], '--ledger', 'unused']):
            consumer.main()
        self.assertEqual([group], dispatch.call_args.args[1])
        self.assertEqual(group['batch_id'], lookup.call_args.args[1])
        self.assertEqual(3, lookup.call_args.kwargs['readback_run'])
        listing.assert_not_called()

    def test_interrupted_basic_uses_its_own_completion_without_feature_or_skipped_jobs(self):
        self.results['basic']['conclusion'] = 'cancelled'
        group = self.planned()[0]
        jobs = [
            {'name': 'basic / reactor-regression / test-shards (app-2)', 'conclusion': 'cancelled',
             'completed_at': '2026-12-03T17:28:00Z'},
            {'name': 'basic / verify-full-basic', 'conclusion': 'skipped',
             'completed_at': '2026-12-03T17:30:00Z'},
            {'name': 'feature / verify-full-feature', 'conclusion': 'failure',
             'completed_at': '2026-12-03T17:45:00Z'},
        ]
        with patch.object(notifier.batch, 'record', return_value=None):
            card = notifier.prepare_group('o/r', group, self.terminal(jobs), {})
            unknown_time = notifier.prepare_group('o/r', group, self.terminal(jobs[1:]), {})
        self.assertIn('01:28', card['text'])
        self.assertNotIn('01:30', card['text'])
        self.assertNotIn('01:45', card['text'])
        self.assertIn(basic_card.CANCELLED, unknown_time['text'])
        self.assertNotIn(basic_card.COMPLETED, unknown_time['text'])

    def test_retry_uses_exact_card_after_reports_disappear_and_keeps_legacy_receipts(self):
        group = self.planned()[0]
        result = group['results']['basic']
        records = {}
        def record(_, name):
            return records.get(name)
        def publish(_, name, value, sha):
            return records.setdefault(name, (value, sha))
        sha = result['tested_sha']
        webhook = 'https://example.test/webhook'
        with patch.object(notifier.batch, 'record', side_effect=record), \
                patch.object(notifier.batch, 'publish', side_effect=publish), \
                patch.object(notifier, 'urlopen', side_effect=[
                    io.StringIO('{"code":19024}'), io.StringIO('{"code":0}')]) as send:
            prepared = notifier.prepare_group('o/r', group, self.terminal(), {})
            with self.assertRaisesRegex(ValueError, 'Feishu rejected'):
                notifier.send_group('o/r', prepared, sha, webhook)
            retry = notifier.prepare_group('o/r', group, {}, {})
            self.assertEqual(prepared, retry)
            notifier.send_group('o/r', retry, sha, webhook)
            first, second = [call.args[0].data for call in send.call_args_list]
            self.assertEqual(first, second)
            self.assertEqual({'msg_type': 'interactive', 'card': prepared['card']}, json.loads(first))
            records.clear()
            records[f"nightly-control/delivery/{group['key']}"] = ({'text_sha256': group['text_sha256'], 'run_id': result['run_id']}, sha)
            self.assertEqual(group, notifier.prepare_group('o/r', group, {}, {}))


class BasicCountProjectionTest(unittest.TestCase):
    def setUp(self):
        self.sha = 'a' * 40
        self.scope = {'tested_sha': self.sha, 'run_id': 3}
        self.cohort = 'c' * 64
        self.tests = [{'module': 'app', 'kind': 'unit', 'class': 'Suite'},
                      {'module': 'app', 'kind': 'unit', 'class': 'Zero'}]

    def archive(self, directory, *, another_attempt=False, other_report=False):
        binding = dict(shard_id='rest', source_sha=self.sha, cohort_hash=self.cohort)
        marker = 'app/target/invocation.json'
        provenance = dict(binding, invocation_id='1' * 32, execution='github-actions', status='success',
                          run_id='3', run_attempt=2 if another_attempt else 1)
        files = {marker: json.dumps(provenance).encode(), 'app/target/jacoco.exec': bytes(32 * counts.MIB)}
        for name, cases in [('Suite', ''), ('Suite$Nested', '<testcase/>'), ('Zero', '')]:
            path = f'app/target/surefire-reports/TEST-{name}.xml'
            files[path] = f'<testsuite name="{name}" tests="{int(bool(cases))}">{cases}</testsuite>'.encode()
        manifest = dict(binding, schema=2, tests=self.tests, provenance=provenance, provenance_path=marker,
                        report_classes=['Suite', 'Suite$Nested', 'Zero'],
                        statistics=dict(reported_classes=3, tests=1, skipped=0, zero_case_classes=2),
                        files={name: sha256(data).hexdigest() for name, data in files.items()})
        if other_report:
            name = 'app/target/surefire-reports/TEST-Suite$Nested.xml'
            files[name] = files[name].replace(b'<testcase/>', b'<testcase name="other"/>')
        path = Path(directory) / 'rest.zip'
        with zipfile.ZipFile(path, 'w') as archive:
            archive.writestr('rest/manifest.json', json.dumps(manifest))
            for name, data in files.items():
                archive.writestr('rest/files/' + name, data)
        return path

    def test_counts_junit_in_zip_above_old_cutoff_without_reading_coverage(self):
        with tempfile.TemporaryDirectory() as directory:
            path = self.archive(directory)
            self.assertGreater(path.stat().st_size, 32 * counts.MIB)
            read = counts.member
            with patch.object(counts, 'member', side_effect=read) as member:
                row = counts.count_result(path, 'reactor-regression', 'rest', self.tests,
                                          self.scope, self.cohort, monotonic() + 30)
        self.assertEqual({'regression': dict(passed=1, failure=0, error=0, skipped=0)}, row['counts'])
        self.assertEqual((3, 2, 1), (row['reports'], row['zero_reports'], row['zero_classes']))
        self.assertFalse(any('jacoco' in call.args[1] for call in member.call_args_list))

    def test_rejects_cross_attempt_unpack_and_report_swap(self):
        for settings, diagnostic in (({'another_attempt': True}, 'first attempt'),
                                     ({'other_report': True}, 'manifest digest')):
            with self.subTest(settings=settings), tempfile.TemporaryDirectory() as directory:
                path = self.archive(directory, **settings)
                with self.assertRaisesRegex(ValueError, diagnostic):
                    counts.count_result(path, 'reactor-regression', 'rest', self.tests, self.scope,
                                        self.cohort, monotonic() + 30)

    def test_distinguishes_errors_failures_and_skips_in_report_contract(self):
        raw = (b'<testsuite name="Suite" tests="4" failures="1" errors="1" skipped="1">'
               b'<testcase><error/></testcase><testcase><failure/></testcase>'
               b'<testcase><skipped/></testcase><testcase/></testsuite>')
        self.assertEqual(dict(passed=1, failure=1, error=1, skipped=1), counts.parse_report(raw, 'Suite'))
        with self.assertRaisesRegex(ValueError, 'outcome count'):
            counts.parse_report(raw.replace(b'errors="1"', b'errors="0"'), 'Suite')


    def test_download_checks_observed_size_and_digest(self):
        raw = b'zip evidence'
        item = dict(id=7, size_in_bytes=len(raw), digest='sha256:' + sha256(raw).hexdigest())
        popen = subprocess.Popen

        def write_bytes(command, **kwargs):
            return popen([sys.executable, '-c', 'import sys; sys.stdout.buffer.write(' + repr(payload) + ')'], **kwargs)

        with tempfile.TemporaryDirectory() as directory, patch.object(counts.subprocess, 'Popen', side_effect=write_bytes):
            target = Path(directory) / 'evidence.zip'
            payload = raw
            counts.download('o/r', item, target, len(raw), monotonic() + 5)
            self.assertEqual(raw, target.read_bytes())
            for payload, reason in ((raw[:-1], 'retained digest'), (b'a' * len(raw), 'retained digest'),
                                    (raw + b'a', 'declared size')):
                with self.subTest(reason=reason), self.assertRaisesRegex(ValueError, reason):
                    counts.download('o/r', item, target, len(raw), monotonic() + 5)

    def test_download_terminates_a_stalled_process_at_deadline(self):
        raw = b'zip evidence'
        item = dict(id=7, size_in_bytes=len(raw), digest='sha256:' + sha256(raw).hexdigest())
        popen = subprocess.Popen
        started = []
        def stall(command, **kwargs):
            child = popen([sys.executable, '-c', 'import time; time.sleep(10)'], **kwargs)
            started.append(child)
            return child
        with tempfile.TemporaryDirectory() as directory, patch.object(counts.subprocess, 'Popen', side_effect=stall):
            with self.assertRaises((TimeoutError, subprocess.TimeoutExpired)):
                counts.download('o/r', item, Path(directory) / 'result.zip', len(raw), monotonic() + 1, timeout=0.1)
        self.assertIsNotNone(started[0].returncode)

    def test_catalog_repeated_rows_cannot_mask_missing_artifact(self):
        first, second = {'id': 1}, {'id': 2}
        with patch.object(counts.chain, 'api', side_effect=[
                {'total_count': 2, 'artifacts': [first]},
                {'total_count': 2, 'artifacts': [first]},
                {'total_count': 2, 'artifacts': [second]}]) as read:
            self.assertEqual([first, second],
                             counts.artifacts('o/r', 3, monotonic() + 5))
        self.assertEqual(3, read.call_count)

    def test_projection_keeps_verified_counts_and_lists_unknown_and_zero_case_shards(self):
        def evidence(artifact):
            return {'artifact_id': artifact, 'digest': 'sha256:' + 'a' * 64}

        def record(shard, artifact, job, passed):
            return dict(evidence(artifact), family='reactor-regression', shard=shard, job_id=job,
                        invocation_id='1' * 32, reports=1, zero_classes=int(passed == 0),
                        zero_reports=int(passed == 0),
                        counts={'integration': dict(passed=passed, failure=0, error=0, skipped=0)})

        projection = {'schema': 1, 'scope': self.scope, 'source': evidence(1), 'plans': {
            'reactor-regression': dict(evidence(2), plan_sha256=self.cohort, shards=['e2e-1', 'e2e-2']),
            'connector': dict(evidence(3), plan_sha256=self.cohort, shards=['shard-3']),
        }, 'records': [
            dict(record('e2e-1', 10, 11, 4), reports=2, zero_classes=1, zero_reports=1),
            record('e2e-2', 20, 22, 0),
            {'family': 'connector', 'shard': 'shard-3', 'job_id': 33, 'unknown': 'Producer did not succeed'},
        ]}
        jobs = [{'name': f'basic / reactor-regression / test-shards (e2e-{shard})',
                 'id': job, 'status': 'completed', 'conclusion': 'success'} for shard, job in ((1, 11), (2, 22))]
        verified, missing = counts.projection_counts(projection, self.scope, jobs)
        self.assertEqual({'integration': Counter(passed=4, failed=0, skipped=0)}, verified)
        self.assertEqual({'connector': ['shard-3'], 'reactor-regression': ['e2e-1', 'e2e-2']}, missing)


if __name__ == '__main__':
    unittest.main()
