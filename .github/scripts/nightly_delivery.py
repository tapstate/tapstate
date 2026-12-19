"""Plan Nightly messages and track delivery separately from test conclusions.

The caller verifies origin against GitHub, serializes ledger writes, and durably
stores begin_send() before contacting the transport. These pure operations do
not authenticate an origin or send a message. A transport timeout stays unknown
until a recipient-and-content readback confirms delivery or proves no send.
"""

import argparse
import copy
import hashlib
import json
import re
import sys


TERMINAL_CONCLUSIONS = {'success', 'failure', 'cancelled', 'timed_out', 'skipped', 'unknown'}


def digest(value):
    return hashlib.sha256(value.encode('utf-8')).hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def completed_result(result, context, lane):
    if result is None or result.get('status') != 'completed':
        return None
    require(result.get('tested_sha') == context['tested_sha'], 'Result belongs to another tested source')
    require(result.get('lane') == lane and result.get('batch_id') == context['batch_id'],
            'Result belongs to another suite or logical batch')
    require(result.get('conclusion') in TERMINAL_CONCLUSIONS, 'Invalid terminal test conclusion')
    require(isinstance(result.get('run_id'), int) and result['run_id'] > 0, 'Missing result run identity')
    require(result.get('attempt') == 1, 'Diagnostic rerun cannot supply a first-attempt notification')
    return {key: result[key] for key in ('run_id', 'attempt', 'tested_sha', 'conclusion', 'lane', 'batch_id')}


def text_report(repo, lane, batch_id, tested_sha, results):
    title = 'Nightly Test | Basic' if lane == 'basic' else f'Nightly {lane.title()}'
    lines = [f"{title} | {repo} | {batch_id}", f"Source: {tested_sha}"]
    for name, result in results.items():
        lines.extend((f"{name.title()}: {result['conclusion']}",
                      f"https://github.com/{repo}/actions/runs/{result['run_id']}/attempts/1"))
    return '\n'.join(lines)


def plan(context, results, destinations):
    """Return messages for a GitHub-verified purpose and first-attempt results."""
    require(re.fullmatch(r'[^/\s]+/[^/\s]+', context.get('repository', '')) is not None,
            'Missing repository identity')
    require(re.fullmatch(r'[a-f0-9]{40}', context.get('tested_sha', '')) is not None,
            'Missing exact tested source')
    require(isinstance(context.get('batch_id'), str) and bool(context['batch_id'].strip()),
            'Missing logical batch identity')
    if context.get('attempt') != 1:
        return []
    purpose = context.get('purpose')
    if purpose not in ('daily', 'manual'):
        return []
    origin = context.get('origin', {})
    require(origin.get('verified') is True, 'Notification origin has not been verified')
    require(isinstance(origin.get('run_id'), int) and origin['run_id'] > 0,
            'Missing verified origin run')
    if purpose == 'daily':
        require(origin.get('kind') == 'scheduled_health', 'Daily origin is not a verified scheduled poll')
        require(context.get('scope') == 'both', 'Daily batch must select both suites')
        routes = [('basic', 'group'), ('feature', 'owner')]
    else:
        require(origin.get('kind') == 'user_dispatch', 'Manual origin is not a user dispatch')
        if context.get('scope') != 'both':
            return []
        routes = [('both', 'owner')]
    messages = []
    for lane, destination in routes:
        lanes = ('basic', 'feature') if lane == 'both' else (lane,)
        selected = {}
        for name in lanes:
            result = completed_result(results.get(name), context, name)
            if result is None:
                break
            selected[name] = result
        if len(selected) != len(lanes):
            continue
        target = destinations.get(destination, {})
        expected_type = 'chat_id' if destination == 'group' else 'open_id'
        require(target.get('receive_id_type') == expected_type, 'Invalid notification destination type')
        require(isinstance(target.get('receive_id'), str) and bool(target['receive_id'].strip()),
                'Missing notification destination')
        content = text_report(context['repository'], lane, context['batch_id'], context['tested_sha'], selected)
        identity = [context['repository'], context['batch_id'], lane, destination,
                    target['receive_id_type'], target['receive_id']]
        key = digest(json.dumps(identity, separators=(',', ':')))
        messages.append({'key': key, 'batch_id': context['batch_id'], 'lane': lane,
                         'destination': destination, 'target': dict(target), 'text': content,
                         'text_sha256': digest(content), 'results': selected})
    return messages


def enqueue(ledger, messages):
    """Preserve prior states so an ambiguous transmission cannot become new."""
    updated = copy.deepcopy(ledger)
    for message in messages:
        prior = updated.get(message['key'])
        if prior is not None:
            require(prior['message'] == message, 'Existing notification identity has different content')
            continue
        updated[message['key']] = {'state': 'enqueued', 'send_attempts': 0, 'message': message}
    return updated


def begin_send(ledger, key):
    """Persist the returned unknown state before making any transport request."""
    updated = copy.deepcopy(ledger)
    entry = updated[key]
    require(entry['state'] in ('enqueued', 'failed'), 'Delivery requires readback before any further send')
    entry.update(state='unknown', send_attempts=entry['send_attempts'] + 1)
    entry.pop('error', None)
    return updated


def record_failure(ledger, key, reason, *, definitely_not_sent=False):
    updated = copy.deepcopy(ledger)
    entry = updated[key]
    require(entry['state'] == 'unknown', 'No pending transmission to fail')
    require(isinstance(reason, str) and bool(reason.strip()), 'Missing transport failure reason')
    entry.update(state='failed' if definitely_not_sent else 'unknown', error=reason)
    return updated


def confirm_readback(ledger, key, receipt):
    """Accept only an independently read message with the expected target/body."""
    updated = copy.deepcopy(ledger)
    entry = updated[key]
    require(entry['state'] in ('unknown', 'sent-readback'), 'No transmission available for readback')
    message = entry['message']
    require(receipt.get('readback') is True, 'Send acknowledgement cannot prove message readback')
    require(isinstance(receipt.get('message_id'), str) and bool(receipt['message_id'].strip()),
            'Missing readback message identity')
    require(receipt.get('target') == message['target'], 'Readback recipient does not match')
    require(receipt.get('text_sha256') == message['text_sha256'], 'Readback content does not match')
    if entry['state'] == 'sent-readback':
        require(entry['receipt'] == receipt, 'Notification already has a different confirmed message')
    entry.update(state='sent-readback', receipt=dict(receipt))
    entry.pop('error', None)
    return updated


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('operation', choices=('plan', 'begin', 'failed', 'confirm'))
    args = parser.parse_args()
    request = json.load(sys.stdin)
    ledger = request.get('ledger', {})
    if args.operation == 'plan':
        messages = plan(request['context'], request['results'], request['destinations'])
        response = {'messages': messages, 'ledger': enqueue(ledger, messages)}
    elif args.operation == 'begin':
        response = {'ledger': begin_send(ledger, request['key'])}
    elif args.operation == 'failed':
        response = {'ledger': record_failure(ledger, request['key'], request['reason'],
                                             definitely_not_sent=request.get('definitely_not_sent') is True)}
    else:
        response = {'ledger': confirm_readback(ledger, request['key'], request['receipt'])}
    json.dump(response, sys.stdout, sort_keys=True, indent=2)
    sys.stdout.write('\n')


if __name__ == '__main__':
    main()
