"""Send verified batch notifications with the official Feishu CLI and a local ledger."""

import argparse
import fcntl
import json
from datetime import date, datetime
import os
import re
from pathlib import Path
import subprocess
import tempfile
from urllib.parse import urlencode

import nightly_basic_card as basic_card
import nightly_batch_control as batch
import nightly_chain as chain
import nightly_delivery as delivery
from nightly_notification_intent import (
    confirm_group_readback, exhausted_group_message, group_reservation, message_plan, reserved_group_message,
)


BATCH_WORKFLOW = '.github/workflows/nightly-batch.yml'
ROUTES = {'basic': 'group', 'feature': 'owner', 'both': 'owner'}


class DefinitelyNotSent(ValueError):
    pass


def invoke(args):
    reply = subprocess.run(args, capture_output=True, text=True, timeout=60, check=True)
    return json.loads(reply.stdout)


def github_run(repo, run_id):
    return invoke(['gh', 'api', f'repos/{repo}/actions/runs/{run_id}/attempts/1'])


def recent_runs(repo, branch, since):
    query = urlencode({'branch': branch, 'event': 'workflow_dispatch',
                       'created': '>=' + since.isoformat(), 'per_page': 100})
    pages = invoke(['gh', 'api', '--paginate', '--slurp',
                    f'repos/{repo}/actions/workflows/nightly-batch.yml/runs?{query}'])
    runs = {run['id']: run for page in pages for run in page['workflow_runs']}
    if pages and len(runs) < pages[0]['total_count']:
        raise ValueError('GitHub returned an incomplete batch window. Inspect a shorter interval.')
    return sorted(runs)


def validated_intents(repo, run_id, branch, errors=None, *, basic_slot=None):
    own_errors = errors is None
    errors = [] if own_errors else errors
    run = github_run(repo, run_id)
    head_repository = run.get('head_repository') or {}
    repository = {'full_name': repo, 'default_branch': branch, 'id': head_repository.get('id')}
    aliases = {'group': {'receive_id_type': 'chat_id', 'receive_id': 'nightly-basic-group'},
               'owner': {'receive_id_type': 'open_id', 'receive_id': 'nightly-owner'}}
    if (chain.owned(run, repository, batch.HEALTH) and run.get('event') == 'schedule'
            and run.get('id') == run_id and head_repository.get('full_name') == repo):
        # An exact date is independent of the historical tag listing and other dates.
        slots = [basic_slot] if basic_slot is not None else sorted(batch.recorded_slots(repo, batch.EXHAUSTED))
        for slot in slots:
            try:
                message = exhausted_group_message(repo, slot, aliases, readback_run=run_id)
            except (KeyError, OSError, subprocess.SubprocessError, TypeError, ValueError) as error:
                errors.append(f'{slot} basic: {type(error).__name__}')
                continue
            if message is not None:
                yield message
        if own_errors and errors:
            raise ValueError('Nightly lane evidence requires attention: ' + ', '.join(errors))
        return
    if (run.get('path', '').split('@', 1)[0] != BATCH_WORKFLOW
            or run.get('head_branch') != branch or run.get('event') != 'workflow_dispatch'
            or run.get('run_attempt') != 1
            or (run.get('head_repository') or {}).get('full_name') != repo):
        raise ValueError('Delivery source is not the first attempt of a default-branch Nightly batch')
    if re.fullmatch(r'Nightly Test Batch \(both\) @ [a-f0-9]{40} \| Auto [a-f0-9-]{36}',
                    run.get('display_title', '')):
        return
    planned = re.fullmatch(
        r'Nightly Test Batch \((both|basic|feature)\) @ ([a-f0-9]{40}) \| Daily (\d{4}-\d{2}-\d{2})/([1-9][0-9]*)',
        run.get('display_title', ''))
    if basic_slot is not None:
        if not planned or planned[3] != basic_slot or planned[1] not in ('both', 'basic'):
            raise ValueError('The Basic date does not match the selected daily batch')
        scope, sha, slot, generation = planned.groups()
        event = {'repository': repository, 'inputs': {'daily-slot': slot, 'generation': generation, 'scope': scope}}
        yield from message_plan(repo, event, run_id, sha, 'basic', aliases, group_readback=True)
        return
    listing = invoke(['gh', 'api', f'repos/{repo}/actions/runs/{run_id}/artifacts?per_page=100'])
    if listing['total_count'] > len(listing['artifacts']):
        listing = {'artifacts': [item for page in invoke(
            ['gh', 'api', '--paginate', '--slurp', f'repos/{repo}/actions/runs/{run_id}/artifacts?per_page=100'])
                                 for item in page['artifacts']]}
    names = {item['name'] for item in listing['artifacts'] if not item['expired']}
    reported = set()
    basic_archive_error = None
    with tempfile.TemporaryDirectory() as directory:
        for lane in ROUTES:
            name = f'nightly-delivery-{lane}-1'
            if name not in names:
                continue
            reported.add(lane)
            target = Path(directory) / lane
            try:
                subprocess.run(['gh', 'run', 'download', str(run_id), '--repo', repo, '--name',
                                name, '--dir', str(target)], timeout=90, check=True)
                messages = json.loads((target / 'notification.json').read_text())
                if not isinstance(messages, list):
                    raise ValueError('Nightly delivery artifact is not a message list')
                for message in messages:
                    verify_message(message, lane, run_id)
                if lane == 'basic':
                    reserved = [reserved_group_message(message, group_reservation(repo, message), repo=repo)
                                for message in messages]
                    messages = [message for message in reserved if message is not None]
                    if not messages:
                        reported.discard(lane)
            except (KeyError, OSError, subprocess.SubprocessError, TypeError, ValueError) as error:
                if lane == 'basic':
                    reported.discard(lane)
                    basic_archive_error = f'{run_id} {lane}: {type(error).__name__}'
                else:
                    errors.append(f'{run_id} {lane}: {type(error).__name__}')
                continue
            yield from messages
    if planned:
        scope, sha, slot, generation = planned.groups()
        event = {'repository': repository, 'inputs': {'daily-slot': slot, 'generation': generation, 'scope': scope}}
        for lane in ('basic', 'feature'):
            if lane not in reported and scope in ('both', lane):
                try:
                    fallback = message_plan(repo, event, run_id, sha, lane, aliases, group_readback=True)
                    if lane == 'basic' and fallback:
                        basic_archive_error = None
                    yield from fallback
                except (KeyError, OSError, subprocess.SubprocessError, TypeError, ValueError) as error:
                    errors.append(f'{run_id} {lane}: {type(error).__name__}')
        if basic_archive_error:
            errors.append(basic_archive_error)
        if own_errors and errors:
            raise ValueError('Nightly lane evidence requires attention: ' + ', '.join(errors))
        return
    manual = re.fullmatch(r'Nightly Test Batch \(both\) @ ([a-f0-9]{40})', run.get('display_title', ''))
    if manual and 'both' not in reported and run['status'] == 'completed':
        event = {'repository': repository, 'inputs': {'scope': 'both'}}
        yield from message_plan(repo, event, run_id, manual[1], 'both', aliases)
    if basic_archive_error:
        errors.append(basic_archive_error)
    if own_errors and errors:
        raise ValueError('Nightly lane evidence requires attention: ' + ', '.join(errors))


def verify_message(message, lane, run_id):
    selected = {'basic', 'feature'} if lane == 'both' else {lane}
    if 'card' in message and (lane != 'basic' or basic_card.readback_text(message['card']) != message['text']):
        raise ValueError('Nightly card does not match its readback content and route')
    if (lane not in ROUTES or message['lane'] != lane or message['destination'] != ROUTES[lane]
            or set(message['results']) != selected or delivery.digest(message['text']) != message['text_sha256']
            or any(result['run_id'] != run_id or result['attempt'] != 1
                   or result['lane'] != name or result['batch_id'] != message['batch_id']
                   for name, result in message['results'].items())):
        raise ValueError('Nightly delivery intent does not match its attempt and route')


def lark(command, identity, arguments):
    response = invoke([command, 'im', *arguments, '--as', identity, '--format', 'json'])
    if (not isinstance(response, dict) or response.get('ok') is not True
            or response.get('identity') != identity or not isinstance(response.get('data'), dict)):
        raise ValueError('Feishu command did not confirm the requested identity and success')
    return response['data']


def send(command, identity, message):
    target = message['target']
    flag = '--chat-id' if target['receive_id_type'] == 'chat_id' else '--user-id'
    try:
        return lark(command, identity, ['+messages-send', flag, target['receive_id'], '--text', message['text'],
                                        '--idempotency-key', message['key'][:50]])
    except OSError as error:
        # subprocess.run raises OSError when the executable cannot be started.
        raise DefinitelyNotSent('Feishu CLI could not start') from error


def readback(command, identity, acknowledgement, expected_chat, message):
    message_id = acknowledgement['message_id']
    if acknowledgement['chat_id'] != expected_chat:
        raise ValueError('Feishu send response belongs to a different chat')
    data = lark(command, identity, ['+messages-mget', '--message-ids', message_id, '--no-reactions'])
    messages = data.get('messages')
    if not isinstance(messages, list) or any(not isinstance(item, dict) for item in messages):
        raise ValueError('Feishu readback returned an invalid message list')
    matches = [item for item in messages if item.get('message_id') == message_id]
    if (len(matches) != 1 or matches[0].get('chat_id') != expected_chat
            or matches[0].get('deleted')
            or ('card' in message and matches[0].get('msg_type') != 'interactive')
            or delivery.digest(matches[0]['content']) != message['text_sha256']):
        raise ValueError('Feishu readback does not match the intended chat and text')
    return {'readback': True, 'message_id': message_id, 'target': message['target'],
            'text_sha256': message['text_sha256']}


def message_items(data):
    items = data.get('messages')
    if not isinstance(items, list) or any(not isinstance(item, dict) for item in items):
        raise ValueError('Feishu search returned an invalid message list')
    return items


def card_history(command, identity, chat, batch_id):
    start = f"{batch_id}T00:00:00+08:00"
    end = datetime.now().astimezone().isoformat(timespec='seconds')
    args = ['+chat-messages-list', '--chat-id', chat, '--start', start, '--end', end,
            '--no-reactions', '--page-size', '50']
    seen = set()
    cursor = []
    while True:
        data = lark(command, identity, args + cursor)
        yield from message_items(data)
        if data.get('has_more') is False:
            return
        token = data.get('page_token')
        if data.get('has_more') is not True or not isinstance(token, str) or not token or token in seen:
            raise ValueError('Feishu card history pagination is incomplete')
        seen.add(token)
        cursor = ['--page-token', token]


def find_message(command, identity, chat, message):
    if 'card' in message:
        messages = card_history(command, identity, chat, message['batch_id'])
    else:
        data = lark(command, identity, ['+messages-search', '--chat-id', chat, '--query',
                                       message['text'].splitlines()[0], '--no-reactions', '--page-all', '--page-limit', '2'])
        messages = message_items(data)
    matches = [item for item in messages if item.get('chat_id') == chat and not item.get('deleted')
               and ('card' not in message or item.get('msg_type') == 'interactive')
               and item.get('content') == message['text']]
    if len(matches) != 1:
        raise ValueError('The message search did not identify one exact delivery')
    return {'message_id': matches[0]['message_id'], 'chat_id': chat}


def store(path, ledger):
    with tempfile.NamedTemporaryFile(mode='w', dir=path.parent, delete=False) as output:
        json.dump(ledger, output, indent=2, sort_keys=True)
        output.flush()
        os.fsync(output.fileno())
        staged = Path(output.name)
    staged.replace(path)
    directory = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def valid_acknowledgement(value):
    return (isinstance(value, dict) and all(isinstance(value.get(key), str) and value[key].strip()
                                         for key in ('message_id', 'chat_id')))


def deliver_message(args, planned):
    owner = planned['destination'] == 'owner'
    chat = args.owner_chat if owner else args.group_chat
    target_id = args.owner_open_id if owner else args.group_chat
    if not chat or not target_id:
        raise ValueError('The configured destination needs both a send identity and a verified chat ID')
    ledger = json.loads(args.ledger.read_text()) if args.ledger.exists() else {}
    message = {**planned, 'target': {**planned['target'], 'receive_id': target_id}}
    key = message['key']
    ledger = delivery.enqueue(ledger, [message])
    entry = ledger[key]
    settle_group = getattr(args, 'confirm_basic_receipt', False)
    if entry['state'] == 'sent-readback':
        if settle_group:
            acknowledgement = {'message_id': entry['receipt']['message_id'], 'chat_id': chat}
            receipt = readback(args.lark, args.as_identity, acknowledgement, chat, message)
            confirm_group_readback(args.repo, message, receipt)
        return
    if entry['state'] in ('enqueued', 'failed'):
        ledger = delivery.begin_send(ledger, key)
        store(args.ledger, ledger)
        if owner:
            try:
                acknowledgement = send(args.lark, args.as_identity, message)
            except DefinitelyNotSent as error:
                ledger = delivery.record_failure(ledger, key, str(error), definitely_not_sent=True)
                store(args.ledger, ledger)
                raise
            if valid_acknowledgement(acknowledgement):
                ledger[key]['acknowledgement'] = acknowledgement
                store(args.ledger, ledger)
    acknowledgement = ledger[key].get('acknowledgement')
    if not valid_acknowledgement(acknowledgement):
        ledger[key].pop('acknowledgement', None)
        store(args.ledger, ledger)
        acknowledgement = find_message(args.lark, args.as_identity, chat, message)
    receipt = readback(args.lark, args.as_identity, acknowledgement, chat, message)
    ledger = delivery.confirm_readback(ledger, key, receipt)
    store(args.ledger, ledger)
    if settle_group:
        confirm_group_readback(args.repo, message, receipt)
    print(f"{message['batch_id']} {message['lane']}: verified {receipt['message_id']}")


def dispatch(args, messages):
    args.ledger.parent.mkdir(parents=True, exist_ok=True)
    errors = []
    with args.ledger.with_suffix('.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        for planned in messages:
            try:
                deliver_message(args, planned)
            except (KeyError, OSError, subprocess.SubprocessError, ValueError) as error:
                errors.append(f"{planned['batch_id']} {planned['lane']}: {type(error).__name__}")
    if errors:
        raise ValueError('Nightly delivery requires attention: ' + ', '.join(errors))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--repo', required=True)
    parser.add_argument('--branch', default='main')
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument('--run', type=int)
    source.add_argument('--since', type=datetime.fromisoformat, help='Inspect runs created since an ISO-8601 timestamp')
    parser.add_argument('--ledger', type=Path)
    parser.add_argument('--lark', default='lark-cli')
    parser.add_argument('--as-identity', choices=('user', 'bot'), default='user')
    parser.add_argument('--group-chat')
    parser.add_argument('--basic-slot', type=date.fromisoformat, help='Confirm one Basic report date (YYYY-MM-DD)')
    parser.add_argument('--owner-open-id')
    parser.add_argument('--owner-chat')
    action = parser.add_mutually_exclusive_group()
    action.add_argument('--send', action='store_true')
    action.add_argument('--confirm-basic-receipt', action='store_true',
                        help='Verify each Basic inbox message for the run and settle its existing GitHub reservation')
    args = parser.parse_args()
    if (args.send or args.confirm_basic_receipt) and args.ledger is None:
        parser.error('Delivery and reconciliation require a persistent --ledger')
    if args.confirm_basic_receipt and args.run is None:
        parser.error('--confirm-basic-receipt requires one explicit --run')
    if args.basic_slot is not None and not args.confirm_basic_receipt:
        parser.error('--basic-slot requires --confirm-basic-receipt')
    if args.since is not None and args.since.utcoffset() is None:
        parser.error('--since requires a UTC offset')
    runs = [args.run] if args.run is not None else recent_runs(args.repo, args.branch, args.since)
    errors = []
    for run in runs:
        try:
            if args.basic_slot is None:
                messages = list(validated_intents(args.repo, run, args.branch, errors))
            else:
                messages = list(validated_intents(args.repo, run, args.branch, errors,
                                                  basic_slot=args.basic_slot.isoformat()))
            if args.confirm_basic_receipt:
                group = [message for message in messages if message['lane'] == 'basic']
                if not group or len({message['batch_id'] for message in group}) != len(group):
                    raise ValueError('Cannot establish unique scheduled Basic reports for the selected run')
                dispatch(args, group)
            elif args.send:
                dispatch(args, messages)
            else:
                for message in messages:
                    print(f"{message['destination']}: {message['text']}")
        except (KeyError, OSError, subprocess.SubprocessError, ValueError) as error:
            errors.append(f'{run}: {type(error).__name__}')
    if errors:
        raise SystemExit('Nightly report runs requiring attention: ' + ', '.join(errors))


if __name__ == '__main__':
    main()
