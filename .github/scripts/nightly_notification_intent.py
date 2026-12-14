"""Bind a Nightly notification to a verified run and its individual suite jobs."""

import argparse
import json
import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import Request, urlopen
from uuid import uuid4

import nightly_basic_card as basic_card
import nightly_batch_control as batch
import nightly_chain as chain
import nightly_delivery as delivery


BASIC_WEBHOOK_RECEIPTS = 'nightly-control/basic-webhook-accepted'


def result(lane, run, batch_id, sha, conclusion):
    return {'status': 'completed', 'lane': lane, 'batch_id': batch_id,
            'run_id': run, 'attempt': 1, 'tested_sha': sha, 'conclusion': conclusion}


def message_plan(repo, event, run_id, tested_sha, route, destinations, *, group_readback=False):
    inputs = event.get('inputs') or {}
    if inputs.get('automation-key'):
        return []
    repository = event['repository']
    scope = inputs.get('scope', 'both')
    if inputs.get('daily-slot'):
        if route not in batch.LANES:
            return []
        terminal = batch.suite_terminal(repo, repository, run_id, route)
        if terminal is None:
            return []
        slot = terminal['daily_slot']
        if slot != inputs['daily-slot'] or terminal['tested_sha'] != tested_sha:
            raise ValueError('Notification does not match the admitted daily source')
        named = batch.record(repo, batch.plan_name(slot, inputs['generation']))
        if named is None or named[1] != tested_sha:
            raise ValueError('Notification has no matching dispatch intent')
        context = {'repository': repo, 'tested_sha': tested_sha, 'batch_id': slot, 'attempt': 1,
                   'purpose': 'daily', 'scope': 'both',
                   'origin': {'verified': True, 'run_id': named[0]['health_run'], 'kind': 'scheduled_health'}}
        conclusion = terminal['suite_conclusion'] or 'unknown'
        messages = delivery.plan(context, {route: result(route, run_id, slot, tested_sha, conclusion)}, destinations)
        if route == 'basic' and group_readback:
            reserved = [reserved_group_message(message, group_reservation(repo, message)) for message in messages]
            return [message for message in reserved if message is not None]
        if route == 'basic':
            return [prepare_group(repo, message, terminal) for message in messages]
        return messages
    if route != 'both' or scope != 'both':
        return []
    run = chain.api(repo, f'actions/runs/{run_id}/attempts/1')
    if not (chain.owned(run, repository, batch.WORKFLOW)
            and run['event'] == 'workflow_dispatch'
            and (run.get('actor') or {}).get('type') == 'User'
            and run.get('display_title') == f'Nightly Test Batch (both) @ {tested_sha}'):
        return []
    batch_id = f'manual-{run_id}'
    context = {'repository': repo, 'tested_sha': tested_sha, 'batch_id': batch_id, 'attempt': 1,
               'purpose': 'manual', 'scope': scope,
               'origin': {'verified': True, 'run_id': run_id, 'kind': 'user_dispatch'}}
    run_jobs = batch.jobs(repo, run_id)
    if not any(job['name'] == 'source' and job['conclusion'] == 'success' for job in run_jobs):
        return []
    interrupted = (run['status'] == 'completed'
                   and run['conclusion'] in ('cancelled', 'timed_out'))
    results = {}
    for lane in batch.LANES:
        job = next((job for job in run_jobs if job['name'] == f'{lane} / verify-full-{lane}'), None)
        conclusion = job['conclusion'] if job is not None and job['status'] == 'completed' else None
        if interrupted and conclusion in (None, 'skipped'):
            conclusion = run['conclusion']
        if conclusion is None:
            return []
        results[lane] = result(lane, run_id, batch_id, tested_sha, conclusion)
    return delivery.plan(context, results, destinations)


def with_group_card(message, card):
    text = basic_card.readback_text(card)
    return {**message, 'card': card, 'text': text, 'text_sha256': delivery.digest(text)}


def group_reservation(repo, message):
    return batch.record(repo, f"nightly-control/delivery/{message['key']}")


def reserved_group_message(message, saved):
    if saved is None:
        return None
    reservation, source = saved
    result = message['results']['basic']
    card = reservation.get('card')
    if card is None and 'card' in message:
        return None
    replay = with_group_card(message, card) if card is not None else message
    if (source != result['tested_sha'] or reservation['run_id'] != result['run_id']
            or reservation['text_sha256'] != replay['text_sha256']):
        raise ValueError('Basic report reservation does not match the admitted attempt')
    return replay


def prepare_group(repo, message, terminal):
    # Reuse the sender's reserved payload after artifact expiry.
    reserved = reserved_group_message(message, group_reservation(repo, message))
    if reserved is not None:
        return reserved
    result = message['results']['basic']
    run_id = result['run_id']
    jobs = batch.jobs(repo, run_id)
    counts, gaps = basic_card.collect(repo, run_id, jobs)
    if result['conclusion'] in ('cancelled', 'timed_out'):
        # The workflow timestamp can include time spent waiting for other lanes.
        completion = max((job['completed_at'] for job in jobs
                          if job['name'].startswith('basic / ')
                          and job['name'] != 'basic / notify-feishu'
                          and job['conclusion'] not in ('skipped', None)
                          and job.get('completed_at')), default=None)
        terminal = {**terminal, 'updated_at': completion}
    return with_group_card(message, basic_card.card(repo, result, terminal, counts, gaps))


def send_group(repo, message, sha, webhook):
    marker = f"nightly-control/delivery/{message['key']}"
    digest = message['text_sha256']
    accepted_marker = f"{BASIC_WEBHOOK_RECEIPTS}/{message['batch_id']}"
    for attempt in range(1, 4):
        key = marker if attempt == 1 else f'{marker}-retry-{attempt}'
        saved = batch.record(repo, key)
        if saved is None:
            break
        if (saved[1] != sha or saved[0]['text_sha256'] != digest
                or saved[0].get('card') != message.get('card')):
            raise ValueError('Basic report reservation does not match the planned delivery')
        rejected = batch.record(repo, key + '-rejected')
        if rejected is None:
            # An acknowledged or ambiguous request cannot be retransmitted safely.
            if batch.record(repo, key + '-accepted') == ({'text_sha256': digest}, sha):
                batch.publish(repo, accepted_marker, {'text_sha256': digest}, sha)
                return
            raise ValueError('Basic group delivery is unresolved; confirm the recipient inbox before retry')
        if rejected[1] != sha or rejected[0]['text_sha256'] != digest:
            raise ValueError('Basic report rejection does not match its reservation')
    else:
        raise ValueError('The scheduled Basic group webhook rejected three verified delivery attempts')

    if not webhook:
        raise ValueError('The scheduled Basic group webhook is not configured')
    reservation = {'transmission': uuid4().hex, 'run_id': message['results']['basic']['run_id'],
                   'text_sha256': digest}
    if 'card' in message:
        reservation['card'] = message['card']
        payload = {'msg_type': 'interactive', 'card': message['card']}
    else:
        payload = {'msg_type': 'text', 'content': {'text': message['text']}}
    if batch.publish(repo, key, reservation, sha) != (reservation, sha):
        return
    request = Request(webhook, json.dumps(payload).encode(), {'Content-Type': 'application/json'})
    with urlopen(request, timeout=20) as response:
        acknowledgement = json.load(response)
    code = acknowledgement.get('code') if isinstance(acknowledgement, dict) else None
    if type(code) is not int:
        raise ValueError('The scheduled Basic group webhook returned an ambiguous response')
    if code != 0:
        batch.publish(repo, key + '-rejected', {'text_sha256': digest, 'code': code}, sha)
        raise ValueError(f'Feishu rejected the scheduled Basic group webhook: {code}')
    # A webhook response has no message identifier; confirm delivery from the group's inbox.
    batch.publish(repo, key + '-accepted', {'text_sha256': digest}, sha)
    batch.publish(repo, accepted_marker, {'text_sha256': digest}, sha)


def confirm_group_readback(repo, message, receipt):
    if (message['lane'] != 'basic' or message['destination'] != 'group'
            or not receipt.get('readback') or receipt.get('target') != message['target']
            or receipt.get('text_sha256') != message['text_sha256'] or not receipt.get('message_id')):
        raise ValueError('Basic group readback does not match the intended delivery')
    result = message['results']['basic']
    sha, digest = result['tested_sha'], message['text_sha256']
    expected = {'text_sha256': digest}, sha
    accepted_marker = f"{BASIC_WEBHOOK_RECEIPTS}/{message['batch_id']}"
    if batch.record(repo, accepted_marker) == expected:
        return
    marker = f"nightly-control/delivery/{message['key']}"
    for attempt in range(1, 4):
        key = marker if attempt == 1 else f'{marker}-retry-{attempt}'
        reservation = batch.record(repo, key)
        if reservation is None:
            break
        value, reserved_sha = reservation
        if reserved_sha != sha or value.get('run_id') != result['run_id'] or value.get('text_sha256') != digest:
            raise ValueError('Basic group readback and reservation disagree')
        if batch.record(repo, key + '-rejected') is not None:
            continue
        if batch.publish(repo, key + '-accepted', *expected) != expected:
            raise ValueError('Basic group readback conflicts with a stored acknowledgement')
        if batch.publish(repo, accepted_marker, *expected) != expected:
            raise ValueError('Basic group readback conflicts with the stored slot')
        return
    raise ValueError('Basic group readback has no matching unresolved reservation')


def reconcile_group(repo, event, webhook, destinations, now):
    first = batch.record(repo, batch.START_REF)
    if first is None:
        return
    accepted = batch.recorded_slots(repo, BASIC_WEBHOOK_RECEIPTS)
    errors = []
    for due in batch.window(now, first[0]['first_slot']):
        slot = chain.business_date(due)
        if slot in accepted:
            continue
        try:
            observed = batch.track_batch(repo, event['repository'], slot)
            if observed is None or observed['status'] != 'completed':
                continue
            generation = observed['display_title'].rsplit('/', 1)[1]
            request = dict(event, inputs={'daily-slot': slot, 'generation': generation, 'scope': 'both'})
            for message in message_plan(repo, request, observed['id'], observed['tested_sha'], 'basic', destinations):
                send_group(repo, message, observed['tested_sha'], webhook)
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            print(f'::warning::Nightly {slot} Basic group delivery deferred: {type(error).__name__}')
            errors.append(slot)
    if errors:
        raise ValueError('Basic group reconciliation requires attention for ' + ', '.join(errors))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--route', choices=('basic', 'feature', 'both'))
    parser.add_argument('--output', type=Path)
    parser.add_argument('--send-group', action='store_true')
    parser.add_argument('--reconcile-group', action='store_true')
    args = parser.parse_args()
    if os.environ['GITHUB_RUN_ATTEMPT'] != '1':
        return
    repo = os.environ['GITHUB_REPOSITORY']
    run_id = int(os.environ['GITHUB_RUN_ID'])
    event = json.loads(Path(os.environ['GITHUB_EVENT_PATH']).read_text())
    # Logical aliases stay in reports; the authorized sender resolves the actual destination.
    destinations = {'group': {'receive_id_type': 'chat_id', 'receive_id': 'nightly-basic-group'},
                    'owner': {'receive_id_type': 'open_id', 'receive_id': 'nightly-owner'}}
    if args.reconcile_group:
        reconcile_group(repo, event, os.environ.get('NIGHTLY_FEISHU_WEBHOOK'), destinations, datetime.now(timezone.utc))
        return
    if not args.route or not args.output or (args.send_group and args.route != 'basic'):
        parser.error('A report requires its route and output, and only Basic can send to the group')
    source = os.environ['SOURCE_SHA']
    messages = message_plan(repo, event, run_id, source, args.route, destinations)
    if messages:
        args.output.write_text(json.dumps(messages, ensure_ascii=True, indent=2) + '\n')
        if args.send_group:
            for message in messages:
                send_group(repo, message, source, os.environ.get('NIGHTLY_FEISHU_WEBHOOK'))


if __name__ == '__main__':
    main()
