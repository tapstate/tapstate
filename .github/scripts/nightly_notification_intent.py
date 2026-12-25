"""Bind a Nightly notification to a verified run and its individual suite jobs."""

import argparse
import base64
import json
import os
import re
import subprocess
from contextlib import suppress
from datetime import datetime, timezone
from http.client import HTTPException
from pathlib import Path
from time import monotonic, sleep
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

import nightly_basic_card as basic_card
import nightly_basic_counts as basic_counts
import nightly_batch_control as batch
import nightly_chain as chain
import nightly_delivery as delivery


BASIC_WEBHOOK_RECEIPTS = 'nightly-control/basic-webhook-accepted'
TRANSPORT_CLAIM_PROTOCOL = 'claim-before-post'
FEISHU_RATE_LIMIT_CODES = {11232, 99991400}
MAX_WEBHOOK_REPLY_BYTES = 32 * 1024


def bounded_rejection_code(code):
    return type(code) is int and code != 0 and -99999999 <= code <= 99999999


class GroupWebhookFailure(ValueError):
    """Keep only bounded webhook response evidence for the operator diagnostic."""

    def __init__(self, message, *, kind='GroupWebhookFailure', status=None, code=None):
        super().__init__(message)
        hints = []
        if type(status) is int and 100 <= status <= 599:
            hints.append(f'HTTP {status}')
        if bounded_rejection_code(code):
            hints.append(f'Feishu code {code}')
        self.diagnostic = f"{kind} ({', '.join(hints)})" if hints else kind


def result(lane, run, batch_id, sha, conclusion):
    return {'status': 'completed', 'lane': lane, 'batch_id': batch_id,
            'run_id': run, 'attempt': 1, 'tested_sha': sha, 'conclusion': conclusion}


def matches_report_plan(saved, sha):
    if saved is None or saved[1] != sha or not isinstance(saved[0], dict):
        return False
    health_run = saved[0].get('health_run')
    return type(health_run) is int and health_run > 0


def daily_context(repo, slot, sha, health_run):
    return {'repository': repo, 'tested_sha': sha, 'batch_id': slot, 'attempt': 1,
            'purpose': 'daily', 'scope': 'both',
            'origin': {'verified': True, 'run_id': health_run, 'kind': 'scheduled_health'}}


def message_plan(repo, event, run_id, tested_sha, route, destinations, *, group_readback=False, counts_path=None, reconcile=False, deadline=None, admitted=None):
    inputs = event.get('inputs') or {}
    if inputs.get('automation-key'):
        return []
    repository = event['repository']
    scope = inputs.get('scope', 'both')
    if inputs.get('daily-slot'):
        if route not in batch.LANES:
            return []
        if route == 'basic' and group_readback:
            message = exhausted_group_message(repo, inputs['daily-slot'], destinations,
                                              readback_run=run_id, expected_sha=tested_sha)
            if message is not None:
                return [message]
        if admitted is not None:
            terminal = admitted
        elif route == 'basic' and not group_readback:
            terminal = batch.suite_terminal(repo, repository, run_id, route, retain_jobs=True)
        else:
            terminal = batch.suite_terminal(repo, repository, run_id, route)
        if terminal is None:
            return []
        slot = terminal['daily_slot']
        if slot != inputs['daily-slot'] or terminal['tested_sha'] != tested_sha:
            raise ValueError('Notification does not match the admitted daily source')
        named = batch.record(repo, batch.plan_name(slot, inputs['generation']))
        if not matches_report_plan(named, tested_sha):
            raise ValueError('Notification has no matching dispatch intent')
        context = daily_context(repo, slot, tested_sha, named[0]['health_run'])
        conclusion = terminal['suite_conclusion'] or 'unknown'
        messages = delivery.plan(context, {route: result(route, run_id, slot, tested_sha, conclusion)}, destinations)
        if route == 'basic' and group_readback:
            reserved = [reserved_group_message(message, group_reservation(repo, message)) for message in messages]
            return [message for message in reserved if message is not None]
        if route == 'basic':
            scope = basic_counts.identity(repo, run_id, tested_sha, terminal, inputs['generation'], scope)
            prepared = [prepare_group(repo, message, terminal, scope, counts_path=counts_path,
                                      reconcile=reconcile, deadline=deadline) for message in messages]
            return [message for message in prepared if message is not None]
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


def reserved_group_message(message, saved, *, repo=None):
    if saved is None:
        return None
    reservation, source = saved
    result = message['results']['basic']
    if not isinstance(reservation, dict):
        raise ValueError('Basic report reservation is not an object')
    card = reservation.get('card')
    if card is not None and not isinstance(card, dict):
        raise ValueError('Basic report reservation has an invalid card')
    if card is not None:
        try:
            replay = with_group_card(message, card)
        except (KeyError, IndexError, TypeError, RecursionError) as error:
            raise ValueError('Basic report reservation has an invalid card') from error
    elif 'card' in message:
        if repo is None:
            return None
        replay = {key: value for key, value in message.items() if key != 'card'}
        replay['text'] = delivery.text_report(repo, 'basic', message['batch_id'],
                                             result['tested_sha'], message['results'])
        replay['text_sha256'] = delivery.digest(replay['text'])
    else:
        replay = message
    if (source != result['tested_sha'] or reservation.get('run_id') != result['run_id']
            or reservation.get('text_sha256') != replay['text_sha256']):
        raise ValueError('Basic report reservation does not match the admitted attempt')
    return replay


def exhausted_group_message(repo, slot, destinations, *, readback_run=None, expected_sha=None):
    saved = batch.record(repo, f'{batch.EXHAUSTED}/{slot}')
    if saved is None:
        return None
    exhausted, sha = saved
    if not isinstance(exhausted, dict):
        raise ValueError('Basic report exhaustion record is not an object')
    if 'basic_report_run' not in exhausted:
        return None
    run_id = exhausted['basic_report_run']
    unexecuted = exhausted.get('unexecuted')
    aggregates = exhausted.get('aggregates')
    if type(run_id) is not int or run_id < 1 or not isinstance(unexecuted, list) or not isinstance(aggregates, dict):
        raise ValueError('Basic report exhaustion record has invalid fields')
    if readback_run is not None and (run_id != readback_run or expected_sha not in (None, sha)):
        return None
    generation = exhausted.get('last_generation')
    if (type(generation) is not int or generation != batch.MAX_BATCH_GENERATIONS
            or 'basic' not in unexecuted or 'basic' in aggregates):
        raise ValueError('Basic failure report requires verified exhaustion without Basic test entry')
    plan = batch.record(repo, batch.plan_name(slot, generation))
    if not matches_report_plan(plan, sha) or plan[0].get('scope') not in ('both', 'basic'):
        raise ValueError('Basic failure report does not match the admitted daily source')
    context = daily_context(repo, slot, sha, plan[0]['health_run'])
    outcome = result('basic', run_id, slot, sha, 'failure')
    message, = delivery.plan(context, {'basic': outcome}, destinations)
    reserved = reserved_group_message(message, group_reservation(repo, message), repo=repo)
    if reserved is not None or readback_run is not None:
        return reserved
    terminal = {'exhausted_generations': generation}
    return with_group_card(message, basic_card.card(repo, outcome, terminal, {}, {}))


def retained_counts(repo, message, terminal, scope, deadline):
    """Wait for count evidence or a finished report before a fallback can reserve."""
    jobs = terminal['jobs']
    reports = [job for job in jobs if job['name'] == 'report-basic']
    if len(reports) > 1:
        return None, None
    report = reports[0] if reports else None
    # A missing job alone cannot prove that an admitted first attempt has no report.
    if report is None:
        if terminal['attempt_status'] != 'completed':
            return None, None
        pinned = chain.api(repo, f"contents/{batch.WORKFLOW}?ref={scope['definition_sha']}")
        definition = base64.b64decode(pinned['content']).decode()
        if re.search(r'^  report-basic:', definition, re.MULTILINE):
            return None, None
    tries = 2 if report is None or report['status'] == 'completed' else 1
    for index in range(tries):
        basic_counts.remaining(deadline)
        saved = reserved_group_message(message, group_reservation(repo, message), repo=repo)
        if saved is not None:
            return saved, None
        if report is not None:
            try:
                projection = basic_counts.retained_projection(repo, scope, report, deadline)
                if projection is not None:
                    return None, basic_counts.projection_counts(projection, scope, jobs)
            except basic_counts.EVIDENCE_ERRORS as error:
                print(f'::warning::Basic count projection unavailable: {type(error).__name__}')
        if index + 1 < tries:
            sleep(basic_counts.remaining(deadline, 1))
    basic_counts.remaining(deadline)
    return (None, ({}, set())) if tries > 1 else (None, None)


def prepare_group(repo, message, terminal, scope, *, counts_path=None, reconcile=False, deadline=None):
    reserved = reserved_group_message(message, group_reservation(repo, message), repo=repo)
    if reserved is not None:
        return reserved
    result = message['results']['basic']
    jobs = terminal['jobs']
    counts, gaps = {}, set()
    if reconcile:
        saved, view = retained_counts(repo, message, terminal, scope, deadline)
        if saved is not None or view is None:
            return saved
        counts, gaps = view
    elif counts_path is not None and counts_path.is_file():
        try:
            projection = basic_counts.local_projection(counts_path)
            counts, gaps = basic_counts.projection_counts(projection, scope, jobs)
        except basic_counts.EVIDENCE_ERRORS as error:
            print(f'::warning::Basic local count projection unavailable: {type(error).__name__}')
    if result['conclusion'] in ('cancelled', 'timed_out'):
        # The workflow timestamp can include time spent waiting for other lanes.
        completion = max((job['completed_at'] for job in jobs
                          if job['name'].startswith('basic / ')
                          and job['name'] != 'basic / notify-feishu'
                          and job['conclusion'] not in ('skipped', None)
                          and job.get('completed_at')), default=None)
        terminal = {**terminal, 'updated_at': completion}
    return with_group_card(message, basic_card.card(repo, result, terminal, counts, gaps))


def read_webhook_code(response, status):
    # A bounded HTTPResponse.read can return an early EOF without raising IncompleteRead.
    remaining = getattr(response, 'length', None)
    try:
        raw = response.read(MAX_WEBHOOK_REPLY_BYTES + 1)
    except (HTTPException, OSError, ValueError) as error:
        raise GroupWebhookFailure('The scheduled Basic group webhook response could not be read',
                                  kind=type(error).__name__, status=status) from error
    if len(raw) > MAX_WEBHOOK_REPLY_BYTES:
        raise GroupWebhookFailure('The scheduled Basic group webhook response exceeds the reply limit',
                                  kind='ReplyTooLarge', status=status)
    if remaining is not None and len(raw) != remaining:
        raise GroupWebhookFailure('The scheduled Basic group webhook returned an incomplete response',
                                  kind='IncompleteReply', status=status)
    try:
        acknowledgement = json.loads(raw)
    except (ValueError, RecursionError) as error:
        raise GroupWebhookFailure('The scheduled Basic group webhook response is not valid JSON',
                                  kind=type(error).__name__, status=status) from error
    code = acknowledgement.get('code') if isinstance(acknowledgement, dict) else None
    if type(code) is not int:
        raise GroupWebhookFailure('The scheduled Basic group webhook returned an ambiguous response',
                                  kind='AmbiguousReply', status=status)
    return code


def post_group(request):
    try:
        response = urlopen(request, timeout=20)
    except HTTPError as error:
        response = error
    try:
        if isinstance(response, HTTPError):
            status = response.code
            code = read_webhook_code(response, status) if status == 429 else None
            if code in FEISHU_RATE_LIMIT_CODES:
                return code, status
            raise GroupWebhookFailure('The scheduled Basic group webhook returned an HTTP error',
                                      kind='HTTPError', status=status, code=code) from response
        status = getattr(response, 'status', None)
        return read_webhook_code(response, status), status
    finally:
        # Cleanup must not replace the bounded response evidence.
        with suppress(OSError, HTTPException, ValueError):
            response.close()


def claim_transport(repo, key, digest, sha):
    claim_name = key + '-started'
    claim = {'transmission': uuid4().hex, 'text_sha256': digest}
    try:
        saved = batch.publish(repo, claim_name, claim, sha)
    except (OSError, ValueError, subprocess.SubprocessError):
        # A lost write response is safe to recover only for this process's exact claim.
        saved = batch.record(repo, claim_name)
        if saved is None:
            raise
    if saved[1] != sha or saved[0].get('text_sha256') != digest:
        raise ValueError('Basic transport claim does not match its reservation')
    return saved == (claim, sha)


def send_group(repo, message, sha, webhook):
    marker = f"nightly-control/delivery/{message['key']}"
    digest = message['text_sha256']
    accepted_marker = f"{BASIC_WEBHOOK_RECEIPTS}/{message['batch_id']}"
    for attempt in range(1, 4):
        key = marker if attempt == 1 else f'{marker}-retry-{attempt}'
        saved = batch.record(repo, key)
        if saved is None:
            break
        canonical = reserved_group_message(message, saved, repo=repo)
        if canonical != message:
            return canonical
        rejected = batch.record(repo, key + '-rejected')
        if rejected is None:
            if batch.record(repo, key + '-accepted') == ({'text_sha256': digest}, sha):
                batch.publish(repo, accepted_marker, {'text_sha256': digest}, sha)
                return canonical
            if (saved[0].get('transport_protocol') == TRANSPORT_CLAIM_PROTOCOL
                    and batch.record(repo, key + '-started') is None):
                break
            # Legacy reservations and claimed sends may already have reached the webhook.
            raise ValueError('Basic group delivery is unresolved; confirm the recipient inbox before retry')
        receipt, rejection_source = rejected
        if (not isinstance(receipt, dict) or rejection_source != sha
                or receipt.get('text_sha256') != digest
                or not bounded_rejection_code(receipt.get('code'))):
            raise ValueError('Basic report rejection does not match its reservation')
    else:
        raise GroupWebhookFailure('The scheduled Basic group webhook rejected three verified delivery attempts',
                                  kind='GroupWebhookAttemptsExhausted', code=receipt['code'])

    if not webhook:
        raise ValueError('The scheduled Basic group webhook is not configured')
    reservation = {'transmission': uuid4().hex, 'run_id': message['results']['basic']['run_id'],
                   'text_sha256': digest, 'transport_protocol': TRANSPORT_CLAIM_PROTOCOL}
    if 'card' in message:
        reservation['card'] = message['card']
        payload = {'msg_type': 'interactive', 'card': message['card']}
    else:
        payload = {'msg_type': 'text', 'content': {'text': message['text']}}
    request = Request(webhook, json.dumps(payload).encode(), {'Content-Type': 'application/json'})
    if saved is None:
        saved = batch.publish(repo, key, reservation, sha)
    canonical = reserved_group_message(message, saved, repo=repo)
    if canonical != message or saved[0].get('transport_protocol') != TRANSPORT_CLAIM_PROTOCOL:
        return canonical
    if not claim_transport(repo, key, digest, sha):
        return canonical
    code, http_status = post_group(request)
    if code != 0:
        if not bounded_rejection_code(code):
            raise GroupWebhookFailure('The scheduled Basic group webhook returned an out-of-range code',
                                      kind='AmbiguousReply', status=http_status)
        batch.publish(repo, key + '-rejected', {'text_sha256': digest, 'code': code}, sha)
        raise GroupWebhookFailure(f'Feishu rejected the scheduled Basic group webhook: {code}',
                                  kind='GroupWebhookRejected', status=http_status, code=code)
    # A webhook response has no message identifier; confirm delivery from the group's inbox.
    batch.publish(repo, key + '-accepted', {'text_sha256': digest}, sha)
    batch.publish(repo, accepted_marker, {'text_sha256': digest}, sha)
    return message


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
        if value.get('transport_protocol') == TRANSPORT_CLAIM_PROTOCOL:
            started = batch.record(repo, key + '-started')
            if started is None:
                continue
            if started[1] != sha or started[0].get('text_sha256') != digest:
                raise ValueError('Basic group readback and transport claim disagree')
        if batch.publish(repo, key + '-accepted', *expected) != expected:
            raise ValueError('Basic group readback conflicts with a stored acknowledgement')
        if batch.publish(repo, accepted_marker, *expected) != expected:
            raise ValueError('Basic group readback conflicts with the stored slot')
        return
    raise ValueError('Basic group readback has no matching unresolved reservation')


def report_group_failures(repo, failures):
    lines = ['### Nightly Basic group delivery needs attention', '',
             'Use the exact report run and date to check the configured group inbox.']
    for slot, run_id, error_name in failures:
        print(f'::error title=Nightly Basic group delivery failed::{slot}: {error_name}'
              + (f' (report run {run_id})' if run_id is not None else ''))
        if run_id is None:
            lines.append(f'- `{slot}`: {error_name} before the report run could be identified.')
        else:
            link = f'https://github.com/{repo}/actions/runs/{run_id}/attempts/1'
            lines.append(f'- `{slot}`: {error_name} in [report run {run_id}]({link}). '
                         f'Confirm with `--confirm-basic-receipt --run {run_id} --basic-slot {slot}`.')
    summary = os.environ.get('GITHUB_STEP_SUMMARY')
    if summary:
        try:
            with Path(summary).open('a') as output:
                output.write('\n'.join(lines) + '\n')
        except OSError:
            print('::warning::Could not write the Basic group delivery failure summary')


def reconcile_group(repo, event, webhook, destinations, now):
    first = batch.record(repo, batch.START_REF)
    if first is None:
        return
    try:
        accepted = batch.recorded_slots(repo, BASIC_WEBHOOK_RECEIPTS)
    except (OSError, ValueError, subprocess.SubprocessError):
        print('::warning::Basic receipt listing unavailable; checking each slot directly')
        accepted = None
    failures = []
    for due in batch.window(now, first[0]['first_slot']):
        slot = chain.business_date(due)
        if accepted is not None and slot in accepted:
            continue
        message = None
        try:
            deadline = monotonic() + 45
            with chain.read_deadline(deadline):
                if accepted is None and batch.record(repo, f'{BASIC_WEBHOOK_RECEIPTS}/{slot}') is not None:
                    continue
                exhausted = exhausted_group_message(repo, slot, destinations)
                if exhausted is not None:
                    messages = [exhausted]
                else:
                    observed = batch.track_batch(repo, event['repository'], slot, retain_basic_jobs=True)
                    if observed is None or observed['status'] != 'completed':
                        continue
                    generation = observed['display_title'].rsplit('/', 1)[1]
                    request = dict(event, inputs={'daily-slot': slot, 'generation': generation,
                                                  'scope': observed['scope']})
                    messages = message_plan(repo, request, observed['id'], observed['tested_sha'],
                                            'basic', destinations, reconcile=True, deadline=deadline, admitted=observed)
            for message in messages:
                send_group(repo, message, message['results']['basic']['tested_sha'], webhook)
        except (HTTPException, OSError, ValueError, subprocess.SubprocessError) as error:
            run_id = message['results']['basic']['run_id'] if message is not None else None
            diagnostic = error.diagnostic if isinstance(error, GroupWebhookFailure) else type(error).__name__
            failures.append((slot, run_id, diagnostic))
    if failures:
        report_group_failures(repo, failures)
        raise ValueError('Basic group reconciliation requires attention for ' + ', '.join(slot for slot, _, _ in failures))


def project_basic(repo, event, run_id, source, output):
    inputs = event['inputs']
    deadline = monotonic() + 110
    with chain.read_deadline(deadline):
        terminal = batch.suite_terminal(repo, event['repository'], run_id, 'basic', retain_jobs=True)
        if terminal is None or terminal['tested_sha'] != source or terminal['daily_slot'] != inputs['daily-slot']:
            raise ValueError('Basic projection has no admitted daily source')
        named = batch.record(repo, batch.plan_name(inputs['daily-slot'], inputs['generation']))
        if named is None or named[1] != source:
            raise ValueError('Basic projection has no matching dispatch intent')
        scope = basic_counts.identity(repo, run_id, source, terminal, inputs['generation'], inputs['scope'])
        jobs = terminal['jobs']
        rows = basic_counts.stable_inventory(repo, run_id, jobs, deadline)
        projection = basic_counts.project(repo, scope, jobs, rows, deadline)
        basic_counts.projection_counts(projection, scope, jobs)
        basic_counts.write_projection(output, projection)
        for record in projection['records']:
            if 'unknown' in record:
                print(f"::warning::Basic count gap in {record['family']} / {record['shard']}: {record['unknown']}")


def write_intents(path, messages):
    if messages:
        path.write_text(json.dumps(messages, ensure_ascii=True, indent=2) + '\n')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--route', choices=('basic', 'feature', 'both'))
    parser.add_argument('--output', type=Path)
    parser.add_argument('--project-basic', type=Path)
    parser.add_argument('--counts', type=Path)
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
    source = os.environ['SOURCE_SHA']
    if args.project_basic:
        project_basic(repo, event, run_id, source, args.project_basic)
        return
    if not args.route or not args.output or (args.send_group and args.route != 'basic'):
        parser.error('A report requires its route and output, and only Basic can send to the group')
    with chain.read_deadline(monotonic() + 45 if args.route == 'basic' else None):
        messages = message_plan(repo, event, run_id, source, args.route, destinations, counts_path=args.counts)
    if not args.send_group:
        write_intents(args.output, messages)
        return
    for message in messages:
        try:
            send_group(repo, message, source, os.environ.get('NIGHTLY_FEISHU_WEBHOOK'))
        except GroupWebhookFailure as error:
            raise SystemExit(f'Basic group delivery failed: {error.diagnostic}') from None
        finally:
            reserved = reserved_group_message(message, group_reservation(repo, message), repo=repo)
            if reserved is not None:
                write_intents(args.output, [reserved])


if __name__ == '__main__':
    main()
