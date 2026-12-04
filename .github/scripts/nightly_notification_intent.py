"""Bind a Nightly notification to a verified run and its individual suite jobs."""

import argparse
import json
import os
from pathlib import Path

import nightly_batch_control as batch
import nightly_chain as chain
import nightly_delivery as delivery


def result(lane, run, batch_id, sha, conclusion):
    return {'status': 'completed', 'lane': lane, 'batch_id': batch_id,
            'run_id': run, 'attempt': 1, 'tested_sha': sha, 'conclusion': conclusion}


def message_plan(repo, event, run_id, tested_sha, route, destinations):
    inputs = event.get('inputs') or {}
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
        return delivery.plan(context, {route: result(route, run_id, slot, tested_sha, conclusion)}, destinations)
    if route != 'both' or scope != 'both':
        return []
    run = chain.api(repo, f'actions/runs/{run_id}/attempts/1')
    if not (chain.owned(run, repository, batch.WORKFLOW)
            and run['event'] == 'workflow_dispatch'
            and (run.get('actor') or {}).get('type') == 'User'):
        return []
    batch_id = f'manual-{run_id}'
    context = {'repository': repo, 'tested_sha': tested_sha, 'batch_id': batch_id, 'attempt': 1,
               'purpose': 'manual', 'scope': scope,
               'origin': {'verified': True, 'run_id': run_id, 'kind': 'user_dispatch'}}
    run_jobs = batch.jobs(repo, run_id)
    results = {}
    for lane in batch.LANES:
        job = next((job for job in run_jobs if job['name'] == f'{lane} / verify-full-{lane}'), None)
        if job is None or job['status'] != 'completed':
            return []
        results[lane] = result(lane, run_id, batch_id, tested_sha, job['conclusion'] or 'unknown')
    return delivery.plan(context, results, destinations)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--route', choices=('basic', 'feature', 'both'), required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if os.environ['GITHUB_RUN_ATTEMPT'] != '1':
        return
    repo = os.environ['GITHUB_REPOSITORY']
    run_id = int(os.environ['GITHUB_RUN_ID'])
    source = os.environ['SOURCE_SHA']
    event = json.loads(Path(os.environ['GITHUB_EVENT_PATH']).read_text())
    # Logical aliases stay in reports; the authorized sender resolves the actual destination.
    destinations = {'group': {'receive_id_type': 'chat_id', 'receive_id': 'nightly-basic-group'},
                    'owner': {'receive_id_type': 'open_id', 'receive_id': 'nightly-owner'}}
    messages = message_plan(repo, event, run_id, source, args.route, destinations)
    if messages:
        args.output.write_text(json.dumps(messages, ensure_ascii=True, indent=2) + '\n')


if __name__ == '__main__':
    main()
