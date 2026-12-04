"""Coordinate one logical Nightly batch and recover lanes that never started."""

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from urllib.parse import urlencode

import nightly_chain as chain


WORKFLOW = '.github/workflows/nightly-batch.yml'
HEALTH = '.github/workflows/pipeline-performance-health.yml'
LANES = ('basic', 'feature')
DATE = re.compile(r'\d{4}-\d{2}-\d{2}')
SHA = re.compile(r'[0-9a-f]{40}')
START_REF = 'nightly-control/start'


def record(repo, name):
    try:
        ref = chain.api(repo, f'git/ref/tags/{name}')
    except subprocess.CalledProcessError as error:
        if chain.has_http_status(error, 404):
            return None
        raise
    if ref['ref'] != f'refs/tags/{name}' or ref['object']['type'] != 'tag':
        raise ValueError(f'Unexpected Nightly tag {name}')
    tag = chain.api(repo, f"git/tags/{ref['object']['sha']}")
    if tag['tag'] != name or tag['object']['type'] != 'commit':
        raise ValueError(f'Unexpected Nightly tag target {name}')
    return json.loads(tag['message']), tag['object']['sha']


def publish(repo, name, value, sha):
    tag = chain.write_api(repo, 'git/tags', {
        'tag': name, 'message': json.dumps(value, sort_keys=True), 'object': sha, 'type': 'commit',
    })
    try:
        chain.write_api(repo, 'git/refs', {'ref': f'refs/tags/{name}', 'sha': tag['sha']})
    except subprocess.CalledProcessError as error:
        if not (chain.has_http_status(error, 409) or chain.has_http_status(error, 422)):
            raise
    except subprocess.TimeoutExpired:
        pass
    saved = record(repo, name)
    if saved is None:
        raise ValueError(f'Cannot read back Nightly tag {name}')
    return saved


def plan_name(slot, generation):
    return f'nightly-control/plans/{slot}/{generation}'


def owner_name(slot, generation):
    return f'nightly-control/owners/{slot}/{generation}'


def jobs(repo, run_id):
    collected = []
    for page in range(1, 11):
        reply = chain.api(repo, f'actions/runs/{run_id}/attempts/1/jobs?per_page=100&page={page}')
        collected.extend(reply['jobs'])
        if len(collected) >= reply['total_count']:
            return collected
    raise ValueError(f'Truncated first-attempt jobs for Nightly run {run_id}')


def started_lanes(run_jobs):
    started = set()
    executions = {
        'reactor-regression / test-shards': 'Execute this full reactor shard',
        'real-connectors / connector-witnesses': 'Run this exact connector witness shard',
    }
    for job in run_jobs:
        lane, _, name = job['name'].partition(' / ')
        if lane not in LANES:
            continue
        if name == f'verify-full-{lane}' and job['conclusion'] == 'success':
            started.add(lane)
        for prefix, step_name in executions.items():
            if name.split(' (', 1)[0] == prefix and any(
                    step['name'] == step_name and step['conclusion'] in {'success', 'failure', 'cancelled', 'timed_out'}
                    for step in job.get('steps', [])):
                started.add(lane)
    return started


def title(slot, generation, scope, source):
    return f'Nightly Test Batch ({scope}) @ {source} | Daily {slot}/{generation}'


def run_matches(run, repository, expected_title):
    return (chain.owned(run, repository, WORKFLOW) and run.get('event') == 'workflow_dispatch'
            and (run.get('actor') or {}).get('login') == 'github-actions[bot]'
            and run.get('display_title') == expected_title)


def window(now, first_slot):
    due = chain.daily_due(now)
    oldest = datetime.fromisoformat(first_slot).date()
    while due.astimezone(chain.SHANGHAI).date() >= oldest:
        yield due
        due -= timedelta(days=1)


def reconcile_slot(repo, repository, due, health_id):
    slot = chain.business_date(due)
    if record(repo, f'nightly-control/completed/{slot}') is not None:
        return True
    finished = set()
    generation = 1
    pinned_sha = None
    while True:
        existing = record(repo, plan_name(slot, generation))
        if existing is None:
            scope = 'both' if not finished else next(lane for lane in LANES if lane not in finished)
            if pinned_sha is None:
                query = urlencode({'sha': repository['default_branch'], 'until': due.isoformat(), 'per_page': 1})
                commits = chain.api(repo, f'commits?{query}')
                if not commits:
                    raise ValueError(f'No source commit for Nightly batch {slot}')
                pinned_sha = commits[0]['sha']
            existing = publish(repo, plan_name(slot, generation),
                               {'health_run': health_id, 'scope': scope}, pinned_sha)
        plan, sha = existing
        if not SHA.fullmatch(sha) or (pinned_sha is not None and sha != pinned_sha):
            raise ValueError(f'Nightly batch {slot} changed its pinned source')
        pinned_sha = sha
        expected = title(slot, generation, plan['scope'], sha)
        owner = record(repo, owner_name(slot, generation))
        if owner is not None:
            identity, recorded_sha = owner
            if recorded_sha != sha:
                raise ValueError(f'Nightly owner changed the pinned source for {slot}/{generation}')
            if identity['run'] == 0:
                generation += 1
                continue
            run = chain.api(repo, f"actions/runs/{identity['run']}/attempts/1")
            if not run_matches(run, repository, expected):
                raise ValueError(f'Nightly owner does not match batch {slot}/{generation}')
            if run['status'] != 'completed':
                return False
            finished.update(started_lanes(jobs(repo, run['id'])))
            if finished == set(LANES):
                publish(repo, f'nightly-control/completed/{slot}', {'last_generation': generation}, sha)
                return True
            generation += 1
            continue
        receipt_name = f'nightly-control/requests/{slot}/{generation}/{plan["health_run"]}'
        receipt = record(repo, receipt_name)
        if receipt is not None:
            requested = chain.api(repo, f"actions/runs/{receipt[0]['run']}/attempts/1")
            if not run_matches(requested, repository, expected):
                raise ValueError(f'Nightly dispatch receipt does not match {slot}/{generation}')
            if requested['status'] != 'completed':
                return False
            # Fence this generation before replacing a dispatch that never acquired it.
            publish(repo, owner_name(slot, generation), {'run': 0}, sha)
            continue
        health_run = chain.api(repo, f"actions/runs/{plan['health_run']}/attempts/1")
        query = urlencode({'branch': repository['default_branch'], 'event': 'workflow_dispatch',
                           'created': f">={health_run['created_at']}", 'per_page': 100})
        recent = chain.api(repo, f'actions/workflows/nightly-batch.yml/runs?{query}')
        if recent['total_count'] > len(recent['workflow_runs']):
            raise ValueError(f'Cannot reconcile a truncated dispatch list for {slot}/{generation}')
        if any(run_matches(run, repository, expected) and run['status'] != 'completed'
               for run in recent['workflow_runs']):
            return False
        result = chain.write_api(repo, 'actions/workflows/nightly-batch.yml/dispatches', {
            'ref': repository['default_branch'], 'return_run_details': True,
            'inputs': {'daily-slot': slot, 'generation': str(generation), 'scope': plan['scope'], 'source-sha': sha},
        })
        accepted = result['workflow_run_id']
        publish(repo, receipt_name, {'run': accepted}, sha)
        print(f"Nightly {slot}/{generation}: GitHub accepted run {accepted}.")
        return False


def reconcile(repo, repository, now, health_id, workflow_sha):
    due = chain.daily_due(now)
    first = record(repo, START_REF)
    if first is None:
        first = publish(repo, START_REF, {'first_slot': chain.business_date(due)}, workflow_sha)
    first_slot = first[0]['first_slot']
    completed = chain.api(repo, 'git/matching-refs/tags/nightly-control/completed/')
    known = {ref['ref'].rsplit('/', 1)[-1] for ref in completed}
    for due in window(now, first_slot):
        if chain.business_date(due) not in known:
            reconcile_slot(repo, repository, due, health_id)


def admit(repo, repository, run_id, inputs):
    slot = inputs['daily-slot']
    generation = inputs['generation']
    if not DATE.fullmatch(slot) or not re.fullmatch(r'[1-9][0-9]{0,5}', generation):
        return False
    named = record(repo, plan_name(slot, generation))
    if named is None:
        return False
    plan, sha = named
    run = chain.api(repo, f'actions/runs/{run_id}/attempts/1')
    health = chain.api(repo, f"actions/runs/{plan['health_run']}/attempts/1")
    if not (chain.owned(health, repository, HEALTH) and health['event'] == 'schedule'
            and inputs['scope'] == plan['scope'] and inputs['source-sha'] == sha
            and run_matches(run, repository, title(slot, generation, plan['scope'], sha))):
        return False
    owner = record(repo, owner_name(slot, generation))
    if owner is None:
        owner = publish(repo, owner_name(slot, generation), {'run': run_id}, sha)
    return owner == ({'run': run_id}, sha)


def main():
    repo = os.environ['GITHUB_REPOSITORY']
    run_id = int(os.environ['GITHUB_RUN_ID'])
    event = json.loads(Path(os.environ['GITHUB_EVENT_PATH']).read_text())
    if sys.argv[1:] == ['admit']:
        if os.environ['GITHUB_RUN_ATTEMPT'] != '1' or not admit(repo, event['repository'], run_id, event['inputs']):
            raise SystemExit('Run does not own the requested daily Nightly generation.')
    else:
        reconcile(repo, event['repository'], datetime.now(timezone.utc), run_id, os.environ['GITHUB_WORKFLOW_SHA'])


if __name__ == '__main__':
    main()
