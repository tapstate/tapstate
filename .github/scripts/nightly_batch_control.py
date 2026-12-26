"""Coordinate one logical Nightly batch and recover lanes that never started."""

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from time import sleep
from uuid import UUID
from urllib.parse import urlencode

import nightly_chain as chain


WORKFLOW = '.github/workflows/nightly-batch.yml'
HEALTH = '.github/workflows/pipeline-performance-health.yml'
PERFORMANCE = '.github/workflows/pipeline-performance.yml'
LANES = ('basic', 'feature')
DATE = re.compile(r'\d{4}-\d{2}-\d{2}')
SHA = re.compile(r'[0-9a-f]{40}')
START_REF = 'nightly-control/start'
COMPLETED = 'nightly-control/completed'
EXHAUSTED = 'nightly-control/exhausted'
MAX_BATCH_GENERATIONS = 3
PERFORMANCE_CLAIMS = 'nightly-control/performance'
PERFORMANCE_SETTLED = 'nightly-control/performance-settled'
PERFORMANCE_ALERTS = 'nightly-control/performance-alerts'
MAX_PERFORMANCE_RUNS = 2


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
    try:
        message = json.loads(tag['message'])
    except RecursionError as error:
        raise ValueError(f'Nightly tag {name} message is too deeply nested') from error
    return message, tag['object']['sha']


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
    if name.startswith((f'{PERFORMANCE_CLAIMS}/', f'{PERFORMANCE_SETTLED}/', f'{PERFORMANCE_ALERTS}/')):
        for delay in (1, 3, 6, 10):
            if saved is not None:
                break
            sleep(delay)
            saved = record(repo, name)
    if saved is None:
        raise ValueError(f'Cannot read back Nightly tag {name}')
    return saved


def plan_name(slot, generation):
    return f'nightly-control/plans/{slot}/{generation}'


def valid_dispatch_plan(plan, *, scopes=None):
    if not isinstance(plan, dict):
        return False
    run = plan.get('health_run')
    return type(run) is int and run > 0 and (scopes is None or plan.get('scope') in scopes)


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


def lane_entry_evidence(run_jobs):
    started = set()
    uncertain = set()
    maven_steps = {
        'reactor-regression / test-shards': ('Execute this full reactor shard',),
        'real-connectors / connector-witnesses': (
            'Run this exact connector witness shard',
            'Run this exact connector witness shard (other lanes)',
        ),
    }
    smoke_steps = {
        'cli-native / cli-native': {
            'native smoke (black-box against the produced binary, offline + online)',
            'MCP stdio smoke (Boot JAR sidecar)',
        },
        'release-images / cloud-image': {'run both checked images with their real Boot entrypoints'},
    }
    terminal = {'success', 'failure', 'cancelled', 'timed_out'}
    for job in run_jobs:
        lane, _, name = job['name'].partition(' / ')
        if lane not in LANES:
            continue
        if name == f'verify-full-{lane}' and job['conclusion'] == 'success':
            started.add(lane)
        family = name.split(' (', 1)[0]
        steps = {step['name']: step['conclusion'] for step in job.get('steps', [])}
        if family in maven_steps:
            if steps.get('Confirm test entry from fresh reports') == 'success':
                started.add(lane)
            elif (any(steps.get(name) in terminal for name in maven_steps[family])
                  and steps.get('Confirm test entry did not start') != 'success'):
                uncertain.add(lane)
        else:
            smoke = [steps.get(name) for name in smoke_steps.get(family, ())]
            if 'success' in smoke:
                started.add(lane)
            elif any(result in terminal for result in smoke):
                uncertain.add(lane)
    return started, uncertain - started


def started_lanes(run_jobs):
    return lane_entry_evidence(run_jobs)[0]


def title(slot, generation, scope, source):
    return f'Nightly Test Batch ({scope}) @ {source} | Daily {slot}/{generation}'


def run_identity(run, repository):
    return (chain.owned(run, repository, WORKFLOW) and run.get('event') == 'workflow_dispatch'
            and (run.get('actor') or {}).get('login') == 'github-actions[bot]')


def run_matches(run, repository, expected_title):
    return run_identity(run, repository) and run.get('display_title') == expected_title


def window(now, first_slot):
    due = chain.daily_due(now)
    oldest = datetime.fromisoformat(first_slot).date()
    while due.astimezone(chain.SHANGHAI).date() >= oldest:
        yield due
        due -= timedelta(days=1)


def recorded_slots(repo, namespace):
    prefix = f'refs/tags/{namespace}/'
    refs = chain.api(repo, f'git/matching-refs/tags/{namespace}/')
    return {ref['ref'][len(prefix):] for ref in refs
            if ref['ref'].startswith(prefix) and DATE.fullmatch(ref['ref'][len(prefix):])}


def validate_automation_inputs(inputs):
    identity = inputs.get('automation-key')
    if not identity:
        return
    try:
        valid = str(UUID(identity)) == identity
    except (ValueError, TypeError, AttributeError):
        valid = False
    if (not valid or inputs.get('scope') != 'both'
            or not SHA.fullmatch(inputs.get('source-sha', ''))
            or inputs.get('daily-slot') or inputs.get('generation')):
        raise ValueError('Automated Nightly requires a canonical request UUID, both suites and an exact source only')


def observed_default_source():
    # The scheduled coordinator event pins the revision GitHub delivered.
    # Commit timestamps cannot reconstruct a historical branch ref after a missed poll.
    return os.environ['GITHUB_SHA']


def legacy_scheduled_run_exists(repo, repository, due):
    midnight = due - timedelta(hours=1, minutes=6)
    query = urlencode({'branch': repository['default_branch'], 'event': 'schedule',
                       'created': f'{midnight.isoformat()}..{(midnight + timedelta(days=1)).isoformat()}',
                       'per_page': 100})
    result = chain.api(repo, f'actions/workflows/nightly-feature-test.yml/runs?{query}')
    if result['total_count'] > len(result['workflow_runs']):
        raise ValueError('Cannot establish the legacy Nightly cutover day from a truncated run list')
    return any(chain.feature_root(run, repository)
               or (chain.owned(run, repository, chain.FEATURE) and run.get('event') == 'schedule'
                   and run.get('status') in {'queued', 'requested', 'waiting'})
               for run in result['workflow_runs'])


def pending_dispatch(repo, workflow, query, matches, *, created_after, now=None, terminal_matches=None):
    start = datetime.fromisoformat(created_after.replace('Z', '+00:00')).replace(microsecond=0)
    until = (now or datetime.now(timezone.utc)).replace(microsecond=0)
    incomplete = f'Cannot reconcile a truncated dispatch list for {workflow}'

    def search(lower, upper):
        bounds = urlencode({**query, 'created': f'{lower.isoformat()}..{upper.isoformat()}', 'per_page': 100})
        seen = set()
        promised = 0
        for page in range(1, 11):
            result = chain.api(repo, f'actions/workflows/{workflow}/runs?{bounds}&page={page}')
            runs = result['workflow_runs']
            for run in runs:
                if not matches(run):
                    continue
                if run['status'] != 'completed':
                    return True, set()
                if terminal_matches is not None:
                    terminal_matches.add(run['id'])
            promised = max(promised, result['total_count'])
            seen.update(run['id'] for run in runs)
            if promised >= 1000:
                if lower == upper:
                    raise ValueError(incomplete)
                seconds = int((upper - lower).total_seconds())
                middle = lower + timedelta(seconds=seconds // 2)
                found, newer = search(middle + timedelta(seconds=1), upper)
                if found:
                    return True, set()
                found, older = search(lower, middle)
                if found:
                    return True, set()
                combined = newer | older
                if len(combined) < promised or not seen <= combined:
                    raise ValueError(incomplete)
                return False, combined
            if len(seen) >= promised:
                return False, seen
            if len(runs) < 100:
                break
        raise ValueError(incomplete)

    return search(start, max(start, until))[0]


def reconcile_slot(repo, repository, due, health_id):
    slot = chain.business_date(due)
    if record(repo, f'{COMPLETED}/{slot}') is not None:
        return True
    if record(repo, f'{EXHAUSTED}/{slot}') is not None:
        return False
    attempted = set()
    aggregates = {}
    generation = 1
    pinned_sha = None
    last_basic_run = None
    while generation <= MAX_BATCH_GENERATIONS:
        existing = record(repo, plan_name(slot, generation))
        if existing is None:
            scope = 'both' if not attempted else next(lane for lane in LANES if lane not in attempted)
            if pinned_sha is None:
                pinned_sha = observed_default_source()
                if not SHA.fullmatch(pinned_sha):
                    raise ValueError(f'No source commit for Nightly batch {slot}')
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
            run_jobs = jobs(repo, run['id'])
            if (not any(job['name'] == 'source' for job in run_jobs)
                    or any(job.get('status') != 'completed' for job in run_jobs)):
                raise ValueError(f"Nightly run {run['id']} does not have a complete terminal job inventory")
            started, uncertain = lane_entry_evidence(run_jobs)
            undecided = uncertain - attempted
            if undecided:
                raise ValueError(f"Unverified Nightly test entry for run {run['id']}: " + ', '.join(sorted(undecided)))
            if plan['scope'] in ('both', 'basic'):
                last_basic_run = run['id']
            attempted.update(started)
            for lane in started:
                aggregates[lane] = next(
                    (job['conclusion'] for job in run_jobs if job['name'] == f'{lane} / verify-full-{lane}'),
                    None)
            if attempted == set(LANES):
                publish(repo, f'{COMPLETED}/{slot}',
                        {'last_generation': generation, 'aggregates': aggregates}, sha)
                return True
            generation += 1
            continue
        receipt_name = f'nightly-control/requests/{slot}/{generation}/{plan["health_run"]}'
        receipt = record(repo, receipt_name)
        if receipt is not None:
            try:
                requested = chain.api(repo, f"actions/runs/{receipt[0]['run']}/attempts/1")
            except subprocess.CalledProcessError as error:
                if not chain.has_http_status(error, 404):
                    raise
                requested = None
            if requested is not None:
                if not run_matches(requested, repository, expected):
                    if (run_identity(requested, repository) and requested['status'] != 'completed'
                            and requested.get('display_title') == 'Nightly Test Batch'):
                        return False
                    raise ValueError(f'Nightly dispatch receipt does not match {slot}/{generation}')
                if requested['status'] != 'completed':
                    return False
            # Fence this generation before replacing a dispatch that never acquired it.
            publish(repo, owner_name(slot, generation), {'run': 0}, sha)
            continue
        health_run = chain.api(repo, f"actions/runs/{plan['health_run']}/attempts/1")
        query = {'branch': repository['default_branch'], 'event': 'workflow_dispatch'}
        terminal_matches = set()
        if pending_dispatch(repo, 'nightly-batch.yml', query,
                            lambda run: run_matches(run, repository, expected),
                            created_after=health_run['created_at'], terminal_matches=terminal_matches):
            return False
        if terminal_matches:
            # A lost dispatch receipt does not reset the attempt budget.
            publish(repo, owner_name(slot, generation), {'run': 0}, sha)
            continue
        result = chain.write_api(repo, 'actions/workflows/nightly-batch.yml/dispatches', {
            'ref': repository['default_branch'], 'return_run_details': True,
            'inputs': {'daily-slot': slot, 'generation': str(generation), 'scope': plan['scope'], 'source-sha': sha},
        })
        accepted = result['workflow_run_id']
        publish(repo, receipt_name, {'run': accepted}, sha)
        print(f"Nightly {slot}/{generation}: GitHub accepted run {accepted}.")
        return False

    missing = [lane for lane in LANES if lane not in attempted]
    exhausted = {'last_generation': MAX_BATCH_GENERATIONS, 'unexecuted': missing, 'aggregates': aggregates}
    if 'basic' in missing:
        # Opt in only when the coordinator first records exhaustion. Historical tags stay silent.
        exhausted['basic_report_run'] = last_basic_run or health_id
    publish(repo, f'{EXHAUSTED}/{slot}', exhausted, pinned_sha)
    raise ValueError(f"Nightly {slot} exhausted {MAX_BATCH_GENERATIONS} generations without executing "
                     + ', '.join(missing))


def reconcile(repo, repository, now, health_id, workflow_sha):
    due = chain.daily_due(now)
    first = record(repo, START_REF)
    if first is None:
        first_due = due + timedelta(days=1) if legacy_scheduled_run_exists(repo, repository, due) else due
        first = publish(repo, START_REF, {'first_slot': chain.business_date(first_due)}, workflow_sha)
    first_slot = first[0]['first_slot']
    closed = recorded_slots(repo, COMPLETED) | recorded_slots(repo, EXHAUSTED)
    try:
        performance = recorded_slots(repo, PERFORMANCE_SETTLED)
    except (ValueError, subprocess.SubprocessError) as error:
        print(f'::warning::Performance claim index unavailable: {type(error).__name__}; checking slots directly')
        performance = set()
    errors = []
    for due in window(now, first_slot):
        slot = chain.business_date(due)
        if slot not in closed:
            try:
                reconcile_slot(repo, repository, due, health_id)
            except (ValueError, subprocess.SubprocessError) as error:
                detail = str(error) if isinstance(error, ValueError) else type(error).__name__
                print(f'::warning::Nightly {slot} test scheduling requires attention: {detail}')
                errors.append(slot)
        if slot not in performance:
            try:
                observed = track_batch(repo, repository, slot)
                if observed is not None and observed['status'] == 'completed':
                    request_performance(repo, repository, observed['id'])
            except (ValueError, subprocess.SubprocessError) as error:
                print(f'::warning::Nightly {slot} Performance handoff deferred: {type(error).__name__}')
                errors.append(slot)
    if errors:
        raise ValueError('Nightly reconciliation requires attention for ' + ', '.join(sorted(set(errors))))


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


def suite_terminal(repo, repository, run_id, lane, *, retain_jobs=False):
    run = chain.api(repo, f'actions/runs/{run_id}/attempts/1')
    parts = re.fullmatch(rf'Nightly Test Batch \((both|{lane})\) @ ([a-f0-9]{{40}}) \| Daily (\d{{4}}-\d{{2}}-\d{{2}})/([1-9][0-9]*)',
                         run.get('display_title', ''))
    if not parts or not run_matches(run, repository, parts[0]):
        return None
    _, sha, slot, generation = parts.groups()
    if record(repo, owner_name(slot, generation)) != ({'run': run_id}, sha):
        return None
    if retain_jobs:
        from nightly_basic_counts import inventory

        run_jobs = inventory(repo, f'actions/runs/{run_id}/attempts/1/jobs', 'jobs', float('inf'))
    else:
        run_jobs = jobs(repo, run_id)
    suite_jobs = [job for job in run_jobs if job['name'].startswith(f'{lane} / ')]
    if lane not in started_lanes(suite_jobs) or any(job['status'] != 'completed' for job in suite_jobs):
        return None
    terminal = next((job for job in suite_jobs if job['name'] == f'{lane} / verify-full-{lane}'), None)
    if terminal is None or terminal['conclusion'] == 'skipped':
        if run['status'] != 'completed' or run['conclusion'] not in ('cancelled', 'timed_out'):
            return None
        conclusion = run['conclusion']
        completed_at = run['updated_at']
    else:
        conclusion = terminal['conclusion']
        completed_at = terminal['completed_at']
    evidence = {**run, 'daily_slot': slot, 'tested_sha': sha, 'suite_conclusion': conclusion,
                'updated_at': completed_at}
    if retain_jobs:
        evidence['jobs'] = run_jobs
        evidence['scope'] = parts[1]
        evidence['attempt_status'] = run['status']
    return evidence


def basic_terminal(repo, repository, run_id):
    return suite_terminal(repo, repository, run_id, 'basic')


def track_batch(repo, repository, slot, *, retain_basic_jobs=False):
    generation = 1
    last = None
    while (saved := record(repo, plan_name(slot, generation))) is not None:
        plan, sha = saved
        if not valid_dispatch_plan(plan, scopes=('both', *LANES)):
            raise ValueError(f'Nightly dispatch plan for {slot}/{generation} has invalid fields')
        owner = record(repo, owner_name(slot, generation))
        if owner is None:
            owner = record(repo, f"nightly-control/requests/{slot}/{generation}/{plan['health_run']}")
        if owner is not None and owner[0]['run']:
            run_id = owner[0]['run']
            run = chain.api(repo, f'actions/runs/{run_id}/attempts/1')
            if run_matches(run, repository, title(slot, generation, plan['scope'], sha)):
                basic = (suite_terminal(repo, repository, run_id, 'basic', retain_jobs=True)
                         if retain_basic_jobs else basic_terminal(repo, repository, run_id))
                if basic is not None:
                    launch = latest_performance_claim(repo, slot)[1]
                    return {**basic, 'status': 'completed',
                            'performance_run_id': launch[0]['run'] if launch is not None else None}
                last = {**run, 'daily_slot': slot,
                        'status': 'completed-without-basic' if run['status'] == 'completed' else run['status']}
        generation += 1
    return last


def performance_claim_name(slot, generation):
    return f'{PERFORMANCE_CLAIMS}/{slot}/{generation}'


def latest_performance_claim(repo, slot):
    generation = 1
    previous = None
    while (claim := record(repo, performance_claim_name(slot, generation))) is not None:
        previous = claim
        generation += 1
    return generation, previous


def performance_disposition(repo, repository, upstream, claim):
    if claim is None:
        return 'needs-dispatch'
    identity, sha = claim
    basic = upstream['id']
    if identity['basic'] != basic or sha != upstream['tested_sha']:
        raise ValueError('Performance claim refers to a different Basic source')
    run = chain.api(repo, f"actions/runs/{identity['run']}/attempts/1")
    if not (chain.owned(run, repository, PERFORMANCE) and run.get('event') == 'workflow_dispatch'
            and (run.get('actor') or {}).get('login') == 'github-actions[bot]'
            and run.get('display_title') == f'Pipeline Performance | Nightly {basic}/1'):
        raise ValueError('Performance claim is missing its admitted workflow identity')
    if run['status'] != 'completed':
        return 'active'
    run_jobs = jobs(repo, run['id'])
    if not run_jobs or any(job['status'] != 'completed' for job in run_jobs):
        return 'indeterminate'
    measure_jobs = [job for job in run_jobs if job['name'].startswith('measure (')]
    unexpired_jobs = [job for job in measure_jobs if not any(
        step['name'] == 'Confirm Performance expired before measurement entry'
        and step.get('conclusion') == 'success' for step in job.get('steps', []))]
    measurement_steps = {'Measure the fixed batch', 'Build and measure the fixed batch'}
    if any((step['name'] == 'Confirm Performance launched measurement' and step.get('conclusion') == 'success')
           or (step['name'] == 'Build and measure the fixed batch'
               and (step.get('conclusion') in {'success', 'failure'}
                    or (step.get('started_at') and step.get('conclusion') != 'skipped')))
           for job in unexpired_jobs for step in job.get('steps', [])):
        return 'measured'
    by_name = {job['name']: job['conclusion'] for job in run_jobs}
    stopped = {'failure', 'cancelled', 'skipped', 'timed_out', 'startup_failure'}
    if 'eligibility' not in by_name or 'prepare' not in by_name:
        return 'indeterminate'
    if not measure_jobs:
        upstream_stopped = (by_name['eligibility'] in stopped or by_name['prepare'] in stopped
                            or by_name.get('Prepare Maven dependencies') in stopped)
        return 'needs-dispatch' if upstream_stopped else 'indeterminate'
    for job in unexpired_jobs:
        if job['conclusion'] == 'skipped':
            continue
        steps = job.get('steps', [])
        if any(step['name'] in measurement_steps and step.get('conclusion') == 'skipped'
               for step in steps):
            continue
        if any(step['name'] == 'Build the fixed batch' and step.get('conclusion') in stopped
               for step in steps):
            continue
        return 'indeterminate'
    return 'needs-dispatch'


def request_performance(repo, repository, run_id, *, settle=True):
    upstream = basic_terminal(repo, repository, run_id)
    if upstream is None:
        return
    slot = upstream['daily_slot']
    if record(repo, f'{PERFORMANCE_SETTLED}/{slot}') is not None:
        return
    generation, claim = latest_performance_claim(repo, slot)
    disposition = performance_disposition(repo, repository, upstream, claim)
    if disposition == 'measured' and settle:
        publish(repo, f'{PERFORMANCE_SETTLED}/{slot}', *claim)
    if disposition != 'needs-dispatch':
        return
    if generation > MAX_PERFORMANCE_RUNS:
        if settle:
            publish(repo, f'{PERFORMANCE_SETTLED}/{slot}', {**claim[0], 'outcome': 'preparation-exhausted'}, claim[1])
            print(f'::warning::Nightly {slot}: no Performance measurement started after {MAX_PERFORMANCE_RUNS} runs.')
        return
    query = {'branch': repository['default_branch'], 'event': 'workflow_dispatch'}
    expected = f'Pipeline Performance | Nightly {run_id}/1'

    def matches(run):
        return (chain.owned(run, repository, PERFORMANCE) and run.get('event') == 'workflow_dispatch'
                and (run.get('actor') or {}).get('login') == 'github-actions[bot]'
                and run.get('display_title') == expected)

    terminal_matches = set()
    if pending_dispatch(repo, 'pipeline-performance.yml', query, matches,
                        created_after=upstream['updated_at'], terminal_matches=terminal_matches):
        return
    if not settle and (claim is not None or terminal_matches):
        return
    if len(terminal_matches) >= MAX_PERFORMANCE_RUNS:
        if settle:
            publish(repo, f'{PERFORMANCE_SETTLED}/{slot}',
                    {'run': claim[0]['run'] if claim else max(terminal_matches), 'basic': upstream['id'],
                     'outcome': 'preparation-exhausted'}, upstream['tested_sha'])
            print(f'::warning::Nightly {slot}: no Performance measurement started after {len(terminal_matches)} runs.')
        return
    result = chain.write_api(repo, 'actions/workflows/pipeline-performance.yml/dispatches', {
        'ref': repository['default_branch'], 'return_run_details': True,
        'inputs': {'daily-batch-run': str(run_id)},
    })
    print(f"Daily Basic {run_id}: GitHub accepted performance run {result['workflow_run_id']}.")


def performance_parent(repo, event, performance_id, *, claim=False):
    identity = (event.get('inputs') or {}).get('daily-batch-run')
    sender = (event.get('sender') or {}).get('login')
    if not identity or sender != 'github-actions[bot]' or not re.fullmatch(r'[1-9][0-9]*', identity):
        return None
    repository = event['repository']
    upstream = basic_terminal(repo, repository, int(identity))
    if upstream is None:
        return None
    slot = upstream['daily_slot']
    expected = {'run': performance_id, 'basic': upstream['id']}, upstream['tested_sha']
    generation, previous = latest_performance_claim(repo, slot)
    if previous == expected:
        return upstream
    if claim and record(repo, f'{PERFORMANCE_SETTLED}/{slot}') is not None:
        return None
    if (claim and generation <= MAX_PERFORMANCE_RUNS
            and performance_disposition(repo, repository, upstream, previous) == 'needs-dispatch'):
        acquired = publish(repo, performance_claim_name(slot, generation), *expected)
        return upstream if acquired == expected else None
    return None


def main():
    repo = os.environ['GITHUB_REPOSITORY']
    run_id = int(os.environ['GITHUB_RUN_ID'])
    event = json.loads(Path(os.environ['GITHUB_EVENT_PATH']).read_text())
    if sys.argv[1:] == ['validate-inputs']:
        validate_automation_inputs(event.get('inputs') or {})
    elif sys.argv[1:] == ['performance']:
        request_performance(repo, event['repository'], run_id, settle=False)
    elif sys.argv[1:] == ['admit']:
        if os.environ['GITHUB_RUN_ATTEMPT'] != '1' or not admit(repo, event['repository'], run_id, event['inputs']):
            raise SystemExit('Run does not own the requested daily Nightly generation.')
    else:
        reconcile(repo, event['repository'], datetime.now(timezone.utc), run_id, os.environ['GITHUB_WORKFLOW_SHA'])


if __name__ == '__main__':
    main()
