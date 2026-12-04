"""Reconcile the current daily Nightly slot and claim it before testing."""

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from urllib.parse import urlencode

import nightly_chain as chain


def dispatch(repo, repository, now):
    branch = repository['default_branch']
    due = chain.daily_due(now)
    slot = chain.business_date(due)
    if chain.daily_claim(repo, slot) is not None:
        print(f'Nightly {slot}: a Feature run already owns the batch.')
        return
    # Keep any root already created in this slot under the previous schedule.
    legacy_due = due.astimezone(chain.SHANGHAI).replace(hour=18, minute=0).astimezone(timezone.utc)
    if now >= legacy_due:
        history = urlencode({'branch': branch, 'event': 'schedule', 'created': f'>={legacy_due.isoformat()}'})
        for workflow in ('nightly-feature-test.yml', 'nightly-test.yml'):
            if chain.api(repo, f'actions/workflows/{workflow}/runs?{history}')['workflow_runs']:
                print(f'Nightly {slot}: retaining the existing scheduled run.')
                return
    query = urlencode({'branch': branch, 'event': 'workflow_dispatch', 'created': f'>={due.isoformat()}',
                       'per_page': 100})
    runs = chain.api(repo, f'actions/workflows/nightly-feature-test.yml/runs?{query}')
    if runs['total_count'] >= 100:
        raise ValueError('Cannot reconcile Nightly with a truncated dispatch list')
    for run in runs['workflow_runs']:
        if run['status'] != 'completed' and chain.dispatched_slot(run, repository) == slot:
            warning = '::warning::' if now >= due + timedelta(minutes=30) else ''
            print(f"{warning}Nightly {slot}: waiting for Feature run {run['id']} to claim the batch.")
            return
    payload = {'ref': branch, 'inputs': {'daily-slot': slot}, 'return_run_details': True}
    result = chain.write_api(repo, 'actions/workflows/nightly-feature-test.yml/dispatches', payload)
    print(f"Nightly {slot}: GitHub accepted Feature run {result['workflow_run_id']}.")


def claim(repo, repository, run_id, now, *, first_attempt=True):
    run = chain.api(repo, f'actions/runs/{run_id}/attempts/1')
    slot = chain.dispatched_slot(run, repository)
    if slot is None:
        return False
    owner = chain.daily_claim(repo, slot)
    if owner is None:
        if not first_attempt or slot != chain.business_date(chain.daily_due(now)):
            return False
        # The ref is unique. An unreferenced tag object after a lost race is harmless.
        tag = chain.write_api(repo, 'git/tags', {
            'tag': f'nightly-batches/{slot}', 'message': str(run_id),
            'object': run['head_sha'], 'type': 'commit',
        })
        try:
            chain.write_api(repo, 'git/refs', {'ref': chain.claim_ref(slot), 'sha': tag['sha']})
        except subprocess.CalledProcessError as error:
            if not (chain.has_http_status(error, 409) or chain.has_http_status(error, 422)):
                raise
        except subprocess.TimeoutExpired:
            pass
        for delay in (0, 1, 2):
            if delay:
                time.sleep(delay)
            owner = chain.daily_claim(repo, slot)
            if owner is not None:
                break
        if owner is None:
            raise ValueError(f'Cannot verify the Nightly claim for {slot}')
    return owner == (run_id, run['head_sha'])


def main():
    repo = os.environ['GITHUB_REPOSITORY']
    event = json.loads(Path(os.environ['GITHUB_EVENT_PATH']).read_text())
    now = datetime.now(timezone.utc)
    if sys.argv[1:] == ['claim']:
        inputs = event.get('inputs') or {}
        full = (not inputs.get('source-sha') and not inputs.get('candidate-op-web-sha')
                and inputs.get('reactor-only', 'false') in ('false', False)
                and inputs.get('connector-inputs', 'upstream') == 'upstream')
        acquired = full and claim(repo, event['repository'], int(os.environ['GITHUB_RUN_ID']), now,
                                  first_attempt=os.environ['GITHUB_RUN_ATTEMPT'] == '1')
        with open(os.environ['GITHUB_OUTPUT'], 'a') as output:
            output.write(f'claimed={str(acquired).lower()}\n')
    else:
        dispatch(repo, event['repository'], now)


if __name__ == '__main__':
    main()
