"""Resolve one exact source and identify full versus diagnostic Nightly execution."""
import json
import os
from pathlib import Path
import re
import subprocess
import nightly_chain as chain
from nightly_batch_control import validate_automation_inputs
from nightly_candidate_source import candidate_release_version, candidate_source


def test_inputs(event, environment):
    pinned = environment.get('NIGHTLY_BATCH_SOURCE')
    if pinned:
        return {'source-sha': pinned}
    return event.get('inputs') or {}


def connector_only(inputs):
    return str(inputs.get('connector-only', 'false')).lower() == 'true'


def validate_connector_diagnostic(event, environment, inputs, source):
    ref = environment['GITHUB_REF']
    default_ref = f"refs/heads/{event['repository']['default_branch']}"
    if (environment['NIGHTLY_LANE'] != 'feature' or environment['GITHUB_EVENT_NAME'] != 'workflow_dispatch'
            or not ref.startswith('refs/heads/') or ref == default_ref or source != environment['GITHUB_SHA']):
        raise ValueError('Connector diagnostics require a manual Feature dispatch at a non-default branch head')
    if (str(inputs.get('reactor-only', 'false')).lower() == 'true'
            or inputs.get('candidate-op-web-sha') or inputs.get('connector-inputs', 'upstream') != 'upstream'):
        raise ValueError('Connector diagnostics require the upstream input policy and no other diagnostic mode')


def source_record(event, environment, result):
    inputs = test_inputs(event, environment)
    default_ref = f"refs/heads/{event['repository']['default_branch']}"
    partial = (environment['GITHUB_REF'] != default_ref or connector_only(inputs)
               or str(inputs.get('reactor-only', 'false')).lower() == 'true'
               or bool(inputs.get('candidate-op-web-sha')) or inputs.get('connector-inputs') == 'release')
    lane = environment['NIGHTLY_LANE']
    parent = event.get('workflow_run') if environment['GITHUB_EVENT_NAME'] == 'workflow_run' else None
    record = {'schema': 1, 'repository': environment['GITHUB_REPOSITORY'],
            'run_id': int(environment['GITHUB_RUN_ID']), 'attempt': int(environment['GITHUB_RUN_ATTEMPT']),
            'workflow': chain.BASIC if lane == 'basic' else chain.FEATURE, 'lane': lane,
            'event': environment['GITHUB_EVENT_NAME'], 'profile': 'partial' if partial else 'full',
            'eligible': result['eligible'] == 'true', 'tested_sha': result['sha'],
            'head_sha': environment['GITHUB_SHA'], 'definition_sha': environment['GITHUB_WORKFLOW_SHA'],
            'parent_run': parent['id'] if parent else None}
    if inputs.get('candidate-op-runtime-sha'):
        record['diagnostic_only'] = True
        record['formal_acceptance'] = False
        record['candidate_web_sha'] = inputs['candidate-op-web-sha']
        record['candidate_version'] = result.get('candidate-version', '')
        if inputs.get('candidate-op-verifier-sha'):
            record['verifier_sha'] = inputs['candidate-op-verifier-sha']
    if parent:
        slot = chain.dispatched_slot(parent, event['repository'])
    else:
        slot = inputs.get('daily-slot') if lane == 'feature' else None
    if environment.get('NIGHTLY_BATCH_SOURCE'):
        record['workflow'] = environment['GITHUB_WORKFLOW_REF'].split('@', 1)[0].split('/', 2)[-1]
        request = event.get('inputs') or {}
        validate_automation_inputs(request)
        record['scope'] = request.get('scope', 'both')
        if request.get('automation-key'):
            if request['source-sha'] != result['sha']:
                raise ValueError('Automated source record differs from the pinned request')
            record['automation_key'] = request['automation-key']
        if request.get('daily-slot'):
            record['daily_slot'] = request['daily-slot']
            record['generation'] = int(request['generation'])
    elif slot:
        record['daily_slot'] = slot
    return record



def main():
    event = json.loads(Path(os.environ['GITHUB_EVENT_PATH']).read_text())
    inputs = test_inputs(event, os.environ)
    lane = os.environ['NIGHTLY_LANE']
    source = inputs.get('source-sha') or os.environ['GITHUB_SHA']
    candidate = candidate_source(event, os.environ)
    if candidate:
        source = candidate
    if connector_only(inputs):
        validate_connector_diagnostic(event, os.environ, inputs, source)
    if not os.environ.get('NIGHTLY_BATCH_SOURCE') and os.environ['GITHUB_EVENT_NAME'] == 'workflow_run':
        parent = event['workflow_run']
        if lane != 'basic' or not chain.feature_root(parent, event['repository']):
            result = {'eligible': 'false', 'sha': source}
        else:
            result = {'eligible': 'true', 'sha': parent['head_sha']}
    else:
        if not re.fullmatch('[0-9a-f]{40}', source):
            raise ValueError('source-sha must be an exact commit')
        if not candidate:
            subprocess.run(['git', 'merge-base', '--is-ancestor', source, 'HEAD'], check=True)
        result = {'eligible': 'true', 'sha': source}
        if candidate:
            result['candidate-version'] = candidate_release_version(candidate, inputs['candidate-op-web-sha'])
    if result['eligible'] == 'true':
        record = source_record(event, os.environ, result)
        destination = Path(os.environ['RUNNER_TEMP']) / 'nightly-source.json'
        destination.write_text(json.dumps(record, sort_keys=True) + '\n')
        with open(os.environ['GITHUB_STEP_SUMMARY'], 'a') as summary:
            summary.write('Nightly source identity\n```json\n' + json.dumps(record, indent=2) + '\n```\n')
    with open(os.environ['GITHUB_OUTPUT'], 'a') as output:
        for key, value in result.items():
            output.write(f'{key}={value}\n')


if __name__ == '__main__':
    main()
