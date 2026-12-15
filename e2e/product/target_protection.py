"""Check browser start refusal, retained target BSON, and an empty-target control."""

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import stat
import subprocess

from cloud_browser import origin, remote_driver
from full_cdc import Journal, Names, connect, private_input, wait_for
from scenario_errors import Blocked, Failed
from web_delivery import HASH, Journey, login_op, prepare, require, run_business, verify_graph
from full_cdc import Api


SENTINELS = [
    {'_id': 'protected-one', 'id': 901, 'amount_cents': 721,
     'protected': {'note': 'keep-first', 'values': [1, 'two', None]}},
    {'_id': 'protected-two', 'id': 902, 'amount_cents': 931,
     'protected': {'note': 'keep-second', 'enabled': True}},
]


def observer_settings(profile):
    argv = profile.get('start_intent_observer')
    require(isinstance(argv, list) and 1 <= len(argv) <= 16
            and all(isinstance(value, str) and 0 < len(value) <= 4096 and '\x00' not in value
                    for value in argv), Blocked)
    executable = Path(argv[0])
    require(executable.is_absolute(), Blocked)
    try:
        info = os.stat(executable, follow_symlinks=False)
    except OSError as exc:
        raise Blocked() from exc
    require(stat.S_ISREG(info.st_mode) and info.st_uid in (0, os.geteuid())
            and not info.st_mode & 0o022 and os.access(executable, os.X_OK), Blocked)
    return argv


def observe_intent(argv, pipeline_id, *, expected=False):
    try:
        result = subprocess.run([*argv, pipeline_id], stdin=subprocess.DEVNULL, capture_output=True,
                                timeout=15, check=False)
        require(result.returncode == 0 and len(result.stdout) <= 8192, Blocked)
        data = json.loads(result.stdout)
    except (OSError, ValueError, subprocess.TimeoutExpired) as exc:
        raise Blocked() from exc
    require(isinstance(data, dict) and set(data) == {'pipeline_id', 'present'}
            and data['pipeline_id'] == pipeline_id and type(data['present']) is bool, Blocked)
    require(data['present'] is expected)


def refused(events, pipeline_id, target_id, table):
    publishes = [event for event in events if event.get('route') == 'publish']
    starts = [event for event in events if event.get('route') == 'start']
    require(len(publishes) == 1 and len(starts) == 1, Blocked)
    published, started = publishes[0], starts[0]
    require(events.index(published) < events.index(started))
    digest = published.get('artifactHash')
    require(published.get('status') == 200 and published.get('pipelineId') == pipeline_id
            and published.get('published') is True and isinstance(digest, str)
            and re.fullmatch(HASH, digest))
    require(started.get('status') == 409 and started.get('code') == 'TS0280007')
    findings = [item for item in started.get('findings', [])
                if item.get('key') == 'target-not-empty/' + target_id + '/' + table]
    require(len(findings) == 1 and findings[0].get('behavior') == 'BLOCK'
            and findings[0].get('actions') == 0 and findings[0].get('rows') == 2)
    return digest


def snapshot(collection):
    from bson import BSON

    return [BSON.encode(value) for value in collection.find({}).sort('_id', 1).limit(3)]


def seed(profile, fixture, names):
    import pymongo

    seed_uri = profile.get('mongo_seed_uri', profile['mongo_control_uri'])
    with pymongo.MongoClient(seed_uri, timeoutMS=15000) as control:
        destination = control.get_default_database().get_collection(names.table)
        require(destination.database.name == fixture.collection.database.name
                and destination.find_one({}) is None, Blocked)
        result = destination.insert_many(SENTINELS)
        require(result.acknowledged and len(result.inserted_ids) == 2, Blocked)
    result = snapshot(fixture.collection)
    require(len(result) == 2, Blocked)
    return result


def blocked_page(journey):
    from selenium.webdriver.common.by import By

    dialog = journey.element('[data-testid="start-checks-dialog"]')
    actions = [button.text.strip() for button in dialog.find_elements(By.CSS_SELECTOR, 'button')
               if button.is_displayed() and button.is_enabled()]
    require(not set(actions) & {'Start', 'Run', 'Continue', 'Continue anyway'})
    findings = dialog.find_elements(By.CSS_SELECTOR, '[data-check-tone="blocking"]')
    require(any(item.is_displayed() for item in findings))


def run(driver, api, fixture, profile, names, record, timeout=90):
    argv = observer_settings(profile)
    target_id = prepare(api, fixture, profile, names, 'op', record)
    before = seed(profile, fixture, names)
    route = '/api/pipelines/' + names.pipeline
    observe_intent(argv, names.pipeline)
    record('target_sentinels_registered', rows=2, bson_sha256=[sha256(item).hexdigest() for item in before])
    base = origin(profile.get('browser_url', profile['api_url']), allow_local_http=True)
    journey = Journey(driver, base, names, target_id, 'op', timeout)
    journey.create()
    wait_for(lambda: verify_graph(api.call('GET', route + '/draft'), names, target_id), timeout, Blocked)
    journey.reopen()
    require(verify_graph(api.call('GET', route + '/draft'), names, target_id))
    require(api.call('GET', route + '/run-progress').get('availability') == 'UNAVAILABLE', Blocked)
    events = journey.start()
    digest = refused(events, names.pipeline, target_id, names.table)
    blocked_page(journey)
    require(api.call('GET', route + '/run-progress').get('availability') == 'UNAVAILABLE')
    observe_intent(argv, names.pipeline)
    require(snapshot(fixture.collection) == before)
    record('refusal_observed', revision=digest, http_status=409, code='TS0280007',
           behavior='BLOCK', target_unchanged=True, durable_start_intent=False)
    control_namespace = 'e2e_' + sha256((names.namespace + '-empty-target').encode()).hexdigest()[:24]
    record('control_registered', namespace=control_namespace)
    control_names = Names(control_namespace)
    with connect(profile, control_names) as control:
        completed = run_business(driver, api, control, profile, control_names, 'op', record, timeout)
    observe_intent(argv, control_names.pipeline, expected=True)
    record('empty_target_start_intent_observed', pipeline_id=control_names.pipeline)
    require(snapshot(fixture.collection) == before)
    observe_intent(argv, names.pipeline)
    return {'revision': digest, 'empty_target_run_id': completed['run_id'],
            'target_unchanged': True, 'durable_start_intent': False}


def execute(profile_path, lease_path, evidence_path, edition='op'):
    require(edition == 'op', Blocked)
    profile, lease = private_input(profile_path), private_input(lease_path)
    require(lease.get('instance_id') == 'pipeline.target-protection/op' and lease.get('request_key')
            and all(isinstance(lease.get(key), str) and re.fullmatch(HASH, lease[key])
                    for key in ('plan_sha256', 'deployment_sha256')), Blocked)
    observer_settings(profile)
    names = Names(lease['namespace'])
    fd = os.open(evidence_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    driver = None
    interrupted = None
    with os.fdopen(fd, 'w') as stream:
        record = Journal(stream)
        record('registered', **{key: lease[key] for key in
               ('instance_id', 'request_key', 'plan_sha256', 'deployment_sha256', 'namespace')})
        try:
            driver = remote_driver(profile)
            api = Api(profile['api_url'])
            login_op(driver, api, profile)
            with connect(profile, names) as fixture:
                completed = run(driver, api, fixture, profile, names, record)
        except Exception as exc:
            interrupted = 'failed' if isinstance(exc, Failed) else 'blocked'
            if driver is not None:
                try:
                    image = driver.get_screenshot_as_png()
                    image_fd = os.open(str(evidence_path) + '.png',
                                       os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
                    with os.fdopen(image_fd, 'wb') as output:
                        output.write(image)
                    record('screenshot_retained', sha256=sha256(image).hexdigest())
                except Exception:
                    record('screenshot_unavailable')
            raise
        finally:
            if driver is not None:
                try:
                    driver.quit()
                except Exception:
                    record('browser_session_cleanup', confirmed=False)
            if interrupted is not None:
                record('interrupted', status=interrupted)
        record('completed', **completed)
    return 'pipeline.target-protection/op'


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--profile', required=True)
    parser.add_argument('--lease-context', required=True)
    parser.add_argument('--evidence', required=True)
    args = parser.parse_args(argv)
    try:
        execute(args.profile, args.lease_context, args.evidence)
        status = 'passed'
    except Failed:
        status = 'failed'
    except Exception:
        status = 'blocked'
    print(json.dumps({'status': status}))
    return {'passed': 0, 'failed': 1, 'blocked': 2}[status]


if __name__ == '__main__':
    raise SystemExit(main())
