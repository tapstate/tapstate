"""Exercise Pipeline authoring in a real browser and observe destination data."""

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import re
from urllib.parse import urlsplit

from cloud_browser import current_origin, login_and_enter, origin, remote_driver
from full_cdc import (
    Api, Journal, Names, READY, SNAPSHOT, connect, execution_profile, private_input, register, wait_for,
)
from plan import ContractError
from runner_cloud_fixture import local_target_configuration
from scenario_errors import Blocked, Failed, ObservationUnavailable


HASH = r"[a-f0-9]{64}"
UPDATED = [(101, 120), (102, 200)]


def require(condition, error=Failed):
    if not condition:
        raise error()


def observed_publication(events, pipeline_id):
    """Bind browser publication and start without accepting unrelated responses."""
    publishes = [event for event in events if event.get("route") == "publish"]
    starts = [event for event in events if event.get("route") == "start"]
    require(len(publishes) == 1 and len(starts) == 1, Blocked)
    published, started = publishes[0], starts[0]
    require(events.index(published) < events.index(started))
    digest = published.get("artifactHash")
    require(published.get("status") == 200 and published.get("pipelineId") == pipeline_id
            and published.get("published") is True and isinstance(digest, str)
            and re.fullmatch(HASH, digest)
            and type(published.get("revision")) is int
            and published["revision"] == published.get("requestedRevision"))
    require(started.get("status") == 200 and started.get("pipelineId") == pipeline_id
            and started.get("revision") == digest and started.get("targetState") == "RUNNING")
    # The product's initial start has no conditional header. Decision resubmits do.
    require(started.get("ifMatch") in (None, '"' + digest + '"'))
    return digest


def verify_graph(value, names, target_id):
    draft = value.get("draft", value)
    graph = draft.get("graph")
    if not isinstance(graph, dict):
        return False
    nodes = graph.get("nodes", [])
    sources = [node for node in nodes if node.get("type") == "source"]
    targets = [node for node in nodes if node.get("type") == "target"]
    if len(nodes) != 2 or len(sources) != 1 or len(targets) != 1:
        return False
    source, target = sources[0], targets[0]
    config = target.get("config") or {}
    edges = graph.get("edges", [])
    return (draft.get("pipelineId") == names.pipeline and draft.get("mode") == "dag"
            and source.get("sourceId") == names.source and source.get("table") == names.table
            and target.get("sourceId") == target_id and target.get("table") == names.table
            and config.get("onFullLoad") == "fail" and config.get("writeMode") == "upsert"
            and len(edges) == 1 and edges[0].get("source") == source.get("id")
            and edges[0].get("target") == target.get("id"))


def observe_browser_calls(driver, pipeline_id):
    """Observe the page's own fetches, retaining only bounded witness fields."""
    script = """
      (() => {
      const route = '/api/pipelines/' + __PIPELINE__;
      const original = window.fetch;
      window.__productE2E = {events: [], pending: 0};
      window.fetch = async function(input, init) {
        const url = new URL(typeof input === 'string' ? input : input.url, location.href);
        const label = url.origin === location.origin &&
          (url.pathname === route + '/draft:publish' ? 'publish' :
           url.pathname === route + ':start' ? 'start' : null);
        if (!label) return original.apply(this, arguments);
        const witness = window.__productE2E;
        if (witness.events.length >= 20) { witness.overflow = true; return original.apply(this, arguments); }
        const headers = new Headers(init?.headers || (input instanceof Request ? input.headers : {}));
        let requestedRevision = null;
        if (typeof init?.body === 'string') {
          try { requestedRevision = JSON.parse(init.body).revision ?? null; } catch (_) {}
        }
        witness.pending += 1;
        try {
          const response = await original.apply(this, arguments);
          const item = {route: label, status: response.status, requestedRevision,
                        ifMatch: headers.get('If-Match')};
          try {
            const body = await response.clone().json();
            for (const key of ['pipelineId', 'artifactHash', 'revision', 'published', 'targetState', 'code']) {
              if (typeof body[key] === 'string' || typeof body[key] === 'number' || typeof body[key] === 'boolean')
                item[key] = body[key];
            }
            if (Array.isArray(body.startChecks?.findings)) {
              item.findings = body.startChecks.findings.slice(0, 32).map(finding => ({
                key: finding.key, behavior: finding.behavior,
                actions: Array.isArray(finding.actions) ? finding.actions.length : null,
                rows: finding.params?.rows
              }));
            }
          } catch (_) {}
          witness.events.push(item);
          return response;
        } finally { witness.pending -= 1; }
      };
      })();
    """.replace('__PIPELINE__', json.dumps(pipeline_id))
    # Auth stores capture fetch during module initialization, so observe before loading.
    driver.command_executor.add_command('executeCdpCommand', 'POST', '/session/$sessionId/goog/cdp/execute')
    result = driver.execute('executeCdpCommand', {
        'cmd': 'Page.addScriptToEvaluateOnNewDocument', 'params': {'source': script},
    })
    require(isinstance(result, dict) and isinstance(result.get('value'), dict)
            and isinstance(result['value'].get('identifier'), str), Blocked)


class Journey:
    def __init__(self, driver, base, names, target_id, edition, timeout, record=None, local=False):
        from selenium.webdriver.common.by import By
        from selenium.webdriver.support import expected_conditions as conditions
        from selenium.webdriver.support.ui import WebDriverWait

        self.driver = driver
        self.base = base
        self.names = names
        self.target_id = target_id
        self.edition = edition
        self.record = record
        self.local = local
        self.by = By
        self.conditions = conditions
        self.wait = WebDriverWait(driver, timeout)
        observe_browser_calls(driver, names.pipeline)

    def element(self, selector):
        return self.wait.until(self.conditions.element_to_be_clickable((self.by.CSS_SELECTOR, selector)))

    def click(self, selector):
        self.element(selector).click()

    def fill(self, selector, value):
        from selenium.webdriver.common.keys import Keys

        field = self.element(selector)
        field.click()
        field.send_keys(Keys.CONTROL, 'a')
        field.send_keys(value)
        field.send_keys(Keys.TAB)

    def labelled_option(self, selector, text):
        self.click(selector)

        def option(driver):
            matches = [item for item in driver.find_elements(self.by.CSS_SELECTOR, '[role="option"]')
                       if item.is_displayed() and item.text.strip() == text]
            require(len(matches) <= 1, Blocked)
            return matches[0] if matches else False

        self.wait.until(option).click()

    def create(self):
        self.driver.get(self.base + '/pipelines?create=true')
        self.wait.until(lambda driver: current_origin(driver) == self.base)
        require(self.driver.find_element(self.by.TAG_NAME, 'html').get_attribute('lang') == 'en', Blocked)
        self.element('[data-testid="pipeline-creation-dialog"]')
        modes = self.driver.find_elements(self.by.CSS_SELECTOR,
                                         '[data-testid="pipeline-creation-dialog"] button[aria-pressed]')
        dag = [button for button in modes if 'DAG' in button.text]
        require(len(dag) == 1, Blocked)
        dag[0].click()
        self.fill('input[aria-label="Pipeline ID"]', self.names.pipeline)
        self.click('.pipeline-create-dialog__submit')
        self.wait.until(lambda driver: urlsplit(driver.current_url).path ==
                        '/pipelines/' + self.names.pipeline + '/build')
        self.element('[data-testid="pipeline-workspace"]')
        self.click('button[aria-label="Add node"]')
        self.element('input[placeholder="Search nodes"]').send_keys(self.names.source)
        self.click('[data-node-selector-source="' + self.names.source + '"]')
        table = '[data-pipeline-source-table-option="' + self.names.table + '"][role="radio"]'
        self.click(table)
        self.element(table + '[aria-checked="true"]')
        self.click('section[aria-label="Next step"] button')
        self.wait.until(lambda driver: any(item.is_displayed() for item in
                        driver.find_elements(self.by.CSS_SELECTOR, '[role="tab"]')))
        tabs = [item for item in self.driver.find_elements(self.by.CSS_SELECTOR, '[role="tab"]')
                if item.is_displayed() and item.text.strip() == 'Destination']
        require(len(tabs) == 1, Blocked)
        tabs[0].click()
        self.choose_destination()
        self.element('[data-pipeline-target-settings]')
        if self.edition == 'op':
            self.labelled_option('[data-pipeline-target-settings] [aria-label="Destination"]', self.target_id)
        self.fill('[aria-label="Target table"]', self.names.table)
        self.labelled_option('[aria-label="Write mode"]', 'Upsert')
        self.labelled_option('[aria-label="On full load"]', 'Refuse if not empty')

    def choose_destination(self):
        from selenium.common.exceptions import TimeoutException

        choice = '[data-node-choice="managed-views"]' if self.edition == 'cloud' else '[data-node-choice="target"]'
        try:
            self.click(choice)
        except TimeoutException:
            if self.local and self.record is not None:
                self.record('page_target_unavailable', scope='local_fixture',
                            reason='managed_target_not_offered')
            raise Blocked() from None

    def reopen(self):
        self.driver.get(self.base + '/pipelines')
        self.driver.get(self.base + '/pipelines/' + self.names.pipeline + '/build')
        self.element('[data-testid="pipeline-workspace"]')
        require(urlsplit(self.driver.current_url).path == '/pipelines/' + self.names.pipeline + '/build')
        title = self.element('[data-testid="workspace-navigation"] span[title="' + self.names.pipeline + '"]')
        require(title.get_dom_attribute('title') == self.names.pipeline)

    def start(self):
        buttons = self.driver.find_elements(self.by.CSS_SELECTOR, '[data-workflow-header] button')
        candidates = [button for button in buttons if button.is_displayed()
                      and button.is_enabled() and button.text.strip() in ('Start', 'Run')]
        require(len(candidates) == 1, Blocked)
        candidates[0].click()

        def observed(driver):
            value = driver.execute_script('return window.__productE2E;')
            require(not value or not value.get('overflow'), Blocked)
            return value['events'] if value and value['pending'] == 0 and any(
                event.get('route') == 'start' for event in value['events']) else False

        return self.wait.until(observed)


def prepare(api, fixture, profile, names, edition, record):
    fixture.prepare()
    require(fixture.source_rows() == SNAPSHOT and fixture.target_rows() == [], Blocked)
    if edition == 'op':
        register(api, profile, names, 'mongodb')
        return names.target
    local = execution_profile(edition, profile) == 'cloud-local'
    target_id = profile.get('managed_target_source_id')
    require(isinstance(target_id, str) and re.fullmatch(r'[A-Za-z0-9_-]{1,128}', target_id), Blocked)
    target = api.call('GET', '/api/sources/' + target_id)
    marker = ((target.get('metadata') or {}).get('labels') or {}).get('store')
    accepted_connectors = {'mongodb-atlas', 'mongodb'} if local else {'mongodb-atlas'}
    require(target.get('id') == target_id and target.get('connector') in accepted_connectors
            and (marker is True or marker == 'true'), Blocked)
    # The observer must be independently bound to this registered managed database.
    database = fixture.collection.database.name
    config = target.get('config') or {}
    if local:
        try:
            local_target_configuration(config, database)
        except ContractError as exc:
            record('page_target_unavailable', scope='local_fixture', reason='managed_target_route_unverified')
            raise Blocked() from exc
    configured_database = config.get('database')
    if configured_database is None and isinstance(config.get('uri'), str):
        configured_database = urlsplit(config['uri']).path.removeprefix('/')
    require(profile.get('managed_target_database') == database == configured_database, Blocked)
    resource = {'id': names.source, 'connector': 'mysql', 'config': profile['mysql_control'],
                'mode': 'cdc', 'tables': [{'type': 'literal', 'name': names.table}]}
    result = api.call('POST', '/api/sources', resource, status=201)
    require(result.get('id') == names.source and result.get('connector') == 'mysql')
    schema = api.call('POST', '/api/sources/' + names.source + ':discover-schema')
    tables = [table for table in schema['tables'] if table['name'] == names.table]
    require(len(tables) == 1 and tables[0]['primaryKey'] == ['id'], Blocked)
    record('managed_target_verified', connector=target['connector'],
           scope='local_fixture' if local else 'deployed_cloud')
    return target_id


def run_business(driver, api, fixture, profile, names, edition, record, timeout=90):
    route = '/api/pipelines/' + names.pipeline
    target_id = prepare(api, fixture, profile, names, edition, record)
    record('fixtures_prepared')
    base = origin(profile.get('browser_url', profile['api_url']), allow_local_http=edition == 'op')
    journey = Journey(driver, base, names, target_id, edition, timeout, record=record,
                      local=execution_profile(edition, profile) == 'cloud-local')
    journey.create()

    def saved():
        return verify_graph(api.call('GET', route + '/draft'), names, target_id)

    wait_for(saved, timeout, Blocked)
    record('page_saved', graph_verified=True)
    journey.reopen()
    require(saved())
    require(api.call('GET', route + '/run-progress').get('availability') == 'UNAVAILABLE', Blocked)
    record('page_reopened', graph_verified=True)
    publication = journey.start()
    digest = observed_publication(publication, names.pipeline)
    record('page_started', revision=digest, publication_verified=True)
    run_id = None

    def running():
        nonlocal run_id
        try:
            progress = api.call('GET', route + '/run-progress')
            state = api.call('GET', route + '/status')
        except ObservationUnavailable as exc:
            record('observation_unavailable', http_status=exc.status)
            return False
        require(state.get('pipelineId') == names.pipeline, Blocked)
        require(state.get('state') != 'FAILED' and state.get('observedState') != 'FAILED')
        if progress.get('availability') == 'UNAVAILABLE':
            return False
        require(progress.get('availability') == 'AVAILABLE' and isinstance(progress.get('runId'), str)
                and progress['runId'], Blocked)
        if run_id is None:
            run_id = progress['runId']
            record('run_observed', run_id=run_id)
        require(progress['runId'] == run_id)
        milestones = {item['stage'] for item in progress['milestones']}
        require(not progress.get('failedStage') and 'RUN_COMPLETED' not in milestones)
        return READY <= milestones

    def observe(stage, expected):
        last = {}

        def matches():
            if not running():
                return False
            rows = fixture.target_rows()
            last['rows_seen_up_to_four'] = None if rows is None else len(rows)
            return rows == expected and running()

        try:
            wait_for(matches, timeout, TimeoutError)
        except TimeoutError:
            record(stage + '_last_observation', **last)
            require(last, Blocked)
            raise Failed() from None
        record(stage + '_observed', rows=expected)

    observe('snapshot', SNAPSHOT)
    record('update_requested')
    with fixture.mysql.cursor() as cursor:
        cursor.execute('UPDATE `' + names.table + '` SET amount_cents=%s '
                       'WHERE id=%s AND amount_cents=%s', (120, 101, 100))
        require(cursor.rowcount == 1, Blocked)
    require(fixture.source_rows() == UPDATED, Blocked)
    record('update_committed')
    observe('update', UPDATED)
    return dict(revision=digest, run_id=run_id)


def login_op(driver, api, profile):
    from selenium.webdriver.common.by import By
    from selenium.webdriver.support import expected_conditions as conditions
    from selenium.webdriver.support.ui import WebDriverWait

    token = api.call('POST', '/auth/login', {'username': profile['username'], 'password': profile['password']})
    require(isinstance(token.get('token'), str) and token['token'], Blocked)
    api.token = token['token']
    base = origin(profile.get('browser_url', profile['api_url']), allow_local_http=True)
    driver.get(base + '/login')
    require(current_origin(driver) == base, Blocked)
    wait = WebDriverWait(driver, 60)
    wait.until(conditions.visibility_of_element_located((By.ID, 'login-username'))).send_keys(profile['username'])
    driver.find_element(By.ID, 'login-password').send_keys(profile['password'])
    driver.find_element(By.CSS_SELECTOR, 'form button[type="submit"]').click()
    wait.until(lambda browser: current_origin(browser) == base
               and urlsplit(browser.current_url).path.rstrip('/') != '/login')


def execute(profile_path, lease_path, evidence_path, edition='op'):
    profile, lease = private_input(profile_path), private_input(lease_path)
    scope = execution_profile(edition, profile)
    instance_id = 'pipeline.web-delivery/' + scope
    require(lease.get('instance_id') == instance_id and lease.get('request_key')
            and all(isinstance(lease.get(key), str) and re.fullmatch(HASH, lease[key])
                    for key in ('plan_sha256', 'deployment_sha256')), Blocked)
    names = Names(lease['namespace'])
    fd = os.open(evidence_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    driver = None
    interrupted = None
    with os.fdopen(fd, 'w') as stream:
        record = Journal(stream)
        record('registered', instance_id=instance_id, request_key=lease['request_key'],
               namespace=names.namespace, plan_sha256=lease['plan_sha256'],
               deployment_sha256=lease['deployment_sha256'])
        try:
            driver = remote_driver(profile)
            if edition == 'op':
                api = Api(profile['api_url'])
                login_op(driver, api, profile)
            else:
                from cloud_session import CloudSession

                api = CloudSession.from_profile(profile)
                require(login_and_enter(driver, profile, record)['verification'] == 'authenticated_context', Blocked)
                api.login()
            with connect(profile, names) as fixture:
                completed = run_business(driver, api, fixture, profile, names, edition, record)
        except Exception as exc:
            interrupted = 'failed' if isinstance(exc, Failed) else 'blocked'
            if driver is not None:
                screenshot = Path(str(evidence_path) + '.png')
                try:
                    image = driver.get_screenshot_as_png()
                    image_fd = os.open(screenshot, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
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
        record('completed', scope='local_fixture' if scope == 'cloud-local' else 'deployed_product', **completed)
    return instance_id


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--edition', choices=('op', 'cloud'), default='op')
    parser.add_argument('--profile', required=True)
    parser.add_argument('--lease-context', required=True)
    parser.add_argument('--evidence', required=True)
    args = parser.parse_args(argv)
    result = {}
    try:
        instance_id = execute(args.profile, args.lease_context, args.evidence, args.edition)
        if instance_id.endswith('/cloud-local'):
            result['scope'] = 'local_fixture'
        status = 'passed'
    except Failed:
        status = 'failed'
    except Exception:
        status = 'blocked'
    print(json.dumps({'status': status, **result}))
    return {'passed': 0, 'failed': 1, 'blocked': 2}[status]


if __name__ == '__main__':
    raise SystemExit(main())
