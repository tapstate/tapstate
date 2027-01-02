#!/usr/bin/env bash
# Preserve the release check name and the complete connector artifact path.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
CONNECTOR_WORKFLOW_ROOT="$(cd "$here/../.." && pwd)"
export CONNECTOR_WORKFLOW_ROOT
python3 -B - <<'PY'
import os,pathlib,re,runpy
root=pathlib.Path(os.environ['CONNECTOR_WORKFLOW_ROOT'])
workflow=(root/'.github/workflows/real-connectors.yml').read_text()
workflow=workflow.replace('${NIGHTLY_LANE:+--nightly "$NIGHTLY_LANE"} ', '')
nightly=(root/'.github/workflows/nightly-test.yml').read_text()
release=(root/'.github/workflows/release.yml').read_text()
images=(root/'.github/workflows/release-images.yml').read_text()
maven=(root/'.github/workflows/nightly-maven.yml').read_text()
prewarm=(root/'.github/workflows/nightly-maven-prewarm.yml').read_text()
reactor=(root/'.github/workflows/reactor-regression.yml').read_text()
publisher=(root/'.github/workflows/maven-dependency-cache.yml').read_text()
connector_entry_guard = """        if: >-
          ${{ always() && steps.test-entry-before.outcome == 'success' &&
              (inputs.nightly-lane == 'feature' && steps.selected-tests.outcome != 'skipped' ||
               inputs.nightly-lane != 'feature' && steps.selected-tests-other.outcome != 'skipped') }}"""
connector_cap_binding = (
    '          CONNECTOR_SHARD_TIMEOUT_MINUTES: &connector-shard-timeout '
    "${{ inputs.nightly-lane == 'feature' && 120 || 100 }}"
)

def unscoped_artifacts(text):
    return (text.replace("${{ inputs.maven-input-id == '' && format('{0}connector-maven-inputs', env.MAVEN_ARTIFACT_PREFIX) || '' }}", 'connector-maven-inputs')
                .replace('${{ env.MAVEN_ARTIFACT_PREFIX }}', '')
                .replace('${{ env.NIGHTLY_ARTIFACT_PREFIX }}', '')
                .replace('${{ needs.plan.outputs.artifact-prefix }}', '')
                .replace('${{ needs.connector-plan.outputs.artifact-prefix }}', '')
                .replace('${{ needs.connector-jars.outputs.artifact-prefix }}', ''))

def check_artifact_names(text):
    names = re.findall(r'^          (?:name|pattern): (.*(?:connector-(?:maven-inputs|shard-plan|input-identity|jars|results-|failure-|aggregate)|reactor-regression-(?:plan|mongo-dummy|results-|failure-)).*)$', text, re.M)
    assert names
    for name in names:
        if 'connector-maven-inputs' in name:
            prefixes = ('${{ env.MAVEN_ARTIFACT_PREFIX }}', "${{ inputs.maven-input-id == '' && format('{0}connector-maven-inputs', env.MAVEN_ARTIFACT_PREFIX) || '' }}")
        elif 'connector-results-*' in name:
            assert name == "${{ inputs.artifact-lane == '' && 'connector-results-*' || '' }}", name
            continue
        elif 'results-*' in name:
            prefixes = ("${{ inputs.artifact-lane && format('{0}-*-', inputs.artifact-lane) || '' }}",)
        else:
            prefixes = ('${{ env.NIGHTLY_ARTIFACT_PREFIX }}', '${{ needs.plan.outputs.artifact-prefix }}',
                        '${{ needs.connector-plan.outputs.artifact-prefix }}',
                        '${{ needs.connector-jars.outputs.artifact-prefix }}')
        assert name.startswith(prefixes), name

def check_connector_download(text):
    check_artifact_names(text)
    assert 'actions/runs/$GITHUB_RUN_ID/artifacts?per_page=100' in text
    assert 'startswith($lane + "-")' in text
    assert 'artifact-ids: ${{ steps.connector-inventory.outputs.result-ids }}' in text
    assert "if: inputs.artifact-lane == '' || steps.connector-inventory.outputs.result-ids != ''" in text
    assert '--connector-inventory "$RUNNER_TEMP/connector-artifact-inventory.json"' in text

for text in (maven, reactor):
    check_artifact_names(text)
check_connector_download(workflow)
for before, after in (
        ("pattern: ${{ inputs.artifact-lane == '' && 'connector-results-*' || '' }}", 'pattern: connector-results-*'),
        ('startswith($lane + "-")', 'true'),
        ('artifact-ids: ${{ steps.connector-inventory.outputs.result-ids }}', 'artifact-ids: ""')):
    assert before in workflow
    try:
        check_connector_download(workflow.replace(before, after))
    except AssertionError:
        pass
    else:
        raise AssertionError('A connector aggregate can read another lane')

assert 'artifact-prefix: ${{ steps.plan.outputs.artifact-prefix }}' in reactor
assert 'artifact-prefix: ${{ steps.plan.outputs.artifact-prefix }}' in workflow
assert 'artifact-prefix: ${{ steps.identity.outputs.artifact-prefix }}' in workflow

assert 'test "$(git rev-parse HEAD)" = "$SOURCE_SHA"' in workflow
assert 'ref: refs/heads/${{ steps.connector-branch.outputs.branch }}' in workflow
assert 'git clone --depth 1 --branch "$CONNECTOR_BRANCH"' in workflow
assert 'symbolic-ref HEAD)" = "refs/heads/$CONNECTOR_BRANCH"' in workflow
assert workflow.index('branch=$(python3 -B "$resolver" bom/pom.xml)') < workflow.index('Read enterprise connector source')

import importlib.util
import io
import json
import subprocess
from tempfile import TemporaryDirectory
from textwrap import dedent
from unittest.mock import patch
from xml.etree import ElementTree

spec = importlib.util.spec_from_file_location('connector_branch', root/'.github/scripts/connector-branch.py')
resolver = importlib.util.module_from_spec(spec)
spec.loader.exec_module(resolver)
version, entity_version = resolver.engine_versions(root/'bom/pom.xml')
assert resolver.version_line('2.0.11-20261116.020136-8') == '2.0.11'
assert resolver.version_line('2.0.11-SNAPSHOT') == '2.0.11'

revision = 'b' * 40
exact_branch = f'release-v{version}'
exact = subprocess.CompletedProcess([], 0, f'{revision}\trefs/heads/{exact_branch}\n', '')
missing = subprocess.CompletedProcess([], 2, '', '')
main = subprocess.CompletedProcess([], 0, f'{revision}\trefs/heads/main\n', '')
transport_error = subprocess.CompletedProcess([], 128, '', 'authentication failed')
with patch.object(resolver.subprocess, 'run', return_value=exact) as probe, patch.object(resolver, 'urlopen') as pom:
    assert resolver.select_branch(version, entity_version) == exact_branch
    assert probe.call_args.args[0][-1] == f'refs/heads/{exact_branch}'
    pom.assert_not_called()

def api_pom(version):
    return io.BytesIO(f'<project xmlns="http://maven.apache.org/POM/4.0.0"><version>{version}</version></project>'.encode())

def main_poms(contract, entity):
    return [api_pom(f'{contract}-SNAPSHOT'), api_pom(f'{entity}-SNAPSHOT')]

with patch.object(resolver.subprocess, 'run', side_effect=[missing, main]), patch.object(resolver, 'urlopen', side_effect=main_poms(version, entity_version)) as pom:
    assert resolver.select_branch(version, entity_version) == 'main'
    assert [call.args[0] for call in pom.call_args_list] == [
        f'https://raw.githubusercontent.com/tapdata/tapdata-common-lib/{revision}/plugin-kit/{artifact}/pom.xml'
        for artifact in ('tapdata-pdk-api', 'tapdata-api')
    ]

# Older engines used PDK 2.0.8 with an entity artifact from 2.0.9.
with TemporaryDirectory() as temporary:
    bom = ElementTree.parse(root/'bom/pom.xml')
    properties = bom.getroot().find('m:properties', resolver.NS)
    properties.find('m:pdk-api.version', resolver.NS).text = '2.0.8-SNAPSHOT'
    properties.find('m:pdk-entity.version', resolver.NS).text = '2.0.9-SNAPSHOT'
    historical_bom = pathlib.Path(temporary)/'bom.xml'
    bom.write(historical_bom, encoding='utf-8')
    historical = resolver.engine_versions(historical_bom)
assert historical == ('2.0.8', '2.0.9')
old_release = subprocess.CompletedProcess([], 0, f'{revision}\trefs/heads/release-v2.0.8\n', '')
with patch.object(resolver.subprocess, 'run', return_value=old_release) as probe:
    assert resolver.select_branch(*historical) == 'release-v2.0.8'
    assert probe.call_args.args[0][-1] == 'refs/heads/release-v2.0.8'
with patch.object(resolver.subprocess, 'run', side_effect=[missing, main]), patch.object(resolver, 'urlopen', side_effect=main_poms(*historical)):
    assert resolver.select_branch(*historical) == 'main'

for artifact, versions in (
        ('tapdata-pdk-api', ('99.0.0', entity_version)),
        ('tapdata-api', (version, '99.0.0')),
):
    with patch.object(resolver.subprocess, 'run', side_effect=[missing, main]), patch.object(resolver, 'urlopen', side_effect=main_poms(*versions)):
        try:
            resolver.select_branch(version, entity_version)
        except ValueError as error:
            assert f'declares {artifact} 99.0.0-SNAPSHOT' in str(error)
        else:
            raise AssertionError(f'Common-lib main with a mismatched {artifact} was accepted')

with patch.object(resolver.subprocess, 'run', return_value=transport_error) as probe, patch.object(resolver, 'urlopen') as pom:
    try:
        resolver.select_branch(version, entity_version)
    except ValueError as error:
        assert 'Could not verify' in str(error)
    else:
        raise AssertionError('An unverified release branch was treated as absent')
    assert probe.call_count == 1
    pom.assert_not_called()

def check_producing_artifacts(reactor, workflow):
    reactor_plan = '${{ needs.plan.outputs.artifact-prefix }}'
    connector_plan = '${{ needs.connector-plan.outputs.artifact-prefix }}'
    connector_jars = '${{ needs.connector-jars.outputs.artifact-prefix }}'
    for text, bindings in (
            (reactor, {'reactor-regression-plan': (reactor_plan, 2),
                       'reactor-regression-mongo-dummy': (reactor_plan, 1)}),
            (workflow, {'connector-shard-plan': (connector_plan, 2),
                        'connector-jars': (connector_jars, 1),
                        'connector-input-identity': (connector_jars, 1)})):
        downloads = []
        for step in re.split(r'^      - ', text, flags=re.M)[1:]:
            if 'uses: actions/download-artifact@v4' in step:
                downloads.extend(re.findall(r'^          name: (.+)$', step, re.M))
        for suffix, (producer, count) in bindings.items():
            names = [name for name in downloads if name.endswith(suffix)]
            assert names == [producer + suffix] * count, names

check_producing_artifacts(reactor, workflow)
swapped = workflow.replace(
    '${{ needs.connector-plan.outputs.artifact-prefix }}connector-shard-plan',
    '${{ needs.connector-jars.outputs.artifact-prefix }}connector-shard-plan',
).replace(
    '${{ needs.connector-jars.outputs.artifact-prefix }}connector-input-identity',
    '${{ needs.connector-plan.outputs.artifact-prefix }}connector-input-identity',
)
assert swapped != workflow
try:
    check_producing_artifacts(reactor, swapped)
except AssertionError:
    pass
else:
    raise AssertionError('Swapping retained artifact producers survived')
missing = workflow.replace(
    '          name: ${{ needs.connector-plan.outputs.artifact-prefix }}connector-shard-plan\n', '', 1)
try:
    check_producing_artifacts(reactor, missing)
except AssertionError:
    pass
else:
    raise AssertionError('Missing retained artifact download survived')
assert '--family reactor-regression --attempt "$GITHUB_RUN_ATTEMPT"' in reactor

def check_entry_witness(text):
    steps = re.split(r'^      - ', text, flags=re.M)[1:]
    before, = (step for step in steps if 'name: Prepare the selected test-entry witness' in step)
    inspect, = (step for step in steps if 'name: Inspect fresh selected test-entry evidence' in step)
    entered, = (step for step in steps if 'name: Confirm test entry from fresh reports' in step)
    absent, = (step for step in steps if 'name: Confirm test entry did not start' in step)
    assert 'nightly-test-entry.py prepare' in before
    assert 'nightly-test-entry.py observe' in inspect and 'always()' in inspect
    assert "steps.test-entry-before.outcome == 'success'" in inspect
    assert "steps.selected-tests.outcome != 'skipped'" in inspect
    if 'id: selected-tests-other' in text:
        assert f'\n{connector_entry_guard}\n' in inspect
    assert "steps.test-entry.outputs.state == 'entered'" in entered
    assert "steps.test-entry.outputs.state == 'not-entered'" in absent

for text in (reactor, workflow):
    check_entry_witness(text)
    for expected in (
            "steps.test-entry.outputs.state == 'entered'",
            "steps.test-entry.outputs.state == 'not-entered'",
            "steps.test-entry-before.outcome == 'success'"):
        try:
            check_entry_witness(text.replace(expected, "true"))
        except AssertionError:
            pass
        else:
            raise AssertionError('Test-entry witness guard mutation survived: ' + expected)

ungrouped_guard = connector_entry_guard.replace('(inputs.nightly-lane', 'inputs.nightly-lane').replace("'skipped')", "'skipped'")
ungrouped_workflow = workflow.replace(connector_entry_guard, ungrouped_guard, 1)
assert ungrouped_workflow != workflow
try:
    check_entry_witness(ungrouped_workflow)
except AssertionError:
    pass
else:
    raise AssertionError('Removing the lane grouping survived the test-entry guard check')

def check_blocked_connector_verdict(text):
    aggregate = text.split('\n  real-connectors:\n', 1)[1]
    steps = re.split(r'^      - ', aggregate, flags=re.M)[1:]
    plan, = (step for step in steps if '}}connector-shard-plan' in step)
    identity, = (step for step in steps if '}}connector-input-identity' in step)
    blocked = next((step for step in steps if step.startswith('name: Report blocked connector witnesses')), None)
    assert blocked is not None, 'The collector downloads connector identity before it can report blocked witnesses'
    plan_guard, = (step for step in steps if step.startswith('name: Require a published connector plan'))
    assert steps.index(plan_guard) < steps.index(plan) < steps.index(blocked) < steps.index(identity)
    for step, job in ((plan_guard, 'connector-plan'), (blocked, 'connector-jars')):
        condition = re.split(r'\n        (?:env|shell):', step.split('if: >-', 1)[1], maxsplit=1)[0]
        producer_failed = (
            f"needs.{job}.result != 'success' || "
            f"(inputs.artifact-lane != '' && needs.{job}.outputs.artifact-prefix == '')"
        )
        expected = ("!cancelled() && steps.connector-plan-download.outcome == 'success' && "
                    f"({producer_failed})") if job == 'connector-jars' else producer_failed
        assert ' '.join(condition.split()) == expected, 'Blocked report must survive a failed tool checkout'

    assert 'PLAN_RESULT: ${{ needs.connector-plan.result }}' in plan_guard
    assert 'JARS_RESULT: ${{ needs.connector-jars.result }}' in blocked
    assert "MISSING_IDENTITY_PREFIX: ${{ inputs.artifact-lane != '' && needs.connector-jars.outputs.artifact-prefix == '' }}" in blocked
    assert not any('continue-on-error:' in step for step in (plan_guard, plan, blocked, identity))
    assert 'if:' not in identity and not any('always()' in step for step in steps[steps.index(identity):])
    inventory = next(step for step in steps if 'id: connector-inventory' in step)
    tools, = (step for step in steps if 'path: .nightly-artifact-tools' in step)
    assert 'id: connector-plan-download' in plan
    assert 'id: connector-tools' in tools
    assert 'TOOLS_OUTCOME: ${{ steps.connector-tools.outcome }}' in blocked
    assert 'ref: ${{ github.workflow_sha }}' in tools
    assert '/.github/scripts/_ci-shards.py' in tools and '/.github/scripts/nightly-artifact-results.py' in tools
    assert steps[1:7] == [plan_guard, plan, tools, blocked, identity, inventory]
    assert "if: inputs.artifact-lane != ''" in inventory
    assert "if: inputs.artifact-lane == '' || steps.connector-inventory.outputs.result-ids != ''" in steps[7]
    assert "MISSING_IDENTITY_PREFIX: ${{ inputs.artifact-lane != '' && needs.connector-jars.outputs.artifact-prefix == '' }}" in blocked
    for step, producer in ((plan, 'connector-plan'), (identity, 'connector-jars')):
        assert 'name: ${{ needs.' + producer + '.outputs.artifact-prefix }}connector-' in step
        assert step.startswith('uses: actions/download-artifact@v4\n') and 'if:' not in step
    assert not any(re.search(r'\b(?:failure|cancelled)\(', step) for step in steps[2:] if step != blocked)
    scripts = [dedent(step.split('run: |\n', 1)[1]) for step in (plan_guard, blocked)]
    return scripts, [plan, blocked, identity, inventory, steps[7]]

(plan_script, blocked_script), collection_steps = check_blocked_connector_verdict(workflow)

# Simulate artifact availability and default success gating in workflow order.
# The producer guards and inventory conditions above constrain this small fixture.
def collect(prefix, available, cancelled=False, tools_outcome='success', job_cancelled=False):
    calls = []
    jar_prefix = '' if cancelled else prefix
    for step in collection_steps:
        if step.startswith('name: Report blocked connector witnesses'):
            if job_cancelled:
                return calls, 'job cancelled'
            if cancelled:
                result = subprocess.run(['bash', '-eo', 'pipefail', '-c', blocked_script], cwd=work,
                                        env=dict(mismatch_env, TOOLS_OUTCOME=tools_outcome),
                                        capture_output=True, text=True)
                assert result.returncode == 1, result
                wanted = '' if tools_outcome == 'success' else 'Connector shard plan validation tools unavailable.'
                assert result.stderr.strip() == wanted, result
                return calls, result.stdout.strip()
            if tools_outcome != 'success':
                return calls, 'tool checkout failed'
        elif 'id: connector-inventory' in step:
            if prefix:
                return calls, 'inventory'
        elif 'connector-results-*' in step:
            return calls, 'unscoped results'
        else:
            template = re.search(r'^          name: (.+)$', step, re.M).group(1)
            name = template.replace('${{ needs.connector-plan.outputs.artifact-prefix }}', prefix)
            name = name.replace('${{ needs.connector-jars.outputs.artifact-prefix }}', jar_prefix)
            calls.append(name)
            if name not in available:
                return calls, 'download failed'
            if name.endswith('connector-shard-plan'):
                plan.write_text(available[name])
    raise AssertionError('Collector did not reach reconciliation')

with TemporaryDirectory() as tmp:
    work = pathlib.Path(tmp)
    checkout = work/'checkout'
    checkout.mkdir()
    (checkout/'.nightly-artifact-tools').symlink_to(root, target_is_directory=True)
    runner = work/'runner'
    runner.mkdir()
    work = runner
    plan = work/'connector-shards.json'
    summary = work/'summary.md'
    selectors = [
        {'module': 'e2e', 'class': 'sample.ConnectorIT'},
        {'module': 'e2e', 'class': 'sample.PublishedExamplesIT', 'example': 'examples/one/case.e2e.yml'},
    ]
    for status in ('failure', 'success'):
        result = subprocess.run(['bash', '-e', '-c', plan_script], cwd=work,
                                env=dict(os.environ, PLAN_RESULT=status), capture_output=True, text=True)
        assert result.returncode == 1, result
        assert result.stdout.strip() == f'::error::Connector shard plan unavailable (connector-plan: {status}).'
        assert not list(work.iterdir())
    cohort = runpy.run_path(str(root/'.github/scripts/_ci-shards.py'))['cohort']

    def modern(tests):
        return dict(schema=1, cohort_hash=cohort(tests), expected=tests, shards=assignments(tests))

    def assignments(tests):
        return [dict(id='one', tests=tests[1:]), dict(id='two', tests=tests[:1])]

    method = {'module': 'e2e', 'kind': 'it', 'class': 'sample.OtherIT', 'method': 'runCase'}
    scoped = [dict(test, kind='it') for test in selectors]
    for lane in ('basic', 'feature'):
        plan_data = dict(source_sha=revision, nightly_lane=lane,
                         connector_input_mode='upstream', **modern(scoped))
        plan.write_text(json.dumps(plan_data))
        env = dict(os.environ, RUNNER_TEMP=str(work), GITHUB_WORKSPACE=str(checkout), TOOLS_OUTCOME='success', GITHUB_STEP_SUMMARY=str(summary), SOURCE_SHA=revision,
                   NIGHTLY_LANE=lane, CONNECTOR_INPUT_MODE='upstream')
        for status, missing_prefix, message in (
            ('failure', 'true', 'Connector input identity unavailable: missing artifact prefix (connector-jars: failure).'),
            ('failure', 'false', 'Connector JAR producer did not succeed (connector-jars: failure).'),
            ('success', 'true', 'Connector input identity unavailable: missing artifact prefix (connector-jars: success).'),
            ('cancelled', 'true', 'Connector input identity unavailable: missing artifact prefix (connector-jars: cancelled).'),
        ):
            case_env = dict(env, JARS_RESULT=status, MISSING_IDENTITY_PREFIX=missing_prefix)
            result = subprocess.run(['bash', '-eo', 'pipefail', '-c', blocked_script], cwd=work, env=case_env,
                                    capture_output=True, text=True)
            assert result.returncode == 1, result
            assert result.stdout.strip() == '::error::' + message, result
            assert summary.read_text().splitlines() == [
                '## Blocked connector witnesses',
                message,
                '- Not covered: e2e/sample.ConnectorIT',
                '- Not covered: e2e/sample.PublishedExamplesIT#examples/one/case.e2e.yml',
            ]
            assert set(work.iterdir()) == {plan, summary}, 'Blocked witnesses must not produce test reports'
            summary.unlink()
        mismatch_env = dict(env, JARS_RESULT='cancelled', MISSING_IDENTITY_PREFIX='true')
        cancelled_message = 'Connector input identity unavailable: missing artifact prefix (connector-jars: cancelled).'
        marker = 'PRIVATE_FIXTURE_VALUE'
        def payload(**changes):
            return json.dumps(dict(plan_data, private=marker, **changes))

        complete = payload()
        invalid = 'Invalid connector shard plan'
        for data, error in (
            (payload(source_sha='a' * 40), 'plan does not match'),
            (payload(nightly_lane='wrong'), 'plan does not match'),
            (payload(connector_input_mode='release'), 'plan does not match'),
            (complete[:-1], 'parse error'),
            (complete + '\n' + complete[:-1], 'parse error'),
            (complete + '\n' + complete, invalid),
            (payload(expected=[scoped[0], 17]), invalid),
            (payload(expected=[scoped[0], dict(scoped[1], method=False)]), invalid),
            (payload(expected=scoped + [method]), invalid),
            (payload(schema=2), invalid),
            (payload(cohort_hash='f' * 64), invalid),
            (json.dumps({k: v for k, v in plan_data.items() if k != 'schema'}), invalid),
            (json.dumps({k: v for k, v in plan_data.items() if k != 'cohort_hash'}), invalid),
            (payload(shards=assignments(scoped + [method])), invalid),
            (payload(shards=assignments(scoped + scoped[:1])), invalid),
            (payload(shards=assignments([dict(scoped[0], method=None), scoped[1]])), invalid),
            (payload(shards=assignments([dict(scoped[0], example=None), scoped[1]])), invalid),
            (payload(expected=scoped * 2, shards=assignments(scoped * 2)), invalid),
            (payload(shards=[dict(id='one', tests=[test]) for test in scoped]), invalid),
            (payload(shards=[dict(id='one', tests=scoped), dict(id='two', tests=[])]), invalid),
            (payload(shards=[dict(id='one', tests=scoped), dict(id='two')]), invalid),
            (payload(shards=[]), invalid),
            (payload(shards=None), invalid),
            (json.dumps({k: v for k, v in plan_data.items() if k != 'shards'}), invalid),
            *((payload(shards=assignments([scoped[0], dict(scoped[1], **change)])), invalid)
              for change in ({'class': 'sample.OtherIT'}, dict(kind='test'), dict(module='other'),
                             dict(example='other'), dict(method='other'))),
        ):
            plan.write_text(data)
            result = subprocess.run(['bash', '-eo', 'pipefail', '-c', blocked_script], cwd=work, env=mismatch_env,
                                    capture_output=True, text=True)
            assert result.returncode != 0 and error in result.stderr, result
            assert marker not in result.stdout + result.stderr + summary.read_text()
            assert summary.read_text().splitlines() == ['## Blocked connector witnesses', cancelled_message]
            assert result.stdout.strip() == '::error::' + cancelled_message
            assert 'Not covered:' not in summary.read_text()
            summary.unlink()

        prefix = lane + '-1-'
        scoped_plan = prefix + 'connector-shard-plan'
        data = payload(**modern(scoped + [method]))
        calls, annotation = collect(prefix, {scoped_plan: data}, cancelled=True)
        assert calls == [scoped_plan] and annotation == '::error::' + cancelled_message
        assert summary.read_text().splitlines() == [
            '## Blocked connector witnesses', cancelled_message,
            '- Not covered: e2e/sample.ConnectorIT',
            '- Not covered: e2e/sample.PublishedExamplesIT#examples/one/case.e2e.yml',
            '- Not covered: e2e/sample.OtherIT#runCase',
        ]
        assert set(work.iterdir()) == {plan, summary}
        summary.unlink()
        plan.unlink()

        calls, annotation = collect(prefix, {scoped_plan: data}, cancelled=True, tools_outcome='failure')
        assert calls == [scoped_plan] and annotation == '::error::' + cancelled_message
        assert summary.read_text().splitlines() == ['## Blocked connector witnesses', cancelled_message]
        assert set(work.iterdir()) == {plan, summary}, 'No selector or report may escape failed tool checkout'
        summary.unlink()
        plan.unlink()

        assert collect(prefix, {}, cancelled=True, tools_outcome='failure') == ([scoped_plan], 'download failed')
        assert not list(work.iterdir())
        assert collect(prefix, {scoped_plan: data}, cancelled=True, job_cancelled=True) == ([scoped_plan], 'job cancelled')
        assert set(work.iterdir()) == {plan}
        plan.unlink()
        print(lane, 'collector tool checkout: retained producer cause, suppressed selectors and XML')
        print(lane, 'collector: mismatched and malformed plans rejected, cancelled producer stopped after plan')

    for prefix, count, outcome in (('basic-1-', 0, 'download failed'), ('basic-1-', 1, 'download failed'),
                                   ('basic-1-', 2, 'inventory'), ('', 2, 'unscoped results')):
        names = [prefix + 'connector-shard-plan', prefix + 'connector-input-identity']
        available = dict.fromkeys(names[:count], '{}')
        trace = collect(prefix, available)
        assert trace == (names[:count+1], outcome), trace
        assert not summary.exists() and plan.exists() == (count > 0)
        if plan.exists():
            plan.unlink()
        print('Collector download boundary:', *trace)

    # Historical unscoped plans predate the input mode and lane fields.
    legacy = dict(source_sha=revision, expected=selectors)
    for fields, mode, accepted in (
        ({}, 'upstream', True),
        ({'nightly_lane': None, 'connector_input_mode': 'upstream'}, 'upstream', True),
        (dict(expected=[dict(selectors[0], method=None, example=None), selectors[1]]), 'upstream', True),
        ({'nightly_lane': False}, 'upstream', False),
        ({'connector_input_mode': None}, 'upstream', False),
        ({'connector_input_mode': False}, 'upstream', False),
        ({'connector_input_mode': 'invalid'}, 'upstream', False),
        ({}, 'release', False),
        ({'connector_input_mode': 'upstream'}, 'release', False),
        ({'connector_input_mode': 'release'}, 'release', True),
        (modern(scoped), 'upstream', True),
        (dict(modern(scoped), connector_input_mode='release'), 'release', True),
    ):
        plan.write_text(json.dumps(dict(legacy, **fields)))
        case_env = dict(os.environ, RUNNER_TEMP=str(work), GITHUB_WORKSPACE=str(checkout), TOOLS_OUTCOME='success', GITHUB_STEP_SUMMARY=str(summary),
                        SOURCE_SHA=revision, NIGHTLY_LANE='', CONNECTOR_INPUT_MODE=mode,
                        JARS_RESULT='failure', MISSING_IDENTITY_PREFIX='false')
        result = subprocess.run(['bash', '-eo', 'pipefail', '-c', blocked_script], cwd=work, env=case_env,
                                capture_output=True, text=True)
        assert result.returncode != 0, result
        lines = summary.read_text().splitlines()
        assert result.stdout.strip() == '::error::Connector JAR producer did not succeed (connector-jars: failure).'
        assert lines[:2] == ['## Blocked connector witnesses', result.stdout.strip().removeprefix('::error::')]
        if accepted:
            assert result.returncode == 1 and not result.stderr, result
            assert lines[2:] == ['- Not covered: e2e/sample.ConnectorIT',
                                 '- Not covered: e2e/sample.PublishedExamplesIT#examples/one/case.e2e.yml']
        else:
            assert 'plan does not match' in result.stderr and not lines[2:], result
        summary.unlink()

maven, reactor, workflow = map(unscoped_artifacts, (maven, reactor, workflow))

def check_shared_java_and_budget(maven, publisher, connectors, reactor, images, release):
    def job(text, name):
        return re.search(rf'(?ms)^  {name}:\n(.*?)(?=^  [\w-]+:\n|\Z)', text)[1]

    prepare = job(publisher, 'prepare')
    releases = job(publisher, 'connector-releases')
    jars = job(connectors, 'connector-jars')
    shards = job(reactor, 'test-shards')
    witnesses = job(connectors, 'connector-witnesses')
    for block, action, version in (
        (maven, './.connector-maven-tools/.github/actions/setup-ci-java', '21.0.13+9.0.LTS'),
        (prepare, './.github/actions/setup-ci-java', '21.0.13+9.0.LTS'),
        (releases, './.github/actions/setup-ci-java', '17.0.21.1+2'),
        (jars, './.github/actions/setup-ci-java', '17.0.21.1+2'),
        (shards, './.nightly-maven-tools/.github/actions/setup-ci-java', '21.0.13+9.0.LTS'),
    ):
        assert re.search(rf'uses: {re.escape(action)}\n(?:        if: .*\n)?'
                         rf"        with:\n          java-version: '{re.escape(version)}'", block)
        assert 'actions/setup-java@' not in block
    assert "ref: ${{ github.workflow_sha }}" in maven and "/.github/actions/setup-ci-java/action.yml" in maven
    assert "ref: ${{ github.workflow_sha }}" in jars and "            .github/actions/setup-ci-java\n" in jars
    assert "timeout-minutes: ${{ inputs.connector-inputs == 'upstream' && 60 || 30 }}" in jars

    def check_tool_checkout(block, tool_path):
        checkouts = [step for step in re.split(r'(?m)(?=^      - )', block)
                     if f'        path: {tool_path}\n' in step]
        assert len(checkouts) == 1, f'Expected a single checkout of {tool_path}'
        checkout = checkouts[0]
        assert 'ref: ${{ github.workflow_sha }}' in checkout
        assert 'persist-credentials: false' in checkout
        assert '/.github/actions/setup-ci-java/action.yml' in checkout
        assert block.index(checkout) < block.index(f'uses: ./{tool_path}/.github/actions/setup-ci-java')

    check_tool_checkout(shards, '.nightly-maven-tools')
    check_tool_checkout(witnesses, '.connector-maven-tools')
    assert 'actions/setup-java@' not in witnesses
    for path, comparison in (('./.github', '=='), ('./.connector-maven-tools/.github', '!=')):
        step = (f"uses: {path}/actions/setup-ci-java\n"
                f"        if: inputs.source-sha {comparison} github.workflow_sha\n"
                "        timeout-minutes: 3\n"
                "        with:\n"
                "          java-version: '21.0.13+9.0.LTS'")
        assert step in witnesses, f'Connector witnesses lack verified JDK setup for {comparison} source revision'

    feature = (root / '.github/workflows/nightly-feature-test.yml').read_text()
    assert "maven-input-id: ${{ needs.maven-inputs.outputs.artifact-id }}" in job(feature, 'release-images')
    assert 'maven-input-id:' not in release
    for name in ('server-image', 'cloud-server-jar', 'cloud-image'):
        image = job(images, name)
        check_tool_checkout(image, '.release-maven-tools')
        assert ("uses: ./.release-maven-tools/.github/actions/setup-ci-java\n"
                "        if: inputs.maven-input-id != ''\n"
                "        with:\n"
                "          java-version: '21.0.13+9.0.LTS'") in image
        assert ("uses: actions/setup-java@v4\n"
                "        if: inputs.maven-input-id == ''\n"
                "        with:\n"
                "          distribution: temurin") in image
        if name != 'cloud-image':
            assert 'cache: maven' in image
    # Direct dispatch of the publisher and dispatch of a different Nightly workflow both keep 30.
    assert re.search(
        r"timeout-minutes: >-\n\s+\$\{\{ github.event_name == 'workflow_dispatch' &&\n"
        r"\s+github.workflow_ref == format\('\{0\}/.github/workflows/nightly-maven-prewarm.yml@\{1\}', "
        r"github.repository, github.ref\) &&\n\s+90 \|\| 30 \}\}",
        releases,
    )

def check_shared_maven(maven, prewarm, nightly, reactor):
    assert "options: [resume, clean]" in prewarm and "default: resume" in prewarm
    assert "github.event.repository.default_branch" in prewarm
    assert "uses: ./.github/workflows/maven-dependency-cache.yml" in prewarm
    assert "uses: ./.github/workflows/nightly-maven.yml" in nightly
    assert "mode: ${{ inputs.mode }}" in prewarm and "mode: ${{ inputs.mode }}" not in nightly
    assert "needs: [source, maven-inputs]" in nightly and "needs: [prepare, maven-inputs]" in nightly
    assert "github.run_attempt != 1" in maven and "github.run_attempt == 1" in maven
    assert "name: connector-maven-inputs" in maven and "name: connector-maven-inputs" in reactor
    resolve = 'connector-maven-inputs.sh "$phase"'
    assert maven.index("restore-maven-dependencies") < maven.index(resolve)
    assert 'phase=prepare' in maven and 'if [[ "$IMAGE_ONLY" == true ]]; then phase=prepare-image; fi' in maven
    assert 'IMAGE_ONLY: ${{ inputs.image-only }}' in maven
    assert "cache-mode: read" in maven and "actions/cache/save@" not in maven
    assert "artifact-ids: ${{ inputs.maven-input-id }}" in reactor
    assert 'connector-maven-inputs.sh restore' in reactor and 'mvn -B -T 2 -o' in reactor
    assert 'MAVEN_ARGS="-o ' in reactor and 'cache: maven' not in reactor
    push = publisher.split('\n  push:\n', 1)[1].split('\n  schedule:', 1)[0]
    paths = re.findall(r"^      - '([^']+)'$", push.split('    paths:', 1)[1], re.M)
    for source in (root / '.github/scripts/maven-central').iterdir():
        if source.is_file():
            assert any(source.relative_to(root).match(pattern) for pattern in paths), source.name
    assert "group: shared-maven-dependency-publisher" in publisher and "queue: max" in publisher
    assert "fail-on-cache-miss: true" in publisher and "maven-cache-state.py promote" in publisher
    assert publisher.index("id: readback") < publisher.index("maven-cache-state.py promote")
    assert "if: failure() && !cancelled()" in publisher and "shared-maven-progress-" in publisher
    assert "if: inputs.mode == 'resume' || inputs.mode == 'pilot'" in publisher
    assert "needs.source.outputs.progress-sha" in publisher
    assert publisher.index("id: pilot") < publisher.index("\n  prepare:")
    assert publisher.index('prepare-oracle-protoc') < publisher.index('scripts/build-real-connectors.sh')

def check(text):
    # Conventional top-level job blocks; comments cannot supply an executable gate.
    text='\n'.join(line.split('#',1)[0] for line in text.splitlines() if not line.lstrip().startswith('#'))
    starts=list(re.finditer(r'^  ([\w-]+):\s*$',text,re.M))
    jobs={m.group(1):text[m.end():starts[i+1].start() if i+1<len(starts) else len(text)] for i,m in enumerate(starts)}
    aggregate=jobs['real-connectors']; witness=jobs['connector-witnesses']; jars=jobs['connector-jars']; plan=jobs['connector-plan']
    plan_steps = re.split(r'^      - ', plan, flags=re.M)[1:]
    plan_step, = (step for step in plan_steps if 'id: plan\n' in step)
    assert 'needs: connector-plan' in jars
    jar_steps = re.split(r'^      - ', jars, flags=re.M)[1:]
    historical, = (step for step in jar_steps if step.startswith('name: Load connector branch resolver for a historical source'))
    assert "if: env.CONNECTOR_INPUT_MODE == 'upstream' && inputs.source-sha != github.workflow_sha" in historical
    assert 'ref: ${{ github.workflow_sha }}' in historical
    for script in ('connector-branch.py', 'nightly-maven-releases.py', 'maven_repository_sources.py'):
        assert f'            /.github/scripts/{script}' in historical.splitlines()
    assert "if: steps.plan.outputs.requires_atlas == 'true'" in plan
    assert "jq -r '.requires_atlas_fixtures'" in plan and '.connector_deferrals' in plan
    assert plan.index('connector-witnesses.sh plan --input-mode') < plan.index('test -n "$TAPSTATE_ATLAS_TEST_URI"')
    for name in ('TAPSTATE_ATLAS_TEST_URI', 'TAPSTATE_ATLAS_STANDARD_URI'):
        binding = name + ': ${{ secrets.' + name + ' }}'
        assert binding in plan and binding in witness
        assert 'test -n "$' + name + '"' in plan
    assert 'prepare-test-inputs.py --output "$RUNNER_TEMP/cloud-test-release"' in witness
    assert 'echo "TAPSTATE_TEST_CLOUD_RELEASE_DIR=$RUNNER_TEMP/cloud-test-release" >> "$GITHUB_ENV"' in witness
    assert witness.index('prepare-test-inputs.py') < witness.index('connector-witnesses.sh run --input-mode')
    assert 'matrix:' not in aggregate and 'if: always()' in aggregate
    assert 'needs: [connector-plan, connector-jars, connector-witnesses]' in aggregate
    assert 'connector-witnesses.sh verify --input-mode' in aggregate
    assert '--family connector --attempt "$GITHUB_RUN_ATTEMPT"' in aggregate
    assert 'merge-multiple: true' not in aggregate
    assert 'SHARD_RESULT: ${{ needs.connector-witnesses.result }}' in aggregate
    assert 'run: test "$SHARD_RESULT" = success' in aggregate
    assert '.github/scripts/witness-gate.sh\n' in aggregate and '--manifest-only' in aggregate
    assert 'matrix: ${{ fromJSON(needs.connector-plan.outputs.matrix) }}' in witness and 'fail-fast: false' in witness
    assert 'needs: [connector-plan, connector-jars]' in witness
    assert 'run: bash .github/scripts/setup-ci-maven.sh' in witness
    assert 'name: connector-maven-inputs' in witness
    assert witness.index('connector-maven-inputs.sh restore') < witness.index('-DskipTests install')
    steps = re.split(r'^      - ', witness, flags=re.M)[1:]
    install, = (step for step in steps if '-DskipTests install' in step)
    run, = (step for step in steps if 'id: selected-tests\n' in step)
    other, = (step for step in steps if 'id: selected-tests-other\n' in step)
    assert f'\n        env:\n{connector_cap_binding}\n' in plan_step
    cap_alias = '    timeout-minutes: *connector-shard-timeout'
    assert cap_alias in witness.splitlines() and text.index(connector_cap_binding) < text.index(cap_alias)
    assert "        if: inputs.nightly-lane == 'feature'" in run.splitlines()
    assert "        if: inputs.nightly-lane != 'feature'" in other.splitlines()
    assert 'timeout-minutes:' not in run and 'timeout-minutes: 45\n' in other
    assert 'env: *connector-test-env' in other and 'run: *connector-test-run' in other
    assert 'run: &connector-test-run |' in run
    assert 'exec .github/scripts/connector-witnesses.sh run --input-mode' in run
    for step, expected_args in (
        (install, '-o --settings ${{ runner.temp }}/connector-maven/mirror-settings.xml'),
        (run, '-o --settings ${{ runner.temp }}/connector-maven/mirror-settings.xml -Dapi.version=1.44 -Dtapstate.e2e.connectors-dir=${{ runner.temp }}/connectors '
              '-Dtapstate.dummy.jar=${{ runner.temp }}/cloud-test-release/connectors/dummy-connector.jar'),
    ):
        env, = re.findall(r'^        env:(?: &connector-test-env)?\n((?:^          [^\n]*\n)+)', step, re.M)
        assert re.findall(r'^          MAVEN_ARGS: (.+)$', env, re.M) == [expected_args]
    assert '-DskipTests install' in witness and '-Dmaven.repo.local="$RUNNER_TEMP/m2"' in witness
    assert 'connector-witnesses.sh run --input-mode' in witness and 'connector-witnesses.sh pack --input-mode' in witness
    assert '-Dapi.version=1.44 -Dtapstate.e2e.connectors-dir=' in witness
    assert ' -am ' not in witness
    assert 'restore-keys:' not in jars
    assert 'cache: maven' not in jars and '$HOME/.m2/repository' not in jars
    assert jars.index('uses: ./.github/actions/download-maven-inputs') < jars.index('release-seed: connector-m2') < jars.index('id: pdk')
    assert jars.count('path: ${{ runner.temp }}/connector-m2/io/tapdata') == 2
    pdk_key="key: pdk-inputs-${{ runner.os }}-${{ steps.source.outputs.oss_sha }}-${{ steps.source.outputs.enterprise_sha }}-${{ hashFiles('.github/scripts/connector-cache.sh', 'scripts/build-real-connectors.sh', '.github/maven-settings-connectors.xml') }}"
    assert jars.count(pdk_key) == 2
    assert jars.index('id: pdk') < jars.index('connector-cache.sh prepare')
    assert jars.index('connector-cache.sh verify') < jars.index('name: Cache verified remote PDK dependencies')
    assert "if: env.CONNECTOR_INPUT_MODE == 'upstream' && (steps.pdk.outputs.cache-hit != 'true')" in jars
    assert 'connector-cache.sh prepare' in jars and 'connector-cache.sh seal' in jars and 'connector-cache.sh verify' in jars
    assert "timeout-minutes: ${{ inputs.connector-inputs == 'upstream' && 60 || 30 }}" in jars
    assert jars.index('Build current connector jars on a miss') < jars.index('prepare-oracle-protoc')
    assert jars.index('prepare-oracle-protoc') < jars.index('scripts/build-real-connectors.sh --modules')
    selected = re.findall(r'^      CONNECTOR_MODULES: (.+)$', jars, re.M)
    assert len(selected) == 1
    assert set(selected[0].split(',')) == {
        'mysql=connectors/mysql-connector', 'mongodb=connectors/mongodb-connector',
        'postgres=connectors/postgres-connector', 'oracle=connectors/oracle-connector',
        'sqlserver=connectors/mssql-connector', 'mongodb-atlas=connectors/mongodb-atlas-connector',
        'aws-rds-mysql=connectors/aws-rds-mysql-connector'}
    for command in ('connector-cache.sh prepare', 'scripts/build-real-connectors.sh'):
        assert command + ' --modules "$CONNECTOR_MODULES" --checkout ' in jars
    assert '-nsu -Dmaven.repo.local=' in jars
    assert 'repository: tapdata/tapdata-connectors-enterprise' in jars
    assert 'token: ${{ secrets.ENTERPRISE_CONNECTORS_READ_TOKEN }}' in jars
    assert 'persist-credentials: false' in jars
    assert 'mv "$GITHUB_WORKSPACE/.connector-enterprise-source" "$RUNNER_TEMP/connector-enterprise-source"' in jars
    for line in jars.splitlines():
        if 'connector-cache.sh prepare ' in line or 'connector-cache.sh seal ' in line or 'scripts/build-real-connectors.sh --modules ' in line:
            assert '--checkout "$RUNNER_TEMP/connector-source" --checkout "$RUNNER_TEMP/connector-enterprise-source"' in line
    assert "workflow_call:" in text and "workflow_dispatch:" not in text and "schedule:" not in text
    assert 'SOURCE_SHA: ${{ inputs.source-sha }}' in text
    assert text.count('ref: ${{ inputs.source-sha }}') == 4
    assert jars.count('--source-sha "$SOURCE_SHA"') == 3
    assert "name: ${{ inputs.connector-inputs == 'release' && 'real-connectors-release' || 'real-connectors' }}" in aggregate
    assert 'name: connector-input-identity' in jars and 'name: connector-input-identity' in aggregate
    assert '_connector-inputs.py prepare-release' in jars and '_connector-inputs.py verify' in jars
    for command in ['run', 'pack']:
        assert 'connector-witnesses.sh '+command+' --input-mode "$CONNECTOR_INPUT_MODE" --inputs "$RUNNER_TEMP/connectors/connector-inputs.json"' in witness
    assert 'connector-witnesses.sh verify --input-mode "$CONNECTOR_INPUT_MODE" --inputs "$RUNNER_TEMP/connector-input-identity/connector-inputs.json"' in aggregate
    upstream = jars[:jars.index('      - name: Prepare verified published connector inputs')]
    starts=list(re.finditer(r'^      - ',upstream,re.M))
    for i,match in enumerate(starts):
        block=upstream[match.start():starts[i+1].start() if i+1<len(starts) else len(upstream)]
        if 'actions/checkout@' not in block:
            assert "if: env.CONNECTOR_INPUT_MODE == 'upstream'" in block, 'upstream build step can run in Release mode'
    assert '-Dit.test=' not in text  # No second selector list can drift from source inventory.
check(workflow)
check_shared_maven(maven, prewarm, nightly, reactor)
check_shared_java_and_budget(maven, publisher, workflow, reactor, images, release)
for guarded in ("github.run_attempt != 1", "github.run_attempt == 1", "cache-mode: read"):
    try:
        check_shared_maven(maven.replace(guarded, "if: always()"), prewarm, nightly, reactor)
    except AssertionError:
        pass
    else:
        raise AssertionError("Shared Maven workflow failed to reject: " + guarded)
assert 'options: [upstream, release]' in nightly and 'default: upstream' in nightly
assert 'uses: ./.github/workflows/real-connectors.yml' in nightly
assert "inputs.connector-inputs != 'release'" in nightly
assert 'uses: ./.github/workflows/real-connectors.yml' not in release
assert 'gh workflow run real-connectors.yml' not in release
mutations = [
    ("        if: inputs.nightly-lane == 'feature'\n",
     "        if: inputs.nightly-lane == 'feature' || inputs.nightly-lane == 'basic'\n"),
    ("        if: inputs.nightly-lane != 'feature'\n",
     "        if: inputs.nightly-lane != 'feature' || inputs.nightly-lane == 'feature'\n"),
    ("name: Load connector branch resolver for a historical source\n        if: env.CONNECTOR_INPUT_MODE == 'upstream' && inputs.source-sha != github.workflow_sha",
     "name: Load connector branch resolver for a historical source\n        if: env.CONNECTOR_INPUT_MODE == 'upstream'"),
    ('  real-connectors:', '  real-connectors-renamed:'),
    ('real-connectors-release', 'unbound-release-verdict'),
    ('_connector-inputs.py verify', '_connector-inputs.py record'),
    ('run: bash .github/scripts/setup-ci-maven.sh', 'run: mvn --version'),
    ('name: connector-maven-inputs', 'name: unbound-maven-inputs'),
    ('connector-maven-inputs.sh restore', 'true'),
    ('MAVEN_ARGS: -o', 'MAVEN_ARGS:'),
    ('--inputs "$RUNNER_TEMP/connectors/connector-inputs.json"', ''),
    ('--inputs "$RUNNER_TEMP/connector-input-identity/connector-inputs.json"', ''),
    ("if: env.CONNECTOR_INPUT_MODE == 'upstream'", "if: true"),
    ('    if: always()', '    if: success()'),
    ('connector-witnesses.sh verify --input-mode','true # connector-witnesses.sh verify --input-mode'),
    ('matrix: ${{ fromJSON(needs.connector-plan.outputs.matrix) }}','matrix: {shard: [shard-1]}'),
    ('connector-cache.sh verify','connector-cache.sh key'),
    ('connector-cache.sh prepare --modules "$CONNECTOR_MODULES"', 'connector-cache.sh prepare'),
    ('scripts/build-real-connectors.sh --modules "$CONNECTOR_MODULES"', 'scripts/build-real-connectors.sh'),
    (',mongodb-atlas=connectors/mongodb-atlas-connector,aws-rds-mysql=connectors/aws-rds-mysql-connector', ''),
    ('release-seed: connector-m2', 'seed: nightly-m2'),
    ('path: ${{ runner.temp }}/connector-m2/io/tapdata', 'path: ~/.m2/repository'),
    ('pdk-inputs-${{ runner.os }}-${{ steps.source.outputs.oss_sha }}-${{ steps.source.outputs.enterprise_sha }}-', 'pdk-inputs-${{ runner.os }}-'),
    ('-${{ steps.source.outputs.enterprise_sha }}-', '-'),
    (' --checkout "$RUNNER_TEMP/connector-enterprise-source"', ''),
    ('    needs: connector-plan', '    needs: []'),
    ("if: steps.plan.outputs.requires_atlas == 'true'", "if: false"),
    ("jq -r '.requires_atlas_fixtures'", "jq -r 'false'"),
    ('TAPSTATE_ATLAS_TEST_URI: ${{ secrets.TAPSTATE_ATLAS_TEST_URI }}', 'TAPSTATE_ATLAS_TEST_URI: ""'),
    ('TAPSTATE_ATLAS_STANDARD_URI: ${{ secrets.TAPSTATE_ATLAS_STANDARD_URI }}', 'TAPSTATE_ATLAS_STANDARD_URI: ""'),
    ('prepare-test-inputs.py --output', 'true --output'),
    ('echo "TAPSTATE_TEST_CLOUD_RELEASE_DIR=', 'echo "UNUSED_CLOUD_RELEASE_DIR=')]
for before,after in mutations:
    mutated=workflow.replace(before,after)
    assert mutated!=workflow
    try: check(mutated)
    except (AssertionError,KeyError,ValueError): pass
    else: raise AssertionError('workflow mutation survived: '+before)
offline_settings = 'MAVEN_ARGS: -o --settings ${{ runner.temp }}/connector-maven/mirror-settings.xml'
moved_offline = workflow.replace(
    f'        env:\n          {offline_settings}\n        run: mvn', '        run: mvn', 1
).replace(
    '      - name: Restore verified Maven dependencies\n',
    f'      - name: Restore verified Maven dependencies\n        env:\n          {offline_settings}\n', 1
)
assert moved_offline != workflow
try:
    check(moved_offline)
except (AssertionError, ValueError):
    pass
else:
    raise AssertionError('moving offline mode away from the install survived')
atlas_env = '        env:\n          TAPSTATE_ATLAS_TEST_URI:'
moved_cap = workflow.replace(f'        env:\n{connector_cap_binding}\n', '', 1).replace(
    atlas_env, f'        env:\n{connector_cap_binding}\n          TAPSTATE_ATLAS_TEST_URI:', 1)
assert moved_cap != workflow
try:
    check(moved_cap)
except AssertionError:
    pass
else:
    raise AssertionError('Moving the connector cap away from the plan step survived')
# Exercise the same Bash steps Actions runs using an isolated producer substitute.
import shutil
import time

def producer_step(name):
    block = workflow.split(f'      - name: {name}\n', 1)[1].split('\n      - ', 1)[0]
    run = block.split('        run: ', 1)[1]
    return run[2:] if run.startswith('|\n') else run

start = producer_step('Start the upstream connector production budget')
copy_runner = producer_step('Preserve the budget runner across source checkouts')
resolve = producer_step('Resolve current snapshot artifacts')
build = producer_step('Build current connector jars on a miss')

# GitHub's implicit success gate must protect every consumer of the verified jars.
producer = workflow.split('\n  connector-jars:\n', 1)[1].split('\n  connector-witnesses:', 1)[0]
verified = producer.index('Verify exact connector jar evidence')
for target in ('actions/cache/save@v4', 'Record upstream connector inputs',
               'Verify selected input identities', 'actions/upload-artifact@v4'):
    assert producer.index(target) > verified
for step in producer.split('\n      - ')[1:]:
    if 'continue-on-error:' in step:
        assert any(f'id: {step_id}\n' in step for step_id in (
            'prior-producer', 'jars', 'producer-attestation', 'save-connector-generation', 'upload-producer-attestation'))
    assert not any(gate in step for gate in ('always()', 'failure()', 'cancelled()'))

producer_steps = {step.split('id: ', 1)[1].splitlines()[0]: step
                  for step in producer.split('\n      - ') if '\n        id: ' in step}
for step_id in ('producer-attestation', 'save-connector-generation', 'upload-producer-attestation'):
    assert 'continue-on-error: true' in producer_steps[step_id]
assert "steps.producer-attestation.outcome == 'success'" in producer_steps['save-connector-generation']
assert "steps.save-connector-generation.outcome == 'success'" in producer_steps['upload-producer-attestation']
assert 'steps.producer-attestation' not in producer.split('      - name: Record upstream connector inputs', 1)[1]
assert 'steps.upload-producer-attestation' not in producer

# The child may already have returned success after a slow spawn crossed the cutoff.
import importlib.util
import signal
import sys
from unittest.mock import Mock
spec = importlib.util.spec_from_file_location(
    'connector_deadline', root/'.github/scripts/connector-production-deadline.py')
deadline = importlib.util.module_from_spec(spec)
spec.loader.exec_module(deadline)
for child_exit, expected in ((0, 124), (47, 47)):
    child = Mock()
    order = []
    child.wait.side_effect = lambda: order.append('reap') or child_exit
    with patch.object(deadline.time, 'clock_gettime_ns', side_effect=(99, 101, 102)), \
         patch.object(deadline.signal, 'signal'), \
         patch.object(deadline.subprocess, 'Popen', return_value=child), \
         patch.object(deadline, 'observed_exit', return_value=child_exit), \
         patch.object(deadline.os, 'killpg', side_effect=lambda pid, sig: order.append(sig)), \
         patch.object(sys, 'argv', ['deadline', 'build', '100', 'fixture']):
        assert deadline.main() == expected
    assert order == [signal.SIGTERM, signal.SIGKILL, 'reap']

# Real nonzero exit leaves a TERM-ignoring descendant in the same group.
# It must not reach its marker, and the original producer exit code must survive.
with TemporaryDirectory() as tmp:
    marker = pathlib.Path(tmp) / 'survived'
    leader = '''
import pathlib, subprocess, sys, time
marker = pathlib.Path(sys.argv[1])
child = "import pathlib, signal, sys, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); p=pathlib.Path(sys.argv[1]); p.with_suffix('.ready').touch(); time.sleep(.7); p.touch()"
subprocess.Popen([sys.executable, '-c', child, str(marker)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
while not marker.with_suffix('.ready').exists():
    time.sleep(.005)
raise SystemExit(47)
'''
    command = [sys.executable, '-B', str(root/'.github/scripts/connector-production-deadline.py'),
               'key', 'job', sys.executable, '-c', leader, str(marker)]
    failed = subprocess.run(command, capture_output=True, timeout=8)
    assert failed.returncode == 47, failed.stderr
    assert marker.with_suffix('.ready').exists()
    time.sleep(.9)
    assert not marker.exists(), 'producer descendant survived the failed build'

with TemporaryDirectory() as tmp:
    work = pathlib.Path(tmp)
    scripts = work / '.github/scripts'
    scripts.mkdir(parents=True)
    (work / 'scripts').mkdir()
    deadline_helpers = ('connector-production-deadline.py', 'connector-production-deadline.sh')
    for filename in deadline_helpers + ('connector-cache-attestation.py', 'connector-cache-receipt.py'):
        shutil.copyfile(root / '.github/scripts' / filename, scripts / filename)
    (scripts / 'nightly-maven-releases.py').write_text('raise SystemExit(0)\n')
    fake_build = work / 'scripts/build-real-connectors.sh'
    fake_build.write_text('#!/bin/bash\n: > "$RUNNER_TEMP/started"\nif [[ "$BUILD_STATUS" == 143 ]]; then kill -TERM "$PPID"; fi\nsleep "$BUILD_DELAY"\nexit "$BUILD_STATUS"\n')
    fake_build.chmod(0o700)
    seal = scripts / 'connector-cache.sh'
    seal.write_text('#!/bin/bash\ntest "$1" = seal && test "$BUNDLE_FILES" -eq 7 && : > "$RUNNER_TEMP/sealed"\n')
    seal.chmod(0o700)
    env = dict(os.environ, RUNNER_TEMP=tmp, GITHUB_ENV=str(work / 'github-env'), CONNECTOR_MODULES='fixture')
    subprocess.run(['bash', '-eo', 'pipefail', '-c', start + '\n' + copy_runner], cwd=work, env=env, check=True)
    deadline_name, value = (work / 'github-env').read_text().strip().split('=')
    clock = lambda: time.clock_gettime_ns(time.CLOCK_MONOTONIC)
    assert deadline_name == 'CONNECTOR_PRODUCER_DEADLINE_NS'
    assert 2990 * 10**9 < int(value) - clock() <= 3000 * 10**9
    # Only the runner copy in RUNNER_TEMP survives checkout of a historical source.
    for filename in deadline_helpers:
        (scripts / filename).unlink()
    for seconds, delay, status, files, expected, started, sealed in (
        (10, 0, 0, 7, 0, True, True),
        (10, 0, 47, 7, 47, True, False),
        (10, 0, 143, 7, 143, True, False),
        (10, 0, 0, 6, 1, True, False),
        (2, 20, 0, 7, 124, True, False),
        (-1, 0, 0, 7, 124, False, False),
    ):
        run_env = dict(env, BUILD_DELAY=str(delay), BUILD_STATUS=str(status), BUNDLE_FILES=str(files))
        run_env[deadline_name] = str(clock() + seconds * 10**9)
        for name in ('started', 'sealed'):
            (work / name).unlink(missing_ok=True)
        result = subprocess.run(['bash', '-eo', 'pipefail', '-c', build],
                                cwd=work, env=run_env, capture_output=True, timeout=12)
        assert result.returncode == expected, result.stderr
        assert (work / 'started').exists() == started
        assert (work / 'sealed').exists() == sealed

    # Run the exact step scripts, with only the external producer commands substituted.
    output = work / 'step-output'
    resolve_file = work / 'resolve-step.sh'
    resolve_file.write_text(resolve)
    build_file = work / 'build-step.sh'
    build_file.write_text(build)
    bash = ['bash', '--noprofile', '--norc', '-eo', 'pipefail']
    env.update(GITHUB_OUTPUT=str(output), LC_ALL='C', BUILD_DELAY='0', BUILD_STATUS='0', BUNDLE_FILES='7',
               FIXTURE_KEY='real-connectors-v2-' + 'a' * 64)
    seal.write_text("""#!/bin/bash
case "$1" in
  prepare) exit 0 ;;
  seal) : > "$RUNNER_TEMP/sealed"; exit ;;
esac
case "$KEY_CASE" in
  exact) printf '%s\\n' "$FIXTURE_KEY" ;;
  empty) ;;
  missing-lf) printf '%s' "$FIXTURE_KEY" ;;
  extra-lf) printf '%s\\n\\n' "$FIXTURE_KEY" ;;
  crlf) printf '%s\\r\\n' "$FIXTURE_KEY" ;;
  nul) printf '%s\\000\\n' "$FIXTURE_KEY" ;;
  nul-after-lf) printf '%s\\n\\000' "$FIXTURE_KEY" ;;
  extra-line) printf '%s\\nextra\\n' "$FIXTURE_KEY" ;;
  failure) echo 'key fixture failed' >&2; exit 47 ;;
esac
""")
    failures = []
    for case, status, diagnostic in (
        ('exact', 0, ''), ('empty', 1, 'invalid cache key'),
        ('missing-lf', 1, 'invalid cache key'), ('extra-lf', 1, 'invalid cache key'),
        ('crlf', 1, 'invalid cache key'), ('nul', 1, 'invalid cache key'),
        ('nul-after-lf', 1, 'invalid cache key'),
        ('extra-line', 1, 'invalid cache key'), ('failure', 47, 'key fixture failed'),
    ):
        output.unlink(missing_ok=True)
        run_env = dict(env, KEY_CASE=case, **{deadline_name: str(clock() + 10**10)})
        result = subprocess.run(bash + [str(resolve_file)], cwd=work, env=run_env,
                                capture_output=True, text=True, timeout=12)
        expected = f'key={env["FIXTURE_KEY"]}\n' if status == 0 else None
        published = output.read_text() if output.exists() else None
        messages = result.stdout + result.stderr
        ok = (result.returncode == status and published == expected and diagnostic in messages
              and env['FIXTURE_KEY'] not in messages)
        print(f'connector key {case}: exit {result.returncode} output={published is not None} {"PASS" if ok else "FAIL"}')
        if not ok:
            failures.append(f'key {case}: {result.returncode}, output={published!r}, {messages.strip()!r}')

    for phase, entry, command in (('prepare', resolve_file, seal), ('build', build_file, fake_build)):
        original = command.read_bytes()
        for case, status, reason in (('missing', 127, 'No such file or directory'),
                                     ('non-executable', 126, 'Permission denied')):
            command.unlink(missing_ok=True)
            if case == 'non-executable':
                command.write_bytes(original)
                command.chmod(0o600)
            for name in ('started', 'sealed', 'step-output'):
                (work / name).unlink(missing_ok=True)
            run_env = dict(env, KEY_CASE='exact', **{deadline_name: str(clock() + 10**10)})
            result = subprocess.run(bash + [str(entry)], cwd=work, env=run_env,
                                    capture_output=True, text=True, timeout=12)
            messages = result.stdout + result.stderr
            diagnostic = f'Connector producer could not start during {phase}: {reason}.'
            ok = (result.returncode == status and diagnostic in messages
                  and 'Traceback' not in messages and str(work) not in messages
                  and not any((work / name).exists() for name in ('started', 'sealed', 'step-output')))
            print(f'connector start {phase}/{case}: exit {result.returncode} {"PASS" if ok else "FAIL"}')
            if not ok:
                failures.append(f'{phase}/{case}: {result.returncode}, {messages.strip()!r}')
        command.chmod(0o700)
    assert not failures, '\n'.join(failures)

# A runner signal may arrive while the operating system rejects the launch.
handlers = {}


def fail_spawn(*args, **kwargs):
    handlers[signal.SIGTERM](signal.SIGTERM, None)
    raise FileNotFoundError(2, 'No such file or directory')


with patch.object(deadline.signal, 'signal', side_effect=handlers.__setitem__), \
     patch.object(deadline.subprocess, 'Popen', side_effect=fail_spawn), \
     patch.object(deadline.os, 'killpg') as kill, \
     patch.object(sys, 'argv', ['deadline', 'key', 'job', 'fixture']):
    assert deadline.main() == 143
    kill.assert_not_called()


print(f'connector-workflow smoke: fixed check name, verified inputs, complete active admission and {len(mutations) + 11} mutations passed')
PY
bash "$here/connector-maven-inputs-smoke.sh"
python3 -B "$here/nightly-artifact-results-test.py"

python3 -B "$here/nightly-maven-releases-smoke.py"
python3 -B "$here/connector-maven-download-smoke.py"
