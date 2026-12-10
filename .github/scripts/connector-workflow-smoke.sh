#!/usr/bin/env bash
# Preserve the release check name and the complete connector artifact path.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
CONNECTOR_WORKFLOW_ROOT="$(cd "$here/../.." && pwd)"
export CONNECTOR_WORKFLOW_ROOT
python3 -B - <<'PY'
import os,pathlib,re
root=pathlib.Path(os.environ['CONNECTOR_WORKFLOW_ROOT'])
workflow=(root/'.github/workflows/real-connectors.yml').read_text()
workflow=workflow.replace('${NIGHTLY_LANE:+--nightly "$NIGHTLY_LANE"} ', '')
nightly=(root/'.github/workflows/nightly-test.yml').read_text()
release=(root/'.github/workflows/release.yml').read_text()
maven=(root/'.github/workflows/nightly-maven.yml').read_text()
prewarm=(root/'.github/workflows/nightly-maven-prewarm.yml').read_text()
reactor=(root/'.github/workflows/reactor-regression.yml').read_text()

def unscoped_artifacts(text):
    return (text.replace('${{ env.MAVEN_ARTIFACT_PREFIX }}', '')
                .replace('${{ env.NIGHTLY_ARTIFACT_PREFIX }}', '')
                .replace('${{ needs.plan.outputs.artifact-prefix }}', '')
                .replace('${{ needs.connector-plan.outputs.artifact-prefix }}', '')
                .replace('${{ needs.connector-jars.outputs.artifact-prefix }}', ''))

def check_artifact_names(text):
    names = re.findall(r'^          (?:name|pattern): (.*(?:connector-(?:maven-inputs|shard-plan|input-identity|jars|results-|failure-|aggregate)|reactor-regression-(?:plan|mongo-dummy|results-|failure-)).*)$', text, re.M)
    assert names
    for name in names:
        if 'connector-maven-inputs' in name:
            prefixes = ('${{ env.MAVEN_ARTIFACT_PREFIX }}',)
        elif 'results-*' in name:
            prefixes = ("${{ inputs.artifact-lane && format('{0}-*-', inputs.artifact-lane) || '' }}",)
        else:
            prefixes = ('${{ env.NIGHTLY_ARTIFACT_PREFIX }}', '${{ needs.plan.outputs.artifact-prefix }}',
                        '${{ needs.connector-plan.outputs.artifact-prefix }}',
                        '${{ needs.connector-jars.outputs.artifact-prefix }}')
        assert name.startswith(prefixes), name

for text in (maven, reactor, workflow):
    check_artifact_names(text)
try:
    check_artifact_names(workflow.replace("pattern: ${{ inputs.artifact-lane && format('{0}-*-', inputs.artifact-lane) || '' }}", 'pattern: '))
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

with TemporaryDirectory() as temporary:
    manifest = pathlib.Path(temporary)/'connector-inputs.json'

    def fallback_roots(contract, entity):
        manifest.write_text(json.dumps({'roots': [
            ['io.tapdata', 'tapdata-pdk-api', contract, 'jar', ''],
            ['io.tapdata', 'tapdata-api', entity, 'jar', ''],
        ]}))

    fallback_roots('2.8-SNAPSHOT', '2.0.9-SNAPSHOT')
    resolver.verify_fallback_inputs(manifest, '2.0.11', '2.0.11')
    for contract, entity, artifact in (
            ('2.0.12-SNAPSHOT', '2.0.11-SNAPSHOT', 'tapdata-pdk-api'),
            ('2.0.11-SNAPSHOT', '2.0.12-SNAPSHOT', 'tapdata-api'),
    ):
        fallback_roots(contract, entity)
        try:
            resolver.verify_fallback_inputs(manifest, '2.0.11', '2.0.11')
        except ValueError as error:
            assert f'require {artifact} 2.0.12-SNAPSHOT' in str(error)
        else:
            raise AssertionError(f'Newer connector {artifact} passed main fallback validation')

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

maven, reactor, workflow = map(unscoped_artifacts, (maven, reactor, workflow))

def check_shared_maven(maven, prewarm, nightly, reactor):
    assert "options: [resume, clean]" in prewarm and "default: resume" in prewarm
    assert "GITHUB_REF" in prewarm and "github.event.repository.default_branch" in prewarm
    assert "uses: ./.github/workflows/nightly-maven.yml" in prewarm and "uses: ./.github/workflows/nightly-maven.yml" in nightly
    assert "mode: ${{ inputs.mode }}" in prewarm and "mode: ${{ inputs.mode }}" not in nightly
    assert "needs: [source, maven-inputs]" in nightly and "needs: [prepare, maven-inputs]" in nightly
    assert "github.run_attempt != 1" in maven and "github.run_attempt == 1" in maven
    assert "if: inputs.mode != 'clean' &&" in maven
    assert "if: inputs.mode == 'resume'" in maven
    assert "nightly-reactor-v1-verified-" in maven and "nightly-reactor-v1-progress-" in maven
    assert "name: connector-maven-inputs" in maven and "name: connector-maven-inputs" in reactor
    assert maven.index("actions/cache/restore@v4") < maven.index("connector-maven-inputs.sh prepare")
    assert maven.index("connector-maven-inputs.sh prepare") < maven.index("actions/cache/save@v4")
    assert "if: steps.maven-inputs.outputs.refreshed == 'true'" in maven
    assert "&& inputs.mode != 'nightly' && steps.maven-inputs.outcome == 'failure'" in maven
    assert 'connector-maven-inputs.sh restore' in reactor and 'mvn -B -T 2 -o' in reactor
    assert 'MAVEN_ARGS="-o ' in reactor and 'cache: maven' not in reactor

def check(text):
    # Conventional top-level job blocks; comments cannot supply an executable gate.
    text='\n'.join(line.split('#',1)[0] for line in text.splitlines() if not line.lstrip().startswith('#'))
    starts=list(re.finditer(r'^  ([\w-]+):\s*$',text,re.M))
    jobs={m.group(1):text[m.end():starts[i+1].start() if i+1<len(starts) else len(text)] for i,m in enumerate(starts)}
    aggregate=jobs['real-connectors']; witness=jobs['connector-witnesses']; jars=jobs['connector-jars']; plan=jobs['connector-plan']
    assert 'needs: connector-plan' in jars
    jar_steps = re.split(r'^      - ', jars, flags=re.M)[1:]
    historical, = (step for step in jar_steps if step.startswith('name: Load connector branch resolver for a historical source'))
    assert "if: env.CONNECTOR_INPUT_MODE == 'upstream' && inputs.source-sha != github.workflow_sha" in historical
    assert 'ref: ${{ github.workflow_sha }}' in historical and 'sparse-checkout: /.github/scripts/connector-branch.py' in historical
    fallback, = (step for step in jar_steps if step.startswith('name: Validate main fallback connector dependencies'))
    assert "if: env.CONNECTOR_INPUT_MODE == 'upstream' && steps.connector-branch.outputs.branch == 'main'" in fallback
    assert '--fallback-inputs "$RUNNER_TEMP/connector-inputs.json"' in fallback
    assert jars.index('connector-cache.sh prepare') < jars.index('Validate main fallback connector dependencies') < jars.index('Build current connector jars on a miss')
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
    run, = (step for step in steps if 'connector-witnesses.sh run --input-mode' in step)
    for step, expected_args in (
        (install, '-o --settings ${{ runner.temp }}/connector-maven/mirror-settings.xml'),
        (run, '-o --settings ${{ runner.temp }}/connector-maven/mirror-settings.xml -Dapi.version=1.44 -Dtapstate.e2e.connectors-dir=${{ runner.temp }}/connectors '
              '-Dtapstate.dummy.jar=${{ runner.temp }}/cloud-test-release/connectors/dummy-connector.jar'),
    ):
        env, = re.findall(r'^        env:\n((?:^          [^\n]*\n)+)', step, re.M)
        assert re.findall(r'^          MAVEN_ARGS: (.+)$', env, re.M) == [expected_args]
    assert '-DskipTests install' in witness and '-Dmaven.repo.local="$RUNNER_TEMP/m2"' in witness
    assert 'connector-witnesses.sh run --input-mode' in witness and 'connector-witnesses.sh pack --input-mode' in witness
    assert '-Dapi.version=1.44 -Dtapstate.e2e.connectors-dir=' in witness
    assert ' -am ' not in witness
    assert 'restore-keys:' not in jars
    assert 'cache-dependency-path: |' in jars
    for dependency in ['**/pom.xml', '.github/scripts/connector-cache.sh', 'scripts/build-real-connectors.sh', '.github/maven-settings-connectors.xml']:
        assert re.search(r'^            ' + re.escape(dependency) + r'$', jars, re.M)
    assert jars.count('path: ${{ runner.temp }}/connector-m2/io/tapdata') == 2
    pdk_key="key: pdk-inputs-${{ runner.os }}-${{ steps.source.outputs.oss_sha }}-${{ steps.source.outputs.enterprise_sha }}-${{ hashFiles('.github/scripts/connector-cache.sh', 'scripts/build-real-connectors.sh', '.github/maven-settings-connectors.xml') }}"
    assert jars.count(pdk_key) == 2
    assert jars.index('id: pdk') < jars.index('connector-cache.sh prepare')
    assert jars.index('connector-cache.sh verify') < jars.index('name: Cache verified remote PDK dependencies')
    assert "if: env.CONNECTOR_INPUT_MODE == 'upstream' && (steps.pdk.outputs.cache-hit != 'true')" in jars
    assert 'connector-cache.sh prepare' in jars and 'connector-cache.sh seal' in jars and 'connector-cache.sh verify' in jars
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
for guarded in ("if: inputs.mode != 'clean' &&", "if: inputs.mode == 'resume'",
                "&& inputs.mode != 'nightly' && steps.maven-inputs.outcome == 'failure'",
                "if: steps.maven-inputs.outputs.refreshed == 'true'"):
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
    ("name: Load connector branch resolver for a historical source\n        if: env.CONNECTOR_INPUT_MODE == 'upstream' && inputs.source-sha != github.workflow_sha",
     "name: Load connector branch resolver for a historical source\n        if: env.CONNECTOR_INPUT_MODE == 'upstream'"),
    ('--fallback-inputs "$RUNNER_TEMP/connector-inputs.json"', '--unused-inputs "$RUNNER_TEMP/connector-inputs.json"'),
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
print(f'connector-workflow smoke: fixed check name, verified inputs, complete active admission and {len(mutations) + 9} mutations passed')
PY
bash "$here/connector-maven-inputs-smoke.sh"
python3 -B "$here/nightly-artifact-results-test.py"
