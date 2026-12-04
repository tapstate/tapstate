#!/usr/bin/env bash
# Preserve the release check name and the complete connector artifact path.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
CONNECTOR_WORKFLOW_ROOT="$(cd "$here/../.." && pwd)"
export CONNECTOR_WORKFLOW_ROOT
python3 - <<'PY'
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
assert reactor.count('name: ${{ needs.plan.outputs.artifact-prefix }}') == 3
assert workflow.count('name: ${{ needs.connector-plan.outputs.artifact-prefix }}') == 2
assert workflow.count('name: ${{ needs.connector-jars.outputs.artifact-prefix }}') == 2
assert '--family reactor-regression --attempt "$GITHUB_RUN_ATTEMPT"' in reactor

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
print(f'connector-workflow smoke: fixed check name, verified inputs, complete active admission and {len(mutations) + 1} mutations passed')
PY
bash "$here/connector-maven-inputs-smoke.sh"
python3 -B "$here/nightly-artifact-results-test.py"
