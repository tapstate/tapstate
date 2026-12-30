#!/usr/bin/env bash
# Exercise snapshot freshness, complete provenance, and cached jar admission without network access.
set -euo pipefail
python3 - "$(cd "$(dirname "$0")" && pwd)/connector-cache.sh" <<'PY'
import json, os, pathlib, subprocess, sys, tempfile
helper = pathlib.Path(sys.argv[1])
with tempfile.TemporaryDirectory() as temporary:
    root = pathlib.Path(temporary)
    checkout, enterprise, repo, jars, bin_dir = [root / name for name in ('checkout', 'enterprise', 'repository', 'jars', 'bin')]
    for directory in (checkout, enterprise, repo, jars, bin_dir): directory.mkdir()
    subprocess.run(['git', 'init', '-q', str(checkout)], check=True)
    (checkout / 'pom.xml').write_text('<project/>')
    subprocess.run(['git', '-C', str(checkout), 'add', '.'], check=True)
    subprocess.run(['git', '-C', str(checkout), '-c', 'user.name=Test', '-c', 'user.email=test@example.com', 'commit', '-qm', 'fixture'], check=True)
    subprocess.run(['git', 'init', '-q', str(enterprise)], check=True)
    (enterprise / 'pom.xml').write_text('<project/>')
    subprocess.run(['git', '-C', str(enterprise), 'add', '.'], check=True)
    subprocess.run(['git', '-C', str(enterprise), '-c', 'user.name=Test', '-c', 'user.email=test@example.com', 'commit', '-qm', 'enterprise fixture'], check=True)
    for module in ('mysql', 'mongodb', 'postgres', 'mongodb-atlas', 'aws-rds-mysql'):
        (checkout / 'connectors' / (module + '-connector')).mkdir(parents=True)
    for module in ('oracle', 'mssql'):
        (enterprise / 'connectors' / (module + '-connector')).mkdir(parents=True)
    mock = bin_dir / 'mvn'
    mock.write_text('''#!/usr/bin/env python3
import json, os, pathlib, sys, xml.etree.ElementTree as ET
args = sys.argv[1:]
assert '-U' in args, 'snapshot resolution must refresh metadata even with a warm repository'
if os.environ.get('METADATA_WARNING'): print('[WARNING] Could not transfer metadata; using local cache')
def value(prefix): return next(x[len(prefix):] for x in args if x.startswith(prefix))
repo = pathlib.Path(value('-Dmaven.repo.local='))
stamp = os.environ.get('SNAPSHOT_BUILD', '20260908.010203-1')
if any('effective-pom' in arg for arg in args):
    owner = pathlib.Path(args[args.index('-f') + 1]).parent.name
    (repo / f'{owner}-modules.json').write_text(json.dumps(args[args.index('-pl') + 1].split(',')))
    projects = ET.Element('projects')
    for module, version, kind in [('mysql', '2.0-SNAPSHOT', 'jar'), ('mongodb', '2.1-SNAPSHOT', 'jar'), ('postgres', '2.1-SNAPSHOT', 'test-jar')]:
        project = ET.SubElement(projects, 'project')
        for field, text in [('groupId', 'io.tapdata'), ('artifactId', module + '-connector'), ('version', '1.0-SNAPSHOT')]: ET.SubElement(project, field).text = text
        dependency = ET.SubElement(ET.SubElement(project, 'dependencies'), 'dependency')
        for field, text in [('groupId', 'io.tapdata'), ('artifactId', 'tapdata-pdk-api'), ('version', version), ('type', kind)]: ET.SubElement(dependency, field).text = text
    project = ET.SubElement(projects, 'project')
    for field, text in [('groupId', 'io.tapdata'), ('artifactId', 'sql-core'), ('version', '1.0-SNAPSHOT')]: ET.SubElement(project, field).text = text
    dependency = ET.SubElement(ET.SubElement(projects.find('project'), 'dependencies'), 'dependency')
    for field, text in [('groupId', 'io.tapdata'), ('artifactId', 'sql-core'), ('version', '1.0-SNAPSHOT')]: ET.SubElement(dependency, field).text = text
    managed = ET.SubElement(ET.SubElement(ET.SubElement(project, 'dependencyManagement'), 'dependencies'), 'dependency')
    for field, text in [('groupId', 'io.tapdata'), ('artifactId', 'tapdata-pdk-api'), ('version', '2.2-SNAPSHOT')]: ET.SubElement(managed, field).text = text
    unused = ET.SubElement(project.find('./dependencyManagement/dependencies'), 'dependency')
    for field, text in [('groupId', 'io.tapdata'), ('artifactId', 'unused-unpublished'), ('version', '9.0-SNAPSHOT')]: ET.SubElement(unused, field).text = text
    ET.ElementTree(projects).write(value('-Doutput='))
else:
    resolver = ET.parse(args[args.index('-f') + 1]).getroot()
    invocations = []
    def resolve(group, artifact, version, extension='jar', classifier=''):
        if artifact == os.environ.get('OMIT_COMPONENT'): return
        directory = repo / group.replace('.', '/') / artifact / version
        directory.mkdir(parents=True, exist_ok=True)
        resolved = version[:-9] + '-' + stamp
        records = ''
        # Metadata describes all published variants; only the requested variant and its POM
        # become local aliases. This catches lost classifiers independently of the helper.
        for ext, label in [('pom', ''), ('jar', ''), ('jar', 'tests')]:
            records += f'<snapshotVersion><extension>{ext}</extension><classifier>{label}</classifier><value>{resolved}</value></snapshotVersion>'
        for ext, label in {('pom', ''), (extension, classifier)}:
            suffix = ('-' + label if label else '') + '.' + ext
            content = f'{artifact}-{resolved}{suffix}'.encode()
            (directory / f'{artifact}-{version}{suffix}').write_bytes(content)
            (directory / f'{artifact}-{resolved}{suffix}').write_bytes(content)
        (directory / 'maven-metadata-fixture.xml').write_text(f'<metadata><groupId>{group}</groupId><artifactId>{artifact}</artifactId><version>{version}</version><versioning><snapshotVersions>{records}</snapshotVersions></versioning></metadata>')
    for execution in resolver.findall('./build/plugins/plugin/executions/execution'):
        assert execution.findtext('goals/goal') == 'get'
        coordinate = execution.findtext('configuration/artifact')
        parts = coordinate.split(':')
        assert len(parts) in (4, 5), coordinate
        group, artifact, version, kind = parts[:4]
        classifier = parts[4] if len(parts) == 5 else ''
        transitive = execution.findtext('configuration/transitive') == 'true'
        invocations.append([group, artifact, version, kind, classifier, transitive])
        resolve(group, artifact, version, kind, classifier)
        if transitive:
            # The API's external dependency is not directly declared by a connector.
            resolve('io.tapdata', 'pdk-error-code', '2.0-SNAPSHOT')
    (repo / 'resolution-invocations.json').write_text(json.dumps(invocations))
''')
    mock.chmod(0o755)
    env = dict(os.environ, PATH=f'{bin_dir}:{os.environ["PATH"]}')
    manifest = root / 'probe.json'
    def call(*args, ok=True, extra=None):
        result = subprocess.run([str(helper), *map(str, args)], env=dict(env, **(extra or {})), capture_output=True, text=True)
        if (result.returncode == 0) != ok: raise AssertionError(f'{args}: {result.stdout}\n{result.stderr}')
        return result.stdout.strip()
    witness_modules = 'mysql=connectors/mysql-connector,mongodb=connectors/mongodb-connector,postgres=connectors/postgres-connector,oracle=connectors/oracle-connector,sqlserver=connectors/mssql-connector,mongodb-atlas=connectors/mongodb-atlas-connector,aws-rds-mysql=connectors/aws-rds-mysql-connector'
    def prepare(output=manifest, modules=witness_modules, **extra):
        selection = [] if modules is None else ['--modules', modules]
        call('prepare', '--checkout', checkout, '--checkout', enterprise, '--repo-local', repo, '--output', output, *selection, extra=extra)
        return call('key', '--manifest', output)
    default_probe = root / 'default.json'
    default_key = prepare(default_probe, modules=None)
    default_evidence = json.loads(default_probe.read_text())
    assert {entry.split('=')[0] for entry in default_evidence['modules'].split(',')} == {'mysql', 'mongodb', 'postgres', 'oracle', 'sqlserver'}, 'default cache selection changed the verified support promise'
    default_selected = set(json.loads((repo / 'checkout-modules.json').read_text())) | set(json.loads((repo / 'enterprise-modules.json').read_text()))
    assert not {'connectors/mongodb-atlas-connector', 'connectors/aws-rds-mysql-connector'} & default_selected, 'managed variants leaked into default snapshot selection'
    for invalid in ('', 'mysql', 'mysql=../outside', 'mysql=connectors/mysql-connector,', 'mysql=connectors/mysql-connector,mysql=connectors/other', 'mysql=connectors/mysql-connector,other=connectors/mysql-connector'):
        call('prepare', '--checkout', checkout, '--checkout', enterprise, '--repo-local', repo, '--output', manifest, '--modules', invalid, ok=False)
    first = prepare()
    assert first != default_key, 'explicit managed variants did not invalidate the default cache key'
    expected_roots = [
        ['io.tapdata', 'tapdata-pdk-api', '2.0-SNAPSHOT', 'jar', ''],
        ['io.tapdata', 'tapdata-pdk-api', '2.1-SNAPSHOT', 'jar', ''],
        ['io.tapdata', 'tapdata-pdk-api', '2.1-SNAPSHOT', 'jar', 'tests'],
        ['io.tapdata', 'tapdata-pdk-api', '2.2-SNAPSHOT', 'jar', ''],
    ]
    evidence = json.loads(manifest.read_text())
    selected = set(json.loads((repo / 'checkout-modules.json').read_text())) | set(json.loads((repo / 'enterprise-modules.json').read_text()))
    assert {'connectors/mongodb-atlas-connector', 'connectors/aws-rds-mysql-connector'} <= selected, 'selected managed connector reactors missing from snapshot resolution'
    assert evidence['roots'] == expected_roots, 'effective POM root versions or classifiers lost'
    assert json.loads((repo / 'resolution-invocations.json').read_text()) == [entry + [True] for entry in expected_roots], 'resolver omitted roots, versions, classifiers, or transitive closure'
    expected_aliases = {
        'io/tapdata/tapdata-pdk-api/2.0-SNAPSHOT/tapdata-pdk-api-2.0-SNAPSHOT.jar',
        'io/tapdata/tapdata-pdk-api/2.0-SNAPSHOT/tapdata-pdk-api-2.0-SNAPSHOT.pom',
        'io/tapdata/tapdata-pdk-api/2.1-SNAPSHOT/tapdata-pdk-api-2.1-SNAPSHOT.jar',
        'io/tapdata/tapdata-pdk-api/2.1-SNAPSHOT/tapdata-pdk-api-2.1-SNAPSHOT-tests.jar',
        'io/tapdata/tapdata-pdk-api/2.1-SNAPSHOT/tapdata-pdk-api-2.1-SNAPSHOT.pom',
        'io/tapdata/tapdata-pdk-api/2.2-SNAPSHOT/tapdata-pdk-api-2.2-SNAPSHOT.jar',
        'io/tapdata/tapdata-pdk-api/2.2-SNAPSHOT/tapdata-pdk-api-2.2-SNAPSHOT.pom',
        'io/tapdata/pdk-error-code/2.0-SNAPSHOT/pdk-error-code-2.0-SNAPSHOT.jar',
        'io/tapdata/pdk-error-code/2.0-SNAPSHOT/pdk-error-code-2.0-SNAPSHOT.pom',
    }
    assert set(evidence['snapshots']) == expected_aliases, 'resolved snapshot closure differs from fixture dependency graph'
    assert first == prepare(), 'unchanged snapshots changed key'
    assert set(evidence['source_sha']) == {'oss', 'enterprise'}
    changed_source = dict(evidence, source_sha=dict(evidence['source_sha'], oss='f' * 40))
    assert changed_source['source_sha'] != evidence['source_sha']
    source_probe = root / 'source-changed.json'
    source_probe.write_text(json.dumps(changed_source))
    assert first != call('key', '--manifest', source_probe), 'changed connector source did not invalidate key'
    changed_enterprise = dict(evidence, source_sha=dict(evidence['source_sha'], enterprise='e' * 40))
    source_probe.write_text(json.dumps(changed_enterprise))
    assert first != call('key', '--manifest', source_probe), 'changed enterprise source did not invalidate key'
    (enterprise / 'pom.xml').write_text('<project>next</project>')
    subprocess.run(['git', '-C', str(enterprise), '-c', 'user.name=Test', '-c', 'user.email=test@example.com', 'commit', '-qam', 'next enterprise revision'], check=True)
    assert first != prepare(root / 'enterprise-next.json'), 'enterprise checkout revision did not invalidate key'
    subprocess.run(['git', '-C', str(enterprise), 'reset', '--hard', 'HEAD~1'], check=True, capture_output=True)
    second = prepare(root / 'new.json', SNAPSHOT_BUILD='20260909.010203-2')
    assert first != second, 'republished PDK did not invalidate key'
    prepare()
    call('prepare', '--checkout', checkout, '--checkout', enterprise, '--repo-local', repo, '--output', manifest, extra={'METADATA_WARNING':'1'}, ok=False)
    for name in ('mysql', 'mongodb', 'postgres', 'oracle', 'sqlserver', 'mongodb-atlas', 'aws-rds-mysql'): (jars / f'{name}-connector-v1.jar').write_bytes(b'connector')
    # Locally installed prerequisites have no remote timestamp metadata; their source
    # revisions bind them instead. They must not poison the remote snapshot stamp.
    local = repo / 'io/tapdata/sql-core/1.0-SNAPSHOT'
    local.mkdir(parents=True)
    (local / 'sql-core-1.0-SNAPSHOT.jar').write_bytes(b'local build')
    call('seal', '--checkout', checkout, '--checkout', enterprise, '--manifest', manifest, '--repo-local', repo, '--jars', jars)
    call('verify', '--manifest', manifest, '--jars', jars)

    # Execute the real workflow step against the seven sealed fixture jars.
    from shlex import quote
    from shutil import copytree
    from textwrap import dedent

    workspace = helper.parents[2]
    workflow = (workspace / '.github/workflows/maven-dependency-cache.yml').read_text()
    status_job = workflow.split('\n  prewarm-cache-status:', 1)[1].split('\n  assemble:', 1)[0]
    verify_step = status_job.split('      - name: Verify the exact prewarm cache contents\n', 1)[1]
    verify = dedent(verify_step.split('        run: |\n', 1)[1])
    runner = root / 'readback'
    restored = runner / 'connectors'
    producer_step = workflow.split('      - name: Open the bounded prewarm cache check\n', 1)[1]
    producer = dedent(producer_step.split('        run: |\n', 1)[1].split('      - name:', 1)[0])
    producer_runner = root / 'producer'
    producer_runner.mkdir()
    producer_jars = producer_runner / 'connectors'
    copytree(jars, producer_jars)
    for path in producer_jars.glob('*.jar'):
        path.rename(path.with_name(f'{path.stem}-202612291731.jar'))
    call('seal', '--checkout', checkout, '--checkout', enterprise, '--manifest', manifest,
         '--repo-local', repo, '--jars', producer_jars)
    copytree(producer_jars, restored)
    stamp = restored / 'connector-cache-manifest.json'
    good = json.loads(stamp.read_text())
    (producer_runner / 'connector-inputs.json').write_bytes(manifest.read_bytes())
    producer_output = producer_runner / 'output'
    subprocess.run(['bash', '--noprofile', '--norc', '-eo', 'pipefail', '-c', producer],
                   cwd=workspace, check=True,
                   env=dict(env, RUNNER_TEMP=str(producer_runner), GITHUB_OUTPUT=str(producer_output),
                            GITHUB_RUN_ATTEMPT='1', PREWARM_CACHE_START_BY_NS=str(2**63 - 1)))
    producer_fields = dict(line.split('=', 1) for line in producer_output.read_text().splitlines())
    assert producer_fields['key'] == first and producer_fields['available'] == 'true'
    receipt = producer_fields['receipt']
    assert receipt.startswith('1:')
    untrusted = 'UNTRUSTED_CACHE_INPUT'
    failures = []

    def readback(case, message, *, key=first, hit='true', status=1, checkout=workspace, verified_hashes=False):
        result = subprocess.run(['bash', '--noprofile', '--norc', '-eo', 'pipefail', '-c', verify],
                                cwd=checkout, env=dict(env, RUNNER_TEMP=str(runner), KEY=key, HIT=hit,
                                                       PRODUCER_RECEIPT=receipt),
                                capture_output=True, text=True, timeout=10)
        output = result.stdout + result.stderr
        ok = (result.returncode == status and message in output
              and all(banned not in output for banned in (untrusted, 'Traceback', str(runner)))
              and (status == 0 or ('jar hashes verified' in output) == verified_hashes)
              and ('match the current producer receipt' in output) == (status == 0))
        print(f'prewarm readback {case}: exit {result.returncode} {"PASS" if ok else "FAIL"}')
        if not ok:
            failures.append(f'{case}: expected exit {status} and {message!r}, got {output.strip()!r}')

    def write_stamp(data):
        stamp.write_text(json.dumps(data), encoding='utf-8')

    readback('exact-seven', 'connector cache provenance and jar hashes verified', status=0)
    # A repeated build can change staging timestamps without changing the seven JARs.
    for path in restored.glob('*.jar'):
        path.rename(path.with_name(path.name.replace('-202612291731.jar', '-202612301731.jar')))
    call('seal', '--checkout', checkout, '--checkout', enterprise, '--manifest', manifest,
         '--repo-local', repo, '--jars', restored)
    readback('repeated-prewarm', 'connector cache provenance and jar hashes verified', status=0)
    changed = restored / 'mysql-connector-v1-202612301731.jar'
    changed.write_bytes(b'different connector bytes')
    call('seal', '--checkout', checkout, '--checkout', enterprise, '--manifest', manifest,
         '--repo-local', repo, '--jars', restored)
    readback('repeated-prewarm-other-bytes', 'Restored prewarm connector contents do not match the verified producer receipt.',
             verified_hashes=True)
    changed.write_bytes(b'connector')
    changed.rename(changed.with_name('mysql-connector-v2-202612301731.jar'))
    call('seal', '--checkout', checkout, '--checkout', enterprise, '--manifest', manifest,
         '--repo-local', repo, '--jars', restored)
    readback('repeated-prewarm-other-version', 'Restored prewarm connector contents do not match the verified producer receipt.',
             verified_hashes=True)
    (restored / 'mysql-connector-v2-202612301731.jar').rename(changed)
    for path in restored.glob('*.jar'):
        path.rename(path.with_name(path.name.replace('-202612301731.jar', '-202612291731.jar')))
    (restored / 'mysql-connector-v1-202612291731.jar').write_bytes(b'connector')
    stamp.write_bytes((producer_jars / stamp.name).read_bytes())
    failed_digest = bin_dir / 'python3'
    failed_digest.write_text(
        '#!/bin/bash\n'
        'if [[ "$*" == *connector-cache-receipt.py* ]]; then\n'
        f'  echo "{untrusted}" >&2\n  exit 47\n'
        f'fi\nexec {quote(sys.executable)} "$@"\n'
    )
    failed_digest.chmod(0o700)
    readback('fingerprint-command-error', 'Could not fingerprint the restored prewarm connector record.',
             verified_hashes=True)
    failed_digest.unlink()
    readback('not-exact', 'Prewarm connector cache did not restore an exact hit.', hit='false')
    readback('different-producer-key', '::error::Restored prewarm connector contents do not match the verified producer key.',
             key='real-connectors-v2-' + 'f' * 64)
    stamp.unlink()
    readback('missing-record', 'restored connector cache record is missing')
    stamp.mkdir()
    readback('record-read-error', 'could not read restored connector cache record')
    stamp.rmdir()
    for case, contents in (
        ('empty-json', b''), ('non-json', untrusted.encode()), ('invalid-utf8', b'\xff'),
        ('deep-invalid-json', b'[' * 2000 + b']' * 1999),
    ):
        stamp.write_bytes(contents)
        readback(case, 'restored connector cache record is not valid JSON')
    for case, value in (('null-record', None), ('list-record', []), ('string-record', untrusted)):
        write_stamp(value)
        readback(case, 'restored connector cache record must be an object')
    write_stamp({key: value for key, value in good.items() if key != 'provenance'})
    readback('missing-provenance', 'restored connector cache record is missing provenance')
    for case, value in (('null-provenance', None), ('list-provenance', []), ('string-provenance', untrusted)):
        write_stamp(dict(good, provenance=value))
        readback(case, 'restored connector cache provenance must be an object')
    for case, value, message in (
        ('empty-provenance', {}, 'incomplete connector cache manifest'),
        ('unsupported-schema', dict(evidence, schema=1), 'incomplete connector cache manifest'),
        ('bad-snapshots', dict(evidence, snapshots=untrusted), 'incomplete connector cache manifest'),
        ('bad-roots', dict(evidence, roots=untrusted), 'incomplete connector cache manifest'),
        ('bad-inputs', dict(evidence, inputs=untrusted), 'incomplete connector cache manifest'),
        ('empty-source', dict(evidence, source_sha={}), 'incomplete connector cache manifest'),
        ('bad-source', dict(evidence, source_sha=[untrusted]), 'connector cache manifest needs OSS and enterprise revisions'),
        ('bad-source-value', dict(evidence, source_sha={'oss': [], 'enterprise': 'a' * 40}), 'connector cache manifest needs OSS and enterprise revisions'),
        ('bad-modules', dict(evidence, modules=untrusted), 'invalid connector module entry'),
    ):
        write_stamp(dict(good, provenance=value))
        readback(case, message)
    for field in ('key', 'jars'):
        write_stamp(dict(good, **{field: untrusted}))
        readback('invalid-stamped-' + field, 'cached connector jars do not match the requested provenance and file hashes')
    write_stamp(good)
    jar = restored / 'mysql-connector-v1-202612291731.jar'
    jar.write_bytes(b'changed')
    readback('corrupt-jar', 'cached connector jars do not match the requested provenance and file hashes')
    call('seal', '--checkout', checkout, '--checkout', enterprise, '--manifest', manifest,
         '--repo-local', repo, '--jars', restored)
    readback('different-sealed-record', 'Restored prewarm connector contents do not match the verified producer receipt.',
             verified_hashes=True)
    write_stamp(good)
    jar.unlink()
    readback('missing-jar', 'expected exactly one shaded mysql connector jar')
    jar.mkdir()
    (jar / 'fixture').touch()
    readback('jar-read-error', 'could not read restored connector JARs')
    (jar / 'fixture').unlink()
    jar.rmdir()
    jar.write_bytes(b'connector')

    failed_checkout = root / 'failed-verifier'
    failed_script = failed_checkout / '.github/scripts/connector-cache.sh'
    failed_script.parent.mkdir(parents=True)
    failed_script.write_text('#!/bin/bash\necho "fixture verifier failed" >&2\nexit 47\n')
    failed_script.chmod(0o700)
    readback('verification-command-error', 'fixture verifier failed', status=47, checkout=failed_checkout)
    assert not failures, '\n'.join(failures)
    assert not (runner / 'connector-inputs.json').exists(), 'readback wrote a derived manifest'
    call('seal', '--checkout', checkout, '--checkout', enterprise, '--manifest', default_probe, '--repo-local', repo, '--jars', jars, ok=False)
    for name in ('mongodb-atlas', 'aws-rds-mysql'):
        (jars / f'{name}-connector-v1.jar').unlink()
    call('seal', '--checkout', checkout, '--checkout', enterprise, '--manifest', default_probe, '--repo-local', repo, '--jars', jars)
    call('verify', '--manifest', default_probe, '--jars', jars)
    call('verify', '--manifest', manifest, '--jars', jars, ok=False)
    for name in ('mongodb-atlas', 'aws-rds-mysql'):
        (jars / f'{name}-connector-v1.jar').write_bytes(b'connector')
    call('verify', '--manifest', default_probe, '--jars', jars, ok=False)
    call('seal', '--checkout', checkout, '--checkout', enterprise, '--manifest', manifest, '--repo-local', repo, '--jars', jars)
    malformed_probe = root / 'malformed.json'
    malformed_probe.write_text(json.dumps(dict(evidence, modules='mysql=../outside')))
    call('key', '--manifest', malformed_probe, ok=False)
    call('verify', '--manifest', malformed_probe, '--jars', jars, ok=False)
    for name in ('mongodb-atlas', 'aws-rds-mysql'):
        managed_jar = jars / f'{name}-connector-v1.jar'
        managed_jar.unlink()
        call('verify', '--manifest', manifest, '--jars', jars, ok=False)
        managed_jar.write_bytes(b'connector')
    call('verify', '--manifest', manifest, '--jars', jars)
    # A different probe must never accept an older restored cache.
    call('verify', '--manifest', root / 'new.json', '--jars', jars, ok=False)
    extra_jar = jars / 'unexpected.jar'
    extra_jar.write_bytes(b'extra')
    call('verify', '--manifest', manifest, '--jars', jars, ok=False)
    extra_jar.unlink()
    (enterprise / 'pom.xml').write_text('<project>changed</project>')
    call('seal', '--checkout', checkout, '--checkout', enterprise, '--manifest', manifest, '--repo-local', repo, '--jars', jars, ok=False)
    (enterprise / 'pom.xml').write_text('<project/>')
    (checkout / 'pom.xml').write_text('<project>changed</project>')
    call('seal', '--checkout', checkout, '--checkout', enterprise, '--manifest', manifest, '--repo-local', repo, '--jars', jars, ok=False)
    (checkout / 'pom.xml').write_text('<project/>')
    jar = jars / 'mysql-connector-v1.jar'
    jar.write_bytes(b'changed')
    call('verify', '--manifest', manifest, '--jars', jars, ok=False)
    jar.write_bytes(b'connector')
    metadata = repo / 'io/tapdata/pdk-error-code/2.0-SNAPSHOT/maven-metadata-fixture.xml'
    saved = metadata.read_text()
    metadata.unlink()
    call('seal', '--checkout', checkout, '--checkout', enterprise, '--manifest', manifest, '--repo-local', repo, '--jars', jars, ok=False)
    metadata.write_text(saved.replace('2.0-20260908.010203-1', '2.0-SNAPSHOT'))
    call('seal', '--checkout', checkout, '--checkout', enterprise, '--manifest', manifest, '--repo-local', repo, '--jars', jars, ok=False)
    metadata.write_text(saved)
    alias = repo / 'io/tapdata/pdk-error-code/2.0-SNAPSHOT/pdk-error-code-2.0-SNAPSHOT.jar'
    alias.write_bytes(b'locally installed stale artifact')
    call('seal', '--checkout', checkout, '--checkout', enterprise, '--manifest', manifest, '--repo-local', repo, '--jars', jars, ok=False)
    prepare()
    import shutil
    shutil.rmtree(repo / 'io/tapdata/pdk-error-code')
    call('seal', '--checkout', checkout, '--checkout', enterprise, '--manifest', manifest, '--repo-local', repo, '--jars', jars, ok=False)
    # A direct PDK component cannot disappear from the effective reactor selection.
    shutil.rmtree(repo / 'io/tapdata/tapdata-pdk-api')
    call('prepare', '--checkout', checkout, '--checkout', enterprise, '--repo-local', repo, '--output', manifest, extra={'OMIT_COMPONENT':'tapdata-pdk-api'}, ok=False)
    print('connector cache smoke: default/explicit selection, freshness, jar integrity, missing metadata/component, and build drift passed')
PY
