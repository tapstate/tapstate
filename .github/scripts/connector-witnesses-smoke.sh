#!/usr/bin/env bash
# Source selection, stable execution identities, and raw shard evidence fail closed.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
export WITNESS_GATE="$here/connector-witnesses.sh"
python3 - <<'PY'
import copy, hashlib, json, os, pathlib, runpy, shutil, subprocess, tempfile
from collections import Counter
import xml.etree.ElementTree as ET
with tempfile.TemporaryDirectory() as tmp:
    root=pathlib.Path(tmp); artifacts=root/'artifacts'
    def put(path,text):
        p=root/path; p.parent.mkdir(parents=True,exist_ok=True); p.write_text(text)
    put('pom.xml','<project><modules><module>e2e</module></modules></project>')
    put('e2e/pom.xml','<project><build><plugins><plugin><artifactId>maven-failsafe-plugin</artifactId><executions><execution><goals><goal>integration-test</goal></goals></execution></executions></plugin></plugins></build></project>')
    names=['PublishedExamplesIT','RealMysqlToMongoFreshIT','NestFreshIT','DataBrowserFreshIT','WatchFreshIT','AnObjectIdReadsBackTheSameThroughBothFacesIT','SinkValueRoundTripIT','RealTargetPreparationIT','EnterpriseTargetPreparationIT']
    for name in names+['UnrelatedIT']:
        put('e2e/src/test/java/sample/'+name+'.java','package sample; class '+name+' {}')
    deferred=['io.tapstate.e2e.RealAtlasSourceHttpIT','io.tapstate.e2e.RealAtlasToAtlasPipelineIT']
    for name,variable in [('RealAtlasSourceHttpIT','TAPSTATE_ATLAS_STANDARD_URI'),('RealAtlasToAtlasPipelineIT','TAPSTATE_ATLAS_TEST_URI')]:
        put('e2e/src/test/java/io/tapstate/e2e/'+name+'.java', 'package io.tapstate.e2e; class '+name+' { void run() { RealConnectorGate.require("mongodb-atlas"); String url="https://example.test"; System.getenv("'+variable+'"); } }')
    policy={'schema':1,'issue':'https://github.com/tapstate/tapstate/issues/702',
            'reason':'Controlled external Atlas fixtures are not ready.', 'classes':deferred}
    put('.github/connector-witness-deferrals.json',json.dumps(policy))
    for n in range(12): put(f'e2e/examples/sample{n}/case.e2e.yml','fixture')
    put('e2e/witness-manifest.txt',''.join(f'sample{n} on {tier}\n' for n in range(12) for tier in ['IN_PROCESS','REAL_PROCESS']))
    def call(command,*extra,ok=True):
        result=subprocess.run([os.environ['WITNESS_GATE'],command,'--root',tmp,*map(str,extra)],capture_output=True,text=True)
        assert (result.returncode==0)==ok,result.stdout+result.stderr
        return result
    put('durations.json',json.dumps({'sample.PublishedExamplesIT':10000, 'sample.PublishedExamplesIT#examples/sample0/case.e2e.yml':100}))
    call('plan','--durations',root/'durations.json','--output',root/'plan.json')
    plan=json.loads((root/'plan.json').read_text()); assert len(plan['shards'])==10
    put('bin/mvn','#!/bin/sh\nexit 0\n'); (root/'bin/mvn').chmod(0o755)
    os.environ['PATH']=str(root/'bin')+':'+os.environ['PATH']
    assert {t['class'] for t in plan['expected']}=={'sample.'+n for n in names}, 'deferred external Atlas witnesses must be absent from the active cohort'
    assert plan['connector_deferrals']['classes']==deferred and plan['requires_atlas_fixtures'] is False
    assert len(plan['expected'])==20
    policy_path=root/'.github/connector-witness-deferrals.json'
    for change in [dict(policy,classes=deferred+deferred[:1]),dict(policy,classes=['sample.UnknownIT']),
                   dict(policy,classes=['sample.WatchFreshIT']),dict(policy,issue=''),dict(policy,reason=''),
                   dict(policy,schema=2),dict(policy,issue='https://github.com/tapstate/tapstate/issues/999')]:
        policy_path.write_text(json.dumps(change)); call('plan','--output',root/'invalid.json',ok=False)
    extra='io.tapstate.e2e.AddedAtlasFixtureIT'
    put('e2e/src/test/java/io/tapstate/e2e/AddedAtlasFixtureIT.java',
        'package io.tapstate.e2e; class AddedAtlasFixtureIT { void run() { RealConnectorGate.require("mongodb-atlas"); System.getenv("TAPSTATE_ATLAS_TEST_URI"); } }')
    policy_path.write_text(json.dumps(dict(policy,classes=sorted(deferred+[extra]))))
    call('plan','--output',root/'invalid.json',ok=False)
    (root/'e2e/src/test/java/io/tapstate/e2e/AddedAtlasFixtureIT.java').unlink()
    policy_path.write_text(json.dumps(policy))
    source=root/'e2e/src/test/java/io/tapstate/e2e/RealAtlasSourceHttpIT.java'
    saved=source.read_text()
    for expression in ['/* System.getenv("TAPSTATE_ATLAS_STANDARD_URI"); */',
                       '// System.getenv("TAPSTATE_ATLAS_STANDARD_URI");\n',
                       'String fixture="""\nSystem.getenv("TAPSTATE_ATLAS_STANDARD_URI");\n""";']:
        source.write_text('package io.tapstate.e2e; class RealAtlasSourceHttpIT { void run() { RealConnectorGate.require("mongodb-atlas"); '+expression+' } }')
        call('plan','--output',root/'invalid.json',ok=False)
    source.write_text(saved)
    policy_path.write_text(json.dumps(dict(policy,classes=[])))
    call('plan','--output',root/'restored-atlas.json')
    restored=json.loads((root/'restored-atlas.json').read_text())
    assert restored['requires_atlas_fixtures'] is True and len(restored['expected'])==22
    policy_path.write_text(json.dumps(policy))
    assert plan['shards'][0]['estimated_seconds']==100 and len(plan['shards'][0]['tests'])==1
    assert all(s['estimated_seconds']==len(s['tests']) for s in plan['shards'][1:])
    expected=Counter(t['example']+' on '+tier for t in plan['expected'] if 'example' in t for tier in ['IN_PROCESS','REAL_PROCESS'])
    sweep=[s['id'] for s in plan['shards'] if any('example' in t for t in s['tests'])]
    assert len(sweep)>1
    def pack(shard,ok=True): call('pack','--plan',root/'plan.json','--shard',shard['id'],'--output',artifacts/shard['id'],ok=ok)
    for shard in plan['shards']:
        shutil.rmtree(root/'e2e/target',ignore_errors=True)
        call('run','--plan',root/'plan.json','--shard',shard['id'],'--repo-local',root/'m2')
        suites={}; ledger=[]
        for test in shard['tests']:
            name=test['class']; put('e2e/target/test-classes/'+name.replace('.','/')+'.class','bytecode')
            suite=suites.setdefault(name,ET.Element('testsuite',name=name,failures='0',errors='0',skipped='0',time='1'))
            for tier in (['IN_PROCESS','REAL_PROCESS'] if 'example' in test else [None]):
                case=ET.SubElement(suite,'testcase',classname=name,name='run[1]',time='1')
                if tier:
                    identity=test['example']+' on '+tier; ledger.append(identity)
                    ET.SubElement(case,'system-out').text='tapstate.published-case='+identity+'\n'
        for name,suite in suites.items():
            suite.set('tests',str(len(suite.findall('testcase')))); put('e2e/target/failsafe-reports/TEST-'+name+'.xml',ET.tostring(suite,encoding='unicode'))
        if ledger:
            put('e2e/target/witness-ledgers/123.txt','\n'.join(ledger)+'\n')
            # Another JVM must not replace or hide a previous sweep's file.
            put('e2e/target/witness-ledgers/456.txt','\n'.join(ledger)+'\n'); pack(shard,False)
            (root/'e2e/target/witness-ledgers/456.txt').unlink()
            ledger_path=root/'e2e/target/witness-ledgers/123.txt'; saved_ledger=ledger_path.read_text()
            ledger_path.write_text(saved_ledger+ledger[0]+'\n'); pack(shard,False); ledger_path.write_text(saved_ledger)
            report=root/'e2e/target/failsafe-reports/TEST-sample.PublishedExamplesIT.xml'; saved_report=report.read_text()
            suite=ET.parse(report).getroot(); suite.append(copy.deepcopy(suite.find('testcase'))); suite.set('tests',str(len(suite.findall('testcase'))))
            report.write_text(ET.tostring(suite,encoding='unicode')); pack(shard,False); report.write_text(saved_report)
        pack(shard)
    def verify(ok=True):
        shutil.rmtree(root/'restored',ignore_errors=True)
        call('verify','--plan',root/'plan.json','--artifacts',artifacts,'--restore',root/'restored',ok=ok)
        if not ok: assert not (root/'restored').exists()
    verify()
    # The same complete report set must be bound to the selected shipping inputs.
    canonical=pathlib.Path(os.environ['WITNESS_GATE']).resolve().parents[2]
    release_lock=json.loads((canonical/'deploy/cloud/connectors.lock.json').read_text())
    put('deploy/cloud/connectors.lock.json',json.dumps(release_lock))
    lock_sha=hashlib.sha256((root/'deploy/cloud/connectors.lock.json').read_bytes()).hexdigest()
    release_ids={'mysql','mongodb','postgres','oracle','sqlserver','mongodb-atlas','aws-rds-mysql','dummy'}
    identity=dict(schema=1,mode='release',source_sha=plan['source_sha'],release='connectors-preview',lock_sha256=lock_sha,
                  connectors=[dict(id=e['id'],file=e['id']+'-connector.jar',**{k:e[k] for k in ['bytes','sha256','pdkApiVersion','upstreamRevision']})
                              for e in sorted(release_lock['connectors'],key=lambda e:e['id']) if e['id'] in release_ids])
    release_plan=copy.deepcopy(plan);release_plan['connector_input_mode']='release'
    put('release-plan.json',json.dumps(release_plan));put('selected-inputs.json',json.dumps(identity))
    # Exercise the actual verifier with no shard evidence to distinguish its first failure.
    historical = dict(plan)
    del historical['nightly_lane'], historical['connector_input_mode']
    empty = root/'empty-results'
    empty.mkdir()
    for fields, mode, accepted in (
        ({}, 'upstream', True),
        ({'connector_input_mode': 'upstream'}, 'upstream', True),
        ({'connector_input_mode': None}, 'upstream', False),
        ({'connector_input_mode': False}, 'upstream', False),
        ({'connector_input_mode': 'invalid'}, 'upstream', False),
        ({'connector_input_mode': 'release'}, 'upstream', False),
        ({}, 'release', False),
        ({'connector_input_mode': 'upstream'}, 'release', False),
        ({'connector_input_mode': 'release'}, 'release', True),
    ):
        put('historical.json', json.dumps(dict(historical, **fields)))
        inputs = ['--inputs', root/'selected-inputs.json'] if mode == 'release' else []
        result = call('verify', '--plan', root/'historical.json', '--input-mode', mode, *inputs,
                      '--artifacts', empty, '--restore', root/'historical-restored', ok=False)
        reason = ('connector shard evidence differs: ' + plan['shards'][0]['id'] if accepted
                  else 'connector input mode differs from plan')
        assert result.stderr.strip() == 'connector-witnesses: ' + reason, (fields, mode, result.stderr)
        assert not (root/'historical-restored').exists()
    print('Historical verifier: upstream default, invalid values and release isolation passed')
    for selected in plan['shards']:
        (artifacts/selected['id']/'connector-inputs.json').write_text(json.dumps(identity))
    def shipping(ok=True,mode='release',inputs=True):
        shutil.rmtree(root/'shipping-restored',ignore_errors=True)
        extra=['--inputs',root/'selected-inputs.json'] if inputs else []
        call('verify','--input-mode',mode,*extra,'--plan',root/'release-plan.json','--artifacts',artifacts,
             '--restore',root/'shipping-restored',ok=ok)
        if not ok:assert not (root/'shipping-restored').exists()
    shipping()
    shipping(False,inputs=False)
    shipping(False,mode='upstream')
    item=artifacts/plan['shards'][0]['id']/'connector-inputs.json'
    changed=copy.deepcopy(identity);changed['mode']='upstream';item.write_text(json.dumps(changed));shipping(False)
    item.write_text(json.dumps(identity))
    changed=copy.deepcopy(identity);changed['connectors'][0]['sha256']='0'*64
    put('selected-inputs.json',json.dumps(changed));shipping(False)
    put('selected-inputs.json',json.dumps(identity));shipping()
    for selected in plan['shards']:(artifacts/selected['id']/'connector-inputs.json').unlink()
    policy_path.write_text(json.dumps(dict(policy,reason='Changed policy requires a fresh plan.')))
    verify(False)
    policy_path.write_text(json.dumps(policy)); verify()
    assert Counter((root/'restored/e2e/target/witness-ledger.txt').read_text().splitlines())==Counter((root/'e2e/witness-manifest.txt').read_text().splitlines())
    merged=ET.parse(root/'restored/e2e/target/failsafe-reports/TEST-sample.PublishedExamplesIT.xml').getroot()
    assert len(merged.findall('testcase'))==24 and int(merged.get('tests'))==24
    assert Counter(c.find('system-out').text.strip().split('=',1)[1] for c in merged.findall('testcase'))==expected
    assert len(list((root/'restored/target/ci-shards').rglob('TEST-sample.PublishedExamplesIT.xml')))==len(sweep)
    backup=root/'backup'; shutil.copytree(artifacts,backup)
    def reset(): shutil.rmtree(artifacts); shutil.copytree(backup,artifacts)
    def rehash():
        for path in artifacts.glob('*/manifest.json'):
            m=json.loads(path.read_text()); files=path.parent/'files'
            m['files']={p.relative_to(files).as_posix():hashlib.sha256(p.read_bytes()).hexdigest() for p in files.rglob('*') if p.is_file()}
            suites=[ET.parse(p).getroot() for p in files.rglob('TEST-*.xml')]
            for field,attr in [('tests','tests'),('skipped','skipped')]: m['statistics'][field]=sum(int(s.get(attr,'0')) for s in suites)
            m['statistics']['zero_case_classes']=sum(int(s.get('tests','0'))==0 for s in suites)
            path.write_text(json.dumps(m))
        for path in artifacts.glob('*/ledger.json'):
            m=json.loads(path.read_text()); m['sha256']=hashlib.sha256((path.parent/'witness-ledger.txt').read_bytes()).hexdigest(); path.write_text(json.dumps(m))
    def published(): return next(artifacts.rglob('TEST-*Published*.xml'))
    # Missing shards, raw byte corruption, stale SHA and stale cohort are distinct failures.
    shutil.rmtree(artifacts/'shard-10'); verify(False); reset()
    published().write_text('corrupt'); verify(False); reset()
    for filename in ['manifest.json','ledger.json']:
        for field in ['source_sha','cohort_hash']:
            p=next(artifacts.rglob(filename)); m=json.loads(p.read_text()); m[field]='stale'; p.write_text(json.dumps(m)); verify(False); reset()
    # Every semantic mutation is rehashed so checksums cannot masquerade as case admission.
    for mutation in ['missing-tier','duplicate-case','ordinal','missing-marker','duplicate-marker','wrong-example']:
        p=published(); suite=ET.parse(p).getroot(); case=suite.find('testcase')
        if mutation=='missing-tier': suite.remove(case)
        if mutation=='duplicate-case': suite.append(copy.deepcopy(case))
        if mutation=='ordinal': case.find('system-out').text='tapstate.published-case=run[1]\n'
        if mutation=='missing-marker': case.remove(case.find('system-out'))
        if mutation=='duplicate-marker': case.find('system-out').text*=2
        if mutation=='wrong-example': case.find('system-out').text='tapstate.published-case=examples/unknown/case.e2e.yml on IN_PROCESS\n'
        suite.set('tests',str(len(suite.findall('testcase')))); p.write_text(ET.tostring(suite,encoding='unicode')); rehash(); verify(False); reset()
    # A valid suite identity under an arbitrary filename must fail before it can bypass merge routing.
    for p in artifacts.rglob('TEST-*Published*.xml'): p.rename(p.with_name('TEST-renamed.xml'))
    rehash(); verify(False); reset()
    # Simulate same-name XML copied over its sibling before admission.
    reports=list(artifacts.rglob('TEST-*Published*.xml')); shutil.copyfile(reports[0],reports[1]); rehash(); verify(False); reset()
    for mutation in ['missing','empty','duplicate','omitted','residual']:
        p=artifacts/sweep[0]/'witness-ledger.txt'; lines=p.read_text().splitlines()
        if mutation=='missing': p.unlink()
        else:
            value=[] if mutation=='empty' else lines+lines[:1] if mutation=='duplicate' else lines[1:] if mutation=='omitted' else lines+['stale on IN_PROCESS']
            p.write_text('\n'.join(value)+'\n'); rehash()
        verify(False); reset()
    p=next(artifacts.rglob('TEST-*DataBrowser*.xml')); suite=ET.parse(p).getroot(); suite.remove(suite.find('testcase')); suite.set('tests','0'); p.write_text(ET.tostring(suite,encoding='unicode')); rehash(); verify(False); reset()
    p=next(artifacts.rglob('TEST-*Watch*.xml')); suite=ET.parse(p).getroot(); ET.SubElement(suite.find('testcase'),'skipped'); suite.set('skipped','1'); p.write_text(ET.tostring(suite,encoding='unicode')); rehash(); verify(False); reset()
    put('e2e/examples/added/case.e2e.yml','fixture'); verify(False)
    call('plan','--output',root/'added.json'); assert len(json.loads((root/'added.json').read_text())['expected'])==21
    shutil.rmtree(root/'e2e/examples/added')
    put('e2e/src/test/java/sample/WatchAddedIT.java','package sample; class WatchAddedIT {}'); verify(False)
    (root/'e2e/src/test/java/sample/WatchAddedIT.java').unlink()
    put('e2e/target/witness-ledger.txt','stale'); put('e2e/target/witness-ledgers/old.txt','stale')
    put('bin/mvn','#!/bin/sh\nprintf "%s\\n" "$@" > "'+str(root/'mvn-args')+'"\nexit 1\n'); (root/'bin/mvn').chmod(0o755)
    os.environ['PATH']=str(root/'bin')+':'+os.environ['PATH']
    call('run','--plan',root/'plan.json','--shard',sweep[0],'--repo-local',root/'m2',ok=False)
    assert not (root/'e2e/target/witness-ledger.txt').exists() and not (root/'e2e/target/witness-ledgers').exists()
    args=(root/'mvn-args').read_text().splitlines(); selection=next(a.split('=',1)[1] for a in args if a.startswith('-Dtapstate.e2e.published-examples='))
    selected=next(s for s in plan['shards'] if s['id']==sweep[0])
    assert Counter(selection.split(','))==Counter(t['example'] for t in selected['tests'] if 'example' in t)
    assert '-DforkCount=1' in args and '-DreuseForks=true' in args and '-Djunit.jupiter.execution.parallel.enabled=false' in args
    # The wrapper must let the guarded runner preflight before it deletes either ledger.
    with tempfile.TemporaryDirectory() as external_tmp:
        outside=pathlib.Path(external_tmp)
        foreign={'witness-ledger.txt':'external ordinary ledger',
                 'witness-ledgers/123.txt':'external selected ledger',
                 'failsafe-reports/TEST-foreign.xml':'external XML',
                 'jacoco.exec':'external coverage'}
        for name,value in foreign.items():
            path=outside/name; path.parent.mkdir(parents=True,exist_ok=True); path.write_text(value)
        target=root/'e2e/target'; backup_target=root/'e2e/target-owned-backup'
        target.rename(backup_target); target.symlink_to(outside,target_is_directory=True)
        (root/'mvn-args').unlink(missing_ok=True)
        try:
            rejected=call('run','--plan',root/'plan.json','--shard',sweep[0],'--repo-local',root/'m2',ok=False)
            assert 'unsafe cleanup path' in rejected.stderr and not (root/'mvn-args').exists()
            assert all((outside/name).is_file() and (outside/name).read_text()==value for name,value in foreign.items()), 'wrapper modified external evidence before preflight'
        finally:
            target.unlink(); backup_target.rename(target)
    # Opt-in SRS measurements are visible in the Feature plan without masking other skips.
    measurements = ['SrsExpansionCapacityIT', 'SrsKeyedReplicaCostIT', 'SrsReaderWindowCostIT']
    measurement_classes = {'io.tapstate.e2e.' + name for name in measurements}
    for name in measurements:
        put('e2e/src/test/java/io/tapstate/e2e/' + name + '.java',
            'package io.tapstate.e2e; class ' + name + ' { void run() { RealConnectorGate.require("mongodb"); } }')
    assignments = []
    for path in sorted((root/'e2e/src/test/java').rglob('*.java')):
        name = '.'.join(path.relative_to(root/'e2e/src/test/java').with_suffix('').parts)
        if name != 'sample.PublishedExamplesIT':
            assignments.append({'module': 'e2e', 'class': name, 'nightly': 'feature', 'reason': 'R-FEATURE: fixture'})
    for example in sorted((root/'e2e/examples').rglob('*.e2e.yml')):
        assignments.append({'module': 'e2e', 'class': 'sample.PublishedExamplesIT', 'nightly': 'feature',
                            'example': example.relative_to(root/'e2e').as_posix(), 'reason': 'R-FEATURE: fixture'})
    put('.github/ci-test-classification.json', json.dumps({'schema': 1, 'rules_revision': 'fixture', 'assignments': assignments}))
    put('.github/connector-feature-test-durations.json', json.dumps({'durations_seconds': {
        '#'.join([t['class'], *([t['example']] if 'example' in t else [])]): 1 for t in plan['expected']},
        'default_fork_classes': []}))
    call('plan', '--output', root/'full-with-measurements.json')
    call('plan', '--nightly', 'feature', '--output', root/'feature.json')
    full = json.loads((root/'full-with-measurements.json').read_text())
    feature = json.loads((root/'feature.json').read_text())
    assert {t['class'] for t in full['expected']} - {t['class'] for t in feature['expected']} == measurement_classes
    assert set(feature['manual_srs_measurements']) == measurement_classes
    feature['manual_srs_measurements'].pop('io.tapstate.e2e.SrsExpansionCapacityIT')
    put('feature.json', json.dumps(feature))
    rejected = call('verify', '--nightly', 'feature', '--plan', root/'feature.json', '--artifacts', artifacts,
                    '--restore', root/'untouched', ok=False)
    assert 'manual SRS measurement assignments differ from plan' in rejected.stderr

    # The normal bundle identity cannot attest a testcase's separately supplied release JAR.
    script = pathlib.Path(os.environ['WITNESS_GATE']).resolve().with_name('_connector-witnesses.py')
    witness = runpy.run_path(str(script))
    join_path = 'e2e/src/test/java/' + witness['JOIN_CLASS'].replace('.', '/') + '.java'
    join_source = (script.parents[2]/join_path).read_text()
    put(join_path, join_source)
    call('plan', '--output', root/'join-plan.json')
    put(join_path, join_source.replace('aSignedJoinConfirmsProjectedTimestampsBeforeAck', 'renamedJoin'))
    rejected = call('plan', '--output', root/'join-plan.json', ok=False)
    assert 'Join receipt classification' in rejected.stderr and 'renamedJoin' in rejected.stderr
    overlap = 'aSignedJoinConfirmsProjectedTimestampsBeforeAck'
    witness['NO_SIGNED_TARGET'].add(overlap)
    try:
        witness['check_join_methods'](join_source)
    except ValueError as failure:
        assert 'Join receipt classification' in str(failure) and overlap in str(failure)
    else:
        raise AssertionError('accepted overlapping Join receipt groups')
    finally:
        witness['NO_SIGNED_TARGET'].remove(overlap)
    lock = script.parents[2]/'deploy/cloud/connectors.lock.json'
    digest = next(entry['sha256'] for entry in json.loads(lock.read_text())['connectors'] if entry['id'] == 'mongodb')
    release_marker = witness['SRS_RELEASE_MONGO_MARKER'] + digest
    shutil.rmtree(root/'e2e/target')
    upgrade = witness['SRS_UPGRADE_CLASS']
    switch = witness['SRS_SWITCH_CLASS']
    selected = {'tests': [{'class': upgrade}, {'class': switch}]}
    def write_cases(name, records):
        suite = ET.Element('testsuite', name=name, tests=str(len(records)), skipped='0')
        for method, output in records:
            case = ET.SubElement(suite, 'testcase', classname=name, name=method)
            ET.SubElement(case, 'system-out').text = output
        put('e2e/target/failsafe-reports/TEST-' + name + '.xml', ET.tostring(suite, encoding='unicode'))
    latency = witness['SRS_LATENCY_METHOD']
    write_cases(switch, [(latency, release_marker), ('plainRouteSwitch', None)])
    write_cases(upgrade, [('upgrade[1]', release_marker)])
    witness['strict_reports'](root, selected, 'feature', lock)
    witness['strict_reports'](root, selected, None, lock)
    for invalid in [None, witness['SRS_RELEASE_MONGO_MARKER'] + '0' * 64, release_marker + '\n' + release_marker]:
        write_cases(upgrade, [('upgrade[1]', invalid)])
        try:
            witness['strict_reports'](root, selected, 'feature', lock)
        except ValueError as failure:
            assert 'SRS release MongoDB connector identity differs' in str(failure)
        else:
            raise AssertionError('admitted a release witness without its exact testcase input identity')

    write_cases(upgrade, [('upgrade[1]', release_marker)])
    join = 'io.tapstate.e2e.AStoppedPipelineLetsGoOfItsJoinStateIT'
    selected['tests'].append({'class': join})
    def target(name):
        sha = next(row['sha256'] for row in json.loads(lock.read_text())['connectors'] if row['id'] == name)
        return 'tapstate.signed-join-sha256=' + name + ':' + sha
    mongo = target('mongodb')
    mysql = target('mysql')
    def join_cases(first, second, generic=None):
        write_cases(join, [('aSignedJoinPreservesTypedBinaryAcrossCurrentRowUpdates(BinaryShape)[1]', first),
                           ('aSignedJoinConfirmsMySqlTimestampsAtMicrosecondPrecision(boolean)[1]', second),
                           ('aColdMemberRecomputesExistingOrdersAfterADimensionUpdate(Path)', generic)])
    pair = mysql + '\n' + mongo
    join_cases(mongo, pair)
    witness['strict_reports'](root, selected, 'feature', lock)
    write_cases(join, [('renamedJoin', pair)])
    try:
        witness['strict_reports'](root, selected, 'feature', lock)
    except ValueError as failure:
        assert 'Unknown Join receipt method: renamedJoin' in str(failure)
    else:
        raise AssertionError('accepted an unclassified Join method')
    for invalid in [(None, pair), (mongo, mongo), (mongo, mysql), (mongo + '\n' + mongo, pair),
                    (mongo, pair, mongo), (mongo, pair.replace(digest, '0' * 64))]:
        join_cases(*invalid)
        try:
            witness['strict_reports'](root, selected, 'feature', lock)
        except ValueError as failure:
            assert 'Signed Join connector identity differs' in str(failure)
        else:
            raise AssertionError('admitted incorrect signed Join evidence')
print('connector-witnesses smoke: deferrals, Join and SRS inputs, XML preservation and adverse admission/run scenarios passed')
PY
