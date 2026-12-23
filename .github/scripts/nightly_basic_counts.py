"""Project bounded, first-attempt Basic JUnit evidence from retained CI results."""

from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path, PurePosixPath
import re
import selectors
import struct
import subprocess
from tempfile import TemporaryDirectory
from time import monotonic, sleep
import xml.etree.ElementTree as ET
import zlib
from zipfile import BadZipFile, ZipFile

import nightly_chain as chain


MIB = 1024 * 1024
ARCHIVE = 256 * MIB
TOTAL_ARCHIVES = 1024 * MIB
PLAN = 4 * MIB
PROJECTION = 256 * 1024
CENTRAL_DIRECTORY = 16 * MIB
REPORT = 32 * MIB
REPORTS = 25_000
CASES = 1_000_000
KEYS = 64
UPLOAD = 'Run actions/upload-artifact@v4'
PROJECTION_NAME = 'nightly-basic-counts-1'
PROJECTION_UPLOAD = 'Retain verified Basic counts'
FAMILIES = {
    'reactor-regression': ('reactor-regression', 'plan', 'test-shards', 'shards.json',
                           'Plan every test in the source reactor', 'Package the reports and coverage'),
    'connector': ('real-connectors', 'connector-plan', 'connector-witnesses', 'connector-shards.json',
                  None, "Admit reports and the sweep's witness ledger"),
}
COUNTERS = ('passed', 'failure', 'error', 'skipped')
CATEGORIES = ('regression', 'integration', 'connector')
SHA = re.compile(r'[0-9a-f]{64}')
SHARD = re.compile(r'[a-z0-9-]+')
XML = re.compile(r'(?:([^/].*)/)?target/(surefire|failsafe)-reports/TEST-([^/]+)\.xml')
EVIDENCE_ERRORS = (KeyError, TypeError, ValueError, OSError, RuntimeError, subprocess.SubprocessError,
                   ET.ParseError, BadZipFile, zlib.error)


class EvidenceError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise EvidenceError(message)


def remaining(deadline, ceiling=float('inf')):
    seconds = min(ceiling, deadline - monotonic())
    if seconds <= 0:
        raise TimeoutError('Basic count evidence deadline expired')
    return seconds


def json_document(data):
    def unique(pairs):
        result = dict(pairs)
        require(len(result) == len(pairs), 'Duplicate JSON keys')
        return result
    return json.loads(data, object_pairs_hook=unique)


def unique_rows(rows):
    by_id = {}
    for row in rows:
        ident = row['id']
        require(type(ident) is int and ident > 0, 'Invalid Actions record ID')
        require(ident not in by_id or by_id[ident] == row, 'Conflicting Actions records')
        by_id[ident] = row
    return list(by_id.values())


def inventory(repo, endpoint, field, deadline):
    rows = []
    for page in range(1, 11):
        remaining(deadline)
        answer = chain.api(repo, f'{endpoint}?per_page=100&page={page}')
        rows = unique_rows(rows + answer[field])
        if len(rows) >= answer['total_count']:
            require(len(rows) == answer['total_count'], 'Unstable Actions inventory')
            return rows
        if not answer[field]:
            break
    raise ValueError('Incomplete Actions inventory')


def artifacts(repo, run_id, deadline):
    return inventory(repo, f'actions/runs/{run_id}/artifacts', 'artifacts', deadline)


def one(rows, name):
    matches = [row for row in rows if row['name'] == name]
    require(len(matches) == 1, f'Missing or ambiguous Actions evidence: {name}')
    return matches[0]


def stamp(value):
    return datetime.fromisoformat(value.replace('Z', '+00:00'))


def uploaded(rows, name, job, step_name, predecessor=None):
    item = one(rows, name)
    require(item['expired'] is False and re.fullmatch(r'sha256:[0-9a-f]{64}', item['digest']),
            f'Missing artifact digest: {name}')
    steps = job['steps']
    if predecessor:
        prior = one(steps, predecessor)
        require(prior['conclusion'] == 'success', f'Unsuccessful Actions step: {predecessor}')
        steps = [step for step in steps if step['number'] == prior['number'] + 1]
    upload = one(steps, step_name)
    require(upload['conclusion'] == 'success'
            and stamp(upload['started_at']) <= stamp(item['created_at']) <= stamp(upload['completed_at']),
            f'Artifact outside its first-attempt upload step: {name}')
    return item


def download(repo, item, target, limit, deadline, *, timeout=20):
    expected = item['size_in_bytes']
    require(type(expected) is int and 0 < expected <= limit, 'Artifact exceeds compressed byte budget')
    deadline = monotonic() + remaining(deadline, timeout)
    command = ['gh', 'api', f"repos/{repo}/actions/artifacts/{item['id']}/zip"]
    digest = sha256()
    size = 0
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as response:
        try:
            with target.open('wb') as output, selectors.DefaultSelector() as ready:
                ready.register(response.stdout, selectors.EVENT_READ)
                while ready.select(remaining(deadline)):
                    chunk = os.read(response.stdout.fileno(), 128 * 1024)
                    if not chunk:
                        break
                    size += len(chunk)
                    require(size <= expected, 'Artifact download exceeds declared size')
                    output.write(chunk)
                    digest.update(chunk)
                require(response.wait(timeout=remaining(deadline)) == 0, 'Artifact download failed')
        finally:
            if response.poll() is None:
                response.kill()
    require(size == expected and 'sha256:' + digest.hexdigest() == item['digest'],
            'Artifact download differs from retained digest')


def zip_inventory(path):
    # Bound the central directory before zipfile materializes ZipInfo records.
    # The compressed evidence limits are below the ZIP64 size boundary.
    with path.open('rb') as stream:
        stream.seek(max(0, path.stat().st_size - 65557))
        tail = stream.read()
    offset = tail.rfind(b'PK\x05\x06')
    require(offset >= 0 and len(tail) >= offset + 22, 'Missing ZIP directory')
    _, disk, directory_disk, disk_entries, entries, size, start, comment = struct.unpack_from('<4s4H2LH', tail, offset)
    require(disk == directory_disk == 0 and disk_entries == entries and size <= CENTRAL_DIRECTORY
            and start + size == path.stat().st_size - len(tail) + offset
            and offset + 22 + comment == len(tail), 'Invalid or oversized ZIP directory')
    return entries


def member(archive, name, limit, deadline):
    remaining(deadline)
    entry = archive.getinfo(name)
    require(0 <= entry.file_size <= limit, 'ZIP member exceeds expanded byte budget')
    with archive.open(entry) as content:
        data = content.read(entry.file_size + 1)
    require(len(data) == entry.file_size, 'ZIP member differs from declared size')
    remaining(deadline)
    return data


def retain_json(repo, item, name, compressed, expanded, deadline):
    with TemporaryDirectory() as directory:
        path = Path(directory) / 'evidence.zip'
        download(repo, item, path, compressed, deadline)
        require(zip_inventory(path) == 1, 'Unexpected evidence ZIP inventory')
        with ZipFile(path) as archive:
            require(archive.namelist() == [name], 'Unexpected evidence ZIP member')
            raw = member(archive, name, expanded, deadline)
        return json_document(raw), sha256(raw).hexdigest()


def identity(repo, run, sha, terminal, generation, scope):
    return dict(repository=repo, run_id=run, attempt=1, lane='basic', tested_sha=sha,
                definition_sha=terminal['head_sha'], daily_slot=terminal['daily_slot'],
                generation=int(generation), scope=scope)


def plan_records(plan, family, sha):
    selection = (plan.get('selection') == 'nightly-basic' if family == 'reactor-regression'
                 else plan.get('nightly_lane') == 'basic' and plan.get('selection') == 'inventory')
    require(plan['source_sha'] == sha and SHA.fullmatch(plan['cohort_hash']) and selection,
            'Shard plan differs from admitted Basic source')
    shards = {}
    for shard in plan['shards']:
        name = shard['id']
        require(SHARD.fullmatch(name) and name not in shards and isinstance(shard['tests'], list)
                and shard['tests'], 'Invalid or duplicate planned Basic shard')
        shards[name] = shard['tests']
    require(shards, 'Empty Basic shard plan')
    return shards


def parse_report(raw, name):
    require(b'\x00' not in raw and b'<!DOCTYPE' not in raw and b'<!ENTITY' not in raw,
            'Unsupported JUnit XML encoding or declaration')
    suite = ET.fromstring(raw)
    cases = suite.findall('testcase')
    outer = name.split('$', 1)[0]
    require(suite.tag == 'testsuite' and suite.get('name') == name and int(suite.attrib['tests']) == len(cases),
            'JUnit suite name or count differs from its report')
    counts = Counter({key: 0 for key in COUNTERS})
    for case in cases:
        require(case.get('classname', name).split('$', 1)[0] == outer, 'Testcase outside selected class')
        outcomes = [key for key in ('failure', 'error', 'skipped') if case.find(key) is not None]
        require(len(outcomes) <= 1, 'Conflicting JUnit outcomes')
        counts[outcomes[0] if outcomes else 'passed'] += 1
    for attribute, key in (('failures', 'failure'), ('errors', 'error'), ('skipped', 'skipped')):
        require(int(suite.get(attribute, '0')) == counts[key], 'JUnit outcome count differs from suite')
    return counts


def count_result(path, family, shard, tests, scope, cohort, deadline):
    directory_entries = zip_inventory(path)
    with ZipFile(path) as archive:
        names = archive.namelist()
        require(len(names) == directory_entries and len(set(names)) == len(names)
                and all(not name.startswith('/') and '\\\\' not in name and '..' not in PurePosixPath(name).parts
                        and str(PurePosixPath(name)) == name.rstrip('/') for name in names),
                'Ambiguous or invalid result archive paths')
        manifest = json_document(member(archive, f'{shard}/manifest.json', 16 * MIB, deadline))
        binding = dict(shard_id=shard, source_sha=scope['tested_sha'], cohort_hash=cohort)
        require(manifest['schema'] == 2 and manifest['tests'] == tests
                and all(manifest[key] == value for key, value in binding.items()),
                'Result manifest differs from the selected shard plan')
        provenance = manifest['provenance']
        require(all(provenance[key] == value for key, value in binding.items())
                and provenance['execution'] == 'github-actions' and provenance['status'] == 'success'
                and provenance['run_id'] == str(scope['run_id']) and provenance['run_attempt'] == 1
                and re.fullmatch('[0-9a-f]{32}', provenance['invocation_id']),
                'Result invocation differs from the admitted first attempt')
        root = f'{shard}/files/'
        files = manifest['files']
        require({name for name in names if name.startswith(root) and not name.endswith('/')}
                == {root + name for name in files}, 'Result ZIP differs from manifest inventory')
        marker = member(archive, root + manifest['provenance_path'], PLAN, deadline)
        require(sha256(marker).hexdigest() == files[manifest['provenance_path']]
                and json_document(marker) == provenance, 'Result invocation marker differs from manifest')
        expected = {(test['module'], test['kind'], test['class']) for test in tests}
        counts = defaultdict(Counter)
        observed = Counter()
        report_classes = []
        expanded = zero_reports = 0
        for name, digest in files.items():
            matched = XML.fullmatch(name)
            if not matched:
                continue
            module, plugin, class_name = matched.groups()
            kind = 'unit' if plugin == 'surefire' else 'it'
            key = (module or '.', kind, class_name.split('$', 1)[0])
            require(key in expected and len(report_classes) < REPORTS,
                    'Report outside selected classes or report budget')
            raw = member(archive, root + name, min(REPORT, 512 * MIB - expanded), deadline)
            expanded += len(raw)
            require(sha256(raw).hexdigest() == digest, 'JUnit report differs from manifest digest')
            found = parse_report(raw, class_name)
            total = sum(found.values())
            observed[key] += total
            zero_reports += int(total == 0)
            report_classes.append(class_name)
            category = 'connector' if family == 'connector' else ('regression' if kind == 'unit' else 'integration')
            counts[category].update(found)
        total = sum(counts.values(), Counter())
        require(set(observed) == expected and sum(observed.values()) <= CASES
                and not total['failure'] and not total['error']
                and manifest['report_classes'] == sorted(report_classes)
                and manifest['statistics'] == dict(reported_classes=len(report_classes), tests=sum(observed.values()),
                                                   skipped=total['skipped'], zero_case_classes=zero_reports),
                'JUnit reports differ from planned or packed successful counts')
        return dict(invocation_id=provenance['invocation_id'], counts=dict(counts), reports=len(report_classes),
                    zero_reports=zero_reports, zero_classes=sum(value == 0 for value in observed.values()))


def evidence(item):
    return {'artifact_id': item['id'], 'digest': item['digest']}


def project(repo, scope, jobs, rows, deadline):
    run_id = scope['run_id']
    source_job = one(jobs, 'basic / source')
    source_item = uploaded(rows, 'nightly-source-basic-1', source_job, "Retain this attempt's actual tested source")
    source, _ = retain_json(repo, source_item, 'nightly-source.json', 2 * MIB, PLAN, deadline)
    require(source['schema'] == 1 and source['eligible'] is True and source['profile'] == 'full'
            and source['workflow'] == '.github/workflows/nightly-batch.yml'
            and all(source[key] == value for key, value in scope.items()),
            'Retained Basic source does not match the admitted first attempt')

    plans, work = {}, []
    budget = TOTAL_ARCHIVES
    for family, (workflow, planner, producer, filename, plan_step, pack_step) in FAMILIES.items():
        job = one(jobs, f'basic / {workflow} / {planner}')
        item = uploaded(rows, f'basic-1-{family}-' + ('plan' if plan_step else 'shard-plan'), job, UPLOAD, plan_step)
        plan, plan_digest = retain_json(repo, item, filename, 2 * MIB, PLAN, deadline)
        shards = plan_records(plan, family, scope['tested_sha'])
        plans[family] = dict(evidence(item), plan_sha256=plan_digest, shards=sorted(shards))
        require(len(work) + len(shards) <= KEYS, 'Too many planned Basic shards')
        for shard, tests in sorted(shards.items()):
            result = dict(family=family, shard=shard)
            archive = None
            try:
                job = one(jobs, f'basic / {workflow} / {producer} ({shard})')
                result['job_id'] = job['id']
                require(job['status'] == 'completed' and job['conclusion'] == 'success', 'Producer did not succeed')
                archive = uploaded(rows, f'basic-1-{family}-results-{shard}', job, UPLOAD, pack_step)
                require(0 < archive['size_in_bytes'] <= min(ARCHIVE, budget), 'Result exceeds archive budget')
                budget -= archive['size_in_bytes']
                result.update(evidence(archive))
            except EVIDENCE_ERRORS as error:
                result['unknown'] = str(error) if isinstance(error, EvidenceError) else type(error).__name__
                archive = None
            work.append((result, archive, tests, plan['cohort_hash']))

    def read_shard(task):
        result, archive, tests, cohort = task
        if archive is None:
            return result
        try:
            with TemporaryDirectory() as directory:
                path = Path(directory) / 'results.zip'
                download(repo, archive, path, ARCHIVE, deadline, timeout=60)
                result.update(count_result(path, result['family'], result['shard'], tests, scope, cohort, deadline))
        except EVIDENCE_ERRORS as error:
            result['unknown'] = str(error) if isinstance(error, EvidenceError) else type(error).__name__
        return result

    # Start large results first so a late worker slot does not consume their download budget.
    work.sort(key=lambda task: task[1]['size_in_bytes'] if task[1] else 0, reverse=True)
    with ThreadPoolExecutor(max_workers=4) as pool:
        records = sorted(pool.map(read_shard, work), key=lambda row: (row['family'], row['shard']))
    return dict(schema=1, scope=scope, source=evidence(source_item), plans=plans, records=records)


def artifact_names(jobs):
    names = {'nightly-source-basic-1', 'basic-1-reactor-regression-plan', 'basic-1-connector-shard-plan'}
    for family, (workflow, _, producer, _, _, _) in FAMILIES.items():
        prefix = f'basic / {workflow} / {producer} ('
        for job in jobs:
            name = job['name']
            if name.startswith(prefix) and name.endswith(')'):
                names.add(f'basic-1-{family}-results-{name[len(prefix):-1]}')
    return names


def stable_inventory(repo, run_id, jobs, deadline):
    expected = artifact_names(jobs)
    previous = None
    latest_stable = None
    cutoff = monotonic() + remaining(deadline, 12)
    with chain.read_deadline(cutoff):
        while monotonic() < cutoff:
            try:
                rows = artifacts(repo, run_id, cutoff)
                snapshot = sorted((row['name'], row['id'], row.get('digest')) for row in rows if row['name'] in expected)
                if snapshot == previous:
                    latest_stable = rows
                    if {entry[0] for entry in snapshot} == expected:
                        return rows
                else:
                    latest_stable = None
                previous = snapshot
            except (ValueError, OSError, subprocess.SubprocessError):
                previous = latest_stable = None
            sleep(max(0, min(1, cutoff - monotonic())))
    require(latest_stable is not None, 'Basic artifact inventory did not stabilize')
    return latest_stable


def valid_evidence(value):
    return (type(value['artifact_id']) is int and value['artifact_id'] > 0
            and re.fullmatch('sha256:[0-9a-f]{64}', value['digest']))


def projection_counts(projection, scope, jobs):
    require(set(projection) == {'schema', 'scope', 'source', 'plans', 'records'}
            and type(projection['schema']) is int and projection['schema'] == 1
            and projection['scope'] == scope and valid_evidence(projection['source']),
            'Basic projection differs from the admitted first attempt')
    plans = projection['plans']
    require(set(plans) == set(FAMILIES), 'Missing Basic plan evidence')
    expected = set()
    artifact_ids = {projection['source']['artifact_id']}
    for family, plan in plans.items():
        require(valid_evidence(plan) and SHA.fullmatch(plan['plan_sha256'])
                and plan['artifact_id'] not in artifact_ids
                and isinstance(plan['shards'], list) and 0 < len(plan['shards']) <= KEYS
                and len(set(plan['shards'])) == len(plan['shards'])
                and all(SHARD.fullmatch(shard) for shard in plan['shards']),
                'Invalid Basic projection plan evidence')
        artifact_ids.add(plan['artifact_id'])
        expected.update((family, shard) for shard in plan['shards'])
    records = projection['records']
    require(isinstance(records, list) and 0 < len(expected) == len(records) <= KEYS,
            'Invalid Basic projection shard coverage')
    combined = defaultdict(Counter)
    gaps = defaultdict(list)
    for record in records:
        family, shard = record['family'], record['shard']
        require((family, shard) in expected, 'Unexpected or duplicate Basic projection shard')
        expected.remove((family, shard))
        if 'unknown' in record:
            require(isinstance(record['unknown'], str) and record['unknown'], 'Missing Basic evidence reason')
            gaps[family].append(shard)
            continue
        workflow, _, producer, _, _, _ = FAMILIES[family]
        job = one(jobs, f'basic / {workflow} / {producer} ({shard})')
        require(record['job_id'] == job['id'] and job['status'] == 'completed' and job['conclusion'] == 'success'
                and valid_evidence(record) and record['artifact_id'] not in artifact_ids
                and re.fullmatch('[0-9a-f]{32}', record['invocation_id']),
                'Invalid Basic producer projection identity')
        artifact_ids.add(record['artifact_id'])
        reports = record['reports']
        require(type(reports) is int and 0 < reports <= REPORTS
                and all(type(record[key]) is int and 0 <= record[key] <= reports for key in ('zero_reports', 'zero_classes')),
                'Invalid Basic report or zero-execution counts')
        observed = record['counts']
        allowed = {'connector'} if family == 'connector' else {'regression', 'integration'}
        require(observed and set(observed) <= allowed, 'Unexpected Basic count category')
        cases = 0
        for category, counters in observed.items():
            require(set(counters) == set(COUNTERS)
                    and all(type(value) is int and 0 <= value <= CASES for value in counters.values())
                    and not counters['failure'] and not counters['error'], 'Invalid Basic testcase counters')
            observed_cases = sum(counters.values())
            cases += observed_cases
            if observed_cases:
                combined[category].update(passed=counters['passed'], failed=counters['failure'] + counters['error'],
                                          skipped=counters['skipped'])
        require(cases <= CASES, 'Basic testcase totals exceed budget')
        if not cases or record['zero_classes']:
            gaps[family].append(shard)
    return combined, gaps


def local_projection(path):
    with path.open('rb') as stream:
        raw = stream.read(PROJECTION + 1)
    require(len(raw) <= PROJECTION, 'Basic projection exceeds output budget')
    return json_document(raw)


def write_projection(path, projection):
    data = json.dumps(projection, sort_keys=True).encode()
    require(len(data) <= PROJECTION, 'Basic projection exceeds output budget')
    temporary = path.with_suffix('.tmp')
    temporary.write_bytes(data)
    temporary.replace(path)


def retained_projection(repo, scope, report_job, deadline):
    rows = artifacts(repo, scope['run_id'], deadline)
    if not any(row['name'] == PROJECTION_NAME for row in rows):
        return None
    item = uploaded(rows, PROJECTION_NAME, report_job, PROJECTION_UPLOAD)
    projection, _ = retain_json(repo, item, 'basic-counts.json', PROJECTION, PROJECTION, deadline)
    return projection
