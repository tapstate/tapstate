"""Read same-attempt Basic test reports and build the Feishu group card."""

from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime
import io
import re
import subprocess
import xml.etree.ElementTree as ET
import zipfile

import nightly_chain as chain


# Feishu group copy uses Python Unicode escapes so tracked source stays ASCII.
TITLE = 'Tapstate Nightly \u57fa\u51c6\u6d4b\u8bd5'
PASSED = '\u901a\u8fc7'
FAILED = '\u5931\u8d25'
SKIPPED = '\u8df3\u8fc7'
CATEGORY = '\u7528\u4f8b\u5206\u7c7b'
REGRESSION = '\u5e38\u89c4\u56de\u5f52'
INTEGRATION = '\u96c6\u6210\u56de\u5f52'
CONNECTOR = '\u771f\u5b9e\u8fde\u63a5\u5668'
MONTH = '\u6708'
DAY = '\u65e5'
COMPLETED = '\u5b8c\u6210\uff08\u5317\u4eac\u65f6\u95f4\uff09'
ELAPSED = '\u81ea\u6279\u6b21\u542f\u52a8\u7ea6 {minutes} \u5206\u949f'
REGRESSION_PARTIAL = '\u56de\u5f52\u7edf\u8ba1\u4e0d\u5168'
CONNECTOR_PARTIAL = '\u8fde\u63a5\u5668\u7edf\u8ba1\u4e0d\u5168'
UNAVAILABLE = '\u6682\u65e0\u53ef\u7528\u7684\u7528\u4f8b\u7edf\u8ba1'
CANCELLED = '\u6267\u884c\u5df2\u53d6\u6d88'
TIMED_OUT = '\u6267\u884c\u8d85\u65f6'
DETAILS = '\u67e5\u770b\u672c\u6b21\u6267\u884c'
PREPARATION = '\u6d4b\u8bd5\u51c6\u5907\u5931\u8d25\uff0c\u7528\u4f8b\u672a\u5f00\u59cb'
CATEGORIES = (('regression', REGRESSION), ('integration', INTEGRATION), ('connector', CONNECTOR))
OUTCOMES = (('passed', PASSED), ('failed', FAILED), ('skipped', SKIPPED))
JOB = re.compile(r'basic / (reactor-regression / test-shards|real-connectors / connector-witnesses) \(([\w-]+)\)')
ARTIFACT_LIMIT = 32 * 1024 * 1024
REPORT_LIMIT = 32 * 1024 * 1024
DOT = ' \u00b7 '


def junit_counts(document):
    suite = ET.fromstring(document)
    cases = suite.findall('testcase')
    if suite.tag != 'testsuite' or int(suite.attrib['tests']) != len(cases):
        raise ValueError('Inconsistent JUnit testcase count')
    counts = Counter()
    for case in cases:
        if case.find('failure') is not None or case.find('error') is not None:
            counts['failed'] += 1
        elif case.find('skipped') is not None:
            counts['skipped'] += 1
        else:
            counts['passed'] += 1
    return counts


def shard_reports(archive, connector):
    counts = defaultdict(Counter)
    complete = True
    seen = set()
    with zipfile.ZipFile(io.BytesIO(archive)) as reports:
        for entry in reports.infolist():
            match = re.search(r'(?:^|/)target/(surefire|failsafe)-reports/TEST-[^/]+\.xml$', entry.filename)
            if not match:
                continue
            if entry.filename in seen or entry.file_size > REPORT_LIMIT:
                complete = False
                continue
            seen.add(entry.filename)
            category = 'connector' if connector else ('regression' if match[1] == 'surefire' else 'integration')
            try:
                report = reports.read(entry)
                if b'<!DOCTYPE' in report:
                    raise ValueError('Unexpected DTD in JUnit report')
                cases = junit_counts(report)
                counts[category].update(cases)
            except (KeyError, ValueError, ET.ParseError, zipfile.BadZipFile, RuntimeError):
                complete = False
    return counts, complete and bool(seen)


def list_artifacts(repo, run_id):
    artifacts = []
    for page in range(1, 11):
        result = chain.api(repo, f'actions/runs/{run_id}/artifacts?per_page=100&page={page}')
        artifacts.extend(result['artifacts'])
        if len(artifacts) >= result['total_count']:
            return artifacts
    raise ValueError('Truncated Nightly artifact list')


def download(repo, artifact_id):
    return subprocess.check_output(
        ['gh', 'api', f'repos/{repo}/actions/artifacts/{artifact_id}/zip'],
        stderr=subprocess.PIPE, timeout=75,
    )


def collect(repo, run_id, jobs):
    shards = {}
    for job in jobs:
        match = JOB.fullmatch(job['name'])
        if match:
            kind, shard = match.groups()
            family = 'connector' if kind.startswith('real-connectors') else 'reactor-regression'
            shards[family, shard] = job['conclusion']
    counts = defaultdict(Counter)
    gaps = {'reactor-regression', 'connector'} - {family for family, _ in shards}
    try:
        artifacts = list_artifacts(repo, run_id)
    except (OSError, ValueError, subprocess.SubprocessError):
        return counts, {'reactor-regression', 'connector'}

    by_name = defaultdict(list)
    for artifact in artifacts:
        if not artifact['expired'] and 0 < artifact['size_in_bytes'] <= ARTIFACT_LIMIT:
            by_name[artifact['name']].append(artifact['id'])

    def read_shard(item):
        (family, shard), conclusion = item
        for kind in ('results', 'failure'):
            ids = by_name.get(f'basic-1-{family}-{kind}-{shard}', [])
            if len(ids) != 1:
                continue
            try:
                found, complete = shard_reports(download(repo, ids[0]), family == 'connector')
            except (OSError, ValueError, subprocess.SubprocessError, zipfile.BadZipFile):
                continue
            if found:
                return family, found, complete and kind == 'results' and conclusion == 'success'
        return family, {}, False

    with ThreadPoolExecutor(max_workers=4) as workers:
        for family, found, complete in workers.map(read_shard, sorted(shards.items())):
            for category, cases in found.items():
                counts[category].update(cases)
            if not complete:
                gaps.add(family)
    return counts, gaps


def markdown(content, **style):
    return {'tag': 'markdown', 'content': content, **style}


def card(repo, result, terminal, counts, gaps, jobs):
    passed = result['conclusion'] == 'success'
    title = DOT.join((TITLE, PASSED if passed else FAILED))
    slot = date.fromisoformat(result['batch_id'])
    heading = f'{slot.month} {MONTH} {slot.day} {DAY}'
    details = f'https://github.com/{repo}/actions/runs/{result["run_id"]}/attempts/{result["attempt"]}'
    started = datetime.fromisoformat(terminal['run_started_at'].replace('Z', '+00:00'))
    completed = datetime.fromisoformat(terminal['updated_at'].replace('Z', '+00:00'))
    minutes = round((completed - started).total_seconds() / 60)
    timing = [f'{completed.astimezone(chain.SHANGHAI):%H:%M} {COMPLETED}']
    if minutes >= 0:
        timing.append(ELAPSED.format(minutes=minutes))
    interruption = {'cancelled': CANCELLED, 'timed_out': TIMED_OUT}.get(result['conclusion'])
    if interruption:
        timing.append(interruption)

    totals = sum(counts.values(), Counter())
    if totals:
        headline = DOT.join([heading] + [f'{label} **{totals[key]:,}**' for key, label in OUTCOMES])
        columns = [{'name': 'category', 'display_name': CATEGORY, 'width': '40%',
                    'data_type': 'text', 'horizontal_align': 'left'}]
        columns.extend({'name': key, 'display_name': label, 'width': '20%',
                        'data_type': 'text', 'horizontal_align': 'left'} for key, label in OUTCOMES)
        rows = [{'category': label, **{key: f'{counts[category][key]:,}' if category in counts else '-'
                                      for key, _ in OUTCOMES}} for category, label in CATEGORIES]
        table = {'tag': 'table', 'page_size': 3, 'row_height': 'low',
                 'header_style': {'background_style': 'none', 'bold': True, 'text_align': 'left'},
                 'columns': columns, 'rows': rows}
        elements = [markdown(headline), table]
        if 'reactor-regression' in gaps:
            timing.append(REGRESSION_PARTIAL)
        if 'connector' in gaps:
            timing.append(CONNECTOR_PARTIAL)
    else:
        preflight = any(job['name'] in ('basic / prepare', 'basic / maven-inputs / prepare-inputs')
                        and job['conclusion'] == 'failure' for job in jobs)
        entry_steps = ('Execute this full reactor shard', 'Run this exact connector witness shard')
        no_entry = all(
            any(step['name'] in entry_steps and step.get('conclusion') == 'skipped'
                for step in job.get('steps', []))
            for job in jobs if JOB.fullmatch(job['name']) and job['conclusion'] != 'skipped'
        )
        elements = [markdown(DOT.join((heading, PREPARATION if preflight and no_entry else UNAVAILABLE)))]

    elements.extend((markdown(DOT.join(timing), text_size='notation'), markdown(f'[{DETAILS}]({details})')))
    return {'schema': '2.0', 'config': {'width_mode': 'default', 'summary': {'content': title}},
            'header': {'title': {'tag': 'plain_text', 'content': title}, 'template': 'green' if passed else 'red'},
            'body': {'padding': '12px', 'vertical_spacing': '8px', 'elements': elements}}


def readback_text(card):
    """Match the official Feishu CLI's readable card projection."""
    title = card['header']['title']['content']
    lines = [f'<card title="{title}">']
    for element in card['body']['elements']:
        if element['tag'] == 'markdown':
            lines.append(element['content'])
        elif element['tag'] == 'table':
            columns = element['columns']
            lines.append('| ' + ' | '.join(col['display_name'] for col in columns) + ' |')
            lines.append('|' + '------|' * len(columns))
            for row in element['rows']:
                lines.append('| ' + ' | '.join(row[col['name']] for col in columns) + ' |')
    return '\n'.join([*lines, '</card>'])
