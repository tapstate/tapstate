#!/usr/bin/env python3
"""Read archived Nightly evidence and report failure routing and original-case acceptance."""

import argparse
import hashlib
from collections import Counter
import json
from pathlib import Path
import re
import sqlite3
import subprocess
from urllib.parse import quote

import nightly_chain as chain


CAUSE_ROUTES = {
    'product_contract_violation': ('product', 'product_owner'),
    'test_contract_mismatch': ('test', 'test_owner'),
    'preflight_blocker': ('environment', 'ci_or_dependency_owner'),
}
SHA = re.compile(r'[a-f0-9]{40}')
INVOCATION_INDEX = re.compile(r'\[(\d+)\]$')
RUN_QUERY = """
    SELECT a.*, c.workflow, c.lane, c.root_run, c.parent_run, c.scheduled_root,
           c.tested_sha, c.profile, c.head_sha
    FROM run_attempt a LEFT JOIN run_context c ON c.attempt_id = a.id
    WHERE a.repository = ? AND a.run = ? AND a.attempt = ?
"""
CASE_QUERY = """
    SELECT j.job_key, j.github_job_id, p.report_key, t.module AS archived_module, r.raw_name, r.status,
           r.occurrence, r.semantic_known, t.parameter_key, t.execution_mode
    FROM case_result r JOIN test_case t ON t.id = r.case_id
    JOIN report p ON p.id = r.report_id JOIN job j ON j.id = p.job_id
    WHERE j.attempt_id = ? AND t.suite = 'junit' AND (t.module = ? OR t.module = '')
      AND t.class_name = ? AND (t.name = ? OR substr(t.name, 1, length(?) + 1) = ? || '[')
    ORDER BY j.job_key, p.report_key, r.occurrence
"""
LATER_RUNS_QUERY = """
    SELECT run, attempt FROM run_attempt
    WHERE repository = ? AND attempt = 1 AND event IN ('schedule', 'workflow_run')
      AND completed_at IS NOT NULL AND started_at > ?
    ORDER BY started_at DESC, id DESC
"""


def object_text(repo, sha, path):
    if not SHA.fullmatch(sha) or not path or Path(path).is_absolute() or '..' in Path(path).parts:
        return None
    try:
        result = subprocess.run(['git', '-C', str(repo), 'show', f'{sha}:{path}'],
                                text=True, capture_output=True, timeout=30)
    except subprocess.TimeoutExpired:
        return None
    return result.stdout if result.returncode == 0 else None


def includes_repair(repo, repair, tested):
    if not (SHA.fullmatch(repair) and SHA.fullmatch(tested)):
        return None
    try:
        result = subprocess.run(['git', '-C', str(repo), 'merge-base', '--is-ancestor', repair, tested],
                                capture_output=True, timeout=30)
    except subprocess.TimeoutExpired:
        return None
    return {0: True, 1: False}.get(result.returncode)


def run_row(db, repository, reference):
    row = db.execute(RUN_QUERY, (repository, str(reference['run']), reference['attempt'])).fetchone()
    return dict(row) if row else None


def tested_sha(run):
    value = run['tested_sha'] or run['sha']
    return value if isinstance(value, str) and SHA.fullmatch(value) and value == run['sha'] else ''


def run_metadata_matches(repository, run, record):
    if not record or record.get('repository', {}).get('full_name') != repository:
        return False
    metadata = record.get('run', {})
    repo = record['repository']
    expected_head = run.get('head_sha') or tested_sha(run)
    branch = repo.get('default_branch')
    return (isinstance(branch, str) and bool(branch.strip())
            and str(metadata.get('id')) == run['run'] and metadata.get('run_attempt') == run['attempt']
            and metadata.get('event') == run['event'] and metadata.get('head_sha') == expected_head
            and metadata.get('status') == 'completed' and metadata.get('conclusion') == run['conclusion']
            and metadata.get('head_branch') == branch
            and repo.get('id') is not None and (metadata.get('head_repository') or {}).get('id') == repo['id'])


def planned_lane(run):
    return run.get('lane') or 'legacy'


def planned_run(db, repository, run, run_records):
    if run['attempt'] != 1 or not run['completed_at'] or not tested_sha(run):
        return False
    record = run_records.get((repository, run['run'], run['attempt']))
    if not run_metadata_matches(repository, run, record):
        return False
    workflow = record['run'].get('path', '').split('@', 1)[0]
    lane = planned_lane(run)
    expected = f'.github/workflows/nightly-{lane}-test.yml' if lane != 'legacy' else '.github/workflows/nightly-test.yml'
    if workflow != expected or run.get('workflow') and run['workflow'] != workflow:
        return False
    if run['event'] == 'schedule':
        return ((lane == 'legacy' and run['profile'] in (None, 'legacy', 'full'))
                or (lane == 'feature' and run['profile'] == 'full' and run['scheduled_root'] == 1
                    and chain.feature_root(record['run'], record['repository'])))
    if not (run['event'] == 'workflow_run' and lane == 'basic' and run['profile'] == 'full'
            and run['scheduled_root'] == 1 and run['root_run'] and run['parent_run'] == run['root_run']):
        return False
    root = run_row(db, repository, {'run': run['root_run'], 'attempt': 1})
    root_record = run_records.get((repository, str(run['root_run']), 1))
    if not root_record:
        return False
    linked = chain.basic_root(record['run'], record['repository'],
                              lambda number: root_record['run'] if str(number) == str(run['root_run']) else {})
    return bool(root and linked and root['lane'] == 'feature'
                and planned_run(db, repository, root, run_records)
                and root['plan_date'] == run['plan_date'] and tested_sha(root) == tested_sha(run))


def job_family(key):
    if key.startswith(('connector-results-', 'connector-failure-')):
        return 'real_connectors'
    if key.startswith(('reactor-regression-results-', 'reactor-regression-failure-')):
        return 'reactor'
    return None


def java_code(source):
    # Preserve offsets while excluding non-executable comments and literal contents.
    token = r'//[^\n]*|/\*.*?\*/|""".*?"""|"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\''
    return re.sub(token, lambda match: re.sub(r'[^\n]', ' ', match[0]), source, flags=re.S)


def class_code(source, classname):
    code = java_code(source)
    simple = classname.rsplit('.', 1)[-1]
    # Nested classes need an explicit nesting resolver; never borrow their members.
    if '$' in simple:
        return None
    classes = list(re.finditer(rf'\bclass\s+{re.escape(simple)}\b[^{{;]*\{{', code))
    if len(classes) != 1:
        return None
    start = classes[0].end()
    depth, end = 1, start
    while end < len(code) and depth:
        depth += (code[end] == '{') - (code[end] == '}')
        end += 1
    if depth:
        return None
    return code[start:end - 1]


def member_prefix(body, offset):
    member_start, braces, parentheses = 0, 0, 0
    for index, char in enumerate(body[:offset]):
        braces += (char == '{') - (char == '}')
        parentheses += (char == '(') - (char == ')')
        if not braces and not parentheses and char in ';}':
            member_start = index + 1
    return body[member_start:offset]


def active_declaration(source, classname, declaration, *, single_provider=False):
    body = class_code(source, classname)
    if body is None:
        return False
    matches = []
    for match in re.finditer(declaration, body):
        prefix = body[:match.start()]
        if prefix.count('{') != prefix.count('}'):
            continue
        if single_provider:
            # Include annotations before ParameterizedTest in the same member.
            # Array-valued annotation arguments are not member boundaries.
            preceding = re.findall(r'@([\w.]+)', member_prefix(body, match.start()))
            harmless = {'DisplayName', 'Tag', 'Tags', 'Timeout', 'Execution', 'Disabled',
                        'Order', 'ResourceLock', 'ResourceLocks'}
            if any(name.rsplit('.', 1)[-1] not in harmless for name in preceding):
                continue
        matches.append(match)
    return len(matches) == 1


def eager_code(code):
    # Only the immediate lexical layer supplies proof. Nested bodies and deferred
    # expressions are opaque, irrespective of the callback or class name.
    visible = list(code)
    index = 0
    while index < len(code):
        start, end = index, index
        if code[index] == '{':
            depth, end = 1, index + 1
            while end < len(code) and depth:
                depth += (code[end] == '{') - (code[end] == '}')
                end += 1
        elif code.startswith('->', index):
            index += 2
            start = index
            while index < len(code) and code[index].isspace():
                index += 1
            if index < len(code) and code[index] == '{':
                continue
            depth, end = 0, index
            while end < len(code):
                char = code[end]
                if not depth and char in ',;)':
                    break
                depth += (char in '([') - (char in ')]')
                end += 1
        else:
            reference = re.match(r'[\w.$]+\s*::\s*[\w$]+', code[index:])
            if reference:
                end = index + reference.end()
        if end > start:
            visible[start:end] = ' ' * (end - start)
            index = end
        else:
            index += 1
    visible = ''.join(visible)
    # Unparsed reference qualifiers may contain generics or arrays. Discard their
    # complete immediate-layer statement, preserving separate eager statements.
    visible = re.sub(r'[^;]*(?:;|$)',
                     lambda statement: ' ' * len(statement[0]) if '::' in statement[0] else statement[0], visible)
    branch = re.search(r'\b(?:if|switch|for|while|do|catch)\s*(?:\(|\{)|\?', visible)
    return visible[:branch.start()] if branch else visible


def fixture_connected(source, scope):
    markers = scope.get('fixture_markers', [])
    if not markers:
        return True
    body = class_code(source, scope['class'])
    if body is None:
        return False
    members, setup = {}, []
    declaration = r'\b(\w+)\s*\((?:[^(){};]|\([^(){};]*\))*\)\s*(?:throws\s+[\w\s.,]+)?\{'
    for match in re.finditer(declaration, body):
        prefix = body[:match.start()]
        if prefix.count('{') != prefix.count('}'):
            continue
        header = member_prefix(body, match.start())
        return_type = re.search(r'\b([\w.<>?\[\]]+)\s+$', header)
        if not return_type or return_type[1] == 'new':
            continue
        end, depth = match.end(), 1
        while end < len(body) and depth:
            depth += (body[end] == '{') - (body[end] == '}')
            end += 1
        if depth:
            continue
        name = match[1]
        members.setdefault(name, []).append(body[match.end():end - 1])
        if re.search(r'@(?:org\.junit\.jupiter\.api\.)?Before(?:Each|All)\b', header):
            setup.append(name)
    pending = [scope['method'].split('(')[0], *setup]
    visited, connected = set(), []
    while pending:
        name = pending.pop()
        if name in visited:
            continue
        visited.add(name)
        candidates = members.get(name, [])
        if len(candidates) != 1:
            continue
        code = eager_code(candidates[0])
        connected.append(code)
        # Only unique same-class calls are established here. External, inherited,
        # overloaded and dynamically dispatched helpers need separate evidence.
        pending.extend(called for called in re.findall(r'(?<![\w.$])(?:this\.)?(\w+)\s*\(', code)
                       if called in members)
    def contains_marker(code, marker):
        if marker and re.fullmatch(r'[\w$]+', marker):
            # A declaration/type mention is not fixture use. Bare type markers
            # require an immediate constructor or static invocation here.
            token = re.escape(marker)
            return bool(re.search(rf'\bnew\s+(?:[\w$]+\.)*{token}\s*(?:<[^<>]*>)?\s*\('
                                  rf'|(?<![\w$]){token}\s*\.\s*[\w$]+\s*\(', code))
        left = r'(?<![\w$])' if marker and re.match(r'[\w$]', marker[0]) else ''
        right = r'(?![\w$])' if marker and re.match(r'[\w$]', marker[-1]) else ''
        return bool(marker and re.search(left + re.escape(marker) + right, code))
    return all(any(contains_marker(code, marker) for code in connected) for marker in markers)


def enum_provider_matches(source, source_path, classname, enum_source, enum_path):
    code, provider = java_code(source), java_code(enum_source)
    package = re.search(r'\bpackage\s+([\w.]+)\s*;', code)
    enum_package = re.search(r'\bpackage\s+([\w.]+)\s*;', provider)
    package = package[1] if package else ''
    enum_package = enum_package[1] if enum_package else ''
    qualified = f'{enum_package}.Tiers' if enum_package else 'Tiers'
    declaration = re.search(rf'\bclass\s+{re.escape(classname.rsplit(".", 1)[-1])}\b([^{{;]*)\{{', code)
    if not declaration or re.search(r'\b(?:extends|implements)\b', declaration[1]):
        return False
    if re.search(r'\b(?:class|enum|record|interface)\s+Tiers\b', code):
        return False
    expected_suffix = qualified.replace('.', '/') + '.java'
    root, separator, _ = source_path.partition('/src/test/java/')
    if not separator or enum_path != root + separator + expected_suffix:
        return False
    imports = re.findall(r'\bimport\s+(?:static\s+)?([\w.*]+)\s*;', code)
    explicit = [name for name in imports if name.rsplit('.', 1)[-1] == 'Tiers']
    if explicit:
        return len(explicit) == 1 and explicit[0] == qualified
    # Same-package types precede on-demand imports. A foreign wildcard alone
    # does not establish the provider's source identity.
    return package == enum_package


def job_binding_matches(repository, run, target, reference, *, missing_module=False):
    proof = reference.get('job_binding_evidence')
    if not isinstance(proof, dict) or not reference.get('job_id'):
        return False
    expected = f"https://github.com/{repository}/actions/runs/{run['run']}/job/{reference['job_id']}"
    if proof.get('url') != expected or not isinstance(proof.get('basis'), str) or not proof['basis'].strip():
        return False
    return not missing_module or (proof.get('module') == target['module']
                                  and proof.get('report_key') == reference.get('report_key'))


def signature_matches(repo, sha, row, scope):
    if not row['semantic_known'] or job_family(row['job_key']) != scope['family']:
        return None
    binding = scope['binding']
    if binding == 'published_markers':
        return 'junit_parameters_and_execution_marker' if (
            row['parameter_key'] == scope['parameter_key'] and row['execution_mode'] == scope['execution_mode']
        ) else None

    source = object_text(repo, sha, scope['source'])
    if source is None:
        return 'source_evidence_unavailable'
    method = re.escape(scope['method'].split('(')[0])
    # TempDir is injected by JUnit; it does not consume a provider value or ordinal.
    # Keep other resolver parameters unsupported until their binding is established.
    injected = (r'@(?:org\.junit\.jupiter\.api\.io\.)?TempDir\b'
                r'(?:\([^()]*\))?\s+(?:final\s+)?'
                r'(?:java\.nio\.file\.Path|java\.io\.File|Path|File)\s+\w+')
    injected_tail = rf'(?:\s*,\s*{injected})*'
    if binding == 'fixed_fixture':
        # An empty archive field alone does not establish a non-parameterized invocation.
        declaration = (rf'@Test\b(?:(?!\bvoid\b|@ParameterizedTest)[^{{}}])*\bvoid\s+'
                       rf'{method}\s*\(\s*(?:{injected}{injected_tail})?\s*\)')
        if (row['raw_name'] == scope['method'] and not row['parameter_key']
                and active_declaration(source, scope['class'], declaration)):
            if row['execution_mode'] and row['execution_mode'] != scope['execution_mode']:
                return None
            if not fixture_connected(source, scope):
                return 'fixture_identity_unverified'
            return ('junit_execution_mode' if row['execution_mode'] == scope['execution_mode']
                    else 'fixed_fixture_execution_mode_unverified')
        return None

    if binding == 'tiers_enum':
        ordinal = INVOCATION_INDEX.search(row['raw_name'])
        declaration = (
            rf'@ParameterizedTest\s*@EnumSource\s*\(\s*(?:value\s*=\s*)?Tiers\s*\.\s*class\s*\)\s*'
            rf'(?:public\s+)?void\s+{method}\s*\(\s*Tiers\s+\w+{injected_tail}\s*\)'
        )
        enum_source = object_text(repo, sha, scope['enum_source'])
        if enum_source is None:
            return 'enum_source_evidence_unavailable'
        if not ordinal or not active_declaration(source, scope['class'], declaration,
                                                 single_provider=True) or not enum_source:
            return None
        if row['execution_mode'] and row['execution_mode'] != scope['execution_mode']:
            return None
        if not enum_provider_matches(source, scope['source'], scope['class'], enum_source, scope['enum_source']):
            return 'enum_provider_identity_unverified'
        match = re.search(
            r'enum\s+Tiers\s*\{\s*(?:/\*.*?\*/\s*)?((?:\w+\s*\([^();]*\)\s*,?\s*)+);',
            java_code(enum_source), re.S,
        )
        if not match:
            return None
        modes = re.findall(r'(\w+)\s*\(', match[1])
        index = int(ordinal[1]) - 1
        if 0 <= index < len(modes) and modes[index] == scope['execution_mode']:
            if row['execution_mode'] and row['execution_mode'] != modes[index]:
                return None
            return ('junit_invocation_index_and_enum_order_at_tested_sha'
                    if fixture_connected(source, scope) else 'fixture_identity_unverified')
    return None


def case_rows(db, repo, repository, run, target, ref):
    rows, similar = [], []
    method = target['method']
    query = (run['id'], target['module'], target['class'], method, method, method)
    for row in db.execute(CASE_QUERY, query):
        row = dict(row)
        if ref.get('job_id') and str(ref['job_id']) != row['github_job_id']:
            similar.append(row)
            continue
        if ref.get('report_key') and ref['report_key'] != row['report_key']:
            similar.append(row)
            continue
        if not row['archived_module']:
            expected_report = f"TEST-{target['class']}.xml"
            if not (ref.get('job_id') and ref.get('report_key')
                    and Path(row['report_key']).name == expected_report
                    and job_binding_matches(repository, run, target, ref, missing_module=True)):
                similar.append(row | {'identity_gap': 'module_or_job_binding_unverified'})
                continue
        basis = signature_matches(repo, tested_sha(run), row, target)
        if basis in ('source_evidence_unavailable', 'enum_source_evidence_unavailable'):
            similar.append(row | {'identity_gap': basis})
            continue
        if basis:
            identity_verified = basis not in ('fixture_identity_unverified', 'enum_provider_identity_unverified')
            url = f"https://github.com/{repository}/actions/runs/{run['run']}/attempts/{run['attempt']}"
            if row['github_job_id']:
                url = f"https://github.com/{repository}/actions/runs/{run['run']}/job/{row['github_job_id']}"
            rows.append(row | {'identity_basis': basis, 'url': url,
                               'module_basis': 'archive' if row['archived_module'] else 'pinned_job_and_report',
                               'scope_identity_verified': identity_verified,
                               'identity_gap': None if identity_verified else basis,
                               'execution_mode_verified': (row['execution_mode'] == target['execution_mode']
                                                           if target['binding'] == 'fixed_fixture'
                                                           or basis == 'enum_provider_identity_unverified'
                                                           else True)})
        else:
            similar.append(row)
    return rows, similar


def read_original(db, repo, repository, case):
    run = run_row(db, repository, case['original'])
    if not run or not tested_sha(run):
        return {'status': 'missing_run_or_tested_sha'}
    rows, similar = case_rows(db, repo, repository, run, case['selector'], case['original'])
    failing = [row for row in rows if row['status'] in ('failure', 'error')]
    status = 'observed_failure' if len(rows) == len(failing) == 1 else 'missing_or_ambiguous_failure'
    if status == 'observed_failure' and not rows[0]['scope_identity_verified']:
        status = 'observed_failure_identity_unverified'
    return {
        'run': run['run'], 'attempt': run['attempt'], 'tested_sha': tested_sha(run),
        'status': status, 'cases': rows, 'other_method_rows': len(similar),
        'identity_evidence_gaps': sorted({row['identity_gap'] for row in rows + similar if row.get('identity_gap')}),
        'causal_observation_verified': (len(rows) == len(failing) == 1
                                        and rows[0]['identity_basis'] != 'enum_provider_identity_unverified'),
        'execution_mode_verified': len(rows) == 1 and rows[0]['execution_mode_verified'],
    }


def read_acceptance(db, repo, repository, repair, target, reference, run_records):
    evidence = {'run': str(reference['run']), 'attempt': reference['attempt']}
    run = run_row(db, repository, reference)
    if run is None:
        return evidence | {'status': 'missing_archive'}
    sha = tested_sha(run)
    evidence |= {'tested_sha': sha, 'event': run['event'], 'run_conclusion': run['conclusion']}
    if not planned_run(db, repository, run, run_records):
        return evidence | {'status': 'not_a_confirmed_planned_attempt'}
    if planned_lane(run) != 'legacy' and target.get('planned_lane') != planned_lane(run):
        return evidence | {'status': 'planned_lane_mismatch_or_unresolved'}
    contains_fix = includes_repair(repo, repair, sha)
    if contains_fix is not True:
        return evidence | {'status': 'repair_not_in_tested_sha' if contains_fix is False else 'repair_ancestry_unknown'}

    rows, similar = case_rows(db, repo, repository, run, target, reference)
    if reference.get('job_id') and not job_binding_matches(repository, run, target, reference):
        return evidence | {'status': 'missing_job_binding_evidence'}
    if len(rows) > 1:
        status = ('method_passed_identity_unverified'
                  if all(row['status'] == 'passed' and not row['scope_identity_verified'] for row in rows)
                  else 'ambiguous_original_invocation')
    elif not rows:
        status = ('identity_evidence_unavailable' if any(row.get('identity_gap') for row in similar)
                  else 'scope_mismatch' if similar else 'original_invocation_missing')
    else:
        status = {'passed': 'original_passed', 'skipped': 'original_skipped',
                  'failure': 'original_failed', 'error': 'original_failed'}.get(rows[0]['status'], 'original_not_completed')
        verdict = {'passed': 'passed', 'skipped': 'skipped', 'failure': 'failed', 'error': 'failed'}.get(
            rows[0]['status'], 'not_completed')
        if not rows[0]['scope_identity_verified']:
            status = f'method_{verdict}_identity_unverified'
        elif not rows[0]['execution_mode_verified']:
            status = f'method_{verdict}_execution_mode_unverified'
    return evidence | {
        'status': status, 'contains_repair': True, 'cases': rows, 'other_method_rows': len(similar),
        'identity_evidence_gaps': sorted({row['identity_gap'] for row in rows + similar if row.get('identity_gap')}),
        'job_binding_evidence': reference.get('job_binding_evidence'),
    }


def planned_references(db, repo, repository, repair, case, run_records):
    if 'planned_runs' in case:
        return case['planned_runs']
    original = run_row(db, repository, case['original'])
    if not original or not original['started_at']:
        return []
    for row in db.execute(LATER_RUNS_QUERY, (repository, original['started_at'])):
        reference = dict(row)
        run = run_row(db, repository, reference)
        if (run and planned_run(db, repository, run, run_records)
                and (planned_lane(run) == 'legacy' or case['selector'].get('planned_lane') == planned_lane(run))
                and includes_repair(repo, repair, tested_sha(run)) is True):
            return [reference]
    return []


def route(findings, *, failure_observed=False, test_started=True):
    confirmed = [item for item in findings if item.get('confidence') == 'confirmed' and item.get('evidence')]
    kinds = {item['kind'] for item in confirmed}
    if len(kinds) != 1 or not kinds <= CAUSE_ROUTES.keys():
        return {'category': 'pending_attribution', 'suggested_owner': 'evidence_review'}
    kind = next(iter(kinds))
    if (kind == 'preflight_blocker' and test_started is not False) or (
            kind != 'preflight_blocker' and not failure_observed):
        return {'category': 'pending_attribution', 'suggested_owner': 'evidence_review'}
    category, suggested_owner = CAUSE_ROUTES[kind]
    return {'category': category, 'suggested_owner': suggested_owner}


def issue_report(db, repo, specification, run_records):
    repository, repair = specification['repository'], specification['repair_merge_sha']
    cases = []
    for case in specification['cases']:
        original = read_original(db, repo, repository, case)
        attribution = route(case.get('findings', []), failure_observed=original.get('causal_observation_verified', False))
        acceptance = [read_acceptance(db, repo, repository, repair, case['selector'], ref, run_records)
                      for ref in planned_references(db, repo, repository, repair, case, run_records)]
        original_run = run_row(db, repository, case['original'])
        for item in acceptance:
            if not item.get('contains_repair'):
                continue
            planned = run_row(db, repository, item)
            if not original_run or not original_run['started_at'] or not planned or not planned['started_at']:
                item['status'] = 'planned_timeline_unverified'
            elif planned['started_at'] <= original_run['started_at']:
                item['status'] = 'planned_attempt_not_after_original'
        gaps = list(case.get('evidence_gaps', []))
        gaps.extend(f'Original identity evidence unavailable: {gap}.'
                    for gap in original.get('identity_evidence_gaps', []))
        reviews = list(case.get('manual_confirmation', []))
        if original['status'] != 'observed_failure':
            gaps.append('The original method failure is observed, but its fixture identity is unverified.'
                        if original.get('causal_observation_verified')
                        else 'The original failure is missing or its invocation cannot be resolved.')
            for item in acceptance:
                if item['status'] == 'original_passed':
                    item['status'] = 'matching_scope_passed_original_unverified'
        if original.get('cases') and not original['execution_mode_verified']:
            gaps.append('The original invocation has no per-case execution-mode evidence.')
            for item in acceptance:
                if item['status'] == 'original_passed':
                    item['status'] = 'method_passed_execution_mode_unverified'
        if not acceptance:
            gaps.append('No planned acceptance attempt is listed in the review scope.')
        for item in acceptance:
            if item['status'] != 'original_passed':
                gaps.append(f"Planned attempt {item['run']}/{item['attempt']}: {item['status']}.")
        if attribution['category'] == 'pending_attribution':
            reviews.append('Confirm the original cause before closing attribution or broadening the repair.')
        if not acceptance or any(item['status'] != 'original_passed' for item in acceptance):
            reviews.append('Resolve the planned acceptance evidence gap before accepting this scope.')
        cases.append({
            'selector': case['selector'], 'original': original, 'attribution': attribution,
            'findings': case.get('findings', []), 'planned_acceptance': acceptance,
            'evidence_gaps': gaps, 'manual_confirmation': reviews,
        })

    blockers = [
        blocker | {'attribution': route(blocker['findings'], test_started=blocker.get('test_started'))}
        for blocker in specification.get('preflight_observations', [])
    ]
    passed = sum(bool(case['planned_acceptance']) and all(
        attempt['status'] == 'original_passed' for attempt in case['planned_acceptance']) for case in cases)
    methods_passed = sum(bool(case['planned_acceptance']) and all(
        attempt['status'] in ('original_passed', 'method_passed_execution_mode_unverified',
                              'matching_scope_passed_original_unverified', 'method_passed_identity_unverified')
        for attempt in case['planned_acceptance']) for case in cases)
    return {
        'issue': specification['issue'], 'repair_merge_sha': repair, 'repair_pr': specification['repair_pr'],
        'attribution_summary': dict(Counter(case['attribution']['category'] for case in cases)),
        'attribution_basis': 'supplied_causal_findings',
        'planned_originals_passed': passed, 'planned_methods_passed': methods_passed, 'originals_in_scope': len(cases),
        'cases': cases, 'preflight_observations': blockers,
        'note': ('Acceptance is method-scoped. Batch conclusion and original attribution remain independent. '
                 'Explicit and automatic planned attempts must start after the original run.'),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--repo', type=Path, default=Path.cwd(), help='Git repository containing the tested revisions')
    parser.add_argument('--archive', type=Path, required=True, help='Existing read-only Nightly SQLite evidence archive')
    parser.add_argument('--scope', type=Path, required=True, help='JSON issue scope and causal evidence with source links')
    parser.add_argument('--run-records', type=Path, help='Archived repository and GitHub run API records for plan provenance')
    args = parser.parse_args()
    scope = json.loads(args.scope.read_text())
    records_content = args.run_records.read_bytes() if args.run_records else b'[]'
    records = json.loads(records_content)
    run_records = {}
    for record in records:
        metadata = record['run']
        key = (record['repository']['full_name'], str(metadata['id']), metadata['run_attempt'])
        if key in run_records:
            raise ValueError('Duplicate archived run identity.')
        run_records[key] = record
    uri = 'file:' + quote(str(args.archive.resolve())) + '?mode=ro'
    with sqlite3.connect(uri, uri=True) as db:
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA query_only=ON')
        report = {'mode': 'report_only', 'run_records_sha256': hashlib.sha256(records_content).hexdigest(),
                  'issues': [issue_report(db, args.repo, issue, run_records) for issue in scope['issues']]}
        print(json.dumps(report, sort_keys=True, indent=2, ensure_ascii=False))


if __name__ == '__main__':
    main()
