#!/usr/bin/env python3
"""Read archived Nightly evidence and report failure routing and original-case acceptance."""

import argparse
from collections import Counter
import json
from pathlib import Path
import re
import sqlite3
import subprocess
from urllib.parse import quote


CAUSE_ROUTES = {
    'product_contract_violation': ('product', 'product_owner'),
    'test_contract_mismatch': ('test', 'test_owner'),
    'preflight_blocker': ('environment', 'ci_or_dependency_owner'),
}
SHA = re.compile(r'[a-f0-9]{40}')
INVOCATION_INDEX = re.compile(r'\[(\d+)\]$')
RUN_QUERY = """
    SELECT a.*, c.workflow, c.lane, c.root_run, c.parent_run, c.scheduled_root,
           c.tested_sha, c.profile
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
    result = subprocess.run(['git', '-C', str(repo), 'show', f'{sha}:{path}'],
                            text=True, capture_output=True, timeout=30)
    return result.stdout if result.returncode == 0 else None


def includes_repair(repo, repair, tested):
    if not (SHA.fullmatch(repair) and SHA.fullmatch(tested)):
        return None
    result = subprocess.run(['git', '-C', str(repo), 'merge-base', '--is-ancestor', repair, tested],
                            capture_output=True, timeout=30)
    return {0: True, 1: False}.get(result.returncode)


def run_row(db, repository, reference):
    row = db.execute(RUN_QUERY, (repository, str(reference['run']), reference['attempt'])).fetchone()
    return dict(row) if row else None


def tested_sha(run):
    if run['tested_sha']:
        return run['tested_sha'] if run['tested_sha'] == run['sha'] else ''
    return run['sha']


def planned_run(db, repository, run):
    if run['attempt'] != 1 or not run['completed_at'] or not tested_sha(run):
        return False
    if run['event'] == 'schedule':
        return run['profile'] in (None, 'legacy', 'full') and (
            run['lane'] is None or run['lane'] in ('legacy', 'feature') and run['scheduled_root'] == 1)
    if not (run['event'] == 'workflow_run' and run['lane'] == 'basic' and run['profile'] == 'full'
            and run['scheduled_root'] == 1 and run['root_run'] and run['parent_run'] == run['root_run']):
        return False
    root = run_row(db, repository, {'run': run['root_run'], 'attempt': 1})
    return bool(root and root['event'] == 'schedule' and root['lane'] == 'feature'
                and root['profile'] == 'full' and root['scheduled_root'] == 1 and root['completed_at']
                and root['plan_date'] == run['plan_date'] and tested_sha(root) == tested_sha(run))


def job_family(key):
    if key.startswith(('connector-results-', 'connector-failure-')):
        return 'real_connectors'
    if key.startswith(('reactor-regression-results-', 'reactor-regression-failure-')):
        return 'reactor'
    return None


def signature_matches(repo, sha, row, scope):
    if not row['semantic_known'] or job_family(row['job_key']) != scope['family']:
        return None
    binding = scope['binding']
    if binding == 'published_markers':
        return 'junit_parameters_and_execution_marker' if (
            row['parameter_key'] == scope['parameter_key'] and row['execution_mode'] == scope['execution_mode']
        ) else None

    source = object_text(repo, sha, scope['source'])
    if not source or not all(marker in source for marker in scope.get('fixture_markers', [])):
        return None
    method = re.escape(scope['method'].split('(')[0])
    if binding == 'fixed_fixture':
        # An empty archive field alone does not establish a non-parameterized invocation.
        declaration = rf'@Test\b(?:(?!\bvoid\b|@ParameterizedTest)[^{{}}])*\bvoid\s+{method}\s*\(\s*\)'
        if (row['raw_name'] == scope['method'] and not row['parameter_key'] and not row['execution_mode']
                and re.search(declaration, source)):
            return 'unparameterized_junit_and_fixed_fixture_source'
        return None

    if binding == 'tiers_enum':
        ordinal = INVOCATION_INDEX.search(row['raw_name'])
        declaration = (
            rf'@ParameterizedTest\s*@EnumSource\(Tiers\.class\)\s*'
            rf'(?:public\s+)?void\s+{method}\s*\(\s*Tiers\s+\w+\s*\)'
        )
        enum_source = object_text(repo, sha, scope['enum_source'])
        if not ordinal or not re.search(declaration, source) or not enum_source:
            return None
        match = re.search(
            r'enum\s+Tiers\s*\{\s*(?:/\*.*?\*/\s*)?((?:\w+\s*\([^();]*\)\s*,?\s*)+);',
            enum_source, re.S,
        )
        if not match:
            return None
        modes = re.findall(r'(\w+)\s*\(', match[1])
        index = int(ordinal[1]) - 1
        if 0 <= index < len(modes) and modes[index] == scope['execution_mode']:
            if row['execution_mode'] and row['execution_mode'] != modes[index]:
                return None
            return 'junit_invocation_index_and_enum_order_at_tested_sha'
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
                    and Path(row['report_key']).name == expected_report):
                similar.append(row)
                continue
        basis = signature_matches(repo, tested_sha(run), row, target)
        if basis:
            url = f"https://github.com/{repository}/actions/runs/{run['run']}/attempts/{run['attempt']}"
            if row['github_job_id']:
                url = f"https://github.com/{repository}/actions/runs/{run['run']}/job/{row['github_job_id']}"
            rows.append(row | {'identity_basis': basis, 'url': url,
                               'module_basis': 'archive' if row['archived_module'] else 'pinned_job_and_report'})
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
    return {
        'run': run['run'], 'attempt': run['attempt'], 'tested_sha': tested_sha(run),
        'status': status, 'cases': rows, 'other_method_rows': len(similar),
    }


def read_acceptance(db, repo, repository, repair, target, reference):
    evidence = {'run': str(reference['run']), 'attempt': reference['attempt']}
    run = run_row(db, repository, reference)
    if run is None:
        return evidence | {'status': 'missing_archive'}
    sha = tested_sha(run)
    evidence |= {'tested_sha': sha, 'event': run['event'], 'run_conclusion': run['conclusion']}
    if not planned_run(db, repository, run):
        return evidence | {'status': 'not_a_confirmed_planned_attempt'}
    contains_fix = includes_repair(repo, repair, sha)
    if contains_fix is not True:
        return evidence | {'status': 'repair_not_in_tested_sha' if contains_fix is False else 'repair_ancestry_unknown'}

    rows, similar = case_rows(db, repo, repository, run, target, reference)
    if reference.get('job_id') and not reference.get('job_binding_evidence'):
        return evidence | {'status': 'missing_job_binding_evidence'}
    if len(rows) > 1:
        status = 'ambiguous_original_invocation'
    elif not rows:
        status = 'scope_mismatch' if similar else 'original_invocation_missing'
    else:
        status = {'passed': 'original_passed', 'skipped': 'original_skipped',
                  'failure': 'original_failed', 'error': 'original_failed'}.get(rows[0]['status'], 'original_not_completed')
    return evidence | {
        'status': status, 'contains_repair': True, 'cases': rows, 'other_method_rows': len(similar),
        'job_binding_evidence': reference.get('job_binding_evidence'),
    }


def planned_references(db, repo, repository, repair, case):
    if 'planned_runs' in case:
        return case['planned_runs']
    original = run_row(db, repository, case['original'])
    if not original or not original['started_at']:
        return []
    for row in db.execute(LATER_RUNS_QUERY, (repository, original['started_at'])):
        reference = dict(row)
        run = run_row(db, repository, reference)
        if run and planned_run(db, repository, run) and includes_repair(repo, repair, tested_sha(run)) is True:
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


def issue_report(db, repo, specification):
    repository, repair = specification['repository'], specification['repair_merge_sha']
    cases = []
    for case in specification['cases']:
        original = read_original(db, repo, repository, case)
        attribution = route(case.get('findings', []), failure_observed=original['status'] == 'observed_failure')
        acceptance = [read_acceptance(db, repo, repository, repair, case['selector'], ref)
                      for ref in planned_references(db, repo, repository, repair, case)]
        gaps = list(case.get('evidence_gaps', []))
        reviews = list(case.get('manual_confirmation', []))
        if original['status'] != 'observed_failure':
            gaps.append('The original failure is missing or its invocation cannot be resolved.')
            for item in acceptance:
                if item['status'] == 'original_passed':
                    item['status'] = 'matching_scope_passed_original_unverified'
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
    return {
        'issue': specification['issue'], 'repair_merge_sha': repair, 'repair_pr': specification['repair_pr'],
        'attribution_summary': dict(Counter(case['attribution']['category'] for case in cases)),
        'planned_originals_passed': passed, 'originals_in_scope': len(cases),
        'cases': cases, 'preflight_observations': blockers,
        'note': 'Acceptance is method-scoped. Batch conclusion and original attribution remain independent.',
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--repo', type=Path, default=Path.cwd(), help='Git repository containing the tested revisions')
    parser.add_argument('--archive', type=Path, required=True, help='Existing read-only Nightly SQLite evidence archive')
    parser.add_argument('--scope', type=Path, required=True, help='JSON issue scope and causal evidence with source links')
    args = parser.parse_args()
    scope = json.loads(args.scope.read_text())
    uri = 'file:' + quote(str(args.archive.resolve())) + '?mode=ro'
    with sqlite3.connect(uri, uri=True) as db:
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA query_only=ON')
        report = {'mode': 'report_only', 'issues': [issue_report(db, args.repo, issue) for issue in scope['issues']]}
        print(json.dumps(report, sort_keys=True, indent=2, ensure_ascii=False))


if __name__ == '__main__':
    main()
