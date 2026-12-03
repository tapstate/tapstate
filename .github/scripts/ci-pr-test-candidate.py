#!/usr/bin/env python3
"""Compare a read-only PR test candidate with the existing CI shard plan."""

import argparse
import ast
from collections import Counter, deque
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import re
import subprocess
import tempfile
from types import SimpleNamespace


RULE_REVISION = '2026-12-03-r7'
JAVA_PROBE = Path(__file__).resolve().with_name('JavaTestImpact.java')
CLASSIFICATION = JAVA_PROBE.parent.parent / 'ci-test-classification.candidate.json'
BENCHMARK_COMMAND = 'python3 -B -m unittest discover -s benchmarks/src/test'
SHA = re.compile(r'[0-9a-f]{40}')
HUNK = re.compile(r'^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@', re.M)
JAVA_TEST = re.compile(r'(?:Test.*|.*(?:Tests?|TestCase|IT|ITCase)|IT.*)\.java')
BENCHMARK_TEST = re.compile(r'benchmarks/src/test/(?:[^/]+/)*test_[^/]+\.py')
PACKAGE = re.compile(r'^\s*package\s+([\w$]+(?:\s*\.\s*[\w$]+)*)\s*;')
JAVA_COMMENTS = re.compile(r'//[^\n]*|/\*[\s\S]*?\*/')


def git(root, *args):
    return subprocess.check_output(
        ['git', '-C', str(root), *args], text=True, stderr=subprocess.PIPE, timeout=30)


def source(root, sha, path):
    return git(root, 'show', f'{sha}:{path}')


def is_pr_merge(parents, head):
    return (isinstance(parents, list) and len(parents) == 2
            and isinstance(parents[0], str) and SHA.fullmatch(parents[0]) is not None
            and parents[1] == head)


def resolve_inputs(root, event, baseline):
    if event.get('event') != 'pull_request' or event.get('event_payload_complete') is not True:
        raise ValueError('A complete pull-request event receipt is required.')
    pr = event['pull_request']
    base, head = pr['base_sha'], pr['head_sha']
    checkout, tree = event['checkout_sha'], event['checkout_tree']
    if not all(isinstance(value, str) and SHA.fullmatch(value) for value in (base, head, checkout, tree)):
        raise ValueError('Expected full hexadecimal PR, checkout, and tree identities.')
    if baseline['source_sha'] != checkout or baseline['selection'] != 'fast-reactor':
        raise ValueError('Baseline must be the fast-reactor plan for this exact checkout.')

    merge_bases = git(root, 'merge-base', '--all', base, head).split()
    if len(merge_bases) != 1:
        raise ValueError('A unique PR merge base is required.')
    recorded_parents = event.get('checkout_parents')
    try:
        headers = git(root, 'cat-file', 'commit', checkout).split('\n\n', 1)[0]
    except subprocess.CalledProcessError:
        if not is_pr_merge(recorded_parents, head):
            raise ValueError('Archived checkout has no verified merge parents for the PR head.') from None
        if git(root, 'rev-parse', f'{head}^{{tree}}').strip() != tree:
            raise ValueError('Archived checkout cannot be read and its tree differs from PR head.') from None
        parents = recorded_parents
        read_sha = head
        checkout_evidence = 'archived_checkout_tree_equals_head_tree'
    else:
        parents = [line[7:] for line in headers.splitlines() if line.startswith('parent ')]
        if checkout != head and not is_pr_merge(parents, head):
            raise ValueError('The tested commit is neither PR head nor the PR merge checkout.')
        if 'checkout_parents' in event and parents != recorded_parents:
            raise ValueError('Checkout parents differ from the event receipt.')
        if git(root, 'rev-parse', f'{checkout}^{{tree}}').strip() != tree:
            raise ValueError('Checkout tree differs from the event receipt.')
        read_sha = checkout
        checkout_evidence = 'checkout_commit'
    return {
        'number': pr['number'], 'base': base, 'head': head, 'merge_base': merge_bases[0],
        'checkout_base': parents[0] if checkout != head else None,
        'tested_checkout': checkout, 'tested_tree': tree, 'source_read_sha': read_sha,
        'checkout_evidence': checkout_evidence,
    }


def materialize_tracked_sources(root, sha, snapshot, policy_paths):
    sources = []
    for entry in git(root, 'ls-tree', '-rz', sha).split('\0'):
        if not entry:
            continue
        fields, path = entry.split('\t', 1)
        if not (path == 'pom.xml' or path.endswith('/pom.xml') or '/src/test/java/' in path
                or path.startswith('e2e/examples/') or path in policy_paths):
            continue
        mode, kind, oid = fields.split()
        relative = Path(path)
        if relative.is_absolute() or '..' in relative.parts or kind != 'blob' or mode not in {'100644', '100755'}:
            raise ValueError(f'Unsupported baseline source path: {path}')
        sources.append((oid, snapshot / relative))
    result = subprocess.run(['git', '-C', str(root), 'cat-file', '--batch'],
                            input=''.join(f'{oid}\n' for oid, _ in sources).encode('ascii'),
                            capture_output=True, check=True, timeout=45)
    with io.BytesIO(result.stdout) as blobs:
        for oid, target in sources:
            fields = blobs.readline().decode('ascii').split()
            if len(fields) != 3 or fields[:2] != [oid, 'blob'] or not fields[2].isdigit():
                raise ValueError('Git did not return the expected tracked baseline blob.')
            length = int(fields[2])
            content = blobs.read(length)
            if len(content) != length or blobs.read(1) != b'\n':
                raise ValueError('Git returned an incomplete tracked baseline blob.')
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content)


def baseline_evidence(root, inputs, baseline):
    """Rediscover source independently using the trusted current shard reader."""
    spec = importlib.util.spec_from_file_location('candidate_shards', JAVA_PROBE.with_name('_ci-shards.py'))
    shards = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(shards)
    expected = baseline['expected']
    shards.require(baseline['schema'] == 1, 'unsupported baseline schema')
    shards.require(baseline['cohort_hash'] == shards.cohort(expected), 'invalid baseline cohort hash')
    shards.require(len({shards.key(test) for test in expected}) == len(expected), 'duplicate baseline selector')
    actual = [test for shard in baseline['shards'] for test in shard['tests']]
    shards.require(Counter(shards.key(test) for test in actual) == Counter(shards.key(test) for test in expected),
                   'baseline shard union differs from expected selectors')
    shards.require(len({shard['id'] for shard in baseline['shards']}) == len(baseline['shards']),
                   'duplicate baseline shard ID')
    for shard in baseline['shards']:
        shards.require(shard['required_exec'] == shards.execs(shard['tests']), 'invalid baseline coverage manifest')
    with tempfile.TemporaryDirectory(prefix='pr-baseline-source-') as directory:
        snapshot = Path(directory).resolve()
        materialize_tracked_sources(root, inputs['source_read_sha'], snapshot,
                                    {shards.FAST_TESTS_PATH, shards.FAST_LAYOUT_PATH})
        discovered = shards.fast_tests(snapshot, shards.discover(snapshot))
        shards.require(shards.cohort(discovered) == baseline['cohort_hash'],
                       'baseline differs from independently discovered fast selection')
        shards.require(shards.cloud_input_metadata(discovered) == shards.cloud_input_metadata(expected)
                       == shards.cloud_input_metadata(actual), 'baseline Cloud input metadata differs')
        layout, binding = shards.layout_config(SimpleNamespace(), snapshot, shards.FAST_LAYOUT_PATH)
        shards.require(baseline['layout'] == layout and baseline['layout_source'] == binding,
                       'baseline layout binding differs from source')
        shards.matrix(baseline)
    return {'status': 'source_rediscovered', 'selectors': len(expected),
            'source_read_sha': inputs['source_read_sha'], 'cohort_hash': baseline['cohort_hash']}


def changed_paths(root, left, right):
    tokens = git(root, 'diff', '--no-renames', '--name-status', '-z', left, right, '--').split('\0')
    if len(tokens) % 2 != 1 or tokens[-1]:
        raise ValueError('Unexpected Git path list.')
    return list(zip(tokens[0:-1:2], tokens[1:-1:2]))


def line_changes(root, left, right, path):
    patch = git(root, '--literal-pathspecs', 'diff', '--no-ext-diff', '--no-textconv',
                '--unified=0', left, right, '--', path)
    lines, previous_lines = set(), set()
    deletion_only = False
    for match in HUNK.finditer(patch):
        previous_start, previous_count = int(match[1]), int(match[2] or 1)
        start, count = int(match[3]), int(match[4] or 1)
        deletion_only |= count == 0
        lines.update(range(start, start + count))
        previous_lines.update(range(previous_start, previous_start + previous_count))
    return lines, previous_lines, deletion_only


def java_test_kind(path):
    name = Path(path).stem
    return 'it' if name.startswith('IT') or name.endswith(('IT', 'ITCase')) else 'unit'


def java_identity(path, code):
    # Unicode translation precedes Java tokenization, including comment parsing.
    # The textual identity reader cannot safely establish that translation.
    if re.search(r'\\u+[0-9a-fA-F]{4}', code):
        return None
    module, _, _ = path.partition('/src/test/java/')
    name = Path(path).stem
    declaration = JAVA_COMMENTS.sub(' ', code).lstrip()
    package = PACKAGE.match(declaration)
    if package:
        name = re.sub(r'\s+', '', package[1]) + '.' + name
    elif re.match(r'package\b', declaration):
        return None
    return {'module': module, 'kind': java_test_kind(path), 'class': name}


def selector_key(test):
    return tuple(test.get(field, '') for field in ('module', 'kind', 'class', 'example', 'method'))


def as_candidate(test, path, rule, reason):
    return test | {
        'path': path, 'assignment_source': 'auto', 'rule_id': rule,
        'rule_revision': RULE_REVISION, 'reason': reason,
    }


def unresolved_java_identity(path, gaps, fallbacks):
    reason = 'The Java package declaration could not be resolved.'
    gaps.append({'path': path, 'reason': reason})
    fallbacks.append({'scope': 'affected_java_modules_and_connector_scenarios',
                      'changed_path': path, 'modules': [path.partition('/src/')[0]],
                      'module_scope': 'known_source_module',
                      'required_execution_contexts': ['existing_reactor', 'existing_real_connector_profiles'],
                      'reason': reason + ' Retain module coverage even when no valid class selector can be emitted.'})


def java_candidates(java, path, code, lines, *, previous_code=None, previous_lines=()):
    with tempfile.TemporaryDirectory(prefix='pr-test-impact-') as tmp:
        java_source = Path(tmp, Path(path).name)
        java_source.write_text(code, encoding='utf-8')
        command = [java, str(JAVA_PROBE), str(java_source)]
        if previous_code is not None:
            previous_source = Path(tmp, 'previous', java_source.name)
            previous_source.parent.mkdir()
            previous_source.write_text(previous_code, encoding='utf-8')
            command += [str(previous_source), ','.join(str(line) for line in sorted(previous_lines))]
        result = subprocess.run(command, text=True, check=True,
                                input=''.join(f'{line}\n' for line in sorted(lines)),
                                capture_output=True, timeout=45)
    seeds = []
    methods = []
    for row in result.stdout.splitlines():
        fields = row.split('\t')
        if fields[0] == 'fallback':
            return [], [], fields[1]
        if fields[0] == 'seeds':
            seeds = fields[1].split(',') if fields[1] else []
        elif fields[0] == 'test' and fields[2] == 'true':
            methods.append(fields[1])
    reason = '' if methods else 'No supported test method could be tied to the changed Java source.'
    return methods, seeds, reason


def python_symbols(code, lines, *, tests=False):
    module = ast.parse(code)
    functions = []
    for node in module.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            functions.append((node.name, node))
        elif tests and isinstance(node, ast.ClassDef) and any(
                (isinstance(base, ast.Name) and base.id == 'TestCase')
                or (isinstance(base, ast.Attribute) and base.attr == 'TestCase') for base in node.bases):
            for method in node.body:
                if isinstance(method, (ast.FunctionDef, ast.AsyncFunctionDef)) and method.name.startswith('test'):
                    functions.append((f'{node.name}.{method.name}', method))
    covered = set()
    impacted = set()
    references = {}
    for name, node in functions:
        first = min([node.lineno, *(decorator.lineno for decorator in node.decorator_list)])
        intersection = {line for line in lines if first <= line <= node.end_lineno}
        if intersection:
            covered.update(intersection)
            impacted.add(name)
        references[name] = {
            child.id if isinstance(child, ast.Name) else child.attr
            for child in ast.walk(node) if isinstance(child, (ast.Name, ast.Attribute))
        }
    # A boundary outside an identified function may affect every owner in the suite.
    unresolved = lines - covered
    return impacted, references, unresolved


def callers_of(symbols, references):
    affected = set(symbols)
    while True:
        callers = {name for name, used in references.items() if used & affected}
        if callers <= affected:
            return affected
        affected.update(callers)


def java_fixture_inputs(code):
    inputs = []
    if '@RequiresDocker' in code:
        inputs.append('docker')
    if '@RequiresCloudReleaseInputs' in code or 'CloudConnectorTestInputs.' in code:
        inputs.append('cloud_release_connector_inputs')
    return inputs


def referenced_java_sources(root, tested, path):
    symbol = Path(path).stem
    if not re.fullmatch(r'[A-Za-z_$][\w$]*', symbol) or symbol in {'package-info', 'module-info'}:
        return []
    try:
        found = git(root, 'grep', '-l', '-z', '-w', '-F', '-e', symbol, tested, '--',
                    ':(glob)**/src/test/java/**/*.java', ':(glob)**/src/main/java/**/*.java')
    except subprocess.CalledProcessError as error:
        if error.returncode != 1:
            raise
        return []
    paths = [entry.removeprefix(tested + ':') for entry in found.split('\0') if entry]
    return [test for test in paths if test != path]


def fixture_consumers(root, tested, path):
    pending = deque([path])
    seen = {path}
    tests = set()
    searched = 0
    while pending and searched < 128:
        current = pending.popleft()
        searched += 1
        for consumer in referenced_java_sources(root, tested, current):
            if consumer in seen:
                continue
            seen.add(consumer)
            pending.append(consumer)
            if '/src/test/java/' in consumer and JAVA_TEST.fullmatch(Path(consumer).name):
                tests.add(consumer)
    return sorted(tests), not pending


def has_benchmark_discovery(workflow, *, pr_fast_reactor=False):
    # Recognize the direct run step in the checked-in catalog job. Other YAML
    # forms are unknown until their execution can be established independently.
    in_catalog = in_steps = False
    job_enabled = True
    global_root, job_root = True, None
    top_level = ''
    steps = []
    current = None

    def enabled(expression):
        expression = expression.strip()
        if expression.startswith('${{') and expression.endswith('}}'):
            expression = expression[3:-2].strip()
        return expression == 'true' or (pr_fast_reactor and expression in {
            '!inputs.release-sonar', "needs.shard-plan.outputs.docs-only != 'true'"})

    def workspace_root(value):
        value = value.strip()
        if len(value) > 1 and value[0] in "'\"" and value[-1] == value[0]:
            value = value[1:-1]
        return value in {'.', '${{ github.workspace }}'}

    direct_run = re.compile(
        r"""(?:        |      - )run:[ \t]+(?P<quote>['"]?)"""
        + re.escape(BENCHMARK_COMMAND) + r'(?P=quote)(?:[ \t]+#.*)?[ \t]*'
    )
    for line in workflow.splitlines():
        section = re.match(r'^([\w-]+):', line)
        if section:
            top_level = section[1]
            in_catalog = in_steps = False
        directory = re.fullmatch(r'\s+working-directory:[ \t]*(.*)', line)
        if directory and top_level == 'defaults':
            # An outer default can change the meaning of the relative suite path.
            global_root = workspace_root(directory[1])
        if top_level == 'jobs' and re.match(r'^  [^ #]', line):
            in_catalog = line.rstrip() == '  catalog-scripts:'
            in_steps = False
        if in_catalog and re.match(r'^    [^ #]', line):
            in_steps = line.rstrip() == '    steps:'
            if line.startswith('    if:'):
                job_enabled &= enabled(line.partition('if:')[2])
        if in_steps and line.startswith('      - '):
            current = {'run': False, 'enabled': True, 'root': None}
            steps.append(current)
        if in_steps and current is not None:
            condition = re.fullmatch(r'(?:        |      - )if:[ \t]*(.*)', line)
            if condition:
                current['enabled'] &= enabled(condition[1])
            current['run'] |= bool(direct_run.fullmatch(line))
            if directory:
                current['root'] = workspace_root(directory[1])
        elif in_catalog and directory:
            job_root = workspace_root(directory[1])
    default_root = global_root if job_root is None else job_root
    return job_enabled and any(step['run'] and step['enabled']
                               and (default_root if step['root'] is None else step['root']) for step in steps)


def benchmark_package_path_present(root, tested, path):
    parent = Path(path).parent
    boundary = Path('benchmarks/src/test')
    while parent != boundary:
        if boundary not in parent.parents:
            return False
        try:
            source(root, tested, (parent / '__init__.py').as_posix())
        except subprocess.CalledProcessError:
            return False
        parent = parent.parent
    return True


def analyze(root, inputs, baseline, java):
    before, head, tested = (inputs[key] for key in ('merge_base', 'head', 'source_read_sha'))
    changed = changed_paths(root, before, head)
    merged_changes = set(path for _, path in changed_paths(root, head, tested)) if head != tested else set()
    candidates, gaps, fallbacks = [], [], []
    python_tests, python_production = {}, {}
    java_consumers = {}
    suite_present = has_benchmark_discovery(source(root, tested, '.github/workflows/ci.yml'),
                                           pr_fast_reactor=bool(inputs.get('number'))
                                           and baseline.get('selection') == 'fast-reactor')
    benchmark_fallback = False
    for status, path in changed:
        benchmark_fallback |= path.startswith('benchmarks/src/test/') or (
            path.startswith('benchmarks/') and path.endswith('.py'))
        if status not in ('A', 'M') or path in merged_changes:
            gaps.append({'path': path, 'reason': 'Deletion or merge-adjusted source needs broader impact review.'})
            continue
        if path.startswith('e2e/examples/') and path.endswith('.e2e.yml'):
            identity = {'module': 'e2e', 'kind': 'it', 'class': 'io.tapstate.e2e.PublishedExamplesIT',
                        'example': path.removeprefix('e2e/')}
            candidates.append(as_candidate(identity, path, 'P-BOUNDARY', 'The published scenario itself changed.')
                              | {'required_execution_modes': ['IN_PROCESS', 'REAL_PROCESS']})
            gaps.append({'path': path, 'reason': 'Retain the scenario execution modes and existing connector prerequisites.'})
            continue
        if not (path.endswith('.java') or path.startswith('benchmarks/') and path.endswith('.py')):
            gaps.append({'path': path, 'reason': 'No source impact rule for this change.'})
            continue

        is_java_test = '/src/test/java/' in path and bool(JAVA_TEST.fullmatch(Path(path).name))
        is_java_source = path.endswith('.java') and ('/src/main/java/' in path or '/src/test/java/' in path)
        if is_java_source:
            consumers, complete = fixture_consumers(root, tested, path)
            for consumer in consumers:
                java_consumers.setdefault(consumer, []).append(path)
        else:
            consumers, complete = [], True
        if is_java_source and (consumers or not complete or not is_java_test):
            integration = [consumer for consumer in consumers if java_test_kind(consumer) == 'it']
            fallbacks.append({
                'scope': 'affected_java_modules_and_connector_scenarios',
                'changed_path': path,
                'modules': sorted({consumer.partition('/src/test/java/')[0] for consumer in consumers}
                                  | {path.partition('/src/')[0]}),
                'integration_sources': integration,
                'module_scope': 'unknown',
                'unresolved_scope': 'all_java_modules_and_connector_scenarios',
                'required_execution_contexts': ['existing_reactor', 'existing_real_connector_profiles'],
                'reason': 'Keep related module and connector coverage; existing fast CI may omit these scenarios.',
            })
            gaps.append({'path': path, 'scope': 'transitive_java_consumers',
                         'reason': ('Reflection and indirect consumers cannot be established by lexical matching.'
                                    if complete else 'Consumer traversal reached its bound; module and connector fallback is required.')})
        code = source(root, tested, path)
        lines, previous_lines, deletion_only = line_changes(root, before, head, path)
        if is_java_test:
            identity = java_identity(path, code)
            if identity is None:
                unresolved_java_identity(path, gaps, fallbacks)
                continue
            methods, seeds = [], []
            reason = 'A new file or deletion-only hunk requires the whole class.'
            if lines and not deletion_only and status == 'M':
                try:
                    methods, seeds, reason = java_candidates(
                        java, path, code, lines, previous_code=source(root, before, path),
                        previous_lines=previous_lines,
                    )
                except (OSError, subprocess.SubprocessError, IndexError):
                    reason = 'The Java source parser was unavailable or could not resolve this file.'
            if methods:
                for method in methods:
                    if method in seeds:
                        rule, because = 'P-CHANGE', 'The supported test method overlaps changed source lines.'
                    else:
                        rule, because = 'P-FIXTURE', 'The test references a changed declaration through local dependencies.'
                    candidates.append(as_candidate(identity | {'method': method}, path, rule, because)
                                      | {'matched_declarations': seeds, 'required_inputs': java_fixture_inputs(code)})
                fallbacks.append({'scope': 'java_class', 'selector': identity,
                                  'reason': 'Use the whole class if method discovery or fixture scope cannot be confirmed.'})
            else:
                candidates.append(as_candidate(identity, path, 'P-FALLBACK', reason)
                                  | {'required_inputs': java_fixture_inputs(code)})
                gaps.append({'path': path, 'reason': reason, 'scope': 'java_class'})
        elif path.startswith('benchmarks/') and path.endswith('.py'):
            test_file = BENCHMARK_TEST.fullmatch(path)
            try:
                symbols, references, unresolved = python_symbols(code, lines, tests=bool(test_file))
            except SyntaxError:
                symbols, references, unresolved = set(), {}, lines
            if not suite_present or deletion_only or unresolved or not symbols:
                gaps.append({'path': path, 'reason': 'Python coverage cannot be narrowed to changed functions.',
                             'scope': 'benchmark_suite'})
            if test_file:
                python_tests[path] = {method: references[method] for method in symbols}
            elif path.startswith('benchmarks/src/test/'):
                gaps.append({'path': path, 'reason': 'Shared Python test input needs suite-level coverage.',
                             'scope': 'benchmark_suite'})
            else:
                python_production[path] = (symbols, callers_of(symbols, references))
        else:
            gaps.append({'path': path, 'reason': 'Production Java or a shared Java fixture needs dependency and boundary review.'})

    if merged_changes:
        gaps.append({'paths': sorted(merged_changes), 'reason': 'The tested merge tree also carries base changes.'})
    candidates = [test for test in candidates if test['path'] not in java_consumers]
    for path, dependencies in sorted(java_consumers.items()):
        code = source(root, tested, path)
        identity = java_identity(path, code)
        if identity is None:
            unresolved_java_identity(path, gaps, fallbacks)
            continue
        candidates.append(as_candidate(identity, path, 'P-BOUNDARY',
                                       'The Java test names a changed type or depends on a shared test fixture.')
                          | {'matched_source_paths': dependencies, 'required_inputs': java_fixture_inputs(code)})
    for path, symbols in python_tests.items():
        package_path_present = benchmark_package_path_present(root, tested, path)
        if any('.' in name for name in symbols):
            gaps.append({'path': path, 'scope': 'benchmark_suite',
                         'reason': ('The configured suite and package path do not prove per-case discovery or execution.'
                                    if package_path_present else
                                    'A parent package initializer is missing and no per-case evidence establishes discovery.')})
        for method, references in sorted(symbols.items()):
            qualified = path.removesuffix('.py').replace('/', '.') + '.' + method
            if '.' not in method:
                gaps.append({'path': path, 'reason': 'Module-level test execution is not mapped to unittest discovery.',
                             'scope': 'benchmark_suite'})
                continue
            matched = {
                item: {'changed_symbols': sorted(symbols), 'referenced_symbols': sorted(callers & references)}
                for item, (symbols, callers) in python_production.items() if callers & references
            }
            candidate = {'module': 'benchmarks', 'kind': 'python', 'class': qualified.rsplit('.', 1)[0],
                         'method': qualified.rsplit('.', 1)[1]}
            candidates.append(as_candidate(candidate, path, 'P-CHANGE', 'The unittest method overlaps changed lines.')
                              | {'matched_production_symbols': matched,
                                 'benchmark_package_path_present': package_path_present})
    for path, (symbols, _) in python_production.items():
        if symbols:
            gaps.append({'path': path, 'changed_symbols': sorted(symbols),
                         'reason': 'Changed unittest matches do not prove coverage of all production consumers.',
                         'scope': 'benchmark_suite'})
    if benchmark_fallback:
        fallbacks.append({'scope': 'benchmark_suite', 'command': BENCHMARK_COMMAND,
                          'reason': 'Preserve the discovery suite if production or fixture impact is not fully bounded.'})
    if not changed:
        gaps.append({'reason': 'No changed paths were available for candidate selection.'})
    fallbacks.append({'scope': 'existing_required_ci', 'reactor_selectors': len(baseline['expected']),
                      'reason': 'Retain existing CI when impact or independent coverage is uncertain.'})
    return candidates, changed, gaps, fallbacks, suite_present


def compare(baseline, candidates, suite_present, benchmark_run_count):
    expected = {selector_key(test): test for test in baseline['expected']}
    exact = {selector_key(test) for test in candidates if test['kind'] != 'python'}

    def contains(scope, selected):
        return scope[:3] == selected[:3] and all(
            not wide or wide == narrow for wide, narrow in zip(scope[3:], selected[3:])
        )

    differences = []
    for test in candidates:
        key = selector_key(test)
        if test['kind'] == 'python':
            relation = 'baseline_python_scope_unknown'
        elif key in expected:
            relation = 'same_selector'
        elif any(contains(old, key) for old in expected):
            relation = 'covered_by_existing_class'
        elif any(old[-1] and contains(key, old) for old in expected):
            relation = 'broader_than_existing_method_selection'
        elif any(contains(key, old) for old in expected):
            relation = 'broader_than_existing_example_selection'
        else:
            relation = 'missing_from_existing_reactor_plan'
        differences.append({'candidate': test, 'relation': relation})

    outside = [expected[old] for old in sorted(expected) if not any(
        old[:3] == new[:3] and all(not left or not right or left == right
                                 for left, right in zip(old[3:], new[3:]))
        for new in exact
    )]
    return {
        'candidate_relations': dict(Counter(item['relation'] for item in differences)),
        'candidate_comparison': differences,
        'baseline_reactor_selectors': len(expected),
        'baseline_reactor_selectors_outside_candidate_count': len(outside),
        'baseline_reactor_selectors_outside_candidate_scope': outside,
        'baseline_benchmark_suite': {
            'defined': suite_present,
            'command': BENCHMARK_COMMAND if suite_present else None,
            'historical_test_count': benchmark_run_count,
            'per_candidate_membership': 'unverified',
        },
        'note': 'Relations compare source selectors only; execution, coverage and semantic equivalence require independent evidence.',
    }


def annotate_nightly(candidates, classification):
    by_case = {
        (row['module'], row['class'], row.get('example')): {
            field: row[field] for field in ('nightly', 'level', 'assignment_source')
        } | {
            field: row[field] for field in ('execution_disposition', 'previous_assignment') if field in row
        }
        for row in classification['assignments']
    }
    for test in candidates:
        row = by_case.get((test['module'], test['class'], test.get('example')))
        if row:
            test['reviewed_nightly_candidate'] = row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--repo', type=Path, default=Path.cwd())
    parser.add_argument('--event-inputs', type=Path, required=True, help='CI event-input receipt')
    parser.add_argument('--baseline-plan', type=Path, required=True, help='Existing fast-reactor shards.json')
    parser.add_argument('--classification', type=Path, default=CLASSIFICATION,
                        help='Reviewed Nightly candidate used only to annotate matches')
    parser.add_argument('--benchmark-run-count', type=int, help='Optional historical discovery-suite count from its job report')
    parser.add_argument('--java', default='java', help='JDK launcher used only for syntax parsing')
    args = parser.parse_args()
    report = {'mode': 'report_only', 'rule_revision': RULE_REVISION}
    try:
        baseline_content = args.baseline_plan.read_bytes()
        report['baseline_plan_sha256'] = hashlib.sha256(baseline_content).hexdigest()
        baseline = json.loads(baseline_content)
        event = json.loads(args.event_inputs.read_text())
        if not isinstance(event, dict) or not isinstance(baseline, dict):
            raise ValueError('Event and baseline inputs must be JSON objects.')
        inputs = resolve_inputs(args.repo, event, baseline)
        report['inputs'] = inputs
        report['baseline_evidence'] = baseline_evidence(args.repo, inputs, baseline)
        candidates, changed, gaps, fallbacks, suite_present = analyze(args.repo, inputs, baseline, args.java)
    except (ValueError, KeyError, TypeError, OSError, subprocess.SubprocessError) as error:
        report['candidate_analysis'] = {'status': 'unavailable', 'reason': str(error)}
        candidates, changed, suite_present = [], [], False
        report.setdefault('baseline_evidence', {'status': 'unverified', 'reason': str(error)})
        gaps = [{'reason': f'Candidate scope could not be established: {error}'}]
        fallbacks = [{'scope': 'existing_required_ci', 'reason': 'Input scope or provenance is unresolved.'}]
        comparison = {
            'status': ('candidate_analysis_unavailable' if report['baseline_evidence']['status'] == 'source_rediscovered'
                       else 'baseline_unverified'),
            'candidate_comparison': [],
            'note': 'The baseline and candidate scope must both be established before comparison.',
        }
    else:
        report['candidate_analysis'] = {'status': 'complete'}
        try:
            classification = args.classification.read_bytes()
            report['classification_sha256'] = hashlib.sha256(classification).hexdigest()
            annotate_nightly(candidates, json.loads(classification))
        except (ValueError, KeyError, TypeError, OSError) as error:
            report['nightly_annotation'] = {'status': 'unavailable', 'reason': str(error)}
        else:
            report['nightly_annotation'] = {'status': 'complete'}
        comparison = compare(baseline, candidates, suite_present, args.benchmark_run_count)
    existing_selection_gaps = [
        {'path': item['candidate']['path'],
         'selector': {field: item['candidate'][field] for field in ('class', 'example', 'method')
                      if field in item['candidate']},
         'reason': ('The existing reactor plan selects only part of the affected class.'
                    if item['relation'].startswith('broader_than_')
                    else 'A source-matched selector is missing from the existing reactor plan.')}
        for item in comparison['candidate_comparison']
        if (item['relation'] == 'missing_from_existing_reactor_plan'
            or item['relation'].startswith('broader_than_'))
    ]
    report.update(
        changed_paths=[{'status': status, 'path': path} for status, path in changed],
        candidate_plan={'selectors': sorted(candidates, key=selector_key), 'eligible_for_execution': False},
        comparison=comparison,
        coverage_gaps={'existing_selection': existing_selection_gaps, 'unresolved_candidate_scope': gaps},
        fallback_ranges=fallbacks,
        execution='unchanged',
    )
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == '__main__':
    main()
