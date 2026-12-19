"""Validate daily lineage independently of test artifacts and test conclusions."""
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import timedelta, timezone
import json
import os
import re
import subprocess
from time import monotonic
from urllib.error import HTTPError

FEATURE = '.github/workflows/nightly-feature-test.yml'
BASIC = '.github/workflows/nightly-basic-test.yml'
SHANGHAI = timezone(timedelta(hours=8))
DAILY_FEATURE_TITLE = re.compile(r'Full Nightly Feature Test @ ([0-9a-f]{40}) \| Daily ([0-9]{4}-[0-9]{2}-[0-9]{2})')
BASIC_TITLE = re.compile(r'Full Nightly Basic Test @ ([0-9a-f]{40}) \| Feature ([1-9][0-9]*)/1')


READ_DEADLINE = ContextVar('nightly_read_deadline', default=None)


@contextmanager
def read_deadline(deadline):
    token = READ_DEADLINE.set(deadline)
    try:
        yield
    finally:
        READ_DEADLINE.reset(token)


def api(repository, suffix):
    path = f'repos/{repository}' + (f'/{suffix}' if suffix else '')
    command = ['gh', 'api', path]
    deadline = READ_DEADLINE.get()
    if deadline is None and os.environ.get('PERFORMANCE_GITHUB_READ_RETRY') == 'true':
        from baseline import get_bytes

        try:
            return json.loads(get_bytes(f'https://api.github.com/{path}'))
        except HTTPError as error:
            raise subprocess.CalledProcessError(error.code, command, stderr=f'GitHub API (HTTP {error.code})') from error
    timeout = 30 if deadline is None else min(30, deadline - monotonic())
    if timeout <= 0:
        raise TimeoutError('Nightly API read deadline expired')
    return json.loads(subprocess.check_output(command, text=True, stderr=subprocess.PIPE, timeout=timeout))


def write_api(repository, suffix, payload):
    response = subprocess.run(['gh', 'api', '--method', 'POST', f'repos/{repository}/{suffix}', '--input', '-'],
                              input=json.dumps(payload), text=True, capture_output=True, timeout=30, check=True)
    return json.loads(response.stdout) if response.stdout else {}


def has_http_status(error, status):
    return (error.stderr or '').rstrip().endswith(f'(HTTP {status})')


def daily_due(now):
    local = now.astimezone(SHANGHAI)
    due = local.replace(hour=1, minute=6, second=0, microsecond=0)
    return (due if local >= due else due - timedelta(days=1)).astimezone(timezone.utc)


def business_date(due):
    return due.astimezone(SHANGHAI).date().isoformat()


def claim_ref(slot):
    return f'refs/tags/nightly-batches/{slot}'


def daily_claim(repo, slot):
    try:
        ref = api(repo, f'git/ref/{claim_ref(slot).removeprefix("refs/")}')
    except subprocess.CalledProcessError as error:
        if has_http_status(error, 404):
            return None
        raise
    if ref['ref'] != claim_ref(slot) or ref['object']['type'] != 'tag':
        raise ValueError(f'Invalid Nightly claim ref for {slot}')
    tag = api(repo, f"git/tags/{ref['object']['sha']}")
    if tag['tag'] != f'nightly-batches/{slot}' or tag['object']['type'] != 'commit':
        raise ValueError(f'Invalid Nightly claim tag for {slot}')
    return int(tag['message'].strip()), tag['object']['sha']


def owned(run, repository, path):
    return (run.get('path', '').split('@', 1)[0] == path
            and run.get('head_branch') == repository.get('default_branch')
            and (run.get('head_repository') or {}).get('id') == repository.get('id')
            and repository.get('id') is not None and run.get('run_attempt') == 1)


def dispatched_slot(run, repository):
    match = DAILY_FEATURE_TITLE.fullmatch(run.get('display_title', ''))
    if (match and owned(run, repository, FEATURE) and run.get('event') == 'workflow_dispatch'
            and (run.get('actor') or {}).get('login') == 'github-actions[bot]'
            and match[1] == run.get('head_sha')):
        return match[2]
    return None


def feature_root(run, repository, lookup_claim=None):
    if run.get('event') == 'schedule':
        return (owned(run, repository, FEATURE)
                and run.get('display_title') == f"Full Nightly Feature Test @ {run.get('head_sha')}")
    slot = dispatched_slot(run, repository)
    read_claim = lookup_claim or daily_claim
    return bool(slot and read_claim(repository['full_name'], slot) == (run['id'], run['head_sha']))


def basic_root(run, repository, fetch, lookup_claim=None):
    if not owned(run, repository, BASIC) or run.get('event') != 'workflow_run':
        return None
    match = BASIC_TITLE.fullmatch(run.get('display_title', ''))
    if not match:
        return None
    root = fetch(int(match[2]))
    if not feature_root(root, repository, lookup_claim) or root['head_sha'] != match[1] or root.get('status') != 'completed':
        return None
    return root


def performance_root(event, fetch):
    parent = event.get('workflow_run', {})
    repository = event.get('repository', {})
    if event.get('action') != 'completed':
        return None
    if parent.get('name') == 'Nightly Test':
        # Preserve already-running scheduled batches during the cutover.
        if (parent.get('event') == 'schedule' and parent.get('run_attempt') == 1
                and parent.get('head_branch') == repository.get('default_branch')
                and (parent.get('head_repository') or {}).get('id') == repository.get('id')
                and repository.get('id') is not None):
            return parent
        return None
    return basic_root(parent, repository, fetch) if parent.get('status') == 'completed' else None
