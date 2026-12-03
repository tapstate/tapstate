"""Validate daily lineage independently of test artifacts and test conclusions."""
import json
import re
import subprocess

FEATURE = '.github/workflows/nightly-feature-test.yml'
BASIC = '.github/workflows/nightly-basic-test.yml'
BASIC_TITLE = re.compile(r'Full Nightly Basic Test @ ([0-9a-f]{40}) \| Feature ([1-9][0-9]*)/1')


def api(repository, suffix):
    return json.loads(subprocess.check_output(['gh', 'api', f'repos/{repository}/{suffix}'], text=True))


def owned(run, repository, path):
    return (run.get('path', '').split('@', 1)[0] == path
            and run.get('head_branch') == repository.get('default_branch')
            and (run.get('head_repository') or {}).get('id') == repository.get('id')
            and repository.get('id') is not None and run.get('run_attempt') == 1)


def feature_root(run, repository):
    return (owned(run, repository, FEATURE) and run.get('event') == 'schedule'
            and run.get('display_title') == f"Full Nightly Feature Test @ {run.get('head_sha')}")


def basic_root(run, repository, fetch):
    if not owned(run, repository, BASIC) or run.get('event') != 'workflow_run':
        return None
    match = BASIC_TITLE.fullmatch(run.get('display_title', ''))
    if not match:
        return None
    root = fetch(int(match[2]))
    if not feature_root(root, repository) or root['head_sha'] != match[1] or root.get('status') != 'completed':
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
