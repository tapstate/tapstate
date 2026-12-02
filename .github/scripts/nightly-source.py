"""Resolve one exact source and identify full versus diagnostic Nightly execution."""
import json
import os
from pathlib import Path
import re
import subprocess
import nightly_chain as chain


def main():
    event = json.loads(Path(os.environ['GITHUB_EVENT_PATH']).read_text())
    inputs = event.get('inputs') or {}
    lane = os.environ['NIGHTLY_LANE']
    source = inputs.get('source-sha') or os.environ['GITHUB_SHA']
    if os.environ['GITHUB_EVENT_NAME'] == 'workflow_run':
        parent = event['workflow_run']
        if lane != 'basic' or not chain.feature_root(parent, event['repository']):
            result = {'eligible': 'false', 'sha': source}
        else:
            result = {'eligible': 'true', 'sha': parent['head_sha']}
    else:
        if not re.fullmatch('[0-9a-f]{40}', source):
            raise ValueError('source-sha must be an exact commit')
        subprocess.run(['git', 'merge-base', '--is-ancestor', source, 'HEAD'], check=True)
        result = {'eligible': 'true', 'sha': source}
    with open(os.environ['GITHUB_OUTPUT'], 'a') as output:
        for key, value in result.items():
            output.write(f'{key}={value}\n')


if __name__ == '__main__':
    main()
