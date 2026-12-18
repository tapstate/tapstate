#!/usr/bin/env bash
# Wait only for the selected push. An unrelated branch can share its commit.
set -euo pipefail
sha=${1:?expected commit}
branch=${2:?default branch}
here=$(cd "$(dirname "$0")" && pwd)
deadline=$((SECONDS + 7200))
while :; do
  status=$(gh api --method GET "repos/$GITHUB_REPOSITORY/actions/workflows/ci.yml/runs" \
    -f event=push -f branch="$branch" -f head_sha="$sha" -F per_page=1 \
    --jq '.workflow_runs[0].status // empty')
  if [[ -z "$status" ]]; then
    echo "::error::No main CI push for $sha."
    exit 1
  fi
  if [[ "$status" == completed ]]; then
    # The required checks are authoritative. Some optional jobs may have failed.
    result=0
    details=$(bash "$here/checks-on-commit.sh" --sha "$sha" --from-ruleset "$branch") || result=$?
    if [[ "$result" != 3 || "$details" == *"never ran on"* || "$details" == *"did not run on"* ]]; then
      printf '%s\n' "$details"
      exit "$result"
    fi
    status="required checks pending"
  fi
  if (( SECONDS >= deadline )); then
    echo "::error::Timed out waiting for main CI on $sha ($status)."
    exit 1
  fi
  echo "Waiting for main CI on $sha ($status)."
  sleep 30
done
