#!/usr/bin/env bash
#
# The newest published release, as a version tag.
#
# Three workflows need this answer: the quickstart lane runs against it, the install lane compares
# the edge scripts to it, and the install-site publisher falls back to it when a maintainer
# dispatches a run without naming a tag. All three used to work it out themselves, and two of the
# three got it wrong the same way.
#
# Sort published version tags by their numeric components. An older patch may be published after
# a higher minor release, and a non-version release such as connectors-preview does not participate.
# --previous returns the version immediately before the highest published version.
#
# Pass a file holding the release list as JSON to resolve against that instead of asking GitHub;
# that is how the cases build lists this repository does not currently produce.

set -euo pipefail

want=0
range=0
if [ "${1:-}" = "--previous" ]; then
    want=1
    shift
elif [ "${1:-}" = "--upgrade-range" ]; then
    range=1
    shift
fi
list_file="${1:-}"

if [ -n "$list_file" ]; then
    releases="$(cat "$list_file")"
else
    releases="$(gh api --paginate --slurp 'repos/{owner}/{repo}/releases?per_page=100' \
        | jq -c '[.[][] | select(.published_at and (.draft | not) and (.prerelease | not)) | {tagName: .tag_name}]')"
fi

tags="$(printf '%s\n' "$releases" | jq -c '
    map(.tagName | select(test("^v[0-9]+[.][0-9]+[.][0-9]+$")))
    | sort_by(.[1:] | split(".") | map(tonumber))')"

if [ "$range" -eq 1 ]; then
    printf '%s\n' "$tags" | jq -er \
        --arg from "${UPGRADE_FROM_TAG:-}" --arg to "${UPGRADE_TO_TAG:-}" '
        if $from == "" and $to == "" and length >= 2 then
            .[-2:]
        elif index($from) != null and index($to) != null and index($from) < index($to) then
            [$from, $to]
        else error("supply two published versions in ascending order for the upgrade")
        end | join(" ")'
    exit
fi

tag="$(printf '%s\n' "$tags" | jq -r --argjson want "$want" 'reverse | .[$want] // empty')"

if [ -z "$tag" ]; then
    if [ "$want" -eq 0 ]; then
        echo "no published release carries a version tag - only non-version tags such as connectors-preview" >&2
    else
        echo "only one published release carries a version tag - there is no earlier one to upgrade from" >&2
    fi
    exit 1
fi

echo "$tag"
