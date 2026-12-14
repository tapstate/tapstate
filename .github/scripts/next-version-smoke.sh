#!/usr/bin/env bash
#
# Cases for next-version.sh. Each builds a throwaway repository whose tags and branches are stated
# outright: the case that matters -- a fix on a line that is no longer the newest -- cannot be
# reproduced by waiting for one to happen.

set -eu

here="$(cd "$(dirname "$0")" && pwd)"
script="$here/next-version.sh"
repo="$(cd "$here/../.." && pwd)"
failures=0

check() {
    local name="$1" expected="$2" actual="$3"
    if [ "$expected" = "$actual" ]; then
        echo "ok   - $name"
    else
        echo "FAIL - $name: expected '$expected', got '$actual'"
        failures=$((failures + 1))
    fi
}

commit() {   # dir, message
    git -C "$1" commit -q --allow-empty -m "$2"
}

# main carrying v0.5.0 then v0.6.0, plus a branch off v0.5.0 with a fix on it. This is the shape a
# patch to an older line has, and the one a repository-wide "newest tag" reads wrong.
two_lines() {
    local dir
    dir="$(mktemp -d)"
    git -C "$dir" init -q -b main
    git -C "$dir" config user.email tapstate@example.com
    git -C "$dir" config user.name tapstate
    commit "$dir" "0.5.0"; git -C "$dir" tag v0.5.0
    git -C "$dir" branch line-0.5
    commit "$dir" "0.6.0"; git -C "$dir" tag v0.6.0
    git -C "$dir" checkout -q line-0.5
    commit "$dir" "a fix for the 0.5 line"
    git -C "$dir" checkout -q main
    echo "$dir"
}

answer() {   # dir, bump, commit, field
    ( cd "$1" && "$script" "$2" "$3" ) | sed -n "s/^$4=//p"
}

dir="$(two_lines)"

check "a minor from main counts up from the tag on main"  "0.7.0" "$(answer "$dir" minor main version)"
check "a patch from main counts up from the tag on main"  "0.6.1" "$(answer "$dir" patch main version)"
check "a major from main counts up from the tag on main"  "1.0.0" "$(answer "$dir" major main version)"

# The case this script exists for. The newest tag in the repository is v0.6.0, and reading it instead
# of walking the ancestry produces 0.6.1 -- a perfectly plausible number, on the wrong line, that
# nothing downstream would question.
check "a patch on the older line counts up from that line" "0.5.1" "$(answer "$dir" patch line-0.5 version)"

# The same split decides the floating pointer and the write-back. A patch to an older line must not
# claim to be the latest release, or a new user installs an old line from the official entry point.
check "a release ahead of every tag is the latest"        "true"  "$(answer "$dir" minor main is_latest)"
check "a fix on an older line is not the latest"          "false" "$(answer "$dir" patch line-0.5 is_latest)"

# The tag it counted up from, handed back. The release-notes range and the changeset parity check both
# need it, and both need this same ancestry rule -- working it out a second time downstream is how the
# two come to disagree on which line a release belongs to.
check "the base tag is reported, on main"                "v0.6.0" "$(answer "$dir" minor main base)"
check "and on the older line it is that line's tag"      "v0.5.0" "$(answer "$dir" patch line-0.5 base)"

# Dev builds do not create release tags. New main commits must keep the candidate version reusable.
commit "$dir" "first dev build input"
check "a dev build still selects the pending minor" "0.7.0" "$(answer "$dir" minor main version)"
commit "$dir" "second dev build input"
check "a rebuilt main reuses the same pending minor" "0.7.0" "$(answer "$dir" minor main version)"
git -C "$dir" tag v0.7.0
check "a formal release advances the next minor" "0.8.0" "$(answer "$dir" minor main version)"
check "a formal release advances the next patch" "0.7.1" "$(answer "$dir" patch main version)"

# A current-minor maintenance release spends the tag before main includes its history.
commit "$dir" "main release 0.9.1"
git -C "$dir" tag v0.9.1
git -C "$dir" checkout -qb maintenance/0.9
commit "$dir" "maintenance backport"
git -C "$dir" tag v0.9.2
git -C "$dir" checkout -q main
commit "$dir" "write back version pins on main"
if collision="$(cd "$dir" && "$script" patch main 2>&1)"; then
    echo "FAIL - a divergent main patch cannot reuse the maintenance tag"
    failures=$((failures + 1))
else
    check "a spent patch explains how to continue from the published tag" \
        "Use maintenance-tag with the latest published tag for 0.9, or preserve that tag's ancestry through a reviewed merge before retrying from main." \
        "$(printf '%s\n' "$collision" | tail -1)"
fi
check "maintenance can publish the next patch immediately" "0.9.3" "$(answer "$dir" patch maintenance/0.9 version)"
git -C "$dir" merge --no-ff --no-edit maintenance/0.9 >/dev/null
check "main can publish the next patch after a history-preserving merge" "0.9.3" "$(answer "$dir" patch main version)"
check "the reconciled tag is the release notes and changeset baseline" "v0.9.2" "$(answer "$dir" patch main base)"

rm -rf "$dir"

# A repository with no version tag at all has nothing to count up from. Answering 0.0.1 or 1.0.0 would
# both be guesses, and a guessed version is spent the moment it is published.
dir="$(mktemp -d)"
git -C "$dir" init -q -b main
git -C "$dir" config user.email tapstate@example.com
git -C "$dir" config user.name tapstate
commit "$dir" "no tags here"
if ( cd "$dir" && "$script" minor main >/dev/null 2>&1 ); then
    echo "FAIL - a repository with no version tag must refuse"
    failures=$((failures + 1))
else
    echo "ok   - a repository with no version tag refuses"
fi
rm -rf "$dir"

# A bump that is not one of the three has to stop the run rather than fall through to some default.
dir="$(two_lines)"
if ( cd "$dir" && "$script" nudge main >/dev/null 2>&1 ); then
    echo "FAIL - an unknown bump must refuse"
    failures=$((failures + 1))
else
    echo "ok   - an unknown bump refuses"
fi
rm -rf "$dir"

# --- is_latest is what gates the write-back, and that is the whole of the condition ---------------
# A fix to an older line must not open a pull request putting its version on the default branch: 0.5.1
# over 0.6.0 walks the branch backwards, all six pins agree with each other so every existing check is
# green, and the next release counts up from the wrong number.
wf="$repo/.github/workflows/release.yml"
if sed -n '/^  write-back:/,/^  [a-z]/p' "$wf" |
    grep -Eq "^(    if:|      &&) needs[.]version[.]outputs[.]is_latest == 'true'$"; then
    echo "ok   - the write-back pull request is opened only when this release is the newest line"
else
    echo "FAIL - the write-back pull request is not gated on is_latest"
    failures=$((failures + 1))
fi

if [ "$failures" -ne 0 ]; then
    echo "$failures case(s) failed" >&2
    exit 1
fi
echo "all cases passed"
