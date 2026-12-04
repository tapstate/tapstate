#!/usr/bin/env bash
# Named checks ran on one commit, and were green.
#
#   checks-on-commit.sh --sha <sha> --required <name>[,<name>...]
#   checks-on-commit.sh --sha <sha> --from-ruleset <branch>
#
# "CI is green" has two readings that are far apart at the moment a release is cut: the last run was
# green, and this commit was checked. Only the second one says anything about what is about to ship,
# so this asks the commit.
#
# Three ways of getting that wrong are all in this repository's history, and each one is answered
# above rather than argued about:
#
#   - Asking the pull request or the branch returns the previous push's runs alongside the current
#     ones, the same job listed twice with different answers. The request here names the commit.
#   - A check that never ran leaves no record. Fetch the runs, filter for failures, count zero, and
#     "nothing failed" is what a lane that was never dispatched looks like. So the names are checked
#     for being present before any conclusion is looked at, and absence is refused in its own words.
#   - Writing the required set out here is a copy of a setting that lives elsewhere, and copies
#     diverge silently in the direction of passing. `--from-ruleset` reads it from the branch's rules
#     at the moment of the release, and refuses an empty answer rather than passing over one.
#
# An in-progress run is not green either. It is refused separately from a red one, and with a
# different exit code: 3 when everything wrong with the commit is still unsettled -- a check that has
# not started, or has not finished -- and 1 once at least one of them has concluded something other
# than success. A caller waiting for a lane to finish loops on 3 and stops on 1. Without the split it
# would keep polling a lane that already failed, for as long as its deadline allows, printing that it
# is waiting while the answer has been in for an hour.
set -uo pipefail

sha=""
required=""
branch=""
exact=0

while [ $# -gt 0 ]; do
  case "$1" in
    --sha) sha="${2:-}"; shift 2 ;;
    --required) required="${2:-}"; shift 2 ;;
    --exact-sha) exact=1; shift ;;
    --from-ruleset) branch="${2:-}"; shift 2 ;;
    *) echo "unknown argument '$1'" >&2; exit 2 ;;
  esac
done

repo="${GITHUB_REPOSITORY:-}"
[ -n "$repo" ] || { echo "GITHUB_REPOSITORY is not set - there is no repository to ask" >&2; exit 2; }
[ -n "$sha" ] || { echo "--sha is required: a release is checked at the commit it ships, not on a branch" >&2; exit 2; }
if [ -z "$required" ] && [ -z "$branch" ]; then
  echo "one of --required <names> or --from-ruleset <branch> is required" >&2
  exit 2
fi

names=""
if [ -n "$branch" ]; then
  # Every rule that applies to the branch, of which the interesting one carries the contexts. Read
  # through the rules endpoint rather than the classic protection one: protection here is a ruleset,
  # and the classic endpoint answers 404 for a branch that is in fact protected.
  rules_branch="${branch//\//%2F}"
  if ! ruleset="$(gh api "repos/${repo}/rules/branches/${rules_branch}" \
      --jq '[.[] | select(.type == "required_status_checks") | .parameters.required_status_checks[].context] | .[]' 2>&1)"; then
    echo "::error::could not read the branch rules for ${branch}: ${ruleset}" >&2
    exit 1
  fi
  names="$(printf '%s\n' "$ruleset" | sed 's/^[[:space:]]*//; s/[[:space:]]*$//' | grep -v '^$' || true)"
  if [ -z "$names" ]; then
    echo "::error::the rules on '${branch}' name no required status checks, so there is nothing to verify" >&2
    echo "That reads identically to a green release. Either the ruleset lost its checks, or this is asking the wrong branch." >&2
    exit 1
  fi
else
  names="$(printf '%s' "$required" | tr ',' '\n' | sed 's/^[[:space:]]*//; s/[[:space:]]*$//' | grep -v '^$' || true)"
fi

if ! observed="$(gh api --paginate "repos/${repo}/commits/${sha}/check-runs" \
    --jq '.check_runs[] | [.name, .status, .conclusion, .started_at] | @tsv' 2>&1)"; then
  echo "::error::could not read the checks on ${sha}: ${observed}" >&2
  exit 1
fi

# Only known `pull_request`-only checks may borrow an answer from the merged pull request's head.
# Push and dispatched checks must answer on this commit: their absent names may just mean that a
# queued run has not created its jobs yet. In particular, build waits for the shards and sonarqube
# waits for build, so borrowing their earlier PR verdicts would pass before the push reports.
pull_request_only() {
  case "$1" in
    dco|e2e-admission|docs-classification|docs-impact) return 0 ;;
    *) return 1 ;;
  esac
}
#
# Only when that pull request's head carries the SAME TREE. That condition is the whole guard, and it
# is not a formality -- it is what makes the head's verdict a verdict about this code. A merge that
# combined the pull request with anything else produces a tree the head never had, the head was never
# checked in that combination, and this refuses exactly as it did before. Resolved once and reused
# for the pull-request-only names; absence alone never makes another check eligible.
fallback_head=""
fallback_runs=""
fallback_declined=""
fallback_tried=0
# `gh api` writes the error body to stdout, not stderr, when a request fails, so a read taken
# without its exit status hands back that document instead of the value asked for -- and it is
# non-empty, which is the only thing the guards below test for. A failed read then walked past them
# as if it were a sha, the trees were compared against a JSON document, and the refusal that came
# out named that document as the head commit it had declined to read: a diagnosis nobody made,
# printed at release time as the reason a release was refused. Every read in here is optional -- one
# that cannot be answered means there is no fallback, never a value -- so they all go through this,
# and a failed one comes back empty, which is what each caller already handles. The two reads above
# are not optional and keep their own handling: they refuse, and print what the API said.
api() { local out; out="$(gh api "$@" 2>/dev/null)" || return 1; printf '%s' "$out"; }
resolve_fallback() {
  [ "$fallback_tried" = 0 ] || return 0
  fallback_tried=1
  local head tree head_tree
  head="$(api "repos/${repo}/commits/${sha}/pulls" --jq '.[0].head.sha // empty')"
  # Kept although no case witnesses it, and that is worth saying rather than leaving to be found:
  # the same input is caught downstream by the empty-runs check, so deleting this line reddens
  # nothing. It earns its place anyway -- an empty sha here would build `commits/`, which is the
  # list-commits endpoint and answers 200 with an array, and the only thing standing between that
  # and a borrowed answer would be jq failing to find a field in it.
  [ -n "$head" ] || return 0
  tree="$(api "repos/${repo}/commits/${sha}" --jq '.commit.tree.sha // empty')"
  head_tree="$(api "repos/${repo}/commits/${head}" --jq '.commit.tree.sha // empty')"
  if [ -z "$tree" ] || [ "$tree" != "$head_tree" ]; then
    # Recorded rather than dropped. Refusing here is right, but it is a different refusal from a
    # lane that never started: the answer exists and is about different code, and what fixes it is
    # releasing a different commit, not re-running anything.
    fallback_declined="$head"
    return 0
  fi
  fallback_runs="$(api --paginate "repos/${repo}/commits/${head}/check-runs" \
      --jq '.check_runs[] | [.name, .status, .conclusion, .started_at] | @tsv')"
  [ -n "$fallback_runs" ] || return 0
  fallback_head="$head"
}

# One name can carry several runs on one commit. Asking by sha narrows the question to one commit, but
# a commit is not owned by one branch: anyone who branches off it starts a second suite of the same
# names against the same sha, and a re-run adds another. Taking whichever the API listed first decides
# a release by the order of a response body, and both directions of that are live -- someone else's
# cancelled run refusing a commit whose own build was green, and a green listed ahead of a red for the
# same name, which is the one that ships a bad release.
#
# So the runs for a name are ordered, not indexed -- by when they started, latest first, which is what
# a re-run means and what the branch rules themselves read. Only verdicts take part in that ordering.
#
# A run still in flight is not one, and letting it answer while a finished verdict existed cost a
# release attempt: someone cut a branch off the release commit four minutes in, that branch started
# its own suite of the same names against the same sha, and the gate waited on it -- not for the ten
# minutes that would have been tolerable, but fatally, because this runs inside a job that reads exit
# 3 as a failure. Anyone branching off the release commit could stop the release. So in-flight answers
# only when no verdict exists at all, which is the honest "nothing is known yet" this gate opened with.
#
# Cancelled, skipped and neutral rank below even that: they are not verdicts about the code and never
# will be, so they answer last, and then they still refuse.
#
# Ranking by severity instead -- a failure outranking a success for the same name -- was tried here
# first and is wrong, for a reason worth leaving written down: a required check can fail for something
# that is not in the commit at all. Two of the ones this gate reads judge the pull request's body. Fix
# the body, the check re-runs green, and under a severity rank that commit is refused for ever, with
# nothing anyone can do to it. The same holds for any check re-run after an outage.
#
# But "the latest run was green" is a weaker sentence than "this commit is green", and the gap between
# them is where a release gets cut over a lane that failed and was re-run until it did not. So an
# earlier disagreeing run is not silently dropped: it is named on the way past, and judging it is the
# reader's, which is the only place that judgement can live.
pick() { # $1 = tsv runs, $2 = name -> the one line that speaks for it, or empty
  awk -F'\t' -v want="$2" '
    $1 != want { next }
    $2 != "completed" { if ($4 >= wait_at) { wait_at = $4; wait = $1 "\t" $2 "\t" $3 } ; next }
    $3 == "cancelled" || $3 == "skipped" || $3 == "neutral" \
                      { if ($4 >= moot_at) { moot_at = $4; moot = $1 "\t" $2 "\t" $3 } ; next }
                      { if ($4 >= said_at) { said_at = $4; said = $1 "\t" $2 "\t" $3 } }
    END { print said ? said : (wait ? wait : moot) }
  ' <<<"$1"
}

# Earlier runs of this name that concluded something other than success, when a later one did not.
overruled() { # $1 = tsv runs, $2 = name -> one "<conclusion> at <time>" per line
  awk -F'\t' -v want="$2" '
    $1 == want && $2 == "completed" && $3 != "success" \
      && $3 != "cancelled" && $3 != "skipped" && $3 != "neutral" { print $3 " at " $4 }
  ' <<<"$1"
}

fail=0
unsettled=0
borrowed=""
overruled_note=""
while IFS= read -r name; do
  [ -n "$name" ] || continue
  line="$(pick "$observed" "$name")"
  answered_on="$sha"
  answered_runs="$observed"
  if [ "$exact" = 0 ] && [ -z "$line" ] && pull_request_only "$name"; then
    resolve_fallback
    if [ -n "$fallback_head" ]; then
      line="$(pick "$fallback_runs" "$name")"
      if [ -n "$line" ]; then
        answered_on="$fallback_head"
        answered_runs="$fallback_runs"
        borrowed="${borrowed}${borrowed:+, }${name}"
      fi
    fi
  fi
  if [ -z "$line" ]; then
    if pull_request_only "$name" && [ -n "$fallback_declined" ]; then
      echo "::error::'${name}' did not run on ${sha}, and ${fallback_declined} — the head of the pull request it came from — carries a different tree, so what ran there is not an answer about this commit"
      stale_merge=1
    else
      echo "::error::'${name}' never ran on ${sha} — a check that was not dispatched leaves no record, so this cannot be read off the failures"
    fi
    unsettled=1
    continue
  fi
  status="$(printf '%s' "$line" | cut -f2)"
  conclusion="$(printf '%s' "$line" | cut -f3)"
  if [ "$status" != "completed" ]; then
    echo "::error::'${name}' is still running on ${answered_on} (${status}) — this is not a failure to fix, it is a result to wait for"
    unsettled=1
  elif [ "$conclusion" != "success" ]; then
    echo "::error::'${name}' concluded ${conclusion} on ${answered_on}"
    fail=1
  else
    # Green now, red earlier. Not a refusal -- the latest run is the verdict -- but the reader is the
    # only one who can tell "the body was fixed and it re-ran" from "it was re-run until it passed",
    # and that second one is how a release gets cut over a lane that failed.
    earlier="$(overruled "$answered_runs" "$name")"
    if [ -n "$earlier" ]; then
      overruled_note="${overruled_note}${overruled_note:+
}  ${name}: ${earlier//$'\n'/, } (superseded by a later run that passed)"
    fi
  fi
done <<EOF
$names
EOF

if [ "$fail" -ne 0 ]; then
  echo "Nothing was released. Fix or re-run what is named above against ${sha}; a release is built from a commit that was checked, not from one that was checked once."
  exit 1
fi
if [ "$unsettled" -ne 0 ]; then
  # Said once, after the names: the cause and the cure are the same for every one of them, and
  # repeating it per check buries the list it belongs to.
  #
  # How a commit reaches this state: a pull request was merged while its branch was NOT up to date,
  # so the merge commit's tree is neither side's -- and checks that only run on `pull_request` never
  # saw that combination. They cannot be run against it now either; nothing dispatches them on a
  # push. The commit is not broken, it is unanswered, and it stays unanswered forever.
  #
  # Naming the way out matters because the obvious one does not work. Releasing an older commit that
  # IS answered looks right and fails later and more expensively: `workflow_dispatch` takes a ref,
  # never a bare commit, so any lane that has to be started cannot be started at it, and the gate
  # that waits for that lane then waits for something nobody will ever produce.
  if [ "${stale_merge:-0}" = "1" ]; then
    echo "::error::This commit merged a branch that was not up to date, so the pull-request-only checks above never ran against this tree — and they cannot be run against it now."
    echo "::error::Merge one more pull request that IS up to date with the default branch; its checks then answer for the new tip. Releasing an older commit instead does not work — the lanes that must be dispatched take a ref, not a commit."
    echo "::error::It is reachable at all only when \"require branches to be up to date\" is bypassed."
  fi
  echo "Nothing above has concluded anything yet, so this says nothing about ${sha} either way."
  exit 3
fi

echo "clean: $(printf '%s\n' "$names" | wc -l | tr -d ' ') named check(s) ran on ${sha} and are green."
if [ -n "$overruled_note" ]; then
  echo "Earlier runs of these names did not pass, and a later run of each did:"
  echo "$overruled_note"
  echo "Read them before releasing: a check re-run until it passes is not a commit that was checked."
fi
if [ -n "$borrowed" ]; then
  # Said rather than left to be noticed. A borrowed answer is a weaker statement than a check that
  # ran here, and a reader has to be able to tell which one they are being given.
  echo "${borrowed} cannot run on a commit outside a pull request; answered on ${fallback_head}, whose tree is identical to ${sha}."
fi
