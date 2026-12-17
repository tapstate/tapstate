#!/usr/bin/env bash
# The quickstart lanes' shape, checked as a text.
#
# Both lanes here run nightly against published releases, so nothing they cover is watched on a pull
# request. That is the right schedule -- a red caused by a stale release is not a red about the change
# under review -- but it means the edits that would quietly hollow them out merge with nothing looking:
#
#   * the arm64 leg. It is one matrix entry and one architecture assertion, and losing either leaves
#     three legs passing while two of them run the same amd64 image. The arm64 half of the published
#     image was built and pushed for four releases and started by nothing; this is how that came back.
#   * where the upgrade lane starts. The two release tags must be resolved together so scheduled
#     runs use the two highest versions and a manual dispatch can select a specific pair.
#   * the volumes it upgrades across. `docker compose down -v` in place of `docker compose down` turns
#     the upgrade into a fresh install, and the data assertions go on passing because a stack that
#     started from nothing agrees with itself too.
#   * the install edge it upgrades through. A CLI taken from the checkout would prove a path no user
#     has, and would keep proving it after the published one broke.
#
# Reads the workflow as text, attributing lines to the job or step they sit under. Whole-line comments
# are dropped first, and that is not tidiness: the file explains these rules in prose, so a check that
# matched the comments would answer about the explanation. "`down`, not `down -v`" is a sentence
# containing `down -v`.
set -uo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
workflow="$here/../workflows/quickstart-live.yml"
failed=0

ok()  { echo "ok   - $1"; }
bad() { echo "FAIL - $1"; failed=$((failed + 1)); }

[ -f "$workflow" ] || { echo "no quickstart workflow at $workflow"; exit 1; }

# Every line of one job, from its two-space key to the next one, comments dropped.
job() {
  awk -v want="  $1:" '
    $0 == want { inside = 1; next }
    /^  [a-z][a-z0-9_-]*:[ \t]*$/ { inside = 0 }
    inside && $0 !~ /^[ \t]*#/ { print }
  ' "$workflow"
}

# Every line of one named step, from its `- name:` to the next step, comments dropped.
step() {
  awk -v want="      - name: $1" '
    $0 == want { inside = 1; next }
    /^      - / { inside = 0 }
    inside && $0 !~ /^[ \t]*#/ { print }
  ' "$workflow"
}

has() {   # $1 = description, $2 = text, $3 = extended regex
  if grep -qE "$3" <<<"$2"; then ok "$1"; else bad "$1"; fi
}

hasnt() {   # $1 = description, $2 = text, $3 = extended regex
  if grep -qE "$3" <<<"$2"; then bad "$1"; else ok "$1"; fi
}

lacks() { # $1 = description, $2 = text, $3 = extended regex
  if grep -qE "$3" <<<"$2"; then bad "$1"; else ok "$1"; fi
}

# The helpers themselves, before anything leans on them. A `|` into `grep -q` under `pipefail` reports
# the pipeline, not the match: grep stops at the first hit without draining, the writer left mid-write
# takes an EPIPE, and a case whose pattern *did* match comes back FAIL. It needs a text that outruns a
# pipe buffer -- which the jobs below are -- so on a small one the broken shape and the sound one read
# alike. This seeds one big enough to tell them apart.
big_text="the needle$(printf '\n%*s' 200000 '')"
has "a match is still a match when the text outruns a pipe buffer" "$big_text" '^the needle$'
unset big_text

# Vacuity first. Every case below reads a job or a step by name, and a rename would empty all of them
# at once -- silently, and in the direction that reports success.
jobs_list="$(awk '/^  [a-z][a-z0-9_-]*:[ \t]*$/ { gsub(/[ :]/, ""); print }' "$workflow")"
for want in quickstart-live quickstart-upgrade; do
  if grep -qx "$want" <<<"$jobs_list"; then
    ok "the $want job is here"
  else
    bad "no $want job in the workflow -- every case about it below would pass over nothing"
  fi
done

live="$(job quickstart-live)"
upgrade="$(job quickstart-upgrade)"
if [ -z "$live" ] || [ -z "$upgrade" ]; then
  echo "one of the two jobs read back empty" >&2
  exit 1
fi

# --- the arm64 leg -------------------------------------------------------------------------------
has "the live lane has an arm64 leg, on an arm runner" "$live" \
  'server: published,[[:space:]]*arch: arm64,[[:space:]]*runner: ubuntu-24\.04-arm'
has "it keeps the amd64 published leg beside it" "$live" \
  'server: published,[[:space:]]*arch: amd64'
has "it keeps the from-source leg beside both" "$live" \
  'server: from-source'

arch_step="$(step 'The server came from where this leg says it did')"
has "the image's architecture is read off the image, not assumed from the runner" "$arch_step" \
  'docker image inspect .* --format .\{\{\.Architecture\}\}'
has "and held to the leg's own architecture" "$arch_step" \
  'matrix\.arch'

# --- the two halves of the release agree ------------------------------------------------------------
cli_step="$(step "The CLI the quickstart installed is the release's own")"
has "the installed CLI is held to the image tag this leg started" "$cli_step" \
  'PREPARED##\*:'

# --- a re-run, against the real CLI --------------------------------------------------------------
# The installer tolerates START on a RUNNING pipeline by the refusal's text, and only the real CLI
# speaks the current text. Lose this step and that tolerance is checked against a fake alone again.
rerun_step="$(step 'A second run in the same directory finishes on the running demo')"
# shellcheck disable=SC2016  # the workflow's own text is `$SCRIPT`; expanding it here would search for ours
has "the installer is run a second time, piped like the first" "$rerun_step" 'cat "\$SCRIPT" \| sh'
has "and its exit status is the step's" "$rerun_step" 'pipefail'
has "and it is held to reaching the end of setup" "$rerun_step" 'pipeline started\. The stack is running\.'

# --- host access survives a server-only restart --------------------------------------------------
restart_step="$(step 'Host access survives a server-only restart')"
has "the server-only restart step is gated to the from-source leg" "$restart_step" \
  "if:[[:space:]]*matrix\\.server == 'from-source'"
has "the server-only restart step restarts only server" "$restart_step" 'docker compose restart server'
has "and proves browser-gateway was not restarted" "$restart_step" 'gateway_before.*gateway_after'
has "and verifies host healthz after the restart" "$restart_step" 'http://127\.0\.0\.1:8080/healthz'
has "and verifies host browser login after the restart" "$restart_step" '/auth/browser/login'
has "and verifies host browser session after the restart" "$restart_step" '/auth/browser/session'
has "and keeps peer isolation on the Compose network" "$restart_step" 'statusCode === 403'

# --- the connector inputs ------------------------------------------------------------------------
jars_step="$(step "Verify the demo's connector inputs")"
has "the candidate checks image JAR hashes" "$jars_step" 'sha256sum -c'
has "the legacy published lane opens its downloaded JARs" "$jars_step" 'testzip'

# --- where the upgrade starts --------------------------------------------------------------------
resolve_step="$(step 'Resolve the two releases this leg moves between')"
has "the upgrade resolves the two tags together" "$resolve_step" \
  'latest-release-tag\.sh --upgrade-range'
has "the upgrade receives the requested starting tag" "$resolve_step" \
  'UPGRADE_FROM_TAG: .*inputs\.upgrade-from'
has "the upgrade receives the requested target tag" "$resolve_step" \
  'UPGRADE_TO_TAG: .*inputs\.upgrade-to'

# --- what it upgrades across ---------------------------------------------------------------------
upgrade_step="$(step 'Upgrade in place, following the documented steps')"
has "the upgrade stops the stack" "$upgrade_step" 'docker compose down'
lacks "and keeps its volumes doing it" "$upgrade_step" 'docker compose down .*-v'
has "the new CLI comes through the published install edge" "$upgrade_step" \
  'install\.tapstate\.dev'
# shellcheck disable=SC2016
has "and the image the stack runs is moved to the new version" "$upgrade_step" \
  'ghcr\.io/tapstate/tapstate:\$TO_VER'

# --- and it will not stay vacuous quietly ---------------------------------------------------------
has "the lane refuses once a migration runner exists and it still asserts nothing about one" \
  "$upgrade" 'MigrationRunner'

# --- the published leg runs the combination a user actually gets -----------------------------------
# The script from the install site, the assets from the tag. Those are two different points in history
# and that is the point: the site serves the script with the version written in, while a release tag's
# tree carries the previous release's pins, so a user runs a newer script against older assets. Taking
# both from the tag gives a self-consistent older release which passes while the real one-liner is
# broken -- measured: the leg announced "the published release v0.4.1" and ran 0.3.0 two lines later,
# on a day the published one-liner could not log in at all.
leg_step="$(step 'Resolve what this leg runs')"
has "the live setup receives its matrix server" "$leg_step" 'LEG: .*matrix\.server'
has "the live setup receives the repository for release assets" "$leg_step" 'REPO: .*github\.repository'
hasnt "the live setup has no upgrade range to resolve" "$leg_step" 'UPGRADE_(FROM|TO)_TAG|--upgrade-range'
has "the published leg takes its script from the install site" "$leg_step" 'install\.tapstate\.dev'
has "and its assets from the release tag"                      "$leg_step" 'raw\.githubusercontent\.com'
# And the image is derived from the script, not from the compose as downloaded. The script pins the
# compose to its own version before starting anything, so the file as fetched names an image the run
# never starts; comparing, pulling and inspecting that one is how this leg agreed with itself.
# Anchored on the assignment, not on the word. Matching `CLI_VERSION` alone is satisfied by the refusal
# message one line below it -- checked: with the derivation reverted to read the compose, a case written
# that way still passed, because "no CLI_VERSION found in the script under test" contains it.
# shellcheck disable=SC2016  # the workflow's own text is `$script`; expanding it here would search for ours
has "the image under test comes from the script's own version" "$leg_step" \
  'ver=.*CLI_VERSION.*"\$script"'
hasnt "and not from the compose as downloaded"                 "$leg_step" \
  'ver=.*image: ghcr'

if [ "$failed" -ne 0 ]; then
  echo "$failed case(s) failed" >&2
  exit 1
fi
echo "all cases passed"
