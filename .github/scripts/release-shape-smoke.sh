#!/usr/bin/env bash
# The release workflow's shape, checked as a text.
#
# What this holds down is the one property the whole arrangement rests on and that nothing else can
# see: production publication -- creating the tag, publishing, pushing the release image, and
# tagging the satellite repositories --
# are all downstream of the pause a person approves, and none of them happens before it. Every one of
# them is one line away from moving. A `push: true` on the image build, a second release action after
# the approval, a job that stops needing `approve`: each is a small, plausible edit, each leaves the
# workflow green, and each is only discovered by rejecting a release and finding something left over.
#
# The body assembled before the pause is the other half. Whoever approves may edit it on the Releases
# page, and re-sending an assembled body afterwards puts their edit back the way it was -- silently,
# with the release published and the run green. Nothing about that is visible except the body.
#
# Reads the workflow as text, attributing each line to the job it is under. Exits 0 if every case
# holds.
set -uo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
workflow="$here/../workflows/release.yml"
images="$here/../workflows/release-images.yml"
passed=0
failed=0

[ -f "$workflow" ] || { echo "no release workflow at $workflow"; exit 1; }

# Every line of one job, from its two-space key to the next one, with whole-line comments dropped.
# Dropping them is not tidiness: this file is heavily commented, and the comments say what the rules
# are -- "`--notes` is deliberately not passed" is a sentence about the absence of `--notes`. Match
# against the prose and every check here answers about the explanation rather than the workflow,
# which fails in both directions: a rule that was removed while its comment stayed reads as present,
# and a rule that is present reads as broken because something described it.
job() {
  local file="$workflow"
  case "$1" in
    server-image|cloud-server-jar|cloud-image) file="$images" ;;
  esac
  awk -v want="  $1:" '
    $0 == want { inside = 1; next }
    /^  [a-z][a-z0-9_-]*:[ \t]*$/ { inside = 0 }
    inside && $0 !~ /^[ \t]*#/ { print }
  ' "$file"
}

jobs_list="$(awk '/^  [a-z][a-z0-9_-]*:[ \t]*$/ { gsub(/[ :]/, ""); print }' "$workflow")"

ok()   { printf '  ok    %s\n' "$1"; passed=$((passed + 1)); }
bad()  { printf '  FAIL  %s\n        %s\n' "$1" "$2"; failed=$((failed + 1)); }

has()    { if grep -qE -- "$3" <<<"$(job "$2")"; then ok "$1"; else bad "$1" "job '$2' has no line matching /$3/"; fi }
hasnt()  { if grep -qE -- "$3" <<<"$(job "$2")"; then bad "$1" "job '$2' still matches /$3/: $(grep -E -- "$3" <<<"$(job "$2")" | head -1)"; else ok "$1"; fi }

smoke_guard() {
  local step="$2"
  # shellcheck disable=SC2016  # match the workflow expression literally
  if grep -F -A1 -- "- name: $step" <<<"$(job "$1")" | grep -Fxq '        if: ${{ !inputs.skip-smoke }}'; then
    ok "$step follows the shared smoke input"
  else
    bad "$step follows the shared smoke input" "the smoke step is missing its skip-smoke guard"
  fi
}

# --- the approval is upstream of everything irreversible -------------------------------------------
has "the publish job waits on the approval" publish 'needs:.*approve'
has "the approval waits for the Cloud dev candidate" approve 'needs:.*cloud-dev'
has "the approval uses the protected release environment" approve '^    environment: release$'
has "Cloud dev starts only after the draft checks" cloud-dev 'needs:.*draft'
has "Cloud dev reuses its existing workflow" cloud-dev 'uses: [.]\/[.]github/workflows/cloud-cluster-dev[.]yml'
has "Cloud dev consumes the selected release version" cloud-dev 'version:.*needs[.]version[.]outputs[.]version'
has "Cloud dev consumes the frozen Tapstate commit" cloud-dev 'source-sha:.*needs[.]version[.]outputs[.]sha'
has "Cloud dev consumes the frozen Web commit" cloud-dev 'web-sha:.*needs[.]version[.]outputs[.]web_sha'
has "Cloud dev only runs when requested" cloud-dev '^      && inputs[.]build-cloud-dev$'
has "approval only treats Cloud dev as optional when disabled" approve "!inputs[.]build-cloud-dev.*needs[.]cloud-dev[.]result == 'skipped'"
has "publish requires successful approval" publish "needs[.]approve[.]result == 'success'"
hasnt "publish cannot tolerate a failure" publish '^    continue-on-error:'
has "cleanup waits until Cloud dev has stopped" cleanup 'needs:.*cloud-dev'
has "cleanup waits until approval has concluded" cleanup 'needs:.*approve'

# Tagging three other repositories is the fourth act that cannot be taken back, and the one furthest
# from the approval -- it happens in repositories this workflow cannot see the inside of, so nothing
# on this side would notice it having gone out early. It is allowed to do that only downstream of the
# publish it announces: a satellite tagged first links to a release page that does not exist, and for
# the documentation repository the tag is what makes the documentation public.
has "the satellite job waits on the publish it announces" satellites 'needs:.*publish'
# One job retires the branches, and it runs however the attempt ended. An attempt is atomic: nothing
# is carried from one to the next, so a branch left behind is never a pin somebody still needs -- it
# is only something in the way of the next attempt, which refuses a branch of that name. Measured
# twice in one day: a release died before a draft existed, the cleanup was conditional on a draft
# having been assembled, and so it never ran; three refs in three repositories were deleted by hand.
has "the branches are retired by one job whatever happened" cleanup 'satellites[.]sh unbranch'
# shellcheck disable=SC2016  # the workflow's own text is `$branch`; expanding it here would search for ours
has "including this repository's own"                       cleanup 'refs/heads/\$branch'
has "and it runs even when the run failed"                  cleanup 'always\('
# The one state where the pin is still owed to somebody: the release published and the satellites did
# not finish being tagged. Their branches are then the only record of what they were meant to point
# at, and deleting them turns a half-finished release into one nobody can finish by hand.
has "except while a published release still owes its satellites" cleanup 'needs[.]satellites[.]result'
# Not in the satellite job any more, and not conditional on a draft. Those were the two shapes that
# between them left every failed attempt's branches standing.
hasnt "the publish path retires no branches of its own" satellites 'unbranch'

# Anything that pushes an image, publishes a release, or moves the floating pointer, in a job that
# does not need the approval, is the failure this file exists for. Checked over every job there is,
# so a new one is covered without this list being edited.
for j in $jobs_list server-image cloud-server-jar cloud-image; do
  case "$j" in publish|satellites|cloud-ghcr) continue ;; esac
  body="$(job "$j")"
  if grep -qE 'imagetools create|docker push|ghcr-publish[.]sh publish|push: true|draft=false|--latest=|make_latest|satellites[.]sh release|docs-release[.]sh settle' <<<"$body"; then
    bad "no irreversible act in '$j'" \
        "$(grep -E 'imagetools create|docker push|push: true|draft=false|--latest=|make_latest|satellites[.]sh release|docs-release[.]sh settle' <<<"$body" | head -1)"
  else
    ok "no irreversible act in '$j'"
  fi
done

# The image is built before the pause and pushed after it. Both halves, or the archive is pointless.
has   "the image is built into an archive"      server-image 'type=oci'
has   "and explicitly not pushed"               server-image 'push: false'
has   "and the archive is what gets pushed"     publish      'oci-layout://'
hasnt "the image is not rebuilt after approval" publish      'build-push-action'

# The two deployment profiles compile different Web authentication behavior. Both use the same
# staging and Boot JAR path, but Cloud must never inherit the ordinary image's on-prem bundle.
has   "the ordinary image builds through the attested producer" server-image 'build-web-assets[.]sh'
has   "the ordinary image explicitly requests the on-prem profile" server-image '\-\-web-profile onprem'
has   "Cloud builds its own Web-bearing Boot JAR"         cloud-server-jar 'name: cloud-server-boot-jar-sealed'
has   "Cloud builds through the same attested producer" cloud-server-jar 'build-web-assets[.]sh'
has   "Cloud explicitly requests the Cloud Web profile" cloud-server-jar '\-\-web-profile cloud'
has   "the freeze records the immutable Web commit" version 'web_sha:.*steps[.]web-pin[.]outputs[.]sha'
has   "OP consumes the frozen Web commit" server-image 'ref:.*inputs[.]web-sha'
has   "Cloud consumes that same frozen Web commit" cloud-server-jar 'ref:.*inputs[.]web-sha'
has   "Cloud staging consumes an explicit Console URL" cloud-server-jar '\-\-cloud-console-url'
has   "Cloud retains the producer normalized Console URL" cloud-server-jar 'cloud_console_url:.*steps[.]web-provenance[.]outputs[.]cloud-console-url'
has   "OP labels its independent Web profile" server-image 'TAPSTATE_WEB_PROFILE=onprem'
has   "Cloud labels its independent Web profile" cloud-image 'TAPSTATE_WEB_PROFILE=cloud'
has   "Cloud receives the producer Console URL without shell interpolation" cloud-image 'CLOUD_CONSOLE_URL:.*needs[.]cloud-server-jar[.]outputs[.]cloud_console_url'
# shellcheck disable=SC2016
has   "Cloud labels the producer Console URL" cloud-image 'TAPSTATE_WEB_CLOUD_CONSOLE_URL=\$CLOUD_CONSOLE_URL'
has   "Cloud checks the producer Boot byte digest" cloud-image '\-\-boot-jar-sha256.*needs[.]cloud-server-jar[.]outputs[.]boot_jar_sha256'
has   "OP provenance receives the producer Boot byte digest" draft 'BOOT_SHA256:.*needs[.]release-images[.]outputs[.]server_boot_jar_sha256'
has   "the draft checks distribution with the pinned workflow tooling" draft 'run: bash release-tooling/.*prepare-release-distribution[.]sh'
has   "Cloud compiles an explicit Console return URL"     cloud-server-jar 'VITE_CLOUD_CONSOLE_URL:'
has   "Cloud reads release Web configuration from its environment" cloud-server-jar 'environment: cloud-ghcr-release'
has   "Cloud waits for its profile-specific Boot JAR"     cloud-image 'needs:.*cloud-server-jar'
has   "Cloud downloads that exact Boot JAR"               cloud-image 'name: cloud-server-boot-jar-sealed'
has   "Cloud uses the checked-in connector lock"    cloud-image 'deploy/cloud/connectors.lock.json'
has   "Cloud stages published connector bytes"      cloud-image 'stage-connectors[.]py'
has   "Cloud builds its own OCI archive"             cloud-image 'type=oci'
has   "Cloud verifies its Boot JAR and seed bytes"  cloud-image 'verify-image[.]py'
has   "Cloud compares the server Boot JAR"           cloud-image '\-\-boot-jar'
has   "Cloud checks Web files and revision"         cloud-image 'web-provenance[.]py create'
has   "Cloud retains the checked archive"           cloud-image 'name: cloud-image-sealed'
has   "a failed Cloud image blocks approval"         gates       'needs:.*release-images'
hasnt "Cloud does not rebuild Web"                   cloud-image 'pnpm build|prepare-web-assets[.]sh|mvn .*package'
has   "Cloud runtime proof waits for the paired OP image" cloud-image 'needs:.*server-image'
has   "Cloud runtime proof downloads the already-built OP archive" cloud-image 'name: server-image'
has   "the OP archive is verified before the paired runtime proof" cloud-image 'onprem-web-provenance-check[.]json'
has   "paired OP proof checks its exact Boot byte digest" cloud-image '\-\-boot-jar-sha256.*needs[.]server-image[.]outputs[.]boot_jar_sha256'
has   "the runtime importer selects an explicit native Linux architecture" cloud-image 'skopeo .*\-\-override-os linux .*\-\-override-arch'
has   "the runtime importer consumes the checked OCI archive" cloud-image 'oci-archive:'
has   "the runtime importer only creates a local Docker archive" cloud-image 'docker-archive:'
# shellcheck disable=SC2016
has   "the immutable loaded image is exported for exact config proof" cloud-image 'docker image save .*"\$image_id"'
# shellcheck disable=SC2016
has   "loaded raw config bytes match the selected original OCI configs" cloud-image 'test "\$loaded_config_digest" = "\$expected_config_digest"'
has   "loaded rootfs diff IDs are checked" cloud-image 'json [.]RootFS[.]Layers'
has   "the original publish archives remain unchanged" cloud-image 'sha256sum \-\-check .*runtime-image-archives[.]sha256'
# shellcheck disable=SC2016
has   "real container smoke receives immutable image IDs" cloud-image 'cloud-image-smoke[.]sh "\$\{images\[0\]\}" "\$\{images\[1\]\}"'
hasnt "runtime proof cannot rebuild the checked image" cloud-image '(^|[[:space:]])\-\-build([[:space:]]|$)'
hasnt "a failed runtime proof cannot be ignored" cloud-image 'continue-on-error:|cloud-image-smoke[.]sh.*\|\|'
smoke_guard cloud-image "run both checked images with their real Boot entrypoints"

cloud_verify_at="$(job cloud-image | grep -n 'verify-image[.]py' | head -1 | cut -d: -f1)"
onprem_verify_at="$(job cloud-image | grep -n 'onprem-web-provenance-check[.]json' | head -1 | cut -d: -f1)"
cloud_runtime_at="$(job cloud-image | grep -n 'cloud-image-smoke[.]sh' | head -1 | cut -d: -f1)"
cloud_seal_at="$(job cloud-image | grep -n 'seal-cloud-artifact[.]mjs seal' | head -1 | cut -d: -f1)"
cloud_upload_at="$(job cloud-image | grep -n 'actions/upload-artifact' | head -1 | cut -d: -f1)"
if [ -n "$cloud_verify_at" ] && [ -n "$onprem_verify_at" ] && [ -n "$cloud_runtime_at" ] \
    && [ -n "$cloud_seal_at" ] && [ -n "$cloud_upload_at" ] \
    && [ "$cloud_verify_at" -lt "$onprem_verify_at" ] \
    && [ "$onprem_verify_at" -lt "$cloud_runtime_at" ] \
    && [ "$cloud_runtime_at" -lt "$cloud_seal_at" ] \
    && [ "$cloud_seal_at" -lt "$cloud_upload_at" ]; then
  ok "static validation precedes real runtime proof, sealing and upload"
else
  bad "static validation precedes real runtime proof, sealing and upload" \
    "Cloud verify ${cloud_verify_at:-none}, OP verify ${onprem_verify_at:-none}, runtime ${cloud_runtime_at:-none}, seal ${cloud_seal_at:-none}, upload ${cloud_upload_at:-none}"
fi

# Production Cloud publishes through release, after the same approval as OP. Intermediate artifacts
# must remain authenticated ciphertext even though this repository's Actions runs are public.
has   "Cloud GHCR waits until satellite publication is complete" cloud-ghcr 'needs:.*satellites'
has   "Cloud GHCR consumes the checked sealed archive" cloud-ghcr 'name: cloud-image-sealed'
has   "Cloud GHCR uses the production environment" cloud-ghcr 'environment: cloud-ghcr-release'
has   "Cloud publication grants the existing workflow token package write access" cloud-ghcr 'packages: write'
has   "Cloud publication supplies the existing workflow token fallback" cloud-ghcr 'GITHUB_TOKEN:.*github[.]token'

has   "Cloud GHCR uses the checked digest publisher" cloud-ghcr 'ghcr-publish[.]sh publish'
has   "Cloud and OP use the same release version" cloud-ghcr 'needs[.]version[.]outputs[.]version'
has   "Cloud GHCR publishes the verified archive digest" cloud-ghcr 'needs[.]release-images[.]outputs[.]cloud_digest'
has   "Cloud registers the published version with the control plane" cloud-ghcr 'node cloud-release-tooling/scripts/notify-cloud-release[.]mjs'
has   "Cloud notification tooling follows the workflow revision" cloud-ghcr 'ref:.*github[.]workflow_sha'
has   "Cloud notification tooling is checked out separately" cloud-ghcr 'path: cloud-release-tooling'
has   "Cloud notification checkout selects only its helper" cloud-ghcr 'sparse-checkout: scripts/notify-cloud-release[.]mjs'
has   "Cloud registration excludes older release lines" cloud-ghcr "if: needs.version.outputs.is_latest == 'true'"
has   "Cloud registration records the selected source branch" cloud-ghcr '^          RELEASE_BRANCH:.*needs[.]version[.]outputs[.]source_branch'
has   "Cloud registration sends the publisher's immutable image" cloud-ghcr 'CLOUD_IMAGE:.*steps[.]image[.]outputs[.]image'
has   "Cloud registration sends the checked image digest" cloud-ghcr 'CLOUD_IMAGE_DIGEST:.*needs[.]release-images[.]outputs[.]cloud_digest'
has   "Cloud determines Bedrock support from the checked Boot JAR" cloud-image 'BOOT-INF/classes/io/tapstate/app/ManagedAiConfiguration[.]class'
has   "Cloud registration sends the checked runtime capability" cloud-ghcr 'CLOUD_MANAGED_BEDROCK:.*needs[.]release-images[.]outputs[.]cloud_managed_bedrock'
has   "Cloud publication and registration serialize across versions" cloud-ghcr '^      group: tapstate-cloud-release-publication$'
has   "queued Cloud publications do not replace one another" cloud-ghcr '^      queue: max$'
cloud_publish_at="$(job cloud-ghcr | grep -n 'ghcr-publish[.]sh publish' | head -1 | cut -d: -f1)"
cloud_register_at="$(job cloud-ghcr | grep -n 'node cloud-release-tooling/scripts/notify-cloud-release[.]mjs' | head -1 | cut -d: -f1)"
if [ -n "$cloud_publish_at" ] && [ -n "$cloud_register_at" ] && [ "$cloud_publish_at" -lt "$cloud_register_at" ]; then
  ok "Cloud version registration follows checked image publication"
else
  bad "Cloud version registration follows checked image publication" \
      "publish ${cloud_publish_at:-none}, register ${cloud_register_at:-none}"
fi
hasnt "Cloud never rebuilds the approved image" cloud-ghcr 'buildx build|build-push-action'
hasnt "Cloud never downloads connector bytes again" cloud-ghcr 'stage-connectors|release download'
has   "cleanup waits for final Cloud publication" cleanup 'needs:.*cloud-ghcr'
has   "Cloud Boot JAR is sealed before public artifact storage" cloud-server-jar 'seal-cloud-artifact[.]mjs seal'
has   "Cloud OCI is sealed before public artifact storage" cloud-image 'seal-cloud-artifact[.]mjs seal'
has   "Cloud Boot JAR opens only with its producing attempt context" cloud-image 'needs[.]cloud-server-jar[.]outputs[.]sealed_context'
has   "Cloud OCI opens only with its producing attempt context" cloud-ghcr 'needs[.]release-images[.]outputs[.]cloud_sealed_context'
hasnt "the public artifact path cannot contain a plaintext Boot JAR" cloud-server-jar 'path: app/target/app-.*boot[.]jar'
hasnt "the public artifact path cannot contain a plaintext Cloud OCI" cloud-image 'path:.*cloud-image[.]tar'
hasnt "Cloud GHCR never receives AWS credentials" cloud-ghcr 'AWS_|ECR_|configure-aws-credentials'

# C6. The publish step edits the existing release; it never re-sends a body. Re-running the action
# that assembled the draft would overwrite whatever the approver wrote, and nothing would say so.
#
# It reaches that release by its id, which nothing can change, and never by its tag name, which the
# approver can. Editing a draft's body through the API without re-sending `tag_name` blanks the tag
# to `untagged-<hex>`, and editing that body at the approval point is one of the four things the
# design asks the approver to do. Measured 2026-09-02: one such edit took out the publish and the
# cleanup meant to catch it in the same run, because both looked the release up by a name it no
# longer answered to. It left an orphan draft nothing would collect, and spent the version.
has   "publishing edits the draft that was reviewed" publish 'releases/\$\{\{ needs\.draft\.outputs\.id \}\}'
hasnt "and never by the tag the approver can blank"  publish 'gh release (edit|view|delete)'
# Addressing by id alone would be worse than the bug it fixes: it finds the release and publishes it
# under `untagged-<hex>` -- a real tag on a real release, instead of a run that failed loudly. So the
# publish states the tag it means, and a blanked one is repaired on the way out.
# The field as sent, not the word: the step also reads `.tag_name` back out of the response, and a
# case matching the bare word was satisfied by that readback while the field itself was gone.
has   "and states the tag it means"                  publish '\-f tag_name='
hasnt "publishing re-sends no body"                  publish '\-\-notes|body_path|body:'
hasnt "and does not run the release action again"    publish 'action-gh-release'

# C16. Publishing is what the rest of the release is supposed to hear about, and the credential
# decides whether anybody hears it. An event caused by GITHUB_TOKEN starts no workflow run, so a
# draft published with it delivers `release: published` to nothing -- and the deployment that puts
# the newly released installer on the domain the README tells people to pipe into sh is triggered by
# exactly that event. Measured 2026-09-03: two releases went out that way and the site kept serving
# the version before them, with every run green, every pin correct, and nothing red anywhere. The one
# release that did reach it had been published by a person.
#
# So the token is pinned in both directions. Asserting only the app token would pass on a step that
# had both; asserting only the absence would pass on a step with no token at all, which fails in a
# way that at least stops.
hasnt "publishing does not use the credential GitHub makes inert" publish 'GH_TOKEN: \$\{\{ github\.token \}\}'
has   "and uses one whose events are delivered"                   publish 'GH_TOKEN: \$\{\{ steps\.token\.outputs\.token \}\}'
has   "minted in this job"                                        publish 'create-github-app-token'
# And minted before the image push, which is the first act in this job that cannot be taken back. A
# credential that cannot be minted is the one failure this job can still have, and having it after
# the push leaves an image in the registry for a release that never happened. Ordering inside a job
# is invisible to every other case here, and moving a step is the tidy-up that would do it.
tok_at="$(job publish | grep -n 'create-github-app-token' | head -1 | cut -d: -f1)"
push_at="$(job publish | grep -n 'imagetools create' | head -1 | cut -d: -f1)"
if [ -n "$tok_at" ] && [ -n "$push_at" ] && [ "$tok_at" -lt "$push_at" ]; then
  ok "and minted before anything irreversible"
else
  bad "and minted before anything irreversible" \
      "token step at line ${tok_at:-none} of the job, image push at ${push_at:-none}"
fi

# C7. Rejected, timed out, or failed on the way: the draft is the one thing a rejection can leave
# behind that still looks publishable. By id for the same reason publishing is: the edit that blanks
# the tag orphans the draft, and this is the step that was supposed to collect it.
has "a rejected run deletes its draft"        cleanup '\-X DELETE .*releases/\$\{\{ needs\.draft\.outputs\.id \}\}'
hasnt "and not by the tag either"             cleanup 'gh release (view|delete)'
has "and only when nothing was published"     cleanup "publish.result != 'success'"
# The documentation site was asked, in an issue, to publish a version that is now not being released.
# Nothing retired that request: two abandoned attempts at one version left two open issues asking for
# it, and the person they are assigned to had no way to tell either from a real one.
has "and retires the request it made of the documentation site" cleanup 'docs-release[.]sh retire'
# And the image, which is the third thing an abandoned attempt leaves behind and the one nothing
# used to collect. The design enumerated two endings after the approval -- everything goes out, or
# nothing is left -- and in neither of them does an image exist without a release, so no step was
# written for it. There is a third: approved, image pushed, and the publish that follows it in the
# same job fails. Measured 2026-09-02 -- `ghcr.io/<repo>:0.4.1` sat in the registry for hours with
# no release, no tag, and nothing anywhere that would ever have removed it.
#
# The image is pushed BEFORE the release is published and stays that way: publishing fires the
# install-site deployment and the clean-environment smoke, and both pull the image the moment the
# release exists. Pushing afterwards would redden those on a release that is actually fine. So the
# ordering stands, and the attempt is made atomic from the other end instead.
has "and retires the image it pushed"         cleanup 'packages/container/.*versions'
has "and holds the permission to do that"     cleanup 'packages: write'
# Draft and documentation cleanup stay behind the publication guard. Image cleanup also requires
# publication to have started so an attempt that never reached it cannot delete a versioned image.
if [ "$(job cleanup | grep -cE "publish[.]result != 'success'")" = 2 ]; then
  ok "draft and documentation cleanup require an unpublished release"
else
  bad "draft and documentation cleanup require an unpublished release" "expected two step-level guards"
fi
if grep -A1 -F 'name: retire the image this attempt pushed' <<<"$(job cleanup)" |
   grep -Fxq "        if: needs.publish.result == 'failure' || needs.publish.result == 'cancelled'"; then
  ok "image cleanup requires a failed or cancelled publication job"
else
  bad "image cleanup requires a failed or cancelled publication job" "missing the attempt guard"
fi

# --- one dispatch: freeze main before checking and pinning the sources -----------------------------
has "the release pins its own commit"     version 'git/refs'
has "and pins every satellite"            version 'satellites[.]sh branch'
has "and asks the documentation site"     version 'docs-release[.]sh open'
# The gate writes the follow-ups it let past to a file and the request reads it, in two steps of this
# job, and the end of the release does the same thing again in another. Nothing anywhere fails if the
# two names stop matching: the gate writes its file, the request finds none, and the issue goes out
# with no section -- which is character-for-character what "nothing is outstanding" looks like. So
# what is pinned is that each job names one path twice.
for j in version satellites; do
  n="$(job "$j" | grep -cF 'RUNNER_TEMP/docs-open.tsv')"
  if [ "$n" = 2 ]; then
    ok "the follow-ups written in '$j' are read in '$j'"
  else
    bad "the follow-ups written in '$j' are read in '$j'" \
        "wanted the same path named twice (written, then carried into the issue), got $n"
  fi
done
has "and refuses a branch that exists"    version 'already exists'

# The Nightly verdict precedes the production builds, which still verify their own assets.
has "the pin checks required CI against the exact source SHA" version 'release-wait-checks[.]sh'
has "only mainline releases use the optional main CI check" version "if: inputs[.]check-main-ci && inputs[.]maintenance-tag == ''"
hasnt "the release gates temporarily omit required main CI lookups" gates 'checks-on-commit[.]sh|\-\-from-ruleset|required CI green'
has "the Nightly gate follows the short pin job" nightly '^    needs: version$'
has "the release derives maintenance sources from the base tag" version 'release-maintenance[.]py'
hasnt "maintenance candidates may be the latest version" version 'grep.*is_latest=false'
has "maintenance dispatch requires explicit satellite SHAs during pinning" version "REQUIRE_PINNED_SHA:.*inputs[.]maintenance-tag != ''"
has "maintenance dispatch requires explicit satellite SHAs during publication" satellites "REQUIRE_PINNED_SHA:.*inputs[.]maintenance-tag != ''"
has "satellite Latest follows the computed version" satellites 'RELEASE_IS_LATEST:.*needs[.]version[.]outputs[.]is_latest'
hasnt "the release no longer accepts a dispatch commit" version 'inputs[.]commit'
has "the Nightly gate receives the pinned source" nightly 'SOURCE_SHA:.*needs[.]version[.]outputs[.]sha'
has "the Nightly gate runs the dispatch-and-reuse helper" nightly 'run: python3 [.]github/scripts/release-nightly[.]py'
has "cleanup observes the Nightly gate" cleanup 'needs:.*nightly'
has "maintenance always requires Nightly" nightly "if: inputs[.]check-nightly [|][|] inputs[.]maintenance-tag != ''"
for j in cli-native release-images; do
  has "$j waits for the Nightly gate" "$j" 'needs:.*nightly'
  has "$j skips repeated smoke in Release" "$j" '^      skip-smoke: true$'
  has "$j only treats Nightly as optional when disabled" "$j" "!inputs[.]check-nightly.*needs[.]nightly[.]result == 'skipped'"
done
has "the native build uses the shared workflow" cli-native 'uses: [.]\/[.]github/workflows/cli-native\.yml'
has "and uses the pinned source" cli-native 'source-sha: \$\{\{ needs\.version\.outputs\.sha \}\}'
has "and uses the computed release version" cli-native 'release-version: \$\{\{ needs\.version\.outputs\.version \}\}'
workflow_saved="$workflow"
workflow="$here/../workflows/cli-native.yml"
has "the native build installs the locked toolchain" cli-native 'install-liberica-nik\.sh'
has "the installer comes from the workflow revision or PR head" cli-native 'ref: \$\{\{ github\.event\.pull_request\.head\.sha \|\| github\.sha \}\}'
has "the native build can select an older release source" cli-native 'ref: \$\{\{ inputs\.source-sha \}\}'
has "the native CLI smoke runs" cli-native 'native-smoke\.sh'
has "and so does the sidecar smoke" cli-native 'mcp-smoke\.sh'
smoke_guard cli-native "native smoke (black-box against the produced binary, offline + online)"
smoke_guard cli-native "MCP stdio smoke (Boot JAR sidecar)"
workflow="$workflow_saved"
has "the release gate requires the CLI distribution build" gates 'needs:.*cli-native'

# --- the gate is upstream of the draft -------------------------------------------------------------
has "the draft waits on the gate" draft 'needs:.*gates'
has "the release gate requires the Nightly result" gates 'needs:.*nightly'
for j in reactor-regression connectors join-perf; do
  hasnt "Release has no standalone $j job" "$j" '.'
done
has  "the draft uses the release notes it assembles" draft 'body_path: release-notes[.]md'
has  "and GitHub appends its own list"        draft  'generate_release_notes: true'

# The draft is a draft, and creates no tag until somebody publishes it.
has "the release starts as a draft"           draft  'draft: true'

# --- the version write-back runs for the newest line and no other -------------------------------
# The condition is the whole job. Opening the write-back for a fix to an older line walks the default
# branch's version backwards -- 0.5.1 replacing 0.6.0 -- in a pull request where all six pins agree
# with each other, so every check that compares them is green and the person merging has no reason to
# look twice. Whether a release is the newest line is decided elsewhere and has its own cases; what is
# unheld without this one is that the job asks. Deleting the `if` leaves the workflow valid, every
# other case here passing, and the failure arriving as a version number nobody can explain.
has "the write-back only opens for the newest line" write-back "needs[.]version[.]outputs[.]is_latest == 'true'"

has "the image build receives the exact release commit" release-images 'source-sha:.*needs[.]version[.]outputs[.]sha'
has "release calls the shared image workflow" release-images 'uses: .*release-images[.]yml'
hasnt "production release cannot run in OP candidate mode" release-images 'onprem-only:'
has "the shared image workflow receives the frozen Web commit" release-images 'web-sha:.*needs[.]version[.]outputs[.]web_sha'
has "the shared image workflow receives the release version" release-images 'release-version:.*needs[.]version[.]outputs[.]version'
hasnt "the release gate cannot tolerate failed prerequisites" gates '^    continue-on-error:'
for j in server-image cloud-server-jar cloud-image; do
  has "$j checks out the caller's immutable source" "$j" 'ref:.*inputs[.]source-sha'
  hasnt "$j cannot ignore a failed build or smoke" "$j" '^    continue-on-error:'
done
for j in server-image cloud-image; do
  hasnt "$j retains its default success guard" "$j" '^    if:'
done
if [[ "$(job cloud-server-jar | grep '^    if:')" == "    if: \${{ !inputs.onprem-only }}" ]]; then
  ok "the Cloud build only skips in explicit OP candidate mode"
else
  bad "the Cloud build only skips in explicit OP candidate mode" "unexpected Cloud job guard"
fi

# --- everything is built from the commit the version job resolved -------------------------------
# The `commit` input is what makes a release from an older line possible at all, and it defaults to
# the ref the dispatch ran on. So a job that checked out `github.ref` instead is indistinguishable
# from a correct one on every dispatch from `main`: same tree, same artifacts, same green run. It
# diverges only on the case the input exists for, and there it builds the wrong line's code under the
# right line's version number and publishes it -- with nothing red anywhere.
for j in gates draft publish; do
  has "$j builds the commit the version job resolved" "$j" 'ref: \$\{\{ needs\.version\.outputs\.sha \}\}'
done
# And the release that comes out says so, which is the half a reader can check afterwards.
has "the draft is attached to that commit" draft 'target_commitish: \$\{\{ needs\.version\.outputs\.sha \}\}'

# --- every needs.<job>.outputs.<name> is one the job actually declares --------------------------
# An undeclared output is not an error anywhere: the expression resolves to the empty string, the
# step runs with a missing argument, and what fails is whatever the argument was for -- somewhere
# else, saying something else. This one shipped: the tag the version counted up from was written to
# the step's output and never lifted to the job's, so both jobs that read the release range would
# have received nothing and refused every release.
missing=""
while IFS= read -r ref; do
  [ -n "$ref" ] || continue
  from="$(printf '%s' "$ref" | cut -d. -f2)"
  what="$(printf '%s' "$ref" | cut -d. -f4)"
  if [ "$from" = freeze ]; then
    outputs="$(sed -n '/^  workflow_call:$/,/^    inputs:$/p' "$here/../workflows/release-freeze.yml")"
  elif [ "$from" = release-images ]; then
    outputs="$(sed -n '/^    outputs:$/,/^permissions:$/p' "$images")"
  else
    outputs="$(job "$from" | awk '/^    outputs:$/ { inside = 1; next } /^    [a-z]/ { inside = 0 } inside')"
  fi
  grep -qE "^      ${what}:" <<<"$outputs" || missing="${missing} ${ref}"
done <<EOF
$(grep -hoE 'needs\.[a-z][a-z0-9_-]*\.outputs\.[a-z_][a-z0-9_]*' "$workflow" "$images" | sort -u)
EOF
if [ -z "$missing" ]; then
  ok "every output read from another job is one that job declares"
else
  bad "every output read from another job is one that job declares" "undeclared:${missing}"
fi

# Verify the public Nightly entry point and the shared workflows that it actually calls.
nightly="$here/../workflows/nightly-test.yml"
triggers() {
  awk '/^on:$/ { inside = 1; next } /^[^ ]/ { inside = 0 }
       inside && /^  [a-z_]+:/ { sub(/:.*/, ""); sub(/^  /, ""); print }' "$1" | sort
}
feature="$here/../workflows/nightly-feature-test.yml"
basic="$here/../workflows/nightly-basic-test.yml"
if [ "$(triggers "$nightly")" = workflow_dispatch ] &&
   [ "$(triggers "$feature")" = $'workflow_call\nworkflow_dispatch' ] &&
   [ "$(triggers "$basic")" = $'workflow_call\nworkflow_dispatch\nworkflow_run' ] &&
   [ "$(triggers "$here/../workflows/nightly-batch.yml")" = workflow_dispatch ] &&
   grep -qF -- 'nightly_batch_control.py' "$here/../workflows/pipeline-performance-health.yml"; then
  ok "Nightly is dispatched by health reconciliation or manually"
else
  bad "Nightly is dispatched by health reconciliation or manually" "unexpected Nightly triggers"
fi
for helper in release-images real-connectors; do
  if [ "$(triggers "$here/../workflows/$helper.yml")" = workflow_call ]; then
    ok "$helper only runs inside a caller"
  else
    bad "$helper only runs inside a caller" "the helper still has an independent trigger"
  fi
done
if [ "$(triggers "$here/../workflows/join-perf.yml")" = $'pull_request\nworkflow_call' ]; then
  ok "Join retains its path-filtered PR validation and runs on a call"
else
  bad "Join retains its path-filtered PR validation and runs on a call" "unexpected Join triggers"
fi
release_workflow="$workflow"
workflow="$nightly"
has "Nightly validates the explicit source against default branch history" source 'git merge-base --is-ancestor'
has "Nightly verifies the resolved commit" reactor-regression 'source-sha:.*needs[.]source[.]outputs[.]sha'
has "Nightly selects the OP mode from an explicit Web commit" release-images 'onprem-only:.*inputs[.]candidate-op-web-sha'
has "the candidate Web commit must be a full SHA" prepare 'web_sha.*\[0-9a-f\].*40'
for job_id in reactor-regression real-connectors cli-native gate-selftests distribution; do
  has "$job_id is omitted from the OP candidate run" "$job_id" '^    if:.*!inputs[.]candidate-op-web-sha'
done
has "Nightly Maven resolves against the pinned source" maven-inputs 'source-sha:.*needs[.]source[.]outputs[.]sha'
has "Nightly reactor waits for the shared Maven inputs" reactor-regression '^    needs:.*maven-inputs'
has "Nightly connectors wait for the shared Maven inputs" real-connectors '^    needs:.*maven-inputs'
has "Nightly requires Maven input preparation" verify-full-nightly 'needs:.*maven-inputs'
has "the failure alert names Maven input preparation" notify-feishu 'failed[+]=[(]maven-inputs[)]'
has "the failure alert observes reactor regression" notify-feishu 'needs:.*reactor-regression'
has "the failure alert names reactor regression" notify-feishu 'failed[+]=[(]reactor-regression[)]'
for j in real-connectors cli-native release-images; do
  has "Nightly calls the shared $j workflow" "$j" "uses: .*${j}[.]yml"
  has "Nightly pins $j to the resolved commit" "$j" 'source-sha:.*needs[.]prepare[.]outputs[.]source-sha'
  has "Nightly requires $j in the complete suite" verify-full-nightly "needs:.*$j"
  has "the failure alert observes $j" notify-feishu "needs:.*$j"
done
hasnt "Nightly omits the standalone Join performance matrix" join-perf '.'
hasnt "Nightly completion excludes the Join performance matrix" verify-full-nightly 'join-perf'
hasnt "Nightly alerts exclude the Join performance matrix" notify-feishu 'join-perf|JOIN_PERF'
for j in prepare gate-selftests distribution; do
  has "the failure alert observes $j" notify-feishu "needs:.*$j"
done
has "Nightly requires the reactor in the complete suite" verify-full-nightly 'needs:.*reactor-regression'
has "Nightly requires every full-suite dependency to pass" verify-full-nightly 'all.*result == "success"'
for j in cli-native release-images; do
  hasnt "Nightly keeps $j smoke enabled" "$j" 'skip-smoke:'
done
has "Nightly runs the release script self-tests" gate-selftests 'run:.*release-gate-selftests[.]sh'
has "Nightly checks the complete assembled distribution" distribution 'bash .*prepare-release-distribution[.]sh'
has "Nightly verifies both CLI and image artifacts" distribution 'needs:.*cli-native.*release-images'
has "Nightly only sends Feishu alerts for scheduled failures" notify-feishu     "if:.*github[.]event_name == 'schedule'.*contains[(]needs[.][*][.]result, 'failure'[)]"
if grep -qE 'contents: write|packages: write|gh release create|docker push|softprops/action-gh-release' "$nightly"; then
  bad "Nightly does not publish or register a release" "Nightly contains a publish operation"
else
  ok "Nightly does not publish or register a release"
fi
workflow="$feature"
has "Feature uses the source resolver" source 'nightly-source[.]py'
has "Feature selects its reactor partition" reactor-regression 'nightly-lane: feature'
has "Feature selects its connector partition" real-connectors 'nightly-lane: feature'
has "Feature retains full build and distribution admission" verify-full-feature 'needs:.*cli-native.*release-images.*distribution'
hasnt "Feature has no group notification job" notify-feishu '.'
workflow="$basic"
if sed -n '/^run-name:/,/^on:/p' "$basic" | grep -qF "github.event.workflow_run.run_attempt == 1" &&
   grep -qF 'Nightly Basic Test (ineligible predecessor)' "$basic"; then
  ok "ineligible successors cannot acquire a full Basic release title"
else
  bad "ineligible successors cannot acquire a full Basic release title" "manual or rerun predecessors would pollute complete release candidates"
fi
has "Basic uses the source resolver" source 'nightly-source[.]py'
has "Basic selects its reactor partition" reactor-regression 'nightly-lane: basic'
has "Basic selects its connector partition" real-connectors 'nightly-lane: basic'
has "Basic independently requires its own test jobs" verify-full-basic 'needs:.*reactor-regression.*real-connectors'
has "Basic requires every own dependency" verify-full-basic 'all.*result == "success"'
has "Basic notification can resolve the scheduled source" notify-feishu 'fetch-depth: 0'
has "Basic group notification requires the daily handoff" notify-feishu "if:.*github[.]event_name == 'workflow_run'"
has "Basic group notification excludes reruns" notify-feishu "if:.*github[.]run_attempt == '1'"
has "Basic notification has a bounded delivery budget" notify-feishu 'timeout-minutes: 5'
has "Basic sends both test outcomes" notify-feishu 'if:.*always[(][)]'
has "Basic publishes failure when its full check was prevented from running" notify-feishu "RESULT: .*verify-full-basic[.]result == 'skipped' && 'failure'"
for suite in "$basic" "$feature"; do
  if sed -n '/^run-name:/,/^on:/p' "$suite" | grep -qF "github.ref == format('refs/heads/{0}', github.event.repository.default_branch)"; then
    ok "$(basename "$suite") restricts the full dispatch title to the default branch"
  else
    bad "$(basename "$suite") restricts the full dispatch title to the default branch" "a diagnostic run can appear to have the complete release profile"
  fi
done
workflow="$here/../workflows/nightly-batch.yml"
for lane in basic feature; do
  has "Batch waits for Maven and starts $lane independently" "$lane" '^    needs: \[source, maven-inputs\]$'
  has "Batch gives $lane the same sealed Maven input" "$lane" 'batch-maven-input-id:.*needs[.]maven-inputs[.]outputs[.]artifact-id'
  has "Batch gives $lane the same pinned source" "$lane" 'batch-source:.*needs[.]source[.]outputs[.]sha'
  has "Batch delegates $lane to its existing suite" "$lane" "uses: .*nightly-$lane-test[.]yml"
done
workflow="$here/../workflows/pipeline-performance.yml"
# shellcheck disable=SC2016  # Match the workflow expression literally.
if job prepare | sed -n '/name: Select and allocate formal cases/,/uses: actions\/upload-artifact/p' | grep -qF 'GH_TOKEN: ${{ github.token }}'; then
  ok "performance source-lineage query has its own token"
else
  bad "performance source-lineage query has its own token" "the selection step cannot read its Feature root"
fi
workflow="$here/../workflows/reactor-regression.yml"
# shellcheck disable=SC2016  # Match the deferred shell variable literally.
has "reactor validates the requested partition" verify-regression 'expected="nightly-\$NIGHTLY_LANE"'
has "reactor preserves fixture selection for older source planners" test-shards 'if: startsWith.*matrix[.]shard.*e2e-'
has "reactor preserves the original App input context" test-shards 'if.*SHARD.*== app-'
workflow="$here/../workflows/join-perf.yml"
has "the shared Join workflow checks out the requested commit" join-perf 'ref:.*inputs[.]source-sha'
has "the shared Join workflow invokes the matrix runner" join-perf 'run: bash [.]github/scripts/join-perf[.]sh$'
join_runner="$here/join-perf.sh"
if grep -Eq '^[[:space:]]*-Djoinperf[.]scenarios=F1,F2,I1,I2,I3,I4,R1,R2,R3,R4,R5[[:space:]]' "$join_runner"; then
  ok "the Join runner runs all eleven scenarios"
else
  bad "the Join runner runs all eleven scenarios" "the runner has an incomplete scenario set"
fi
if grep -Eq '^[[:space:]]*-Djoinperf[.]tiers=hot,mixed,cold[[:space:]]' "$join_runner"; then
  ok "the Join runner runs all three tiers"
else
  bad "the Join runner runs all three tiers" "the runner has an incomplete tier set"
fi
has "the shared Join workflow requires the complete result" join-perf 'rows.*-ne 34'
hasnt "the shared Join workflow cannot ignore a failing suite" join-perf 'continue-on-error:'
workflow="$release_workflow"

if python3 "$here/release-cloud-dev-gates-test.py"; then
  ok "the actual distribution-completeness check blocks Cloud dev publication"
else
  bad "the actual distribution-completeness check blocks Cloud dev publication" \
      "the release dependency graph or one of its negative controls failed"
fi

if python3 "$here/release-maintenance-test.py"; then
  ok "maintenance resolution uses the exact reviewed refs across repositories"
else
  bad "maintenance resolution uses the exact reviewed refs across repositories" "see fixture failures above"
fi

if python3 "$here/release-nightly-test.py"; then
  ok "the Nightly gate distinguishes complete evidence from runs that cannot authorize a release"
else
  bad "the Nightly gate distinguishes complete evidence from runs that cannot authorize a release" "the Actions API fixture checks failed"
fi

has "Sonar refresh follows publication and post-publication work" release-sonar 'needs:.*publish, satellites, cloud-ghcr, write-back'
has "Sonar refresh requires successful publication" release-sonar "needs[.]publish[.]result == 'success'"
has "Sonar refresh only runs for the latest release line" release-sonar "needs[.]version[.]outputs[.]is_latest == 'true'"
has "the pin captures the main analysis" version 'release-sonar[.]py resolve'
has "the baseline uses the pinned analysis" release-sonar 'release-sonar[.]py record.*ANALYSIS'
hasnt "the baseline cannot dispatch workflows" release-sonar 'actions: write|workflow run|/dispatches'
has "approval rechecks the pinned analysis" publish 'release-sonar[.]py verify.*ANALYSIS'
has "image cleanup receives the verified push output" cleanup 'IMAGE_DIGEST:.*needs[.]publish[.]outputs[.]image_digest'
has "image cleanup verifies draft retirement" cleanup 'DRAFT_DELETED:.*steps[.]discard-draft[.]outputs[.]deleted'
has "freeze precedes pinning" version '^    needs: freeze$'
has "unfreeze runs even after a skipped cleanup" unfreeze 'if: always[(][)]'
has "cleanup waits for the Sonar refresh" cleanup 'needs:.*release-sonar'
if python3 "$here/release-sonar-test.py"; then
  ok "Sonar analysis reuse, retry and version handling"
else
  bad "Sonar analysis reuse, retry and version handling" "the offline release SonarQube fixtures failed"
fi

printf '\n%s passed, %s failed\n' "$passed" "$failed"
[ "$failed" = 0 ]
