# CI lane placement and cost review

Maintenance contract: every pull request answers the **CI cost delta and lane
placement** line in the pull request template. The author measures the delta and
explains the placement; the reviewer assesses the cost. `catalog-scripts` runs
`one-verify.sh` and its smoke cases against the actual workflows. Changes to the
trigger policy or test ownership must retain those regressions.

`ci.yml` owns the sharded reactor suite admitted by the `build` aggregate.
Pull requests and pushes to `main` run all discovered unit and architecture
tests plus the integration methods, examples, and classes in
[`ci-fast-integration.json`](../ci-fast-integration.json). New integration
tests join full regression automatically. Release reuses the existing main
analysis. Ordinary manual CI runs the full reactor, including on tags, and
tag runs leave SonarQube main unchanged.
Automatic feature-branch testing runs on pull request creation
and updates.
This avoids a second suite both when a pull request already exists and when it
is opened after a branch push. Before opening a pull request, explicitly run
`gh workflow run ci.yml --ref <branch>` when CI validation is needed. Manual runs
are deliberate additional executions and are not automatic duplicate runs. They
include Sonar analysis and its quality gate when repository secrets are present;
there is no separate cheap branch-push lane. CI and manual PR analysis share a
Sonar concurrency group with cancellation disabled so in-flight server analyses
finish. A newer PR update can therefore wait for the active run.
Fork pull requests retain the same tests and explicit missing-secret Sonar
notice; manual trusted Sonar analysis remains a separate maintainer action.

## Shared Maven dependencies

The default-branch publisher verifies the public Maven repository and the two
Linux runner architectures. It advances `ci/maven-dependency-cache` only after
the exact Actions cache generation can be restored and verified. Recurring
publication and rollback require an active ruleset preventing deletion and
non-fast-forward updates. The publisher needs GitHub Actions write access to
this reference.

For an initial cache measurement before the ruleset is active, manually run
**Publish shared Maven dependencies** on the default branch with mode **pilot**.
The verified generation is published only by creating a state reference that
does not yet exist. The optional `pilot-progress-source` accepts the SHA of a
previous main commit with retained stable downloads. The publisher resolves
the current SNAPSHOT inputs and runs the full validation for the pinned source.
Keep the reference intact during the measurement. Enable the ruleset before
publishing another generation or rolling back.

CI and Nightly seal their resolved inputs for each run. Re-running a consumer
uses that original artifact. Start a new run if the artifact has expired.
Download receipts and the Maven preparation job report the restored generation.

Use **Publish shared Maven dependencies** on the default branch to refresh,
resume validated downloads, build from empty, or roll back to the previous
verified generation. A failed preparation leaves the serving generation active.
GitHub cache eviction can remove either generation. In that case use a clean
rebuild to restore the dependency cache. During migration, verify the key and
SNAPSHOT manifest in PR CI, image smoke, and Nightly before comparing wall time.

## Prose-only pull requests

The planner uses the classifier and its controls from the event's base commit to
inspect the original PR commit identities and complete Git diff. A base without
those controls selects full CI.
Changes limited to regular, non-executable root README, contribution, security,
code-of-conduct or changelog pages, or Markdown pages under `docs/`, use the
lightweight documentation route. Existing documentation and hygiene gates still
run. The stable `installer`, `build` and `sonarqube` checks explicitly report that compilation,
tests, images and analysis were not evaluated. No test or coverage receipts are
invented for this route.

Code, scripts, fixtures, build files, workflows, mixed changes, symlinks,
executable files and unknown comparisons retain full CI. Main pushes, release
tags and manual dispatch always retain full CI, including documentation-only
commits. The routing fixtures run in the planner; workflow shape controls retain
the full suite and required check names.

## Editable Pipeline models

The app PR/main integration shard runs `DraftModelSaveRefreshIT` against MongoDB.
The source-swap case counts actual column derivations after saving a draft. The
affected Filter must run once and the independent Filter must run zero times.
The HTTP case compares the selected model ID with a Jet sample preview and
counts database commands for saved, cold and warm queries. It exercises cursor
continuation on a 130-table source. The Mongo integration shard checks calculation
lease takeover and retention of current and pending snapshots. Track longer
running latency trends in Nightly. The PR assertions cover operation counts.

The JS parser and output-model unit tests cover field presence, nullability and
the output of each emit or return. The draft HTTP case verifies how those fields
reach a target selector. PR and main run `a-script-emits-two-distinct-rows`
with the built-in file connector in both execution modes. It checks the two
row images captured by successive emits and the final count after returning
null. Nightly runs the MySQL and MongoDB example
`a-script-reshapes-the-assembled-document` with the published connectors to
verify the document rewritten by a child insert after Nest.

## Target match fields

PR and main run the unit cases for stopped target selection, key pairing,
source retention and writer coverage. `NativeStoppedTerminalRecheckTest`
changes the configuration revision, desired state, execution plan or checkpoint during
comparison and verifies that the original stop can no longer authorize it.

The full connector suite runs `a-filtered-order-matches-its-renamed-key` and
`renamed-tables-choose-their-own-match-fields` in both execution modes.
`ExplicitTargetKeyIT` also interrupts the preparation write on a local replica
set. It checks that private windows, shared subscriptions and target receipts
survive the failure, then retries the same selection and checks the queued
changes. These cases require the published MySQL and MongoDB connectors.
Managed Atlas checks use the controlled fixture in `RealMySqlToAtlasPipelineIT`.

## Hundred-table verification

`AHundredTablesShareTheSinksWritersIT` runs in the default verification inventory.
It covers 100 tables with 3 rows each, 4 shared sink writers and 2 members. Startup
remains bounded to 2 minutes; delivery is bounded to 4 minutes. Artifact apply
retains the shared 30-second request budget. Model records are written in bounded
groups using the original guarded transactions.

The investigation and restoration context is tracked in
[#911](https://github.com/tapstate/tapstate/issues/911). The original target,
batch-isolation and writer-count assertions remain enabled. Default CI must
retain an executed result for this case rather than count a skipped result as a
pass.

With JDK 21, Maven and an already-running Docker daemon, it can also run alone:

```sh
.github/scripts/hundred-table-diagnostic.sh
```

The independent entry requires a fresh report with one executed test and zero
skips. It supplements the normal shard result and does not replace aggregate
admission.

## Nightly Basic Test and Nightly Feature Test

`pipeline-performance-health.yml` reconciles the daily Nightly slot from
01:06 Asia/Shanghai. It dispatches a `nightly-batch.yml` run with one pinned
default-branch revision from the coordinator event admitting the slot for both
suites. A missed slot uses the revision of the first coordinator event that
can admit it. Recovery preserves that revision across further attempts.
Basic and Feature run independently. Recovery keeps the original slot and
source and selects only a suite with no recorded test execution. If the old
daily schedule already launched a run on the cutover date, the new schedule
starts on the following date. The
performance handoff reads a terminal Basic group with actual test execution.
It retains its own version selection, seven-hour budget and notification policy.
See [Test placement](#test-placement) for the selection rules.

Feature also retains native CLI and MCP bundles for four platforms, paired Cloud
and OP image smoke, release-script self-tests and distribution completeness.
A manual Nightly Test Batch can select both groups or one group. The direct
suite workflows still support individual diagnostics, including `reactor-only`
and an earlier pinned `source-sha` with a split policy. For older source revisions,
use the original full scope of the legacy, manual-only `nightly-test.yml`.
Nightly stores Actions artifacts; publication and registration belong to release.

An automated CI follow-up supplies a canonical UUID in `automation-key`,
`scope=both` and an exact default-branch `source-sha`. The request cannot also
select a daily slot or generation. Both source artifacts retain the same
`automation_key` and actual tested source. Its title includes `Auto <UUID>`
so a dispatcher can reconcile a request whose response was lost. These batches
run Basic and Feature and produce no performance handoff or batch messages.
The report consumer also excludes this explicit purpose during fallback recovery.

Release requires complete first-attempt Basic and Feature evidence for the same
pinned commit and the default upstream connector-input mode. It reuses eligible
results, waits for active runs and dispatches whichever suites are missing under
one shared waiting deadline. Full and partial profiles remain distinct, and each
suite verifies its own connector inputs. No cross-suite connector-digest equality
or performance gate is added. Earlier source revisions retain their original
full Nightly evidence path. Maintenance patches also use that full manual
workflow, which validates the pinned backend, Web commit and patch version.
Release still builds and checks the pinned
CLI/MCP, OP/Cloud and distribution artifacts.

Release checks required main CI during pinning when enabled. The selected
Nightly evidence gate must pass before release builds start.

For a pre-merge OP candidate, select the Runtime work branch and pass the
matching full Web commit SHA as `candidate-op-web-sha` in Nightly Feature Test. It runs the same
on-prem image and native archive build used for release. Download the archive
and checksum from the run's Actions artifacts. The candidate runs only the
on-prem build and its packaging checks.

The batch retains first-attempt notification intents independently of test
results. A scheduled Basic report is for the test group, and a scheduled
Feature report is for the Nightly owner. A manual full run produces one combined
private report. Direct single-suite runs, release runs and reruns do not create
batch messages. The scheduled Basic report uses the existing Basic group
webhook. The authorized delivery host uses `consume-nightly-delivery.py` and
the Feishu CLI to confirm that group message and send and confirm the owner
reports. The delivery host can inspect one run or a time window using the
same durable receipt ledger. An ambiguous send requires readback before it
can be retried. To reconcile a Basic webhook that returned an ambiguous
response, an operator with repository tag write access runs
`consume-nightly-delivery.py --confirm-basic-receipt --run RUN_ID` with the
configured group and ledger. The command verifies the existing message in
that group and records the matching reservation without sending another
message. Add `--basic-slot YYYY-MM-DD` to look up one dated report directly,
including when a scheduled health run owns several reports or its historical
tag listing is unavailable.

If Basic delivery remains unresolved, the health job reports the affected
date and, when known, the report run in its Actions error annotation and step
summary. Use that pair for the exact inbox check. Keep the reservation and its
transport claim if the inbox has no exact match. An empty search cannot
establish that the webhook rejected the request. Record the date, run, and
transport evidence for the Nightly maintainer. If the maintainer independently
confirms non-delivery, they can authorize a separately identified corrective
notice. Keep the original claim for audit and avoid deleting or changing tags
to force a retry. The sender retries only a definitive rejection it can verify.
The webhook also serves already-started legacy batches.
Performance notifications use their existing channel.

## Nightly Maven prewarm

The full reactor and connector witness shards use one Maven preparation job.
It resolves through the TapData Nexus Central proxy, publishes a verified
repository for offline shard builds, and retains stable downloads across runs.
Each new Nightly resolves moving SNAPSHOTs again. A retry of an existing Nightly
uses that run's original sealed repository.

Run the preparation alone from a terminal or the Actions tab on the default
branch. The workflow skips test shards, images, and distribution builds.

```sh
gh workflow run nightly-maven-prewarm.yml --ref main -f mode=resume
gh workflow run nightly-maven-prewarm.yml --ref main -f mode=clean
```

- `resume` continues compatible stable downloads retained by a failed prewarm.
  Without newer unfinished progress, it starts from the latest verified cache.
- `clean` starts with an empty local repository. The previous verified cache
  remains usable until the replacement passes offline verification.
- Maven commands that encounter a Central HTTP 429, or time out after making
  download progress, get up to three attempts in the same job. If preparation
  fails, the job retains stable downloads for a new `resume` dispatch.
  Nightly uses the verified cache.

## Real connector fixture inputs

The real-connectors workflow is called independently by both Nightly suites. Its default
Nightly input policy builds seven checked upstream connector kinds,
including `mongodb-atlas` and `aws-rds-mysql`. Connector production uses Maven
3.9.16 with a verified distribution checksum. Its snapshot manifest, sealed JAR
set and witness admission must agree; adding unchecked files to a cache is not
a replacement for building the selected artifacts. For a pinned-artifact
comparison, choose the `release` connector input policy on a manual Nightly run.

Feature Connector keeps ten workers. The planner reserves the declared default-fork
classes and balances the remaining witnesses by measured duration, putting at least
one published example on each reused-JVM worker. Test classes stay whole; published
specifications run as one unit with both tiers. The duration file uses conservative
observations from five Nightly batches, including observed lower bounds for truncated
runs. Register each new witness in the duration file and review that its fixtures
can run with the shared JVM and alongside other jobs. Use a measured timing or an
explicit `null` for a reviewed witness awaiting timing. The planner budgets 180
seconds for a provisional entry and rejects unregistered witnesses. Keep witnesses
requiring the default-fork profile on the declared exception list.

Each Feature Connector shard shares a 120-minute GitHub Actions deadline across
setup, tests and evidence handling. The workflow summary compares estimated test
time plus a 210-second allowance with the job cap. This comparison is informational,
and setup and evidence handling can take longer than the allowance.

If Actions stops a shard at the deadline, test-entry confirmation and artifact
upload may be interrupted. If no other job proves that the lane entered tests,
recovery can stop on unverified entry or retry a lane when no entry signal was
recorded. The scheduled failure notification can also be missing without entry
proof. Missing or partial coverage still fails admission.

A Basic + Feature batch allows nine Reactor workers per lane and caps its native
CLI matrix at three. Each lane retains its ten Connector workers.

For pre-merge diagnostics, manually dispatch Nightly Feature Test on a non-default
branch with `connector-only=true` and the exact branch head. This mode uses
upstream connector inputs and records partial evidence. It runs the Feature
connector plan, workers and aggregate without entering the Cloud build, Reactor,
CLI, distribution or full Feature gate. External live Atlas fixtures require
the ordinary controlled workflow.

External managed Atlas acceptance is temporarily deferred under
[#702](https://github.com/tapstate/tapstate/issues/702). The exact four live classes
are listed in `.github/connector-witness-deferrals.json`; their unchanged tests
remain in the repository. Each plan records the policy bytes, deferred classes
and follow-up. Deferred cases are not execution or managed Atlas acceptance.
MongoDB witnesses, local replica-set Atlas PDK controls and all other selected
connector cases still require positive, zero-skip execution.

Before restoring the deferred classes, configure these repository Actions secrets:

- `TAPSTATE_ATLAS_TEST_URI`: a controlled real Atlas test deployment URI for
  managed-store, recovery and pipeline witnesses.
- `TAPSTATE_ATLAS_STANDARD_URI`: the standard MongoDB connection URI for the
  same controlled Atlas fixture, with the resolved hosts and connection options
  required by the source HTTP witness.

When the active source inventory includes external Atlas classes, the planning
job rejects missing inputs before connector production starts. Removing a class
from the deferral list restores its execution and this prerequisite automatically.
Each witness shard also stages the locked public Cloud release inputs and sets
`TAPSTATE_TEST_CLOUD_RELEASE_DIR`; this directory is prepared by CI, not supplied
as a secret. Zero-test and skipped witnesses remain admission failures.

Use a dedicated test deployment with room for the approximately 423 MB connector
release plus concurrent witness databases. A 512 MB shared deployment has
exhausted its quota during these tests. The lane does not provision or resize
an Atlas deployment.

## Cloud release version registration

The release workflow registers the current Cloud runtime version only after the
Cloud image publisher verifies the public registry digest. Configure the two
variables in the `cloud-ghcr-release` environment and the production token in
the repository's Actions secrets before using that notification:

- Variable `CLOUD_RELEASE_API_URL`: the HTTPS endpoint ending in
  `/v1/api/cluster-versions`.
- Variable `CLOUD_RELEASE_CODE`: `ALPHA`, `BETA`, `RC`, or `STABLE`.
- Repository secret `CLOUD_CLUSTER_VERSION_RELEASE_TOKEN_PROD`: the operator
  token configured on the production Cloud control plane. The release workflow
  production publication job reads only this production key;
  `CLOUD_CLUSTER_VERSION_RELEASE_TOKEN_DEV` is used by the dev validation job.

The request carries the version and source revision; `git.extra` records the
image tag, immutable image reference, digest, release URL, and workflow URL.
It also records whether the checked Cloud Boot JAR contains the managed
Bedrock runtime configuration. The Cloud control plane can use this record
to pin managed Bedrock launches to the approved image digest. Publication
and registration share a cross-version concurrency queue so a delayed older
insert cannot overtake the newer version's registration. Older
release lines and releases already overtaken when the notification checks
GitHub's latest marker are skipped. HTTP errors fail the notification visibly;
the image and release have already been published at that point. The API is
not idempotent: a timeout may have committed, and a 409 requires reconciling the
existing catalog entry before retrying. The notification never retries a POST
or treats a 409 as success without comparing the existing entry.
The helper is loaded from the workflow's commit in a separate sparse checkout,
so selecting an earlier product commit does not lose the notification tooling.
The approved image and its source revision still come from the selected release.

The registration step uses the workflow token to read GitHub Latest. It makes
at most three GET attempts on temporary failures, with a maximum wait of 60
seconds per retry. A longer server delay or an unexplained 403 stops the check.
Only a failed GitHub read before the catalog POST produces a recovery artifact.

To recover that failure, first verify the version is absent from the Cloud
catalog. Within seven days, run **Register a published Cloud version** on
`main` with the failed Release run ID. The workflow uses the final failed
attempt's registration inputs and the same publication queue. It verifies
the tag commit, public image digest, channel and Latest before sending one
catalog request. Check the registration receipt and the active catalog.
If the original POST may have reached Cloud, reconcile the entry manually.

## Cloud cluster dev images

`release.yml` calls `cloud-cluster-dev.yml` after all release gates pass, using
the selected release version and frozen Tapstate and Web commits. Both Cloud
environments must allow the workflow's dispatch ref; the current default is
`main`, and `commit` can still select an older product commit. The dev job uses
the `cloud-ghcr-dev` configuration, verifies and pushes the image, and registers
it in the dev catalog before the existing `release` environment waits for human
approval. Validate the digest shown in the dev job summary, review the draft,
then choose **Approve and deploy** to continue production publication or
**Reject** to end the release. Rejection retires the draft and release branches;
the dev image and catalog entry remain available for diagnosis. The `release`
environment must retain its required reviewers.

The dev workflow also retains manual dispatch and accepts branch refs, not tags.
Dispatch it on `main` to build Tapstate and Web `main`, or on an allowlisted development
branch to build both repositories at the selected ref (the branch must exist in
both repositories). Select `minor`, `patch`, or `major`; the version calculator
uses the tagged `main` history so an unmerged feature branch does not need a
release tag ancestor. The selected ref still supplies the Tapstate and Web source.
Dev runs create no Git tags or releases. Each run of this workflow publishes
the shared candidate tag and registers the image in the dev catalog. For a
temporary test on one Cluster, use the branch-pair workflow below.

| Lane | Image | Version tag policy |
| --- | --- | --- |
| Cloud dev publication | `ghcr.io/tapstate/tapstate-cloud:<version>-dev` | Replaced by another dev publication of that version |
| Temporary branch pair | `ghcr.io/tapstate/tapstate-cloud:<version>-dev-<manifest-hash>` | Identifies the verified OCI index for one build |
| Cloud release | `ghcr.io/tapstate/tapstate-cloud:<version>` | Independently rebuilt by release; different bytes cannot overwrite an existing tag |

Configure the `cloud-ghcr-dev` environment with the dev `VITE_CLOUD_CONSOLE_URL`
and allow only the refs approved for image builds. Its branch policy must include
a selected feature branch before that run. The existing repository
`RELEASE_SATELLITE_TOKEN` reads the matching Web ref. Publishing uses the workflow
token with package write permission, or
the environment's `CLOUD_GHCR_USERNAME` / `CLOUD_GHCR_TOKEN` when explicitly set.
Reuse the existing Public `tapstate-cloud` package and its workflow write access;
the publisher refuses missing or non-public packages. Package access follows the
[GitHub package access and visibility instructions](https://docs.github.com/en/packages/learn-github-packages/configuring-a-packages-access-control-and-visibility).

Workflow-token authentication checks that the installation can access
`tapstate/tapstate`, reading every repository-list page before registry login.
It does not rely on personal `permissions.pull` flags in public repository
metadata. API errors or missing installation access fail closed; repository
lists and credentials are never logged. Explicit personal publishing credentials
retain their account-identity verification.

Version registration uses these additional `cloud-ghcr-dev` environment settings:

| Setting | Kind | Value |
| --- | --- | --- |
| `CLOUD_RELEASE_API_URL` | Variable | `https://dev.cloud.tapstate.com/v1/api/cluster-versions` |
| `CLOUD_RELEASE_CODE` | Variable | `BETA` (or `ALPHA` / `RC`) |
| `CLOUD_CLUSTER_VERSION_RELEASE_TOKEN_DEV` | Repository or environment Secret | The same static token configured on the dev Cloud control plane |

The workflow validates this configuration before building the image. After a
successful public push and digest readback, it registers `<version>-dev` with the
main and Web revisions, image tag, digest reference, and workflow run URL. The
caller rejects production endpoints and checks the returned record against the
published image. It never follows redirects, logs credential-bearing response
bodies, or retries a write whose delivery is uncertain. The API returns HTTP 201
for a new version and HTTP 200 when it refreshes an existing dev version in
place. The caller checks the returned digest and provenance on both responses
and reports the saved listing state. A conflict fails registration.
The workflow maps `CLOUD_CLUSTER_VERSION_RELEASE_TOKEN_DEV` into the caller's
`CLOUD_CLUSTER_VERSION_RELEASE_TOKEN` environment variable. A GitHub Secret alone
does not configure the control plane's token.

The lane builds only the Cloud Web/Boot JAR and dual-platform image, verifies its
locked inputs, and uploads the checked OCI digest. It deploys no environment.
Use the digest reference in the run summary for dev validation; a numeric dev
tag can point to different bytes after a rebuild. Release rebuilds independently
with its own environment configuration and approval. This lane adds no automatic
PR/main test suite; its runner cost is incurred on manual dev dispatch and once
per release attempt after the release gates pass.

## Cluster image from selected branches

`build-cluster-image.yml` is the manual lane for packaging a Cloud cluster image
from any Tapstate and tapstate-web branch pair. Fill `tapstate_branch` and
`tapstate_web_branch` (default `main`); the run builds the Cloud Web bundle from
the Web commit, the Boot JAR from the Tapstate commit, stages the locked
connector seed, verifies both image platforms, and publishes
`ghcr.io/tapstate/tapstate-cloud:<next-minor>-dev-<manifest-hash>`. The version calculator counts
up from the tagged `main` history, so a feature branch needs no release tag of
its own. The lane runs no test suite: the Boot JAR is packaged with
`-DskipTests`, so test sources still compile for the modules that publish
test-jars but no test executes. The Web step only bundles its pinned checkout,
and the image check before the push is a packaging assertion.

The job summary and the `json` job output carry the branch pair, build version,
digest reference, tag, Web commit id, and run URL. Unlike the dev lane above,
this workflow uses the full SHA-256 of the verified OCI index as the tag suffix,
including for a main/main build. It skips dev catalog registration. Use the
digest reference to update the selected Cluster. It uses the same
`cloud-ghcr-dev` environment and Public `tapstate-cloud` package, so the branch
policy of that environment must allow the selected Tapstate ref.

## Release freeze and SonarQube baseline

Before enabling Release, install a dedicated GitHub App on exactly the three
repositories below. Give it Administration write and Contents read. In each
repository create a disabled branch ruleset named `release-freeze` with only
**Restrict updates** on `refs/heads/main`, no exclusions and no bypass actors.

Store all three numeric IDs as environment variables in the **release-freeze**
environment of **tapstate/tapstate**.

| Ruleset repository | Environment variable |
| --- | --- |
| tapstate/tapstate | `RELEASE_FREEZE_RULESET_ID` |
| tapstate/tapstate-web | `RELEASE_FREEZE_WEB_RULESET_ID` |
| tapstate/tapstate-skills | `RELEASE_FREEZE_SKILLS_RULESET_ID` |

- Restrict that environment to the main branch. Set `RELEASE_FREEZE_APP_ID`
  and `RELEASE_FREEZE_PRIVATE_KEY` as environment secrets there only. Recovery
  must run without waiting for human approval.
- Restrict the `release-sonar` environment to the main branch and supply
  `RELEASE_SONAR_TOKEN` with Browse and Administer on the SonarQube project.
  Both baseline updates and retries use the HTTP or HTTPS URL configured in
  `SONAR_HOST_URL`. Prefer HTTPS. HTTP exposes the administrative token in
  transit unless the transport is protected separately. Ordinary CI keeps
  the scanner token.
  Verify the project default branch is main and the scanner records the full
  Git revision.

Wait for main CI before dispatching Release. The workflow reads the Web and
Skills main heads, then freezes main in all three repositories before pinning.
Runtime must match the dispatch SHA. Web and Skills must match their initial
reads. If a check fails, Release attempts to undo its own restrictions in
reverse order and stops. A changed head requires a fresh dispatch. Mainline
releases use the verified commits. Maintenance source selection is unchanged.
With **Check main CI** enabled, it waits up
to two hours for the selected push and verifies the required checks. It also
requires an existing, processed main analysis with an OK gate for the exact
commit. With the emergency bypass selected, missing analysis evidence leaves
the baseline unchanged and produces a warning. Never substitute another SHA.
Older maintenance lines skip the baseline update. A maintenance patch becoming
Latest needs the same exact main analysis to advance the baseline. If it has
only maintenance CI, the normal analysis check stops before publication.
The emergency option leaves the mandatory maintenance branch checks in place.

Main CI uses a rolling `main-SNAPSHOT` version so that subsequent scans preserve
the published version events. After publication, Release verifies Latest and
the tag commit, records the version on the captured analysis and sets
`SPECIFIC_ANALYSIS`. The next ordinary scan measures changes since that
analysis. No additional CI dispatch or scan runs for this step.

For a failed update, use **Retry the published SonarQube baseline** on main
with the published tag, full SHA and analysis UUID from the original summary.
If the emergency bypass had no analysis UUID, supply the tag and SHA after a
matching successful main analysis becomes available. A missing or expired
analysis cannot be replaced by a different revision. The retry has no publishing
steps. Superseded versions do not change the baseline.

Keep the captured analysis available through approval and recovery. Release
rechecks the UUID and gate after approval, before pushing the image. If the
analysis has expired, stop and obtain fresh main CI evidence before dispatch.
After publication, restore the original analysis from retained SonarQube data
or use a verified successful analysis of the same SHA for recovery. If neither
is available, leave the preceding baseline in place and report the gap.
A retry never scans an older tag or substitutes another revision.

Before reverting the three-repository freeze workflow or removing App access,
wait for active releases and completion listeners to finish. Verify all three
rulesets are disabled and absent from the effective rules for main. An older
Runtime-only listener cannot recover a Web or Skills restriction. If a freeze
remains, follow the recovery procedure below before changing the installation.

During rollback, retain the rolling main scanner version and the explicit
baseline. Before restoring a legacy scanner, pause main analysis and reconcile
the release events and baseline against the published revisions. Reusing a
release version on a later scan can move its event away from the release SHA.

All three restrictions remain through approval and cleanup. The workflow and an
independent completion listener both release only their own freeze. They
serialize transitions and store the owner in the active ruleset name
`release-freeze-<run-id>-<attempt>`. Recovery tries every repository even if
another is unreachable. In each affected repository, check that the named
attempt is terminal and no newer attempt holds the restriction. Under
**Settings > Rules > Rulesets**, disable that exact ruleset and restore its
name to `release-freeze`. Verify its ID is absent from the active rules for
main and that existing branch protections still apply. Never disable other
rulesets. Use a fresh dispatch for a new attempt before publication.

## Maintenance releases

Prepare the maintenance branch first. After the reviewed backports have landed
and the required checks pass on the exact branch head, dispatch **Release** from
`main` with **Maintenance tag** set to the latest published tag of that minor.
The supported range starts at `v0.9.0` and includes the current minor of the
current major. For example, with `v0.9.0` as Latest, selecting `v0.9.0` releases
`v0.9.1` from `maintenance/0.9` and makes it Latest. If `v0.10.0` has shipped,
a patch to `maintenance/0.9` preserves `v0.10.0` as Latest. A mainline release
leaves **Maintenance tag** empty and selects the bump.

- The release maintainer creates the Tapstate maintenance branch from the
  selected tag. Create the same branch in Web or Skills only when that
  repository has a reviewed backport. Use each repository's own matching tag
  as its base. Review and merge the backports by PR. Release pins the branch
  head or the base tag in an unchanged companion.
- Before creating the maintenance branch, apply the lifecycle ruleset and the
  separate PR approval, code owner, required CI, and force-push ruleset. Use a
  required check that also runs on the exact maintenance-branch commit. If a
  historical tag has no code owners, add the repository's designated reviewers
  in the initial reviewed maintenance PR and ensure ownership is enforced
  before shipping. The first maintenance PR also supplies any missing
  maintenance CI triggers. In Tapstate that PR carries the protected maintenance
  trigger exception in the CI budget check, the installer selection guard, and
  removal of the legacy CI tag trigger.
- Keep the selected maintenance branch heads steady until Nightly validates
  the pinned inputs. Read the resolved references and SHAs in the Release
  summary before approving. After verifying the release tags and artifacts,
  the maintainer can delete the maintenance branches. Use the newly published
  tag as **Maintenance tag** for the next maintenance patch.
- To resume same-minor patches from `main` after a maintenance release, include
  the latest published tag of that minor in `main` during release closeout. Use
  a reviewed PR and a merge that preserves the tag's ancestry. The version
  write-back PR updates the pins. Once the tag is an ancestor of `main`, a
  mainline `patch` counts up from it. For example, bringing `v0.9.2` into
  `main` lets the next mainline patch use `v0.9.3`.

## Nightly shared delivery

When a pull request also delivers independently tracked Nightly issues, list
the member issues in the pull request description using `Refs #123`. The
Development primary follows the normal pull request process. After merge,
reconcile the registered members in Nightly using the exact merge commit and
the original target inventory. A passing ordinary PR check does not close
those members.

Maintainers can manually dispatch Shared delivery verification from the
published PR branch to inspect JUnit reports for a previously approved target
scope. This optional evidence workflow does not feed docs-impact or the normal
merge checks. Its review artifact includes per-issue advisory results and a
legacy-format draft for the corresponding candidate when all cases pass.

## Packaged Web browser verification

`release-images.yml` requires an explicit `web-verification-suite`. Release uses
`release`; complete Feature and legacy Nightly runs use `nightly`. This check is
independent of the legacy `skip-smoke` image probe input. The producer retains
the pinned application source and its original full checks. It separately pins
the trusted browser verifier. Release takes the verifier from the current Web
commit captured by the release freeze; Nightly resolves its current Web main
once. A historical application is built with its own locked dependencies and
available original tests, including the older Storybook build or newer UI
browser and documentation checks. Each application lists its full Vitest file
inventory and compares actual executed files and assertions, rejects empty or
unexpected skipped results, and reports only counts. The pre-existing optional
Java AI stream fixture remains explicitly identified. Raw private JSON reports
are removed locally and excluded from uploaded evidence. Historical source does
not consume a new verifier CLI.

The candidate archive is reused locally. The independent verifier exercises the
actual embedded OP site. Release requires one successful real journey. Nightly
requires two independent successful journeys and a controlled interruption,
with complete cleanup after each scenario. The receipt binds the true producer
workflow, run, attempt, artifact ID, both native OCI manifests, archive digest,
Runtime and candidate Web commits, release version and embedded Web manifest.
The result records the separate verifier revision and compatibility contract.
Tooling and compatibility policy come from the active workflow revision.

`.github/web-browser-compatibility.json` declares current, 0.9 and 0.10 browser
contracts. Formal acceptance requires an activated contract with real source,
archive and verifier evidence. Legacy candidates must descend from the supported
Runtime and Web release baselines. The current validation-list capability is
checked independently of the version string because it was added after the
published 0.10.2 release while the development version remained 0.10.2.
Unknown baselines, missing activation, failed cases, identity mismatches and
incomplete cleanup fail the producer and its downstream release or full Nightly
gate. Contract activation requires an actual candidate `verify-only` run, its exact
run/attempt/artifact and source/verifier/archive identities, all three Nightly
scenarios and successful original source checks. A local published-image
rehearsal cannot activate a contract. The maintained release resolver accepts
only the newest published patch per supported minor family, currently 0.9.0 and
0.10.2; 0.10.0 and 0.10.1 cannot be maintenance dispatch bases.

An existing `candidate-op-web-sha` diagnostic route can select `verify-only`
mode and an exact `candidate-op-verifier-sha` from the trusted Web repository.
The override is refused outside that route. An additional exact
`candidate-op-runtime-sha` can select historical Runtime bytes only on a manual
internal non-default branch with an explicit candidate Web SHA. It must be on
the controlled workflow branch history or inside supported, protected
maintenance ancestry. Full-suite, maintenance publication, reactor and connector
diagnostic inputs cannot be mixed into this request. Historical Runtime builds
seal their app image dependency closure through the existing `prepare-image`
offline verification before building the candidate; full Nightly retains its
original full-reactor Maven preparation. The source
record keeps the workflow head and actual tested Runtime separate, marks this
profile partial and rejects formal Nightly credit. This mode can collect proof for an
inactive contract, emits `suite: verify-only` and `formalAcceptance: false`, and
is excluded from full Nightly acceptance. A retained diagnostic archive can be
reverified on the internal Feature workflow with `reverify-run-id`,
`reverify-attempt`, `reverify-artifact-id` and a new exact
`candidate-op-verifier-sha`. Dispatch both runs manually on internal `ws/`
branches. The original producer can be Nightly Test or Nightly Feature Test.
Use Nightly Feature Test for reverification. Do not select the default branch.
Both producers now retain
`nightly-source-<attempt>` for candidates with or without a Runtime override.
Older Feature runs required `candidate-op-runtime-sha` alongside
`candidate-op-web-sha` to record the diagnostic identity. Archives without
that identity or the source artifact cannot be replayed. Build a new diagnostic
candidate instead. The workflow validates the original producer and source
checks before downloading the original archive once. It verifies the ZIP
and OCI digests, runs all three scenarios against those bytes, and retains the
new run receipt with its separate original artifact identity. It cannot produce
formal acceptance or upload the archive again. Production Release always selects
formal mode and the frozen verifier. Database and gateway images use pinned
digests and local cache; cold inbound downloads are reported separately.

Find sanitized reports, source-check inventory and receipts in
`packaged-web-browser-<mode>-<suite>-<attempt>` for the original run and
`packaged-web-archive-reverify-<attempt>` for archive reverification.
Both retain evidence for 30 days and exclude private Web source and raw
browser state. Run focused cases with
`python3 -B .github/scripts/web-artifact-verification-test.py` and
`python3 -B .github/scripts/web-source-verification-test.py`.

## Test placement

Add new tests to the existing Maven reactor. Classify a new test or a material
change to its behavior during development. Read the fixture, relevant product
entry point and business assertion. Keep an existing assignment for a pure
rename, updating the selector to the new path.

| Stage | Purpose and selection |
| --- | --- |
| Nightly Basic Test | Review first for core workflow and architecture promises. Select a representative assertion that fills a gap or proves an existing promise more directly. This includes ordinary delivery and failure under which it must remain safe. |
| Nightly Feature Test | Review next for functional behavior, module coordination, compatibility, concurrency or failure variants beyond the current representative coverage. |
| PR tests | Cover the candidate change with the smallest discriminating case. Basic and Feature cases can also be selected. Today's execution keeps the reviewed [fast selection](../ci-fast-integration.json) and the default unit discovery. |

Record the test scope independently from placement. L0 is local logic or a
static contract, L1 is one module, L2 is coordination, and L3 exercises the full
product or a system recovery. Names and dependencies help locate the code.
The assertion determines placement. Keep current `Test`, `IT`, and example names.

PR and main run `NodeModelDerivationTest` for ordered key components, field
origins and operator cardinality. `MapTransformTest` checks the runtime numeric
values on direct rename and computation. The Nest tests compare inferred fields
with the documents produced by flat embeds and rollups. The focused runs covered
20 model cases, one numeric Map case, two flat rendering cases and 19 rollup
cases, with zero skips. The packaged OP acceptance uses MySQL and MongoDB to
compare Builder candidates, published columns, pinned start versions and rows
after dropping or renaming part of a composite key. External connector and
performance trend coverage stays in the Nightly lanes.

For a review-only recommendation, put the inspected evidence in an array of
objects in a JSON file and run:

```sh
python3 .github/scripts/test-classification.py recommend --facts /path/to/evidence.json
python3 .github/scripts/test-classification.py check-candidate
```

Each record identifies the Maven `module`, test `class` and, when relevant,
`example`. Add `boundary` (`local`, `static_architecture`, `module`,
`collaboration`, or `product`), `behavior` (`core`, `architecture`,
`functional_design`, `module_coordination`, or `localized_regression`), the
`promise` asserted, and an `evidence` array of source `path` and `line` objects.
For core and architecture cases, set `coverage_relation` to `gap`, `stronger`,
or `variant` after comparing the actual assertion with existing coverage.
The tool applies the placement rules to these supplied observations.

Accepted automatic recommendations keep `auto` provenance. Preserve
`manual` overrides with the person, scope and reason. Legacy assignments with
unknown provenance and unresolved recommendations require review. Review
changes in stage, scope or execution modes before reducing coverage.
The candidate policy is review-only. Its `nightly` values record proposed
placements. A row whose `previous_assignment.assignment_source` is
`pending_review` must retain `execution_disposition` as
`preserve_baseline_pending_provenance`. Its proposed `auto` recommendation
records the new semantic rule while the prior placement stays effective until
its provenance is reviewed. `check-candidate` reports proposed counts separately
from `effective_nightly_counts` and lists `blocked_provenance_moves`.
A maintainer can resolve a prior automatic assignment by adding a
`provenance_review` object to the candidate row. Retain the original
`previous_assignment` as audit evidence. Record `assignment_source: "auto"`,
`nightly` matching the current baseline stage, `baseline_policy_sha256`
matching the active policy digest, and nonblank `reviewed_by`, `reason`, and
`evidence` identifying the review and its supporting record. Remove
`execution_disposition` only after recording that review. The validator checks
the binding and required fields. The PR reviewer verifies the reviewer's
authority and the referenced evidence. An unresolved prior manual override
continues through explicit manual placement review. The tool accepts automatic
provenance resolution only, and leaves active execution under the active policy.
For example, a reconciled candidate row can carry this review record:

```json
"provenance_review": {
  "assignment_source": "auto",
  "nightly": "feature",
  "baseline_policy_sha256": "<active policy digest>",
  "reviewed_by": "<maintainer>",
  "reason": "<why the earlier assignment was automatic>",
  "evidence": "<review record URL or repository location>"
}
```

The runtime still reads
[ci-test-classification.json](../ci-test-classification.json), which accepts
`R-BASIC` and `R-FEATURE` reasons.

If the active policy changes, reconcile the candidate against that exact policy
before running either candidate command. Compare each candidate's selector and
`previous_assignment` with the updated active entry and review its rationale,
provenance and required execution modes. Preserve explicit manual overrides and
keep unresolved prior placements effective. After that comparison, update the
candidate's `baseline` commit, policy digest and rule revision to the active
policy. Updating only the digest does not establish that reconciliation. The
`check` command prints the active digest and rule revision. Use a separate
reconciled candidate file while reviewing the change:

```sh
python3 .github/scripts/test-classification.py check
python3 .github/scripts/test-classification.py recommend --facts /path/to/evidence.json --candidate /path/to/reconciled.json
python3 .github/scripts/test-classification.py check-candidate --candidate /path/to/reconciled.json
```

Unit and architecture tests retain automatic PR discovery and default nightly
Basic placement; configuration can explicitly override their nightly assignment.
Integration classes and every published `spec.e2e.yml` require an accepted
assignment. Run these checks before review:

```sh
python3 .github/scripts/test-classification.py inspect
python3 .github/scripts/test-classification.py check
```

`inspect` lists unconfigured cases and source paths for semantic review; it does
not infer business meaning from keywords. `check` rejects missing, conflicting,
stale or unknown assignments and proves the disjoint complete nightly partition.
New methods inherit their class assignment, so changed responsibilities must
trigger a review even when the checker is green. Split mixed-purpose classes
when their normal and exceptional contracts need different nightly placement;
retain all fixtures, invocations and assertions. Published examples retain both
their synthetic and real-connector execution contexts; one cannot substitute
for the other. Approved connector deferrals remain explicit, never passed.

The PR selection may intentionally overlap the nightly selection. Expanding the
fast list requires the critical path, per-change feedback rationale and measured
cost. Reuse a smoke test, a single-invocation method or one published example
where practical; the approved hundred-table witness remains selected. An
unqualified class selection includes future methods.

A product change still needs a discriminating end-to-end case under the
[contribution guide](../../CONTRIBUTING.md#end-to-end-cases). For a nightly-only
case, add it in the PR, run its focused command locally and record the result.
Keep mutation evidence for changed end-to-end assertions and failing/passing
observations for bug regressions. Existing PR tests, build, Sonar and review
requirements remain; daily Nightly adds no merge gate. Follow existing defect
handling if evidence attributes a defect to the current PR.

The initial split preserves the current execution contexts and conditional skips.
It does not enable opt-in browser peers, Cloud environments, performance runner
entry points or unavailable connector fixtures. Reports retain skipped and
zero-case coverage gaps separately; these are not successful test executions.
Partition admission checks selected example identities without changing their
existing conditions. The dedicated connector lane retains its existing strict
zero-skip admission and approved explicit deferrals.

### Evidence for report conclusions

| Conclusion | Evidence required | If evidence is incomplete |
| --- | --- | --- |
| A candidate has a valid automatic placement | The recorded rule revision, stage and layer agree. Prior placement provenance is resolved before a proposed move can take effect. | Keep the active placement effective and report what needs review. |
| Existing PR CI covers a candidate | The case identity is bound to the tested source and the independently verified baseline can execute it in its required context. Method-level narrowing also needs enough old and new source evidence to account for shared setup and affected callers. Python discovery membership requires independent per-case evidence from the same tested checkout. A configured command or a suite count establishes suite-level information. | Retain the candidate and applicable fallback. Report which coverage remains unproven. |
| A planned Nightly run accepted the original invocation | The eligible batch follows the first failure. Its tested commit contains the fix, and its reports identify the original case, parameters and execution mode. A required fixture needs case-scoped evidence that it actually ran. An enum ordinal needs the verified provider at the tested revision. | Keep any proven method result and report the missing evidence. Track the first failure's cause independently. |

When changing one of these decisions, exercise both a proven case and a nearly
identical case missing just the evidence under review. Include the boundary in
the report tool's smoke suite. The existing `catalog-scripts` job exercises all
three report tools, and historical replays check that previously earned evidence
still produces the same verdict under the revised rules.

### Daily and manual execution

The daily slot opens at **01:06 Asia/Shanghai**. Pipeline Performance Health
checks every seven minutes when GitHub delivers the scheduled event. A daily
plan and an atomic claim bind its generation to the original date, source and
admitted run. A long-queued run keeps its slot. Recovery retains executed
results and starts a missing group on the same source. At most three
generations can be dispatched for one slot. If a group still never starts, the
health check records the unexecuted groups and flags the slot for attention.
Dispatch, claim, attempted tests and full verification are separate facts. An outage of GitHub
Actions can delay both the scheduled check and recovery.

Both groups are independently accountable for their own reports. Basic group
status can be delivered while Feature is running. The performance handoff
requires Basic's own test evidence and terminal state. Health checks revisit
older managed slots until the Basic webhook accepts the report and the
Performance handoff is settled. A terminal Performance run that stopped before
measurement permits one new attempt on the same Basic source. Exhausting that
retry remains visible as a preparation failure. Feishu readback confirms
delivery separately from webhook acceptance. The shared run's
conclusion is not a substitute for either group's result. Explicit manual,
release and diagnostic launches remain independent of the daily slot.
Release requires complete first-attempt evidence for both suites on a
split-policy source, or the existing full manual path for earlier and
maintenance sources.

In the PR's **CI cost delta and lane placement** field, record the classifications,
evidence, accepted recommendations or adjustments and measured cost. Aim for
roughly 20 minutes of PR feedback. Distinct expensive capabilities may use a
path- or label-gated lane with declared inputs and cost; keep broad drift and
trend checks on scheduled lanes with manual diagnosis. Preserve stable aggregate check
names and run required checks on every applicable event.

### Measuring CI cost

Measure with the same tool for the current change and its baseline, for example:

```sh
.github/scripts/ci-timing.sh ci.yml --event pull_request --branch <branch> --runs 5 --json
```

Record the baseline and current run links, event, runner specification, sample
count, median wall clock, and signed delta in the pull request. Use comparable
successful first-attempt samples; this tool's wall clock includes queueing and
job dependencies. Identify a different runner, cache condition, or a rerun
instead of attributing that difference to the change. If fewer runs exist,
state the actual sample count; a missing measurement is not a zero delta.
For a new lane, also state its selected scope and why its placement fits above.

The timing delta is review evidence, never a fixed-duration pass/fail threshold.
The structural gate checks executable Maven lifecycle and shard-driver calls in
automatic push/PR workflows, rather than workflow comments or diagnostic text.
Shard and aggregate admission independently rediscover the expected set for
the selected mode and require a report from each planned class. Selected
integration smoke cases must execute, including both tiers for each selected
published example.

The analysis job caches only `~/.sonar/cache`, separately from Maven packages.
Every run reads the current server's plugin and scanner-engine indexes to key
the cache by their content hashes. A changed index can restore unchanged binaries
from the same server's older cache and save the updated cache under a new key.
The scanner still reads its own current indexes and downloads missing versions;
cache hits never skip report admission, analysis, or the quality gate. Cache
lookup failures fall back to ordinary analysis. `sonar-cache-smoke.sh` protects
the identity and workflow bindings, alongside the analysis-path regressions.

Artifact admission runs once in `build`, before coverage merging and analysis.
Shard artifacts carry reports, declared coverage data, and only their own
modules' test bytecode. Production bytecode comes from the aggregate build.
Source discovery uses Maven's default test naming patterns and rejects custom
Surefire/Failsafe includes or excludes (including file-based, execution, managed,
and profile configuration) rather than silently omitting tests.
