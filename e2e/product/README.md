# Packaged product end-to-end checks

The catalog identifies tests against an installed product, including the entry
point, fixture and prerequisites for each scenario. An instance is a scenario
and a deployment profile. The first on-premises API runner exercises full load
and change data capture using real MySQL writes and independent MongoDB reads.

## Request and review a run

The daily timer freezes the registered OP target, temporary Cloud target and
core configuration. Set `PRODUCT_E2E_DAILY_CLOUD_MODE` to `registered` to use
the Cloud target in the daily registry. For a manual test, select a registered test environment
alias to check its existing installation. Leave the environment blank to start
a temporary Cloud installation in a GitHub-hosted job. An invalid alias blocks
the request. Select the test configuration, optional scenario IDs and optional
expected version independently.

The planner resolves a supplied version to an exact commit. Temporary Cloud
defaults to the main commit frozen by the planner. Registered targets report
their installed version and enforce the expected commit when supplied.
Preparation and installation for registered targets use the separate deployment
workflow. Temporary Cloud consumes a matching prepared fixture on the runner.

## Operate the protected executor

The test and deployment workflows publish independent request artifacts. Run both
request types through one protected executor with a shared SQLite database on
local storage. Keep the database, environment registration, connection profiles
and raw evidence in executor-owned directories with mode `0700`. The workflow
artifacts contain logical aliases and immutable inputs.

Run the worker from the clean product checkout at the approved driver revision.
Its protected executor config has `driver_sha` and `environments`. Each
environment entry names a protected `profile` file and an absolute `observer`
argument list that reads current installation identity as JSON. Use
`instance_profiles` to supply a dedicated profile for a scenario instance when
its prerequisites differ.

```sh
python3 -B e2e/product/worker.py --kind test --run-id "$TEST_RUN_ID" \
  --store "$E2E_STORE" --config "$E2E_EXECUTOR_CONFIG" --evidence-dir "$E2E_EVIDENCE_DIR"
```

A deployment request uses `--kind deployment` and a protected
`--deployment-config` for the selected environment. Supply the registered
`environment`, `profile`, `nonproduction: true`, and absolute
`deployment_adapter` argv. The adapter prepares a verified immutable candidate,
installs it in that environment, and observes the actual deployment twice. The
adapter receipt binds the exact source and component revisions, connector
digests, platform image digest, and producer identity. Reuse the known candidate
when it matches. The adapter prepare action is repeatable and reads immutable
inputs before the deployment takes the environment lease. Installation alone
can mutate the environment. The optional
verification trigger calls the same executor after the exact deployment record
has been written. A replaced deployment is rejected by the test admission gate.

Use the supplied adapter entry points in the protected deployment registration.

- `op_deployment.py --configuration OP_SPEC` uses a registered isolated
  Compose project, preinitialized fixture services and exact cached platform
  digests. The owner registers a receipt and image ID per exact source revision.
  Its observer identifies the active revision from the actual running container.
- `cloud_deployment.py --configuration CLOUD_SPEC` delegates digest installation
  to the registered nonproduction operator. It checks the organization, Cluster,
  Hosted Atlas binding, generation and component revisions through the
  independently registered observer.

To use either adapter for test-only observation, configure its absolute argv
followed by `observe --environment <alias>`. This returns the deployment
identity to the protected worker. Keep credentials in the operator registration.

Worker intake uses official main-branch requests. The first plan job must
succeed. Its frozen request can be consumed when the temporary Cloud job is
still running or reports a failure. The protected worker handles the registered
targets. The workflow summary reports the frozen selection, and the protected
host must be registered before it can execute that selection.

The protected report publisher reads the canonical request and results again
from the same database. Publish the linked, non-required GitHub check only
with the registered GitHub App installation token. The App needs Actions read
and Checks write for this repository. Use `--kind deployment` for a deployment
handoff.

```sh
python3 -B e2e/product/github_report.py --kind test --run-id "$TEST_RUN_ID" \
  --store "$E2E_STORE" --reporter-state "$E2E_REPORTER_STATE" --app-id "$E2E_REPORTER_APP_ID"
```

The reporter state is private and shared by all publishers on the worker. A
missing result produces a neutral conclusion. An uncertain first publication
is held for readback before another creation can be attempted.

The worker persists the first daily plan for its Beijing slot, issues one lease
per environment, and records each planned instance. Separate environments can
progress independently. A business result requires matching before and after
deployment observations and the corresponding journal. The portable report
identifies actual versions, main alignment, failures, blocks, and missing
evidence. Use `executor.py report --plan FILE --complete` with the same
`--store` to read a closed request against its original denominator.

After a lost executor, inspect the protected holder using `executor.py holder`.
Confirm that the original worker stopped and archive the observed-operation
receipt before `executor.py recover` with the original environment, token,
request key and receipt SHA-256. Recovery retains the environment. Use
`executor.py dispose` with a recorded disposition and verified resource-release
receipt after the environment owner has resolved or disposed the first failure.
These commands update ownership records. Resource release and its independent
readback are performed by the authorized environment operator.

Run the contract checks locally from the repository root:

```sh
python3 -B -m unittest discover -s e2e/product
```

## Run the on-premises full-load and CDC case

Use an isolated registered installation with two qualified fixture clients:
one writes and reads its own MySQL table, and one reads the external MongoDB
database through its own connection. Use a MongoDB replica set for the first
on-premises full-load and CDC fixture. The installed product must be able to
access both target and source and have the corresponding connectors. Run with an
executor-specific virtual environment that installs `requirements-fixtures.txt`.
The operator verifies the deployed image and assigns a new resource namespace.

```sh
python3 -B e2e/product/full_cdc.py \
  --profile "$E2E_PROFILE" \
  --lease-context "$E2E_LEASE" \
  --evidence "$E2E_JOURNAL"
```

The protected profile is a file owned by the executor with mode `0600`. It
contains `api_url`, `username`, `password`, `mysql_control`, `mysql_fixture`,
`mongo_control_uri`, and `mongo_observer_uri`. The MySQL configurations name the
same database. The control settings use the connector's `username` field and
the fixture uses the Python driver's `user` field. The observer and control
MongoDB URIs designate the same target database.

The protected lease context contains `instance_id` (`pipeline.full-cdc/op`),
`request_key`, `plan_sha256`, `deployment_sha256` and a `namespace` matching
`e2e_` followed by 16 to 32 lowercase hexadecimal characters. Reserve that
namespace before execution. The runner uses it for two source records, one
Pipeline, one source table and one destination collection. It creates a fresh
mode `0600` journal for the attempt and refuses to reuse an existing journal.

The fixture holds its lease throughout the process. If the process exits without
a terminal observation, inspect the journal and the original resources before
any replay. Use a new namespace and journal for a diagnostic rerun. Keep
first-failure resources until the owner records a verified disposition and the
authorized environment operator reads back their release. Keep raw logs,
connection profiles, screenshot evidence and deployment access in that
protected environment.

`plan.py report` can reconcile allowlisted portable receipts for the original
preview plan format. Only supply receipts from an authenticated executor with verified image
and evidence identity. Authenticate the executor and check the deployment before passing receipts to
the CLI. The CLI checks the receipt fields and their binding to the plan.

## Validate a Cloud deployment

Use `--edition cloud` with a protected profile for a registered test organization
and Cluster. The profile includes the Control Plane HTTPS origin as
`control_plane_url`, the Cluster HTTPS origin as `api_url`, the fixture
`email` and `password`, and the expected `organization_id` and `cluster_id`.
It also supplies the isolated MySQL and MongoDB connections described above.
Set `instance_id` to `pipeline.full-cdc/cloud` in the lease. The runner obtains
a fresh Cloud handoff, exchanges it once, checks the installed Cluster context,
and verifies the same data sequence with the Atlas connector.

## Prepare a temporary Cloud fixture

The fixture comes from a trusted build as the `product-e2e-cloud-fixture-sealed`
Actions artifact in this repository, with one file named `fixture.tar.gz.enc`.
Configure the build run ID in `PRODUCT_E2E_CLOUD_BUNDLE_RUN_ID` and the encrypted
file SHA-256 in `PRODUCT_E2E_CLOUD_BUNDLE_SHA256`. The planner freezes both.
The matching `PRODUCT_E2E_CLOUD_BUNDLE_KEY` is a secret of the
`product-e2e-cloud` GitHub environment. Seal the archive with
`scripts/seal-cloud-artifact.mjs` and context
`tapstate/tapstate:<build-run-id>:product-e2e-cloud-fixture`.

The archive must contain the fixture manifest, its inventoried launcher, and the
required runtime payload. The launcher supplies a real, revision-pinned Control
Plane, Console, and Cluster with mutually bound local TLS endpoints, supported
test account bootstrap, isolated MySQL and MongoDB, and headless Chrome for the
browser case. Read back the actual component revisions and deployment identity
after start and before and after each case. The source and destination connector
addresses use local endpoints. MongoDB uses a single loopback seed with
`directConnection=true` to prevent discovery from redirecting either client.
The runner reports a missing, unverified, or
version-mismatched fixture as blocked. The existing Cloud image smoke package
supplies Cluster startup evidence. A full fixture also requires the Control Plane,
Console and a working test account bootstrap.

The fixture uses its own TLS CA and hostname aliases in the protected
`local_fixture` profile. Its scenario IDs end in `/cloud-local`. For the page
case, the current Cluster must expose the local managed destination through the
API and the actual page. The registered `/cloud` cases provide independent
Hosted Atlas evidence.

On failure the job snapshots the available scenario journals, screenshots, and
bounded fixture logs from `diagnostics/` before requesting shutdown. The
downloadable JSON is portable. The raw failure evidence is encrypted using
context `tapstate/tapstate:<test-run-id>-<attempt>:product-e2e-runner-cloud-evidence`.
The temporary stack ends with its job. Use a dedicated registered environment
when investigation requires a live failure scene.

Use the fixture's test account with the Selenium handoff runner and a dedicated
WebDriver whose browser trusts the fixture certificate. The browser validates
the Console and Cluster origins. A handoff result proves browser entry; the
planned browser delivery case also requires saving and reopening the Pipeline,
a pinned start, and independent destination observations.

## Add a scenario

1. Identify the user promise and a concrete incorrect result the test detects.
2. Assign a stable scenario ID. Set the applicable profiles, entry, fixture,
   prerequisites and exclusive resource scope in the catalog. Reuse common
   assertions across profiles whose product behavior matches.
3. Add the deployed-product driver and the destination-side observation. Keep
   setup and writes separate from read-only waits. Serialize dependent steps
   within an instance and use a reserved namespace for concurrent instances.
4. Run only the changed instance against a verified candidate. Exercise a
   representative failure and check that the exact planned instance, result and
   evidence are recoverable. Review changes to the planned instance set before
   enabling the updated catalog on the daily trigger.
5. Keep the original ID and test revision available for outstanding verification.
   Record a replacement or retirement with the responsible maintainer when the
   product promise changes.

## Browser evidence

Install a Selenium client from `requirements-browser.txt` alongside the fixture
dependencies. Use a protected `webdriver_url` for dedicated headless Chrome with
CDP and the fixture CA. The browser journey requires the English interface and
records an actual page save, reload, publish and start. The Cloud profile also
names a formally provisioned Atlas destination that the current Cluster
projects. Read its data through the independent fixture observer.

For OP target protection, supply `mongo_seed_uri` when the product connector
and the worker use different routes to the MongoDB destination. This write
connection is limited to the dedicated destination used for the BSON sentinels.

The OP target-protection scenario uses a dedicated profile with a fixed,
read-only absolute `start_intent_observer` argv. The executor appends the exact
pipeline ID. Return only `{"pipeline_id":"<id>","present":false}` or the
corresponding true observation. The supplied `op_start_intent.py` accepts a
protected `--configuration` with `configuration_observer_uri` and
`configuration_database`. Use a MongoDB user with read-only access to
`pipeline_intents`. A successful empty-target control checks that the observer
sees a durable intent. Keep both BSON sentinels and the empty-target control
under the same registered lease.
