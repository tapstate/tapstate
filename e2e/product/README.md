# Installed product end-to-end checks

Run selected browser and API scenarios against an existing, registered OP or
Cloud test environment. The catalog binds each scenario to its entry point,
fixture, prerequisites and applicable product profiles. The initial catalog has
three OP instances and two Cloud instances.

## Select and review a manual request

Manually run the `Product E2E` workflow on `main`. Supply a registered
`environment` alias from `test-configs.json`, a `test_config` (`core` or `api`),
optional comma-separated `scenarios`, and an optional `expected_version`.
The environment is required. The registry resolves its profile, while protected
host configuration supplies its address, credentials and authorized scope.

`core` selects all applicable scenarios. `api` selects `pipeline.full-cdc`.
An explicit scenario selection must belong to the selected configuration and
support the selected profile. Unknown aliases and incompatible selections are
rejected. Use a new manual run to verify a selected scenario after a repair.

The workflow freezes the request and publishes a plan preview. A repeated
Actions attempt restores the original request from attempt 1. The protected
worker is then invoked manually to execute it. A successful planning job means
that the request was accepted. Product results are recorded by the worker.

A supplied expected version resolves to a full commit and constrains the
installed backend revision. An omitted expected version accepts the observed
installed revision. The report records that revision, applicable component
revisions and its alignment with the frozen `main` reference. A version input
serves as an assertion on the existing installation.

## Register the protected executor

Use a clean product checkout at the frozen driver revision on a host that can
reach the selected installation, source, destination observer and WebDriver.
Install the Python dependencies from `requirements-fixtures.txt` and
`requirements-browser.txt` in the executor's existing virtual environment.

Keep the shared SQLite store and raw evidence in executor-owned directories
with mode `0700`. Configuration and connection profile files must be regular,
executor-owned files with mode `0600`. Keep credentials and raw observations in
that protected host. The Actions request contains aliases and immutable inputs.

The executor configuration has `driver_sha` and `environments`. Each target
names its profile and a fixed absolute observer argument list. For example,
replace the paths and revision in this OP registration with approved values.

```json
{
  "driver_sha": "1111111111111111111111111111111111111111",
  "environments": {
    "op-e2e": {
      "edition": "op",
      "nonproduction": true,
      "exclusive": true,
      "profile": "/protected/op-scenario.json",
      "observer": [
        "/protected/venv/bin/python3", "-B",
        "/protected/checkout/e2e/product/op_observer.py",
        "--configuration", "/protected/op-observer.json",
        "--environment", "op-e2e"
      ]
    }
  }
}
```

Use `instance_profiles` to map an exact instance ID to a dedicated scenario
profile when its prerequisites differ. Match the scenario API and browser
origin to the read-only observer's API origin. Cloud registration also binds the
organization, Cluster and Hosted Atlas identity to the scenario. Each target
must be approved as a nonproduction,
exclusive test environment. Its owner must preserve the installation and
resources while a test or investigation holds its lease.

The OP observer configuration supplies `environment`, `profile: "op"`,
`nonproduction: true`, `isolated: true`, `initialization_ready: true`,
`docker_context`, `project`, `service`, `api_url` and an immutable
`image_reference`. The supplied OP observer requires the registered loopback
HTTP origin to be the installed server's published `8080/tcp` port.
The registered project has the prefix `tapstate-e2e-`. The observer reads the
existing container, image and volume metadata. It verifies health, isolation,
image digest and backend and Web revision labels. Its output identifies the
running container and its start generation.

The Cloud observer configuration supplies `environment`, `profile: "cloud"`,
`nonproduction: true`, `exclusive: true`, `api_url`, `organization_id`, `cluster_id`,
`hosted_atlas_binding_sha256` and a protected absolute `observer_command`.
The registered read-only command is invoked with
`observe --organization-id ID --cluster-id ID`. It must return one JSON object
with `api_url`, `organization_id`, `cluster_id`, `hosted_atlas_binding_sha256` and
`deployment`. The adapter verifies the registered identities, binding, health,
and backend, Web, Console, control-plane and runtime revisions.

Both observers return a protected object with `target` and `deployment`.
The target identifies its `api_url` and, for Cloud, the organization, Cluster
and Atlas binding digest. The deployment has `environment`, `profile`,
`deployment_id`, `generation`, `product_version`, `image_digest`, `components`
and `healthy`. The initial observation under the environment lease fixes the
baseline for the whole request. Each scenario's before and after observations
must match that baseline. The scenario connection profile must match the
observed target before it can make any business writes. Raw target bindings
stay on the protected host.

## Execute and read results

Run the worker manually with the official main-branch workflow run ID and the
protected registration. Intake verifies the original successful planning job
and its frozen request artifact before using it.

```sh
python3 -B e2e/product/worker.py --kind test --run-id "$TEST_RUN_ID" \
  --store "$E2E_STORE" --config "$E2E_EXECUTOR_CONFIG" \
  --evidence-dir "$E2E_EVIDENCE_DIR"
```

The worker emits a JSON `test_report`. Preserve it with the protected evidence.
The report includes the selected instance count, per-instance result, actual
revision and evidence identity where verified. Results distinguish passed,
assertion failure, blocked prerequisites, missing evidence and missing results.

The shared store prevents duplicate mutations for the same frozen request.
The first version serializes scenarios within each selected environment.
Requests for separate registered environments can progress independently while
using the same protected ownership store. The `environment_state` field
reports the lease outcome separately from scenario verdicts. Successful runs
retain their lease until the operator verifies cleanup of their resources.
A retained environment blocks another request for that environment. To verify
a repair while preserving the original environment, run the scenario against
another registered installation of the same edition.

Read a request after execution or interruption with its original plan artifact.

```sh
python3 -B e2e/product/executor.py --store "$E2E_STORE" report \
  --plan "$E2E_PLAN" --complete
```

The optional GitHub check publisher reads the canonical request and results
again from the store. Its GitHub App installation requires Actions read and
Checks write for this repository. A protected JSON report remains available
independently of Check publication. Use the approved installation token and
private reporter state when publishing.

```sh
python3 -B e2e/product/github_report.py --kind test --run-id "$TEST_RUN_ID" \
  --store "$E2E_STORE" --reporter-state "$E2E_REPORTER_STATE" \
  --app-id "$E2E_REPORTER_APP_ID"
```

An uncertain first publication requires readback before another check creation.
Keep public output restricted to the publisher's allowlisted fields.

## Preserve evidence and release test resources

Each instance reserves a new namespace and records its operation before product
writes. Its private attempt directory contains the lease, admission, operation
and observation journal. Browser failures retain a screenshot when capture
succeeds. The first assertion failure or uncertain execution retains the lease
and stops later scenarios in that environment.

After a lost executor, inspect the protected holder with `executor.py holder`.
Confirm that the original worker has stopped and archive an observed-operation
receipt. Use `executor.py recover` with the original environment, token, request
key and receipt SHA-256 to retain the investigation. Recovery preserves ownership.

For a passed run, use the operation journal to identify the test-owned
Pipelines, connections, source tables and destination collections. An
authorized operator stops the test Pipelines, removes the test-only resources
and reads back the result. Preserve shared connections and managed targets.
For a failed or uncertain run, preserve those resources until the owner
records verified follow-up or a disposition. Archive the receipts, journals and
screenshots. `executor.py dispose` records the verified resource disposition
using the original environment, token and receipt SHA-256 and releases the lease.

Register a failure for follow-up with its scenario, failed step, expected and
actual result, installed identity, protected evidence reference, owner and exact
verification conditions. Link the original report and the subsequent selected
verification in the existing issue process.

## Scenario connection profiles

The OP API scenario uses an isolated registered installation and real MySQL
writes with independent MongoDB reads. Its protected profile supplies `api_url`,
`username`, `password`, `mysql_control`, `mysql_fixture`, `mongo_control_uri` and
`mongo_observer_uri`. The MySQL settings designate the same database. Connector
settings use `username` and Python fixture settings use `user`. The MongoDB
connections designate the same dedicated target database. The product needs
network access and the corresponding installed connectors. Use a replica set
for the OP MongoDB fixture.

Cloud profiles supply `account_kind: "test"`, `control_plane_url`, `api_url`,
`email`, `password`, `organization_id`, `cluster_id`,
`hosted_atlas_binding_sha256` and the isolated source and independent Hosted
Atlas observer connections. The API scenario obtains a fresh
Cloud handoff, exchanges it once, verifies the Cluster context and checks its
data with the Atlas connector. The Cloud organization, Cluster and Atlas
binding must match the registered observation.

Browser profiles add `webdriver_url` for dedicated headless Chrome with CDP.
The journey uses the English product interface. Cloud browser profiles also
supply `console_url`, `cluster_name`, `managed_target_source_id` and
`managed_target_database`. Optional `browser_url` and
`browser_control_plane_url` must identify the same registered Cloud origins.
The browser saves, reopens and starts the Pipeline, then independently verifies
the destination records. Its managed destination must already be projected by
the Cluster and visible through the actual page.

OP target protection uses a dedicated instance profile. Supply `mongo_seed_uri`
when the fixture write connection reaches the dedicated destination by a
different route from the product connector. Register a fixed read-only absolute
`start_intent_observer` argument list. The driver appends the exact Pipeline ID
and requires `{"pipeline_id":"<id>","present":false}` or the corresponding true
observation. `op_start_intent.py` accepts a protected `--configuration` with
`configuration_observer_uri` and `configuration_database`. Its MongoDB user needs
read-only access to `pipeline_intents`. The successful empty-target control
checks that this observer can detect a durable intent.

## Initial scenario coverage

| Scenario | Profiles | Passing evidence |
|---|---|---|
| `pipeline.full-cdc` | OP, Cloud | Two-row snapshot and readiness, then exactly one insert, update and delete for a third key. Independent complete destination snapshots bind every stage to the same run. |
| `pipeline.web-delivery` | OP, Cloud | Real page save, reopen and start, published hash matching the started revision, a new run and independent destination snapshot plus the 100-to-120 update. |
| `pipeline.target-protection` | OP | Matching 409, TS0280007 and BLOCK, no new execution or durable start intent, unchanged BSON sentinels, and successful start against a separate empty target. |

## Add or change a scenario

1. Identify the user promise and a concrete incorrect result that the test detects.
2. Assign a stable ID in `catalog.json` with profiles, entry, fixture,
   prerequisites and exclusive resource scope. Share assertions across profiles
   that promise the same behavior. Keep edition-specific observations explicit.
3. Add its driver and independent destination observation, then register the
   driver in `scenario_drivers`. Keep dependent steps serial and reserve new
   names before writes. Declare any additional protected profile fields.
4. Select only the changed instance against an approved existing environment.
   Exercise a representative failure and verify evidence, retention and
   recovery. Record which prerequisite blocked execution when unavailable.
5. Review the changed scenario set and add the stable ID to the appropriate
   configuration in `test-configs.json`. Preserve the original driver revision,
   scenario ID and acceptance contract for outstanding failures. A replacement
   or retirement records the responsible maintainer and disposition.

Run the contract checks from the repository root.

```sh
python3 -B -m unittest discover -s e2e/product
```
