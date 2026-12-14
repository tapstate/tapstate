# Packaged product end-to-end checks

The catalog identifies tests against an installed product, including the entry
point, fixture and prerequisites for each scenario. An instance is a scenario
and a deployment profile. The first on-premises API runner exercises full load
and change data capture using real MySQL writes and independent MongoDB reads.

## Request and review a run

The test workflow plans checks against existing installations. The daily timer
freezes the two logical environment IDs and the core configuration. For a manual
test, select an environment, a test configuration, optional scenario IDs and an
optional expected product version. The version is resolved once to an exact
commit when supplied. The main revision is a reporting reference. Deployment
preparation and installation are independent of the test request.

The controlled executor resolves the logical environment to its registered
installation. It obtains a verified deployment record and reads the installed
identity under the resource lease. Use the same admission check on a fresh
readback after execution when reconciling the business observation.

```sh
python3 -B e2e/product/request.py admit \
  --plan "$E2E_PLAN" --instance pipeline.full-cdc/op \
  --deployment "$VERIFIED_DEPLOYMENT" --installed "$CURRENT_INSTALLATION"
```

The installed identity includes the deployment ID, environment, generation,
profile, backend and relevant component revisions, immutable platform image
digest, and readback health. The operator supplies these observations from the
protected executor. Admission verifies the identity and any expected version or
deployment ID. Plan previews and admission results carry no business verdict.
The Actions workflow currently publishes the test-only plan and awaits the
protected executor integration.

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

An owned local Cloud fixture can use its own TLS CA and hostname aliases through
the profile's `local_fixture` field. Use `pipeline.full-cdc/cloud-local` in the
lease for this diagnostic. This variant uses a local MongoDB target and stays
outside the scheduled Cloud result set. The business case requires the Cluster
context, draft, published revision, and run-progress APIs. Older fixtures can
provide a separate handoff observation.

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
