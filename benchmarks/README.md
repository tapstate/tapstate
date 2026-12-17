# Synchronization performance case catalog

From the repository root, use JDK 21 and Python 3 to generate the catalog or inspect one case.

```sh
python3 benchmarks/catalog.py --format json
python3 benchmarks/catalog.py --format markdown
python3 benchmarks/catalog.py --format markdown --case nest.snapshot.basic.standard
```

The declarations in `cases/*Cases.java` give each case its stable ID, version, classification
and specification reference. Related profiles and measurement modes share a file in
`cases/specs/`. The shared profile sizes, generator inputs, measurement protocols and
calibration status are in `cases/contracts.json`. Keep the case version in step with
changes to its load, correctness rules or measurement boundary.

The catalog records the source revision and whether the checkout has local changes.
The definition digest binds the metadata and resolved workload specification. The catalog digest
identifies the full inventory, including when the output is narrowed to one case.
These definitions describe candidates for calibration. Connector qualification, workload execution
and measured results are recorded separately.

Run the offline catalog and annotation checks with:

```sh
python3 -B -m unittest discover -s benchmarks/src/test
```

## MongoDB source workload

The e2e test harness contains the MongoDB source generator. Pass one catalog row to
`WorkloadRecipe.fromCatalog`, together with the resolved row count per input and an
optional Nest fanout for a paired arm. The recipe maps the logical primary key to
MongoDB's `_id`. It keeps each input's key range disjoint.

Use `MongoWorkloadGenerator.calibrateStringLengths()` for a calibration candidate,
then pass the chosen lengths to `prepare()` so subsequent runs use the same lengths.
The caller supplies an isolated source database and owns its cleanup. Preparation
returns the stored BSON statistics and the time spent writing and reading back.

Each preparation supports one change workload. After establishing reader state, use
`prewrite()` for a fixed backlog or `inject()` for paced warm-up and measurement
windows. Live writes stop at the scheduled deadline. Each phase reports actual
submissions and acknowledgements, rates over the active write window, and whether
the last in-window submission was acknowledged after the deadline. Target drain
and readback use the verified source history. Fixed backlog execution verifies the
full planned batch. Per-stream resume boundaries, operation counts, and ordering
digests also remain available for incomplete phases.

The live source protocol is a baseline comparison condition. Slow-target arms
use the same configured source rate and window duration. Each arm drains and
verifies all of its own confirmed source changes. Actual event counts and rates
are reported for each arm, and the observed equality of source sequences is
diagnostic.

Run the bounded replica-set witness from the repository root:

```sh
mvn -pl e2e -am -Dtest=MongoWorkloadGeneratorIT -Dsurefire.failIfNoSpecifiedTests=false test
```

## Select and execute bounded qualification runs

The common runner reads the same versioned catalog for selection, allocation, and
execution. Repeat a filter for alternatives within a dimension. Filters across
different dimensions are combined.

```sh
python3 -B benchmarks/runner.py list --where operators=nest --limit 10
python3 -B benchmarks/runner.py describe copy.snapshot.basic.standard@2
mvn -pl e2e -am -DskipTests package
python3 -B deploy/cloud/prepare-test-inputs.py --mongodb-only --with-dummy --output /tmp/perf-connectors
python3 -B benchmarks/runner.py run --suite basic --connectors /tmp/perf-connectors --output /tmp/perf-run
```

The basic qualification suite includes Dummy snapshot and MongoDB Copy snapshot,
live, and backlog. Each repeat uses an isolated OP process and separate data and
state databases. Results include workload and connector identities, phase timings,
target readback, and diagnostic metrics. Output directories must be fresh.
The production latency histogram is retained as diagnostic evidence. Qualified
window latency requires independently correlated source events and target
acknowledgements on a comparable clock.

The snapshot handoff case uses an owned replica set shared by its source and
target. It holds target snapshot writes while updating an existing source key,
then disables the hold before the live workload. Its target change stream must
show the original snapshot row and the subsequent write for that key. The repeat
also requires one captured update, one additional target acknowledgement, and
exact final readback. Missing handoff evidence leaves the repeat incomplete.

For deterministic allocation, provide whole-case estimates (including preparation,
all repeats, verification, and cleanup) measured in the declared environment.

```json
{"environment":"local-op","durations_seconds":{"copy.snapshot.basic.standard":90}}
```

```sh
python3 -B benchmarks/runner.py allocate --id copy.snapshot.basic.standard \
  --slots 1 --batch-seconds 300 --deadline-seconds 360 --reserve-seconds 60 \
  --environment local-op --estimates /tmp/estimates.json --output /tmp/perf-manifest.json
python3 -B benchmarks/runner.py run --manifest /tmp/perf-manifest.json --batch 0 \
  --connectors /tmp/perf-connectors --output /tmp/perf-replay
```

The manifest binds the exact checkout, definitions and effective load. A missing
estimate or case that does not fit is recorded in the allocation and blocks replay.

## Formal workloads on hosted runners

Pipeline Performance provides a separate manual dispatch. Select a branch or tag
and choose all cases, one primary group, dimension filters, or exact case IDs.
Scheduled runs start from the first scheduled Nightly attempt on the default
branch. When `cases/scheduled-pauses.json` lists pauses, the scheduled workflow
pins the remaining catalog IDs explicitly, including the two relational NEST
cases. The manual `all` selection skips cases tagged `manual-only`. Use
`mode=ids` with the scheduled case IDs and versions to replay the same scope.
To run only the relational pair, supply `nest.snapshot.banking.deep` and
`nest.live.customer360.sustained`. Their versioned recipes preserve the table
counts and join topology with deterministic synthetic rows. CDC measures 400
business mutations per second over 900 seconds, with source markers counted
separately. Both cases verify the majority-visible target against source rows.

Formal recipes live in `cases/formal-workloads.json`. Each `ID@version` entry
contains a recipe version, the case definition SHA-256 and every effective load
field. Pass that file as `--formal-workloads` to `run` for a local calibration
or to `allocate` for hosted execution. Qualification commands keep their explicit
load options. Formal workloads use the catalog's repeat count and operation mix.

`cases/hosted-runner-estimates.json` binds each estimate to a formal workload
digest and the `ubuntu-24.04-x64-op` environment. Entries with an
`observed_whole_case_seconds` field come from a completed same-workload run,
including all repeats and arms. A `projection` identifies its hosted reference,
the bounded qualification estimate and the work scheduled at the formal scale.
Live projections budget the full warm-up and scoring windows for every repeat,
arm and lifecycle cycle before adding the larger of the observed hosted overhead
and the remaining qualification estimate. Snapshot and backlog projections use
comparable hosted input volumes and the qualification estimate as a floor. The
already observed elapsed time of a matching single repeat can raise a
projection. The hosted planning margin is 25% plus 60 seconds per case.

The preparation summary shows each selected case version, profile, repeat count,
paired-control requirement, estimate and batch. The manifest preserves the
individual estimates with the frozen case definitions and load. A selection with
missing or mismatched recipes or estimates publishes an incomplete allocation
and leaves every measurement job skipped.

The formal snapshot recipes specify source rows. A MongoDB snapshot can declare
`op_heap_limit_mib` in its recipe. This value takes precedence over the default
heap limit, including the one from a memory profile. Both arms of a paired
case use the same limit. The manifest binds the limit as an execution
condition, and comparison requires the same effective load, including the
heap limit. The workload digest continues to identify the data and operation
recipe used for planning estimates.

The relational Banking fixture
has 352,704 source rows including 11,328 customer roots. Both wide NEST fanout
arms have 7,500 roots, with four or sixteen children per root.

Each formal CDC recipe specifies one source rate and one scoring duration.
Both Copy slow-target arms, JavaScript live, and Nest live use ordered source
batches of up to 96 changes at that rate. Join steady-state, Map live, and Union
live use up to 32 changes per input. Union alternates input batches under one rate limiter and
keeps its configured share per input.
Formal backlog cases use the warm-up duration to inject while the pipeline is
stopped, then resume and continue at the configured rate. Filter and Nest
backlog use ordered batches of up to 96 changes after resume. Join rekey and
JavaScript backlog use up to 32. The pacing protocol is a comparison condition for each of
these workloads. Formal backlog cases select this timed protocol with zero
`backlog_events`. Bounded qualification runs can request an exact backlog with
`--backlog-events`. Recover the original paused 100,000-fact JOIN snapshot recipes
at revision `6fd7d360a0d326638d42a1a7d99b49ebf9e05ad7`.

The Fixed CDC pressure table in the Actions summary and its downloadable
Markdown report shows the configured offered source changes per second and the
actual committed source business changes per second in the listed CDC window.
The JSON report records those rates as `offered_per_second` and
`achieved_per_second` in `pressure_checks`. Peak lag is the largest per-input
count of source changes awaiting target confirmation.
A source below 98% of the requested rate leaves the pressure measurement incomplete.
The report records the longest observed recovery under continued input and
whether a breach remains open when observation ends. For COPY slow-target,
the target limit is released one third of the way through the scored injection. The remaining interval
observes recovery. Each lifecycle cycle has an independent window.

The pressure registry contains the formal thresholds for all 29 CDC cases.
After the source reaches its tier, each input has its own breach timer. A
sample still above the limit at or beyond the historical recovery reference
produces a regression verdict in the report and daily alerts. A repeat that
ran to completion and passed data checks remains completed. A new or shorter
breach still open at the final sample is `pending-observation`. A missing
matching calibration is `awaiting-reference`.

Generate limits with `python3 -B benchmarks/pressure.py reference.json`.
Append `--followup extended-report.json` for each same-tier recovery run.
The formal reference fixes the per-case/arm lag threshold (largest window
p95). Use three qualified repeats per arm from one run. Longer observations
must match the rate, fixture and measurement conditions. They contribute
recovered intervals and sampling resolution to the recovery allowance while
preserving the formal workload identity. A terminal spike alone cannot set
the allowance. Review the cited reports before adopting new limits.

The Coverage by case table shows average confirmed target writes per second
for snapshot and backlog cases. Each eligible repeat divides its confirmed
target writes by its measured completion time in seconds, then the report
averages those rates per arm. The backlog completion interval includes writes
for the initial backlog and the incoming changes covered by that measurement.

The report artifact `performance-report-<attempt>` includes `report.json` and
`report.md`. The input and batch artifact names also carry the attempt. Versioned entries in
`cases/scheduled-pauses.json` are reported separately and omitted from scheduled
selection. Use manual dispatch with the exact case ID and version to rerun one.
Reproduce a result with its case version, tested SHA, workload, and environment profile.
Use **Run workflow** to start a new run for a repeat measurement. **Re-run all
jobs** can remove the first run's artifacts before the workflow rejects the new
attempt. If the first report upload succeeded and the report is gone after a
rerun, the health check records its removal and leaves notification state
unchanged.

The scheduled health workflow runs from the default branch. It sends through
the `PERFORMANCE_FEISHU_WEBHOOK` repository Actions secret for the synchronization
performance bot. The group notification shows run-wide coverage and links to
the same Actions attempt for the full evidence.

Delivery state advances after the webhook confirms acceptance. A definite
rejection leaves the previous state available for the next scheduled check.
If a receipt is missing or ambiguous, the workflow records the source health
run and retains the pending intent so it does not send a possible duplicate.

### Player document step case

`nest.live.player360.step` belongs to the scheduled selection but is paused in
`cases/scheduled-pauses.json` while its readback still finds documents that keep a
moved or deleted child; run it by exact ID until that is fixed. Players and contacts
come from PostgreSQL and bets from MySQL. A filter drops soft-deleted contacts, a
map removes `deleted_at`, and a Nest embeds the contacts as an array and rolls the
bets up into a count, a sum and the latest game. Both embeds track key changes.
The formal recipe seeds 2,000 players with three contacts each and
20,000 bets spread over random players, ten per player on average.

The mix covers bet inserts, late bets, amount updates, deletes and moves,
player updates, contact inserts, soft deletes and undeletes, moves and primary
key changes. Each mutation changes exactly one source row in its own
transaction. Ten probes per second alternate between a player name update and
a newest bet that reaches the document through the rollup. Each probe's
latency runs from statement completion to the first majority observation of
that probe or a later probe on the same path. A later observation measures
progress; it does not prove that every earlier change was applied, which the
readback checks instead.

The ladder offers 25, 50, 100 and 200 mutations per second for 70 seconds each
and scores the last 60 seconds. A step is held when the source commits at least 98%
of the offered rate, the combined probe p99 is at most two seconds, with
unobserved probes ranked above every observed one, and the unconfirmed backlog
grows by at most two seconds of offered input. The
ladder stops after the first step that is not held and records
`max_held_events_per_second`. After the backlog drains, 6,000 mutations are
submitted at up to 1,000 per second. The burst completes when every committed
change is persisted, read and confirmed and a final probe on each path has
arrived. Every player document is then compared with the source rows.

A readback mismatch fails the repeat. The baseline comparison uses the first
step's endpoint p95 and the burst completion time. Both depend on the runner's
CPU and I/O, so they are compared only under the same machine conditions.
The highest held step and the per-step evidence remain in `result.json`.

### Released baselines

At preparation, the runner reads `baselines/releases.json` from a pinned commit
in the public `tapstate-performance` repository. The version 1 release record
has an `active` mapping from environment profile to version and a `versions`
mapping whose entries specify `id`, `environment`, `code_sha`, `commit`, `path`,
and the `sha256` of the baseline file. The file at that exact commit includes
the same ID, version, environment and measured code SHA, declares `kind: accepted`,
and contains the `cases` mapping. A publisher advances `active` after verifying
the published content. Manual dispatch can select an earlier published version.

The preparation artifact preserves the chosen release identity and content.
When a baseline is unavailable or invalid, the report retains coverage and
execution results and records why comparison was unavailable.

## Walk through a delivery candidate on local OP

Allocation and manifest replay require a clean candidate checkout, including the
fixture source outside the benchmark directory. Use JDK 21, Maven, Python 3 and a running
Docker daemon. The runner starts a fresh single-node OP and its MongoDB test
replica set. Use a host with enough memory for Docker and an OP JVM with a
768 MiB heap. Check Docker access before building or running the walkthrough.

```sh
docker info
git switch --detach "$CANDIDATE_SHA"
git status --short
git rev-parse HEAD
java -version
mvn -B -pl app,cli,e2e -am -DskipTests package
version=$(sed -n 's:.*<revision>\([^<]*\)</revision>.*:\1:p' pom.xml)
boot_jar="app/target/app-${version}-boot.jar"
cli_jar="cli/target/cli-${version}.jar"
java -jar "$cli_jar" --version

evidence=$(mktemp -d "${TMPDIR:-/tmp}/tapstate-perf.XXXXXXXX")
python3 -B deploy/cloud/prepare-test-inputs.py --mongodb-only --with-dummy \
  --output "$evidence/connectors"
git rev-parse HEAD > "$evidence/revision.txt"
shasum -a 256 "$boot_jar" "$cli_jar" \
  "$evidence/connectors/"*.jar > "$evidence/artifacts.sha256"
python3 -B benchmarks/runner.py list --format json > "$evidence/catalog.json"
```

The connector preparer downloads the published artifacts and checks them against
the lock in the same checkout. Keep the CLI's neighboring `target/lib` directory.
The benchmark runner drives OP through the control plane. The product CLI is a
separate executable from the same candidate.

Describe each representative case to record the version and effective definition,
then run the snapshot composition, live Copy, fixed backlog Copy and paired Nest
memory case. The bounded overrides keep the walkthrough short. Run each command
separately so a failure still leaves evidence and the other cases can run.

```sh
for case_id in mixed.snapshot.double-map.standard copy.live.basic.standard \
  copy.backlog.fixed-iud.standard nest.snapshot.fanout.wide; do
  python3 -B benchmarks/runner.py describe "$case_id" --format json \
    > "$evidence/$case_id.definition.json"
  python3 -B benchmarks/runner.py run --id "$case_id" --repeats 1 \
    --rows 96 --backlog-events 20 --rate 8 --measurement-seconds 6 \
    --timeout-seconds 90 --boot-jar "$boot_jar" \
    --connectors "$evidence/connectors" --output "$evidence/$case_id"
done
```

Record the operator, date, OS, architecture, JDK, Docker and MongoDB version, and
retain the request and summary from each command. Check the keys and values produced by the two Map nodes, Filter and script.
Check live warm-up and window counts and final readback,
and backlog source history, zero snapshot rows on resume, confirmed writes and
final readback. Review `measurement_status` independently from execution `status`.
Copy, Map, JS, Filter, Union, Unwind, Aggregate, Nest and Join dimension-update live cases collect source and target callbacks
with `--endpoint-latency-probe`. Filter records intentionally excluded source
events separately. Confirmation coverage uses all retained events.
Union verifies event history and confirmation coverage separately for both
source inputs before combining their latency samples.
For Unwind, retain the parent and element acknowledgement trace. A source
event has a latency sample once all its expanded members are confirmed.
For both Join hot-update profiles, each dimension change with affected facts
contributes one sample after the last required fact acknowledgement. The probe
checks every fact key, the updated dimension value or deletion, and source
history. The benchmark independently verifies the final target rows.
The formal Join hot-update wide case uses the original MongoDB connector for
RSS measurement. To collect supplemental endpoint latency, use
`--join-wide-latency-probe` or enable the Join wide latency probe in a manual
Pipeline Performance run.
For Aggregate, each confirmed group state contributes one sample. Its start is
the first source event in the consecutive group of changes covered by that
confirmation. The report retains source-event coverage as well as group
sample counts, and excludes groups crossing warm-up or exceeding the drain.
For Nest basic and both child-update arms, a complete confirmed root version contributes one sample. The
start is the first child event covered by that root confirmation. The benchmark
reconciles warm-up and drain counts using timestamped observations of the same
counter. The confirmation callback sets the latency endpoint.
For the Copy handoff, retain the snapshot overlap witness together with the
latency trace for events in the scored CDC window.
Cases without complete correlation report
`insufficient-event-correlation`. For fixed backlog Copy, Map, JS, Filter,
Union, Join, Unwind, Aggregate and Nest, the formal workflow enables
`--backlog-completion-probe`.
To reproduce the measurement, use that flag with the matching formal recipe and retain
`source-backlog.tsv`, its `.ack` file, and `result.json`. The probe matches each
input's first and last MongoDB tokens and event sequence against independent
source history. For per-record output, it verifies a successful callback for
each required write. Filter reports full input and confirmed output counts
separately. Join accounts for matched fact upserts and all deletes, including
no-op deletions for unmatched facts. Unwind verifies each parent and element
key. Aggregate verifies each affected group's final acknowledged state after its
last source input. Nest verifies the complete acknowledged root after its last
child input, including all member values. Retain `nest-expected-roots.jsonl`
with the acknowledgement trace for replay. The measured interval ends at the
later of the final source observation and target callback. Independent target readback is required.
The report retains its polling observation and indicates when callback
evidence is insufficient. For Nest, check the identical root counts and
the four versus sixteen children per root, then inspect `op-resource.jsonl`,
`gc.log`, and the per-window coverage in both arms. Re-run the same command with
a fresh output directory to reproduce the window under the same definition.
The MongoDB Copy, Filter, Map, JS, Union, Unwind, Aggregate, Nest and Join snapshot profiles
and the double-Map composition support `--snapshot-completion-probe`. Retain
`snapshot-writes.tsv.ack` and `result.json` to verify the write acknowledgements.
For Filter and the double-Map composition, also retain `snapshot-writes.tsv`
to verify every source key and compute the later of the final source read and
final target confirmation.
Union verifies both disjoint source key ranges and checks each target table.
Unwind retains both traces and identifies each confirmed output by its parent
and element keys. Completion is the later of the final parent read and final
output confirmation.
Aggregate retains source keys and values to recompute each group's final count
and sum, then verifies their target acknowledgements.
Nest checks each complete root acknowledgement against its expected child
keys and their last input read. Keep both traces and the independent readback
for each arm of the fanout case.
Join verifies every fact and dimension read. It checks that each expected
joined row is acknowledged after both contributing reads and accounts for
unmatched input in the completion boundary.
The status polling upper bound stays available in the same report.

## Operator cases

List the operator definitions with readiness and blockers in structured output.

```sh
python3 -B benchmarks/runner.py list --suite operators --format json
python3 -B benchmarks/runner.py run --id map.snapshot.basic.standard \
  --connectors /tmp/perf-connectors --output /tmp/perf-map
```

Each run saves the applied graph and compares the MongoDB target with an independent
expectation over the source rows. Union validates each destination collection and
the full disjoint key set. Unwind compares parent and element identities. Join and
Nest validate complete joined or assembled rows. CDC results record captured changes
for each input and settled target evidence separately.

The row option controls bounded fixture sizing. Union divides the input across its
two streams. Nest takes a child count that is divisible by four. The paired Join
case uses the row option for dimensions and seeds ten times as many facts.
The Join hot-update and Nest child-update cases compare hotspot selections with
separately seeded uniform arms. The Nest fanout snapshot holds the root count
fixed and compares ordinary and high children-per-root counts.

The Join rekey backlog updates distinct fact keys to different existing
dimensions. The composite-key backlog inserts facts sharing a customer ID
across tenants. The late-dimension live case seeds four unmatched facts per
future dimension and times each insertion through its last fact acknowledgement.
Size a custom live window with enough unmatched facts for both warm-up and
measurement.

The operator suite covers supported pipeline shapes. The JS and double-map cases
check that MongoDB preserves untouched Decimal128 values alongside script output.

## Memory qualification

List or run the versioned memory selection with the same entry point. The bounded
example uses 96 rows, eight source events per second and six seconds of live
measurement. Use enough input keys for the matched Join change batch.

```sh
python3 -B benchmarks/runner.py list --suite memory --format json
python3 -B benchmarks/runner.py run --suite memory --repeats 3 --rows 96 \
  --rate 8 --measurement-seconds 6 --timeout-seconds 90 \
  --connectors /tmp/perf-connectors --output /tmp/perf-memory
```

- Wide and large Copy cases retain their own data profile. Compare each with
  the same Case ID, effective row count and operating conditions.
- Nest compares four and sixteen children per root with the same root count
  and calibrated string lengths. Join compares uniform and hot dimension keys
  with the same initial state and operation counts. The generator reports
  the actual hotspot selections after the distinct-key constraint.
- Slow-target Copy uses an owned test replica set for each arm with the same
  topology. Only the target connector's write commands have an application and
  namespace filter. The source-minus-target deficit compares the measured source
  events with target events visible at the majority frontier marker. The
  failpoint release, delayed commands, eventual acknowledgements, and target
  readback are recorded separately.
- Steady Join updates existing keys and reports three equal measurement
  subwindows and logical cardinality. Lifecycle Join stops three times within
  one JVM and observes the target collection during each stopped window. It
  reports durable positions before stop and after any observed restart, along
  with snapshot rows read by that run. Independent repeats start new JVMs.

The repeat results name each resource window with start, end, scope and coverage.
The OP samples use process RSS from procfs on Linux and ps on macOS. Natural JVM
GC pauses are retained in `gc.log`, with identifiable post-pause heap samples
listed by pause type. RSS reads that cross a phase boundary remain in the raw
samples and are excluded from per-phase statistics. The generator's CPU time, actual write rates and history
verification are separate. The outer run writes timestamped, owner-filtered
Docker samples to `mongo-resource.jsonl` for the shared MongoDB containers.
Use the repeat and phase timestamps when inspecting this file. MongoDB resources
are instance totals. Queue release, physical state size and host OOM attribution
require a supported signal. Missing observations and unfrozen thresholds remain
visible in the report.

For node timing and overhead experiments, replay the same manifest from its
bound checkout and pass each matched OP build explicitly with `--boot-jar`.
The manifest verifies the fixture checkout. Each run records the actual OP JAR
digest, so record the build revision, digest, and environment for each runtime
artifact.
Use `mixed.snapshot.double-map.standard` to distinguish the two Map nodes,
`copy.snapshot.basic.standard` for batch and event units, Nest and Join for
amplification and state, and `copy.live.slow-target.large` for target wait.
Keep the normal backend and MongoDB topology fixed within a pair.

## Reconcile and compare a batch run

Use one allocated manifest and include every available batch summary, including
summaries from runs that exited nonzero. A partial summary preserves completed
repeats and records repeats that did not run. JSON
contains raw repeat results, comparisons, and per-case and per-arm statistics
for eligible metrics. Each comparable set reports the median, minimum,
maximum, and range (maximum minus minimum). The optional Markdown view shows
correctness, missing runs, measurement eligibility and resource evidence.

```sh
python3 -B benchmarks/runner.py report --manifest /tmp/perf-manifest.json \
  --summary /tmp/perf-replay/summary.json --output /tmp/perf-report.json \
  --markdown /tmp/perf-report.md
```

Supply an explicit `--baseline /tmp/baseline.json` to enable comparison. The
baseline object has `id`, `kind` (`fixture` or `accepted`), `environment`
and `cases` keyed by Case ID. Case records carry the same condition and
measurement fields as the report rows, including paired arm records when
applicable. Fixture deltas exercise the report without implying accepted
performance. Completed repeats and their paired arms must carry the manifest's
environment profile to qualify for statistics or comparison. Machine attributes
remain separate comparison conditions. Raw summaries produced before profile
binding can be read with the report tool from their own checkout. Changes in
workload, definition, environment, connector artifact or resource source can
make observations incompatible. The report emits
unavailable results and exits nonzero for failed, invalid or missing repeats.

Provide whole-case duration estimates for all three repeats including startup,
preparation, measurement, verification and cleanup for both arms of any pair.
Allocate with a reserve for build, shared setup and report generation. Review
the longest estimated batch plus reserve against the suite deadline. Keep the
sizing and evidence for scaled estimates explicit when the inputs were bounded.

During manifest replay with a positive reserve, Maven must start the benchmark
fixture within the reserve. The fixture then has the manifest execution limit.
Timeout handling starts by reserve plus execution limit. Process-group teardown
can then wait up to 15 seconds after SIGTERM and another two seconds after
SIGKILL, followed by the resource sampler join and summary writing. A missing
or zero reserve retains the combined process limit used by earlier manifests.
