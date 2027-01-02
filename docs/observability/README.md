---
status: engineering-draft
publication: handoff
target: https://tapstate.dev/docs/guides/observe-a-pipeline
---

# Observe a pipeline

Tapstate exposes two views of pipeline activity:

- current observation reads answer what the server last saw;
- bounded history answers how target-acknowledged output and lag changed over time.

The server also exposes one shared explanation of the current observation. Use it instead of
reimplementing diagnosis from status, metrics, and snapshot responses in each client.

All of these operations require an authenticated credential with read scope. They do not change the
pipeline. The history and explanation responses, including coded errors, carry
`Cache-Control: no-store`.

## Choose the read that answers your question

| Question | REST | CLI | MCP |
|---|---|---|---|
| What runtime state was last observed? | `GET /api/pipelines/{id}/status` | `status <id>` | `pipeline_status` |
| What lifecycle target was requested? | `desiredState` in `GET /api/pipelines/{id}/status` | — | `desiredState` in `pipeline_status` |
| What is the current or latest run doing, and what milestones has it reached? | `GET /api/pipelines/{id}/run-progress` (`pipeline.run-progress`, read scope) | — | — |
| How can I follow runtime state changes? | WebSocket `/api/pipelines/{id}/status/watch` | `status <id> --watch` | — |
| What are the current counters and positions? | `GET /api/pipelines/{id}/metrics` | `metrics <id>` | `pipeline_metrics` |
| How far has the initial snapshot loaded? | `GET /api/pipelines/{id}/snapshot` | `snapshot <id>` | `pipeline_snapshot` |
| What did this node log for the pipeline? | `GET /api/pipelines/{id}/logs` | `logs <id>` | `pipeline_logs` |
| How did output rate and selected table lag change? | `GET /api/pipelines/{id}/metrics/history` | `metrics <id> --from ... --to ...` | `pipeline_metrics_history` |
| Why does the latest observation look this way? | `GET /api/pipelines/{id}/explain` | `explain <id>` or `status <id>` | `pipeline_explain` |
| How wide does each node of the current run run, and why? | `plan` in `GET /api/pipelines/{id}/status` or `.../explain` | `explain <id>` or `status <id>` | `pipeline_status` or `pipeline_explain` |

The status response uses `state` for runtime lifecycle state, `desiredState` for the requested target,
and `displayState` for the authoring-facing lifecycle projection. An applied artifact that has never been
started reports `displayState: "NOT_STARTED"`. An accepted start can report `desiredState: "RUNNING"`
and `displayState: "STARTING"` while the runtime checkpoint and observation are still absent. In that
window the response omits `state`, `observedState`, `observedAt`, and `observedAgeMillis`. A saved draft
reports `state: "NEW"`, `displayState: "DRAFT"`, and `hasArtifact: false`. The observation fields describe
the last runtime observation, and `observedAgeMillis` is calculated from its timestamp.

A current engine job can report `state: "RUNNING"` and `displayState: "RUNNING"` before monitoring
publishes its first observation. This read verifies the current execution identity; a requested start
or a checkpoint written before job submission is not enough. `observedState`, `observedAt`, and
`observedAgeMillis` remain absent in that window. Metrics freshness does not hold back the lifecycle
label. If the current execution cannot be verified yet, the known transition remains visible instead
of claiming that the job is running.

When runtime state is available but desired intent cannot be read, the response preserves the runtime
state and includes an `intentReadFailure` object with `code`, `params`, and `message`. If an applied
Pipeline has no usable runtime state or known transition, the endpoint returns HTTP 500 with
`TS0480004` and `params.field: "checkpoint"`. A status read for a leftover runtime
observation without a current draft or artifact reports `hasArtifact: false` and omits `displayState`.

The status watch sends observed state changes only. It stays open without frames while a known pipeline or
saved draft has no observation, and closes an id that is not known with `TS0280005`. Reads
that need runtime data, such as metrics, snapshot, and explain, continue to return `TS0400001`
until the first observation is published.

The snapshot read shows progress for the pipeline's initial load. A replacement run keeps a table's
confirmed progress even when it skips reading that table again. Once the target confirms the load,
the face shows 100% and uses the durably recorded row count when available; an older load without
that count falls back to the last discovery's estimate. Before confirmation, `rowsTotal` is only
that estimate and can lag a growing table. The current run's own snapshot read count is available as
`snapshot.rows.read.<table>` on the metrics face.

A table appears on the snapshot read once its load has been read through, and `landed` says whether the target
has durably confirmed every row of that load. A table read through and not landed is still being written. A sink
whose writers share one target table's rows writes that table's changes only once its load has landed, so its
changes wait for it until then; each table crosses on its own, so one table can take changes while another is
still landing.

`pipeline.explain` requires a current observation. A newly started pipeline may return
`TS0400001` until its first observation is published. History is independent of the
latest observation and can still return retained samples for a stopped pipeline.

The current read faces are separate requests, not one transactional snapshot. If you need a diagnostic
conclusion, read `pipeline.explain`; do not join the other responses and copy its rules.

## Nest cold-layer counters

`tapstate.pipeline.nest.accesses` retains its logical-operation accounting, and
`tapstate.pipeline.nest.backfills` counts cold loader callbacks. A batched operation can cause several
partition callbacks, so dividing these counters does not produce a cold percentage.

`tapstate.pipeline.nest.key.accesses` and `tapstate.pipeline.nest.cold.keys` count requested keys in
operations and cold loaders respectively, including keys with no stored value. Keys are deduplicated
within an operation; later visits count again. The flat view spells these instruments
`nestStateKeyAccesses.<namespace>` and `nestStateColdKeys.<namespace>`. The cold share uses their window
deltas. Older observations without both instruments have no measured cold share. Existing callback
timings and counters keep their units; callbacks are not physical database command counts.

The cold-layer alert requires a cold share of at least 50% over at least 100 accesses. It applies that
floor in keys when split read/write instrumentation is available and in logical accesses for older
reporters with aggregate key counters. Small samples accumulate and missing measurements do not establish
recovery. An active alert clears after two measured windows below 40%.

## Nest state metrics

Read the `facts` array of `GET /api/pipelines/{id}/metrics`. Use `tapstate.nest.namespace` to
join a measurement to `tapstate.pipeline.nest.namespace.info`, which gives its step, path and map.

| Metric | Type | What it measures |
|---|---|---|
| `tapstate.pipeline.nest.roots.rendered` | Counter | Whole root documents handed to the downstream outbox |
| `tapstate.pipeline.state.commit.groups` | Counter | Successful state-store write calls |
| `tapstate.pipeline.state.commit.keys` | Histogram | Keys per successful write call |
| `tapstate.pipeline.state.commit.round_trips` | Histogram | Synchronous backend commands per successful write call |
| `tapstate.pipeline.state.commit.duration` | Histogram | Seconds from store call to acknowledgement |
| `tapstate.pipeline.state.evictions` | Counter | Local state-map evictions |
| `tapstate.pipeline.state.document.bytes` | Histogram | Bytes per written key; at a root namespace, the weight of each document as stored |
| `tapstate.pipeline.state.document.bytes.max` | Gauge | The most bytes one key's state has taken |
| `tapstate.pipeline.state.commit.bytes` | Histogram | Bytes per successful write call |
| `tapstate.pipeline.nest.rollup.fold.duration` | Histogram | Seconds to fold one document's rollup fields at a level that declares them |

The root counter measures output from the operator. Target acknowledgement and table loading are
shown by the existing pipeline metrics and snapshot interfaces. Compare cumulative samples only
within the same execution and counting lifetime. An acknowledged store call may contain multiple
database transactions. Command counts cover the synchronous Mongo adapter; commands on other
threads are outside the measurement.

Every change to a document rewrites its whole stored state, so `state.document.bytes` at a root namespace is
what one change costs. A document holding about a megabyte or more is past what rollup fields keep up with
(see [rollup fields](../nest/rollup-fields.md)); `state.document.bytes.max` shows how close the heaviest has
come to the 16 MB a stored document may hold. `nest.rollup.fold.duration` separates the time spent folding
rollup fields from the time spent writing state.

## Change ring store metrics

Read the `facts` array of `GET /api/pipelines/{id}/metrics`. Each point carries `tapstate.srs.ring`, the
full name of one change ring the pipeline reads (`srs.<chain>.<table>`).

| Metric | Type | What it measures |
|---|---|---|
| `tapstate.pipeline.srs.store.loads` | Counter | Changes the ring read back from the durable change log one at a time |
| `tapstate.pipeline.srs.store.load.time` | Counter | Milliseconds those reads took together |
| `tapstate.pipeline.srs.store.load.round_trips` | Histogram | Synchronous backend commands per read |
| `tapstate.pipeline.srs.store.append.duration` | Histogram | Seconds to write one batch of changes to the durable change log |

Both run on the partition thread that owns the ring, so `load.time` plus the sum of `append.duration` is how
long that thread waited on the store; failed calls are not counted. Only the member running the ring's source
reports, so a ring whose partition another member owns is absent rather than zero.

## Current-run initial-load display

The snapshot response can additionally carry `initialLoad`. Its `runKey` binds the reading to the
execution that produced it, and `observedAt` records when those progress facts were observed.
By default, `GET /api/pipelines/{id}/snapshot` returns the latest published `snapshot` map. The CLI
requests `GET /api/pipelines/{id}/snapshot?view=current`. A supporting server confirms the selection
with `"snapshotView": "current"`. In the window after a clearing Start has been accepted and the
previous observation is still stored, this view returns an empty map and the CLI prints `no snapshot`.
When the replacement has no published observation, the server returns `TS0400001` as usual.
The guarantee requires support on both the client and server. A CLI receiving a response without
`snapshotView` displays the server's latest published map. The optional `initialLoad` is omitted
from either view when it belongs to the run being cleared.

`initialLoad.tables` names the complete resolved set of tables requiring initial loading for that run.
Each table reports `PENDING`, `READING`, `LANDING`, or `LANDED`, optional `rowsRead`, and optional
`rowsTotalEstimate`. Unknown counts stay unknown. `LANDING` means the source read finished; only the
existing durable target completion receipt establishes `LANDED`. A table confirmed by an older receipt
can therefore be landed even when no row count is available. Estimates never establish completion.

The server returns `phase`, `landedTables`, and `totalTables` with that projection. `SNAPSHOTTING`
means the load is still outstanding. `MIXED` means some tables have landed and can take CDC while
others still load. `STREAMING` identifies the CDC phase, including `cdc_only`, which requests no initial
snapshot. A finished `snapshot_only` run reports `COMPLETED`, not streaming. The displayed N/M counts
are target-confirmed tables out of that run's complete initial-load table set, not a row percentage.

The optional projection is unavailable for old observations, unverified execution bindings, or stale
observations. A mismatched replacement execution never inherits the preceding run's partial counts.
The Pipeline catalog (`GET /api/pipelines`) exposes `syncLag` for running pipelines.
`BEHIND` carries `lowerBoundMillis` and `observedAt`. The duration measures the oldest
timestamped CDC row observed waiting for its target write at that sample. A pipeline can
have additional, older work upstream. `UNKNOWN` means that a current pending-write
sample is unavailable. An empty sink queue alone cannot establish that capture has
reached the source. The sample expires after 60 seconds and the duration stays fixed
at its recorded observation time.

Normal cleanup of a completed bounded execution can retain its target-confirmed final facts without an
active plan; those facts describe the completed run. The projection is for display, not pipeline recovery,
and it does not make separate status, metrics, and snapshot requests a transactional snapshot.

Monitoring uses readable labels and units for known counters and event ages. Per-second output comes
from the server history, not from relabelling a cumulative counter. Unknown numeric metrics and opaque
target-position tokens remain available behind closed details disclosures. The recent-error panel shows
only errors visible in the contacted node's retained log tail and links to pipeline logs; an empty tail
is not proof that no error occurred elsewhere. Neither a running lifecycle state nor the age of the last
target-acknowledged event proves that the source is caught up.

## What history measures

History stores samples and calculates rates at query time. By default convergence takes regular samples
at most once per minute and keeps samples for 15 days. Both intervals are configurable. A verified
initial load can add its counting baseline and target-confirmed output to history before the next regular
sample. These samples belong to the same cumulative output series as regular samples, including CDC
output in mixed runs. A stopped pipeline does not produce an artificial grid of zero-valued samples,
so a time range may contain gaps.

The history projection deliberately exposes only:

- pipeline-level `records.out`, the number of records acknowledged by the target;
- pipeline-level `bytes.out`, the payload bytes acknowledged by the target;
- pipeline-level `cdcDelivery`, with `sampleCount` and `averageMillis` for confirmed CDC output records;
- target-acknowledged lag for explicitly selected tables, in seconds.

Rates are calculated at query time from adjacent samples and their real `observedAt` values. Each
sample records when its outbound counters started. A changed counter start or a decreased outbound
counter begins a `COUNTER_RESET` segment, so a restart never becomes a negative rate or a spike across
runs. A sufficiently long interval begins a `GAP` segment and is never interpolated.

A run that has not yet delivered anything has no outbound counters and no counter start. Two adjacent
samples in that state read as a measured zero (`delta` 0, rates 0), not as an unavailable series.

Inbound counters are not returned as rates. Retained samples do not carry an independent start for
each inbound series, so applying the outbound start to them would falsely describe a reset-aware rate.
Do not infer additional history fields from names currently visible on `pipeline.metrics`; those names
remain preview surface and may change.

Lag is the age of the last event that the target acknowledged for that table. It is not source backlog,
and it cannot say whether the source has more changes waiting.

CDC delivery time measures the time from the source event timestamp to target acknowledgement.
It counts only writes with one incremental source position and uses the time the writer confirms
the batch. Full loads, outputs with multiple or unknown source positions, and missing or future
timestamps are excluded. Confirmed no-op writes count as
deliveries. A batch contributes latency samples only when the writer confirms every row event.
Schema changes do not count as row events. If a change produces multiple confirmed outputs, each
output is one delivery. History differences the cumulative count and elapsed-time total for each
usable observation pair. The right observation determines the bucket, and the mean is weighted by
delivered records. An explicit zero reported within the window supplies a baseline for an
adjacent sample. Unavailable counters do not establish a baseline. Deltas do not span gaps or restarts. If retention removes the
cursor sample, CDC calculations resume once the continuation has its own observation pair.
Points without confirmed CDC samples omit `cdcDelivery`. Old retained samples remain readable.
A measured average of zero is present with a positive `sampleCount`.

## Check a view while replication is running

Open **Views**, select the output and choose **Data Health**. The sync card shows
whether the pipeline is running. For a direct copy, the CDC chart uses measured
delivery intervals from the current execution. A gap means there was no usable
measurement. The chart keeps earlier points when its latest sample expires.
Check the sample time before using a latency value. When the pipeline reports
a stalled processing frontier, open **View diagnostics** to inspect the affected
chain. Stale pipeline telemetry hides the chart and leaves the sync state unknown.

The validation card answers a separate question. For example, a running copy
can acknowledge changes quickly while a target balance differs from the source.
Open **View report**, select the affected key and compare the saved field values.
If a record needs review, let replication catch up, pause writes if practical and
run a full-column check from the validation task. Opening Data Health only reads
saved results and monitoring data. It never starts a check or repairs a record.

### Read a measured check

A completed full-column check of a direct copy can show two measurements.
Both use the number of distinct expected source keys in that check as the
denominator. **Observed completeness** counts keys present in the view,
including records with incorrect values. **Observed accuracy** counts only
records matching all mapped fields. A record with several incorrect fields
reduces the matching count once.

For example, suppose the source has 100,000 customers. One customer is missing
from the view and a different customer has an incorrect balance. Completeness
is 99,999 / 100,000 (99.999%) and accuracy is 99,998 / 100,000 (99.998%).
After both records are restored, a new check can show 100% for both measures.
Check **Extra in view** separately. A target-only customer leaves both ratios
unchanged and prevents verification.

An empty source scope has no percentage. When duplicate target keys or
unresolved records prevent a complete comparison, the card withholds both
percentages. Review the individual counts in the report. An interrupted scan
or a check stopped at the finding limit cannot supply complete percentages.
The number of saved findings alone cannot tell you why a check stopped.

Tapstate assumes the data stayed stable during the read. The measurements
describe the check window. A perfect observation can still be **Inconclusive**.
When the check is older than seven days, use history to see its original
values. Run a new check to see current measurements. Results from a previous
definition remain tied to that definition.

### Distinguish observation from verification

For a report without measurement totals, **No differences observed** means a full-column
check found no differences while Monitor saw no pipeline activity. Tapstate
reads the two sides separately. Pipeline counters can miss direct writes to
the target or late events. They cannot establish a shared snapshot, confirm
a suspected difference or advance **Last verified**.

Monitoring requires snapshot and CDC replication from one explicitly named
table to one sync output. Use a single validation mapping with no operator.
Pipelines with a view, transforms or push outputs are ineligible. After initial
sync, the same execution must report unchanged input, output and CDC delivery
counters with no pending writes from at least two seconds before the comparison
until at least five seconds after it. Select the info icon beside
**Monitoring period** to see the assumptions. Without monitoring evidence, a
clean full-column check without totals shows **No differences recorded**.

**Verified** is reserved for reports that independently confirm both sides
were stable over the same comparison period. A complete full-column check of
the current mapping must match every row and field, with no missing, extra or
duplicate rows. **Verified as of** shows the end of that confirmed period.
The current runtime does not produce this confirmation.

For example, suppose a retained report confirms a match at 09:00. A check
at 10:00 has only Monitor evidence and finds no differences.
**Last check** advances to 10:00. **Last verified** stays at 09:00 only while
that report remains available in the task's 12 most recent full runs.

Expand the four most recent reports to see up to twelve retained runs. Check the
method, time and mapping before comparing runs. A new attempt may have an
unconfirmed start, incomplete results or an unavailable report. Older reports
without monitoring evidence remain readable.

## Window and resolution

`from` and `to` are required RFC 3339 timestamps with `Z` or a UTC offset. The window is half-open:
`[from,to)`. It must be no longer than 15 days.

The server clips the first page to both the current retention boundary and server time:

- `effectiveFrom` is the later of `from` and `retentionCutoff`;
- `effectiveTo` is the earlier of `to` and server time.

Those values are frozen for the cursor walk. If the effective window contains no retained samples, the
request succeeds with `status: "NO_RETAINED_SAMPLES"`, empty arrays, and `nextCursor: null`. That does
not prove that the pipeline never ran or that samples expired; it says only that the retained window is
empty now.

`resolution` defaults to `auto`:

| Requested span | `effectiveResolution` |
|---|---|
| up to 1 hour | `PT1M` raw minute-class samples |
| up to 6 hours | `PT5M` |
| up to 1 day | `PT30M` |
| up to 3 days | `PT1H` |
| up to 7 days | `PT3H` |
| up to 15 days | `PT6H` |

REST and MCP also accept explicit `raw`, `PT5M`, `PT30M`, `PT1H`, `PT3H`, or `PT6H`.
The CLI uses the aliases `raw`, `5m`, `30m`, `1h`, `3h`, and `6h`.
`PT1M` identifies the raw minute-class mode; it does not promise that samples are exactly 60 seconds
apart.

Aggregate buckets are aligned to UTC. A first or last partial bucket carries its actual
`intervalStart` and `intervalEnd`; contributions outside the effective window are not included.
For an output rate:

- `delta` is the counter contribution in that interval, in records or bytes;
- `averageRate` is that contribution divided by the measured interval, in records/s or bytes/s;
- `maxRate` is the highest valid adjacent-sample rate contributing to it, in the same per-second unit.

For table lag, `last` is the last real reading in the bucket and `max` is its peak. Missing metrics are
omitted rather than filled with zero. `unavailable` names a requested series for which this page has no
usable value.

Raw responses are also derived intervals, not stored counter documents. The server may read one sample
before `from` so it can calculate the first in-window rate. That first point can therefore have an
`intervalStart` before `from`; plot it at its in-window `intervalEnd`. Without a valid predecessor, the
rate field is absent and any real lag reading remains available.

## Segments and gaps

Every segment has one `startReason`:

| Reason | Meaning |
|---|---|
| `WINDOW_START` | First segment of a new query |
| `CONTINUATION` | First segment on a later page |
| `COUNTER_RESET` | Outbound counter start changed or the counter decreased |
| `GAP` | Samples were too far apart to connect |

Only `COUNTER_RESET` means reset. Do not treat every new segment as one, and never join across a `GAP`.
The top-level `gaps` array gives explicit `SAMPLE_GAP` intervals related to
the current page. Merge pages before claiming you have the complete set of gaps for a window.

Points, segments, gaps, and selected table lag are ordered. Samples with the same observation timestamp
retain server order; a client must not deduplicate them by timestamp.

## Pagination, limits, and consistency

`limit` defaults to 240 and accepts 1 through 1000. It counts output points across all segments in one
response page, not stored samples and not points per series. `table` is an exact, case-sensitive selector;
repeat it for up to 20 unique tables. Omitting it returns only the two pipeline output-rate series and no
per-table lag.

The server enforces independent bounds:

- up to 1000 output points per response page;
- up to 1024 raw samples in one internal store read;
- up to 25,000 scanned raw documents in one request;
- two output-rate series plus at most 20 selected lag series.

Crossing a runtime bound returns `TS0400004`; narrow the time range or select fewer
tables. Lowering the output limit creates more response pages but does not raise the raw scan budget.

`nextCursor` is always present and is `null` on the last page. When it is non-null, repeat the pipeline
id, `from`, `to`, `resolution`, `limit`, and every table selector unchanged, and add that cursor. A
token is opaque, query-bound, and valid for 10 minutes. It
does not hold a Mongo cursor, transaction, or other server-side session. Changing the query, modifying the
token, or using a token from another pipeline returns `TS0400002`; an expired token returns
`TS0400003` with HTTP 410. Start a new first-page query in either case.

History declares `consistency: "EVENTUAL"`. Keyset pagination does not repeat or skip records visible in
the ordered walk at each page boundary, but the complete walk is not a database snapshot. A late sample
inserted before the cursor is not revisited, and retention can remove an unread sample between pages.
Start a new query to refresh the graph. Do not use a cursor walk as an audit export.

## Read history through REST

URL-encode the pipeline id when placing it in the path.

```sh
curl -sS --get "$TAPSTATE_URL/api/pipelines/order_pipeline/metrics/history" \
  -H "Authorization: Bearer $TAPSTATE_TOKEN" \
  --data-urlencode 'from=2026-09-20T10:00:00Z' \
  --data-urlencode 'to=2026-09-20T11:00:00Z' \
  --data-urlencode 'resolution=auto' \
  --data-urlencode 'limit=240' \
  --data-urlencode 'table=public.orders'
```

Follow a page by making the same request and adding:

```sh
  --data-urlencode 'cursor=<nextCursor>'
```

Read the shared explanation separately:

```sh
curl -sS "$TAPSTATE_URL/api/pipelines/order_pipeline/explain" \
  -H "Authorization: Bearer $TAPSTATE_TOKEN"
```

Successful response examples are versioned with the implementation under
[`control/rest-api/src/test/resources/golden/observability/`](../../control/rest-api/src/test/resources/golden/observability/).
The package manifest records the contract version, first supported product version, and first backend
revision. Direct REST has no `/api/schema`, `/v3/api-docs`, or capability-discovery endpoint; use
`/version` together with that compatibility record instead of interpreting an unrelated 404 as feature
discovery.

## Read history through the CLI

In a connected session:

```console
tapstate(admin@127.0.0.1:8080)> metrics order_pipeline --from 2026-09-20T10:00:00Z --to 2026-09-20T11:00:00Z --resolution 5m --limit 240 --table public.orders
tapstate(admin@127.0.0.1:8080)> metrics order_pipeline --from 2026-09-20T10:00:00Z --to 2026-09-20T11:00:00Z --resolution 5m --limit 240 --table public.orders --cursor <nextCursor>
tapstate(admin@127.0.0.1:8080)> explain order_pipeline
```

`metrics <id>` without `--from` and `--to` keeps its current-snapshot behavior. A history query requires
both range options. The CLI prints the effective range, segments, rates, lag, gaps, unavailable series,
retention cutoff, consistency, and continuation cursor. When a point has CDC delivery samples,
the CLI prints `cdc.delivery.avg` in milliseconds and `samples` as the number of confirmed deliveries.

In a connected session, or when `-c` selects a server explicitly, `explain <id>` is the runtime
explanation. Without a server target, the existing offline `explain` command remains the DSL field
manual.

`status <id>` renders the same server-owned explanation below the lifecycle state. It may also make a
separate metrics read for the current movement line; that extra reading does not change the explanation
or turn the two calls into one snapshot.

## Read history through MCP

The MCP tools are mechanical names for the same operations. `pipeline_metrics_history` accepts:

```json
{
  "id": "order_pipeline",
  "from": "2026-09-20T10:00:00Z",
  "to": "2026-09-20T11:00:00Z",
  "resolution": "PT5M",
  "limit": 240,
  "table": ["public.orders"]
}
```

Supply `cursor` with every other argument unchanged for the next page. MCP uses the REST resolution
values, not the CLI aliases. `pipeline_explain` accepts only `{"id":"order_pipeline"}`. Both tools
return the same structured JSON fields and coded errors as REST; an agent does not need a separate
diagnostic or rate algorithm.

## Interpret an explanation

An explanation reads one observation once and applies a fixed first-match order:

1. `OBSERVATION_STALE` when the observation is at least 30 seconds old.
2. `CODED_FAILURE`, preserving the original failure code, parameters, and rendered message as evidence.
3. `RECONCILE_FAILURES` while a new or running pipeline repeatedly fails to converge.
4. `NO_MOVEMENT` while a new or running pipeline has driven and loaded no rows.
5. `FRONTIER_STALLED` when a chain reports a stalled frontier for a table that has finished its
   initial load.
6. `NO_MATCH` when none of those conclusions is supported.

A table still in its initial load has no durable position to advance yet, so a long-pinned frontier
on it is not a stall. Such a table is one that `initialLoad` reports in any stage other than
`LANDED` or, when the observation carries no `initialLoad`, one whose `snapshot` entry is not yet
`landed`. When `initialLoad` is present, the explanation adds each table's stage as `initialLoad`
evidence and no longer lists the load phase under `cannotSay`.

The lifecycle `state` is returned unchanged. `freshness` is independently `FRESH`, `STALE`, or
`UNKNOWN`; it is not a lifecycle state. When observation time is unavailable, `observedAt` and
`observedAgeMillis` are both absent.

Treat `evidence[].value` as JSON-typed data, not text to parse out of `message`. `cannotSay` names facts
the available observation cannot establish. In particular, `NO_MATCH` is not a healthy verdict and
always has a non-empty `cannotSay` list. `next`, when present, is an operator suggestion rather than
authorization to perform an action. An optional `pending` field is reserved for a server-provided
capacity or lifecycle wait reason; its absence does not prove that no wait exists.

## Read how wide a run is

`status` and `explain` both carry an optional `plan`: the plan the pipeline's current run was submitted
on, written down when the run was submitted and replaced by the next run's. The two faces send it in
the same shape. It is absent when no run has one recorded, for example after the pipeline was stopped.
No explanation rule reads it; it answers beside the diagnosis.

| Field | Meaning |
|---|---|
| `claimGeneration`, `executionGeneration`, `topologyRevision` | Which run the plan belongs to. Absent where nothing fences the run, such as a server that is not a cluster member |
| `members` | The members the widths were worked out for, by stable id |
| `plannedAt` | When the run was planned |
| `replaces` | The run this plan replaced, after a lost member, a stop or a restart: its `executionGeneration` where it had one, its `members`, and when it was planned. Absent for a pipeline's first run |
| `nodes[].requested`, `nodes[].requestedOrigin` | The target total the node was given, and whether its author wrote it (`explicit`) or it is the default for the node's kind (`node-default`) |
| `nodes[].scope` | `total-one`: one processor for the whole cluster. `native`: the same number of processors on every member |
| `nodes[].memberCount`, `nodes[].computedLocal`, `nodes[].effective` | The member count and per-member count the width was worked out for, and the processors that makes in total. `computedLocal` is absent for `total-one` |
| `nodes[].reasons` | Stable ids for why the width is what it is: `requested-one`, `source-reads-not-split`, `single-target-keyless`, `key-not-derivable`, `match-key-order` (preserve input order until the sink coordinates output keys), `state-has-one-writer`, `rounded-up`, `rounded-down`, or `budget:<name>` |
| `nodes[].batch` | `maxRecords` and `maxWaitMillis`: the batch the node takes its input in |
| `nodes[].change` | How the node's width moved from the run before: `previousEffective`, and `causes` naming each input that moved it apart - `members-changed`, `target-changed`, `capability-changed`. Absent where the width did not move |
| `nodes[].resources` | Sinks only: `writers`; `connectorMode` (`isolated`: a connector per writer, `shared`: one per member, used only for an artifact certified to be shared) and `connectorInstances`; `bufferedRecords`, two batches per writer; and `edgeQueueRecords`, a full queue from every processor sending into the sink to every processor it takes its input on. These are upper bounds worked out before anything opens. A connector's own connection pool is sized inside the connector and is not counted; see [Connections behind a connector instance](#connections-behind-a-connector-instance) |

Beside the plan, both faces send `awaitingRebalance`: members of the cluster the plan was not worked
out for, by stable id. A running pipeline keeps the members it was planned over, so a member that joins
afterwards is given no part of it until a rebalance. This is not a failure, and it is told apart from a
run rebuilt after a member was lost, whose plan names the run it `replaces`.

The status watch stream does not carry the plan. Read `status` again after a restart to see the new
run's plan.

### Connections behind a connector instance

`connectorInstances` counts connector instances, not connections: how many connections an instance opens is
decided inside the connector. Multiply the instances by the figure below for the most a sink's connectors hold
at once. It is a ceiling: some connectors open a connection only for part of a write, and some share part of
their pool among their instances in one server, so several instances can hold fewer, as the last column shows.
None holds more.

| Connector | Most connections one instance holds | Four instances in one server, most measured |
|---|---|---|
| MySQL | 2 | 5 |
| PostgreSQL | 2 | 5 |
| MongoDB | 3 | 12 |
| SQL Server | 2 | 6 |
| Oracle | 3 | 12 |

Measured against each database, with one writer per instance writing batches of fifty rows at the same time, and
given as the most any run saw: how many an instance holds at a given moment varies between runs.

## Coded errors and operator response

Every coded REST error contains `{code, params, message}` and carries `Cache-Control: no-store`.
A localized `solution` is included when available; optional `diagnostic` can include technical
details, nested causes, and a separately retained original message.

| HTTP | Code | Response |
|---|---|---|
| 400 | `TS0210001` (legacy releases use `TS0210001`) | Correct timestamps, range, resolution, limit, or selectors. |
| 400 | `TS0400002` | Repeat the exact query or start a new first page. |
| 400 | `TS0400004` | Narrow the range or select fewer table series. |
| 401/403 | `TS0210003` / `TS0210004` | Supply a valid read-scoped credential. |
| 404 | `TS0280005` | Check the id and apply the pipeline first. |
| 404 | `TS0400001` | The pipeline exists; wait for its first observation before retrying reads that require runtime data. |
| 410 | `TS0400003` | Start a new history query; do not resume the old walk. |

A 200 `NO_RETAINED_SAMPLES` history response is different from every error above. So is an absent
metric in an otherwise valid page. Keep those states distinct in dashboards and automation.

For live displays, poll current reads and `pipeline.explain` as independent observations. Refresh
history by fetching a new first page instead of caching or extending a completed cursor walk. Respect
`no-store`, keep gaps as gaps, and leave an absent value unknown. These rules prevent a stopped
publisher, reset counter, expired sample, and measured zero from collapsing into the same graph.

### Resume after editing the match fields

If validation reports `target-namespace-not-proven-distinct`, check the final
collection names after applying each sync node's rename rules. Two MongoDB
connection strings can reach the same replica set through different hosts.
Use distinct collection names or specify distinct databases for collections
with the same name. This check also covers a peer using its inferred key.

`TS0480050` identifies the sync node and final table whose match fields could
not be verified. Adding, removing or reordering fields can change which
document an update will find. On restart, Tapstate checks each retained
table's effective selection before opening source capture. It also checks
which physical tables use the selection. Renaming a table can trigger this
check even when the node's default fields stay the same. If any table fails,
the pipeline keeps its previous capture position and writer progress for all
tables.

When you change match fields and keep the saved position, each private reader
must report a positioned heartbeat or change before the switch. A quiet source
can reach the wait limit even while its log is intact. `TS0350014` names the
source that timed out. All targets keep their previous match fields and capture
positions, including those using shared capture in the same pipeline. Preserve
the state, check connectivity and log coverage, and retry when the source is
active. To resume under the old fields, restore the previous configuration.

If startup rejected the edit before capture and you still have the original
state, stop with `--keep-state`. Restore the previous selection, upstream
field mappings and destination names. Check both `match_fields` and the
override in `match_fields_by_table` for the final table. If the table used
its inferred key, restore that default.

For a stopped Nest pipeline, a change to the destination match fields applies
to subsequent writes. The switch checks the new key's constraints and uses
the last visible output keys and confirmed source positions. A renamed field
can be recovered from the retained root when the mapping needs no child data.
If the necessary history is missing, startup can still fail. A newer shared
replica row cannot establish what a filter saw before the stop.

The switch does not compare or repair existing destination rows. For example,
if you change the match fields from `[ID]` to `[TENANT, NUMBER]`, an external
edit to `NUMBER` can leave the previous row unmatched. A later upsert can
insert another row or encounter a unique constraint. Check the destination's
audit logs, if enabled, or run a separate validation to investigate such edits.

Before resuming, verify that the retained change log covers every source
from its saved position, including any backlog in shared capture. A pipeline
can report `RUNNING` before the reader discovers that a required log has
expired. If coverage is uncertain, use the independent rebuild below.
Otherwise, publish and start the pipeline. Check that each target applied
the updates and deletes that occurred while it was stopped.

An upstream edit can change the meaning of a key while keeping its name.
For example, a Map can start copying `ALT_NO` into `NUMBER` where it used
to copy `ORDER_NO`. A delete can then miss the old document, even if another
target matching on `ID` deletes its copy. If the changed mapping ran and
the saved position advanced past that delete, restoring the mapping alone
will not replay it. Stop with `--keep-state`, preserve all targets and
reconcile each one against the source at a common position. If you cannot
verify that position, use the independent rebuild below.

For a direct table copy, you can check which record owns each proposed key
using a full **Unique key** validation run. First establish that both tables
represent the same source position and keep them stable throughout the scan.
Confirm that each key is independently unique and non-null. Select the stable
identity followed by the proposed match fields, listing shared columns once.
For example, with identity `(tenant, id)` and proposed key `(tenant, order_no)`,
compare `(tenant, id, order_no)` on both sides. If two orders traded numbers,
each key set alone still matches. The combined check reports two missing pairs
and two unexpected pairs. Target-only fields stay outside the comparison.

Check the report for table failures and incomplete scans before interpreting
the differences. A clean result verifies the observed pairs only. You still
need to verify the rest of the output, settled writes and source log coverage.
For Map, Filter and Nest, compare the output at the saved position with the
target, including which rows were visible. A direct source comparison cannot
establish that correspondence. Validation leaves the retained selection in
place and does not clear `TS0480050`.

After resetting a pipeline that used explicit match fields, removing the fields
and choosing **keep** could leave rows matched only by the old key. Tapstate
reports `TS0360037` before starting capture if any sync target still needs a
clearing snapshot. This requirement survives another reset during preparation.
Restoring the old DSL alone cannot recover a discarded CDC position.

If you need to preserve the original data and cannot reconcile source and
target positions, use the independent rebuild below. Appending a snapshot to
the original target can leave rows that only matched the previous key.

If all earlier writes are settled and you intend to replace **every** sync
target from a fresh snapshot, first confirm the source still contains all
the data you need. This operation removes target-only rows and may assign
new MongoDB `_id` values. Publish the new fields, run `stop <pipeline-id>`
and confirm the state reset. Wait for the reset to finish. Start with a
snapshot and select **clear** for every sync target (`on_full_load: clear`).
CDC-only mode and mixed clear/append policies cannot establish a fresh copy.
After the rebuild, use `stop <pipeline-id> --keep-state` for a normal restart.

### Recover after a target key change loses its acknowledgement

`TS0480043` means a target row may already have moved to its new key. A later
row can reuse the old key. Replaying the update against that key could then
change the later row. Keep the pipeline's state and target available for
inspection. To stop it explicitly in the CLI, use `stop <pipeline-id> --keep-state`.
If a reset of that stopped pipeline returns HTTP 409 with `TS0480043`, the
original stop remains in effect. Tapstate retains the source cursor and pending
batches so it can check the original write on restart.

A planned stop can also leave this interval open. The new document may be
visible in every target while the source position or a writer confirmation
is still pending. On restart, Tapstate checks that interval before checking
an edited match configuration. Resolve `TS0480043` first. If the next start
reports `TS0480050`, restore the previous match settings as described above.

Manual position changes also return HTTP 409 with `TS0480043` when a pending
key move needs the selected capture's progress. For a shared capture, this
includes pending moves in other pipelines that read it. You can still change
positions on independent captures by submitting them separately.

On restart, Tapstate checks the original execution's records. For every affected
source stream, the saved resume position and the durable progress of every
participating writer must cover the end of the recorded change interval in the
same capture epoch. The successor also needs execution ownership. Checking
which rows currently have the old and new keys cannot establish those facts.

If the original evidence is incomplete, use a new pipeline ID and a separate,
empty target table, collection, or database. The source must support a fresh
snapshot and retain its change log through catch-up. Start the new pipeline with
`read_mode: snapshot_and_cdc`. Wait for its initial load to land, then verify
that it has applied changes through a known source position. Reconcile row
counts, business keys and values at that position before moving downstream
reads to the new target. Check consumers that store MongoDB document IDs
because rebuilt documents can receive new IDs. Keep the original target and
pipeline state until reconciliation and cutover are complete.

### Recover after a Nest root deletion loses its acknowledgement

A coordinated Nest with an explicit unique destination key can replay an
ordinary MongoDB root deletion when the original writer recorded the
document's native ObjectId before issuing the delete. Recovery uses the
historical destination key and the original ObjectId in one conditional
delete. A document with another ObjectId can reuse the key without being
removed. The target must confirm the operation before the source checkpoint
passes it.

If Tapstate reports missing root deletion evidence (`TS0490041`) or a
target identity check failure for this deletion (`TS0060003`), keep the
original target, pipeline state, and checkpoint. Compare the target
with the source at the retained position before choosing whether to continue
or rebuild. An older tombstone can lack the historical keys, and a stop
before the original writer recorded the ObjectId can lack a target receipt.
The currently matching document cannot supply the missing original identity.
For data already left behind after an earlier checkpoint advanced, reconcile
the affected target separately.

## Periodic observation pressure

Regular observations of running Pipelines collect and write in bounded background
workers. There are four workers, up to 64 queued Pipeline jobs, and at most one
running request plus one latest pending request per Pipeline. Repeated pending
requests coalesce; capacity exhaustion rejects work instead of running it on the
convergence caller. These are observation requests, not data records.

At normal log levels, `Periodic observation backpressure` reports entry into
coalescing or rejection, and `Periodic observation backpressure cleared` reports
that the backlog drained. A publication failure is logged once while it remains
unavailable; the next successful publication logs recovery. The last stored
`observedAt` continues to age while no new observation can be published. A successful
HTTP read does not make those old facts fresh.

Lifecycle convergence uses a separate bounded queue with four workers and 64
queued Pipeline jobs. Each Pipeline keeps at most one running pass and one latest
pending pass. A slow start or stop therefore leaves other workers able to converge
and schedule observations for other Pipelines. Saturated admission rotates across
Pipelines on later ticks; rejected work is retried rather than executed by the
scheduler. Normal logs report `Lifecycle convergence backpressure` and its recovery.

Each pass still uses the original execution identity and fences. The final
observation, completion transition and cleanup retain their order within the same
Pipeline. Inspect actual state, desired intent and monitoring freshness separately;
queuing a lifecycle pass does not establish that its requested state was reached.

## Stored facts and wide Pipelines

Stored observation facts use the same per-instrument cardinality rules as metric
export. For table-scoped movement instruments the budget retains 1,000 named tables
per Pipeline; excess detail is combined into points marked
`otel.metric.overflow=true`. Counters and histogram counts, sums, and buckets add;
lag retains its worst value. Overflow is reduced detail, not missing work.

Only the stored `facts` projection is folded. The flat `metrics`, snapshot,
positions, initial-load information, state, failure and observation time keep
their original values. Those other fields can still grow, so the facts budget is
not a fixed upper bound on the complete BSON document. Fresh consumers continue
to use the same original measured frame; retained terminal facts read back from
storage already contain its folded projection.

## Pipeline log lifetimes

Pipeline log tails remain bounded, node-local, and in memory. Deleting and
recreating a Pipeline with the same ID starts a different lifetime: logs captured
by its predecessor, including delayed connector callbacks, are excluded from the
successor's tail. Pause and resume retain the current lifetime, and rebuilding
its physical state does not by itself discard its earlier valid log lines.
Older generations cannot crowd newer log lines out of the retained buffer.
A process restart still loses that node's in-memory log tail.
