# Current Preview Runtime Support

This matrix is pinned to Tapstate commit
`305d553281620e0aaf0e35b6fcf64591b8ee8f92`. The generated schema describes the
complete `tapstate/v1` grammar; this file describes the narrower runtime wired at
that commit. Update both this matrix and the repository upstream lock when the
baseline changes.

Offline validation and runtime execution are independent claims. All six
bundled examples pass offline validation, but none is runnable until MCP or
another trusted live source supplies the connector-specific `source.config`
members.

## Online authoring handoff

Use `source_draft` for new configured Sources and the offline CLI for a
complete local reference graph. Online creation validates and then applies the
same drafts and options. For an explicit run request, test and discover read
Sources before validating and start after apply succeeds.

### Check stored-Source support

The matrix below is a pinned runtime baseline. Stored-Source resolution is a
separate live request capability. Confirm that the exposed `artifact_validate`
and (for creation) `artifact_apply` schemas accept `resolveStored` before using
it. A stdio sidecar can advertise the field while connected to an older server.
`system_version` identifies the server release, but a candidate build may
report the same number as a published release. Use a verified deployment or
release identity if available. The published Tapstate v0.9.0 release does
not accept `resolveStored`.

When the required tools expose the option and the server is not known to
lack it, submit the actual Pipeline with `resolveStored: true` to read-only
`artifact_validate` first. Use its successful `valid: true` response before
applying that same request. The offline CLI cannot check references to
Sources that are only saved on the server.

- If validation reports an unknown Source or a missing read mode, stop before
  apply. Report the diagnostic and the affected ID. Correct only what the
  user authorized and validate again. Do not drop the option or reconstruct
  the Source to clear a business validation error.
- If a tool lacks the option, a verified release lacks it, or the endpoint
  explicitly rejects it as unsupported, use a complete batch only when the
  user already provided or authorized submitting those definitions. Leave
  `resolveStored` out. If the definitions exist only on the server, explain
  that this endpoint cannot reuse them through this flow.
- If the server returns a generic malformed-request error, keep the original
  diagnostic and check the request shape or deployment identity. That error
  alone does not identify an unsupported option. Never reveal, copy, or
  request saved credentials to rebuild a batch.

MCP availability is established by the tools exposed to the current agent
session. A local `tapstate validate` result, shell command, or file inspection
does not establish Server reachability. If a required MCP tool is exposed, call
it directly and preserve its transport or structured error; only a direct
transport failure justifies reporting that the Server is unreachable.

### Changing and removing applied resources

`artifact_get` reads one applied resource of any kind by id and returns its
canonical YAML with the `contentHash` of exactly those bytes. `artifact_delete`
removes one applied resource of any kind by id and requires both `id` and
`expectedContentHash`. It is write-scoped, so it appears only in a session
permitted to write. Each draft of an `artifact_apply` closure accepts an
optional `expectedContentHash`, and one stale precondition refuses the whole
closure before any resource in it is written.

`artifact_list` is not exposed on this face at this commit. An id must already
be known, or come from a face that does list.

Removal is permanent and leaves no tombstone. Two grounds refuse it, both judged
before anything is written, so a refusal leaves storage unchanged:
`artifact.in-use` when another resource still references the id, and
`artifact.pipeline-not-stopped` when the id is a pipeline whose actual or
desired state is running or about to be. A precondition that does not match the
stored version is `artifact.version-conflict`; an id that is not stored at all
is `artifact.not-found`.

Removing a pipeline reclaims dependent state in the same operation. What is and
is not reclaimed is a boundary rather than an implementation detail, because
everything that survives is shared with something else:

| On removing a pipeline | Current preview runtime |
|---|---|
| Its desired, state, and observation documents | Reclaimed in the same operation, so the converge side stops reconciling the id. |
| Its own consumer entry on a shared SRS mining chain | Detached. A departed consumer's cursor is otherwise folded into two independent minimums that pin the chain's durable frontier and its cdc write headroom for every other pipeline on that chain, raising no error. |
| The mining chain record itself | Never removed. Other pipelines may still be consuming it. |
| Nest state | Never removed. |
| Target tables and target database contents | Never removed. Removing a pipeline removes the declaration, not the data it already wrote. |

A reclaim that fails does not put the artifact back: the removal has been judged
and applied by then. Every reclaim step is attempted regardless, and the failures
are reported together as `artifact.reclaim-incomplete`, carrying `id`, `reason`
and the `residue` it did not clear. This is the one failure here that is not a
refusal: the resource is already gone, so repeating the removal can only answer
`artifact.not-found`. Report it; do not retry it.

Its `reason` decides the next step, and the two differ:

| `reason` | What happened | Next step |
|---|---|---|
| `step-failed` | The removal stands and the steps that succeeded stand; the named `residue` was not cleared. | Clear the named residue by hand. |
| `pipeline-live` | The pipeline was started again after the refusal was judged and before the reclaim ran, so nothing was reclaimed and all four records are named as residue. | Stop the pipeline first. Clearing by hand while its job still runs discards the fencing epoch, which is what keeps that job from colliding with a later pipeline applied under the same id. |

## Capability matrix

| Surface | Grammar and offline validation | Current preview runtime |
|---|---|---|
| Read Source | All source modes, literal/object/regex table selectors, and multiple tables are authorable. | Single and multiple table selections feed sync targets. Verify the selected streams against the discovered source catalog. |
| Target Source | A source may omit mode and tables when used only as a connection supplier. | Supported by inline sync; connector and config are used to open the sink. |
| Source references | Table, step, source-qualified table, and regex references validate. | Check final stream bindings after resolving table selection, step ids and source qualification. |
| Inline filter | CEL boolean expressions validate. | Explicit-key CDC checks old and new membership. DDL bypasses row predicates. |
| Inline map | Rename, drop, literal, and `=CEL` rules validate. | Explicit-key CDC uses proven old and new projections. Renames carry key provenance when the entire key survives. |
| Inline JavaScript | Script bodies validate structurally. | Runtime execution and static AST model inference are separate. Conditional, unknown, or repeated outputs prevent uniqueness proof, while top-level non-container scalar outputs remain usable as non-unique match fields. |
| Inline union | Multi-input list wiring validates. | Supported as a single-lane passthrough fan-in. |
| Inline nest | Alias wiring and recursive array, object, and pathless flat children validate. | Supported. Flat accepts one-to-one and many-to-one; a live one-to-many match stops with `TS0490014`. Known model collisions are refused before start and actual-row collisions stop with `TS0490005`. |
| Inline join | Alias wiring, engine, and SQL validate. | The server compiles supported joins against discovered inputs. Check the compiled output identity before using it for matching. |
| Transform `use` | Reusable transform definitions and use sites validate. | Check the resolved definition and field provenance at each use site. |
| Inline `serve.sync` | Sync elements, modes, DDL, `on_full_load`, `execution`, rename, match fields, and `create_match_index` validate (`serve.sync` has no `options` member). | Supports fan-out. Proven unique keys split key changes into delete+upsert; non-unique scalar keys upsert by `after`; optional `create_match_index: true` creates a matching index during target preparation. See the matching section below. |
| Serve `use` | Reusable serve definitions and use sites validate. | Verify the resolved sync elements and table names for each use site. |
| `serve.query` | REST, GraphQL, and MCP query declarations validate. | Not executed by the DAG builder. |
| `serve.push` | Push source, topic, format, and options validate. | Not executed by the DAG builder. |
| Inline or reusable view | View wiring, tiered storage, and schema policy validate. | Verify the resolved view target and store on the connected server before claiming availability. |

The published 0.10.1 Linux CLI and the pinned source commit above both report
0.10.1 and validate all six bundled examples, including `match_fields`,
`match_fields_by_table`, and `create_match_index`. Older releases such as 0.9.0
report `TS0010002` for explicit match fields and `create_match_index`. Preserve
the requested selection and validate with a compatible build before applying.
Check server support independently.

## Matching and recovery

A change to a key value during CDC differs from changing which columns identify
a row. For a proven unique explicit match key, a key change splits into a delete
of the old key followed by an upsert of the new key through standard connector
writes (no in-place key update; target documents receive a new `_id` when
recreated). Target physical unique indexes covering the exact match fields are
verified before startup for proven unique keys. When the connector supports
transactions, the delete and upsert run inside one transaction; otherwise a
failed move attempts to restore the deleted source row if neither key is
present. Stop for missing old values, an ambiguous or missing source row, a
conflicting destination key, unconfirmed writes, or a target unique-index
conflict. Inspect the source images, target constraints, and affected documents
before retrying.

Non-unique top-level scalar match fields do not require a target unique index or
cross-lane key-move coordination. Inserts and updates execute as plain upserts
keyed strictly on the `after` image and never modify or delete old-key rows.
Deletes match by `before` and stop if a selected match field is missing or null.
Switching to or from non-unique match fields on a previously started pipeline
with retained state refuses with `TS0480050` and requires full replacement or a
separate target.

Nest can combine several changes into one document. Compare the new output
with the last emitted key per root and destination. A delete needs that saved
key even when no new document exists. Keep this history with its source
positions across restart and writer handover. If the output last sent was
100 and Nest combines changes to 101 and 102, the move must locate 100.
The current root already contains 102. A missing history field gives no
evidence that the destination was empty. Check runtime support for the
specific transition before relying on it.

For a previously started task, including first use, replacement or removal
of an explicit key, follow these checks before retaining a cursor.

1. Stop and settle the old execution. Drain pending writes, fence old writers
   and exclude competing writes. Preserve checkpoints, history, target records
   and unresolved move intervals.
2. Require a verified common cutoff across source logs, state and targets on
   every affected table. Check source retention and resumability, the old and
   new keys, and all relevant unique constraints. Initialize missing Nest
   history only from verified output at that cutoff. An interrupted scan
   requires revalidation before activation of the entire set.
3. Publish the new selection and start with the saved state. The pinned
   build checks MySQL inputs and the Atlas connector's target records
   together, including mixed private and shared capture. Each private reader must
   report a heartbeat or change with a position. Verify that every target
   catches up with updates and deletes from the stopped interval.

If startup refuses the change, keep the state and inspect the reported code.

- `TS0350014` names a private reader that timed out before the switch.
  The previous selection and positions remain in effect. Check connectivity
  and log coverage. Retry when the source is active, or restore the previous
  settings to continue under the original keys.
- `TS0480050` identifies a target whose selection could not be verified.
  Check its final table name, any table override, upstream field mappings
  and the document for each stable identity. Repair the mismatch at the
  saved position or restore the original configuration before restarting.
- `TS0480043` means a previous key change still needs reconciliation.
  Resolve it before changing the selection or moving a source position.

After a lost acknowledgement, the write may already have committed and the
old key may have been reused. Keep the protected interval. Resume only when
durable writer progress, old-writer exclusion and the source resume position
prove that replay cannot repeat the key change against another document. Finding
the new key may identify an unrelated document. An absent old key may mean that
the old document was already deleted or moved, or that it was never found.
Reconcile the original document identity, source range and confirmed writes
together. Clearing state cannot resolve an uncertain write.

Clearing state on a pipeline that has used explicit `match_fields` or
`match_fields_by_table` enforces full replacement before restart: `read_mode`
cannot be `cdc_only`, and every `serve.sync` target must set
`on_full_load: clear`; otherwise startup refuses with `TS0480050`. That
requirement persists across repeated state resets even if explicit match fields
are removed before restarting, until every sync target completes full
replacement.

If continuation cannot be established, use a separate Pipeline and an empty,
independent target. Run a full load, catch up with CDC, compare the data and
switch consumers only after verification. Keep the original target and
intervals for reconciliation. Reusing an append target can leave old rows or
duplicates. Rebuilt documents can receive different `_id` values.

## Settings and options

The current assembly uses only part of the accepted surface:

| Field group | Runtime status |
|---|---|
| `settings.read_mode` | Used to choose snapshot, tail, or both. |
| `settings.start_from` | Used for a shared incremental tail. Runtime accepts exactly `earliest`, `latest`, or an ISO-8601 instant. Other strings pass offline shape checks but fail when the run is assembled. |
| Omitted `settings.start_from` | The current assembly uses `earliest`, while the generated schema documents `latest` as the grammar default. Set it explicitly when cursor position matters. |
| `settings.error_policy`, `batch_size`, `parallelism`, `schedule` | Accepted and mode-checked where applicable, but ignored by the current execution path. |
| `source.srs.key`, `retention`, `enabled` | Used by capture and replay-store assembly. |
| `source.srs.schema_evolution`, `queryable` | Accepted but ignored by the current execution path. |
| `source.options`, table `filter`, `pk`, and table `options` | Accepted but ignored by the current capture translation. Only the selected table name is carried. |
| Transform `options` and `experimental` | Accepted but ignored by the current stateless transform binding. |
| `serve.sync.source`, `write_mode`, `ddl`, `on_full_load`, `execution` | Used by sink assembly (`serve.sync` has no `options` member in `tapstate/v1`). |
| `serve.sync.rename`, `match_fields`, `match_fields_by_table`, `create_match_index` | Apply the exact final-table override, then the default, then the inferred key. Proven unique keys split key changes into delete+upsert; non-unique scalar keys upsert by `after`. Optional `create_match_index: true` creates a unique or non-unique index on the effective write key during target preparation (skipped with a warning when the connector lacks index creation). |
| View storage/schema and serve query/push options | Accepted but no runtime surface consumes them. |

Do not convert an ignored field into a run claim. Preserve it as authored intent
and state that the pinned preview does not enforce it.

## CEL runtime gaps

Offline CEL compiles against `op`, `ts`, `src`, `before`, `after`, and `schema`.
Nested row fields are dynamic, so some overload mistakes surface only at
evaluation.

- Keep preview-safe examples string-only. Numeric values from row maps can fail
  CEL numeric overload dispatch even when the expression passed offline checks.
- `now()` is declared by the compiler and therefore validates, but the current
  runtime registers no implementation. Evaluating it fails with a coded
  expression error.
- A missing dynamic field or incompatible runtime type can still fail during
  evaluation. Offline validation cannot infer a connector's row schema.

These limitations do not change map syntax: every computed map rule must still
start with `=`. Without that marker, the authored string is a literal.
