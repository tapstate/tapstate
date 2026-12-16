# Pipeline Semantics

Use the vendored schema for exact YAML shapes. Use this reference for dataflow
and execution meaning, then consult `runtime-support.md` before making a run
claim.

## Contents

- Read settings
- Wiring forms
- Reusable `use`
- Transform bodies
- CEL envelope
- Serve
- View

## Read settings

Pipeline `settings` apply to the task, not to a source:

| Field | Semantic contract |
|---|---|
| `error_policy` | Requested record-error behavior: `fail`, `skip`, or `dead_letter`. |
| `batch_size` | Requested records per batch. |
| `parallelism` | Requested parallel workers. |
| `schedule` | Cron-style schedule, legal only for a bounded read. |
| `read_mode` | `snapshot_and_cdc`, `cdc_only`, or `snapshot_only`; meaningful for CDC sources. |
| `start_from` | Cursor for an incremental tail: `earliest`, `latest`, or an ISO-8601 instant. |

`read_mode` defaults in the grammar to `snapshot_and_cdc`. `snapshot_only` is
invalid for a pure stream. `schedule` requires a bounded read. `start_from`
requires an incremental tail and therefore cannot accompany a bounded-only
read. Runtime defaults and restrictions may be narrower than these grammar
rules.

## Wiring forms

Streaming transforms (`filter`, `map`, `js`, and `union`) use scalar or list
`from` wiring. The normalized meaning is always a non-empty list:

```yaml
from: orders
```

```yaml
from: [orders, returns]
```

`nest` and `join` require an explicit alias map. Body fields refer to aliases,
not directly to workspace resources:

```yaml
from:
  customer: customers
  order: orders
```

The table names in these Pipeline `from` clauses are the Pipeline's selection
for this synchronization. Keep the Source reusable by omitting `source.tables`
unless the user explicitly requires a Source-level allowlist; a Source-level
allowlist constrains every Pipeline that references that Source.

For streaming steps after the first, omitted `from` means the preceding step.
An omitted `from` on an inline view or serve block also means the preceding
transform, or the view for a serve block that follows one. Prefer explicit
wiring when editing or when a future reorder could change the natural source.

## Reusable `use`

A reusable definition separates logic from wiring:

```yaml
version: tapstate/v1
kind: transform
id: public_rows
type: filter
expr: "op != 'd'"
```

```yaml
transforms:
  - id: current_rows
    use: public_rows
    from: orders
```

The same rule applies to view and serve definitions: definitions never carry
`from`; Pipeline use sites always do. Scalar entries are sugar for a use
reference with natural-order wiring, but the first transform must provide an
explicit upstream.

## Transform bodies

### Filter

`filter.expr` is a CEL boolean predicate over the event envelope. Row events
whose result is false are dropped on the ordinary path. For explicit target
matching, evaluate membership on each side of the change as described below. Non-row DDL events bypass the filter so a
predicate cannot silently swallow schema evolution.

### Map

`map.fields` is an ordered mapping of output names to field rules:

| Authored value | Meaning |
|---|---|
| `$field` | Rename `field` to the output name and consume the old name. |
| `false` | Drop the same-named field. |
| `=expression` | Compute the output with CEL. The leading `=` is mandatory for a computed map rule. |
| Any other YAML value | Add or replace the output with that literal value. |

Rules run in declaration order. Declared outputs come first, followed by
unlisted input fields in input order. An output wins over a pass-through field
with the same name. A rename consumes its source name. A rename whose source is
missing produces nothing and does not suppress an unrelated same-named input.
Map normally projects the `after` image. Proven-unique explicit matching also
needs the previous projected values for deletes and key changes; non-unique
matching needs previous projected values for deletes. Keep the input columns
needed to reconstruct them. DDL does not carry row values.

### JavaScript

`js.script` is the GraalVM escape hatch and sees all events, including DDL. The
script declares `process(record, ctx)` and may declare `filter(record)`.
`record` has the same `op`, `ts`, `src`, `before`, `after`, and `schema` fields as
the envelope. `ctx.emit(record)` fans out in call order and `ctx.log(message)`
logs; there is no state or lookup surface. Emitted records are followed by the
non-null return value. Return null with no emissions to drop the event. Use JavaScript
only when filter and map cannot express the change.

### Union

`union` explicitly merges multiple upstream streams. It has no body fields; its
multi-item list `from` defines the fan-in.

### Nest

`nest` materializes related streams into documents. Its alias-map `from` names
the available streams. `root.from` selects the parent alias; `root.key` defines
the identity used to assemble parent state. Select the destination identity on
the sync element after all transforms. Each `embed`:

- selects a child alias with `from`;
- maps child fields to parent fields through `on`;
- chooses `array`, `object`, or `flat` with `as`;
- writes array/object at `path`; flat must omit both `path` and `arrayKey` and merges one row into the parent;
- identifies each child row by `key` using the preprocessed child field names;
- uses the effective child key to locate array elements when `arrayKey` is
  absent. Leave it absent on new arrays. Preserve and recheck an existing
  explicit `arrayKey` independently, even when editing `key`;
- may set `ignoreUpdates` and `trackKeyChanges`;
- may recursively contain more `embed` entries.

Flat supports one-to-one children and many-to-one shared referenced rows. Several flat siblings may
merge into one parent when their output fields are disjoint. A second live row under one parent is a
one-to-many relationship and stops with `TS0490014`; use `array` for that shape.
Fields may not overlap the parent, another flat child, or an object/array path. Discovered models catch
known conflicts before start and actual rows catch dynamic or model-less conflicts at runtime with
`TS0490005`. Rename or drop fields in an upstream map, retaining any join/key fields until
after Nest has used them.

`primary_key`, `order: main_first|sub_first`, capacity settings, and key-tracking switches provide
additional stateful materialization controls.

### Join

`join` materializes a flat wide table. Its alias-map keys become SQL relation
names. `engine` selects the query engine and `sql` defines the result.

## CEL envelope

Envelope-rooted filter, computed map, and push-format expressions bind:

| Binding | Type and meaning |
|---|---|
| `op` | String operation symbol: `i`, `u`, `d`, `r`, or `ddl`. |
| `ts` | Integer event timestamp. |
| `src` | String source stream name. |
| `before` | String-keyed dynamic map; empty when absent. |
| `after` | String-keyed dynamic map; empty when absent. |
| `schema` | String-keyed dynamic map; empty when absent. |

The compile environment includes the CEL standard library, standard macros
such as `has`, `exists`, `all`, `map`, and `filter`, plus declared `now()`.
Offline field types remain dynamic, so validation catches unknown envelope names
and syntax but cannot prove every field access or overload will evaluate.
`tables[].filter` is different: it is bound to discovered source columns and is
deferred rather than compiled offline.

## Serve

An inline Pipeline serve block or reusable `serve` body can declare three
surfaces:

- `sync`: table-model writes. `source` names a target connection supplier;
  `write_mode` is `upsert` or `append`; `ddl` is `apply`, `ignore`, or `fail`.
  Rename precedence is explicit `rename.map`, otherwise case conversion, then
  literal prefix and suffix. A sync `id` is required when a query backend names
  it.
- `query`: pull endpoints of type `rest`, `graphql`, or `mcp`. With no backend,
  the query is parallel egress from a view store; `backend` names a sync element
  when the sink serves the API.
- `push`: event-stream egress. `source` names a target connection supplier;
  `topic` selects the destination. `format` is either a whole-payload CEL value
  or an ordered field-rule map. Do not add a connector `type` field.

### Destination match fields

Use explicit keys (`match_fields` and `match_fields_by_table`) and optional
`create_match_index: true` only on a sync element whose effective write mode is
`upsert` (rejected on `write_mode: append`). Select final, top-level output
fields after all transformations. Resolve each destination independently.

1. Apply the table rename. Use an exact final name in `match_fields_by_table`.
   An unknown override is an error. Check the entire mapping after renaming.
2. Use `match_fields` for every remaining table. Test the default only where
   it applies. A fully overridden table can lack a default field.
3. With neither selection, keep that table's inferred key. To restore inference,
   remove the applicable setting. Empty lists and empty override maps are invalid.

Use an ordered list even for one field. Reject blanks, duplicates, absent fields,
and container fields (`json`, `map`, `array`). Any top-level non-container scalar
output field is accepted. For example, after mapping `external_id` to `order_no`,
a unique pair `(tenant_id, external_id)` becomes `match_fields: [tenant_id, order_no]`.
When every field is required, non-null, integer or string, and the ordered tuple
matches a proven unique candidate identity across a distinct physical target
table (backed by a compatible destination unique constraint; an ordinary index
cannot establish uniqueness), updates that change the key split into a delete of
the old key followed by an upsert of the new key through standard connector
writes (original target `_id` values are not preserved across key changes).
Non-unique scalar selections (including partial or reordered keys, nullable or
conditional fields, non-integer/non-string scalars, unproven JavaScript outputs,
or shared multi-stream tables) are accepted and execute as plain upserts keyed
strictly on the `after` image without modifying or deleting previous-key rows.
Deletes match by the `before` image and stop if any selected match field is
missing or null.

Set optional `create_match_index: true` (default `false`; valid only in `upsert`
mode) to request index creation on the effective target write key during target
preparation. Proven unique keys create a unique index; non-unique match fields
create a non-unique index. Connectors without index-creation support log a
warning and skip index creation without failing pipeline start.

The editor analyzes JavaScript syntax (AST) without executing a script. Check
every reachable return and each `ctx.emit` at the point of emission. A field may
be conditional or have an unknown type, and multiple emissions may repeat an
otherwise unique source key. Unproven or non-unique top-level scalar fields may
still be chosen as non-unique match fields (plain upsert by `after`), while
absent and container fields remain rejected. A sample cannot establish
uniqueness.

For Filter, compare visibility before and after the change. An entering row
upserts, a leaving row deletes by the old key, and a row outside both times
produces no write. For a row visible both times with a proven unique match key,
project both images through Map and compare the ordered output keys: a changed
value deletes the old key and upserts the new key. For non-unique match fields,
updates upsert strictly by the `after` image. A source delete uses the old
projected key. See `runtime-support.md` for missing images, Nest history, and
recovery.

## View

A view is a materialized, queryable output. Inline views add `from`; reusable
view definitions omit it. `primary_key` identifies records. `storage` can
declare hot memory (`ttl`), warm database (`collection`, `indexes`), and cold
lake (`partition_by`) tiers. `schema.enforce` requests strict enforcement and
`schema.evolution` declares the evolution policy.
