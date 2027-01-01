---
status: engineering-draft
publication: handoff
target: https://tapstate.dev/docs
---

# Expanding an array into rows

An `unwind` transform turns one parent row into one row per array element. Each
output keeps the parent's fields and replaces the array field with one element.
Updates add and remove corresponding target rows; deleting the parent removes
all the rows it produced. The target must use `write_mode: upsert`.

```yaml
transforms:
  - id: lines
    from: [orders]
    type: unwind
    path: items
    element_key: sku
    include_array_index: item_no
    element_type: json
```

Given `{id: 10, items: [{sku: "a"}, {sku: "b"}]}`, this produces:

```json
{"id": 10, "items": {"sku": "a"}, "sku": "a", "item_no": 0}
{"id": 10, "items": {"sku": "b"}, "sku": "b", "item_no": 1}
```

`element_key: sku` copies the element's `sku` into a **top-level column named
`sku`**. The target key is the parent's key plus that column: `(id, sku)` here.
If both locator options are present, `element_key` supplies identity and
`include_array_index` only records order. To expand scalar elements, omit
`element_key` and use `include_array_index`; the key becomes `(id, item_no)`.
At least one locator is required. Generated column names must differ from parent
column names, the array path, and each other. Assembly refuses a known collision with
`TS0010027` before the job runs. If an extra field absent from
the discovered model appears in a row, the same check stops expansion before that
row can overwrite it. Choose another generated name or rename the parent field in
an earlier `map`.

| Option | Meaning |
|---|---|
| `path` | Required array field name. Expands one level; dotted paths, wildcards and recursive expansion are not supported. |
| `element_key` | Identity field inside each element. Also creates a top-level column of the same name. |
| `include_array_index` | Adds a zero-based ordinal column. Supplies element identity when `element_key` is absent. |
| `preserve_null_and_empty_arrays` | Defaults to `false`: null, missing and empty arrays produce no rows. `true` retains one row with the expanded field and locator columns set to null. |
| `source_id_field` | Optional top-level name for a preserved parent identity when the target requires an independent generated identity. Defaults to `_unwind_source_id`. It adds no field when automatic separation is unnecessary. |
| `element_type` | Optional declared type of the expanded column, such as `json` for objects. Without it the type is unresolved and the connector infers it. It does not convert values. |

A non-array value is treated as one element. This includes a string containing
JSON text: decode text into an array before expansion. Output order is not
guaranteed; use the ordinal column when order matters. A second unwind inherits
the first expansion's key and adds its own locator.

## Target identity checks

The logical key of an expanded row combines the parent key and the element
locator. Some targets also enforce an independent identity constraint. For example,
MongoDB requires `_id` alone to be unique, even when a unique compound index exists
on `(_id, item_no)`. Copying the same parent `_id` into two expanded documents then
fails with a duplicate-key error. MongoDB's native `$unwind` preserves `_id`; it does
not resolve that target constraint.

Tapstate checks each destination separately before preview and START. Automatic
separation applies only when all of the following hold:

- An unwind expanded the row key, and the target's mandatory identity is inherited
  from the repeated parent key.
- The target can generate an independent identity when that field is omitted.
- The original identity can be preserved without overwriting an existing field.
- The complete expanded logical key can reliably match updates, deletes and
  replayed events, backed by a full unique index.
- Other target unique constraints remain compatible with every expanded row.

For an eligible MongoDB target, a logical row such as
`{"_id":"order-1","items":"a","item_no":0}` is written as
`{"_unwind_source_id":"order-1","items":"a","item_no":0}`. MongoDB generates a
new `_id`. Matching uses `(_unwind_source_id, item_no)`, so replay updates the same
row instead of creating another one. The original value and type are preserved,
including BSON ObjectId values. The same projection applies to before images,
after images, deletes and the target model.

This decision is based on constraints, not just a database name. An ordinary
composite-key target keeps its fields unchanged. An existing PostgreSQL or MySQL
table with an independently generated identity can also qualify, provided its
schema already contains the preserved field and a non-null, complete unique
matching key. Automatic relational mapping currently requires signed 64-bit
integer source keys and ordinary writable signed BIGINT target columns for every
matching component. Every before/after key value is also checked at write time:
strings, floating-point values, decimals, nulls and values outside the signed
64-bit range are rejected before any row in that batch reaches the connector.
Sampled integer metadata therefore cannot silently authorize later CDC type drift.
Other representations, including string-to-number coercion, decimal rounding and
unknown widths, are refused until lossless equality can be established. Tapstate does not add missing columns to an existing relational
table, remove business constraints, or rename unrelated unique fields to make a
write succeed. For relational targets, partial, expression, prefix or
non-simple-collation unique indexes do not establish the required guarantee and
block automatic separation.
MySQL character-collated unique keys are conservatively refused, including binary
collations with unproven padding semantics. PostgreSQL nondeterministic collations
are refused. A compatible
composite primary key does not exempt conflicting secondary business indexes.
Existing targets whose connectors cannot expose exact constraint metadata are
refused until that metadata can be verified.

For MongoDB, index inspection uses the connector's existing index-query capability,
which reads `listIndexes`. Matching unique or primary indexes are accepted using
the portable PDK index declaration. MongoDB-specific options such as sparse,
partial filters and collation are not represented by that declaration and are not
validated by this check. The destination owner must ensure those options are
suitable for the rows and key comparisons used by the pipeline. This check does
not require `$indexStats` or the `indexStats` privilege.

If index querying is unavailable, fails or returns malformed metadata, START is
blocked with `TS0060003`. A required logical index
may be prepared for a new or empty collection, or when the existing full-load
policy explicitly clears the collection. Preparation is followed by another
index query before writes begin. A populated collection without the matching
index requires an explicit migration or a new destination.

MongoDB automatic matching accepts canonical scalar keys: strings, booleans,
signed 64-bit integers, ObjectIds, binary values with preserved subtype, and dates
with millisecond precision. Arrays, objects, null or missing key components,
floating-point/decimal values and sub-millisecond dates are refused. This applies
to every component of every before and after key; `preserve_null_and_empty_arrays`
cannot produce a null locator for an automatically separated target. Use a stable
scalar element key or an ordinal locator for these targets. Integer input is
normalized by source capture; manually generated keys must use that canonical
representation. ObjectId and its hexadecimal string share a logical source key;
they are not independent element identifiers. A CDC update that changes only a
key's BSON representation (for example ObjectId to the same hexadecimal string)
is refused before writing, because its previous native predicate would not remain
replayable. Keep each logical key's representation stable.

Before any connector write in a batch, Tapstate also reads the target records that
its before/after keys could match and checks their actual BSON key types. A full
unique index alone does not rule out MongoDB multikey matching: scalar `"a"` can
match an existing `["a"]`. Such a row blocks the batch before an update or delete
can affect it. The checks use bounded groups of complete key predicates through
the connector's read-only aggregate command; the target must permit these reads.
Unavailable or incomplete checks fail closed. Only matching records are examined;
this is not a complete audit of existing data. Keep the target key/index contract
stable while the pipeline runs and explicitly migrate incompatible existing data.

### Configuration and preview

The Wizard's unwind advanced options expose **Source identity field**, initialized
to the effective upstream name or `_unwind_source_id`. Restore default explicitly
sets `_unwind_source_id`, overriding an inherited custom name. For example:

```yaml
- id: lines
  from: [orders]
  type: unwind
  path: items
  include_array_index: item_no
  source_id_field: original_order_id
```

Use a nonblank top-level name without dots, a leading `$`, or a NUL character.
A collision with a source field is shown beside the setting and blocks START;
a collision detected only in a runtime row also fails before overwriting data.
With successive unwinds, an omitted setting inherits the upstream choice; an explicit setting overrides
it for downstream targets. The full matching key includes every locator.
Different source streams may keep different settings when they reach independent
targets, or when their target needs no automatic separation. If branches reaching
one target actually require automatic separation, the chosen name and complete
matching key must agree; otherwise the target panel reports **Action required**.
START identifies each contributing source stream in its diagnostics, including
multiple streams routed through the same sync element. A conflicting mapping
blocks the start before desired state or an audit operation is written.
Resolve that target's conflicting settings or send the streams to separate targets.
An unused difference never adds fields or blocks an ordinary compatible target.

The target panel reports **No change needed**, **Automatic**, or **Action required**
for each destination. An automatic result shows the original and preserved field,
the complete matching key, and which physical field is generated on write. The
**Logical operator result** preview retains the original logical fields; **Target
write result** shows the projected fields. A generated physical identity is
annotated as generated on write and is not fabricated in preview.

Changing the candidate invalidates the previous check. START performs fresh checks
against the saved configuration and current target metadata. Automatic handling
requires no confirmation dialog or additional mapping step. Do not change
`source_id_field` for a populated destination as a hot migration: existing rows are
not rewritten, and an incompatible existing matching index blocks the new mapping.
Use a new destination or explicitly migrate and validate existing data first.

## Changes and deletion

Snapshot rows and inserts expand the current row. Deletes expand the previous row
into deletes. Updates compare expanded **write keys** from both images, delete
keys that disappeared, and write current rows. This handles a parent key change
or removal of an element from the middle of an indexed array.

The source must provide a complete previous image for updates and deletes. The
runtime requires every parent key column and at least one other column. A missing,
empty or key-only previous image stops with
`TS0450007`. For MySQL CDC, configure full
binlog row images. For MongoDB CDC, enable source collection pre-images.

For a connector that declares a boolean `preImage` node option, an explicit
Pipeline value takes precedence on an independent read. An omitted value uses
the Source's saved PreImage default. Other node options remain local to each Pipeline.

A new shared CDC reader (including an Aggregate input) uses the Source log for
the selected tables. Repeating the saved boolean PreImage setting shares that
log. Each reader retains its own position. If the shared configuration cannot
honor a node setting, startup stops with `TS0480046`. Align the settings with
the Source or use `srs: false` where independent reads are supported. An
independent reader does not create a shared log.

Readers already bound to a separate log keep their chain and checkpoint across
restarts. Only an explicit state clear makes a reader select a new subscription.
Plan a full reload and check the target policy before clearing state.

If the process stops while a reader waits for a replacement log, the next
process may be unable to tell whether the reader joined during this start.
It keeps the subscription and any checkpoint, even if the retry fails or
the reader stops without clearing state. Resume the same reader to advance
its position. If retiring it, disable its replicas first, then explicitly clear
the reader state. Clearing discards progress and can require a full reload.

For each table, ordinary trimming follows the lowest confirmed position
among attached readers. Reading ahead does not advance that position.
A stopped reader, snapshot or replica can hold back trimming. Time-based
expiry is separate and can remove older events even if a reader still needs
them. A retained position does not guarantee that its events remain available.

Registering a new connector version leaves the running log on its original
artifact. A new reader requesting a different version stops with
`TS0480046`. A retained log created without PreImage also rejects new
readers that require it. Clearing a reader alone cannot upgrade the Source log.

To replace a log, have the deployment administrator coordinate a maintenance
window. This requires a full reload. Check the destination clear, append or
fail policy and arrange target cleanup or a new destination before proceeding.

**Before the first connector handoff or state clear**, record each replica
while its reader still uses it. Read `GET /api/pipelines/{pipeline}/status`
and find the matching
`CAPTURE` entry in `connectorVersions`. Use its `captureId` in
`GET /api/sources/{source}/srs/replicas/{table}?capture={capture}`. Save the
Source, table, capture ID and returned `keyVersion` together. Repeat for the
successor after the handoff. A handoff can make the predecessor return 404
even before you clear reader state. The successor's version cannot establish
the predecessor's version.

1. Stop all affected readers, including readers whose startup failed.
   Keep their definitions, Source settings and reader state until you
   have recorded the capture IDs and disabled the replicas. Pausing a
   reader does not release its replica.
2. Disable all enabled table replicas on the affected Sources. Aggregate,
   Join and Nest can enable their input replicas automatically. Stopping
   or clearing a reader leaves the replica enabled. If disabling sharing
   returns `TS0220008`, check the tables in the error. Refresh each readable
   replica with the GET above. Send a `PUT` to each replica URL with `enabled`
   set to `false` and `expectedKeyVersion` set to that replica's returned
   `keyVersion`. Omit `rowKey`.

   If discovery no longer lists a renamed table, use the original table
   name, capture ID and version only for a historical replica on a
   separate capture. The saved
   Pipeline input must still name that table and the Source must select it.
   A wildcard alone cannot establish ownership. Disabling the old replica
   leaves the renamed table untouched.

   On the current Source capture, disable the replica before renaming
   the table. Once discovery loses the old name, even a request with the
   correct ID and version returns HTTP 404. The replica stays enabled and
   prevents Source shutdown (TS0220008). Stop here, preserve the existing
   state and contact support to confirm a recovery plan. Do not clear state
   or force the Source to shut down.

   If a rebuild or key change is pending for a stopped historical replica,
   use the latest settings version from GET. Manual disable can proceed when
   the stored replica is READY, exactly one version behind and has no pending
   write. All associated readers must be stopped with no start pending.
   Disabling preserves the rows and progress. It does not apply the pending
   change while the replica is disabled.

   Use the original capture ID for each retained Pipeline replica. An
   earlier connector upgrade can leave both the old and the versioned
   replica enabled. Disable the versioned replica while the original
   published connector binding is still available, then retire the old
   replica using its recorded pair. If the old replica already returns 404
   and its ID or version was never recorded, stop the upgrade. The public API
   cannot recover that pair. Stopping the reader does not restore access.
   A successor can establish ownership of the original replica only if
   the same Pipeline generation and input retain evidence of membership
   on the original log. Starting on a separate versioned log and later
   upgrading it does not establish that ownership.

   **Retire replicas before another connector handoff.** For an earlier
   handoff from A to B, keep the readers stopped and the B binding intact.
   Use a release that supports historical replica disable. Older releases
   can return 404 even while B is still bound. Disable B first, then A
   using its saved capture ID and key version. Verify that sharing can
   be turned off before proceeding.

   If a second handoff to C has already removed B's binding, a detached
   membership can lack the original table and Source identity. C's binding
   cannot prove which base chain B used. Without that proof, disabling B
   returns 404 even with its saved ID and version, and the enabled replica
   blocks Source shutdown with `TS0220008`. The sequence above cannot
   recover a missing binding. Do not clear state to try to restore it.

   **Disable before clearing state.** A clear can remove the only
   proof that a versioned replica belongs to this Source. A saved capture ID
   and key version cannot replace that proof.

   After a clear the replica may no longer appear in GET. The same disable
   request can still succeed if the original input definition, Source, chain
   and table prove ownership of the stored replica. Missing proof or a stale
   version blocks the operation. Do not guess an ID or edit stored metadata.
   Retire every affected replica before changing definitions.
3. Disable sharing on every Source owning the old log and verify that the
   log has stopped. Other owners can keep the old log running.
4. Apply a fresh `srs.key` and re-enable sharing with the intended connector.
   If PreImage is required, save `preImage: true` on the Source. Update
   any conflicting Pipeline settings.
5. Clear any remaining reader state prepared against the old configuration.
   Start the readers and verify the full load, updates and deletes. The old
   log's retained records are not deleted by this procedure.

A full document without the optional array field is allowed when it has another
non-key field. A document consisting only of its key cannot be distinguished from
a partial image and is refused.

Duplicate element keys still emit all rows. The log reports
`TS0450008` at WARNING severity, and the target may keep
only the last row for that key. The warning is not an `error_count` increment.
Choose element keys unique within each parent.

A declaration with neither locator fails validation with
`TS0010024`. An append target fails validation with
`TS0010025`: appending a delete would add a row instead of
removing the old one. One-time expansion into an append target is also unsupported.

A `map` before or after `unwind` can rename parent key columns; their identity follows
those renames into the target key. A following `map` can also rename the element key
column. Projection applies to both previous and current images, including deletes.
Keep the parent and element key values available: dropping or replacing them does
not preserve row identity.

Run the [MySQL to MongoDB walkthrough](../tutorials/expanding-order-items/) to see snapshot expansion and parent deletion.
