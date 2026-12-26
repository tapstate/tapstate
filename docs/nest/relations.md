---
status: engineering-draft
publication: handoff
target: https://tapstate.dev/docs/nest/relations
---

# Matching rows in a Nest

An account can collect transactions by account ID and cards by a separate card
group. Two accounts can share that group. A case can embed a patient who has
visits and payments of their own. Both patterns use the same three decisions.

| Question | Setting | Example |
|---|---|---|
| Which row changed? | `key` identifies one row in the input stream. The root key identifies one assembled document. | `key: [card_id]` distinguishes two cards in the same group. |
| Where does it belong? | `on` maps child fields on the left to direct parent fields on the right. | `on: { account_key: account_key }` includes a card under every account in that group. |
| What should the parent contain? | `as` selects the shape. `path` names the field for an object or array. | `as: array` and `path: cards` put all matching cards in `cards`. |

## Try the examples

The [workspace](examples/) has two complete pipelines and two connections.
Check the files offline from the repository root with the matching CLI version.

```sh
tapstate validate -w docs/nest/examples
```

Expect four valid resources. This checks syntax, wiring and bundled connector
rules. It cannot check the rows or discover a numeric type for a sum.

To try the changes on disposable data, use a fresh MySQL database named
`relations` with full row images and CDC enabled. Load [seed.sql](examples/seed.sql)
once. Use an empty MongoDB database named `relation_documents`. Copy the
workspace, adapt the [reader](examples/source/relations.tap.yml) and
[writer](examples/source/documents.tap.yml) addresses as seen from the server,
and supply `RELATIONS_PASSWORD` through the CLI environment. Use a MySQL
account with snapshot and change capture access. Keep secrets out of the files.

Follow the [online quickstart](../quickstart-online.md#6-save-a-context-sign-in-and-run)
to connect, sign in and register both connectors. From the copied workspace,
run `apply source/relations.tap.yml`, then `discover-schema relations` and check that the
primary keys and the numeric `payments.amount` were discovered. Apply the whole
workspace, review the results of `start customer_documents --checks-only`
and `start case_documents --checks-only`, then run `start customer_documents`
and `start case_documents`. Wait for the initial loads and CDC to catch up before
comparing the documents. Check each change separately. In `mongosh`
connected to the example target database, run the following before and
after the updates.

```js
db.customers.findOne({customer_id: "U1"})
db.cases.find({}, {_id: 0}).sort({case_no: 1, hospital_code: 1})
```

### Accounts with different sibling fields

In [customer_documents](examples/pipeline/customer_documents.tap.yml), customer
`U1` has two accounts. Each account owns its own transactions. Both accounts
have `account_key = 10001`, so both see card `K1`. Card `K2` has no matching
account yet. Change just one parent field.

```sql
UPDATE accounts SET account_key = 10002 WHERE account_id = 'A001';
```

Find the document by `customer_id` and the entries in `accounts` by `account_id`.
Compare IDs and occurrence counts, independently of array order.

| Account | Transaction IDs before and after | Card IDs before | Card IDs after |
|---|---|---|---|
| A001 | T1 | K1 | K2 |
| A002 | T2 | K1 | K1 |

The transaction condition still reads `account_id`. Each sibling uses its own
fields. A later account with group 10001 also receives K1.

### One patient shared by two cases

In [case_documents](examples/pipeline/case_documents.tap.yml), cases `(H1, 7)`
and `(H2, 7)` have different composite keys and share patient `P1`. Inspect
`patient` in **each** document. It contains both hospital records R1 and R2,
visits V1 and V2, `visit_count: 2`, `paid: 30` and the flat fields `ext_id`,
`owner_id` and `tier`. There is no payments array. The two visits and the two
payments are counted independently. Joining them into four pairs before summing
would incorrectly give 60.

Hospital records match the patient's ID. The hospital on the case is one level
too far up to filter those records. Visits and payments match the patient's
number. Move one payment while keeping its row identity.

```sql
UPDATE payments SET patient_no = 'N2' WHERE payment_id = 'M1';
```

| Case | Patient | Visit count | Paid before | Paid after |
|---|---|---:|---:|---:|
| H1, 7 | P1 | 2 | 30 | 20 |
| H2, 7 | P1 | 2 | 30 | 20 |
| H1, 8 | P2 | 0 | null | 10 |

Deleting P1 removes `patient` from both cases and keeps the cases. Recreating
P1 with number N1 brings back the currently matching rows, including only M2
in the sum. Deleting just E1 instead removes the three flat fields from P1.

## Match every pair before choosing the shape

Each ordinary `on` reads fields from the two input rows at that level, after
upstream transforms. It cannot read a grandparent or a sibling's rendered
fields. In `on: { owner: id, region: region }` both comparisons must pass.
Field order has no effect. Two child fields mapped to the same parent field
must both equal it. Neither side needs to cover a key or have unique values.

A missing or null component on either side prevents a match. Empty strings
are values. Text `"001"` does not match numeric `1`. Use the same type on both
sides before Nest. For example, if zeros are significant, project the numeric
side as three-character text upstream (`LPAD(CAST(id AS CHAR), 3, '0')` in
MySQL for IDs 0 through 999). Expose that result as a field in both snapshot
and change images. Keep the original row key. If leading zeros carry no
meaning, first check for invalid values and collisions before converting text
to numbers. Never put an expression in `on`.

Count distinct live child rows per parent and path after matching. Each child
contributes once there and can also contribute to other parents. Nest assembles
descendants before rendering the child.

| `as` | No matches after inputs settle | One match | Several matches |
|---|---|---|---|
| `array` | `[]` | One element | All elements |
| `object` | Field absent, old value removed | One object | Stop with `TS0490044` |
| `flat` | Old merged fields removed | Merge fields directly | Stop with `TS0490014` |
| `rollup` | Count 0, sum null unless defaulted | Aggregate one row | Aggregate all rows |

Only arrays and objects have a `path`. A pure rollup requires aggregate fields.
An array can also publish aggregates. Either can match on the child's key.
[Rollup expressions](rollup-fields.md) read assembled elements. A missing
required reference can make a dependent sum null even with a default, while
an independent count still counts the element. [Ordered fallback](or-embeds.md)
with `orOn` keeps its separate restrictions and takes the first live alternative.

## Share a snapshot across pipelines

Use a CDC-capable Source with shared reading enabled for Nest relationships,
including a pipeline with `read_mode: snapshot_only`. This mode finishes after
the target writers confirm the snapshot. The shared service maintains the
table replicas independently. A preview works on its selected sample.

For example, two pipelines reading the same orders and items can share the
items replica. Each has its own progress and output. The first load waits
for the replica and its indexes to reach the required position. A later load
can start immediately when the same replica is healthy and caught up.
Check the Source, capture binding, database, schema, table, generation and
replica key version. Different pipeline names alone do not create replicas.

When the complete tree can be read by indexed conditions, Nest scans the
root and looks up its children in batches. Inputs with upstream transforms,
different captures, or other consumers of the same scan can still require
the original scans to identify members. Shared rows are read by physical key
and the appropriate input projection is applied before rendering.

Nest keeps identities, relationship fields, memberships and recovery evidence.
The shared replica supplies missing values, including the root when a child
changes. If a replica falls behind, check its applied position and pending
write. For a failed replica, resolve the reported failure and retain the
source log and pipeline state for recovery. Clearing pipeline state to upgrade
an old cache does not require clearing the shared replicas.

### Keep the replica key available until assembly

A Filter or Map can precede Nest if the result can be reproduced from one
replica row. Keep every physical key component, including through a direct
rename. For example, rename `id` to `line_id` and use that name consistently.
Dropping `id` and substituting the order number would make two lines of one
order indistinguishable. A new Nest `key` cannot restore that information.

If the destination should omit a key, remove it after Nest. Keep all fields
needed to match or delete a destination document. A top-level Map affects the
root. For `items[].id`, reshape each array element in a
[downstream script](scripts-after-a-nest.md).

## Choose keys at the right level

1. **Source replica.** Nest inputs with relationships require shared
   reading (SRS) on the pipeline source node and the Source itself
   (`TS0350018`, `TS0350019`). Automatic replica key selection uses the
   discovered primary key. Without one, configure a verified manual replica
   key (`TS0480055`). Explicit keyless replicas are refused (`TS0480054`).
   A duplicate manual key can overwrite a row before Nest sees it.
   Changing Nest's `key` never configures the shared replica.
2. **Nest input.** Use a stable `key`, possibly composite, in the field names
   that reach Nest. If omitted, Nest looks for a traceable primary key, then
   a single usable unique index. Declare the key when unknown or ambiguous.
   Nest accepts an explicit key without a uniqueness scan or a database index.
   Keep independent source IDs visible. If two payments each worth 10 both
   appear as key K with no evidence distinguishing them from a replay, they
   can count as one payment worth 10. A successful preview cannot rule this out.
3. **Destination.** Choose a key that identifies one final document. The
   examples use `write_mode: upsert` and `match_fields` matching the complete
   root identity. Changing a destination key has [separate recovery
   requirements](../observability/README.md#recover-after-a-target-key-change-loses-its-acknowledgement).

For CDC moves, check the published [tracking settings and before images](structural-key-changes.md).
A configuration check or a sample preview cannot establish full data correctness.
Row-level data validation has its own limits, including rollups and ordered
fallback. Compare every affected target document with the source at the same
position.

## Find the setting to correct

Read the failure code and path in `status <pipeline-id>` or the failure details.
Resolve aliases through the step's `from` map. These examples use field names
only. Keep actual row values, credentials and full events out of diagnostic reports.

| Code | What to inspect | Correction |
|---|---|---|
| `TS0490006`, `TS0490007`, `TS0490008` | Missing root identity, missing child identity or competing unique indexes | Discover the table and set `root.key` or the embed's `key` explicitly. |
| `TS0490046` | The named upstream step lost a replica key or cannot reproduce the input from one replica row. | Keep the full source key. Move field removal, scripts or other non-reproducible steps after Nest. Recheck the destination key. |
| `TS0490042` | Two proven live rows share a stream key, even across different parents. For example, `payment` keyed by `patient_no`. | Set `key: [payment_id]` if that ID is unique across payments. Changing the output shape cannot separate those rows. |
| `TS0490044`, `TS0490014` | Two different rows pass the full `on` for one object or flat embed. For example, two extension IDs have the same owner. | Correct the source or narrow `on` using fields present on both inputs. If both rows belong, use `as: array` with a distinct `path` and review readers. |
| `TS0490003`, `TS0490005`, `TS0490030` | Overlapping paths, merged fields or aggregate names | Rename conflicting outputs, or rename child columns before Nest and adjust the keys and comparisons. |
| `TS0490026`, `TS0490027` | Earlier columns missing for tracking or a reference | Restore full before images, including the original key and relation fields. Verify the retained event is replayable. |

### Legacy element identity

`arrayKey` is deprecated. New arrays and rollups use the effective child
`key`. Keep an existing explicit `arrayKey` as written, whether `key` was absent,
equal or different. It identifies an element within one parent and path.
A line number of 1 can occur in two orders. If one line moves into the other
order with the same number,
`TS0490043` identifies a local collision. Correct the local fields in `arrayKey`
for that definition. Renaming it to `key` could accidentally make a local line
number the identity across all orders.

### Recover after a conflict

After a failure, retain the checkpoint and state while diagnosing. A conflicting
evaluation can recur on replay even after a later source edit. Validate and
republish corrected definitions. For changed keys or relationships, plan a
[verified rebuild](README.md#upgrade-a-pipeline-with-an-older-nest-cache).
A matching path or cache format alone cannot prove the old memberships are
still valid. Check the new results and CDC progress before switching readers.
