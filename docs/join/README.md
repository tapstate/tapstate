---
status: engineering-draft
publication: handoff
target: https://tapstate.dev/docs/join
---

# Join: limits and usage

Join maintains a flat result as source rows change, using the same SQL definition for
snapshot and change processing. This engineering draft describes the implementation in
this revision; it has not yet been reviewed for publication as user documentation.

## Choose a supported relationship

Use one driving fact source with dimensions joined directly to it. A common shape is many
orders referring to one customer:

```sql
SELECT o.id AS order_id, c.name AS customer_name
FROM orders o
LEFT JOIN customers c ON o.customer_id = c.id
```

Every alias in the join step's `from:` map must name a source table. A join cannot read the
output of another step, such as a `js`, `map` or another `join` step: its SQL is resolved against
the discovered columns of each input, and its rows are keyed on the driving table's primary key,
and a step's output has neither. Validation refuses such an alias with
`TS0010030`; do that step's work after the join instead. An alias bound to a
`/…/` pattern is refused as well, with `TS0010031`, even when the pattern matches a
single table: write the table's name.

With a signed current-result target, a direct Join reads all matching rows from the
shared dimension replica. Two customers in one region yield two rows for an order
in that region. If both rows project the same values, the target keeps two
occurrences. Removing one match leaves one occurrence. A saved manual source key
can cause two source rows to occupy the same replica position. Compare against
the rows retained in the replica in that case.

The signed path requires one Join feeding sync targets directly in
`snapshot_and_cdc` mode. Prepare at least one current-result target. Each such
target needs its own allocation. Every sync target downstream of a Join must
use upsert. Start and resume refuse append mode with `TS0360040`, including
indirect paths and mixed target lists. Change the affected targets to upsert
and review their match fields and existing data before restarting. Existing
history is not converted automatically.

A large match streams through pages of at most 256 distinct candidates or
1 MiB per destination. Confirmed pages can be visible before the input is
complete. If a read loses its snapshot, the writer retains confirmed effects,
recomputes the fact and retracts obsolete contributions only after a complete
read. The input checkpoint waits for every target and the private state.

The legacy private lookup path keeps one dimension row per complete join key.
Use it only when that key is unique. It cannot maintain fan-out. A dimension
update in either path can require recomputing many fact rows.

## SQL subset

| Construct | Boundary |
|---|---|
| INNER / LEFT JOIN | Supported for equality associations directly from the driving source to each dimension. |
| RIGHT JOIN | Normalized to LEFT JOIN with the sides swapped; the normalized shape must meet the same driving-source restriction. |
| ON | Conjunctions (`AND`) of qualified-column equalities; composite keys are allowed. |
| ON with OR | LEFT JOIN onto one table only; each alternative is a conjunction of equalities. See [Match on one column or another](#match-on-one-column-or-another). |
| Projection | Direct columns, aliases, and supported per-row expressions; not arbitrary SQL functions. |
| FULL OUTER, CROSS/comma, NATURAL, USING, LEFT SEMI | Unsupported. |
| Non-equality joins, dimension-to-dimension chains, nested joins on the right side | Unsupported. |
| WHERE, DISTINCT, GROUP BY / HAVING, aggregates, windows / OVER | Unsupported in the Join SQL. |
| Subqueries, ORDER BY, LIMIT / OFFSET | Unsupported. |

Unsupported SQL constructs are rejected during validation; additional runtime shape
restrictions can fail when the job initializes. Run `tapstate validate` and `tapstate explain` before
applying a pipeline; successful SQL parsing alone does not establish that the runtime shape
is supported. Column names are checked against the discovered source schemas when the pipeline
starts: a column no input table has fails the start with `TS0360014`, and the
pipeline stays failed until the SQL or the source is corrected and it is started again. MERGE statements are outside the Join SELECT surface.

Any NULL component makes a join key unmatchable, including when the opposite side also has
NULL. A LEFT JOIN can publish an unmatched fact row with NULL dimension fields; a dimension
that arrives later can turn that row into a match.

## Match on one column or another

A dimension row is sometimes named by one column on some fact rows and by another on the rest,
for example when two upstream systems feed one transaction table. Write the alternatives with
`OR` in a `LEFT JOIN`:

```sql
SELECT t.tran_id, l.name AS location_name, l.locn_id AS location_id
FROM wallet_tran t
LEFT JOIN location l
  ON t.locn_code = l.locn_code
  OR t.hub_locn_id = l.hub_locn_id
```

On the replica path, an order can match one location by code and another by
hub. Both are returned. A location matching both branches is returned once.
Different locations with identical projected values still contribute separate
rows. When the last match disappears, one row with NULL dimension values remains.
The legacy private lookup used the first matching branch. Expect more output
rows when migrating a query that relied on that behavior.

Limits:

- Only `LEFT JOIN` supports OR.
- Each alternative is a conjunction of equalities between the joined table and the driving
  source, and must name the joined table.
- Read the joined table through qualified columns, such as `l.name`. `SELECT *`, `SELECT l.*`
  and a later join whose `ON` names the `OR`-joined table are refused, and an unqualified column
  that only the joined table has is refused as ambiguous.
- A direct selection such as `l.amount AS total` preserves the source type metadata
  when the value and type are unchanged. Supported expressions such as
  `l.amount + 1` carry the SQL result type. Join does not support `CAST`.

## Publish the output key

The physical table takes the fact table name before target renaming. Only the
SQL projection supplies business fields. For example, a direct projection of
`o.id AS order_id` can identify the result if each dimension matches at most
once. For an inner join that can match several customers, also project the
customer key, for example `c.id AS customer_id`. An outer side padded with NULL
cannot supply a required key component.

The target resolves `match_fields_by_table` by final table name, then
`match_fields`, then the recommended ordered key. Recomputing the model
preserves a saved selection. Choose fields that distinguish every result row.
A null or conflicting selected key blocks the write (`TS0480073`). With no selection or
provable key, the writer maintains the total count for each complete projection.
An old unique index on the fact key can prevent this even on an empty table.

The private path still requires all direct fact key components for upsert
(`TS0360015`). Views validate their own
declared keys separately.

Directly projected source columns retain their declared types. Computed columns whose type
is not supplied to the target model rely on connector inference; verify the resulting target
schema for your connector before deployment.

When a signed current-result target encodes a timestamp as a date with lower
precision, Join refuses the affected write before the transaction and keeps the
checkpoint. For example, MongoDB can store `10:22:33.123` exactly, but a value of
`10:22:33.123456` triggers `TS0060003`. Use a destination that preserves the
required precision.

For MySQL targets, choose a `timezone` listed by the connector. The current
catalog offers whole-hour offsets. Applying a target with `+05:30` or `-03:30`
returns `TS0010016` on `config.timezone` before the Join can start.

Type preservation applies to newly captured values and newly initialized Join
state. Earlier versions can identify counted rows, selected keys and nested
lookup values differently, even when no digits were lost. Do not reuse their
Join state for this guarantee. The writer does not detect or repair earlier
precision loss. Missing digits and type information cannot be recovered.

A computed decimal outside Decimal128 precision (`TS0430003`), a projected
candidate above the 1 MiB limit (`TS0480037`), or a conflicting native key
(`TS0060003`) can stop the first attempt before any target operation.
The same rule applies when another fact owns a selected numeric key
(`TS0480073`) and the two values are a Float and its exact Double expansion
or a wide integer and its equal decimal. Null keys, duplicates within one
batch and other ownership conflicts do not qualify.

The original writer discards only that attempt's temporary work when it can prove
that every destination is still at the same boundary with no issued operation,
settled fragment or earlier fact in this event. Existing target rows and
confirmed contributions stay intact. The input remains unacknowledged.
Interrupted work and incomplete evidence keep the normal recovery protections.
Retiring an allocation still requires a signed retirement receipt.

## Prepare and upgrade a current-result target

1. Before upgrading, finish interrupted work with the previous version while it
   still has the access it needs. Confirm all pending target effects have settled.
   Stop the old writers, revoke their access, close their sessions and check that
   all transactions finished. Keep a consistent backup of configuration, private
   state and the targets. A permission change alone does not drain transactions.
2. Prepare a dedicated empty table with compatible constraints for each current
   result. Migrate legacy rows separately or select a new table. Removing the
   old unique index alone leaves stale rows. Do not use automatic table clearing.
   A replacement after reset requires the previous generation's retirement,
   a first allocation for every current-result destination and an empty-table
   check on each one.
3. To initialize a new Join from fresh captures, retire each previous signed
   allocation using the receipt below and explicitly clear private state while
   stopped. Do this even when the previous state is readable and no `TS0480070`
   is reported. Clearing state leaves target rows intact. Keep shared replicas.
4. Configure the installation with the trusted Ed25519 public key in
   `tapstate.join.target-public-key` (Base64 X.509). For each current-result node
   request and submit a fresh allocation receipt, then start normally. Check one
   full load, a CDC update and a later restart. On an ordinary restart of that new allocation retain
   state and obtain a fresh receipt after draining the former writer.
5. Compare all projected values and occurrence counts against SQL at the same
   input positions. Try a dimension edit, a deletion and a new match. Verify
   the saved target key and consumer positions separately.

### Exchange a receipt

Use the pipeline write permission. POST to
`/api/pipelines/{id}:request-join-target` with `step`, `node`, `destination`,
`principal`, `allocation` and `expiresAt` (Unix seconds). Use the canonical
physical destination across connection aliases and the restricted writer's
principal. Export the returned `statement` string as UTF-8 without JSON string
quoting. Re-exporting the same application preserves the original deadline.

The target administrator independently verifies the allocation, actual target,
write contract, exclusive principal and old writer exit. Check an empty target
on first use. Keep the signing key offline. Sign the exact statement only
after these checks.

```sh
java tools/join-target/JoinTargetReceipt.java request.json signing-key.pk8 --exclusive-and-drained
```

POST to `/api/pipelines/{id}:submit-join-receipt` with the same `step`, `node`,
`destination`, `principal` and the returned Base64 `signature`. A normal start
consumes the application once. If verification fails (`TS0480071`), retain the
checkpoint and confirm the old writer, destination and outstanding effects.

For retirement, set `retire: true` on both requests and sign with
`--retire-and-drained`. Submit only after settling outstanding writes. This
withdraws the writer permanently. The reservation is released when the old
generation retires. A startup receipt cannot release a reservation.
