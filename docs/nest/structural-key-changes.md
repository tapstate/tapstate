---
status: engineering-draft
publication: handoff
target: https://tapstate.dev/docs/nest/structural-key-changes
---

# Nest structural key changes

When a payment moves from one patient to another, every case for the first
patient must lose its contribution and every case for the second must gain it.
If the payment ID changes too, Nest must remove the old identity. Configure
tracking on the stream whose fields change.

## The switch

```yaml
- id: customer_policies
  type: nest
  from: { customer: customers, policy: policies }
  root:
    from: customer
    key: [customer_id]
    trackKeyChanges: true
    embed:
      - from: policy
        key: [policy_no]
        on: { customer_id: customer_id }
        as: array
        path: policies
        trackKeyChanges: true
```

Here `policy_no` must identify a policy across the entire input. If numbers
are local to a customer, choose a stable global ID or declare a composite
`key` that distinguishes the rows.

| Setting | When you publish an inline Nest |
|---|---|
| `array` or `rollup` | An omitted `trackKeyChanges` becomes `true`, including on nested embeds. Explicit `false` is preserved. |
| Root, `object` or `flat` | Set `trackKeyChanges: true` explicitly for structural moves. |
| `ignoreUpdates: true` on a child | Updates are intentionally skipped. Leave this off when you need moves or content changes. |

Inspect the **published** definition. Restarting an existing pipeline uses its
stored settings, including omissions. Republish to apply the inline defaults.
Set tracking explicitly in a reusable transform. If tracking was off, old
elements or totals may remain after a move. Enabling tracking for future
events cannot repair earlier results. Reconcile both sides and plan a full
rebuild if needed.

## What it requires from the source

Provide complete before images on UPDATE, including the original row identity,
element identity, child comparison fields and any parent fields used by the
next level. Keep these columns through upstream projections. For MySQL use
`binlog_row_image=FULL`. For PostgreSQL use `REPLICA IDENTITY FULL` on the
affected tables.

Start checks can report missing or unproven capabilities. Connectors can also
refuse startup. Even after a successful start, an event with insufficient
evidence can stop the pipeline.

- `TS0490026` identifies the alias, table and missing earlier columns. A
  present column with a null value differs from an omitted column.
- `TS0490027` indicates that Nest cannot withdraw a previous reference.
  Parent registrations and destination history can require earlier values
  even when the tracking switch is off.

Correct capture and projection first. A sparse update needs a verified
previous row, a stable identity and complete information about fields set or
removed. A newer replica row cannot stand in for an old event. Check whether
the original event can be replayed safely. If the evidence is unavailable,
preserve the failure and plan a verified reload from a consistent source.

## What moves

| Changed value | What to check after catch-up |
|---|---|
| Child row key | The old element disappears and the new identity appears once per matching parent. |
| Child field in `on` | The row leaves parents that no longer match and joins every new match. Check totals even on branches without arrays. |
| Parent field in `on` | Its subtree now includes rows matching the new value, including rows that arrived earlier. Other parents can still match the old value. |
| Root key | Check the old and new document identities using each target's own match fields. |

Descendants follow their own conditions. If a parent ID changes and the
source leaves child foreign keys unchanged, those children still name the
old ID. Nest cannot infer a cascade.

For example, policy P1 names customer C1 and P2 names C2. When the customer
changes from C1 to C2, the new document contains P2 alone. If a different
customer later takes C1, its document includes P1. If P1 then changes its
foreign key to C2, Nest updates both documents.

## While a move is in flight

Readers can observe changes to different roots at different times. A shared
row can trigger several batches. A page or a single successful target write
cannot by itself confirm the source change. The checkpoint must cover all
required work and writers. After an interruption an upsert can repeat.

A child update still waiting in the send window may be confirmed through
the replacement document. Its position follows the write even when the
child no longer matches that document. A blocked target still holds back
confirmation.

When a delete omits fields needed to find the old parents, Nest retains the
old relation keys for replay. Reusing the same row ID cannot overwrite that
event's keys. Cleanup runs in batches after the durable replay position for
that input has passed the delete. At the same position, or while the position
is unknown, Nest keeps the keys. A quiet table may retain its last entries
until more changes arrive.

On paths that park rows during a move, `TS0490023` indicates too many waiting
changes. The default limit is 50,000 changes per handoff. The default
protection period is ten minutes. If a parked subtree remains uncollected,
the resolver sends those changes to the dead-letter channel and releases
its hold. Check the receiving side and reconcile both documents before
assuming a move has completed.
Keep state and investigate incomplete root moves (`TS0490037`) or missing
target deletion evidence (`TS0490041`). Follow the
[upgrade instructions](README.md#upgrade-a-pipeline-with-an-older-nest-cache)
for an incompatible cache or a retired append root.
