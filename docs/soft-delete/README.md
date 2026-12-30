---
status: engineering-draft
publication: handoff
target: https://tapstate.dev/docs/reference/transforms
---

# Soft delete: keeping deleted rows, marked

By default a delete at the source removes the row from the target, and a deleted child row leaves the
array of the document it was embedded in. Some consumers need the opposite: the row stays, carrying a
flag that says it was deleted, so downstream systems can see the deletion and keep the history.

A `map` step does this when it names a `soft_delete` column:

```yaml
transforms:
  - id: live_players
    type: map
    from: [ players ]
    soft_delete: _is_deleted
```

What the step then does to each event:

| Event reaching the step | What leaves it |
|---|---|
| insert, snapshot read | the row, with `_is_deleted: false` |
| update | the row before and after, both with `_is_deleted: false` |
| delete | an **update** of the row as it last was, with `_is_deleted: true` |
| schema change | unchanged |

So the target never receives a delete from this step. A row deleted and later inserted again under the
same key reads as live again, because the insert carries `_is_deleted: false`.

`soft_delete` may sit beside `fields`, and the field rules run on the deleted row exactly as they would
on a live one, so the marked row has the same projected shape as every row before it. With
`soft_delete` set, `fields` may be left out. The column named by `soft_delete` may not also be declared
under `fields`.

## Choosing where it applies

The setting belongs to the step, so it applies exactly where the step sits in the pipeline:

- **For one target only.** Put the step just before what that target reads (`serve.from`, or a view's
  `from`). Other targets reading the step above it still see real deletes.
- **For a pipeline that also builds nested documents.** Use a separate output branch for marked
  source rows. Feed Nest from the original tables. A deleted child then leaves its array and a
  deleted root removes its document.

## Nest input restrictions

A `map` with `soft_delete` turns a delete into an update. Nest cannot recreate that marked row
from the shared replica after the original row has been deleted. Both start checks and startup
reject this step before a Nest root or embed with `TS0490046`. A complete before image or an
explicit Nest key cannot restore the missing row.

To keep marked children inside an array, store a deletion flag in the source table and update
the flag instead of deleting the row. Include the flag in the input and keep the replica key.
For the input requirements, see [Nest relations](../nest/relations.md).

## What it requires from the source

A soft-delete update contains only the fields available in the delete event plus the marker.
To retain a complete row in the event, configure the source to send the full before image.
If the source provides only identifying columns, use a target that applies updates field by
field to preserve the existing values.

## Known limits

- **A fresh full load has no deleted rows to mark.** A snapshot reads only the rows that exist, so a
  pipeline started over from a snapshot carries no row deleted before it started. Rows already marked in
  the target stay where they are, since a full load keeps existing target rows unless `on_full_load` says
  otherwise.
- **Deleted rows are kept, not aged out.** Nothing removes a marked row later. Clearing old marked rows
  is a job for the target.
