---
status: engineering-draft
publication: handoff
target: https://tapstate.dev/docs/nest
---

# Nest

A `nest` transform combines related rows into one document per root. A change
to a shared child can update several documents. Use a destination that updates
by key to keep the final state. Nest may combine intermediate versions and
replay an update after interruption. Delivery is eventually consistent, with
no exactly-once or cross-target atomicity guarantee.

Start with [Matching rows in a Nest](relations.md) for two complete pipelines
and sample data, or [assemble a shop document](../tutorials/nest-document-assembly/)
step by step.

| Page | Question |
|---|---|
| [Relations and diagnostics](relations.md) | How do I match siblings on different fields, share a patient subtree, and distinguish a duplicate key from multiple matches? |
| [Rollup fields](rollup-fields.md) | How do I compute totals with or without a detail array? |
| [Flat embeds](flat-embeds.md) | How do I merge one related row without overwriting parent fields? |
| [Several tables in one array](several-tables-one-array.md) | How do I distinguish rows from different tables or shards? |
| [Ordered alternatives](or-embeds.md) | When does `orOn` fall back to a second lookup? |
| [Scripts after a Nest](scripts-after-a-nest.md) | How can I sort and reshape the finished document? |
| [Structural key changes](structural-key-changes.md) | How do I track moves and which old values must CDC supply? |
| [Soft delete](../soft-delete/) | How do I keep a deleted row with a marker? |
| [Throughput limits](throughput-limits.md) | How do document size, sharing and write frequency affect load? |

## Upgrade a pipeline with an older Nest cache

Plan downtime for a full rebuild. Check the [shared replica requirements](relations.md#share-a-snapshot-across-pipelines)
even for a finite load. Check these three conditions independently.

- **Definition.** Existing [legacy element keys](relations.md#legacy-element-identity)
  remain valid. Check [input key preservation](relations.md#keep-the-replica-key-available-until-assembly)
  before upgrading. Remove Nest `root.mode: append`.
  Saved definitions remain readable and editable. Validation, publication,
  start checks, start and resume reject that mode (`TS0490045`). If final state
  meets your needs, remove the root's `mode`, validate and republish. Check
  the target's key and write mode separately. Target `write_mode: append`
  remains available and cannot reconstruct versions combined by Nest. If
  you need every version, arrange history capture before migrating.
- **Cache.** On a supported installation, start checks and startup refuse
  older Nest records in the pipeline's current generation, even mixed with
  new records (`TS0480074`, HTTP 409). This includes Java format 2 and BSON
  formats 3 and 4, including intermediate builds that kept complete rows.
  The refusal preserves the cache, checkpoint and target. Retrying
  with state retained will fail again. An empty cache needs no format reset.
- **Data.** After rebuilding, an `object` with several matching live rows
  stops at evaluation (`TS0490044`). Earlier versions could choose the latest
  row. Correct the data, narrow `on` or change to an array with a path. See
  [the conflict guide](relations.md#find-the-setting-to-correct).

### Rebuild after TS0480074

1. Record the published definition, source positions and target baseline.
   Stop old writers. Check that a full load and CDC catch-up are possible.
   A CDC-only start cannot reconstruct existing rows. If there is an unresolved
   [target key change](../observability/README.md#recover-after-a-target-key-change-loses-its-acknowledgement)
   (`TS0480043`), retain state and resolve it first.
2. In the connected CLI run `stop <pipeline-id>` **without `--keep-state`**.
   Confirm clearing this pipeline's state and wait for the reset to finish.
   This discards saved progress. Do not manually delete cache records, shared
   replicas or target data.
3. Run `start <pipeline-id>` to rebuild with the compatible definition. Review
   the separate nonempty-target decision. Clearing state leaves target data
   in place. Reconcile stale documents that a fresh snapshot cannot remove,
   or rebuild into an independent empty target and verify it before cutover.
4. Check `status <pipeline-id>`, initial load completion, new cache generation
   (Nest format 5), documents by key and, for a continuous pipeline, CDC progress.
   A later
   `stop <pipeline-id> --keep-state` followed by `start <pipeline-id>` should
   reuse the new generation. Verify another change without a fresh snapshot.

**Rollback.** Consider returning to the old build only before takeover or
reset, while its original state and target remain untouched and the old build
can read the published definition and resume position. After clearing state or
writing new cache records, keep the evidence and repair forward. Never point
an old build at the new cache. Assess any backup restore separately against
retained source history and target effects. Unknown formats or corrupt data
need investigation before any reset.
