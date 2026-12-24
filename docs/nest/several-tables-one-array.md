---
status: engineering-draft
publication: handoff
target: https://tapstate.dev/docs/nest/several-tables-one-array
---

# Several tables in one array

A Nest input must resolve to one physical table. Nest uses the shared replica of
that table to read the row again when another part of the document changes.

For example, points, comps and awards might each have a movement with ID 1.
Combining three tagged streams with `union` before Nest can give those rows
distinct logical keys, but Nest still cannot select one replica for the stream.
Start checks and startup reject that input with `TS0490046`. A pattern matching
several session shards has the same restriction, even if IDs are globally unique.

## Keep the tables separate

If the destination can use separate arrays, give each table its own alias and
embed. For example, the same player can have a `points` array and an `awards`
array. Each embed can match its own player field and use its own row key.
See [matching related rows](relations.md).

## Use one physical table for a combined array

If the destination needs one array, first consolidate the movements into a
single source table outside this pipeline. Give each row a stable identity,
such as the composite primary key `(kind, id)`, and keep both columns available
to the shared replica and to Nest. Use that table as one input and declare
`key: [kind, id]` on the array embed. For shards, use a stable shard identifier
and the original session ID in the same way.

An update or deletion now identifies one movement even when another kind
uses the same ID. For a change to the player owning a movement, see
[structural key changes](structural-key-changes.md). The combined array still
counts toward the document's element limit. Each emission writes the entire
document. See [throughput limits](throughput-limits.md).
