---
status: engineering-draft
publication: handoff
target: https://tapstate.dev/docs/nest/several-tables-one-array
---

# Several tables in one array

Sometimes one array in a document is fed by more than one table:

- **Different tables, one list.** A player's points, comps and awards live in three tables, and the
  document wants them as one list of movements.
- **One table split into shards.** A player's sessions live in `PlayerSession0` to `PlayerSession9`,
  and the document wants them as one list of sessions.

An embed reads one stream. So you merge the tables into one stream before the `nest` and embed that
stream. There are three things to get right: say which table each row came from, merge the streams,
and use the table tag together with the row's id as the element's `key`.

## Different tables: tag with `map`, merge with `union`

```yaml
version: tapstate/v1
kind: pipeline
id: player_ledger
source: [ ledger_db ]
transforms:
  # 1. Each table's rows say which table they came from.
  - id: point_moves
    type: map
    from: points
    fields: { kind: points }
  - id: comp_moves
    type: map
    from: comps
    fields: { kind: comps }
  - id: award_moves
    type: map
    from: awards
    fields: { kind: awards }

  # 2. Three tables, one stream.
  - id: movements
    type: union
    from: [ point_moves, comp_moves, award_moves ]

  # 3. The tag and the id together identify an element.
  - id: player_doc
    type: nest
    from: { p: players, m: movements }
    root:
      from: p
      key: [ id ]
      embed:
        - from: m
          on: { player_id: id }
          as: array
          path: item_movement
          key: [ kind, id ]
```

The `map` steps are also where each table's rows are brought into one shape, if they differ. A
computed field can hold a formula that only fits one table, for example
`amount: "=after.GamePts + after.BasePts - after.ExpirePts"` on the points table alone.

## One table in shards: read them by pattern, tag with the table name

A `map` step can read every shard with one pattern. In an expression, `src` is the name of the table
the row came from, so one step both merges the shards and tags each row:

```yaml
  - id: sessions
    type: map
    from: "/^PlayerSession[0-9]$/"
    fields: { shard: "=src" }

  - id: player_doc
    type: nest
    from: { p: players, s: sessions }
    root:
      from: p
      key: [ id ]
      embed:
        - from: s
          on: { player_id: id }
          as: array
          path: sessions
          key: [ shard, SessionID ]
```

The source has to select the shards as well, for example `tables: [ players, "/^PlayerSession[0-9]$/" ]`.
Quote a pattern in YAML; inside `[ ... ]` the brackets of `[0-9]` are otherwise read as YAML.

If session IDs are unique across all shards, the tag is optional. Keeping it also
distinguishes future rows if shards begin reusing IDs.

## Why the tag belongs in `key`

A union can combine rows whose IDs are unique only in their original tables.
Use the tag and the original ID together as the row key. This also identifies
array elements when the merged row has children of its own. Declare `key`
explicitly when the input has no traceable identity (`TS0490007`).

With only `[id]`, a point and a comp with ID 1 compete for one identity.
A proven collision stops the run (`TS0490042`). If the input no longer
distinguishes the rows from a replay, one can disappear from the result.
See [input keys and collision diagnostics](relations.md#choose-keys-at-the-right-level).

## Updates, deletes and moves

With the tag in `key`, every change reaches exactly its own element:

- an update to a row in one table changes that element only, even when other tables have a row with
  the same id;
- a delete removes that element only;
- a row inserted while the pipeline runs joins its parent's array.

A row that changes which parent it belongs to (an edited `player_id`) needs `trackKeyChanges: true`
on the embed, as for any embed, and a source that supplies before images. See
[Structural key changes](structural-key-changes.md).

## Limits

- **All elements of one parent are held together.** A merged array is one embed level, so the nest's
  per-document element limit (`max_elements_per_document` on the `nest` step) counts the rows of all
  merged tables together. A parent with many rows across many tables reaches it sooner.
- **Check the target key.** These examples keep the player table as the root. If you merge
  several tables into a root, verify that the destination can still identify one
  document after all projections. A Nest key alone cannot guarantee this.
- **Every change rewrites the whole document.** A new session row sends the whole player document
  again, with every movement and session in it. See [Throughput limits](throughput-limits.md) for
  the arithmetic on your own row counts.
- **One shape per array.** Elements from different tables sit in one array. Fields one table has and
  another does not are simply absent on the other table's elements. Use the `map` steps to give
  them the same field names where a consumer expects it.
