---
status: engineering-draft
publication: handoff
target: https://tapstate.dev/docs/nest/rollup-fields
---

# Rollup fields

A rollup field is a value computed over the rows a nest gathers under one embed and written on the
parent, beside them: an order's item count, a transaction's total, a player's latest rating.

```yaml
- from: i
  on: { order_id: id }
  as: array
  path: items
  arrayKey: [ id ]
  rollup:
    item_count: { count: true }
    total_qty:  { sum: $qty, default: 0 }
```

The order document carries `items`, `item_count` and `total_qty` in the same render. Each render
recomputes the totals from the rows currently held under that parent. When a child moves to another
parent, [structural key tracking](structural-key-changes.md) removes its contribution from the old
parent. If tracking is off, the old parent's count, sum, or last value can still include the moved
child. With `as: rollup`, the result shows the stale total without a child array to explain it.

## Declaring them

`rollup:` is a map from field name to exactly one function and its argument:

```yaml
rollup:
  <field>: { <function>: <argument>, filter: <predicate>, type: <type>, default: <value> }
```

It is allowed on an `as: array` embed and on an `as: rollup` embed. Each field is written on the
**parent** of the embed: a rollup on a top-level embed lands on the document, one on a nested embed lands
on each element of the level above.

`as: rollup` keeps a level's rows only to compute its rollup fields and renders no array. It takes
`arrayKey` like an array and no `path`, and it must declare at least one rollup field:

```yaml
- from: r
  on: { trans_id: id }
  as: rollup
  arrayKey: [ trans_id, rating_type ]
  rollup:
    latest_score: { last: { value: $score, by: [ $model_date, $rating_type ] } }
```

### Arguments read the element as it is rendered

An argument, ordering or filter is a row expression over one element, written the way every row
expression is written: `$column` for a bare read, or `=` followed by an expression that reads the
element as `after`.

| You write | It reads |
|---|---|
| `$amount` | the element's `amount` |
| `=after.amount * after.prize_definition.prize_value` | the element's `amount` times a column of the row it references |
| `=has(after.prize_definition)` | whether the element's reference resolved |
| `$line_total` | a rollup field the element's own child level wrote on it |

The element is seen exactly as it will appear in the document: its own columns, the fields its flat
embeds merge in, the objects and arrays its references resolve to, and the rollup fields of its own child
levels (those are computed first, so a total can sum line totals). It never sees its siblings, its parent
or another document.

There is no `now()` or `today()` here. A rollup is recomputed when its elements change, not when the
day changes, so "elements dated today" would stay true past midnight. Roll up the date itself
(`LastDay: { max: $day }`) and compare it with today where the document is read; see
[comparing with today](../filter/README.md#comparing-with-today).

Expressions are checked when the pipeline is applied, against the discovered models of the level's table
and of every table it references. A misspelt column of a referenced row is refused there, not read as an
absent value forever after. The element's own columns follow the rule every row expression follows: a
column a sampled model has not seen yet is allowed, untyped.

## The functions

| Function | Argument | Result | Empty level |
|---|---|---|---|
| `count` | `true` (every element that passes the filter) or an expression (its non-null values) | 64-bit integer | `0` |
| `count_distinct` | an expression | 64-bit integer | `0` |
| `sum` | a number | see [numbers](#numbers-are-exact-or-refused) | null |
| `avg` | a number | see [numbers](#numbers-are-exact-or-refused) | null |
| `min`, `max` | a number, string or temporal | the argument's type | null |
| `first`, `last` | `{ value: <expr>, by: <expr> or [<expr>, ...] }` | the value's type | null |

Nulls follow SQL: a null argument is skipped, so a level whose arguments are all null is an empty level.
Every result depends only on which elements are live, never on the order they arrived in or on how many
times the document was rendered.

### Comparing values

`min`, `max`, `count_distinct`, `first` and `last` compare values the same way everywhere:

- numbers by value: `2.50` and `2.5` are equal;
- strings by Unicode code point, not by the source database's collation;
- temporals by instant.

### `first` and `last`

`first` picks the element with the smallest `by`, `last` the one with the greatest, and the field is
that element's `value`.

| Situation | What happens |
|---|---|
| `by` is a list | compared left to right; a later expression only breaks ties of the earlier ones |
| an element's `by` (any part of it) is null | the element is not a candidate |
| the chosen element's `value` is null | the field is null. It does **not** fall back to the next element; write `filter: "=has(after.score)"` to skip such elements |
| a tie survives every `by` expression | the element key (`arrayKey`, in declared order) decides: smallest for `first`, greatest for `last`. This is a deterministic fallback, not a business rule; put the business tie-breaker in `by` |
| the winner is deleted or its `by` changes | the next render picks the new winner from the live elements |

## `filter:`

A predicate over the element. An element contributes to that field only while the predicate holds, so an
update that moves an element in or out of it changes the field. Each field has its own filter; one level
can carry several buckets:

```yaml
rollup:
  qty:        { sum: $amount, default: 0 }
  reward_qty: { sum: $amount, filter: "=after.prize_definition.prize_code == 'reward-points'", default: 0 }
```

### Exclude a MySQL zero datetime from one field

If your source delivers `0000-00-00 00:00:00` as text and your policy is to omit
it from `last_game`, add a filter to that field in the pipeline YAML.

```yaml
rollup:
  bet_count: { count: true }
  total_amount: { sum: $amount }
  last_game:
    last: { value: $game, by: $placed_at }
    filter: "=has(after.placed_at) && dyn(after.placed_at) != '0000-00-00 00:00:00'"
```

The bet still contributes to the count and sum. If no candidate remains, the
field uses its configured `default:` or is null. When a correction changes the
date to a valid datetime, the row can compete for `last_game` on its next render.

The predicate matches the exact text, including ordinary strings with the same
contents, and excludes missing or null dates. Other invalid dates can still fail
the comparison. A row excluded by the filter produces no zero-date warning.
Changing the rule changes the pipeline definition. Existing target documents
can retain their old results until they are rendered again. Review whether you
need to rebuild them. If the pipeline failed, follow the steps to
[start a fresh run](../quickstart-online.md#start-a-fresh-run-after-a-failure).

## Numbers are exact or refused

A rollup is computed exactly in a type fixed when the pipeline is applied, from the argument's declared
type. A value that does not fit stops the document with a code; nothing is silently rounded, truncated or
narrowed.

| Argument | `sum` | `avg` |
|---|---|---|
| 64-bit integer | 64-bit integer; overflow is `TS0490033` | decimal, scale 6, rounded half-even |
| decimal `(p, s)` | decimal `(38, s)`, exact; more than 38 digits is `TS0490033` | decimal `(38, max(s, 6))`, rounded half-even |
| double | double, added in element-key order so every render gives the same bits | double |
| unknown | refused at apply: `TS0490032` | refused at apply |

- `avg` is the only rounding, and its scale and rounding mode are part of its type.
- The types come from discovery. A level read from a `map` or `union` step takes the types those steps
  work out from their own inputs, so a signed amount computed per source table and merged into one level
  sums exactly. A column nothing typed - an undiscovered source, a schemaless field, a computed decimal -
  cannot be summed or averaged; `count`, `min`, `max`, `first` and `last` still work on it.
- A value whose type differs from its column's declared type (a double in a decimal column) stops the
  document with `TS0490034` rather than being coerced.
- Arithmetic on decimals inside an expression is not available yet: `=after.qty * after.unit_price` over
  a decimal is refused at apply. Summing a single decimal column (`$unit_price`) is exact.

### `type:`

`type:` converts the result, exactly or not at all: `int64`, `decimal` or `double`.

- `decimal` to `int64` succeeds only for an integral value that fits 64 bits; `3.75` is refused with
  `TS0490035`, `3.00` renders `3`.
- `int64` to `decimal` always succeeds.
- `double` is allowed because you asked for it; it rounds as binary floating point rounds.

## `default:`

The value written when no element contributed - an empty level, or one where the filter or nulls left
nothing. It is typed against the field's final type: it must already be of that type, except that an
integer becomes a decimal at the result's scale (`default: 0` on a `decimal(38,2)` sum writes `0.00`). A
default of the wrong type is refused at apply.

Without a default, an empty `sum` is null - the SQL answer. A `count` is `0` either way.

## A missing reference makes the field null, never partial

A field whose argument or filter reads a reference is computed only when every live element's reference
resolved. It reuses what a nest already does with references:

| Reference state | What the nest does | The rollup field |
|---|---|---|
| named, but the referenced table is still loading | holds the whole document back until the row arrives | nothing is written, so no partial total exists |
| the referenced table has loaded and the row is not there, or it was deleted | writes the document without the object | **null**, and its `default:` does **not** replace it |
| the row arrives later, including after a restart | re-renders the document | the full value |

An element whose reference columns are all null names no row, so it is not "missing" one: its product is
null and is skipped, like any null argument.

**Do not read this null as 0.** It means "incomplete": a total that would have left out an element. A
field that should tolerate the gap says so in its own expression, by testing the reference with `has()`:

```yaml
amount: { sum: "=has(after.prize_definition) ? after.amount * after.prize_definition.prize_value : 0" }
```

A reference the field's argument or filter tests with `has()` no longer makes that field null: an element
whose row is missing is folded with whatever the expression gives for it (here `0`). The test has to name
the reference itself, `has(after.prize_definition)`; testing one of its columns does not count.

`explain <pipeline>` in a connected session (`rollups` in `GET /api/pipelines/{id}/explain`) lists every
rollup field with the level it lands on, its function, its filter, and the references that make it null
while they are missing.

## Refusals

| Code | When | Instead |
|---|---|---|
| `TS0010034` | a field names no function, an unknown one, or more than one | one of `count`, `count_distinct`, `sum`, `avg`, `min`, `max`, `first`, `last` |
| `TS0010035` | `rollup:` on `as: object` or `as: flat` | read the row's columns directly |
| `TS0010036` | `as: rollup` with no `rollup:` | add the fields, or `as: array` to show the rows |
| `TS0490029` | `rollup:` on an embed its parent points at (it holds one row) | read the referenced columns from the level above: `=after.<path>.<column>` |
| `TS0490030` | the name is already a column, an embed path, a flat field or another rollup field on that level | rename it; these share one namespace per level |
| `TS0490031` | an argument, `by`, filter, `type:` or default does not check | the message names the part and why |
| `TS0490032` | a `sum` or `avg` over a value with no discovered numeric type | discover the source, or compute over a typed column |
| `TS0490033` | a sum past 64 bits or 38 digits, at render | check for an outlier; such a total cannot be a rollup field |
| `TS0490034` | a value of another type than its column, at render | fix the row or rediscover the source |
| `TS0490035` | a `type:` conversion that would not be exact, at render | drop `type:` or convert to `decimal` |
| `TS0490036` | an expression failed on an element, at render | check the element's values against what the expression expects |

The render-time refusals stop the document's pipeline and name the document; the field is never written
with a guessed value.

## What it costs

Rollup fields add no state and no operator. Every send of a document walks each rollup level's live
elements once, folding all of that level's fields in the same walk, so the cost grows with the number of
elements per document, not with the number of fields. An `as: rollup` level holds the same state as the
same level `as: array`: its elements are stored as whole rows.

The send itself is the whole document, as for every nest ([throughput limits](throughput-limits.md)): a
level with many elements is rewritten and re-folded on every change to any of them.

### How wide a rollup level can be

Every change to a document rewrites the document's stored state and refolds its rollup levels, so what a change
costs grows with how heavy the document is - its elements times how wide each element is - not with the element
count alone. Measured on a 2-CPU engine with one shared MongoDB:

| One document holding | State | Changes per second it keeps up with |
|---|---:|---|
| 1,000 elements of 5 columns | ~0.3 MB | 50 |
| 1,000 to 5,000 elements of 30 columns | ~0.9 to 4.3 MB | 25, not 50 |
| 10,000 elements of 5 columns | ~3 MB | fewer than 25 |

**Keep a document with rollup fields under about 1 MB of state.** An element takes about 100 bytes plus 25 per
column, so that is about 3,300 elements of narrow rows and about 1,100 of 30-column rows. Rendering one
thousand elements takes about 0.4 ms per field for narrow rows and up to 2 ms for wide ones.

You are told when a level is past that, twice:

- **When the pipeline is applied**, `TS0460003` names each level whose discovered tables average
  more elements per document than its width allows (its rows over its parent level's rows). An average cannot
  see one unusually wide document, and a level nobody discovered is not estimated.
- **While it runs**, the engine logs `TS0460003` once for each document that grows past the
  boundary of its rollups' width.

Beyond that, compute the value outside the document's render: in the target, or with a cross-row computation
keyed by the parent once one is available.

Independent of rollups, a nest level also meets these limits as it widens: a snapshot that reads more than
10,000 children before their parent row stops with `TS0490021`; a document holds 20,000
elements by default (`max_elements_per_document`); and a document's stored state must fit one MongoDB document
(16 MB) across all its levels together.

## When to use something else

A rollup field summarizes rows that belong in the document anyway. It is the wrong tool when:

- the group is not a document - a total by region or by day;
- the rows per document are very many - a player's total over hundreds of thousands of sessions, which
  would rewrite and re-fold that whole set on every change.

Those are cross-row aggregations. They are not available as a step yet; until they are, compute them in
the target or in a `js` step.

## Known limits

| Limit | What you run into |
|---|---|
| No arithmetic on decimals inside expressions | `=after.qty * after.unit_price` over decimals is refused at apply |
| `sum` and `avg` need a known type | a rollup over an undiscovered source, or over a decimal a `map` computed, can count, but not sum |
| Recompute on every send | a heavy document pays a full rewrite and refold per change; keep it under about 1 MB |
| Changing a level from `as: array` to `as: rollup` changes its state identity | the level's stored rows are not carried over; plan such a change as a rebuild |
| No time-driven re-render | a filter that compares with the current time is right only as of the last change to the document |
| Data validation does not check rollup fields | validating a nest that declares rollup fields is refused rather than compared |
