# Source-bound CI shard layouts

The default-reactor planner reads `.github/ci-shard-layout.json`. The checked-in
configuration records the current comparison candidate: six E2E IT workers,
two whole-class App workers, `engine` and `rest`. The complete E2E unit module
stays in `rest`, avoiding a separate worker and its repeated preparation. This
uses ten test workers; the four-App-worker layout remains a supported comparison
configuration. The legacy layout has two E2E IT workers plus `engine` and `rest`. E2E
counts 2, 4 and 6 are supported for ordinary source-commit comparisons; there is
no separate workflow or benchmark entry point. A staged layout is not a
performance adoption result.

The configuration requires `schema: 1`, `e2e_shards`, `rest_modules` and
`new_test_seconds`. The optional `app_shards` field accepts 2 or 4; omitting it
keeps App in its original residual module group. For example, a four-worker E2E candidate with app isolated
from the remaining residual modules is:

```json
{
  "schema": 1,
  "e2e_shards": 4,
  "rest_modules": {"app": ["app"]},
  "new_test_seconds": 30
}
```

Residual groups move complete modules; they cannot split their source classes.
Only modules with tests in the original residual set are accepted. Groups must
be disjoint, named with lowercase letters/digits/hyphens, and cannot use the
reserved `build`, `engine`, `rest` or `e2e-` namespace. A nonempty residual `rest` group
must remain. E2E IT classes and the engine module keep their original roles.

When `app_shards` is present, App moves into `app-1` through `app-N` workers,
balanced by complete top-level source class. Unit and integration selections
for the same source class stay on one worker; nested report classes remain
owned by that outer class. The other residual groups still move whole modules.
App cannot also appear in `rest_modules`, whose names cannot occupy `app-` in
this mode. There must be enough distinct App classes for nonempty workers and
a nonempty `rest` group. Omitting the optional App field preserves the legacy App module assignment.

Every App worker executes the original independent full pre-test install and
its selected verify, with original class-owned fixtures, real processes and
containers. It retains the whole module test bytecode tree for admission, its
own execution data, and Cloud preparation. These repeated preparation and
container costs must be included in capacity and complete-cost comparisons;
a valid layout or estimated duration is not an adoption result.

```sh
bash .github/scripts/ci-shard.sh plan --root . \
  --durations .github/ci-test-durations.json --output /tmp/shards.json
bash .github/scripts/ci-shard.sh matrix --root . --plan /tmp/shards.json
```

The matrix command reads back the exact source cohort, layout bytes and plan.
It emits one compact `include` JSON object used directly by the original CI
job. Missing/extra/empty workers, foreign module assignments and a layout
changed after planning reject. There is no independently maintained worker list.
Worker display names remain `test-shards (<id>)` independently of matrix metadata.
Every group of original residual tests receives the original Cloud preparation
environment, even after a module moves out of the worker named `rest`. That
preparation cost remains part of a candidate's actual execution cost.

Module-prefixed duration keys take priority over bare keys. Fast CI uses
`module/class#method` for named methods and `module/class` for whole classes.
All selected methods of an App class stay on the same worker. A missing
selector receives the layout's 30-second estimate. The separate Nightly
connector per-example duration map is unchanged. If the default layout file
is absent, the plan records the legacy two-worker, one-second fallback.
The planner rejects missing custom layouts, duplicate layout keys and invalid
counts or durations.

The plan retains layout and duration-input hashes. The original capture in
`ci-test-durations-source.json` describes the initial full-reactor weights.
Its `fast_app_refresh` section identifies the updated map. Existing App estimates
use medians from five PR runs, with JUnit suite times for whole classes and
testcase times for named methods. The six new methods use their first fast
run together. Selecting fewer methods can move first-use work to another
testcase. Only the class estimates are shared with full reactor and Nightly
planning. Suite timers can overlap and method times exclude some fixture setup. Compare the
actual jobs to measure wall time.

Source discovery and the exact multiset assignment remain authoritative for
which tests run. Estimated balancing, historical main timings and a valid
matrix do not prove current byte/case/assertion equivalence, capacity, CI wall
time or runner-cost acceptance. Original event receipts and complete measured
comparisons are still required before selecting a candidate.
