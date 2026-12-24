---
status: engineering-draft
publication: handoff
target: https://tapstate.dev/docs/storage/mongodb-permissions
---

# MongoDB privileges for three-layer storage

These tables cover one Cluster on a MongoDB replica set. **&#x2705; Required** includes
every action needed by a supported storage operation, even one used only during
recovery, maintenance, inspection or live viewing. **&#x274C; Not required** means the
account needs no separate grant for that action. Each database is dedicated to
one layer. Database scope covers its non-system collections, including new ones.
The grants distinguish the Cluster account from the offline history operator.

## CONFIG · Configuration

| MongoDB action | Grant | Resource and reason |
| --- | :---: | --- |
| `find` | &#x2705; | Database. Read identities, definitions, keys and recovery plans. |
| `insert` | &#x2705; | Database. Initialize the installation and persist new resources. |
| `update` | &#x2705; | Database. Commit revisions, bindings and recovery transitions. |
| `remove` | &#x2705; | Database. Delete resources and retire their configuration records. |
| `listCollections` | &#x2705; | Database. Inspect existing namespaces and collection options. |
| `listIndexes` | &#x2705; | Database. Check actual index keys and options. |
| `createIndex` | &#x2705; | Database. Prepare indexes during installation and upgrades. |
| `changeStream` | &#x2705; | Only `pipeline_drafts`, `sources` and `pipelines`. Refresh draft models on committed changes. |
| `createCollection` | &#x274C; | The insert grant authorizes creating ordinary collections. |
| `collMod`, `collStats`, `indexStats`, `dbStats` | &#x274C; | Configuration inspection reads collection and index definitions. |
| `dropCollection`, `dropIndex`, `renameCollectionSameDB`, `dropDatabase` | &#x274C; | Configuration cleanup operates on records. |
| `killCursors` | &#x274C; | The account closes its own cursors. |

## CACHE · Durable cache

| MongoDB action | Cluster account | Offline operator | Resource and reason |
| --- | :---: | :---: | --- |
| `find` | &#x2705; | &#x274C; | Database. Read sessions, checkpoints, models and replay data. |
| `insert` | &#x2705; | &#x274C; | Database. Prepare collections and append state and events. |
| `update` | &#x2705; | &#x274C; | Database. Advance leases, checkpoints and recovery state. |
| `remove` | &#x2705; | &#x274C; | Database. Retire state and prune replay data. |
| `listCollections` | &#x2705; | &#x274C; | Database. Check initial emptiness and inspect managed collections. |
| `listIndexes` | &#x2705; | &#x274C; | Database. Check keys, options and retention. |
| `createIndex` | &#x2705; | &#x274C; | Database. Prepare runtime indexes, including those added during upgrades. |
| `changeStream` | &#x2705; | &#x274C; | Only `source_schemas`. Refresh draft models after source discovery publishes a generation. |
| `collStats` | &#x2705; | &#x274C; | Only `srs_events`. Report record count and size in shared log details. |
| `collMod` | &#x274C; | &#x2705; | Only `pipeline_rate_history`. Change its TTL index while all members are stopped. |
| `createCollection` | &#x274C; | &#x274C; | The insert grant covers ordinary collections, including the preflight probe. |
| `indexStats`, `dbStats` | &#x274C; | &#x274C; | Cache inspection reads declared index definitions and event collection statistics. |
| `dropCollection`, `dropIndex`, `renameCollectionSameDB`, `dropDatabase` | &#x274C; | &#x274C; | Recovery prepares missing collections and retires records. |
| `killCursors` | &#x274C; | &#x274C; | The account closes its own cursors. |

Keep the offline credential outside the Cluster. Changing an expiry on a live
collection can permanently remove history. Before any restart, including after
interrupted maintenance, verify the TTL against the configured retention and
check that the Cluster account has no CACHE `collMod` privilege.

The CACHE role covers the database in the binding. A Nest placed in a separate
`state.database` uses the CACHE identity on that additional database. Grant
only `find`, `insert`, `update`, `remove`, `listCollections`, `listIndexes` and
`createIndex` there. The schema watch, event
statistics and history TTL remain in the bound CACHE database.

## VIEW · Application data (MASTER)

| MongoDB action | Grant | Resource and reason |
| --- | :---: | --- |
| `find` | &#x2705; | Database. Read target rows, check existing rows and follow changes. |
| `insert` | &#x2705; | Database. Materialize new rows and create ordinary target collections. |
| `update` | &#x2705; | Database. Apply upserts and incremental changes. |
| `remove` | &#x2705; | Database. Propagate deletes and clear rows before a full reload. |
| `listCollections` | &#x2705; | Database. Resolve target collections and inspect options. |
| `listIndexes` | &#x2705; | Database. Check write keys and existing indexes. |
| `createIndex` | &#x2705; | Database. Create target key indexes. |
| `collStats` | &#x2705; | Database. Read collection statistics and verify target key metadata. |
| `indexStats` | &#x2705; | Database. Inspect the primary index in the exact-copy fallback. |
| `changeStream` | &#x2705; | Database. Live follow opens a database stream before filtering for the selected collection. |
| `collMod` | &#x2705; | Database. Enable change stream images on target collections with a connector that prepares images. |
| `createCollection` | &#x274C; | The insert grant authorizes ordinary collection creation. |
| `dbStats`, `killCursors` | &#x274C; | The target uses collection statistics and closes its own cursors. |
| `dropCollection`, `dropIndex`, `renameCollectionSameDB`, `dropDatabase` | &#x274C; | Clearing a target removes documents and preserves collections and indexes. |

## System resources and Cloud provisioning

| MongoDB privilege | CONFIG | CACHE | VIEW |
| --- | :---: | :---: | :---: |
| Direct `find` on `local.oplog.rs` or other system database data | &#x274C; | &#x274C; | &#x274C; |
| Unrestricted `listDatabases`, `serverStatus`, `inprog`, `killAnySession` | &#x274C; | &#x274C; | &#x274C; |
| Cluster-wide monitoring, catalog access and user administration | &#x274C; | &#x274C; | &#x274C; |

MongoDB serves [Change Streams](https://www.mongodb.com/docs/manual/changestreams/#access-control)
using the oplog. The client needs `find` and `changeStream` on the watched
resources. The storage account can inspect and end its own sessions.
`authSource=admin` selects the authentication database and grants no access to
its contents. A separate pipeline input uses its own connector and credentials.

The storage test alone cannot verify the whole table. A failed connection or a failed
read check blocks the connector test. The MongoDB connector's broad write-role check
can report a warning and stop further checks. A warning about direct oplog
access also does not block setup. On a replica set the connector can log an
unsuccessful shard metadata lookup on `config.collections` during discovery.
Check the resulting model, writes and live updates. Do not give the storage
account system database access to silence these warnings.

| Who provisions the storage account | CONFIG grants | CACHE grants | VIEW grants |
| --- | :---: | :---: | :---: |
| OP installation owner | &#x2705; | &#x2705; | &#x2705; |
| Cloud Control for hosted storage | &#x2705; | &#x2705; | &#x2705; |
| Cloud Control for customer-managed storage | &#x2705; | &#x274C; | &#x274C; |
| Customer for customer-managed Cloud storage | &#x274C; | &#x2705; | &#x2705; |

Cloud Control supplies the CONFIG identity separately. For hosted storage,
apply the CACHE and VIEW grants to the final database names chosen at setup.
Assign the history maintenance grant to a separate offline identity controlled
by the owner of CACHE. Keep account creation and database reclamation privileges
with the provisioning identity. These tables describe the privileges to provision, independent of
any broader roles already assigned. Use Atlas database user management for
Atlas deployments. The shell procedure below targets self-managed MongoDB.

## Authorize an OP installation with mongosh

Use an authenticated replica set that supports transactions. Reserve three
distinct names. CACHE must have no collections, including empty ones, on first
setup. Connect over TLS as the account administrator. Run the three blocks
once in the same `mongosh` session. Substitute your database names throughout.
Each block creates the database-local runtime role. The CACHE block also
defines the separate offline role. None of these roles inherits other roles.

### CONFIG

```javascript
const cfg = db.getSiblingDB("tapstate_config")
cfg.createRole({
  role: "tapstateConfig", roles: [],
  privileges: [
    { resource: { db: cfg.getName(), collection: "" },
      actions: ["find", "insert", "update", "remove", "listCollections", "listIndexes", "createIndex"] },
    ...["pipeline_drafts", "sources", "pipelines"].map(collection => ({
      resource: { db: cfg.getName(), collection }, actions: ["changeStream"]
    }))
  ]
})
```

### CACHE

```javascript
const cache = db.getSiblingDB("tapstate_cache")
cache.createRole({
  role: "tapstateCache", roles: [],
  privileges: [
    { resource: { db: cache.getName(), collection: "" },
      actions: ["find", "insert", "update", "remove", "listCollections", "listIndexes", "createIndex"] },
    { resource: { db: cache.getName(), collection: "source_schemas" }, actions: ["changeStream"] },
    { resource: { db: cache.getName(), collection: "srs_events" }, actions: ["collStats"] }
  ]
})
cache.createRole({
  role: "tapstateHistoryMaintenance", roles: [],
  privileges: [
    { resource: { db: cache.getName(), collection: "pipeline_rate_history" }, actions: ["collMod"] }
  ]
})
```

### VIEW

```javascript
const views = db.getSiblingDB("tapstate_views")
views.createRole({
  role: "tapstateView", roles: [],
  privileges: [
    { resource: { db: views.getName(), collection: "" },
      actions: ["find", "insert", "update", "remove", "listCollections", "listIndexes",
                "createIndex", "collStats", "indexStats", "changeStream", "collMod"] }
  ]
})
```

### Bind the roles to two separate accounts

Set the account names in the authentication database. Use only the first
account for Tapstate.

```javascript
const authDb = db.getSiblingDB("admin")
const account = "tapstate"
const operator = "tapstateHistoryOperator"
const offline = [{ db: cache.getName(), role: "tapstateHistoryMaintenance" }]
const grants = [
  { db: cfg.getName(), role: "tapstateConfig" },
  { db: cache.getName(), role: "tapstateCache" },
  { db: views.getName(), role: "tapstateView" }
]
```

For new users, enter a different password at each prompt.

```javascript
authDb.createUser({ user: account, pwd: passwordPrompt(), roles: grants })
authDb.createUser({ user: operator, pwd: passwordPrompt(), roles: offline })
```

For existing dedicated users in the same authentication database, use the
following block. Adding roles preserves all previous grants.

```javascript
authDb.grantRolesToUser(account, grants)
authDb.grantRolesToUser(operator, offline)
```

### Verify effective access

```javascript
const principal = authDb.getUser(account, { showPrivileges: true })
printjson(principal.inheritedRoles)
printjson(principal.inheritedPrivileges)
const maintenance = authDb.getUser(operator, { showPrivileges: true })
printjson(maintenance.inheritedRoles)
printjson(maintenance.inheritedPrivileges)
```

The runtime account must have exactly the three runtime roles. The operator
must have only `collMod` on `tapstate_cache.pipeline_rate_history`. Compare
every resource and action with the tables. Check for extra roles,
database wildcards, broader collection scopes and additional actions. Resolve
any excess grants before using the account. Keep passwords out of shell history
and process arguments. Supply this URI through the protected OP setup form,
with percent-encoded credentials and your own replica set hosts and name.

```text
mongodb://tapstate:<encoded-password>@db1:27017,db2:27017,db3:27017/?replicaSet=rs0&authSource=admin&tls=true
```

MongoDB authorizes [ordinary collection creation](https://www.mongodb.com/docs/manual/reference/command/create/)
through `insert` and lets users [close their own cursors](https://www.mongodb.com/docs/manual/reference/command/killcursors/).
Neither operation needs a duplicate grant.

## Verification record

The local checks used Tapstate 0.10.2 (source `24780430a5`), the MongoDB
2.11.0 connector, mongosh 2.8.3 and an authenticated MongoDB 7.0.48 replica
set. The unit of verification was one action on one resource. For example,
the three CONFIG watches accounted for three independent tests.

| Check | Observation |
| --- | --- |
| Execute the shell blocks for a new and an existing dedicated user | Each path produced three runtime roles with eight resource entries and one separate maintenance role with one entry. |
| Remove one action on one resource, repeat its operation, then restore it | All 31 omissions returned MongoDB code 13. All 31 controls succeeded. |
| Use one layer role at a time | All six cross-database reads failed. CONFIG and CACHE could not watch unrelated collections. |
| Install OP with the three roles, discover the input model and start a snapshot plus CDC pipeline | Three CONFIG watches and one CACHE watch opened. The target contained the snapshot and received the update from 101 to 102. |
| Stop, enable start admission, change the CACHE history TTL offline from 15 to 7 days and restart | The runtime account was denied the TTL change. The offline operator changed the expiry to 604800 seconds and was denied changes to another collection and reads of history. The resumed pipeline delivered 103. |
| Recover an isolated empty CACHE, rediscover the model and rebuild the pipeline | Cluster and pipeline recovery completed. Live follow received 104. |
| Remove VIEW stream access and open live follow, then restore access and reconnect | MongoDB denied the database stream with code 13. The new subscription received 105. Both a view and a sync target also propagated an insert and a delete. |

To repeat the permission checks, use fresh databases on a disposable replica
set. For each table, provision a control user with the listed grants for the operation and a
second user with exactly one resource/action pair removed. Use separate authenticated
connections and the same operation and input for each pair. Check collection
and index definitions, individual CRUD results, a nonempty cursor, each watched
namespace and actual events. Check both statistics commands on real collections.
For TTL maintenance, confirm that the runtime account cannot change the expiry
and the offline operator can change only the history collection. For image
preparation, enable images on a fresh collection, update a row and verify the
before image. Keep all unlisted permissions absent throughout.

The omission checks exercise MongoDB operations directly. They establish which
grants authorize those operations. They do not mean every operation runs on
every startup. In particular the tested live follow used update lookup. The
separate image preparation test returned code 13 without `collMod` and
captured the before value 63 after enabling images and updating the value to 64.
The Cloud table assigns responsibility for the same resources. The local checks
do not certify an Atlas tier, a sharded deployment or an existing Cloud account.
