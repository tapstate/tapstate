---
status: engineering-draft
publication: handoff
target: https://tapstate.dev/docs/guides/cluster
---

# Cluster preview

Cluster mode is opt-in. An installation that does not set a discovery mode remains a single member,
binds the member protocol to `127.0.0.1`, and cannot discover another Tapstate process.

Single-node OP (`tapstate.cluster.profile=single`, the default) requires exclusive use of its storage.
The process owns its Node Session in memory. Pipeline and Capture follow that session without
periodic Mongo renewals. Mongo records the boot and execution generations at acquisition so
a previous execution cannot write after a restart. Pipeline intents, checkpoints, SRS offsets
and NEST state remain durable. NEST reuses its placement proof for the current execution.

Multi-member profiles and Cloud use Mongo leases. The earlier draft setting
`tapstate.cluster.workload-leases-enabled` has no effect. A single member checks the Hazelcast
membership at startup and listens for subsequent joins. On seeing a peer, the OP process reports
the cluster name and member addresses, stops serving work and exits with a nonzero status.

If the network closes idle Mongo connections, the JVM option
`-Dtapstate.store.mongo.max-idle-time-ms=45000` makes CONFIG and CACHE clients discard
connections after 45 seconds of inactivity. Place it before `-jar` when starting OP.
An explicit `maxIdleTimeMS` in a connection URI takes precedence. Omitting the JVM option
keeps the driver's existing idle policy.

Every cluster member needs:

- one shared `tapstate.cluster.id`;
- one stable, unique `tapstate.cluster.node-id`;
- an absolute, routable `tapstate.control.advertise-url`;
- one shared `tapstate.control.auth.jwt-secret`;
- an explicit member discovery mode and a `tapstate.hz.bind-address` that is a routable IP address
  of the member's host (a host name is refused at startup);
- at least 4 GiB of JVM heap; and
- a MongoDB replica set available to the members as the majority coordination store.

Leave the signing secret out and each member mints its own at startup, which is a working
single-node default and a confusing cluster: a client authenticates against the member it logged in
to and is refused by every other one, because a session token is verified with the key that signed
it. The startup log warns about it. Set the same value on every member.

The member port serves an unauthenticated Hazelcast protocol. Expose it only on a private network or
behind a NetworkPolicy. Cluster mode does not add transport authentication or TLS to that port.

## Heap

The requirement is the same one a single server has - at least 4 GiB of JVM heap, and why that is a
requirement rather than advice is in
[the server prerequisites](../running-on-your-own-databases.md#prerequisites-and-startup). What changes on a
cluster is only this:

**Adding members does not divide it.** Each member holds the state of the partitions it owns, so a
larger cluster holds more in total and no less on any one member. Where a map keeps a copy for another
member the copy is paid for as well: a join step's maps are replicated and a nest's are not, so size
from twice a join step's resident budget for every join map a member runs.

## Profiles

`tapstate.cluster.profile` defines the safety contract. It is not a tuning hint.

| Profile | Bootstrap members | Contract |
|---|---:|---|
| `single` | one | Default. Discovery stays off and the member port stays on loopback. |
| `process-failure-only` | exactly two | Supports process-loss recovery testing. It does not provide network-partition safety and emits a warning at startup. |
| `production-ha` | at least three | Business work requires a strict majority of the last committed active member set. A four-member 2-2 split fails closed on both sides. |

The bootstrap-members column is a second setting, not a description of the profile:
`tapstate.cluster.bootstrap-min-members` must be **exactly 2** under `process-failure-only` and **3
or more** under `production-ha`. Its default is 3, so a `process-failure-only` member started without
it is refused at boot with `TS0310018` rather than quietly running with the wrong
threshold.

Before the production threshold is reached, members may discover each other but cannot acquire or
renew business-workload claims. A node-session claim is different: it reserves a stable node ID
before join and does not authorize pipeline side effects.

The committed set grows when a member joins and does not shrink when one stops answering. A member
that has died and a member on the other side of a network cut look the same from here, and writing
the smaller set down on that evidence is how one half of an even split would make itself a majority.
So losing members is survivable while a majority of the committed set is still running -- three of
four, say -- and a cluster that permanently loses a majority stays refused. To bring it back, start
replacement members with the node IDs that are still committed: each is admitted once the session
its predecessor left behind has expired. There is not yet a way to remove a member from the
committed set.

## Failure-detection budget

The defaults are deliberately two separate clocks:

| Property | Default | Meaning |
|---|---:|---|
| `tapstate.hz.heartbeat-interval` | `5s` | How often a member sends a liveness heartbeat. |
| `tapstate.hz.maximum-no-heartbeat` | `30s` | How long membership waits before declaring a member lost. |
| `tapstate.cluster.node-session-renew-interval` | `10s` | Renewal interval for a timed node reservation. Startup requires this value to be shorter than `node-session-ttl`, including in single-node OP. |
| `tapstate.cluster.node-session-ttl` | `30s` | Validity of a timed node reservation. A member leaves when its unrenewed reservation expires, even if the store never answers. In single-node OP this value caps the lifetime of a cached write authorization proof. |
| `tapstate.cluster.workload-claim-renew-interval` | `10s` | Renewal interval for an independent workload claim. In single-node OP this value sets the write authorization cache window, and the background refresh is scheduled at half that window. |
| `tapstate.cluster.workload-claim-ttl` | `30s` | Validity of an independent workload claim. Its renewal interval must be shorter than this value. |

In single-node OP, a cached write authorization proof is valid for at most the shorter of
`node-session-ttl` and `workload-claim-renew-interval`. If you shorten `node-session-ttl`, also
check `workload-claim-renew-interval` so the scheduled refresh leaves time to complete before
the proof expires. Changing `node-session-renew-interval` only satisfies the node-session
startup check in this mode. For example, a `2s` node-session TTL with the default `10s`
workload claim renew interval leaves a proof valid for at most `2s` and schedules its refresh
after `5s`, which can cause the Pipeline's write acknowledgement to be refused. Setting the
workload claim renew interval to `1s` gives a `1s` authorization window and schedules refresh
after `500ms`.

The maximum no-heartbeat duration must be longer than the heartbeat interval. Recovery waits for
both topology loss detection and the relevant workload lease boundary; it is not an instantaneous
failover promise.

## Where a source is read

One member tails each source: whichever member first starts a pipeline over it holds the claim, and
changes are read from the source once however many pipelines use them. Every pipeline reading that
source reads it the same way on whichever member runs it -- its own initial load where one is owed,
then the changes that one tail writes into the cluster's shared buffer. A pipeline's initial load runs
on the member driving that pipeline, so every member needs to reach the source databases, as it
already does to take a tail over.

When the member tailing a source stops the last of its own pipelines on it, or leaves the cluster, a
member whose pipelines still read that source takes the tail over, from the position already recorded.

## Deploy on bare metal or VMs

Use Java 21 and the same server build and execution settings on every host. Match the actual JVM
maximum heap, cooperative thread count, planning budgets and per-member capacity ceilings. Tapstate
computes the profile hash from the resolved settings and build. Each new pipeline checks that the
required connector artifacts are available on its participating members.

Start with the cluster's existing [storage setup](../storage/README.md). Every member uses the same
Configuration deployment and its persisted Durable cache and Application data binding. Preserve that
binding when adding members or restarting. For a direct server launch against prepared storage, set
`TAPSTATE_CONFIG_MONGO_URI` to the existing Configuration connection URI. With a managed OP
installation, keep its configured installation directory and Configuration connection and omit the
`store.mongo.uri` override. In either case use the cluster ID recorded by setup.

Save this shared configuration as `/etc/tapstate/cluster.yml` and substitute the private member
addresses for the three example seeds. Set `TAPSTATE_BIND_IP`, `TAPSTATE_NODE_ID` and
`TAPSTATE_CONTROL_URL` for each host. For example, the first host could use `192.0.2.10`, `node-a` and
`http://node-a.example.net:8080`. Keep the Configuration URI and shared signing secret in the
deployment's secret configuration.

```yaml
server:
  port: 8080
tapstate:
  store:
    mongo:
      uri: ${TAPSTATE_CONFIG_MONGO_URI}
  hz:
    cluster-name: example-members
    bind-address: ${TAPSTATE_BIND_IP}
    member-port: 5701
    discovery:
      mode: tcp-ip
      tcp-ip:
        seeds:
          - '192.0.2.10:5701'
          - '192.0.2.11:5701'
          - '192.0.2.12:5701'
    jet:
      cooperative-thread-count: 4
  cluster:
    id: ${TAPSTATE_CLUSTER_ID}
    node-id: ${TAPSTATE_NODE_ID}
    profile: production-ha
    bootstrap-min-members: 3
  control:
    advertise-url: ${TAPSTATE_CONTROL_URL}
    auth:
      jwt-secret: ${TAPSTATE_JWT_SECRET}
```

```sh
java -Xms4g -Xmx4g -jar "$TAPSTATE_BOOT_JAR" --role=all \
  --spring.config.additional-location=file:/etc/tapstate/cluster.yml
```

The bind address must be a non-loopback IP on the host. The seed port is for member-to-member traffic.
The advertised control URL must be reachable by the CLI and other clients that use endpoint failover.

## Deploy on Kubernetes

Keep the shared `production-ha`, storage and signing settings above. Use the StatefulSet's Pod name
as the stable node ID and the Pod IP as the member bind address. In the configuration replace
`tapstate.hz.discovery`, `tapstate.hz.bind-address`, `tapstate.cluster.node-id` and
`tapstate.control.advertise-url` with these settings. Adjust the DNS suffix to your cluster domain.

```yaml
tapstate:
  hz:
    bind-address: ${POD_IP}
    discovery:
      mode: kubernetes
      kubernetes:
        service-dns: tapstate-peers.${POD_NAMESPACE}.svc.cluster.local
  cluster:
    node-id: ${POD_NAME}
  control:
    advertise-url: http://${POD_NAME}.tapstate-peers.${POD_NAMESPACE}.svc.cluster.local:8080
```

Use a headless Service for discovery and let its DNS publish the bootstrap Pods while they come up.
`Parallel` lets all three Pods start without waiting for the first to become ready. `OnDelete` leaves
image changes under operator control so you can stop the whole pool before a profile change. Use this
skeleton with a ConfigMap named `tapstate-config` containing the **complete** `cluster.yml`, and an
existing Secret named `tapstate-runtime` with the environment keys shown below. Supply the verified
on-prem server image and place the three replicas on separate hosts or VMs for host-failure tolerance.
[StatefulSets](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/),
[Service and Pod DNS](https://kubernetes.io/docs/concepts/services-networking/dns-pod-service/),
[Downward API](https://kubernetes.io/docs/concepts/workloads/pods/downward-api/).

```yaml
apiVersion: v1
kind: Service
metadata:
  name: tapstate-peers
spec:
  clusterIP: None
  publishNotReadyAddresses: true
  selector:
    app: tapstate
  ports:
    - name: member
      port: 5701
    - name: control
      port: 8080
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: tapstate
spec:
  serviceName: tapstate-peers
  replicas: 3
  podManagementPolicy: Parallel
  updateStrategy:
    type: OnDelete
  selector:
    matchLabels:
      app: tapstate
  template:
    metadata:
      labels:
        app: tapstate
    spec:
      containers:
        - name: tapstate
          image: ghcr.io/tapstate/tapstate:replace-with-your-verified-build
          args:
            - --role=all
            - --spring.config.additional-location=file:/etc/tapstate/cluster.yml
          ports:
            - name: member
              containerPort: 5701
            - name: control
              containerPort: 8080
          envFrom:
            # Secret keys: TAPSTATE_CONFIG_MONGO_URI and TAPSTATE_JWT_SECRET.
            - secretRef:
                name: tapstate-runtime
          env:
            - name: TAPSTATE_CLUSTER_ID
              value: replace-with-your-stored-cluster-id
            - name: JAVA_TOOL_OPTIONS
              value: '-Xms4g -Xmx4g'
            - name: POD_IP
              valueFrom:
                fieldRef:
                  fieldPath: status.podIP
            - name: POD_NAME
              valueFrom:
                fieldRef:
                  fieldPath: metadata.name
            - name: POD_NAMESPACE
              valueFrom:
                fieldRef:
                  fieldPath: metadata.namespace
          volumeMounts:
            - name: configuration
              mountPath: /etc/tapstate
              readOnly: true
      volumes:
        - name: configuration
          configMap:
            name: tapstate-config
```

The sample advertises internal Pod DNS. When clients run outside Kubernetes, give each member a
routable advertised control URL, for example one per-Pod route on your HTTPS ingress. A shared
load-balancer URL can serve as a client seed. Keep the Hazelcast member port private. For Kubernetes
API discovery, configure `service-name` and the appropriate namespace and API access in place of
`service-dns`. Select exactly one of the two discovery settings.

## Connecting to a cluster

Every control-plane node answers every request, and answers it the same. A client reaches the cluster
by reaching any healthy member; there is no leader to find and no member that has to be asked first.

- Point a client at one or more members, or at a load balancer or virtual IP in front of them. Both
  are supported and neither is preferred: a single entry point is easier to hand out, and a seed list
  keeps working when that entry point is the thing that is down.
- A client may move between members mid-session. Its credential belongs to the cluster. CLI watch
  and follow streams can reconnect to another healthy member when the original stream ends.
- **Never give a client a member port address.** The member port speaks the unauthenticated cluster
  protocol between members, and `tapstate.hz.bind-address` is where that protocol listens. The address
  a client uses is `tapstate.control.advertise-url`, and the two are separate settings because they are
  separate networks: the first belongs inside your private network, the second is what you publish.
- Set `tapstate.control.advertise-url` to an address your clients can actually reach. Members hand it
  out to clients as the other places they can go, so a value that resolves only inside the cluster
  gives every client a list of addresses it cannot dial.

The CLI stores one or more seed URLs per context. After it authenticates it asks the cluster who its
members are and adds their advertised URLs to the ones it will fail over to, so a cluster that has
grown since the context was written is still reachable in full. A seed that reports a different
cluster is refused rather than merged, because a client holding one cluster's credential must never
find itself talking to another. Before sending a credential to a different endpoint, the CLI checks
the session's issuer and cluster identity. An identity refusal surfaces `TS0330059`.

## Read membership and recovery

In the CLI, connect with reachable control URLs and sign in. Then use the cluster view to locate the
affected pipeline and the pipeline view to see its lifecycle and execution details.

```text
connect http://node-a.example.net:8080,http://node-b.example.net:8080,http://node-c.example.net:8080
auth login admin
cluster members
cluster status -o json
status orders -o json
explain orders -o json
```

Both `cluster members` and `cluster status` use the authenticated `GET /api/cluster/members` and
return the same projection in JSON. The text `cluster status` also prints pipeline placement and
recovery. `status` and `explain` combine the pipeline explanation with the shared cluster view.
In their JSON, look under `cluster.pipeline` for that pipeline's placement and recovery, and under
`cluster.capacity` for capacity. REST clients use `GET /api/pipelines/{id}/status` and
`GET /api/pipelines/{id}/explain` for lifecycle and explanation, and look up the same `pipelineId`
in `GET /api/cluster/members` for the recovery item.

| What to check | Fields in `GET /api/cluster/members` or `cluster status -o json` |
|---|---|
| Cluster identity and quorum | `clusterId`, committed `topologyRevision`, `profileGeneration`, `profileHash`, and `observation.{quorumPresent,qualified,source,measuredAt,revision}`. A Hazelcast observation can list reachable members while qualification is still pending. An HTTP response establishes control reachability. |
| Member identity and liveness | `members[].{nodeId,bootId,memberUuid,hzAddress,controlUrl,state,heartbeatDeadline,sessionLeased,source}`. `nodeId` survives restart. `bootId` and runtime `memberUuid` identify the running instance. `ACTIVE`, `JOINING`, `LOST` and `INCOMPATIBLE` describe membership. A `LOST` member can still have a live node-session lease. Read `lastProfileRejection` for the last refused profile candidate. |
| Pipeline participation and claim | `pipelines[].{executionGeneration,participating,awaitingRebalance,participationSource,measuredAt,measuredFrom}`. `controllerClaim` and `captureClaims` show `ownerNodeId`, `ownerBootId`, claim/execution generations, `leased` and `leaseUntil`. An expired claim can still name its last owner. |
| Processor placement | In `pipelines[].vertices[]`, `requested` is the configured target from the submitted plan, `computedLocal` the planned per-member width, and `effective` the observed working processor count. Inspect the vertex `executionId` and `processors[].context` for sources of placement and index observations. |
| Recovery queue | `pipelines[].recovery` exposes `cause`, `status`, durable `phase`, `sequence`, `queuePosition`, `attempt`, `retryEligibleAt`, `oldExecutionGeneration` and `newExecutionGeneration`. Read `reason.kind`, `reason.code` and `reason.params` together. |
| Capacity | `capacity.limits` shows the configured per-member ceilings, `capacity.used` the charged demand by member, and `capacity.lastRefusal` the reported pipeline, member and dimension. Record counts do not measure payload bytes. Connector-instance counts do not measure live connections. |

Unknown facts can be absent or null, depending on the field. Keep those values distinct from zero,
false and an observed empty list. Compare observations using their revision, time and source.

| Queue `status` | How to read it |
|---|---|
| `WAITING_QUORUM` | Quorum is unavailable in the observation. New permits wait. |
| `WAITING_PERMIT` | The item is queued. Check quorum, capacity, prior authority and the shared recovery slot. |
| `REBUILDING` | Read `phase` for `PERMITTED`, `STARTING` or `OUTCOME_UNKNOWN`. An unknown outcome needs the original attempt's evidence. |
| `RETRY_BACKOFF` | The item can become eligible at `retryEligibleAt`. Other runnable items can proceed. |
| `REBUILD_FAILED` | The recorded startup failed or the member-loss attempt budget was exhausted. Inspect the cause and the pipeline's coded failure before requesting ordinary lifecycle recovery. |
| `RECOVERED` | The successor passed the applicable native startup and source-position checks. To verify delivery, also check target acknowledgements and the rows in the target. |
| `CANCELLED` | A newer pipeline intent superseded the item. |

`CAPACITY_REFUSED` is a `reason.kind`. For example, a member-loss item can have
`status=RETRY_BACKOFF`, `reason.kind=CAPACITY_REFUSED` and `attempt=2` in the same response.
At the top level, `recovery.status=RECOVERING` with `recovery.cause=FULL_CLUSTER_RESTART`
indicates a nonterminal whole-cluster restart item. Read each pipeline's own item for its outcome.

### When a member leaves or joins

Recovery after a participating member leaves waits for quorum and the old execution's authority
boundary. `tapstate.cluster.max-concurrent-rebuilds` defaults to one; the capacity gate also applies.
Member-loss recovery has a budget of up to three attempts under that contract, including applicable
capacity refusals. Backoff and terminal failure both let other eligible items proceed. An ordinary
connector failure stays with the pipeline.

A compatible member can become `ACTIVE` while a running job keeps its original members. For that
job, the new node is listed in `awaitingRebalance` (`AWAITING_REBALANCE`). The next eligible new job
or fault rebuild uses all then-active compatible members. An ordinary pipeline `resume` can reuse a
suspended Job with the same qualified cohort and eligible state. When a safe resume requires a new
cohort or reassembly, it keeps durable positions and goes through admission for a successor.

### After the whole cluster stops

1. Stop all processes through the deployment environment and leave pipeline intents in place.
   For a profile or version change, wait until the old node sessions, business leases and
   outstanding authorization promises can no longer authorize work. Keep the existing storage
   binding and required history, then start the compatible binaries together.
2. Wait for bootstrap and qualified quorum. Tapstate uses the same takeover path after a same-version
   restart or a supported stopped upgrade. Each profile generation records bootstrap readiness once.
   After that, each recovery permit uses the current qualified quorum and available capacity.
   Tapstate selects a pipeline only when the durable record shows
   it actually ran in `RUNNING` before shutdown and the current intent still asks the same pipeline
   instance to run. Pipelines that were paused, stopped, completed or failed stay out of this list.
3. Tapstate resumes from a valid durable position. A snapshot task with no saved progress starts its
   full load from the beginning. A full-load-plus-CDC task that stopped before its first snapshot
   row restarts the full load while preserving the initial CDC position. A CDC-only task that never
   obtained a position uses its configured source start with zero snapshot reads. An expired or
   rejected recorded point remains a coded failure with its original diagnostic information. Check
   the target after native startup and source proof are accepted.

The durable queue grants one startup issuance per eligible pipeline for this takeover. A confirmed failure is
retained and lets the next eligible item proceed. A scan reuses the recorded outcome or pending
evidence of an already issued startup. Queue scans and capacity waits before issuance leave
`attempt` unchanged. If an item cannot get capacity, inspect `WAITING_PERMIT` and its reason.
The member-loss attempt budget applies only to `MEMBER_LOSS`.

If required Durable cache history is unreadable or missing, inspect storage status and follow the
[controlled storage recovery procedure](../storage/README.md). Ordinary pipeline lifecycle commands
remain available for an explicit new intent after the reported cause is addressed.

### Web and fleet operations

The separate Beta Web Cluster work consumes the same authenticated projection. Render loading and
errors from the request, empty lists from successful reads, and degraded, fail-closed, incompatible
and recovering states from their respective observations and codes. A member's state, lease and
presence in one job are independent facts. Keep the pipeline's queue status and reason visible
together. Clients can start from any healthy control endpoint or a load balancer and keep the
authenticated cluster identity when reconnecting.

Beta cluster operations are read-only. Planned maintenance, rebalance, drain, cordon, uncordon, and
remote node restart or rejoin belong to GA cluster fleet operations. Use the existing pipeline
commands to start, pause, resume or stop a pipeline through any healthy authenticated endpoint.
