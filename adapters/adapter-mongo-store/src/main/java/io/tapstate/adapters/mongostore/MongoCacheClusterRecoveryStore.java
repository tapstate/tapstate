package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.ClusterCapacity;
import io.tapstate.spi.store.ClusterRecoveryStore;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineIntentSnapshot;
import io.tapstate.spi.store.ProcessNodeSession;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimType;
import org.bson.Document;

import java.time.Duration;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_CLUSTER_EXECUTION_PROFILES;
import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_CLUSTER_MEMBERSHIP;
import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_CLUSTER_RECOVERY_QUEUE;
import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_WORKLOAD_CLAIMS;

/** One current item per prepared Pipeline scope. The profile root sequences admissions. */
final class MongoCacheClusterRecoveryStore implements ClusterRecoveryStore {
    private static final String STATE = "state";
    private static final String PROFILE = "profileGeneration";
    private static final String SEQUENCE = "enqueueSequence";
    private static final String ORIGINAL = "originalExecution";
    private static final String SUCCESSOR = "successor";
    private static final String PROPOSAL = "proposal";
    private static final String AUTHORITY = "executionAuthority";
    private static final String REASON = "reason";
    private static final String REASON_PARAMS = "reasonParams";
    private static final String ATTEMPTS = "attempts";
    private static final String INTENT = "intentRevision";
    private static final String ELIGIBLE = "eligibleAt";
    private static final int MAX_MEMBER_ATTEMPTS = 3;
    private final MongoClient client;
    private final MongoDatabase database;
    private final CacheBusinessScope business;
    private final MongoCacheClusterHistory history;
    private final MongoCacheClusterCapacityStore capacity;

    MongoCacheClusterRecoveryStore(MongoClient client, MongoDatabase database, CacheBusinessScope business, Runnable active) {
        this.client = client;
        this.database = database;
        this.business = business;
        this.history = new MongoCacheClusterHistory(database);
        this.capacity = new MongoCacheClusterCapacityStore(client, database, business, active);
    }

    @Override public Optional<Item> discover(PipelineIntentSnapshot intent, WorkloadClaimFence pipeline, Cause cause) {
        if (intent.desired().targetState() != PipelineState.RUNNING || pipeline.executionGeneration() == 0) return Optional.empty();
        return capacity.transaction(session -> {
            var scope = intent.scope();
            String preparation = capacity.fence(session, scope, pipeline);
            var roots = history.requirePipeline(session, scope, preparation);
            var row = roots.queue();
            var item = decode(row);
            long execution = pipeline.executionGeneration();
            if (item != null && matches(intent, execution, item)
                    && (item.state() != State.RECOVERED || execution != item.successor())) return Optional.of(item);
            if (item != null && !item.state().terminal()) return Optional.empty();
            var profile = capacity.profile(session);
            long generation = profile.getLong(PROFILE);
            if (generation == 0) return Optional.empty();
            var access = new MongoCachePipelineAccess(client, database, scope, null, () -> { });
            var checkpoint = access.stateRow(session);
            var actual = StateJson.parse(checkpoint.getString("stateJson"));
            if (cause == Cause.FULL_CLUSTER_RESTART) {
                long priorGeneration = priorProfile(roots.capacity(), execution);
                boolean manualResume = actual == PipelineState.PAUSED && !intent.desired().purgeState()
                        && intent.desired().rebuiltAtStateEpoch() == null
                        && (priorGeneration == 0 ? priorOfflineRun(session, roots.capacity(), pipeline)
                                : priorNativeRun(roots.capacity(), execution, priorGeneration));
                if ((actual != PipelineState.RUNNING && !manualResume) || priorGeneration >= generation
                        || !priorRunProved(roots.capacity(), execution)) return Optional.empty();
            } else if (actual != PipelineState.FAILED && actual != PipelineState.RUNNING) {
                return Optional.empty();
            }
            var now = storeTime(session);
            long sequence = Math.incrementExact(profile.getLong(SEQUENCE));
            var next = clean(row).append(INTENT, intent.intentRevision()).append("cause", cause.name())
                    .append(ORIGINAL, execution).append("originalTopology", pipeline.topologyRevision())
                    .append(PROFILE, generation).append(SEQUENCE, sequence).append("enqueuedAt", now)
                    .append(ATTEMPTS, 0).append(ELIGIBLE, now);
            if (item != null && item.state().terminal()) next.put("previousTerminal", terminal(row));
            history.replaceRoot(session, CACHE_CLUSTER_EXECUTION_PROFILES, profile, new Document(profile).append(SEQUENCE, sequence));
            save(session, row, next, State.WAITING_PERMIT, now);
            return Optional.of(decode(next));
        });
    }

    @Override public Optional<Item> read(PipelineIntentScope scope) {
        return capacity.transaction(session -> {
            var id = MongoPipelinePreparationFacts.scope(scope);
            var row = CACHE_CLUSTER_RECOVERY_QUEUE.on(database).find(session, new Document("_id", id)).first();
            if (row == null || !id.equals(row.get("scope"))) throw unreadable();
            return Optional.ofNullable(decode(row));
        });
    }

    @Override public Map<PipelineIntentScope, Reading> readAll(Set<PipelineIntentScope> scopes) {
        if (scopes.isEmpty()) return Map.of();
        var keys = scopes.stream().filter(scope -> business.clusterId().equals(scope.clusterId())
                && business.bindingVersion() == scope.bindingVersion()
                && business.cacheIncarnation().equals(scope.cacheIncarnation()))
                .map(MongoPipelinePreparationFacts::scope).toList();
        if (keys.isEmpty()) return Map.of();
        return capacity.transaction(session -> {
            new MongoCacheBusinessIdentity(database, business).requireAdmissionState(session);
            var readings = new java.util.HashMap<PipelineIntentScope, Reading>();
            var queue = CACHE_CLUSTER_RECOVERY_QUEUE.on(database);
            for (int start = 0; start < keys.size(); start += 128) {
                var batch = keys.subList(start, Math.min(start + 128, keys.size()));
                var filter = new Document("_id", new Document("$in", batch));
                var projection = new Document("scope", 1).append(STATE, 1).append("cause", 1).append(INTENT, 1)
                        .append(ORIGINAL, 1).append(SUCCESSOR, 1).append(SEQUENCE, 1).append(ATTEMPTS, 1)
                        .append(REASON, 1).append(REASON_PARAMS, 1).append(PROFILE, 1).append(ELIGIBLE, 1);
                for (var row : queue.find(session, filter).projection(projection).batchSize(64)) {
                    if (!row.get("_id").equals(row.get("scope"))) throw unreadable();
                    var item = decode(row);
                    var eligible = row.getDate(ELIGIBLE);
                    if (item != null) readings.put(MongoPipelinePreparationFacts.scope(row.get("scope", Document.class)),
                            new Reading(item, row.getLong(PROFILE), eligible == null ? null : eligible.toInstant(),
                                    row.get(REASON_PARAMS, new Document())));
                }
            }
            return Map.copyOf(readings);
        });
    }

    @Override public boolean ready(PipelineIntentSnapshot intent, WorkloadClaimFence pipeline, List<String> members,
            Optional<ClusterCapacity> demand) {
        return capacity.transaction(session -> {
            var scope = intent.scope();
            String preparation = capacity.fence(session, scope, pipeline);
            var row = history.requirePipeline(session, scope, preparation).queue();
            var item = decode(row);
            if (item == null || !matches(intent, pipeline.executionGeneration(), item)) throw fenced();
            if (item.cause() == Cause.FULL_CLUSTER_RESTART) {
                var checkpoint = new MongoCachePipelineAccess(client, database, scope, null, () -> {}).stateRow(session);
                // A manual resume discovered while paused must first win its checkpoint transition.
                if (StateJson.parse(checkpoint.getString("stateJson")) == PipelineState.PAUSED) return false;
            }
            var proposal = new Document("pipeline", WorkloadClaimDocuments.stored(pipeline))
                    .append("members", members.stream().sorted().toList());
            demand.ifPresent(value -> proposal.append("demand", new Document(value.amounts())));
            if (item.state() == State.PERMITTED) {
                var until = row.getDate("permitUntil");
                return proposal.equals(row.get(PROPOSAL)) && until != null && until.after(storeTime(session));
            }
            if (item.state() != State.WAITING_PERMIT && item.state() != State.RETRY_BACKOFF) return false;
            if (!proposal.equals(row.get(PROPOSAL))) {
                var next = new Document(row).append(PROPOSAL, proposal);
                if (demand.isEmpty()) next.put(REASON, "unknown-demand");
                save(session, row, next, item.state(), storeTime(session));
            }
            return false;
        });
    }

    @Override public void coordinate(WorkloadClaimFence recovery, Set<String> qualifiedNodes, int maxConcurrent, Duration backoff) {
        if (maxConcurrent < 1 || recovery.key().type() != WorkloadClaimType.CLUSTER_RECOVERY
                || !business.clusterId().equals(recovery.key().clusterId())) throw fenced();
        var filter = scopeFilter().append(STATE, new Document("$in", List.of(State.PERMITTED.name(), State.STARTING.name())));
        for (Document row : CACHE_CLUSTER_RECOVERY_QUEUE.on(database).find(filter)) {
            capacity.transaction(session -> retireUnowned(session, recovery, qualifiedNodes, row, backoff));
        }
        long sequence = 0;
        while (true) {
            long prior = sequence;
            long next = capacity.transaction(session -> grantNext(session, recovery, qualifiedNodes, maxConcurrent, backoff, prior));
            if (next == 0) return;
            sequence = next;
        }
    }

    private long grantNext(ClientSession session, WorkloadClaimFence recovery, Set<String> nodes, int limit, Duration backoff, long prior) {
        var profile = quorum(session, recovery, nodes);
        if (profile == null) return 0;
        String configured = MongoCacheClusterCapacityStore.inputs(profile).get("max-concurrent-rebuilds");
        if (configured != null && !Integer.toString(limit).equals(configured)) throw fenced();
        var queue = CACHE_CLUSTER_RECOVERY_QUEUE.on(database);
        if (queue.countDocuments(session, scopeFilter().append(STATE,
                new Document("$in", List.of(State.PERMITTED.name(), State.STARTING.name())))) >= limit) return 0;
        var now = storeTime(session);
        var row = queue.find(session, scopeFilter().append(STATE,
                    new Document("$in", List.of(State.WAITING_PERMIT.name(), State.RETRY_BACKOFF.name())))
                .append(SEQUENCE, new Document("$gt", prior)).append(ELIGIBLE, new Document("$lte", now))
                .append(PROPOSAL + ".pipeline.topologyRevision", recovery.topologyRevision()))
                .sort(new Document(SEQUENCE, 1)).first();
        if (row == null) return 0;
        var item = decodeItem(row);
        long sequence = item.sequence();
        if (item.cause() == Cause.FULL_CLUSTER_RESTART && !MongoCacheClusterHistory.bootstrapReady(profile)) return sequence;
        var proposal = row.get(PROPOSAL, Document.class);
        var pipeline = WorkloadClaimDocuments.readPipeline(proposal.get("pipeline", Document.class));
        var members = proposal.getList("members", String.class);
        if (!nodes.equals(Set.copyOf(members)) || !pipelineLive(session, pipeline)) return sequence;
        if (!new MongoCacheNativeCohort(database, business).qualify(session, profile, recovery.topologyRevision(), recovery, nodes)) return 0;
        var coordinatorLease = touchCoordinator(session, recovery).getDate("leaseUntil");
        var scope = MongoPipelinePreparationFacts.scope(row.get("scope", Document.class));
        var next = new Document(row).append(PROFILE, profile.getLong(PROFILE));
        Document demand = proposal.get("demand", Document.class);
        String refusal = demand == null ? "unknown-demand" : capacity.reserve(session, scope, pipeline,
                Math.incrementExact(pipeline.executionGeneration()), members, amount(demand))
                .map(io.tapstate.spi.store.ClusterCapacityStore.Refusal::dimension).orElse(null);
        if ("native-view-unproven".equals(refusal)) return sequence;
        if (refusal != null) {
            if (item.cause() == Cause.FULL_CLUSTER_RESTART) {
                if (!refusal.equals(row.get(REASON))) save(session, row, next.append(REASON, refusal), State.WAITING_PERMIT, now);
            } else failMember(session, row, next, item.attempts() + 1, refusal, now, backoff);
            return sequence;
        }
        next.remove(REASON);
        next.remove(REASON_PARAMS);
        next.put("coordinator", WorkloadClaimDocuments.stored(recovery));
        next.put("permitUntil", coordinatorLease);
        save(session, row, next, State.PERMITTED, now);
        return sequence;
    }

    private Void retireUnowned(ClientSession session, WorkloadClaimFence recovery, Set<String> nodes, Document observed, Duration backoff) {
        if (quorum(session, recovery, nodes) == null) return null;
        var row = CACHE_CLUSTER_RECOVERY_QUEUE.on(database).find(session,
                new Document("_id", observed.get("_id")).append("revision", observed.get("revision"))).first();
        if (row == null) return null;
        var item = decode(row);
        var authority = (item.state() == State.PERMITTED ? row.get(PROPOSAL, Document.class).get("pipeline", Document.class)
                : row.get(AUTHORITY, Document.class));
        var pipeline = WorkloadClaimDocuments.readPipeline(authority);
        boolean live = pipelineLive(session, pipeline);
        var scope = MongoPipelinePreparationFacts.scope(row.get("scope", Document.class));
        String preparation = row.getString("preparationId");
        var roots = history.requirePipeline(session, scope, preparation);
        var reservation = MongoCacheClusterCapacityStore.reservation(roots.capacity());
        var confirmed = row.getString("startupFailure");
        if (item.state() == State.STARTING && confirmed != null
                && (reservation == null || !Long.valueOf(item.successor()).equals(reservation.get("executionGeneration")))) {
            touchCoordinator(session, recovery);
            finishFailed(session, row, item, confirmed, storeTime(session), backoff);
            return null;
        }
        if (live) {
            if (item.state() != State.PERMITTED) return null;
            var issuer = WorkloadClaimDocuments.readRecovery(row.get("coordinator", Document.class));
            var until = row.getDate("permitUntil");
            if (issuer.equals(recovery) && pipeline.topologyRevision() == recovery.topologyRevision()
                    && until != null && until.after(storeTime(session))) return null;
        }
        touchCoordinator(session, recovery);
        var now = storeTime(session);
        long reserved = item.state() == State.PERMITTED ? Math.incrementExact(pipeline.executionGeneration()) : item.successor();
        capacity.release(session, scope, row.getString("preparationId"), reserved, item.state() == State.STARTING);
        var next = new Document(row);
        if (item.state() != State.PERMITTED || !live || pipeline.topologyRevision() != recovery.topologyRevision())
            next.remove(PROPOSAL);
        if (item.state() == State.PERMITTED) {
            save(session, row, next, State.WAITING_PERMIT, now);
        } else if (confirmed != null) {
            finishFailed(session, row, item, confirmed, now, backoff);
        } else if (item.cause() == Cause.FULL_CLUSTER_RESTART) {
            save(session, row, next.append(REASON, "startup-outcome-unknown"), State.OUTCOME_UNKNOWN, now);
        } else {
            failMember(session, row, next, item.attempts(), "startup-authority-expired", now, backoff);
        }
        return null;
    }

    @Override public void expectSources(PipelineIntentSnapshot intent, WorkloadClaimFence execution, Set<String> streams) {
        capacity.transaction(session -> {
            var row = startupRow(session, intent, execution);
            if (row == null) throw fenced();
            var expected = streams.stream().sorted().toList();
            var previous = row.get("startup", Document.class);
            if (previous == null) {
                save(session, row, new Document(row).append("startup", new Document("expected", expected)),
                        State.STARTING, storeTime(session));
            } else if (!expected.equals(previous.get("expected"))) throw fenced();
            return null;
        });
    }

    @Override public boolean sourceReady(PipelineIntentSnapshot intent, WorkloadClaimFence execution, long job,
            long nativeExecution, String stream) {
        return capacity.transaction(session -> {
            var row = startupRow(session, intent, execution);
            if (row == null) return true;
            var startup = row.get("startup", Document.class);
            if (startup == null) return false;
            var expected = startup.getList("expected", String.class);
            if (!expected.contains(stream)) return false;
            if (startup.containsKey("job") && !Long.valueOf(job).equals(startup.get("job"))) return false;
            var ready = new java.util.TreeSet<String>();
            if (Long.valueOf(nativeExecution).equals(startup.get("nativeExecution")))
                ready.addAll(startup.getList("ready", String.class));
            if (!ready.add(stream)) return true;
            var next = new Document(row).append("startup", new Document(startup).append("job", job)
                    .append("nativeExecution", nativeExecution).append("ready", List.copyOf(ready)));
            save(session, row, next, State.STARTING, storeTime(session));
            return true;
        });
    }

    private Document startupRow(ClientSession session, PipelineIntentSnapshot intent, WorkloadClaimFence execution) {
        return startupRow(session, intent.scope(), execution, new Document(INTENT, intent.intentRevision()));
    }

    private Document startupRow(ClientSession session, PipelineIntentScope scope, WorkloadClaimFence execution,
            Document condition) {
        var id = MongoPipelinePreparationFacts.scope(scope);
        condition.append("_id", id).append(STATE, State.STARTING.name()).append(SUCCESSOR, execution.executionGeneration())
                .append(AUTHORITY, WorkloadClaimDocuments.stored(execution));
        var row = CACHE_CLUSTER_RECOVERY_QUEUE.on(database).find(session, condition).first();
        if (row == null) return null;
        String preparation = capacity.fence(session, scope, execution);
        if (!id.equals(row.get("scope")) || !preparation.equals(row.get("preparationId"))) throw unreadable();
        return row;
    }

    /** The caller holds the same CACHE transaction as the original channel and its new claims. */
    boolean authorizesUnpositionedSuccessor(ClientSession session, PipelineIntentScope scope,
            WorkloadClaimFence original, WorkloadClaimFence successor) {
        if (successor.executionGeneration() - 1 != original.executionGeneration()) return false;
        var row = startupRow(session, scope, successor, new Document("cause", Cause.FULL_CLUSTER_RESTART.name())
                .append(ORIGINAL, original.executionGeneration()));
        if (row == null) return false;
        var item = decodeItem(row);
        return item.attempts() == 1 && row.get("startupFailure") == null;
    }

    @Override public boolean result(PipelineIntentSnapshot intent, WorkloadClaimFence execution, boolean started, String reason, Duration backoff) {
        return result(intent, execution, started, reason, Map.of(), backoff);
    }

    @Override public boolean result(PipelineIntentSnapshot intent, WorkloadClaimFence execution, boolean started, String reason,
            Map<String, Object> reasonParams, Duration backoff) {
        return capacity.transaction(session -> {
            var row = startupRow(session, intent, execution);
            if (row == null) return true;
            var item = decode(row);
            var now = storeTime(session);
            var previousFailure = row.getString("startupFailure");
            if (started) {
                if (previousFailure != null) return false;
                var startup = row.get("startup", Document.class);
                if (startup == null || !startup.getList("ready", String.class, List.of()).containsAll(
                        startup.getList("expected", String.class))) return false;
                var next = new Document(row);
                next.remove(PROPOSAL);
                save(session, row, next, State.RECOVERED, now);
                return true;
            }
            var roots = history.requirePipeline(session, intent.scope(), row.getString("preparationId"));
            var reservation = MongoCacheClusterCapacityStore.reservation(roots.capacity());
            String failure = previousFailure == null ? reason : previousFailure;
            var evidence = new Document(row);
            if (previousFailure == null && !reasonParams.isEmpty()) evidence.put(REASON_PARAMS, new Document(reasonParams));
            if (reservation != null && Long.valueOf(execution.executionGeneration()).equals(reservation.get("executionGeneration"))) {
                if (previousFailure == null)
                    save(session, row, evidence.append("startupFailure", failure).append(REASON, failure), State.STARTING, now);
                return false;
            }
            finishFailed(session, row, evidence, item, failure, now, backoff);
            return true;
        });
    }

    private void finishFailed(ClientSession session, Document row, Item item, String reason, Date now, Duration backoff) {
        finishFailed(session, row, new Document(row), item, reason, now, backoff);
    }

    private void finishFailed(ClientSession session, Document row, Document next, Item item, String reason, Date now, Duration backoff) {
        next.remove(PROPOSAL);
        if (item.cause() == Cause.FULL_CLUSTER_RESTART) {
            save(session, row, next.append(REASON, reason), State.REBUILD_FAILED, now);
        } else failMember(session, row, next, item.attempts(), reason, now, backoff);
    }

    @Override public void cancelObsolete(PipelineIntentSnapshot intent, WorkloadClaimFence pipeline) {
        capacity.transaction(session -> {
            String preparation = capacity.fence(session, intent.scope(), pipeline);
            var row = history.requirePipeline(session, intent.scope(), preparation).queue();
            var item = decode(row);
            if (item != null && !item.state().terminal() && item.intentRevision() != intent.intentRevision()) {
                if (item.state() == State.PERMITTED)
                    capacity.release(session, intent.scope(), preparation, Math.incrementExact(frontier(item)), false);
                var next = new Document(row).append(REASON, "intent-replaced");
                next.remove(REASON_PARAMS);
                save(session, row, next, State.CANCELLED, storeTime(session));
            }
            return null;
        });
    }

    /** Joins the queue's one-shot successor receipt to the original execution allocator's write. */
    void advanced(ClientSession session, PipelineIntentScope scope, Document claim, WorkloadClaimFence before,
            WorkloadClaimFence after, Set<String> planned) {
        String preparation = claim.get("pipelinePreparation", Document.class).getString("preparationId");
        var roots = history.requirePipeline(session, scope, preparation);
        var row = roots.queue();
        var item = decode(row);
        var profile = capacity.profile(session);
        if (!new MongoCacheNativeCohort(database, business).qualify(session, profile, before.topologyRevision(), before, planned))
            throw fenced();
        if (item == null || item.state().terminal()) return;
        if (item.cause() == Cause.FULL_CLUSTER_RESTART && (!MongoCacheClusterHistory.bootstrapReady(profile)
                || !profile.get(PROFILE).equals(row.get(PROFILE)))) throw fenced();
        var proposal = row.get(PROPOSAL, Document.class);
        if (item.state() != State.PERMITTED || proposal == null || frontier(item) != before.executionGeneration()
                || !WorkloadClaimDocuments.stored(before).equals(proposal.get("pipeline"))
                || !after.key().equals(before.key())) throw fenced();
        var reservation = MongoCacheClusterCapacityStore.reservation(roots.capacity());
        if (reservation == null || !Long.valueOf(after.executionGeneration()).equals(reservation.get("executionGeneration"))
                || !row.get(PROFILE).equals(reservation.get(PROFILE))) throw fenced();
        var issuedUntil = row.getDate("permitUntil");
        if (issuedUntil == null || !issuedUntil.after(storeTime(session))) throw fenced();
        var issuer = WorkloadClaimDocuments.readRecovery(row.get("coordinator", Document.class));
        if (!new MongoCacheNativeCohort(database, business).qualify(session, profile, issuer.topologyRevision(), issuer, planned))
            throw fenced();
        touchCoordinator(session, issuer);
        var next = new Document(row).append(SUCCESSOR, after.executionGeneration())
                .append(AUTHORITY, WorkloadClaimDocuments.stored(after)).append(ATTEMPTS, item.attempts() + 1);
        next.remove("startup");
        next.remove("startupFailure");
        save(session, row, next, State.STARTING, storeTime(session));
    }

    private Document quorum(ClientSession session, WorkloadClaimFence recovery, Set<String> nodes) {
        var membership = CACHE_CLUSTER_MEMBERSHIP.on(database).find(session, new Document("_id", business.clusterId())
                .append("cacheScope", MongoValidationControlStore.scope(business))
                .append("phase", "COMMITTED").append("revision", recovery.topologyRevision())).first();
        if (membership == null) return null;
        var committed = Set.copyOf(membership.getList("activeNodeIds", String.class));
        var profile = capacity.profile(session);
        boolean failureOnly = MongoCacheClusterCapacityStore.singleSurvivorProfile(profile);
        int required = failureOnly ? 1 : committed.size() / 2 + 1;
        long visible = nodes.stream().filter(committed::contains).count();
        return nodes.contains(recovery.owner().nodeId()) && visible >= required ? profile : null;
    }

    private Document touchCoordinator(ClientSession session, WorkloadClaimFence recovery) {
        var row = CACHE_WORKLOAD_CLAIMS.on(database).findOneAndUpdate(session, WorkloadClaimDocuments.live(recovery),
                new Document("$inc", new Document("clusterRecoveryFence", 1L)));
        if (row == null) throw fenced();
        return row;
    }

    private boolean pipelineLive(ClientSession session, WorkloadClaimFence pipeline) {
        return CACHE_WORKLOAD_CLAIMS.on(database).find(session, WorkloadClaimDocuments.livePipeline(session, database, pipeline))
                .projection(new Document("_id", 1)).first() != null;
    }

    private Date storeTime(ClientSession session) {
        var row = CACHE_CLUSTER_EXECUTION_PROFILES.on(database).aggregate(session, List.of(
                new Document("$match", new Document("_id", business.clusterId())),
                new Document("$project", new Document("at", "$$NOW")))).first();
        if (row == null || !(row.get("at") instanceof Date now)) throw unreadable();
        return now;
    }

    private Document scopeFilter() {
        return new Document("scope.clusterId", business.clusterId()).append("scope.bindingVersion", business.bindingVersion())
                .append("scope.cacheIncarnation", business.cacheIncarnation());
    }

    private void failMember(ClientSession session, Document row, Document next, int attempts, String reason, Date now, Duration backoff) {
        save(session, row, next.append(ATTEMPTS, attempts).append(REASON, reason)
                .append(ELIGIBLE, Date.from(now.toInstant().plus(backoff))),
                attempts >= MAX_MEMBER_ATTEMPTS ? State.REBUILD_FAILED : State.RETRY_BACKOFF, now);
    }

    private void save(ClientSession session, Document row, Document next, State state, Date now) {
        history.replaceRoot(session, CACHE_CLUSTER_RECOVERY_QUEUE, row, next.append(STATE, state.name()).append("changedAt", now));
    }

    private static boolean priorRunProved(Document capacity, long execution) {
        var reservation = MongoCacheClusterCapacityStore.reservation(capacity);
        boolean requiresProof = reservation != null && Long.valueOf(execution).equals(reservation.get("executionGeneration"))
                && Boolean.TRUE.equals(reservation.get("requiresRunningProof"));
        requiresProof |= Long.valueOf(execution).equals(capacity.get("lastExecutionGeneration"))
                && Boolean.TRUE.equals(capacity.get("lastRequiredRunningProof"));
        var nativeRunning = capacity.get("nativeRunning", Document.class);
        return !requiresProof || nativeRunning != null && Long.valueOf(execution).equals(nativeRunning.get("executionGeneration"));
    }

    private static long priorProfile(Document capacity, long execution) {
        var reservation = MongoCacheClusterCapacityStore.reservation(capacity);
        if (reservation != null && Long.valueOf(execution).equals(reservation.get("executionGeneration"))) return reservation.getLong(PROFILE);
        if (Long.valueOf(execution).equals(capacity.get("lastExecutionGeneration"))) return capacity.getLong("lastProfileGeneration");
        return 0L;
    }

    private static boolean priorNativeRun(Document capacity, long execution, long profileGeneration) {
        var running = capacity.get("nativeRunning", Document.class);
        return running != null && Long.valueOf(execution).equals(running.get("executionGeneration"))
                && Long.valueOf(profileGeneration).equals(running.get(PROFILE))
                && running.get("job") instanceof Long job && job != 0;
    }

    private boolean priorOfflineRun(ClientSession session, Document occupancy, WorkloadClaimFence pipeline) {
        if (!MongoCacheClusterHistory.pristineCapacity(occupancy)
                || !MongoCacheClusterRecoveryPreparation.hasPublishedLegacyOrigin(session, database, business)) return false;
        var claims = CACHE_WORKLOAD_CLAIMS.on(database);
        var displaced = WorkloadClaimDocuments.livePipeline(session, database, pipeline)
                .append("contextExecutionGeneration", pipeline.executionGeneration())
                .append("executionClaimGeneration", new Document("$gte", 1L).append("$lt", pipeline.claimGeneration()));
        var stored = claims.find(session, displaced).first();
        if (stored == null) return false;
        var members = MongoWorkloadClaimStore.decodeStrict(stored).executionNodeIds();
        // SINGLE runs without a capacity receipt and uses the cluster id as its sole node.
        if (members.isEmpty() || members.equals(Set.of(business.clusterId()))) return false;
        // A process-owned session has no clock-based retirement and cannot establish legacy quiescence.
        var processOwned = new Document("_id.clusterId", business.clusterId())
                .append("_id.resourceType", WorkloadClaimType.NODE_SESSION.name())
                .append("leaseUntil", Date.from(ProcessNodeSession.PROCESS_OWNED));
        return claims.find(session, processOwned).projection(new Document("_id", 1)).first() == null;
    }

    private static long frontier(Item item) { return item.successor() == 0 ? item.originalExecution() : item.successor(); }

    private static boolean matches(PipelineIntentSnapshot intent, long execution, Item item) {
        return intent.intentRevision() == item.intentRevision() && (item.originalExecution() == execution || item.successor() == execution);
    }

    private static Document clean(Document row) {
        return new Document("_id", row.get("_id")).append("scope", row.get("scope")).append("preparationId", row.get("preparationId"))
                .append("formatVersion", row.get("formatVersion")).append("revision", row.get("revision"))
                .append("previousTerminal", row.get("previousTerminal"));
    }

    private static Document terminal(Document row) {
        return new Document(STATE, row.get(STATE)).append(INTENT, row.get(INTENT)).append(ORIGINAL, row.get(ORIGINAL))
                .append(SUCCESSOR, row.get(SUCCESSOR)).append(REASON, row.get(REASON)).append(REASON_PARAMS, row.get(REASON_PARAMS))
                .append(ATTEMPTS, row.get(ATTEMPTS));
    }

    static Item decode(Document row) {
        if ("IDLE".equals(row.get(STATE))) return null;
        return decodeItem(row);
    }

    private static Item decodeItem(Document row) {
        try {
            return new Item(Cause.valueOf(row.getString("cause")), State.valueOf(row.getString(STATE)), row.getLong(INTENT),
                    row.getLong(ORIGINAL), row.get(SUCCESSOR, 0L), row.getLong(SEQUENCE), row.getInteger(ATTEMPTS), row.getString(REASON));
        } catch (IllegalArgumentException | ClassCastException | NullPointerException malformed) {
            throw unreadable();
        }
    }

    private static ClusterCapacity amount(Document demand) {
        var values = new TreeMap<String, Long>();
        demand.forEach((key, value) -> { if (value instanceof Long count) values.put(key, count); else throw unreadable(); });
        return ClusterCapacity.of(values);
    }

    private static TapstateException fenced() { return new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null); }
    private static TapstateException unreadable() {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "cluster-recovery", "field", "item"), null);
    }
}
