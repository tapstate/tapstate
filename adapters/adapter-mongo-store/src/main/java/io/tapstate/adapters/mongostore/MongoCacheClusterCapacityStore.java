package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.ClusterCapacity;
import io.tapstate.spi.store.ClusterCapacityStore;
import io.tapstate.spi.store.ClusterExecutionProfile;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimType;
import org.bson.Document;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;

import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_CLUSTER_CAPACITY_OCCUPANCY;
import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_CLUSTER_EXECUTION_PROFILES;
import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_CLUSTER_MEMBERSHIP;
import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_WORKLOAD_CLAIMS;

final class MongoCacheClusterCapacityStore implements ClusterCapacityStore {
    private static final String RECEIPT = "reservation";
    private static final String RECEIPT_COUNT = "receiptCount";
    private static final String PROFILE = "profileGeneration";
    private static final String EXECUTION = "executionGeneration";
    private static final String SCOPE = "scope";
    private static final String DEMAND = "demand";
    private static final String MEMBERS = "members";
    private static final String USAGE = "capacityUsage";
    private static final String REFUSAL = "lastCapacityRefusal";
    private static final TransactionOptions TRANSACTION = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT)
            .writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();

    private final MongoClient client;
    private final MongoDatabase database;
    private final CacheBusinessScope business;
    private final Runnable active;
    private final MongoCacheClusterHistory history;

    MongoCacheClusterCapacityStore(MongoClient client, MongoDatabase database, CacheBusinessScope business, Runnable active) {
        this.client = client;
        this.database = database;
        this.business = business;
        this.active = active;
        this.history = new MongoCacheClusterHistory(database);
    }

    @Override public void recordUnknownDemand(PipelineIntentScope scope, WorkloadClaimFence command) {
        transaction(session -> {
            fence(session, scope, command);
            var profile = profile(session);
            history.replaceRoot(session, CACHE_CLUSTER_EXECUTION_PROFILES, profile, new Document(profile)
                    .append(REFUSAL, new Document("pipeline", scope.pipelineId()).append("dimension", "unknown-demand")));
            return null;
        });
    }

    @Override public Optional<Refusal> reserve(PipelineIntentScope scope, WorkloadClaimFence command, long execution,
            List<String> members, ClusterCapacity demand) {
        return transaction(session -> reserve(session, scope, command, execution, members, demand));
    }

    Optional<Refusal> reserve(ClientSession session, PipelineIntentScope scope, WorkloadClaimFence command,
            long execution, List<String> members, ClusterCapacity demand) {
        var planned = members.stream().sorted().toList();
        if (planned.isEmpty() || Set.copyOf(planned).size() != planned.size() || planned.stream().anyMatch(String::isBlank)
                || execution < 1 || execution - 1 != command.executionGeneration() || demand.processors() == 0) throw fenced();
        String preparation = fence(session, scope, command);
        var profile = profile(session);
        long generation = profile.getLong(PROFILE);
        if (generation < 1) throw fenced();
        requireCommittedMembers(session, command, planned, profile);
        if (!new MongoCacheNativeCohort(database, business).qualify(session, profile, command.topologyRevision(), command, Set.copyOf(planned)))
            return Optional.of(new Refusal(scope.pipelineId(), null, "native-view-unproven"));
        requireActiveRoots(session);
        var original = history.requirePipeline(session, scope, preparation).capacity();
        var receipt = new Document(PROFILE, generation).append(EXECUTION, execution)
                .append(MEMBERS, planned).append(DEMAND, new Document(demand.amounts()));
        if (MongoCacheNativeCohort.enabled(profile)) receipt.put("requiresRunningProof", true);
        var retained = reservation(original);
        if (retained != null && !retained.equals(receipt)) throw fenced();
        var used = occupancy(session, profile, original.get("_id"));
        var ceiling = ceiling(profile);
        for (String member : planned) {
            String exceeded = demand.firstExceeded(used.getOrDefault(member, ClusterCapacity.ZERO), ceiling);
            if (exceeded != null) {
                var refusal = new Refusal(scope.pipelineId(), member, exceeded);
                history.replaceRoot(session, CACHE_CLUSTER_EXECUTION_PROFILES, profile,
                        new Document(profile).append(REFUSAL, new Document("pipeline", refusal.pipeline())
                                .append("member", refusal.member()).append("dimension", refusal.dimension())));
                return Optional.of(refusal);
            }
        }
        var next = new Document(original).append(RECEIPT_COUNT, 1L).append(RECEIPT, receipt);
        if (retained == null) history.replaceRoot(session, CACHE_CLUSTER_CAPACITY_OCCUPANCY, original, next);
        for (String member : planned) used.merge(member, demand, ClusterCapacity::plus);
        history.replaceRoot(session, CACHE_CLUSTER_EXECUTION_PROFILES, profile, withUsage(profile, used));
        return Optional.empty();
    }


    @Override public void recordRunning(PipelineIntentScope scope, WorkloadClaimFence execution, long jobId) {
        transaction(session -> {
            String preparation = fence(session, scope, execution);
            var original = history.requirePipeline(session, scope, preparation).capacity();
            var retained = reservation(original);
            if (retained == null || !Long.valueOf(execution.executionGeneration()).equals(retained.get(EXECUTION)))
                throw fenced();
            var evidence = new Document(EXECUTION, execution.executionGeneration()).append("job", jobId)
                    .append(PROFILE, retained.get(PROFILE));
            var saved = original.get("nativeRunning", Document.class);
            if (saved != null && evidence.get(EXECUTION).equals(saved.get(EXECUTION)) && !evidence.equals(saved))
                throw fenced();
            if (!evidence.equals(saved))
                history.replaceRoot(session, CACHE_CLUSTER_CAPACITY_OCCUPANCY, original,
                        new Document(original).append("nativeRunning", evidence));
            return null;
        });
    }

    @Override public void release(PipelineIntentScope scope, WorkloadClaimFence command, long execution) {
        transaction(session -> {
            String preparation = fence(session, scope, command);
            release(session, scope, preparation, execution, execution == command.executionGeneration());
            return null;
        });
    }

    void release(ClientSession session, PipelineIntentScope scope, String preparation, long execution, boolean allocated) {
        var roots = history.requirePipeline(session, scope, preparation);
        var original = roots.capacity();
        var retained = reservation(original);
        if (retained == null) return;
        if (!Long.valueOf(execution).equals(retained.get(EXECUTION))) {
            if ("PERMITTED".equals(roots.queue().get("state"))
                    && Long.valueOf(Math.incrementExact(execution)).equals(retained.get(EXECUTION))) return;
            throw fenced();
        }
        var profile = profile(session);
        var next = new Document(original).append(RECEIPT_COUNT, 0L);
        if (allocated) next.append("lastExecutionGeneration", retained.get(EXECUTION))
                .append("lastProfileGeneration", retained.get(PROFILE))
                .append("lastRequiredRunningProof", Boolean.TRUE.equals(retained.get("requiresRunningProof")));
        next.remove(RECEIPT);
        var used = occupancy(session, profile, original.get("_id"));
        history.replaceRoot(session, CACHE_CLUSTER_CAPACITY_OCCUPANCY, original, next);
        history.replaceRoot(session, CACHE_CLUSTER_EXECUTION_PROFILES, profile, withUsage(profile, used));
    }

    @Override public Optional<View> view() {
        return transaction(session -> {
            var profile = profile(session);
            if (profile.getLong(PROFILE) == 0) return Optional.empty();
            var used = new TreeMap<String, ClusterCapacity>();
            if (profile.containsKey(USAGE)) for (var row : profile.getList(USAGE, Document.class))
                if (used.put(row.getString("member"), amount(row.get(DEMAND, Document.class))) != null) throw unreadable();
            var refusal = profile.get(REFUSAL, Document.class);
            return Optional.of(new View(profile.getLong(PROFILE), profile.getString("profileHash"), inputs(profile),
                    ceiling(profile), used, refusal == null ? null
                            : new Refusal(refusal.getString("pipeline"), refusal.getString("member"), refusal.getString("dimension"))));
        });
    }

    String fence(ClientSession session, PipelineIntentScope scope, WorkloadClaimFence command) {
        if (!business.clusterId().equals(scope.clusterId()) || business.bindingVersion() != scope.bindingVersion()
                || !business.cacheIncarnation().equals(scope.cacheIncarnation()) || !scope.pipelineId().equals(command.key().resourceId())
                || command.key().type() != WorkloadClaimType.PIPELINE_ACTUATION || !business.clusterId().equals(command.key().clusterId())) throw fenced();
        var filter = WorkloadClaimDocuments.livePipeline(session, database, command)
                .append("pipelineScope", MongoPipelinePreparationFacts.scope(scope))
                .append("pipelinePreparation.phase", "PREPARED")
                .append("$or", List.of(new Document("clusterCapacityFence", new Document("$exists", false)),
                        new Document("clusterCapacityFence", new Document("$type", "long").append("$gte", 0L).append("$lt", Long.MAX_VALUE))));
        var row = CACHE_WORKLOAD_CLAIMS.on(database).findOneAndUpdate(session, filter,
                new Document("$inc", new Document("clusterCapacityFence", 1L)));
        if (row == null) throw fenced();
        MongoWorkloadClaimStore.decodeStrict(row);
        String preparation = row.get("pipelinePreparation", Document.class).getString("preparationId");
        if (preparation == null || preparation.isBlank()) throw unreadable();
        return preparation;
    }

    Document profile(ClientSession session) {
        var identity = new MongoCacheBusinessIdentity(database, business);
        identity.requireAdmissionState(session);
        return history.profile(session, business, identity.readReadyIdentity(session).getString("businessPreparationId"));
    }

    private void requireCommittedMembers(ClientSession session, WorkloadClaimFence command, List<String> planned, Document profile) {
        var row = CACHE_CLUSTER_MEMBERSHIP.on(database).find(session, new Document("_id", business.clusterId())
                .append("cacheScope", MongoValidationControlStore.scope(business))
                .append("phase", "COMMITTED").append("revision", command.topologyRevision())).first();
        if (row == null) throw fenced();
        var committed = Set.copyOf(row.getList("activeNodeIds", String.class));
        // Match the membership gate's existing process-failure policy. The retained deployment
        // mode comes from the admitted profile; a caller cannot choose a different quorum here.
        boolean processFailureOnly = singleSurvivorProfile(profile);
        int required = processFailureOnly ? 1 : committed.size() / 2 + 1;
        if (!committed.containsAll(planned) || !planned.contains(command.owner().nodeId())
                || planned.size() < required) throw fenced();
    }

    static boolean singleSurvivorProfile(Document profile) {
        var input = profile.get("inputs", Document.class);
        return "PROCESS_FAILURE_ONLY".equals(input.get("deployment"))
                && (!MongoCacheNativeCohort.enabled(profile) || "2".equals(input.get("bootstrap-members")));
    }

    private Map<String, ClusterCapacity> occupancy(ClientSession session, Document profile, Object excludeId) {
        var used = new TreeMap<String, ClusterCapacity>();
        var selected = new Document("scope.clusterId", business.clusterId()).append("scope.bindingVersion", business.bindingVersion())
                .append("scope.cacheIncarnation", business.cacheIncarnation()).append(RECEIPT_COUNT, new Document("$ne", 0L))
                .append("_id", new Document("$ne", excludeId));
        for (var row : CACHE_CLUSTER_CAPACITY_OCCUPANCY.on(database).find(session, selected)) {
            var receipt = reservation(row);
            if (receipt == null) throw unreadable();
            // A previous generation still occupies capacity until explicit retirement.
            if (receipt.getLong(PROFILE) > profile.getLong(PROFILE)) throw unreadable();
            var demand = amount(receipt.get(DEMAND, Document.class));
            for (String member : receipt.getList(MEMBERS, String.class)) used.merge(member, demand, ClusterCapacity::plus);
        }
        return used;
    }

    private void requireActiveRoots(ClientSession session) {
        var eligible = new Document("_id.clusterId", business.clusterId())
                .append("_id.resourceType", WorkloadClaimType.PIPELINE_ACTUATION.name())
                .append("executionGeneration", new Document("$gt", 0L)).append("pipelinePreparation.phase", "PREPARED")
                .append("$expr", new Document("$gt", List.of("$leaseUntil", "$$NOW")));
        for (Document row : CACHE_WORKLOAD_CLAIMS.on(database).find(session, eligible)) {
            var scope = MongoPipelinePreparationFacts.scope(row.get("pipelineScope", Document.class));
            if (!business.clusterId().equals(scope.clusterId()) || business.bindingVersion() != scope.bindingVersion()
                    || !business.cacheIncarnation().equals(scope.cacheIncarnation())) throw unreadable();
            var preparation = row.get("pipelinePreparation", Document.class).getString("preparationId");
            if (preparation == null || preparation.isBlank()) throw unreadable();
            history.requirePipeline(session, scope, preparation);
        }
    }

    static Document reservation(Document row) {
        if (Long.valueOf(0).equals(row.get(RECEIPT_COUNT)) && !row.containsKey(RECEIPT)) return null;
        if (!Long.valueOf(1).equals(row.get(RECEIPT_COUNT)) || !(row.get(RECEIPT) instanceof Document receipt)
                || !(receipt.get(PROFILE) instanceof Long generation) || generation < 1
                || !(receipt.get(EXECUTION) instanceof Long execution) || execution < 1
                || !(receipt.get(DEMAND) instanceof Document)) throw unreadable();
        var members = receipt.getList(MEMBERS, String.class);
        if (members == null || members.isEmpty() || Set.copyOf(members).size() != members.size()) throw unreadable();
        return receipt;
    }

    private static ClusterCapacity amount(Document row) {
        var values = new TreeMap<String, Long>();
        row.forEach((key, value) -> { if (value instanceof Long count) values.put(key, count); else throw unreadable(); });
        if (!values.keySet().equals(ClusterCapacity.ZERO.amounts().keySet())) throw unreadable();
        return ClusterCapacity.of(values);
    }

    static Map<String, String> inputs(Document profile) {
        var inputs = new TreeMap<String, String>();
        profile.get("inputs", Document.class).forEach((key, value) -> inputs.put(key, Objects.toString(value)));
        return inputs;
    }

    private static ClusterCapacity ceiling(Document profile) {
        try { return ClusterCapacity.limits(new ClusterExecutionProfile(inputs(profile))); }
        catch (IllegalArgumentException incomplete) { throw unreadable(); }
    }

    private static Document withUsage(Document profile, Map<String, ClusterCapacity> used) {
        var rows = new ArrayList<Document>();
        used.forEach((node, amount) -> rows.add(new Document("member", node).append(DEMAND, new Document(amount.amounts()))));
        return new Document(profile).append(USAGE, rows);
    }

    <T> T transaction(Function<ClientSession, T> operation) {
        return StoreIo.call(() -> {
            try (var session = client.startSession()) {
                return session.withTransaction(() -> {
                    active.run();
                    T result = operation.apply(session);
                    active.run();
                    return result;
                }, TRANSACTION);
            }
        });
    }

    private static TapstateException fenced() { return new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null); }

    private static TapstateException unreadable() {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "cluster-capacity", "field", "reservation"), null);
    }
}
