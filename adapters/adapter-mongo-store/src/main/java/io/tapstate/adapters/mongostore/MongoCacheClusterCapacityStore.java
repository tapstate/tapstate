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
import io.tapstate.spi.store.ClusterMembershipStore.NativeMember;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineIntentSnapshot;
import io.tapstate.spi.store.PendingPipelineResume;
import io.tapstate.spi.store.WorkloadClaim;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimType;
import org.bson.Document;

import java.util.ArrayList;
import java.util.Date;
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
    private static final String SUBMITTED = "submitted";
    private static final String START_INTENT = "startIntent";
    private static final String COHORT = "nativeCohort";
    private static final String RETIREMENT = "authorizationUntil";
    private static final String RESUME_EPOCH = "acceptedResumeEpoch";
    private static final String RESUME_AUTHORITY = "resumeAuthority";
    private static final String RESUME_ISSUED = "resumeIssued";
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

    @Override public Optional<Refusal> reserve(PipelineIntentSnapshot intent, WorkloadClaimFence command,
            long execution, List<String> members, ClusterCapacity demand) {
        return transaction(session -> reserve(session, intent.scope(), command, execution, members, demand, intent));
    }

    Optional<Refusal> reserve(ClientSession session, PipelineIntentScope scope, WorkloadClaimFence command,
            long execution, List<String> members, ClusterCapacity demand) {
        return reserve(session, scope, command, execution, members, demand, null);
    }

    Optional<Refusal> reserve(ClientSession session, PipelineIntentScope scope, WorkloadClaimFence command,
            long execution, List<String> members, ClusterCapacity demand, PipelineIntentSnapshot intent) {
        var planned = members.stream().sorted().toList();
        if (planned.isEmpty() || Set.copyOf(planned).size() != planned.size() || planned.stream().anyMatch(String::isBlank)
                || execution < 1 || execution - 1 != command.executionGeneration() || demand.processors() == 0) throw fenced();
        String preparation = fence(session, scope, command);
        var profile = profile(session);
        long generation = profile.getLong(PROFILE);
        if (generation < 1) throw fenced();
        requireCommittedMembers(session, command, planned, profile);
        var cohort = new MongoCacheNativeCohort(database, business)
                .qualifiedMembers(session, profile, command.topologyRevision(), command, Set.copyOf(planned));
        if (cohort.isEmpty())
            return Optional.of(new Refusal(scope.pipelineId(), null, "native-view-unproven"));
        requireActiveRoots(session);
        var original = history.requirePipeline(session, scope, preparation).capacity();
        var receipt = new Document(PROFILE, generation).append(EXECUTION, execution)
                .append(MEMBERS, planned).append(DEMAND, new Document(demand.amounts()));
        if (MongoCacheNativeCohort.enabled(profile)) receipt.put("requiresRunningProof", true);
        if (!cohort.orElseThrow().isEmpty()) receipt.put(COHORT, cohort.orElseThrow());
        if (intent != null && receipt.containsKey(COHORT)) {
            receipt.put(START_INTENT, new Document("revision", intent.intentRevision())
                    .append("desired", MongoDesiredStore.toDocument(intent.desired())));
            var pending = pending(session, scope);
            if (pending != null) {
                if (!pending.matches(pending.acceptedEpoch(), intent.intentRevision(), intent.desired())
                        || pending.successor() != 0
                        || command.executionGeneration() != pending.original().executionGeneration()) throw fenced();
                var previous = original.get(SUBMITTED, Document.class);
                if (previous == null || !WorkloadClaimDocuments.stored(pending.original()).equals(previous.get("authority"))
                        || !Long.valueOf(pending.jobId()).equals(previous.get("job"))) throw fenced();
                if (!authorizationRetired(command, pending.original(), previous.getDate(RETIREMENT),
                        new MongoCacheNativeCohort(database, business).now(session))) {
                    return Optional.of(new Refusal(scope.pipelineId(), null, "resume-authorization-pending"));
                }
                receipt.append(RESUME_EPOCH, pending.acceptedEpoch());
            }
        }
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


    @Override public void recordSubmitted(PipelineIntentSnapshot intent, WorkloadClaimFence execution, long jobId) {
        recordJob(intent.scope(), execution, jobId, false, intent);
    }

    @Override public void recordRunning(PipelineIntentScope scope, WorkloadClaimFence execution, long jobId) {
        recordJob(scope, execution, jobId, true, null);
    }

    private void recordJob(PipelineIntentScope scope, WorkloadClaimFence execution, long jobId, boolean running,
            PipelineIntentSnapshot submittedIntent) {
        transaction(session -> {
            String preparation = fence(session, scope, execution);
            var roots = history.requirePipeline(session, scope, preparation);
            var original = roots.capacity();
            var retained = reservation(original);
            if (retained == null || !Long.valueOf(execution.executionGeneration()).equals(retained.get(EXECUTION)))
                throw fenced();
            if (retained.containsKey(RESUME_EPOCH) && (!Boolean.TRUE.equals(retained.get(RESUME_ISSUED))
                    || !WorkloadClaimDocuments.stored(execution).equals(retained.get(RESUME_AUTHORITY)))) throw fenced();
            var next = new Document(original);
            var nativeJob = new Document(EXECUTION, execution.executionGeneration()).append("job", jobId)
                    .append(PROFILE, retained.get(PROFILE));
            if (running) rememberJob(next, "nativeRunning", nativeJob);
            var intent = retained.get(START_INTENT, Document.class);
            if (intent == null && submittedIntent != null
                    && Long.valueOf(submittedIntent.intentRevision()).equals(roots.queue().get("intentRevision"))
                    && Long.valueOf(execution.executionGeneration()).equals(roots.queue().get("successor"))) {
                intent = new Document("revision", submittedIntent.intentRevision())
                        .append("desired", MongoDesiredStore.toDocument(submittedIntent.desired()));
                next.put(RECEIPT, new Document(retained).append(START_INTENT, intent));
            }
            if (intent != null && retained.containsKey(COHORT)) {
                rememberJob(next, SUBMITTED, new Document(nativeJob)
                        .append("authority", WorkloadClaimDocuments.stored(execution))
                        .append(START_INTENT, intent).append(COHORT, retained.get(COHORT)));
            }
            if (!next.equals(original)) history.replaceRoot(session, CACHE_CLUSTER_CAPACITY_OCCUPANCY, original, next);
            return null;
        });
    }

    private static void rememberJob(Document next, String field, Document evidence) {
        var saved = next.get(field, Document.class);
        if (saved != null && evidence.get(EXECUTION).equals(saved.get(EXECUTION)) && !evidence.equals(saved))
            throw fenced();
        next.put(field, evidence);
    }

    @Override public Optional<Submitted> submitted(PipelineIntentScope scope, WorkloadClaimFence command) {
        return transaction(session -> {
            var claim = CACHE_WORKLOAD_CLAIMS.on(database).find(session,
                    WorkloadClaimDocuments.livePipeline(session, database, command)
                            .append("pipelineScope", MongoPipelinePreparationFacts.scope(scope))
                            .append("pipelinePreparation.phase", "PREPARED")).first();
            if (claim == null) throw fenced();
            var current = MongoWorkloadClaimStore.decodeStrict(claim);
            var preparation = claim.get("pipelinePreparation", Document.class).getString("preparationId");
            var profile = profile(session);
            var capacity = history.requirePipeline(session, scope, preparation).capacity();
            var saved = capacity.get(SUBMITTED, Document.class);
            if (saved == null || !Long.valueOf(current.executionGeneration()).equals(saved.get(EXECUTION))
                    || !profile.get(PROFILE).equals(saved.get(PROFILE))) return Optional.empty();
            var authority = WorkloadClaimDocuments.readPipeline(saved.get("authority", Document.class));
            if (!authority.key().equals(command.key()) || authority.executionGeneration() != current.executionGeneration()
                    || current.contextExecutionGeneration() != current.executionGeneration()
                    || authority.claimGeneration() != current.executionClaimGeneration()) return Optional.empty();
            var intent = saved.get(START_INTENT, Document.class);
            if (intent == null || !(intent.get("revision") instanceof Long revision) || revision <= 0
                    || !(saved.get("job") instanceof Long job) || job == 0
                    || !(intent.get("desired") instanceof Document desired)) return Optional.empty();
            var cohort = saved.getList(COHORT, Document.class);
            if (cohort == null) return Optional.empty();
            var members = cohort.stream()
                    .map(member -> new NativeMember(member.getString("node"), member.getString("boot"),
                            member.getString("uuid"), member.getString("address"), null)).toList();
            var savedIntent = MongoDesiredStore.toDesired(desired);
            if (members.isEmpty() || members.stream().map(NativeMember::uuid).distinct().count() != members.size()
                    || members.stream().map(NativeMember::nodeId).distinct().count() != members.size()
                    || !savedIntent.pipelineId().equals(scope.pipelineId())
                    || !Set.copyOf(members.stream().map(NativeMember::nodeId).toList())
                            .equals(current.executionNodeIds())) return Optional.empty();
            boolean retired = authorizationRetired(command, authority, saved.getDate(RETIREMENT),
                    new MongoCacheNativeCohort(database, business).now(session));
            boolean jobRetired = saved.get(EXECUTION).equals(capacity.get("lastExecutionGeneration"));
            return Optional.of(new Submitted(revision, savedIntent, authority,
                    saved.getLong(PROFILE), job, members, jobRetired, retired));
        });
    }

    private static boolean authorizationRetired(WorkloadClaimFence current, WorkloadClaimFence original,
            Date deadline, Date now) {
        return (!original.owner().equals(current.owner()) || original.claimGeneration() != current.claimGeneration())
                && deadline != null && !deadline.after(now);
    }

    private PendingPipelineResume pending(ClientSession session, PipelineIntentScope scope) {
        return MongoPendingPipelineResume.read(new MongoCachePipelineAccess(client, database, scope, null, active)
                .stateRow(session));
    }

    void bindResumeAllocation(ClientSession session, PipelineIntentScope scope, WorkloadClaimFence execution,
            PendingPipelineResume accepted) {
        String preparation = fence(session, scope, execution);
        var row = history.requirePipeline(session, scope, preparation).capacity();
        var reservation = resumeReservation(row, execution, accepted);
        if (reservation == null || reservation.containsKey(RESUME_AUTHORITY)) throw fenced();
        var bound = new Document(reservation).append(RESUME_AUTHORITY, WorkloadClaimDocuments.stored(execution))
                .append(RESUME_ISSUED, false);
        history.replaceRoot(session, CACHE_CLUSTER_CAPACITY_OCCUPANCY, row, new Document(row).append(RECEIPT, bound));
    }

    @Override public boolean prepareResumeSuccessor(PipelineIntentScope scope, WorkloadClaimFence command,
            PendingPipelineResume accepted, List<String> members) {
        return transaction(session -> {
            String preparation = fence(session, scope, command);
            var row = history.requirePipeline(session, scope, preparation).capacity();
            var current = pending(session, scope);
            var reservation = resumeReservation(row, command, accepted);
            if (current == null || !current.equals(accepted) || reservation == null
                    || !Boolean.FALSE.equals(reservation.get(RESUME_ISSUED))) return false;
            var profile = profile(session);
            if (!profile.get(PROFILE).equals(reservation.get(PROFILE))) return false;
            var nativeView = new MongoCacheNativeCohort(database, business);
            var cohort = nativeView.qualifiedMembers(session, profile, command.topologyRevision(), command, Set.copyOf(members));
            if (cohort.isEmpty() || !reservation.get(COHORT).equals(cohort.orElseThrow()))
                return false;
            var admitted = WorkloadClaimDocuments.readPipeline(reservation.get(RESUME_AUTHORITY, Document.class));
            if (admitted.equals(command)) return true;
            if (!admitted.key().equals(command.key()) || admitted.executionGeneration() != command.executionGeneration()
                    || admitted.topologyRevision() > command.topologyRevision()) return false;
            if (admitted.owner().equals(command.owner()) && admitted.claimGeneration() == command.claimGeneration()) {
                history.replaceRoot(session, CACHE_CLUSTER_CAPACITY_OCCUPANCY, row, new Document(row).append(RECEIPT,
                        new Document(reservation).append(RESUME_AUTHORITY, WorkloadClaimDocuments.stored(command))));
                return true;
            }
            var until = reservation.getDate(RETIREMENT);
            if (until == null || until.after(nativeView.now(session))
                    || admitted.claimGeneration() >= command.claimGeneration()) return false;
            var claim = CACHE_WORKLOAD_CLAIMS.on(database).updateOne(session,
                    WorkloadClaimDocuments.livePipeline(session, database, command)
                            .append("contextExecutionGeneration", command.executionGeneration())
                            .append("executionClaimGeneration", admitted.claimGeneration()),
                    new Document("$set", new Document("executionClaimGeneration", command.claimGeneration())));
            if (claim.getMatchedCount() != 1) throw fenced();
            var next = new Document(reservation).append(RESUME_AUTHORITY, WorkloadClaimDocuments.stored(command));
            next.remove(RETIREMENT);
            history.replaceRoot(session, CACHE_CLUSTER_CAPACITY_OCCUPANCY, row, new Document(row).append(RECEIPT, next));
            return true;
        });
    }

    @Override public boolean resumeSuccessorUnissued(PipelineIntentScope scope, WorkloadClaimFence command,
            PendingPipelineResume accepted) {
        return transaction(session -> {
            var claim = CACHE_WORKLOAD_CLAIMS.on(database).find(session, WorkloadClaimDocuments.livePipeline(session, database, command)
                    .append("pipelineScope", MongoPipelinePreparationFacts.scope(scope))
                    .append("pipelinePreparation.phase", "PREPARED")).first();
            if (claim == null) return false;
            var preparation = claim.get("pipelinePreparation", Document.class).getString("preparationId");
            var row = history.requirePipeline(session, scope, preparation).capacity();
            var receipt = resumeReservation(row, command, accepted);
            return receipt != null && Boolean.FALSE.equals(receipt.get(RESUME_ISSUED));
        });
    }

    @Override public boolean issueResumeSubmission(PipelineIntentScope scope, WorkloadClaimFence command,
            PendingPipelineResume accepted) {
        return transaction(session -> {
            String preparation = fence(session, scope, command);
            var row = history.requirePipeline(session, scope, preparation).capacity();
            var current = pending(session, scope);
            var reservation = resumeReservation(row, command, accepted);
            if (current == null || !current.equals(accepted) || reservation == null
                    || !Boolean.FALSE.equals(reservation.get(RESUME_ISSUED))
                    || !WorkloadClaimDocuments.stored(command).equals(reservation.get(RESUME_AUTHORITY))) return false;
            history.replaceRoot(session, CACHE_CLUSTER_CAPACITY_OCCUPANCY, row, new Document(row).append(RECEIPT,
                    new Document(reservation).append(RESUME_ISSUED, true)));
            return true;
        });
    }

    @Override public boolean repairResumeSubmission(PipelineIntentScope scope, WorkloadClaimFence reader,
            PendingPipelineResume accepted, WorkloadClaimFence issuer, long jobId) {
        return transaction(session -> {
            String preparation = fence(session, scope, reader);
            var row = history.requirePipeline(session, scope, preparation).capacity();
            var reservation = resumeReservation(row, reader, accepted);
            if (jobId == 0 || reservation == null || !accepted.equals(pending(session, scope))
                    || !Boolean.TRUE.equals(reservation.get(RESUME_ISSUED))
                    || !WorkloadClaimDocuments.stored(issuer).equals(reservation.get(RESUME_AUTHORITY))) return false;
            var saved = new Document(EXECUTION, issuer.executionGeneration()).append("job", jobId)
                    .append(PROFILE, reservation.get(PROFILE)).append("authority", WorkloadClaimDocuments.stored(issuer))
                    .append(START_INTENT, reservation.get(START_INTENT)).append(COHORT, reservation.get(COHORT));
            if (reservation.containsKey(RETIREMENT)) saved.append(RETIREMENT, reservation.get(RETIREMENT));
            var next = new Document(row);
            rememberJob(next, SUBMITTED, saved);
            if (!next.equals(row)) history.replaceRoot(session, CACHE_CLUSTER_CAPACITY_OCCUPANCY, row, next);
            return true;
        });
    }

    private static Document resumeReservation(Document row, WorkloadClaimFence execution, PendingPipelineResume accepted) {
        var reservation = reservation(row);
        if (reservation == null || !Long.valueOf(accepted.acceptedEpoch()).equals(reservation.get(RESUME_EPOCH))
                || !Long.valueOf(execution.executionGeneration()).equals(reservation.get(EXECUTION))
                || !Long.valueOf(accepted.profileGeneration()).equals(reservation.get(PROFILE))) return null;
        var intent = reservation.get(START_INTENT, Document.class);
        return intent != null && Long.valueOf(accepted.intentRevision()).equals(intent.get("revision"))
                && MongoDesiredStore.toDocument(accepted.intent()).equals(intent.get("desired")) ? reservation : null;
    }

    /** Retains the last server-issued promise when the pipeline lease is actually relinquished. */
    void noteAuthorizationEnd(ClientSession session, PipelineIntentScope scope, WorkloadClaim original,
            String preparation) {
        var row = history.requirePipeline(session, scope, preparation).capacity();
        var next = new Document(row);
        noteDeadline(next, SUBMITTED, "authority", original);
        noteDeadline(next, RECEIPT, RESUME_AUTHORITY, original);
        if (!next.equals(row)) history.replaceRoot(session, CACHE_CLUSTER_CAPACITY_OCCUPANCY, row, next);
    }

    private static void noteDeadline(Document row, String field, String owner, WorkloadClaim original) {
        var job = row.get(field, Document.class);
        if (job == null || !Long.valueOf(original.executionGeneration()).equals(job.get(EXECUTION))
                || !(job.get(owner) instanceof Document identity)) return;
        var authority = WorkloadClaimDocuments.readPipeline(identity);
        if (!authority.owner().equals(original.owner()) || authority.claimGeneration() != original.claimGeneration()) return;
        var observedDeadline = Date.from(original.leaseUntil());
        var saved = job.getDate(RETIREMENT);
        if (saved == null || observedDeadline.after(saved))
            row.put(field, new Document(job).append(RETIREMENT, observedDeadline));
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
        return transaction(session -> Optional.ofNullable(view(profile(session))));
    }

    static View view(Document profile) {
        if (profile.getLong(PROFILE) == 0) return null;
        var used = new TreeMap<String, ClusterCapacity>();
        if (profile.containsKey(USAGE)) {
            for (var row : profile.getList(USAGE, Document.class)) {
                if (used.put(row.getString("member"), amount(row.get(DEMAND, Document.class))) != null) throw unreadable();
            }
        }
        var refusal = profile.get(REFUSAL, Document.class);
        return new View(profile.getLong(PROFILE), profile.getString("profileHash"), inputs(profile),
                ceiling(profile), used, refusal == null ? null
                        : new Refusal(refusal.getString("pipeline"), refusal.getString("member"), refusal.getString("dimension")));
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
